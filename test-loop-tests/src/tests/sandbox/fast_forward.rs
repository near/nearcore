use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::node::TestLoopNode;
use futures::FutureExt;
use near_async::futures::FutureSpawnerExt;
use near_async::messaging::{CanSendAsync, Handler};
use near_async::time::Duration;
use near_client_primitives::types::{SandboxMessage, SandboxResponse};
use near_jsonrpc_primitives::errors::{RpcError, RpcErrorKind};
use near_jsonrpc_primitives::message::Message;
use near_jsonrpc_primitives::types::sandbox::RpcSandboxFastForwardRequest;
use near_o11y::testonly::init_test_logger;
use near_primitives::types::{BlockHeightDelta, EpochHeight};
use parking_lot::Mutex;
use serde_json::Value;
use std::sync::Arc;

/// The epoch height of the node's head.
fn head_epoch_height(node: &TestLoopNode<'_>) -> EpochHeight {
    let head = node.head();
    node.client().epoch_manager.get_epoch_info(&head.epoch_id).unwrap().epoch_height()
}

/// A fast_forward must not move doomslug's tip back, which used to stall block production.
///
/// `produce_block` saves `latest_known` before the block is applied. A fast_forward in that window
/// set doomslug's tip ahead of the block, and once the block was applied
/// `check_and_update_doomslug_tip` moved the tip back to it. That trips a debug assertion in
/// `Doomslug::set_tip`. Without debug assertions no block could be produced until doomslug's skip
/// timer crawled up to the fast-forwarded height, one height at a time. Blocks take 80 ms to apply
/// in test-loop, so with block production checked every 10 ms, as `neard init --fast` sets it, the
/// fast_forward resumes in that window.
#[test]
fn test_fast_forward_does_not_move_doomslug_tip_back() {
    init_test_logger();

    let epoch_length = 20;

    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .epoch_length(epoch_length)
        .config_modifier(|config, _| {
            config.block_production_tracking_delay.update(Duration::milliseconds(10));
        })
        .build();

    env.validator_runner().run_until_head_height(5);

    let start_epoch_height = head_epoch_height(&env.validator());

    let delta = 3 * epoch_length;
    let target = env.validator().head().height + delta;
    let response =
        env.node_datas[0].client_sender.send_async(SandboxMessage::SandboxFastForward(delta));

    // The fast_forward takes about 8 s here, while doomslug's skip timer needs at least
    // `max_block_production_delay`, 2 s in test-loop, for every height it crawls through.
    env.validator_runner().run_until_head_height_with_timeout(target, Duration::seconds(30));

    assert_eq!(response.now_or_never(), Some(Ok(SandboxResponse::SandboxNoResponse)));
    // The fast_forward went through an epoch switch, where it pauses and then resumes right after
    // producing a block.
    assert!(head_epoch_height(&env.validator()) > start_epoch_height);
}

/// The result of a JSON-RPC request, set once the request returns.
type PendingResult = Arc<Mutex<Option<Result<Value, RpcError>>>>;

/// Sends a `sandbox_fast_forward` JSON-RPC request to the validator without waiting for it.
fn spawn_fast_forward(env: &TestLoopEnv, delta_height: BlockHeightDelta) -> PendingResult {
    let node = &env.node_datas[0];
    let params = serde_json::to_value(RpcSandboxFastForwardRequest { delta_height }).unwrap();
    let request = Message::request("sandbox_fast_forward".to_string(), params);
    let response = node.jsonrpc_client().transport.send_jsonrpc_request(request, false);

    let result = PendingResult::default();
    let result_clone = result.clone();
    env.test_loop.future_spawner(&node.identifier).spawn("sandbox_fast_forward", async move {
        let response = match response.await {
            Ok(Message::Response(response)) => response.result,
            Ok(message) => panic!("expected a response, got {message:?}"),
            Err(err) => Err(err),
        };
        *result_clone.lock() = Some(response);
    });
    result
}

/// A fast_forward request sent while another one is in progress fails at once. It used to wait for
/// the other one and then return success, although its own `delta_height` was never applied.
/// A request sent after the other one has returned goes through as usual.
#[test]
fn test_fast_forward_rejects_concurrent_request() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().validators(1, 0).epoch_length(20).build();
    env.validator_runner().run_until_head_height(5);
    let start_height = env.validator().head().height;

    let first = spawn_fast_forward(&env, 30);
    // Wait until the node accepts the first request.
    let client_actor = env.node_datas[0].client_sender.actor_handle();
    env.test_loop.run_until(
        |data| {
            let status = Handler::<SandboxMessage, SandboxResponse>::handle(
                data.get_mut(&client_actor),
                SandboxMessage::SandboxFastForwardStatus,
            );
            status == SandboxResponse::SandboxFastForwardFinished(false)
        },
        Duration::seconds(1),
    );

    let second = spawn_fast_forward(&env, 50);
    env.test_loop.run_until(|_| second.lock().is_some(), Duration::seconds(1));
    assert!(first.lock().is_none(), "the first fast_forward should still be in progress");
    let error = second.lock().take().unwrap().unwrap_err();
    assert_eq!(
        error.error_struct,
        Some(RpcErrorKind::HandlerError(Box::new(serde_json::json!({
            "name": "FAST_FORWARD_IN_PROGRESS",
        })))),
    );

    env.test_loop.run_until(|_| first.lock().is_some(), Duration::seconds(30));
    first.lock().take().unwrap().unwrap();
    assert!(env.validator().head().height >= start_height + 30);

    // Now that the first request has returned, a new one goes through.
    let height = env.validator().head().height;
    let third = spawn_fast_forward(&env, 50);
    env.test_loop.run_until(|_| third.lock().is_some(), Duration::seconds(30));
    third.lock().take().unwrap().unwrap();
    assert!(env.validator().head().height >= height + 50);
}
