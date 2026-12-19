use crate::setup::builder::TestLoopBuilder;
use crate::utils::node::TestLoopNode;
use futures::FutureExt;
use near_async::messaging::CanSendAsync;
use near_async::time::Duration;
use near_client_primitives::types::{SandboxMessage, SandboxResponse};
use near_o11y::testonly::init_test_logger;
use near_primitives::types::EpochHeight;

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
