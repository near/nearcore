//! A peer that answers header sync with an invalid header is banned, and the syncing node still
//! syncs from honest answers.

use super::util::{TEST_EPOCH_SYNC_HORIZON, run_until_synced};
use crate::setup::builder::TestLoopBuilder;
use crate::setup::peer_manager_actor::{HandlerResult, Outgoing};
use crate::utils::account::create_account_id;
use near_async::futures::{FutureSpawner, FutureSpawnerExt};
use near_async::messaging::CanSendAsync;
use near_crypto::Signature;
use near_network::client::{BlockHeadersRequest, BlockHeadersResponse};
use near_network::types::{NetworkRequests, NetworkResponses, ReasonForBan};
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt;
use near_o11y::testonly::init_test_logger;
use parking_lot::Mutex;
use std::sync::Arc;

#[test]
fn test_invalid_header_in_header_sync_bans_peer() {
    init_test_logger();

    // Setup: a fresh node joins within the epoch sync horizon, so it header syncs from genesis.
    let epoch_length = 10;
    let mut env = TestLoopBuilder::new().validators(4, 0).epoch_length(epoch_length).build();
    env.node_runner(0).run_until_head_height(TEST_EPOCH_SYNC_HORIZON * epoch_length - 1);
    let node_state = env
        .node_state_builder()
        .account_id(&create_account_id("new_node"))
        .config_modifier(|config| {
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
        })
        .build();
    let new_node_idx = env.add_node("new_node", node_state);

    // Apply: answer the new node's first header request with a header whose signature is wrong.
    // Later requests get honest answers.
    let new_node = &env.node_datas[new_node_idx];
    let network_shared_state = env.shared_state.network_shared_state.clone();
    let account_id = new_node.account_id.clone();
    let future_spawner: Arc<dyn FutureSpawner> =
        Arc::new(env.test_loop.future_spawner(&new_node.identifier));
    let first_response_result: Arc<Mutex<Option<Result<(), ReasonForBan>>>> =
        Arc::new(Mutex::new(None));
    let result_slot = first_response_result.clone();
    let corrupted = Arc::new(Mutex::new(false));
    new_node.register_override_handler(&mut env.test_loop.data, move |request| {
        let NetworkRequests::BlockHeadersRequest { hashes, peer_id } = request else {
            return HandlerResult::Unhandled(request);
        };
        if std::mem::replace(&mut *corrupted.lock(), true) {
            return HandlerResult::Unhandled(NetworkRequests::BlockHeadersRequest {
                hashes,
                peer_id,
            });
        }
        let outgoing = network_shared_state.outgoing(
            &account_id,
            &NetworkRequests::BlockHeadersRequest {
                hashes: hashes.clone(),
                peer_id: peer_id.clone(),
            },
        );
        let my_peer_id = network_shared_state.account_to_peer_id(&account_id);
        let responder = network_shared_state
            .senders_for_peer(&Outgoing::without_request(peer_id.clone()), &my_peer_id)
            .client_sender
            .clone();
        let headers = network_shared_state
            .senders_for_peer(&outgoing, &peer_id)
            .view_client_sender
            .send_async(BlockHeadersRequest(hashes));
        let result_slot = result_slot.clone();
        future_spawner.spawn("corrupted header response", async move {
            let mut headers = headers.await.unwrap().unwrap();
            let last = headers.last_mut().unwrap();
            Arc::make_mut(last).set_signature(Signature::default());
            let result =
                responder.send_async(BlockHeadersResponse(headers, peer_id).span_wrap()).await;
            *result_slot.lock() = Some(result.unwrap());
        });
        HandlerResult::Handled(NetworkResponses::NoResponse)
    });

    // Check: the client rejects the response with a ban, and the node still syncs.
    run_until_synced(&mut env.test_loop, &env.node_datas, new_node_idx, 0);
    assert_eq!(*first_response_result.lock(), Some(Err(ReasonForBan::BadBlockHeader)));
}
