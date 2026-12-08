//! The client rejects a header sync response that has an invalid header with `BadBlockHeader`, and
//! the node still syncs from honest responses.

use super::util::{TEST_EPOCH_SYNC_HORIZON, modify_header_responses, run_until_synced};
use crate::setup::builder::TestLoopBuilder;
use crate::utils::account::create_account_id;
use near_crypto::Signature;
use near_network::types::ReasonForBan;
use near_o11y::testonly::init_test_logger;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn test_invalid_header_in_header_sync_is_rejected() {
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

    // Apply: the first header response has a header whose signature is wrong. Later responses
    // are honest.
    let is_first_response = AtomicBool::new(true);
    let results = modify_header_responses(
        &mut env.test_loop,
        &env.shared_state,
        &env.node_datas[new_node_idx],
        move |mut headers| {
            if is_first_response.swap(false, Ordering::Relaxed) {
                Arc::make_mut(headers.last_mut().unwrap()).set_signature(Signature::default());
            }
            headers
        },
    );

    // Check: the client rejects the first response with `BadBlockHeader`, and the node still syncs.
    // Header sync has one request in flight at a time, so `results` is in response order.
    run_until_synced(&mut env.test_loop, &env.node_datas, new_node_idx, 0);
    assert_eq!(results.lock().first(), Some(&Err(ReasonForBan::BadBlockHeader)));
}
