//! The client reports the epoch of its latest block header to the network, which uses it to
//! bound the epochs of the snapshot host infos it keeps.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_network::types::{NetworkRequests, SnapshotHostEvent};
use near_o11y::testonly::init_test_logger;
use near_primitives::types::EpochHeight;
use parking_lot::Mutex;
use std::sync::Arc;

/// Records the epochs a node reports to its network.
fn record_reported_epochs(env: &TestLoopEnv, node_idx: usize) -> Arc<Mutex<Vec<EpochHeight>>> {
    let reported = Arc::new(Mutex::new(Vec::new()));
    let observed = reported.clone();
    let chain_progressed = NetworkRequestsMatcher::new(|request| {
        matches!(
            request,
            NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::ChainProgressed { .. })
        )
    });
    env.node_network(node_idx).observe_messages(chain_progressed, move |request| {
        if let NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::ChainProgressed {
            epoch_height,
        }) = request
        {
            observed.lock().push(*epoch_height);
        }
    });
    reported
}

fn head_epoch_height(node: &TestLoopNode) -> EpochHeight {
    node.client().epoch_manager.get_epoch_info(&node.head().epoch_id).unwrap().epoch_height()
}

// Scenario: a validator runs through several epochs.
//
// Assertions:
//   - It reports each epoch once, in order, from the genesis epoch to its current one.
#[test]
fn test_header_head_epoch_reported_to_network() {
    init_test_logger();

    let epoch_length = 10;
    let env =
        TestLoopBuilder::new().validators(4, 0).epoch_length(epoch_length).delay_warmup().build();
    let genesis_epoch = head_epoch_height(&env.node(0));
    // The genesis epoch is reported during warmup, so recording has to start before it.
    let reported = record_reported_epochs(&env, 0);
    let mut env = env.warmup();

    env.node_runner(0).run_until_head_height(4 * epoch_length);
    // A report can trail the epoch change by up to one periodic sync check.
    let last_reported = reported.clone();
    env.node_runner(0).run_until(
        |node| last_reported.lock().last() == Some(&head_epoch_height(node)),
        Duration::seconds(5),
    );
    let expected: Vec<_> = (genesis_epoch..=head_epoch_height(&env.node(0))).collect();
    assert_eq!(*reported.lock(), expected);
}
