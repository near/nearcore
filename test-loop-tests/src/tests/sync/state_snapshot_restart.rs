use crate::setup::builder::TestLoopBuilder;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_network::types::{NetworkRequests, SnapshotHostEvent};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::types::ShardId;
use parking_lot::Mutex;
use std::sync::Arc;

/// Returns the snapshot hash and its shard ids, sorted.
fn state_snapshot_hash_and_shards(node: &TestLoopNode) -> Option<(CryptoHash, Vec<ShardId>)> {
    let snapshot = node.client().runtime_adapter.get_tries().state_snapshot_hash_and_shards();
    snapshot.map(|(snapshot_hash, shard_uids)| {
        let mut shards: Vec<ShardId> = shard_uids.iter().map(|uid| uid.shard_id()).collect();
        shards.sort();
        (snapshot_hash, shards)
    })
}

fn snapshot_created() -> NetworkRequestsMatcher {
    NetworkRequestsMatcher::new(|request| {
        matches!(
            request,
            NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::SnapshotCreated { .. })
        )
    })
}

#[test]
fn test_state_snapshot_announced_after_restart() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().build();
    let account = env.node_datas[0].account_id.clone();
    let identifier = env.node_datas[0].identifier.clone();

    // Setup: run until the validator holds a snapshot that covers at least one shard.
    env.runner_for_account(&account).run_until(
        |node| state_snapshot_hash_and_shards(node).is_some_and(|(_, shards)| !shards.is_empty()),
        Duration::seconds(60),
    );
    let expected = state_snapshot_hash_and_shards(&env.node_for_account(&account)).unwrap();

    // Record what the validator announces from now on. The rule is keyed by account, so it
    // also sees what the restarted validator sends.
    let announced: Arc<Mutex<Vec<(CryptoHash, Vec<ShardId>)>>> = Default::default();
    let recorder = announced.clone();
    env.node_network_for_account(&account).observe_messages(snapshot_created(), move |request| {
        let NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::SnapshotCreated {
            sync_hash,
            shards,
            ..
        }) = request
        else {
            unreachable!();
        };
        let mut shards = shards.clone();
        shards.sort();
        recorder.lock().push((*sync_hash, shards));
    });

    // Apply: restart the validator right away and let the chain make a few blocks.
    let killed_state = env.kill_node(&identifier);
    env.restart_node(&format!("{identifier}-restart"), killed_state);
    env.runner_for_account(&account).run_for_number_of_blocks(3);

    // Check: the restarted validator announced the snapshot it held, with the same shards.
    let announced = announced.lock();
    assert!(announced.contains(&expected), "expected {expected:?}, announced {announced:?}");
}
