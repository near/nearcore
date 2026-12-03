use crate::setup::builder::TestLoopBuilder;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;

fn state_snapshot_hash(node: &TestLoopNode) -> Option<CryptoHash> {
    let snapshot = node.client().runtime_adapter.get_tries().state_snapshot_hash_and_shards();
    snapshot.map(|(snapshot_hash, _)| snapshot_hash)
}

#[test]
fn test_state_snapshot_kept_after_restart() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().validators(4, 0).epoch_length(10).build();
    let account = env.node_datas[0].account_id.clone();
    let identifier = env.node_datas[0].identifier.clone();

    // Setup: run until the validator holds a snapshot.
    env.runner_for_account(&account)
        .run_until(|node| state_snapshot_hash(node).is_some(), Duration::seconds(60));
    let snapshot_hash = state_snapshot_hash(&env.node_for_account(&account)).unwrap();

    // Apply: restart the validator.
    let killed_state = env.kill_node(&identifier);
    env.restart_node(&format!("{identifier}-restart"), killed_state);

    // Check: the restarted validator holds the same snapshot.
    assert_eq!(state_snapshot_hash(&env.node_for_account(&account)), Some(snapshot_hash));
}
