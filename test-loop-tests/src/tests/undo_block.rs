use crate::setup::builder::TestLoopBuilder;
use near_chain::{ChainStore, ChainStoreAccess};
use near_o11y::testonly::init_test_logger;
use near_undo_block::undo_block;

// Checks that a validator can undo its head block in the middle of an epoch, then produces blocks
// again after restart.
#[test]
fn test_undo_block_middle_of_epoch() {
    init_test_logger();

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new().validators(1, 0).epoch_length(epoch_length).build();
    let epoch_manager = env.validator().client().epoch_manager.clone();
    let genesis_height = env.shared_state.genesis.config.genesis_height;
    let transaction_validity_period = env.shared_state.genesis.config.transaction_validity_period;

    // Setup: stop the validator at the third block of the first epoch.
    env.validator_runner().run_until_head_height(genesis_height + 3);
    let validator_account = env.node_datas[0].account_id.clone();
    let identifier = env.node_datas[0].identifier.clone();
    let node_state = env.kill_node(&identifier);
    let mut chain_store =
        ChainStore::new(node_state.storage.hot_store.clone(), true, transaction_validity_period);
    let old_head = chain_store.head().unwrap();
    // The head is in the middle of an epoch.
    assert!(!epoch_manager.is_next_block_epoch_start(&old_head.prev_block_hash).unwrap());
    assert!(!epoch_manager.is_next_block_epoch_start(&old_head.last_block_hash).unwrap());

    // Apply: undo the head block.
    undo_block(&mut chain_store, &*epoch_manager).unwrap();

    // Check: the head is the previous block.
    let new_head = chain_store.head().unwrap();
    assert_eq!(new_head.last_block_hash, old_head.prev_block_hash);
    assert_eq!(new_head.height, old_head.height - 1);

    // Check: after restart the validator produces blocks past the old head.
    env.restart_node(&format!("{identifier}-restart"), node_state);
    env.runner_for_account(&validator_account).run_until_head_height(old_head.height + 1);
}

// Checks that a validator can undo its head block at the end of an epoch, then produces blocks
// again after restart.
#[test]
fn test_undo_block_end_of_epoch() {
    init_test_logger();

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new().validators(1, 0).epoch_length(epoch_length).build();
    let epoch_manager = env.validator().client().epoch_manager.clone();
    let genesis_height = env.shared_state.genesis.config.genesis_height;
    let transaction_validity_period = env.shared_state.genesis.config.transaction_validity_period;

    // Setup: stop the validator at the last block of the first epoch.
    env.validator_runner().run_until_head_height(genesis_height + 5);
    let validator_account = env.node_datas[0].account_id.clone();
    let identifier = env.node_datas[0].identifier.clone();
    let node_state = env.kill_node(&identifier);
    let mut chain_store =
        ChainStore::new(node_state.storage.hot_store.clone(), true, transaction_validity_period);
    let old_head = chain_store.head().unwrap();
    // The head is at the end of an epoch.
    assert!(epoch_manager.is_next_block_epoch_start(&old_head.last_block_hash).unwrap());

    // Apply: undo the head block.
    undo_block(&mut chain_store, &*epoch_manager).unwrap();

    // Check: the head is the previous block.
    let new_head = chain_store.head().unwrap();
    assert_eq!(new_head.last_block_hash, old_head.prev_block_hash);
    assert_eq!(new_head.height, old_head.height - 1);

    // Check: after restart the validator produces blocks past the old head.
    env.restart_node(&format!("{identifier}-restart"), node_state);
    env.runner_for_account(&validator_account).run_until_head_height(old_head.height + 1);
}

// Checks that a validator can undo its head block at the start of an epoch, then produces blocks
// again after restart.
#[test]
fn test_undo_block_start_of_epoch() {
    init_test_logger();

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new().validators(1, 0).epoch_length(epoch_length).build();
    let epoch_manager = env.validator().client().epoch_manager.clone();
    let genesis_height = env.shared_state.genesis.config.genesis_height;
    let transaction_validity_period = env.shared_state.genesis.config.transaction_validity_period;

    // Setup: stop the validator at the first block of the second epoch.
    env.validator_runner().run_until_head_height(genesis_height + 6);
    let validator_account = env.node_datas[0].account_id.clone();
    let identifier = env.node_datas[0].identifier.clone();
    let node_state = env.kill_node(&identifier);
    let mut chain_store =
        ChainStore::new(node_state.storage.hot_store.clone(), true, transaction_validity_period);
    let old_head = chain_store.head().unwrap();
    // The head is at the start of an epoch.
    assert!(epoch_manager.is_next_block_epoch_start(&old_head.prev_block_hash).unwrap());

    // Apply: undo the head block.
    undo_block(&mut chain_store, &*epoch_manager).unwrap();

    // Check: the head is the previous block.
    let new_head = chain_store.head().unwrap();
    assert_eq!(new_head.last_block_hash, old_head.prev_block_hash);
    assert_eq!(new_head.height, old_head.height - 1);

    // Check: after restart the validator produces blocks past the old head.
    env.restart_node(&format!("{identifier}-restart"), node_state);
    env.runner_for_account(&validator_account).run_until_head_height(old_head.height + 1);
}
