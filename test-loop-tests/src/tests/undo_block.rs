use crate::setup::builder::TestLoopBuilder;
use near_chain::{ChainStore, ChainStoreAccess};
use near_o11y::testonly::init_test_logger;
use near_primitives::types::BlockHeight;
use near_undo_block::undo_block;

// Checks that a validator can undo its head block at `stop_height` blocks after genesis, then
// produces blocks again after restart.
fn test_undo_block(epoch_length: u64, stop_height: BlockHeight) {
    init_test_logger();

    // Warmup would run the chain past `stop_height` before the test starts.
    let mut env =
        TestLoopBuilder::new().validators(1, 0).epoch_length(epoch_length).skip_warmup().build();
    let epoch_manager = env.validator().client().epoch_manager.clone();
    let genesis_height = env.shared_state.genesis.config.genesis_height;
    let transaction_validity_period = env.shared_state.genesis.config.transaction_validity_period;

    // Setup: stop the validator at `stop_height`.
    env.validator_runner().run_until_head_height(genesis_height + stop_height);
    let validator_account = env.node_datas[0].account_id.clone();
    let identifier = env.node_datas[0].identifier.clone();
    let node_state = env.kill_node(&identifier);
    let mut chain_store =
        ChainStore::new(node_state.storage.hot_store.clone(), true, transaction_validity_period);
    let old_head = chain_store.head().unwrap();
    assert_eq!(old_head.height, genesis_height + stop_height);

    // Apply: undo the head block.
    undo_block(&mut chain_store, epoch_manager.as_ref()).unwrap();

    // Check: the head is the previous block.
    let new_head = chain_store.head().unwrap();
    assert_eq!(new_head.last_block_hash, old_head.prev_block_hash);
    assert_eq!(new_head.height, old_head.height - 1);

    // Check: after restart the validator produces blocks past the old head.
    env.restart_node(&format!("{identifier}-restart"), node_state);
    env.runner_for_account(&validator_account).run_until_head_height(old_head.height + 1);
}

#[test]
fn test_undo_block_middle_of_epoch() {
    // Stops at the third block of the first epoch.
    let epoch_length = 5;
    let stop_height = 3;
    test_undo_block(epoch_length, stop_height)
}

#[test]
fn test_undo_block_end_of_epoch() {
    // Stops at the last block of the first epoch.
    let epoch_length = 5;
    let stop_height = 5;
    test_undo_block(epoch_length, stop_height)
}

#[test]
fn test_undo_block_start_of_epoch() {
    // Stops at the first block of the second epoch.
    let epoch_length = 5;
    let stop_height = 6;
    test_undo_block(epoch_length, stop_height)
}
