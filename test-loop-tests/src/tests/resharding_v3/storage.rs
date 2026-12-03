use super::{
    AllChunksIncludedCheck, ChainStateDebugPrint, INCREASED_EPOCH_LENGTH,
    INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT, InitialShardChecks, TestReshardingParametersBuilder,
    TrieSanityChecks, account_in_right_child, get_base_shard_layout,
};
use crate::utils::resharding::{
    AccountDeletedAfterSplit, StorageOperationsTraffic, gas_key_signer_for_account,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::types::{AccountId, Nonce};

/// Executes storage operations at every block height.
/// In particular, checks that storage gas costs are computed correctly during
/// resharding. Caught a bug with invalid storage costs computed during flat
/// storage resharding.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_storage_operations() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let sender_account: AccountId = "account1".parse().unwrap();
    let contract_in_parent: AccountId = "account4".parse().unwrap();
    let storage_traffic = StorageOperationsTraffic::new(sender_account, contract_in_parent.clone());

    let mut test = TestReshardingParametersBuilder::default()
        .delay_flat_state_resharding(2)
        .epoch_length(13)
        .build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&contract_in_parent),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(storage_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(AllChunksIncludedCheck::new(initial_num_shards));
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    test.run_until_resharding_mapping_removed();

    assert!(storage_traffic.num_submitted_calls() > 0, "the storage operations never ran");
    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_gas_key() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let left_account: AccountId = "account4".parse().unwrap();
    let right_account: AccountId = "account7".parse().unwrap();
    let left_nonces: Vec<Nonce> = vec![1, 2];
    let right_nonces: Vec<Nonce> = vec![3, 4];
    let num_blocks_after_resharding_to_check = 3;

    let mut test = TestReshardingParametersBuilder::default()
        .gas_key_account(&left_account, &left_nonces)
        .gas_key_account(&right_account, &right_nonces)
        .build_test();

    test.wait_for_setup_transactions(&[
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    test.run_until_first_block_after_resharding();
    let first_height_of_new_layout = test.request_node().head().height;
    test.run_until_node_height(
        test.request_node_index(),
        first_height_of_new_layout + num_blocks_after_resharding_to_check,
    );

    {
        let base_layout = get_base_shard_layout();
        let node = test.request_node();
        let new_layout =
            node.client().epoch_manager.get_shard_layout(&node.head().epoch_id).unwrap();
        assert_eq!(
            base_layout.account_id_to_shard_id(&left_account),
            base_layout.account_id_to_shard_id(&right_account),
            "left/right accounts must share the pre-split parent shard",
        );
        assert_ne!(
            new_layout.account_id_to_shard_id(&left_account),
            new_layout.account_id_to_shard_id(&right_account),
            "left/right accounts must land on different child shards after the split",
        );
        for (account, expected_nonces) in
            [(&left_account, &left_nonces), (&right_account, &right_nonces)]
        {
            let gas_key = gas_key_signer_for_account(account);
            let nonces =
                node.view_gas_key_nonces_query(account, &gas_key.public_key()).unwrap_or_else(
                    |err| panic!("gas-key row missing after resharding for {account}: {err:?}"),
                );
            assert_eq!(
                &nonces, expected_nonces,
                "gas-key nonces for {account} changed across resharding",
            );
        }
    }

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_load_memtrie() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks =
        TrieSanityChecks::new(expected_num_shards).without_memtries_for_tracked_shards();
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .load_memtries_for_tracked_shards(false)
        .build_test();

    test.wait_for_setup_transactions(&[
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_slower_post_processing_tasks() {
    // When there's a resharding task delay and single-shard tracking, the delay might be pushed out
    // even further because the resharding task might have to wait for the state snapshot to be made
    // before it can proceed, which might mean that flat storage won't be ready for the child shard for a whole epoch.
    // So we extend the epoch length a bit in this case.
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .delay_flat_state_resharding(2)
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build_test();

    test.wait_for_setup_transactions(&[
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_shard_shuffling_slower_post_processing_tasks() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_epochs_to_wait(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .delay_flat_state_resharding(2)
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build_test();

    test.wait_for_setup_transactions(&[
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}
