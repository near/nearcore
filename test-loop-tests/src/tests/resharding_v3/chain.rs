use super::{
    ChainStateDebugPrint, INCREASED_EPOCH_LENGTH, InitialShardChecks, TWO_RESHARDINGS_EPOCH_LENGTH,
    TestReshardingParametersBuilder, TrieSanityChecks, account_in_right_child,
    get_base_shard_layout,
};
use crate::utils::resharding::AccountDeletedAfterSplit;
#[cfg(feature = "test_features")]
use near_client::client_actor::AdvProduceBlockHeightSelection;
use near_o11y::testonly::init_test_logger;
use std::collections::HashMap;

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default().build_test();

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
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_two_independent_splits() {
    init_test_logger();
    let second_resharding_boundary_account = "account2".parse().unwrap();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 2;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);

    // TODO(resharding) Adjust the deleted account check to work with two reshardings.
    let mut test = TestReshardingParametersBuilder::default()
        .second_resharding_boundary_account(Some(second_resharding_boundary_account))
        .epoch_length(TWO_RESHARDINGS_EPOCH_LENGTH)
        .build_test();
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_before() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .chunk_ranges_to_drop(HashMap::from([(1, -2..0)]))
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
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_after() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .chunk_ranges_to_drop(HashMap::from([(2, 0..2)]))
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
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_before_and_after() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .chunk_ranges_to_drop(HashMap::from([(0, -2..2)]))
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
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_all() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .chunk_ranges_to_drop(HashMap::from([(0, -1..2), (1, -3..0), (2, 0..3), (3, 0..1)]))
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
#[cfg(feature = "test_features")]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_resharding_block_in_fork() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(1)
        .num_producers(1)
        .num_validators(0)
        .num_rpcs(0)
        .num_archivals(0)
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

    // Fork the chain at the last block of the old shard layout.
    let resharding_height = test.run_until_resharding_block();
    let num_blocks_to_produce = 3;
    let only_valid_blocks = true;
    test.env.node_mut(0).client_actor().adv_produce_blocks_on(
        num_blocks_to_produce,
        only_valid_blocks,
        // To avoid double signing skip already produced height.
        AdvProduceBlockHeightSelection::SelectedHeightOnSelectedBlock {
            produced_block_height: resharding_height + 1,
            base_block_height: resharding_height - 1,
        },
    );

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// Scenario:
// Two double signed blocks B(height=15) and B'(height=15) processed in the order B -> B'.
// In this scenario the chain discards the resharding at B' and performs resharding at B.
#[cfg(feature = "test_features")]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_double_sign_resharding_block_first_fork() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(1)
        .num_producers(1)
        .num_validators(0)
        .num_rpcs(0)
        .num_archivals(0)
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

    // Fork the chain at the last block of the old shard layout.
    let resharding_height = test.run_until_resharding_block();
    let num_blocks_to_produce = 1;
    let only_valid_blocks = true;
    test.env.node_mut(0).client_actor().adv_produce_blocks_on(
        num_blocks_to_produce,
        only_valid_blocks,
        // In the double signing scenario we want a new block on top of prev block, with
        // consecutive height.
        AdvProduceBlockHeightSelection::NextHeightOnSelectedBlock {
            base_block_height: resharding_height - 1,
        },
    );

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// Scenario:
// Two double signed blocks B(height=15) and B'(height=15) and a third block C(height=19)
// processed in the order B -> B' -> C.
// In this scenario the chain discards the reshardings at B and B' and performs resharding at C.
#[cfg(feature = "test_features")]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_double_sign_resharding_block_last_fork() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(1)
        .num_producers(1)
        .num_validators(0)
        .num_rpcs(0)
        .num_archivals(0)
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

    // Fork the chain at the last block of the old shard layout.
    let resharding_height = test.run_until_resharding_block();
    let num_blocks_to_produce = 3;
    let only_valid_blocks = true;
    test.env.node_mut(0).client_actor().adv_produce_blocks_on(
        num_blocks_to_produce,
        only_valid_blocks,
        // In the double signing scenario we want a new block on top of prev block, with
        // consecutive height.
        AdvProduceBlockHeightSelection::NextHeightOnSelectedBlock {
            base_block_height: resharding_height - 1,
        },
    );

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}
