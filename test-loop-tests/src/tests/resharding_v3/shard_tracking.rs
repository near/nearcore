use super::{
    AllChunksIncludedCheck, ChainStateDebugPrint, DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT,
    INCREASED_EPOCH_LENGTH, INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT, InitialShardChecks,
    NEW_BOUNDARY_ACCOUNT, TRACKED_SHARD_SCHEDULE_NUM_EPOCHS_TO_WAIT, TWO_RESHARDINGS_EPOCH_LENGTH,
    TestReshardingParametersBuilder, TrieSanityChecks, account_in_right_child,
    get_base_shard_layout,
};
use crate::utils::resharding::{
    AccountDeletedAfterSplit, MoneyTransfersTraffic, TrackedShardSchedule,
    assert_only_shard_state_left, assert_parent_flat_storage_ready, delete_state_of_other_shards,
    shard_uid_at_head,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{AccountId, ShardId};
use std::collections::HashMap;

/// Returns the two child shard IDs that result from splitting a shard.
/// Child IDs are always deterministic: max_shard_id + 1 and max_shard_id + 2.
fn get_child_shard_ids(base_shard_layout: &ShardLayout) -> (ShardId, ShardId) {
    let max_shard_id = base_shard_layout.shard_ids().max().unwrap();
    (max_shard_id + 1, max_shard_id + 2)
}

/// Creates a `TrackedShardSchedule` from a sequence of shard IDs.
///
/// Converts each shard ID to a single-element vector (as required by `TrackedShardSchedule`),
/// extends the schedule by repeating the last entry `num_epochs_to_wait` times, and inserts
/// extra pre-resharding entries for dynamic resharding (where the new shard layout activates
/// 2 epochs later than static resharding).
fn make_tracked_shard_schedule(
    shard_sequence: Vec<ShardId>,
    num_epochs_to_wait: u64,
    client_index: usize,
) -> TrackedShardSchedule {
    let mut schedule = shard_sequence_to_schedule(shard_sequence, num_epochs_to_wait);
    if schedule.len() > 2 {
        let pre_resharding_entry = schedule[1].clone();
        schedule.insert(2, pre_resharding_entry.clone());
        schedule.insert(2, pre_resharding_entry);
    }
    TrackedShardSchedule { client_index, schedule }
}

// Takes a sequence of shard ids to track in consecutive epochs,
// repeats the last element `repeat_last_elem_count` times,
// and maps each element: |id| -> vec![id], to the format required by `TrackedShardSchedule`.
fn shard_sequence_to_schedule(
    mut shard_sequence: Vec<ShardId>,
    repeat_last_elem_count: u64,
) -> Vec<Vec<ShardId>> {
    shard_sequence.extend(
        std::iter::repeat(*shard_sequence.last().unwrap()).take(repeat_last_elem_count as usize),
    );
    shard_sequence.iter().map(|shard_id| vec![*shard_id]).collect()
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_two_splits_one_after_another_at_single_node() {
    init_test_logger();
    let first_resharding_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let second_resharding_boundary_account: AccountId = "account2".parse().unwrap();

    let base_shard_layout = get_base_shard_layout();
    let first_resharding_parent_shard_id =
        base_shard_layout.account_id_to_shard_id(&first_resharding_boundary_account);
    let second_resharding_parent_shard_id =
        base_shard_layout.account_id_to_shard_id(&second_resharding_boundary_account);

    // Child shard IDs are deterministic: first split produces max+1, max+2;
    // second split produces max+3, max+4.
    let max_shard_id = base_shard_layout.shard_ids().max().unwrap();
    let first_resharding_child_shard_id = max_shard_id + 1;
    let second_resharding_child_shard_id = max_shard_id + 3;

    // The two-splits schedule has more base entries than single-split tests, so use the increased
    // epoch count to ensure the schedule stabilizes before the builder's GC suffix validation.
    let num_epochs_to_wait = INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT;

    // Build tracked shard schedule aligned with resharding timeline.
    // With dynamic resharding, splits are delayed by ~2 extra epochs each due to the
    // two-epoch-delay mechanism, requiring extra schedule entries.
    let parent = vec![first_resharding_parent_shard_id];
    let child_and_next_parent =
        vec![first_resharding_child_shard_id, second_resharding_parent_shard_id];
    let final_child = vec![second_resharding_child_shard_id];
    // Epochs 0-3: original layout, track parent shard.
    // Epoch 4: first split takes effect, track child + second parent.
    // Epoch 5: between splits, same layout.
    // Epoch 6+: second split takes effect, track second child.
    let mut tracked_shard_schedule = vec![
        parent.clone(),
        parent.clone(),
        parent.clone(),
        parent,
        child_and_next_parent.clone(),
        child_and_next_parent,
        final_child.clone(),
    ];
    tracked_shard_schedule.extend(std::iter::repeat(final_child).take(num_epochs_to_wait as usize));
    let num_clients = 8;
    let tracked_shard_schedule = TrackedShardSchedule {
        client_index: (num_clients - 1) as usize,
        schedule: tracked_shard_schedule,
    };
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 2;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);

    // TODO(resharding) Adjust the deleted account check to work with two reshardings.
    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        // Make the test more challenging by enabling shard shuffling.
        .shuffle_shard_assignment_for_chunk_producers(true)
        .second_resharding_boundary_account(Some(second_resharding_boundary_account))
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .epoch_length(TWO_RESHARDINGS_EPOCH_LENGTH)
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
}

// Track parent shard before resharding, child shard after resharding, and then an unrelated shard forever.
// Eventually, the State column should only contain entries belonging to the last tracked shard.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_state_cleanup() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, child_shard_id, unrelated_shard_id];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // Genesis writes the state of every shard, so drop the shards this node does not track.
    let schedule_node = test.node(schedule_node_index);
    let first_tracked_shard_uid = shard_uid_at_head(&schedule_node, parent_shard_id);
    delete_state_of_other_shards(&schedule_node, first_tracked_shard_uid);

    test.run_until_node_epoch_height(schedule_node_index, num_epochs_to_wait);
    let schedule_node = test.node(schedule_node_index);
    let last_tracked_shard_uid = shard_uid_at_head(&schedule_node, unrelated_shard_id);
    assert_only_shard_state_left(&schedule_node, last_tracked_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

// Track parent shard before resharding, but do not track any child shard after resharding.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_do_not_track_children_after_resharding() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, unrelated_shard_id, unrelated_shard_id];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // Genesis writes the state of every shard, so drop the shards this node does not track.
    let schedule_node = test.node(schedule_node_index);
    let first_tracked_shard_uid = shard_uid_at_head(&schedule_node, parent_shard_id);
    delete_state_of_other_shards(&schedule_node, first_tracked_shard_uid);

    test.run_until_node_epoch_height(schedule_node_index, num_epochs_to_wait);
    let schedule_node = test.node(schedule_node_index);
    let last_tracked_shard_uid = shard_uid_at_head(&schedule_node, unrelated_shard_id);
    assert_only_shard_state_left(&schedule_node, last_tracked_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

// Track parent shard before resharding, and a child shard after resharding.
// Then do not track the child for 5 epochs and start tracking it again.
// We expect all parent state and mapping have been removed,
// then child shard was state synced without mapping.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_stop_track_child_for_5_epochs() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    let tracked_shard_sequence = vec![
        parent_shard_id,
        parent_shard_id,
        child_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        child_shard_id,
    ];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = TRACKED_SHARD_SCHEDULE_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // Genesis writes the state of every shard, so drop the shards this node does not track.
    let schedule_node = test.node(schedule_node_index);
    let first_tracked_shard_uid = shard_uid_at_head(&schedule_node, parent_shard_id);
    delete_state_of_other_shards(&schedule_node, first_tracked_shard_uid);

    test.run_until_node_epoch_height(schedule_node_index, num_epochs_to_wait);
    let schedule_node = test.node(schedule_node_index);
    let last_tracked_shard_uid = shard_uid_at_head(&schedule_node, child_shard_id);
    assert_only_shard_state_left(&schedule_node, last_tracked_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

// Track parent shard before resharding, and track the first child after resharding.
// Then track unrelated shard for 2 epochs, track the second child for one epoch,
// track unrelated shard for 2 epochs, and track the original (first) child again.
// We expect the mapping to parent to be preserved, because there were not enough
// epochs where we did not track any child for mapping to be removed.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_stop_track_child_for_5_epochs_with_sibling_in_between() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (left_child_id, right_child_id) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    let tracked_shard_sequence = vec![
        parent_shard_id,
        parent_shard_id,
        left_child_id,
        unrelated_shard_id,
        unrelated_shard_id,
        right_child_id,
        unrelated_shard_id,
        unrelated_shard_id,
        left_child_id,
    ];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = TRACKED_SHARD_SCHEDULE_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // Genesis writes the state of every shard, so drop the shards this node does not track.
    let schedule_node = test.node(schedule_node_index);
    let first_tracked_shard_uid = shard_uid_at_head(&schedule_node, parent_shard_id);
    delete_state_of_other_shards(&schedule_node, first_tracked_shard_uid);

    test.run_until_node_epoch_height(schedule_node_index, num_epochs_to_wait);
    let schedule_node = test.node(schedule_node_index);
    let last_tracked_shard_uid = shard_uid_at_head(&schedule_node, left_child_id);
    assert_only_shard_state_left(&schedule_node, last_tracked_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

// Sets up an extra node that doesn't track the parent, doesn't track the child in the first post-resharding
// epoch, and then tracks a child in the epoch after that. This checks that state sync works in that case.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_sync_child() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    let tracked_shard_sequence =
        vec![unrelated_shard_id, unrelated_shard_id, unrelated_shard_id, child_shard_id];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // Genesis writes the state of every shard, so drop the shards this node does not track.
    let schedule_node = test.node(schedule_node_index);
    let first_tracked_shard_uid = shard_uid_at_head(&schedule_node, unrelated_shard_id);
    delete_state_of_other_shards(&schedule_node, first_tracked_shard_uid);

    test.run_until_node_epoch_height(schedule_node_index, num_epochs_to_wait);
    let schedule_node = test.node(schedule_node_index);
    let last_tracked_shard_uid = shard_uid_at_head(&schedule_node, child_shard_id);
    assert_only_shard_state_left(&schedule_node, last_tracked_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

// Track parent shard before resharding, but do not track any child shard after resharding.
// This test verifies that resharding is completely skipped when no children are tracked.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_skip_when_no_children_tracked() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let parent_shard_uid = base_shard_layout.account_id_to_shard_uid(&split_boundary_account);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    // Track parent before resharding, then immediately switch to unrelated shard (no children tracked).
    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, unrelated_shard_id, unrelated_shard_id];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // The node tracks no child shard after the split, so its resharding is skipped and the parent
    // shard's flat storage stays ready.
    let resharding_height = test.run_until_resharding_block_on_node(schedule_node_index);
    let blocks_after_resharding_to_check = 4;
    test.run_until_node_height(
        schedule_node_index,
        resharding_height + blocks_after_resharding_to_check,
    );
    assert_parent_flat_storage_ready(&test.node(schedule_node_index), parent_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_track_all_shards() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .track_all_shards(true)
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(AllChunksIncludedCheck::new(initial_num_shards))
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_shard_shuffling() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_epochs_to_wait(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

/// This tests an edge case where we track the parent in the pre-resharding epoch, then we
/// track an unrelated shard in the first epoch after resharding, then we track a child of the resharding
/// in the next epoch after that. In that case we don't want to state sync because we can just perform
/// the resharding and continue applying chunks for the child in the first epoch post-resharding.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_shard_shuffling_untrack_then_track() {
    init_test_logger();
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);
    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, unrelated_shard_id, child_shard_id];
    let num_clients = 8;
    let schedule_node_index = (num_clients - 1) as usize;
    let num_epochs_to_wait = INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        schedule_node_index,
    );
    let initial_num_shards = base_shard_layout.num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());

    let mut test = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_clients(num_clients)
        .num_epochs_to_wait(num_epochs_to_wait)
        .tracked_shard_schedule(Some(tracked_shard_schedule))
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    // Genesis writes the state of every shard, so drop the shards this node does not track.
    let schedule_node = test.node(schedule_node_index);
    let first_tracked_shard_uid = shard_uid_at_head(&schedule_node, parent_shard_id);
    delete_state_of_other_shards(&schedule_node, first_tracked_shard_uid);

    test.run_until_node_epoch_height(schedule_node_index, num_epochs_to_wait);
    let schedule_node = test.node(schedule_node_index);
    let last_tracked_shard_uid = shard_uid_at_head(&schedule_node, child_shard_id);
    assert_only_shard_state_left(&schedule_node, last_tracked_shard_uid);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_shard_shuffling_intense() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let num_accounts = 8;
    let chunk_ranges_to_drop = HashMap::from([(0, -1..2), (1, -3..0), (2, -3..3), (3, 0..1)]);
    let money_transfers = MoneyTransfersTraffic::new(
        TestReshardingParametersBuilder::compute_initial_accounts(num_accounts),
    );

    let mut test = TestReshardingParametersBuilder::default()
        .num_accounts(num_accounts)
        .epoch_length(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .shuffle_shard_assignment_for_chunk_producers(true)
        .chunk_ranges_to_drop(chunk_ranges_to_drop)
        .on_each_request_node_block(money_transfers.block_action())
        .on_each_request_node_block(deleted_account.block_action())
        .on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards))
        .on_each_slowest_node_block(ChainStateDebugPrint::new())
        .on_each_slowest_node_block(trie_sanity_checks.block_action())
        .build_test();

    let setup_txs =
        [deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id)];
    test.wait_for_setup_transactions(&setup_txs);

    test.run_until_resharding_mapping_removed();

    assert!(money_transfers.num_submitted_transfers() > 0, "the money transfers never ran");
    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}
