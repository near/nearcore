use crate::setup::builder::TestLoopBuilder;
use crate::utils::account::create_account_id;
use borsh::BorshDeserialize;
use near_async::time::Duration;
use near_chain::ChainStoreAccess;
use near_chain_configs::TrackedShardsConfig;
use near_o11y::testonly::init_test_logger;
use near_primitives::shard_layout::ShardUId;
use near_primitives::types::ShardId;
use near_store::DBCol;
use parking_lot::RwLock;
use std::collections::HashSet;
use std::sync::Arc;

#[spice_only_test]
fn test_spice_rotated_out_shard_keeps_memtrie_until_executed() {
    init_test_logger();

    // Setup: a node tracks a different shard each epoch, so at an epoch switch it stops tracking
    // the shard of the epoch that ends, and its apply results can arrive late.
    let epoch_length = 10;
    let num_shards: u64 = 3;
    let rotating = create_account_id("rotating");
    // The schedule repeats: in epoch `e` the node tracks shard `e % num_shards`.
    let schedule: Vec<Vec<ShardId>> =
        (0..num_shards).map(|shard_id| vec![ShardId::new(shard_id)]).collect();
    let apply_result_delay = Arc::new(RwLock::new(Duration::ZERO));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .num_shards(num_shards as usize)
        .epoch_length(epoch_length)
        .add_non_validator_client(&rotating)
        .config_modifier(move |config, index| {
            // Validators come first, so the rotating node is node 1.
            if index == 1 {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
            }
        })
        .spice_apply_result_delay_fn({
            let apply_result_delay = apply_result_delay.clone();
            let rotating = rotating.clone();
            move |account_id| {
                if account_id == &rotating { *apply_result_delay.read() } else { Duration::ZERO }
            }
        })
        .build();
    env.runner_for_account(&rotating).run_until_new_epoch();
    env.runner_for_account(&rotating).run_until_new_epoch();
    let (rotated_out_shard_uid, epoch_last_height) = {
        let node = env.node_for_account(&rotating);
        let head = node.head();
        let tracked =
            node.client().shard_tracker.tracked_shard_uids(&head.prev_block_hash).unwrap();
        let [rotated_out_shard_uid] = tracked[..] else { panic!("one tracked shard per epoch") };
        let epoch_start_height =
            node.client().epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
        (rotated_out_shard_uid, epoch_start_height + epoch_length - 1)
    };
    let next_epoch_start_height = epoch_last_height + 1;
    env.runner_for_account(&rotating).run_until_head_height(epoch_last_height - 1);

    // Apply: the result of the epoch's last apply arrives after the head enters the next epoch,
    // where the node no longer tracks the shard.
    let block_production_delay = env.validator().client().config.min_block_production_delay.get();
    // Longer than the two blocks up to the next epoch's first block.
    *apply_result_delay.write() = 3 * block_production_delay;
    env.runner_for_account(&rotating).run_until_head_height(next_epoch_start_height);
    let node = env.node_for_account(&rotating);
    let tracked =
        node.client().shard_tracker.tracked_shard_uids(&node.head().prev_block_hash).unwrap();
    // The head is in the next epoch, where the node no longer tracks the shard, while the result
    // of the epoch's last apply is still pending.
    assert!(!tracked.contains(&rotated_out_shard_uid));
    assert!(node.last_executed().height < epoch_last_height);
    // Check: the memtrie stays while the shard's last apply is pending.
    let tries = node.client().runtime_adapter.get_tries();
    assert!(tries.get_memtries(rotated_out_shard_uid).is_some());
    *apply_result_delay.write() = Duration::ZERO;

    // Check: the node executes past the epoch switch, and drops the memtrie of the shard it
    // rotated out of once its final execution head is in the next epoch.
    env.runner_for_account(&rotating)
        .run_until_final_execution_head_height(next_epoch_start_height);
    let node = env.node_for_account(&rotating);
    let tries = node.client().runtime_adapter.get_tries();
    assert!(tries.get_memtries(rotated_out_shard_uid).is_none());
    let tracked =
        node.client().shard_tracker.tracked_shard_uids(&node.head().prev_block_hash).unwrap();
    let [tracked_shard_uid] = tracked[..] else { panic!("one tracked shard per epoch") };
    assert!(tries.get_memtries(tracked_shard_uid).is_some());
}

#[spice_only_test]
fn test_spice_execution_catches_up_from_beyond_gc_window() {
    init_test_logger();

    // Setup: a node tracks a different shard each epoch and its chunk applies can be slowed.
    // GC removes the state of shards a node no longer tracks, so the node's execution must fall
    // more epochs behind its head than GC keeps.
    let epoch_length = 10;
    let gc_num_epochs_to_keep = 3;
    let lag_epochs = gc_num_epochs_to_keep + 1;
    // Each shard comes back only after the lag, so no catch-up of a shard replaces state the
    // lagging executor still applies.
    let num_shards = lag_epochs + 2;
    let lagging = create_account_id("lagging");
    // The schedule repeats: in epoch `e` the node tracks shard `e % num_shards`.
    let schedule: Vec<Vec<ShardId>> =
        (0..num_shards).map(|shard_id| vec![ShardId::new(shard_id)]).collect();
    let apply_delay: Arc<RwLock<Option<Duration>>> = Arc::new(RwLock::new(None));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .num_shards(num_shards as usize)
        .epoch_length(epoch_length)
        .gc_num_epochs_to_keep(gc_num_epochs_to_keep)
        .add_non_validator_client(&lagging)
        .config_modifier(move |config, index| {
            // Validators come first, so the validator is node 0 and the lagging node node 1.
            if index == 0 {
                // The validator keeps the data the lagging node fetches from it, which is up to
                // the lag behind.
                config.gc.gc_num_epochs_to_keep = lag_epochs + 1;
            } else {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
            }
        })
        .task_delay_fn({
            let apply_delay = apply_delay.clone();
            let lagging = lagging.clone();
            move |account_id, task_name| {
                if account_id == &lagging && task_name == "apply_chunks" {
                    *apply_delay.read()
                } else {
                    None
                }
            }
        })
        .build();
    // GC removes old shard state only once execution is past the epochs it keeps.
    env.validator_runner().run_until_head_height((gc_num_epochs_to_keep + 1) * epoch_length);

    // Apply: the lagging node's execution falls `lag_epochs` epochs behind its head, while its
    // head moves to new shards and GC passes epochs execution has not finished.
    let block_production_delay = env.validator().client().config.min_block_production_delay.get();
    // At most one block applied per two blocks produced.
    *apply_delay.write() = Some(2 * block_production_delay);
    let lag = lag_epochs * epoch_length;
    env.runner_for_account(&lagging).run_until(
        |node| node.head().height >= node.last_executed().height + lag,
        // The lag grows by one block per two blocks produced.
        4 * block_production_delay * lag as u32,
    );

    // Check: the lagging node keeps the memtries of the shards it tracks from its final execution
    // head's epoch to its head's.
    {
        let node = env.node_for_account(&lagging);
        let epoch_manager = node.client().epoch_manager.clone();
        let final_execution_head =
            node.client().chain.chain_store().spice_final_execution_head().unwrap();
        let head = node.head();
        let epoch_height_of =
            |epoch_id| epoch_manager.get_epoch_info(epoch_id).unwrap().epoch_height();
        let shard_layout = epoch_manager.get_shard_layout(&head.epoch_id).unwrap();
        let tries = node.client().runtime_adapter.get_tries();
        for epoch_height in
            epoch_height_of(&final_execution_head.epoch_id)..=epoch_height_of(&head.epoch_id)
        {
            let shard_id = ShardId::new(epoch_height % num_shards);
            let shard_uid = ShardUId::from_shard_id_and_layout(shard_id, &shard_layout);
            assert!(tries.get_memtries(shard_uid).is_some(), "no memtrie for {shard_uid}");
        }
    }
    *apply_delay.write() = None;

    // Check: once applies are fast again, the lagging node executes up to its head.
    let head_height = env.node_for_account(&lagging).head().height;
    env.runner_for_account(&lagging).run_until_executed_height(head_height);

    // Check: with execution caught up, the node keeps no memtrie of a shard it tracks in no epoch
    // from its final execution head's on, and GC leaves no State of a shard it tracks in no epoch
    // from the GC tail's on.
    env.runner_for_account(&lagging).run_until_new_epoch();
    env.runner_for_account(&lagging).run_until_new_epoch();
    let node = env.node_for_account(&lagging);
    let epoch_manager = node.client().epoch_manager.clone();
    let head = node.head();
    let shard_layout = epoch_manager.get_shard_layout(&head.epoch_id).unwrap();
    let epoch_height_of = |epoch_id| epoch_manager.get_epoch_info(epoch_id).unwrap().epoch_height();
    let head_epoch_height = epoch_height_of(&head.epoch_id);
    let shards_tracked_in_epochs = |first_epoch_height: u64| -> HashSet<ShardUId> {
        (first_epoch_height..=head_epoch_height + 1)
            .map(|epoch_height| {
                let shard_id = ShardId::new(epoch_height % num_shards);
                ShardUId::from_shard_id_and_layout(shard_id, &shard_layout)
            })
            .collect()
    };
    let final_execution_head =
        node.client().chain.chain_store().spice_final_execution_head().unwrap();
    let tries = node.client().runtime_adapter.get_tries();
    let shards_with_memtries: HashSet<ShardUId> = shard_layout
        .shard_uids()
        .filter(|shard_uid| tries.get_memtries(*shard_uid).is_some())
        .collect();
    // The next epoch's shard gets its memtrie once its catch-up finishes.
    let shards_tracked_since_final_execution_head =
        shards_tracked_in_epochs(epoch_height_of(&final_execution_head.epoch_id));
    assert!(
        shards_with_memtries.is_subset(&shards_tracked_since_final_execution_head),
        "memtries of {shards_with_memtries:?}, tracked since the final execution head: \
         {shards_tracked_since_final_execution_head:?}"
    );
    let chain_store = node.client().chain.chain_store();
    let tail_block_hash = chain_store.get_block_hash_by_height(node.tail()).unwrap();
    let tail_epoch_id = epoch_manager.get_epoch_id(&tail_block_hash).unwrap();
    let mut shards_with_state = HashSet::new();
    for (key, _) in chain_store.store().iter_raw_bytes(DBCol::State) {
        shards_with_state.insert(ShardUId::try_from_slice(&key[0..8]).unwrap());
    }
    let shards_tracked_since_tail = shards_tracked_in_epochs(epoch_height_of(&tail_epoch_id));
    assert!(
        shards_with_state.is_subset(&shards_tracked_since_tail),
        "state of {shards_with_state:?}, tracked since the GC tail: {shards_tracked_since_tail:?}"
    );
    assert!(shards_with_state.len() < num_shards as usize, "GC removed no shard state");
}

#[spice_only_test]
fn test_spice_execution_head_waits_for_shard_before_epoch_with_no_shards() {
    init_test_logger();

    // Setup: a node tracks shard 0 one epoch in three and no shard in the other two, and its
    // apply results can arrive late.
    let epoch_length = 10;
    let num_shards: u64 = 2;
    let rotating = create_account_id("rotating");
    // The schedule repeats: in epoch `e` the node tracks `schedule[e % 3]`.
    let schedule: Vec<Vec<ShardId>> = vec![vec![ShardId::new(0)], vec![], vec![]];
    let apply_result_delay = Arc::new(RwLock::new(Duration::ZERO));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .num_shards(num_shards as usize)
        .epoch_length(epoch_length)
        .add_non_validator_client(&rotating)
        .config_modifier(move |config, index| {
            // Validators come first, so the rotating node is node 1.
            if index == 1 {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
            }
        })
        .spice_apply_result_delay_fn({
            let apply_result_delay = apply_result_delay.clone();
            let rotating = rotating.clone();
            move |account_id| {
                if account_id == &rotating { *apply_result_delay.read() } else { Duration::ZERO }
            }
        })
        .build();
    // Run until the head is in an epoch where the node tracks shard 0.
    let (shard_uid, epoch_last_height) = loop {
        env.runner_for_account(&rotating).run_until_new_epoch();
        let node = env.node_for_account(&rotating);
        let head = node.head();
        let tracked =
            node.client().shard_tracker.tracked_shard_uids(&head.prev_block_hash).unwrap();
        if let [shard_uid] = tracked[..] {
            let epoch_start_height =
                node.client().epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
            break (shard_uid, epoch_start_height + epoch_length - 1);
        }
    };
    let next_epoch_start_height = epoch_last_height + 1;
    env.runner_for_account(&rotating).run_until_head_height(epoch_last_height - 1);

    // Apply: the results of the epoch's last applies arrive after the head enters the next
    // epoch, where the node tracks no shard and has nothing to apply.
    let block_production_delay = env.validator().client().config.min_block_production_delay.get();
    // Longer than the blocks it takes the final execution head to enter the next epoch.
    *apply_result_delay.write() = 4 * block_production_delay;
    env.runner_for_account(&rotating).run_until_head_height(next_epoch_start_height + 2);
    *apply_result_delay.write() = Duration::ZERO;

    // Check: the node applies shard 0 at the epoch's last block, and its final execution head
    // passes it only after that.
    env.runner_for_account(&rotating)
        .run_until_final_execution_head_height(next_epoch_start_height);
    let node = env.node_for_account(&rotating);
    let epoch_last_block_hash =
        node.client().chain.chain_store().get_block_hash_by_height(epoch_last_height).unwrap();
    assert!(node.client().chain.get_chunk_extra(&epoch_last_block_hash, &shard_uid).is_ok());
}
