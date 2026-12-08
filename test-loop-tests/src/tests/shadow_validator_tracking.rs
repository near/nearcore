use crate::setup::builder::TestLoopBuilder;
use crate::utils::account::{create_account_id, create_validator_ids};
use crate::utils::certification::assert_certification_kept_up;
use crate::utils::execution::{assert_caught_up_shards_applied, assert_execution_kept_up};
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_epoch_manager::EpochManagerAdapter;
use near_o11y::testonly::init_test_logger;
use near_primitives::types::{AccountId, EpochId, ShardId};
use std::collections::BTreeSet;

#[test]
fn test_shadow_validator_tracks_shards_after_restart() {
    init_test_logger();

    // Setup: three validators whose shards change every epoch, and a failover node that shadows
    // validator0.
    let epoch_length = 10;
    let validators = create_validator_ids(3);
    let [shadowed_validator, other_validator] = [validators[0].clone(), validators[1].clone()];
    let failover = create_account_id("failover");
    // Non-validator nodes come after the validators.
    let failover_index = validators.len();
    let tracked_validator = shadowed_validator.clone();
    let mut env = TestLoopBuilder::new()
        .validators(validators.len(), 0)
        .num_shards(3)
        .shuffle_shard_assignment_for_chunk_producers(true)
        .add_non_validator_client(&failover)
        // Serves state for every shard.
        .enable_rpc()
        .config_modifier(move |config, index| {
            if index == failover_index {
                config.tracked_shards_config =
                    TrackedShardsConfig::ShadowValidator(tracked_validator.clone());
            }
        })
        .epoch_length(epoch_length)
        .build();
    assert_eq!(env.node_datas[failover_index].account_id, failover);
    env.runner_for_account(&other_validator).run_for_number_of_blocks(epoch_length as usize);

    // Apply: stop the failover node for longer than the epoch sync horizon, so on restart it has
    // to sync state for the shards the shadowed validator tracks then. A node that far behind
    // resets its data first; test-loop does not do that reset, so the test starts the node with an
    // empty store.
    let identifier = env.get_node_data_by_account_id(&failover).identifier.clone();
    env.kill_node(&identifier);
    env.runner_for_account(&other_validator).run_for_number_of_blocks(3 * epoch_length as usize);
    let tracked_validator = shadowed_validator.clone();
    let node_state = env
        .node_state_builder()
        .account_id(&failover)
        .config_modifier(move |config| {
            config.tracked_shards_config =
                TrackedShardsConfig::ShadowValidator(tracked_validator.clone());
        })
        .build();
    let restarted_index = env.restart_node(&format!("{identifier}-restart"), node_state);
    let head_height = env.node_for_account(&other_validator).head().height;
    // Syncing takes longer than the default timeout, which only counts the blocks to catch up.
    env.node_runner(restarted_index)
        .run_until_head_height_with_timeout(head_height, Duration::seconds(60));

    // Check: in each of the next four epochs, the failover node has the chunks of exactly the
    // shards the shadowed validator tracks this or next epoch, and that validator's shard changes
    // between epochs.
    let epoch_manager = env.node(restarted_index).client().epoch_manager.clone();
    let mut shadowed_validator_shards = BTreeSet::new();
    for _ in 0..4 {
        env.node_runner(restarted_index).run_for_number_of_blocks(epoch_length as usize);
        let node = env.node(restarted_index);
        let block = node.head_block();
        let prev_hash = block.header().prev_hash();
        for chunk_header in block.chunks().iter() {
            let shard_id = chunk_header.shard_id();
            assert!(chunk_header.is_new_chunk(), "no new chunk of shard {shard_id}");
            let shadowed = epoch_manager
                .cares_about_shard_from_prev_block(prev_hash, &shadowed_validator, shard_id)
                .unwrap()
                || epoch_manager
                    .cares_about_shard_next_epoch_from_prev_block(
                        prev_hash,
                        &shadowed_validator,
                        shard_id,
                    )
                    .unwrap();
            let has_chunk = node.client().chain.get_chunk(&chunk_header.chunk_hash()).is_ok();
            assert_eq!(
                has_chunk,
                shadowed,
                "failover node has the chunk of shard {shard_id}: {has_chunk}, the shadowed \
                 validator tracks it this or next epoch: {shadowed}, at height {}",
                block.header().height()
            );
        }
        let epoch_id = block.header().epoch_id();
        shadowed_validator_shards.insert(validator_shard(
            epoch_manager.as_ref(),
            epoch_id,
            &shadowed_validator,
        ));
    }
    assert!(
        shadowed_validator_shards.len() > 1,
        "the shadowed validator's shard never changed: {shadowed_validator_shards:?}"
    );
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
    assert_caught_up_shards_applied(&env);
}

/// The one shard `account_id` tracks as a chunk producer in `epoch_id`.
fn validator_shard(
    epoch_manager: &dyn EpochManagerAdapter,
    epoch_id: &EpochId,
    account_id: &AccountId,
) -> ShardId {
    let shard_ids: Vec<ShardId> = epoch_manager
        .get_shard_layout(epoch_id)
        .unwrap()
        .shard_ids()
        .filter(|&shard_id| {
            epoch_manager.cares_about_shard_in_epoch(epoch_id, account_id, shard_id).unwrap()
        })
        .collect();
    let [shard_id] = shard_ids[..] else {
        panic!("{account_id} tracks {shard_ids:?} in {epoch_id:?}, expected one shard");
    };
    shard_id
}
