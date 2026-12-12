pub mod event_type;
pub mod flat_storage_resharder;
pub mod manager;
pub mod resharding_actor;
pub mod trie_state_resharder;
pub mod types;

use crate::{ChainStore, ChainStoreAccess};
use event_type::{ReshardingEventType, ReshardingSplitShardParams};
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_primitives::block::Tip;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardUId;
use near_store::ShardTries;
use near_store::adapter::StoreAdapter;
use near_store::flat::{FlatStorageReshardingStatus, FlatStorageStatus};
use near_store::trie::mem::loading::apply_reachable_deltas_to_memtries;
use near_store::trie::ops::resharding::RetainMode;
use std::collections::BTreeSet;

/// Loads in-memory tries on chain startup, reconstructing child memtries from
/// a split parent shard when restarting before child flat storage is populated.
pub(crate) fn load_memtries_on_chain_startup(
    epoch_manager: &dyn EpochManagerAdapter,
    chain_store: &ChainStore,
    shard_tracker: &ShardTracker,
    tracked_shards: &[ShardUId],
    shard_uid_pending_resharding: Option<&ShardUId>,
    tip: &Tip,
    tries: &ShardTries,
) -> Result<(), Error> {
    let store = chain_store.store();
    let events_by_parent =
        ReshardingEventType::find_active_split_events_by_parent(epoch_manager, &store, tip);
    if events_by_parent.is_empty() {
        tries.load_memtries_for_enabled_shards(
            tracked_shards,
            shard_uid_pending_resharding,
            true,
        )?;
        return Ok(());
    }

    let flat_store = store.flat_store();
    let chunk_store = chain_store.chunk_store();
    let mut all_children_to_recreate = BTreeSet::new();
    let mut parent_plans: Vec<(
        ShardUId,
        Vec<ReshardingSplitShardParams>,
        Vec<ShardUId>,
        bool,
        bool,
    )> = Vec::new();

    for (parent_shard, candidates) in events_by_parent {
        let Some(rep) = candidates.first() else {
            continue;
        };
        let child_shards = rep.children_shards();
        let children_to_recreate: Vec<ShardUId> = tracked_shards
            .iter()
            .copied()
            .filter(|shard_uid| {
                tries.should_load_memtrie(shard_uid)
                    && child_shards.contains(shard_uid)
                    && matches!(
                        flat_store.get_flat_storage_status(*shard_uid),
                        FlatStorageStatus::Empty
                            | FlatStorageStatus::Resharding(
                                FlatStorageReshardingStatus::CreatingChild
                            )
                    )
            })
            .collect();
        all_children_to_recreate.extend(children_to_recreate.iter().copied());

        let at_resharding_block =
            candidates.iter().any(|event| tip.last_block_hash == event.resharding_block.hash);
        let need_parent_at_resharding_block = at_resharding_block
            && (tries.should_load_memtrie(&parent_shard)
                || shard_uid_pending_resharding == Some(&parent_shard));

        if !children_to_recreate.is_empty() || need_parent_at_resharding_block {
            parent_plans.push((
                parent_shard,
                candidates,
                children_to_recreate,
                at_resharding_block,
                need_parent_at_resharding_block,
            ));
        }
    }

    let direct_shards: Vec<ShardUId> = tracked_shards
        .iter()
        .copied()
        .filter(|shard_uid| !all_children_to_recreate.contains(shard_uid))
        .collect();
    tries.load_memtries_for_enabled_shards(&direct_shards, shard_uid_pending_resharding, true)?;

    for (
        parent_shard,
        candidates,
        children_to_recreate,
        at_resharding_block,
        need_parent_at_resharding_block,
    ) in parent_plans
    {
        if tries.get_memtries(parent_shard).is_none() {
            tries.load_memtrie(&parent_shard, None, true)?;
        }

        // Split memtries for all active fork candidates whose parent state root is
        // present in the loaded parent memtrie so pre-finality reorgs can resolve them.
        let mut min_resharding_height = None;
        for event in &candidates {
            let Ok(chunk_extra) =
                chunk_store.get_chunk_extra(&event.resharding_block.hash, &parent_shard)
            else {
                continue;
            };
            let parent_state_root = *chunk_extra.state_root();
            let has_parent_root = parent_state_root == CryptoHash::default()
                || tries
                    .get_memtries(parent_shard)
                    .is_some_and(|memtries| memtries.read().get_root(&parent_state_root).is_ok());
            if !has_parent_root {
                continue;
            }
            for retain_mode in [RetainMode::Left, RetainMode::Right] {
                let parent_trie = tries.get_trie_for_shard(parent_shard, parent_state_root);
                let trie_changes =
                    parent_trie.retain_split_shard(&event.boundary_account, retain_mode)?;
                tries.apply_memtrie_changes(
                    &trie_changes,
                    parent_shard,
                    event.resharding_block.height,
                );
            }
            min_resharding_height =
                Some(min_resharding_height.map_or(event.resharding_block.height, |h: u64| {
                    h.min(event.resharding_block.height)
                }));
        }

        let Some(min_height) = min_resharding_height else {
            if !children_to_recreate.is_empty() {
                tracing::warn!(
                    target: "memtrie",
                    ?parent_shard,
                    ?children_to_recreate,
                    "no split candidate parent state root matched loaded memtrie; falling back without child memtries"
                );
            }
            if !need_parent_at_resharding_block {
                tries.unload_memtrie(&parent_shard);
            }
            continue;
        };

        let children_to_register: Vec<ShardUId> = if at_resharding_block {
            candidates[0]
                .children_shards()
                .into_iter()
                .filter(|child| {
                    children_to_recreate.contains(child)
                        || (tries.should_load_memtrie(child)
                            && shard_tracker
                                .cares_about_shard(&tip.last_block_hash, child.shard_id()))
                })
                .collect()
        } else {
            children_to_recreate.clone()
        };

        tries.freeze_parent_memtrie_for_startup(
            parent_shard,
            children_to_register,
            need_parent_at_resharding_block,
        )?;

        for child_shard_uid in children_to_recreate {
            if let Some(memtries) = tries.get_memtries(child_shard_uid) {
                apply_reachable_deltas_to_memtries(
                    &store,
                    child_shard_uid,
                    &mut memtries.write(),
                    min_height,
                )?;
            }
        }
    }

    Ok(())
}
