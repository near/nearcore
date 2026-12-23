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

fn should_recreate_child_memtrie(
    tries: &ShardTries,
    flat_store: &near_store::adapter::flat_store::FlatStoreAdapter,
    child_shards: &[ShardUId],
    shard_uid_pending_resharding: Option<&ShardUId>,
    shard_uid: &ShardUId,
) -> bool {
    (tries.should_load_memtrie(shard_uid) || shard_uid_pending_resharding == Some(shard_uid))
        && child_shards.contains(shard_uid)
        && matches!(
            flat_store.get_flat_storage_status(*shard_uid),
            FlatStorageStatus::Empty
                | FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
        )
}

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
    let chain_store_adapter = store.chain_store();
    let events_by_parent = ReshardingEventType::find_active_split_events_by_parent(
        epoch_manager,
        &chain_store_adapter,
        &store,
        tip,
    );
    if events_by_parent.is_empty() {
        tries.load_memtries_for_enabled_shards(
            tracked_shards,
            shard_uid_pending_resharding,
            true,
        )?;
        return Ok(());
    }

    let tip_shard_layout = epoch_manager.get_shard_layout(&tip.epoch_id)?;
    let flat_store = store.flat_store();
    let chunk_store = chain_store.chunk_store();
    let mut all_children_to_recreate = BTreeSet::new();
    let mut parent_plans: Vec<(
        ShardUId,
        Vec<ReshardingSplitShardParams>,
        Vec<ShardUId>,
        Vec<ShardUId>,
        bool,
    )> = Vec::new();

    for (parent_shard, candidates) in events_by_parent {
        if candidates.is_empty() {
            continue;
        }
        let child_shards: Vec<ShardUId> = candidates
            .iter()
            .flat_map(|c| c.children_shards())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let children_to_recreate: Vec<ShardUId> = tracked_shards
            .iter()
            .copied()
            .filter(|shard_uid| {
                should_recreate_child_memtrie(
                    tries,
                    &flat_store,
                    &child_shards,
                    shard_uid_pending_resharding,
                    shard_uid,
                )
            })
            .collect();
        all_children_to_recreate.extend(children_to_recreate.iter().copied());

        let in_parent_layout = tip_shard_layout.shard_uids().any(|u| u == parent_shard);
        let need_parent_at_resharding_block = in_parent_layout
            && (tries.should_load_memtrie(&parent_shard)
                || shard_uid_pending_resharding == Some(&parent_shard));
        let children_to_register: Vec<ShardUId> = if in_parent_layout {
            child_shards
                .iter()
                .copied()
                .filter(|child| {
                    children_to_recreate.contains(child)
                        || (need_parent_at_resharding_block
                            && candidates.iter().any(|ev| {
                                shard_tracker.cares_about_shard_this_or_next_epoch(
                                    &ev.resharding_block.hash,
                                    child.shard_id(),
                                )
                            }))
                })
                .collect()
        } else {
            children_to_recreate.clone()
        };

        if !children_to_register.is_empty() {
            parent_plans.push((
                parent_shard,
                candidates,
                children_to_recreate,
                children_to_register,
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
        children_to_register,
        need_parent_at_resharding_block,
    ) in parent_plans
    {
        if tries.get_memtries(parent_shard).is_none() {
            if let Err(err) = tries.load_memtrie(&parent_shard, None, true) {
                if need_parent_at_resharding_block {
                    return Err(err.into());
                }
                tracing::warn!(
                    target: "memtrie",
                    ?parent_shard,
                    ?children_to_recreate,
                    ?err,
                    "failed to load parent memtrie for startup child reconstruction; continuing without child memtries"
                );
                continue;
            }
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
            for (retain_mode, child_uid) in [
                (RetainMode::Left, event.left_child_shard),
                (RetainMode::Right, event.right_child_shard),
            ] {
                if !children_to_register.contains(&child_uid) {
                    continue;
                }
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

#[cfg(test)]
mod tests {
    use super::should_recreate_child_memtrie;
    use near_store::ShardUId;
    use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};
    use near_store::flat::{FlatStorageReshardingStatus, FlatStorageStatus};
    use near_store::test_utils::{TestTriesBuilder, create_test_store};

    #[test]
    fn recreating_child_includes_pending_resharding_when_memtries_disabled() {
        let store = create_test_store();
        let tries = TestTriesBuilder::new().with_store(store.clone()).build();
        let child = ShardUId { version: 3, shard_id: 1 };
        let sibling = ShardUId { version: 3, shard_id: 2 };
        assert!(!tries.should_load_memtrie(&child));

        let mut update = store.store_update();
        update.flat_store_update().set_flat_storage_status(
            child,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild),
        );
        update.flat_store_update().set_flat_storage_status(
            sibling,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild),
        );
        update.commit();

        let flat_store = store.flat_store();
        assert!(should_recreate_child_memtrie(
            &tries,
            &flat_store,
            &[child, sibling],
            Some(&child),
            &child,
        ));
        assert!(!should_recreate_child_memtrie(
            &tries,
            &flat_store,
            &[child, sibling],
            Some(&child),
            &sibling,
        ));
    }
}
