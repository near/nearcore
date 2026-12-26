//! Collection of all resharding V3 event types.

use crate::resharding::trie_state_resharder::TrieStateResharder;
use borsh::{BorshDeserialize, BorshSerialize};
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block::Tip;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{AccountId, BlockHeight, EpochId};
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::trie_store::get_shard_uid_mapping;
use near_store::db::{
    SCHEDULED_RESHARDING_EVENT_PREFIX, scheduled_resharding_event_key,
    scheduled_resharding_event_parent_prefix,
};
use near_store::flat::{BlockInfo, FlatStorageReshardingStatus, FlatStorageStatus};
use near_store::{DBCol, ShardUId, Store, StoreUpdate};
use std::collections::{BTreeMap, BTreeSet};

/// Struct used to destructure a new shard layout definition into the resulting resharding event.
#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub enum ReshardingEventType {
    /// Split of a shard.
    SplitShard(ReshardingSplitShardParams),
}

#[derive(Debug, Clone, PartialEq, Eq, BorshSerialize, BorshDeserialize)]
pub struct ReshardingSplitShardParams {
    // Shard being split.
    pub parent_shard: ShardUId,
    // Child to the left of the account boundary.
    pub left_child_shard: ShardUId,
    // Child to the right of the account boundary.
    pub right_child_shard: ShardUId,
    /// The account at the boundary between the two children.
    pub boundary_account: AccountId,
    /// Hash of the last block having the old shard layout.
    pub resharding_block: BlockInfo,
}

impl ReshardingSplitShardParams {
    pub fn children_shards(&self) -> Vec<ShardUId> {
        vec![self.left_child_shard, self.right_child_shard]
    }
}

impl ReshardingEventType {
    /// Takes as input a [ShardLayout] definition and deduces which kind of resharding operation
    /// must be performed.
    ///
    /// # Args:
    /// * `next_shard_layout`: the new shard layout
    /// * `resharding_hash`: hash of the last block with the shard layout before `next_shard_layout`
    ///
    /// Returns a [ReshardingEventType] if exactly one resharding change is contained in
    /// `next_shard_layout`, otherwise returns `None`.
    pub fn from_shard_layout(
        next_shard_layout: &ShardLayout,
        resharding_block: BlockInfo,
    ) -> Result<Option<ReshardingEventType>, Error> {
        let log_and_error = |err_msg: &str| {
            tracing::error!(target: "resharding", ?next_shard_layout, err_msg);
            Err(Error::ReshardingError(err_msg.to_owned()))
        };

        // Resharding V3 supports shard layout V2 onwards.
        let (shards_split_map, boundary_accounts) = match next_shard_layout {
            ShardLayout::V0(_) | ShardLayout::V1(_) => {
                return log_and_error("unsupported shard layout!");
            }
            ShardLayout::V2(layout) => {
                let Some(shards_split_map) = layout.shards_split_map() else {
                    return log_and_error("ShardLayoutV2 must have a shards_split_map!");
                };
                (shards_split_map.clone(), layout.boundary_accounts())
            }
            ShardLayout::V3(layout) => (layout.recent_split(), layout.boundary_accounts()),
        };

        let mut event = None;

        // Look for a shard having exactly two children, to detect a split.
        for (parent_id, children_ids) in shards_split_map {
            match children_ids.len() {
                1 => {}
                2 => {
                    if event.is_some() {
                        return log_and_error("can't perform two reshardings at the same time!");
                    }
                    // Parent shard is no longer part of this shard layout.
                    //
                    // Please note the use of the next shard layout version.
                    // Technically speaking the current shard layout version
                    // should be used for the parent. However since
                    // ShardLayoutV2 the version is frozen so it is ok.
                    let parent_shard = ShardUId::new(next_shard_layout.version(), parent_id);
                    let left_child_shard =
                        ShardUId::from_shard_id_and_layout(children_ids[0], next_shard_layout);
                    let right_child_shard =
                        ShardUId::from_shard_id_and_layout(children_ids[1], next_shard_layout);
                    // Find the boundary account between the two children.
                    let Some(boundary_account_index) = next_shard_layout
                        .shard_ids()
                        .position(|id| id == left_child_shard.shard_id())
                    else {
                        return log_and_error(&format!(
                            "shard {left_child_shard} not found in shard layout"
                        ));
                    };
                    let boundary_account = boundary_accounts[boundary_account_index].clone();
                    event = Some(ReshardingEventType::SplitShard(ReshardingSplitShardParams {
                        parent_shard,
                        left_child_shard,
                        right_child_shard,
                        boundary_account,
                        resharding_block,
                    }));
                }
                _ => {
                    return log_and_error(&format!(
                        "invalid number of children for shard {parent_id}"
                    ));
                }
            }
        }

        // We may have found at least one resharding event by now.
        Ok(event)
    }

    /// Loads all scheduled `ReshardingSplitShardParams` persisted under `SCHEDULED_RESHARDING_EVENT_PREFIX`.
    pub fn load_scheduled_split_events(store: &Store) -> Vec<ReshardingSplitShardParams> {
        store
            .iter_prefix_ser::<ReshardingSplitShardParams>(
                DBCol::Misc,
                SCHEDULED_RESHARDING_EVENT_PREFIX,
            )
            .map(|(_, event)| event)
            .collect()
    }

    /// Loads scheduled `ReshardingSplitShardParams` persisted for `parent_shard`.
    pub fn load_scheduled_split_events_for_parent(
        store: &Store,
        parent_shard: ShardUId,
    ) -> Vec<ReshardingSplitShardParams> {
        let prefix = scheduled_resharding_event_parent_prefix(parent_shard);
        store
            .iter_prefix_ser::<ReshardingSplitShardParams>(DBCol::Misc, &prefix)
            .map(|(_, event)| event)
            .collect()
    }

    /// Persists `event` under its own `(parent_shard, resharding_block.hash)` key so concurrent
    /// fork commits and obsolete-candidate pruning never overwrite each other.
    pub fn save_scheduled_split_event(
        store_update: &mut StoreUpdate,
        event: &ReshardingSplitShardParams,
    ) {
        store_update.set(
            DBCol::Misc,
            &scheduled_resharding_event_key(event.parent_shard, &event.resharding_block.hash),
            &borsh::to_vec(event).unwrap(),
        );
    }

    /// Returns whether a scheduled split event is still pending or in progress
    /// (parent flat storage not yet cleaned up and at least one child tracked/resharding).
    pub fn is_split_active(store: &Store, params: &ReshardingSplitShardParams) -> bool {
        let flat_store = store.flat_store();
        let parent_active = matches!(
            flat_store.get_flat_storage_status(params.parent_shard),
            FlatStorageStatus::Ready(_)
                | FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
        );
        if !parent_active {
            return false;
        }
        params.children_shards().into_iter().any(|child| {
            get_shard_uid_mapping(store, child) != child
                || matches!(
                    flat_store.get_flat_storage_status(child),
                    FlatStorageStatus::Resharding(_)
                )
        })
    }

    /// Returns true if `params.resharding_block` is behind chain `tail` (e.g. after state sync)
    /// or `final_head` has reached/passed its height on a different canonical block.
    pub fn is_finalized_out(
        chain_store: &ChainStoreAdapter,
        params: &ReshardingSplitShardParams,
    ) -> bool {
        if params.resharding_block.height < chain_store.tail() {
            return true;
        }
        let Ok(final_head) = chain_store.final_head() else {
            return false;
        };
        params.resharding_block.height <= final_head.height
            && chain_store.get_block_hash_by_height(params.resharding_block.height).ok()
                != Some(params.resharding_block.hash)
    }

    /// Deletes all per-candidate scheduled resharding event keys for `parent_shard`.
    pub fn remove_scheduled_split_events_for_parent(
        store: &Store,
        store_update: &mut StoreUpdate,
        parent_shard: ShardUId,
    ) {
        let prefix = scheduled_resharding_event_parent_prefix(parent_shard);
        for (key, _) in store.iter_prefix(DBCol::Misc, &prefix) {
            store_update.delete(DBCol::Misc, &key);
        }
    }

    /// Returns true when the parent is still `Ready` while at least one child is already `Ready`
    /// (e.g. superseded via state sync or partial state).
    pub fn has_ready_child_with_ready_parent(
        store: &Store,
        params: &ReshardingSplitShardParams,
    ) -> bool {
        let flat_store = store.flat_store();
        matches!(
            flat_store.get_flat_storage_status(params.parent_shard),
            FlatStorageStatus::Ready(_)
        ) && params.children_shards().into_iter().any(|child| {
            matches!(flat_store.get_flat_storage_status(child), FlatStorageStatus::Ready(_))
        })
    }

    /// Returns true if a persisted scheduled split event is inactive, superseded by a `Ready`
    /// child while the parent is still `Ready`, or finalized out / behind chain `tail`.
    pub fn is_scheduled_event_obsolete(
        store: &Store,
        chain_store: &ChainStoreAdapter,
        params: &ReshardingSplitShardParams,
    ) -> bool {
        !Self::is_split_active(store, params)
            || Self::has_ready_child_with_ready_parent(store, params)
            || Self::is_finalized_out(chain_store, params)
    }

    /// Prunes inactive, superseded, or finalized-out scheduled event keys for `parent_shard`
    /// without touching other candidate keys.
    pub fn prune_scheduled_split_events_for_parent(
        store: &Store,
        chain_store: &ChainStoreAdapter,
        store_update: &mut StoreUpdate,
        parent_shard: ShardUId,
    ) {
        let prefix = scheduled_resharding_event_parent_prefix(parent_shard);
        for (key, event) in
            store.iter_prefix_ser::<ReshardingSplitShardParams>(DBCol::Misc, &prefix)
        {
            if Self::is_scheduled_event_obsolete(store, chain_store, &event) {
                store_update.delete(DBCol::Misc, &key);
            }
        }
    }

    /// Prunes inactive, superseded, or finalized-out scheduled event keys across all parents.
    pub fn prune_stale_scheduled_split_events(
        store: &Store,
        chain_store: &ChainStoreAdapter,
        store_update: &mut StoreUpdate,
    ) -> usize {
        let mut pruned = 0;
        for (key, event) in store.iter_prefix_ser::<ReshardingSplitShardParams>(
            DBCol::Misc,
            SCHEDULED_RESHARDING_EVENT_PREFIX,
        ) {
            if Self::is_scheduled_event_obsolete(store, chain_store, &event) {
                store_update.delete(DBCol::Misc, &key);
                pruned += 1;
            }
        }
        pruned
    }

    /// Collects parent `ShardUId`s from `epoch_id`'s shard layout, any persisted
    /// `TRIE_STATE_RESHARDING_STATUS_KEY`, and `DBCol::StateShardUIdMapping`.
    pub fn collect_candidate_parent_shards(
        epoch_manager: &dyn EpochManagerAdapter,
        store: &Store,
        epoch_id: &EpochId,
    ) -> BTreeSet<ShardUId> {
        let mut candidate_parents = BTreeSet::new();
        if let Ok(shard_layout) = epoch_manager.get_shard_layout(epoch_id) {
            candidate_parents.extend(shard_layout.get_split_parent_shard_uids());
        }
        if let Some(pending_parent) = TrieStateResharder::load_pending_parent_shard_uid(store) {
            candidate_parents.insert(pending_parent);
        }
        candidate_parents.extend(
            store
                .iter_ser::<ShardUId>(DBCol::StateShardUIdMapping)
                .map(|(_, parent_uid)| parent_uid),
        );
        candidate_parents
    }

    /// Returns all split parent shards currently in `FlatStorageReshardingStatus::SplittingParent`
    /// along with their reconstructed `ReshardingSplitShardParams` when available (used for stores
    /// left behind by an older binary without `SCHEDULED_RESHARDING_EVENT_PREFIX`).
    pub fn find_legacy_splitting_parents(
        epoch_manager: &dyn EpochManagerAdapter,
        store: &Store,
        tip: &Tip,
    ) -> Vec<(ShardUId, Option<ReshardingSplitShardParams>)> {
        let candidate_parents =
            Self::collect_candidate_parent_shards(epoch_manager, store, &tip.epoch_id);

        let flat_store = store.flat_store();
        let mut results = Vec::new();
        for parent_uid in candidate_parents {
            let FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                split_params,
            )) = flat_store.get_flat_storage_status(parent_uid)
            else {
                continue;
            };
            let event = split_params.resharding_blocks.first().and_then(|&resharding_block| {
                match Self::from_shard_layout(&split_params.shard_layout, resharding_block) {
                    Ok(Some(ReshardingEventType::SplitShard(event)))
                        if event.parent_shard == parent_uid =>
                    {
                        Some(event)
                    }
                    _ => None,
                }
            });
            results.push((parent_uid, event));
        }
        results
    }

    /// Picks the active pending split event for `parent_shard` (optionally constrained to
    /// `expected_height`), preferring the canonical chain and falling back to `SplittingParent`
    /// when upgrading from an older binary.
    pub fn find_active_split_event_for_parent(
        epoch_manager: &dyn EpochManagerAdapter,
        chain_store: &ChainStoreAdapter,
        store: &Store,
        tip: &Tip,
        parent_shard: ShardUId,
        expected_height: Option<BlockHeight>,
    ) -> Option<ReshardingSplitShardParams> {
        let active: Vec<_> = Self::load_scheduled_split_events_for_parent(store, parent_shard)
            .into_iter()
            .filter(|params| {
                Self::is_split_active(store, params)
                    && !Self::is_finalized_out(chain_store, params)
                    && expected_height.is_none_or(|height| params.resharding_block.height == height)
            })
            .collect();
        if let Some(chosen) = active
            .iter()
            .find(|params| {
                chain_store.get_block_hash_by_height(params.resharding_block.height).ok()
                    == Some(params.resharding_block.hash)
            })
            .cloned()
            .or_else(|| active.into_iter().next())
        {
            return Some(chosen);
        }

        Self::find_legacy_splitting_parents(epoch_manager, store, tip)
            .into_iter()
            .filter(|(uid, _)| *uid == parent_shard)
            .filter_map(|(_, event)| event)
            .find(|event| {
                Self::is_split_active(store, event)
                    && expected_height.is_none_or(|height| event.resharding_block.height == height)
            })
    }

    /// Collects all active split events grouped by `parent_shard`, falling back to legacy
    /// `SplittingParent` reconstruction when no persisted scheduled events are active.
    pub fn find_active_split_events_by_parent(
        epoch_manager: &dyn EpochManagerAdapter,
        chain_store: &ChainStoreAdapter,
        store: &Store,
        tip: &Tip,
    ) -> Vec<(ShardUId, Vec<ReshardingSplitShardParams>)> {
        let mut by_parent: BTreeMap<ShardUId, Vec<ReshardingSplitShardParams>> = BTreeMap::new();
        for event in Self::load_scheduled_split_events(store) {
            if Self::is_split_active(store, &event) && !Self::is_finalized_out(chain_store, &event)
            {
                by_parent.entry(event.parent_shard).or_default().push(event);
            }
        }
        for (parent_uid, maybe_event) in
            Self::find_legacy_splitting_parents(epoch_manager, store, tip)
        {
            if by_parent.contains_key(&parent_uid) {
                continue;
            }
            if let Some(event) = maybe_event {
                if Self::is_split_active(store, &event) {
                    by_parent.entry(parent_uid).or_default().push(event);
                }
            }
        }
        by_parent.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::ShardLayout;
    use near_primitives::types::{AccountId, ShardId};
    use near_store::ShardUId;
    use near_store::adapter::StoreUpdateAdapter;
    use std::collections::BTreeMap;

    /// Shorthand to create account ID.
    macro_rules! account {
        ($str:expr) => {
            $str.parse::<AccountId>().unwrap()
        };
    }

    /// Verify that the correct type of resharding is deduced from a new shard layout.
    #[test]
    fn parse_event_type_from_shard_layout() {
        let block = BlockInfo {
            hash: CryptoHash::hash_bytes(&[1]),
            height: 1,
            prev_hash: CryptoHash::hash_bytes(&[2]),
        };

        let s0 = ShardId::new(0);
        let s1 = ShardId::new(1);
        let s2 = ShardId::new(2);
        let s3 = ShardId::new(3);
        let s4 = ShardId::new(4);
        let s5 = ShardId::new(5);

        // Shard layouts V0 and V1 are rejected.
        #[allow(deprecated)]
        let layout_v0 = ShardLayout::v0(1, 0);
        #[allow(deprecated)]
        let layout_v1 =
            ShardLayout::v1(vec!["ccc".parse().unwrap(), "kkk".parse().unwrap()], None, 1);
        assert!(ReshardingEventType::from_shard_layout(&layout_v0, block).is_err());
        assert!(ReshardingEventType::from_shard_layout(&layout_v1, block).is_err());

        // No resharding is ok.
        let shards_split_map = BTreeMap::from([(s0, vec![s0])]);
        let layout = ShardLayout::v2(vec![], vec![s0], Some(shards_split_map));
        assert!(
            ReshardingEventType::from_shard_layout(&layout, block)
                .is_ok_and(|event| event.is_none())
        );

        // Single split shard is ok.
        let shards_split_map = BTreeMap::from([(s0, vec![s0]), (s1, vec![s2, s3])]);
        let layout = ShardLayout::v2(
            vec![account!("ff"), account!("pp")],
            vec![s0, s2, s3],
            Some(shards_split_map),
        );

        let event_type = ReshardingEventType::from_shard_layout(&layout, block).unwrap();
        assert_eq!(
            event_type,
            Some(ReshardingEventType::SplitShard(ReshardingSplitShardParams {
                parent_shard: ShardUId { version: 3, shard_id: 1 },
                left_child_shard: ShardUId { version: 3, shard_id: 2 },
                right_child_shard: ShardUId { version: 3, shard_id: 3 },
                resharding_block: block,
                boundary_account: account!("pp")
            }))
        );

        // Double split shard is not ok.
        let shards_split_map = BTreeMap::from([(s0, vec![s2, s3]), (s1, vec![s4, s5])]);
        let layout = ShardLayout::v2(
            vec![account!("ff"), account!("pp"), account!("ss")],
            vec![s2, s3, s4, s5],
            Some(shards_split_map),
        );
        assert!(ReshardingEventType::from_shard_layout(&layout, block).is_err());
    }

    #[test]
    fn scheduled_events_prune_finalized_out_and_tail_behind() {
        use near_primitives::utils::index_to_bytes;
        use near_store::db::{FINAL_HEAD_KEY, TAIL_KEY};
        use near_store::flat::FlatStorageReadyStatus;
        use near_store::test_utils::create_test_store;

        let store = create_test_store();
        let chain_store = store.chain_store();

        let base_layout = ShardLayout::single_shard();
        let parent_shard = ShardUId::single_shard();
        let boundary = account!("mm");
        let child_layout = ShardLayout::derive_shard_layout(&base_layout, boundary.clone());
        let children = child_layout.get_children_shards_uids(parent_shard.shard_id()).unwrap();

        let canonical_hash_10 = CryptoHash::hash_bytes(&[10]);
        let stale_fork_block = BlockInfo {
            hash: CryptoHash::hash_bytes(&[99]),
            height: 10,
            prev_hash: CryptoHash::hash_bytes(&[9]),
        };
        let future_block = BlockInfo {
            hash: CryptoHash::hash_bytes(&[15]),
            height: 15,
            prev_hash: CryptoHash::hash_bytes(&[14]),
        };
        let make_event = |resharding_block| ReshardingSplitShardParams {
            parent_shard,
            left_child_shard: children[0],
            right_child_shard: children[1],
            boundary_account: boundary.clone(),
            resharding_block,
        };
        let stale_fork = make_event(stale_fork_block);
        let canonical_pending = make_event(future_block);

        let mut store_update = store.store_update();
        store_update.flat_store_update().set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: stale_fork_block }),
        );
        store_update.trie_store_update().set_shard_uid_mapping(children[0], parent_shard);
        store_update.set_ser(DBCol::BlockMisc, TAIL_KEY, &1u64);
        store_update.set_ser(
            DBCol::BlockMisc,
            FINAL_HEAD_KEY,
            &Tip {
                height: 9,
                last_block_hash: CryptoHash::hash_bytes(&[9]),
                prev_block_hash: CryptoHash::hash_bytes(&[8]),
                epoch_id: EpochId::default(),
                next_epoch_id: EpochId::default(),
            },
        );
        ReshardingEventType::save_scheduled_split_event(&mut store_update, &stale_fork);
        store_update.commit();

        // Prepare an uncommitted prune update after `stale_fork` is finalized out, then commit a
        // concurrent save of `canonical_pending` before committing the prune. Pruning must only
        // delete `stale_fork` and leave `canonical_pending` intact.
        let mut store_update = store.store_update();
        store_update.set_ser(
            DBCol::BlockMisc,
            FINAL_HEAD_KEY,
            &Tip {
                height: 10,
                last_block_hash: canonical_hash_10,
                prev_block_hash: CryptoHash::hash_bytes(&[9]),
                epoch_id: EpochId::default(),
                next_epoch_id: EpochId::default(),
            },
        );
        store_update.set_ser(DBCol::BlockHeight, &index_to_bytes(10), &canonical_hash_10);
        store_update.commit();

        let mut prune_update = store.store_update();
        ReshardingEventType::prune_scheduled_split_events_for_parent(
            &store,
            &chain_store,
            &mut prune_update,
            parent_shard,
        );

        let mut save_update = store.store_update();
        ReshardingEventType::save_scheduled_split_event(&mut save_update, &canonical_pending);
        save_update.commit();

        prune_update.commit();

        assert!(ReshardingEventType::is_finalized_out(&chain_store, &stale_fork));
        assert!(!ReshardingEventType::is_finalized_out(&chain_store, &canonical_pending));
        assert_eq!(
            ReshardingEventType::load_scheduled_split_events_for_parent(&store, parent_shard),
            vec![canonical_pending.clone()]
        );

        // Simulate state sync resetting FINAL_HEAD to genesis while advancing TAIL past height 15.
        let mut store_update = store.store_update();
        store_update.set_ser(DBCol::BlockMisc, TAIL_KEY, &20u64);
        store_update.set_ser(
            DBCol::BlockMisc,
            FINAL_HEAD_KEY,
            &Tip {
                height: 0,
                last_block_hash: CryptoHash::default(),
                prev_block_hash: CryptoHash::default(),
                epoch_id: EpochId::default(),
                next_epoch_id: EpochId::default(),
            },
        );
        store_update.commit();

        assert!(ReshardingEventType::is_finalized_out(&chain_store, &canonical_pending));
        let mut store_update = store.store_update();
        ReshardingEventType::prune_scheduled_split_events_for_parent(
            &store,
            &chain_store,
            &mut store_update,
            parent_shard,
        );
        store_update.commit();
        assert!(
            ReshardingEventType::load_scheduled_split_events_for_parent(&store, parent_shard)
                .is_empty()
        );
    }

    #[test]
    fn scheduled_events_prune_when_parent_and_child_both_ready() {
        use near_store::db::TAIL_KEY;
        use near_store::flat::FlatStorageReadyStatus;
        use near_store::test_utils::create_test_store;

        let store = create_test_store();
        let chain_store = store.chain_store();

        let base_layout = ShardLayout::single_shard();
        let parent_shard = ShardUId::single_shard();
        let boundary = account!("mm");
        let child_layout = ShardLayout::derive_shard_layout(&base_layout, boundary.clone());
        let children = child_layout.get_children_shards_uids(parent_shard.shard_id()).unwrap();
        let resharding_block = BlockInfo {
            hash: CryptoHash::hash_bytes(&[15]),
            height: 15,
            prev_hash: CryptoHash::hash_bytes(&[14]),
        };
        let event = ReshardingSplitShardParams {
            parent_shard,
            left_child_shard: children[0],
            right_child_shard: children[1],
            boundary_account: boundary,
            resharding_block,
        };

        let mut store_update = store.store_update();
        store_update.flat_store_update().set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: resharding_block }),
        );
        store_update.flat_store_update().set_flat_storage_status(
            children[0],
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: resharding_block }),
        );
        store_update.trie_store_update().set_shard_uid_mapping(children[0], parent_shard);
        store_update.set_ser(DBCol::BlockMisc, TAIL_KEY, &1u64);
        ReshardingEventType::save_scheduled_split_event(&mut store_update, &event);
        store_update.commit();

        assert!(ReshardingEventType::is_split_active(&store, &event));
        assert!(ReshardingEventType::has_ready_child_with_ready_parent(&store, &event));
        assert!(ReshardingEventType::is_scheduled_event_obsolete(&store, &chain_store, &event));

        let mut store_update = store.store_update();
        ReshardingEventType::prune_scheduled_split_events_for_parent(
            &store,
            &chain_store,
            &mut store_update,
            parent_shard,
        );
        store_update.commit();
        assert!(
            ReshardingEventType::load_scheduled_split_events_for_parent(&store, parent_shard)
                .is_empty()
        );

        // Also verify `prune_stale_scheduled_split_events` clears it across parents.
        let mut store_update = store.store_update();
        ReshardingEventType::save_scheduled_split_event(&mut store_update, &event);
        store_update.commit();
        let mut store_update = store.store_update();
        assert_eq!(
            ReshardingEventType::prune_stale_scheduled_split_events(
                &store,
                &chain_store,
                &mut store_update
            ),
            1
        );
        store_update.commit();
        assert!(ReshardingEventType::load_scheduled_split_events(&store).is_empty());
    }

    #[test]
    fn find_legacy_splitting_parents_via_uid_mapping() {
        use near_async::time::Clock;
        use near_chain_configs::Genesis;
        use near_epoch_manager::EpochManager;
        use near_store::flat::ParentSplitParameters;
        use near_store::test_utils::create_test_store;

        let store = create_test_store();
        let s0 = ShardId::new(0);
        let base_layout = ShardLayout::v2(vec![], vec![s0], Some(BTreeMap::from([(s0, vec![s0])])));
        let genesis =
            Genesis::from_accounts(Clock::real(), vec![account!("aa")], 1, base_layout.clone());
        let epoch_manager = EpochManager::new_arc_handle(store.clone(), &genesis.config, None);

        let parent_shard = ShardUId::from_shard_id_and_layout(s0, &base_layout);
        let boundary = account!("mm");
        let new_layout = ShardLayout::derive_shard_layout(&base_layout, boundary.clone());
        let children = new_layout.get_children_shards_uids(parent_shard.shard_id()).unwrap();
        let resharding_block = BlockInfo {
            hash: CryptoHash::hash_bytes(&[42]),
            height: 42,
            prev_hash: CryptoHash::hash_bytes(&[41]),
        };

        let mut store_update = store.store_update();
        store_update.flat_store_update().set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                ParentSplitParameters {
                    left_child_shard: children[0],
                    right_child_shard: children[1],
                    shard_layout: new_layout,
                    resharding_blocks: vec![resharding_block],
                    flat_head: resharding_block,
                },
            )),
        );
        store_update.trie_store_update().set_shard_uid_mapping(children[0], parent_shard);
        store_update.commit();

        let tip = Tip {
            height: 50,
            last_block_hash: CryptoHash::hash_bytes(&[50]),
            prev_block_hash: CryptoHash::hash_bytes(&[49]),
            epoch_id: EpochId::default(),
            next_epoch_id: EpochId::default(),
        };
        let found = ReshardingEventType::find_legacy_splitting_parents(
            epoch_manager.as_ref(),
            &store,
            &tip,
        );
        assert_eq!(
            found,
            vec![(
                parent_shard,
                Some(ReshardingSplitShardParams {
                    parent_shard,
                    left_child_shard: children[0],
                    right_child_shard: children[1],
                    boundary_account: boundary,
                    resharding_block,
                })
            )]
        );
    }
}
