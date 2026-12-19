use super::event_type::{ReshardingEventType, ReshardingSplitShardParams};
use super::types::{ReshardingSender, ScheduleResharding};
use crate::metrics::RESHARDING_MEMTRIE_SPLIT_DURATION;
use crate::{ChainStore, ChainStoreAccess, ChainStoreUpdate};
use itertools::Itertools;
use near_async::messaging::CanSend;
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_primitives::block::{Block, Tip};
use near_primitives::congestion_info::CongestionInfo;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::StateRoot;
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_store::adapter::StoreAdapter;
use near_store::adapter::trie_store::get_shard_uid_mapping;
use near_store::flat::BlockInfo;
use near_store::trie::ops::resharding::RetainMode;
use near_store::trie::outgoing_metadata::ReceiptGroupsQueue;
use near_store::{ShardTries, ShardUId, Store, TrieAccess, TrieChanges};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Default)]
pub struct SplitShardTrieChanges {
    pub trie_changes: BTreeMap<ShardUId, TrieChanges>,
}

pub struct ReshardingManager {
    store: Store,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    resharding_sender: ReshardingSender,
}

impl ReshardingManager {
    pub fn new(
        store: Store,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        shard_tracker: ShardTracker,
        resharding_sender: ReshardingSender,
    ) -> Self {
        Self { store, epoch_manager, shard_tracker, resharding_sender }
    }

    /// Trigger resharding if shard layout changes after the given block.
    pub fn start_resharding(
        &mut self,
        chain_store_update: ChainStoreUpdate,
        block: &Block,
        shard_uid: ShardUId,
        tries: ShardTries,
    ) -> Result<(), Error> {
        let block_hash = block.hash();
        let block_height = block.header().height();
        let _span = tracing::debug_span!(
            target: "resharding", "start_resharding",
            ?block_hash, block_height, ?shard_uid)
        .entered();

        let prev_hash = block.header().prev_hash();
        let shard_layout = self.epoch_manager.get_shard_layout(&block.header().epoch_id())?;
        let next_epoch_id = self.epoch_manager.get_next_epoch_id_from_prev_block(prev_hash)?;
        let next_shard_layout = self.epoch_manager.get_shard_layout(&next_epoch_id)?;

        let is_next_block_epoch_start = self.epoch_manager.is_next_block_epoch_start(block_hash)?;
        if !is_next_block_epoch_start {
            return Ok(());
        }

        let will_shard_layout_change = shard_layout != next_shard_layout;
        if !will_shard_layout_change {
            tracing::debug!(target: "resharding", ?prev_hash, "prev block has the same shard layout, skipping");
            return Ok(());
        }

        if !next_shard_layout.resharding_supported() {
            tracing::debug!(target: "resharding", ?next_shard_layout, "resharding not supported for shard layout, skipping");
            return Ok(());
        }

        let block_info = BlockInfo {
            hash: *block.hash(),
            height: block.header().height(),
            prev_hash: *block.header().prev_hash(),
        };
        let resharding_event_type =
            ReshardingEventType::from_shard_layout(&next_shard_layout, block_info)?;
        match resharding_event_type {
            Some(ReshardingEventType::SplitShard(split_shard_event)) => {
                self.split_shard(
                    chain_store_update,
                    block,
                    shard_uid,
                    tries,
                    split_shard_event,
                    false,
                )?;
            }
            None => {
                tracing::warn!(target: "resharding", ?resharding_event_type, "unsupported resharding event type, skipping");
            }
        };
        Ok(())
    }

    pub fn split_shard(
        &self,
        chain_store_update: ChainStoreUpdate,
        block: &Block,
        shard_uid: ShardUId,
        tries: ShardTries,
        split_shard_event: ReshardingSplitShardParams,
        allow_resharding_without_memtries: bool,
    ) -> Result<SplitShardTrieChanges, Error> {
        if split_shard_event.parent_shard != shard_uid {
            let parent_shard = split_shard_event.parent_shard;
            tracing::debug!(target: "resharding", ?shard_uid, ?parent_shard, "shard does not match event parent shard, skipping");
            return Ok(Default::default());
        }

        let tracked_children_shards = self.tracked_children_for_split(&split_shard_event);

        if tracked_children_shards.is_empty() {
            tracing::debug!(target: "resharding", "not tracking any child shards, skipping");
            return Ok(Default::default());
        }

        // Create temporary children memtries by freezing parent memtrie and referencing it.
        // The child ShardUId mapping, ChunkExtra, trie nodes, and state transition data
        // are all staged into a single store update so they commit atomically; committing
        // the mapping separately and then crashing (e.g. OOM during retain_split_shard)
        // would leave orphaned mappings that no existing recovery path repairs.
        let trie_changes = self.process_memtrie_resharding_storage_update(
            chain_store_update,
            block,
            tries,
            &split_shard_event,
            &tracked_children_shards,
            allow_resharding_without_memtries,
        )?;

        // Trigger resharding by sending the event to the resharding actor.
        // This would subsequently trigger the resharding after resharding block is finalized.
        self.resharding_sender.send(ScheduleResharding { split_shard_event });

        Ok(trie_changes)
    }

    /// Re-runs the atomic shard split storage update on startup if the node crashed
    /// after committing the resharding block `R` at `tip` but before committing `split_shard`.
    /// Does not send `ScheduleResharding` because `resharding_sender` may still be unbound
    /// during `Chain::new`; the persisted event is picked up by `ReshardingActor::resume_on_startup`.
    pub fn recover_missing_split_on_startup(
        &self,
        chain_store: &mut ChainStore,
        tip: &Tip,
        parent_shard_uid: ShardUId,
        tries: ShardTries,
    ) -> Result<(), Error> {
        let block_hash = &tip.last_block_hash;
        if !self.epoch_manager.is_next_block_epoch_start(block_hash)? {
            return Ok(());
        }
        let next_epoch_id = self.epoch_manager.get_next_epoch_id(block_hash)?;
        let shard_layout = self.epoch_manager.get_shard_layout(&tip.epoch_id)?;
        let next_shard_layout = self.epoch_manager.get_shard_layout(&next_epoch_id)?;
        if shard_layout == next_shard_layout || !next_shard_layout.resharding_supported() {
            return Ok(());
        }
        // Only recover if this node actually processed the parent shard at R.
        match chain_store.get_chunk_extra(block_hash, &parent_shard_uid) {
            Ok(_) => {}
            Err(Error::DBNotFoundErr(_)) => return Ok(()),
            Err(err) => return Err(err),
        }
        let block_info =
            BlockInfo { hash: *block_hash, height: tip.height, prev_hash: tip.prev_block_hash };
        let Some(ReshardingEventType::SplitShard(split_shard_event)) =
            ReshardingEventType::from_shard_layout(&next_shard_layout, block_info)?
        else {
            return Ok(());
        };
        if split_shard_event.parent_shard != parent_shard_uid {
            return Ok(());
        }
        let tracked_children = self.tracked_children_for_split(&split_shard_event);
        if tracked_children.is_empty() {
            return Ok(());
        }
        let mut missing_child_chunk_extra = false;
        for child_uid in &tracked_children {
            match chain_store.get_chunk_extra(block_hash, child_uid) {
                Ok(_) => {}
                Err(Error::DBNotFoundErr(_)) => {
                    missing_child_chunk_extra = true;
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        if !missing_child_chunk_extra {
            return Ok(());
        }
        if tries.get_memtries(parent_shard_uid).is_none() {
            tries.load_memtrie(&parent_shard_uid, None, true)?;
        }
        let block = chain_store.get_block(block_hash)?;
        tracing::info!(
            target: "resharding",
            ?block_hash,
            block_height = tip.height,
            ?parent_shard_uid,
            ?tracked_children,
            "recovering missing shard split at resharding block on startup"
        );
        self.process_memtrie_resharding_storage_update(
            chain_store.store_update(),
            &block,
            tries,
            &split_shard_event,
            &tracked_children,
            false,
        )?;
        Ok(())
    }

    fn tracked_children_for_split(
        &self,
        split_shard_event: &ReshardingSplitShardParams,
    ) -> Vec<ShardUId> {
        split_shard_event
            .children_shards()
            .into_iter()
            .filter(|child_shard_uid| {
                self.shard_tracker.cares_about_shard_this_or_next_epoch(
                    &split_shard_event.resharding_block.hash,
                    child_shard_uid.shard_id(),
                )
            })
            .collect_vec()
    }

    /// Creates temporary memtries for new shards to be able to process them in the next epoch.
    /// Note this doesn't complete memtries resharding, proper memtries are to be created later.
    fn process_memtrie_resharding_storage_update(
        &self,
        mut chain_store_update: ChainStoreUpdate,
        block: &Block,
        tries: ShardTries,
        split_shard_event: &ReshardingSplitShardParams,
        tracked_children: &[ShardUId],
        allow_resharding_without_memtries: bool,
    ) -> Result<SplitShardTrieChanges, Error> {
        let block_hash = block.hash();
        let block_height = block.header().height();
        let ReshardingSplitShardParams {
            left_child_shard,
            right_child_shard,
            parent_shard: parent_shard_uid,
            boundary_account,
            ..
        } = split_shard_event;
        let _span = tracing::debug_span!(
            target: "resharding", "process_memtrie_resharding_storage_update",
            ?block_hash, block_height, ?parent_shard_uid)
        .entered();
        let _timer = RESHARDING_MEMTRIE_SPLIT_DURATION.start_timer();

        let parent_chunk_extra =
            self.store.chunk_store().get_chunk_extra(block_hash, parent_shard_uid)?;
        let mut store_update = self.store.trie_store().store_update();

        // Reshard the State column by setting the ShardUId mapping from children to
        // ancestor. Staged here — not committed separately — so the mapping lands in
        // the same atomic batch as the child ChunkExtra and trie nodes written below.
        let parent_shard_uid_prefix = get_shard_uid_mapping(&self.store, *parent_shard_uid);
        for &child_shard_uid in tracked_children {
            store_update.set_shard_uid_mapping(child_shard_uid, parent_shard_uid_prefix);
        }

        let mut split_shard_trie_changes = SplitShardTrieChanges::default();

        for (new_shard_uid, retain_mode) in
            [(left_child_shard, RetainMode::Left), (right_child_shard, RetainMode::Right)]
        {
            let parent_trie = tries
                .get_trie_for_shard(*parent_shard_uid, *parent_chunk_extra.state_root())
                .recording_reads_new_recorder();

            if !allow_resharding_without_memtries && !parent_trie.has_memtries() {
                tracing::error!(
                    ?block_hash,
                    ?parent_shard_uid,
                    "memtrie not loaded, cannot process memtrie resharding storage update"
                );
                return Err(Error::Other("Memtrie not loaded".to_string()));
            }

            tracing::info!(
                target: "resharding", ?new_shard_uid, ?retain_mode,
                "creating child trie by retaining nodes in parent memtrie"
            );

            // Get the congestion info for the child.
            // We need to record this as this is used later in ImplicitTransitionParams::Resharding chunk validation.
            let parent_epoch_id = block.header().epoch_id();
            let parent_shard_layout = self.epoch_manager.get_shard_layout(&parent_epoch_id)?;
            let parent_congestion_info = parent_chunk_extra.congestion_info();

            let child_epoch_id = self.epoch_manager.get_next_epoch_id(&block_hash)?;
            let child_shard_layout = self.epoch_manager.get_shard_layout(&child_epoch_id)?;
            let child_protocol_version =
                self.epoch_manager.get_epoch_protocol_version(&child_epoch_id)?;
            let child_congestion_info = Self::get_child_congestion_info(
                &parent_trie,
                &parent_shard_layout,
                parent_congestion_info,
                &child_shard_layout,
                new_shard_uid,
                retain_mode,
            )?;

            // Split the parent trie and create a new child trie. Save the trie nodes in store and memtrie.
            // Note that we only apply the insertions from the trie changes as we don't want to delete
            // nodes associated with retain_split_shard operation for the child.
            let trie_changes = parent_trie.retain_split_shard(boundary_account, retain_mode)?;
            tries.apply_insertions(&trie_changes, *parent_shard_uid, &mut store_update);
            tries.apply_memtrie_changes(&trie_changes, *parent_shard_uid, block_height);

            // Persist TrieChanges so that cold store can copy the resharding
            // insertions. We store only insertions (no deletions) because
            // deletions are not applied during resharding and would corrupt
            // GC refcounts.
            store_update.set_trie_changes(
                *new_shard_uid,
                block_hash,
                &trie_changes.insertions_only(),
            );

            let child_chunk_extra = Self::child_chunk_extra(
                &parent_chunk_extra,
                trie_changes.new_root,
                child_congestion_info,
                &child_shard_layout,
                new_shard_uid,
                child_protocol_version,
            );

            chain_store_update.save_chunk_extra(
                block_hash,
                &new_shard_uid,
                child_chunk_extra.into(),
            );
            chain_store_update.save_state_transition_data(
                *block_hash,
                new_shard_uid.shard_id(),
                parent_trie.recorded_storage(),
                CryptoHash::default(),
                // No contract code is accessed or deployed during resharding.
                // TODO(#11099): Confirm if sending no contracts is ok here.
                Default::default(),
            );

            tracing::info!(target: "resharding", ?new_shard_uid, ?trie_changes.new_root, "child trie created");

            split_shard_trie_changes.trie_changes.insert(*new_shard_uid, trie_changes);
        }

        // After committing the split changes, the parent trie has the state
        // root of both the children. Now we can freeze the parent memtrie and
        // copy it to the children.
        let parent_trie =
            tries.get_trie_for_shard(*parent_shard_uid, *parent_chunk_extra.state_root());
        if parent_trie.has_memtries() {
            tries.freeze_parent_memtrie(*parent_shard_uid, split_shard_event.children_shards())?;
        }

        // Persist the split parameters atomically alongside the shard UID mapping
        // and child ChunkExtra so a restart before ReshardingActor starts splitting
        // can re-schedule resharding without chain-history heuristics.
        let mut misc_update = self.store.store_update();
        ReshardingEventType::save_scheduled_split_event(&mut misc_update, split_shard_event);
        chain_store_update.merge(misc_update);
        chain_store_update.merge(store_update.into());
        chain_store_update.commit();

        Ok(split_shard_trie_changes)
    }

    /// Builds a child's chunk extra at a split from the parent's. Chunk producers and
    /// stateless validation both use it, so they agree on the child's first chunk header.
    /// From `SplitValidatorProposalsByChild`, the child keeps only the parent's validator
    /// proposals for its own accounts.
    // TODO(resharding): set all fields of `ChunkExtra`. Consider stronger typing. Clarify
    // where it should happen when `State` and `FlatState` update is implemented.
    pub fn child_chunk_extra(
        parent_chunk_extra: &ChunkExtra,
        child_state_root: StateRoot,
        child_congestion_info: CongestionInfo,
        child_shard_layout: &ShardLayout,
        child_shard_uid: &ShardUId,
        child_protocol_version: ProtocolVersion,
    ) -> ChunkExtra {
        let mut child_chunk_extra = parent_chunk_extra.clone();
        *child_chunk_extra.state_root_mut() = child_state_root;
        *child_chunk_extra.congestion_info_mut() = child_congestion_info;
        if ProtocolFeature::SplitValidatorProposalsByChild.enabled(child_protocol_version) {
            child_chunk_extra.retain_validator_proposals(|account_id| {
                child_shard_layout.account_id_to_shard_id(account_id) == child_shard_uid.shard_id()
            });
        }
        child_chunk_extra
    }

    pub fn get_child_congestion_info(
        parent_trie: &dyn TrieAccess,
        parent_shard_layout: &ShardLayout,
        parent_congestion_info: CongestionInfo,
        child_shard_layout: &ShardLayout,
        child_shard_uid: &ShardUId,
        retain_mode: RetainMode,
    ) -> Result<CongestionInfo, Error> {
        // Get the congestion info based on the parent shard.
        let mut child_congestion_info = Self::get_child_congestion_info_not_finalized(
            parent_trie,
            &parent_shard_layout,
            parent_congestion_info,
            retain_mode,
        )?;

        // Set the allowed shard based on the child shard.
        Self::finalize_allowed_shard(
            &child_shard_layout,
            child_shard_uid,
            &mut child_congestion_info,
        )?;

        Ok(child_congestion_info)
    }

    // Get the congestion info for the child shard. The congestion info can be
    // inferred efficiently from the combination of the parent shard's
    // congestion info and the receipt group metadata, that is available in the
    // parent shard's trie.
    fn get_child_congestion_info_not_finalized(
        parent_trie: &dyn TrieAccess,
        parent_shard_layout: &ShardLayout,
        parent_congestion_info: CongestionInfo,
        retain_mode: RetainMode,
    ) -> Result<CongestionInfo, Error> {
        // The left child contains all the delayed and buffered receipts from the
        // parent so it should have identical congestion info.
        if retain_mode == RetainMode::Left {
            return Ok(parent_congestion_info);
        }

        // The right child contains all the delayed receipts from the parent but it
        // has no buffered receipts. It's info needs to be computed by subtracting
        // the parent's buffered receipts from the parent's congestion info.
        let mut congestion_info = parent_congestion_info;
        for shard_id in parent_shard_layout.shard_ids() {
            let receipt_groups = ReceiptGroupsQueue::load(parent_trie, shard_id)?;
            let Some(receipt_groups) = receipt_groups else {
                continue;
            };

            let bytes = receipt_groups.total_size();
            let gas = receipt_groups.total_gas();

            congestion_info
                .remove_buffered_receipt_gas(gas)
                .expect("Buffered gas must not exceed congestion info buffered gas");
            congestion_info
                .remove_receipt_bytes(bytes)
                .expect("Buffered size must not exceed congestion info buffered size");
        }

        // The right child does not inherit any buffered receipts. The
        // congestion info must match this invariant.
        assert_eq!(congestion_info.buffered_receipts_gas(), 0);

        Ok(congestion_info)
    }

    fn finalize_allowed_shard(
        child_shard_layout: &ShardLayout,
        child_shard_uid: &ShardUId,
        congestion_info: &mut CongestionInfo,
    ) -> Result<(), Error> {
        let all_shards = child_shard_layout.shard_ids().collect_vec();
        let own_shard = child_shard_uid.shard_id();
        let own_shard_index = child_shard_layout
            .get_shard_index(own_shard)?
            .try_into()
            .expect("ShardIndex must fit in u64");
        // Please note that the congestion seed used during resharding is
        // different than the one used during normal operation. In runtime the
        // seed is set to the sum of shard index and block height. The block
        // height isn't easily available on all call sites which is why the
        // simplified seed is used. This is valid because it's deterministic and
        // resharding is a very rare event. However in a perfect world it should
        // be the same.
        // TODO - Use proper congestion control seed during resharding.
        let congestion_seed = own_shard_index;
        congestion_info.finalize_allowed_shard(own_shard, &all_shards, congestion_seed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ReshardingManager;
    use near_crypto::{KeyType, PublicKey};
    use near_primitives::bandwidth_scheduler::BandwidthRequests;
    use near_primitives::congestion_info::CongestionInfo;
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::ShardLayout;
    use near_primitives::types::chunk_extra::ChunkExtra;
    use near_primitives::types::validator_stake::ValidatorStake;
    use near_primitives::types::{AccountId, Balance, Gas, ProtocolVersion};
    use near_primitives::version::ProtocolFeature;
    use near_store::ShardUId;

    /// The shard below "test1" splits at "boundary". Returns the child layout and the
    /// parent's chunk extra, which holds a proposal for "alice" (left child) and "carol"
    /// (right child).
    fn split_with_proposal_in_each_child() -> (ShardLayout, ChunkExtra) {
        let base_shard_layout = ShardLayout::multi_shard(3, 3);
        let child_shard_layout =
            ShardLayout::derive_shard_layout(&base_shard_layout, "boundary".parse().unwrap());
        let proposals = ["alice", "carol"]
            .map(|account_id| {
                let public_key = PublicKey::empty(KeyType::ED25519);
                ValidatorStake::new(account_id.parse().unwrap(), public_key, Balance::from_near(1))
            })
            .to_vec();
        let parent_chunk_extra = ChunkExtra::new(
            &CryptoHash::default(),
            CryptoHash::default(),
            proposals,
            Gas::ZERO,
            Gas::ZERO,
            Balance::ZERO,
            Some(CongestionInfo::default()),
            BandwidthRequests::empty(),
            None,
        );
        (child_shard_layout, parent_chunk_extra)
    }

    fn child_proposal_accounts(
        parent_chunk_extra: &ChunkExtra,
        child_shard_layout: &ShardLayout,
        child_account: &str,
        protocol_version: ProtocolVersion,
    ) -> Vec<AccountId> {
        let child_shard_uid: ShardUId =
            child_shard_layout.account_id_to_shard_uid(&child_account.parse().unwrap());
        let child_chunk_extra = ReshardingManager::child_chunk_extra(
            parent_chunk_extra,
            CryptoHash::default(),
            CongestionInfo::default(),
            child_shard_layout,
            &child_shard_uid,
            protocol_version,
        );
        child_chunk_extra.validator_proposals().map(|p| p.account_id().clone()).collect()
    }

    #[test]
    fn test_child_keeps_only_own_validator_proposals() {
        let (layout, parent) = split_with_proposal_in_each_child();
        let version = ProtocolFeature::SplitValidatorProposalsByChild.protocol_version();

        // Check: each child keeps only the proposal of its own account.
        let alice: AccountId = "alice".parse().unwrap();
        let carol: AccountId = "carol".parse().unwrap();
        assert_eq!(child_proposal_accounts(&parent, &layout, "alice", version), vec![alice]);
        assert_eq!(child_proposal_accounts(&parent, &layout, "carol", version), vec![carol]);
    }

    #[test]
    fn test_child_chunk_extra_sets_state_root_and_congestion_info() {
        let (layout, parent) = split_with_proposal_in_each_child();
        let child_shard_uid = layout.account_id_to_shard_uid(&"alice".parse().unwrap());
        let child_state_root = CryptoHash::hash_bytes(b"child");
        let mut child_congestion_info = CongestionInfo::default();
        child_congestion_info.add_receipt_bytes(100).unwrap();
        let version = ProtocolFeature::SplitValidatorProposalsByChild.protocol_version();

        let child = ReshardingManager::child_chunk_extra(
            &parent,
            child_state_root,
            child_congestion_info,
            &layout,
            &child_shard_uid,
            version,
        );

        // Check: the child gets its own state root and congestion info, not the parent's.
        assert_eq!(child.state_root(), &child_state_root);
        assert_eq!(child.congestion_info(), child_congestion_info);
    }

    // TODO: delete once `MIN_SUPPORTED_PROTOCOL_VERSION` reaches
    // `SplitValidatorProposalsByChild`.
    #[test]
    fn test_child_keeps_all_validator_proposals_before_feature() {
        let (layout, parent) = split_with_proposal_in_each_child();
        let version = ProtocolFeature::SplitValidatorProposalsByChild.protocol_version() - 1;

        // Check: both children keep all of the parent's proposals.
        let all: Vec<AccountId> = vec!["alice".parse().unwrap(), "carol".parse().unwrap()];
        assert_eq!(child_proposal_accounts(&parent, &layout, "alice", version), all);
        assert_eq!(child_proposal_accounts(&parent, &layout, "carol", version), all);
    }
}
