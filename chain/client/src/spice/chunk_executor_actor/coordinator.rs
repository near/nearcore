//! The chunk-executor coordinator: owns the per-shard executor registry, routes
//! upstream events to the per-shard executors, and runs the disk-driven
//! execution-head advance / block postprocessing.

use super::per_shard::{
    AppliedChunk, MissingReceiptProofs, PerShardChunkExecutor, PerShardDeps, is_canonical,
    is_catching_up, is_descendant_of_final_execution_head,
};
use crate::spice::data_distributor_actor::{
    NeedChange, SpiceDataDistributorAdapter, SpiceReceiptProofNeeds,
};
use crate::spice::data_manager::ReceiptProofId;
use near_async::futures::AsyncComputationSpawner;
use near_async::messaging::IntoSender as _;
use near_async::messaging::{CanSend, Handler, Sender};
use near_async::{MultiSend, MultiSenderFrom};
use near_chain::resharding::manager::ReshardingManager;
use near_chain::resharding::types::ReshardingSender;
use near_chain::spice::activation::{spice_enabled_at_head_on_startup, spice_enabled_for_block};
use near_chain::spice::block_application::{
    apply_block_postprocessing, apply_shard_postprocessing,
};
use near_chain::spice::chunk_application::ChunkPersistenceConfig;
use near_chain::spice::core::SpiceCoreReader;
use near_chain::spice::core_writer_actor::{ExecutionResultEndorsed, ProcessedBlock};
use near_chain::state_snapshot_actor::{SnapshotCallbacks, request_state_snapshot};
use near_chain::types::{RuntimeAdapter, Tip};
use near_chain::update_shard::ShardUpdateResult;
use near_chain::{ChainGenesis, ChainStore, Error};
use near_chain_configs::MutableValidatorSigner;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::client::SpiceChunkEndorsementMessage;
use near_network::types::{
    NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest, SnapshotHostEvent,
};
use near_primitives::block::Block;
use near_primitives::block_header::BlockHeader;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::sharding::ReceiptProof;
use near_primitives::types::{BlockHeight, NumBlocks, ShardId, SpiceChunkId};
use near_store::ShardUId;
use near_store::Store;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::iter;
use std::sync::Arc;
use tracing::instrument;

mod boundary;

pub struct ChunkExecutorActor {
    pub(crate) chain_store: ChainStoreAdapter,
    transaction_validity_period: NumBlocks,
    pub(crate) runtime_adapter: Arc<dyn RuntimeAdapter>,
    pub(crate) epoch_manager: Arc<dyn EpochManagerAdapter>,
    pub(crate) shard_tracker: ShardTracker,
    network_adapter: PeerManagerAdapter,
    apply_chunks_spawner: Arc<dyn AsyncComputationSpawner>,
    myself_sender: Sender<ExecutorApplyChunksDone>,
    pub(crate) core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
    data_distributor_adapter: SpiceDataDistributorAdapter,
    config: ChunkPersistenceConfig,
    /// Used to snapshot the state left behind by an epoch's first block, which is what state
    /// sync hands out for that epoch. `None` where the executor runs without a snapshot actor,
    /// as in some tests; whether the node takes snapshots at all is up to `StateSnapshotConfig`.
    snapshot_callbacks: Option<SnapshotCallbacks>,
    /// The last snapshot announced since this actor started. It is not persisted, so after a
    /// restart the current snapshot is announced again once its chunks are certified.
    advertised_snapshot: Option<CryptoHash>,
    /// Splits a shard once its executor applied the shard's last block before a resharding.
    resharding_manager: ReshardingManager,

    /// One executor per tracked shard, reconciled on every block. Keyed by
    /// `ShardUId` so per-shard state can't be conflated across shard layouts.
    /// Each owns its own network-receipt buffer (no coordinator-side receipt state).
    per_shard_executors: HashMap<ShardUId, PerShardChunkExecutor>,
    /// The final head's height when executors were last evicted: eviction runs when the final
    /// head moves, see [`Self::reconcile_tracked_shards`].
    last_eviction_height: BlockHeight,

    pub(crate) validator_signer: MutableValidatorSigner,
    pub(crate) core_reader: SpiceCoreReader,

    /// The blocks postprocessed since this actor started, in order.
    #[cfg(test)]
    pub(crate) postprocessed_blocks: Vec<CryptoHash>,
    /// TEST ONLY. Leaves the parents applied at their last block unsplit, as a crash between the
    /// apply's commit and the split's does.
    #[cfg(feature = "test_features")]
    pub adv_skip_split: bool,
}

/// Message with incoming unverified receipts corresponding to the block.
#[derive(Debug, PartialEq)]
pub struct ExecutorIncomingUnverifiedReceipts {
    /// Id the proof was delivered under.
    pub id: ReceiptProofId,
    pub receipt_proof: ReceiptProof,
}

#[derive(Debug)]
pub struct ExecutorApplyChunksDone {
    pub block_hash: CryptoHash,
    pub shard_uid: ShardUId,
    pub apply_result: Result<ShardUpdateResult, FailedToApplyChunkError>,
}

#[derive(Debug, thiserror::Error)]
#[error("failed to apply chunk")]
pub struct FailedToApplyChunkError {
    shard_id: ShardId,
    err: Error,
}

impl FailedToApplyChunkError {
    pub(crate) fn new(shard_id: ShardId, err: Error) -> Self {
        Self { shard_id, err }
    }
}

/// The client finished catching up shards for the next epoch.
#[derive(Debug)]
pub struct CatchupFinished;

/// The messages the client sends the chunk executor.
#[derive(Clone, MultiSend, MultiSenderFrom)]
pub struct ChunkExecutorSenderForClient {
    pub processed_block: Sender<ProcessedBlock>,
    pub catchup_finished: Sender<CatchupFinished>,
}

impl ChunkExecutorActor {
    pub fn new(
        store: Store,
        genesis: &ChainGenesis,
        runtime_adapter: Arc<dyn RuntimeAdapter>,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        shard_tracker: ShardTracker,
        network_adapter: PeerManagerAdapter,
        validator_signer: MutableValidatorSigner,
        apply_chunks_spawner: Arc<dyn AsyncComputationSpawner>,
        myself_sender: Sender<ExecutorApplyChunksDone>,
        core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
        data_distributor_adapter: SpiceDataDistributorAdapter,
        config: ChunkPersistenceConfig,
        snapshot_callbacks: Option<SnapshotCallbacks>,
        resharding_sender: ReshardingSender,
    ) -> Self {
        let core_reader =
            SpiceCoreReader::new(store.chain_store(), epoch_manager.clone(), genesis.gas_limit);
        // Spice reads/writes only through adapters; the `with_save_*` flags on
        // `ChainStore` gate its own write methods, which spice never calls
        // (writes go through `apply_chunk_postprocessing` with `ChunkPersistenceConfig`).
        let chain_store = store.chain_store();
        let last_eviction_height = chain_store
            .final_head()
            .map_or_else(|_| chain_store.get_genesis_height(), |final_head| final_head.height);
        let resharding_manager = ReshardingManager::new(
            store,
            epoch_manager.clone(),
            shard_tracker.clone(),
            resharding_sender,
        );
        Self {
            chain_store,
            transaction_validity_period: genesis.transaction_validity_period,
            runtime_adapter,
            epoch_manager,
            shard_tracker,
            network_adapter,
            apply_chunks_spawner,
            myself_sender,
            per_shard_executors: HashMap::new(),
            last_eviction_height,
            validator_signer,
            core_reader,
            data_distributor_adapter,
            core_writer_sender,
            config,
            snapshot_callbacks,
            advertised_snapshot: None,
            resharding_manager,
            #[cfg(test)]
            postprocessed_blocks: Vec::new(),
            #[cfg(feature = "test_features")]
            adv_skip_split: false,
        }
    }

    /// Snapshot of the construction-only deps shared with each per-shard executor.
    fn per_shard_deps(&self) -> PerShardDeps {
        PerShardDeps {
            runtime_adapter: self.runtime_adapter.clone(),
            epoch_manager: self.epoch_manager.clone(),
            shard_tracker: self.shard_tracker.clone(),
            network_adapter: self.network_adapter.clone(),
            core_writer_sender: self.core_writer_sender.clone(),
            data_distributor_adapter: self.data_distributor_adapter.clone(),
            config: self.config.clone(),
            validator_signer: self.validator_signer.clone(),
            core_reader: self.core_reader.clone(),
        }
    }

    /// Lazily construct the executor for `shard_uid`, cloning a `ChainStoreAdapter`
    /// and the shared deps from the coordinator only when the executor is absent
    /// (the hot reconcile path hits the already-present branch and clones nothing).
    fn get_or_create_per_shard_executor(
        &mut self,
        shard_uid: ShardUId,
    ) -> &mut PerShardChunkExecutor {
        if !self.per_shard_executors.contains_key(&shard_uid) {
            let executor = PerShardChunkExecutor::new(
                shard_uid,
                self.chain_store.clone(),
                self.per_shard_deps(),
                self.transaction_validity_period,
                self.apply_chunks_spawner.clone(),
                self.myself_sender.clone(),
            );
            self.per_shard_executors.insert(shard_uid, executor);
        }
        self.per_shard_executors.get_mut(&shard_uid).expect("inserted above when absent")
    }

    /// Find the executor that owns `shard_id`. Receipt routing identifies the
    /// destination shard by `ShardId` (from the receipt proof), but executors are
    /// keyed by `ShardUId`; within a single shard layout the two are 1:1.
    /// (Tracking multiple layouts at once — during resharding — is a later phase.)
    fn executor_for_shard_id(&mut self, shard_id: ShardId) -> Option<&mut PerShardChunkExecutor> {
        self.per_shard_executors
            .values_mut()
            .find(|executor| executor.shard_uid().shard_id() == shard_id)
    }

    /// The `ShardUId` for `shard_id` if this node tracks it this or next epoch as of
    /// `anchor`, which is read as a prev hash.
    fn tracked_shard_uid(
        &self,
        anchor: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<Option<ShardUId>, Error> {
        Ok(self
            .shard_tracker
            .tracked_shard_uids_this_or_next_epoch(anchor)?
            .into_iter()
            .find(|shard_uid| shard_uid.shard_id() == shard_id))
    }

    /// Create the destination shard's executor if this node tracks that shard as of
    /// both the source block and the head, so an early receipt is buffered rather than
    /// dropped: the push is not retried.
    /// TODO(spice-resharding): neither anchor is enough when the source block is in a
    /// different shard layout.
    fn create_executor_if_shard_tracked(
        &mut self,
        to_shard_id: ShardId,
        source_block: &CryptoHash,
    ) -> Result<(), Error> {
        if self.executor_for_shard_id(to_shard_id).is_some() {
            return Ok(());
        }
        let head = self.chain_store.head()?.last_block_hash;
        let anchor = match self.chain_store.get_block_header(source_block) {
            Ok(_) => *source_block,
            Err(Error::DBNotFoundErr(_)) => head,
            Err(err) => return Err(err),
        };
        let Some(shard_uid) = self.tracked_shard_uid(&anchor, to_shard_id)? else {
            return Ok(());
        };
        if anchor != head && self.tracked_shard_uid(&head, to_shard_id)?.is_none() {
            return Ok(());
        }
        self.get_or_create_per_shard_executor(shard_uid);
        Ok(())
    }

    /// Spawn executors for the shards `block` applies, those tracked this or next epoch, and
    /// return them. The this-or-next-epoch set matches the
    /// `should_apply_chunk(IncludeCatchupShards, ..)` gate the monolithic executor used: a shard
    /// rotating in next epoch must keep executing through the boundary so it can endorse,
    /// otherwise certification stalls at the rotation.
    ///
    /// When the final head moves, evict the executors of shards that no block from the final head
    /// up to the head applies, and tell the data distributor that the receipt proofs into them are
    /// no longer needed: the node applies them at no block from there on. A fork block can then
    /// never evict an executor the canonical chain needs. The apply-done handler's graceful-drop
    /// guard covers any in-flight apply that lands after eviction.
    fn reconcile_tracked_shards(&mut self, prev_hash: &CryptoHash) -> Result<Vec<ShardUId>, Error> {
        let tracked = self.shard_tracker.tracked_shard_uids_this_or_next_epoch(prev_hash)?;
        for shard_uid in &tracked {
            self.get_or_create_per_shard_executor(*shard_uid);
        }
        let final_head = self.chain_store.final_head()?;
        if final_head.height <= self.last_eviction_height {
            return Ok(tracked);
        }

        let mut applied = HashSet::new();
        for block_hash in iter::once(final_head.last_block_hash)
            .chain(self.chain_store.get_processed_descendants(&final_head)?)
        {
            applied.extend(self.shard_tracker.tracked_shard_uids_this_or_next_epoch(
                self.chain_store.get_block_header(&block_hash)?.prev_hash(),
            )?);
        }
        let shard_layout = self.epoch_manager.get_shard_layout_from_prev_block(prev_hash)?;

        let evicted: Vec<ShardUId> = self
            .per_shard_executors
            .iter()
            .filter(|(shard_uid, executor)| {
                let is_applied = applied.contains(shard_uid);
                // A split parent's executor stays until it applies its last block, after which
                // the coordinator splits it.
                let split_parent = !shard_layout.shard_uids().any(|uid| uid == **shard_uid);
                !is_applied && !(split_parent && executor.has_pending_work())
            })
            .map(|(shard_uid, _)| *shard_uid)
            .collect();
        for shard_uid in evicted {
            self.per_shard_executors.remove(&shard_uid);
            self.data_distributor_adapter.send(SpiceReceiptProofNeeds {
                to_shard: shard_uid.shard_id(),
                change: NeedChange::NoLongerNeeded,
            });
        }
        self.last_eviction_height = final_head.height;

        Ok(tracked)
    }

    /// Route a processed block: reconcile the tracked-shard set and hand the block to
    /// every tracked shard's executor (each drains its own receipt buffer for the
    /// parent block).
    #[instrument(target = "chunk_executor", level = "debug", skip_all, fields(%block_hash))]
    pub(crate) fn handle_processed_block(&mut self, block_hash: &CryptoHash) -> Result<(), Error> {
        // A block from a pre-spice epoch was already executed synchronously as part
        // of block processing and has no spice state to work from, so this returns
        // without touching it.
        if !spice_enabled_for_block(&self.chain_store, block_hash)? {
            self.bootstrap_last_pre_spice_block(block_hash)?;
            return Ok(());
        }
        let block = self.chain_store.get_block(block_hash)?;
        let prev_block_hash = *block.header().prev_hash();
        let tracked = self.reconcile_tracked_shards(&prev_block_hash)?;
        for shard_uid in &tracked {
            if let Some(executor) = self.per_shard_executors.get_mut(shard_uid) {
                let missing = executor.handle_processed_block(&block);
                send_missing_receipt_proofs(&self.data_distributor_adapter, missing);
            }
        }
        // A node tracking zero shards schedules no applies, so the apply-done
        // postprocess trigger never fires; postprocess the block here instead.
        if self.all_tracked_shards_applied(block_hash)? {
            self.postprocess_block(block_hash)?;
        }
        Ok(())
    }

    /// Parks again the canonical blocks after the sync block, up to the final execution head, in
    /// the executor of each shard this node has caught up for the next epoch. Only a shard that
    /// lost its parked blocks, to a restart, needs it, so it runs at startup and when a catchup
    /// finishes; the caller retries the parked blocks.
    fn replay_caught_up_shards(&mut self, block_hash: &CryptoHash) -> Result<(), Error> {
        let sync_hash = *self.epoch_manager.get_block_info(block_hash)?.epoch_first_block();
        if sync_hash == CryptoHash::default() {
            return Ok(());
        }
        let sync_header = self.chain_store.get_block_header(&sync_hash)?;
        self.replay_caught_up_shards_from(&sync_header)?;
        if sync_header.is_genesis() {
            return Ok(());
        }
        let prev_sync_hash =
            *self.epoch_manager.get_block_info(sync_header.prev_hash())?.epoch_first_block();
        if prev_sync_hash == CryptoHash::default() {
            return Ok(());
        }
        let prev_sync_header = self.chain_store.get_block_header(&prev_sync_hash)?;
        self.replay_caught_up_shards_from(&prev_sync_header)
    }

    fn replay_caught_up_shards_from(&mut self, sync_header: &BlockHeader) -> Result<(), Error> {
        let sync_hash = *sync_header.hash();
        if sync_header.is_genesis() || !sync_header.is_spice() {
            // No catchup syncs at genesis, and a pre-spice catchup applies the shard in block
            // processing.
            return Ok(());
        }
        let final_execution_head = self.chain_store.spice_final_execution_head()?;
        if final_execution_head.height <= sync_header.height() {
            // Here the final execution head is at or below the sync block, so every block after the
            // sync block is above it and is parked by normal processing or startup.
            return Ok(());
        }

        let chunk_store = self.chain_store.chunk_store();
        for (shard_uid, executor) in &mut self.per_shard_executors {
            // Skip a shard already replayed for this sync block, one tracked in the sync block's
            // epoch or applied at its parent, which is applied block by block, and one that has
            // applied the final execution head already.
            if executor.replayed_after_sync_block == Some(sync_hash)
                || self
                    .shard_tracker
                    .cares_about_shard(sync_header.prev_hash(), shard_uid.shard_id())
                || chunk_store.get_chunk_extra(sync_header.prev_hash(), shard_uid).is_ok()
                || chunk_store
                    .get_chunk_extra(&final_execution_head.last_block_hash, shard_uid)
                    .is_ok()
            {
                continue;
            }

            // State sync writes the chunk extra at the sync block last, after the shard's state,
            // flat storage and memtrie, but the shard is only caught up once its catchup is done.
            if chunk_store.get_chunk_extra(&sync_hash, shard_uid).is_err()
                || is_catching_up(
                    &self.chain_store,
                    self.epoch_manager.as_ref(),
                    sync_header,
                    shard_uid.shard_id(),
                )?
            {
                continue;
            }

            // The shard never applies a block at or below the sync block, which is final here.
            executor.parked_blocks.retain(|(height, _)| *height > sync_header.height());
            let mut block_hash = sync_hash;
            while block_hash != final_execution_head.last_block_hash {
                let Ok(next) = self.chain_store.get_next_block_hash(&block_hash) else {
                    break;
                };
                let Ok(header) = self.chain_store.get_block_header(&next) else {
                    break;
                };
                if header.height() > final_execution_head.height {
                    break;
                }

                executor.park_block(&header);
                block_hash = next;
            }

            executor.replayed_after_sync_block = Some(sync_hash);
        }

        Ok(())
    }

    /// Parks again the blocks of the shards caught up for the next epoch, which a restart loses,
    /// and retries every parked block, which no event about a parent does once a catchup finishes.
    /// Runs at startup and when a catchup finishes.
    pub(crate) fn retry_caught_up_shards(&mut self) {
        let result = self
            .chain_store
            .head()
            .and_then(|head| self.replay_caught_up_shards(&head.last_block_hash));
        if let Err(err) = result {
            tracing::error!(
                target: "chunk_executor",
                ?err,
                "failed to park again the blocks of caught-up shards",
            );
        }
        for executor in self.per_shard_executors.values_mut() {
            let missing = executor.try_apply_all_parked();
            send_missing_receipt_proofs(&self.data_distributor_adapter, missing);
        }
    }

    /// Route an apply-done callback to its source shard and return the outgoing
    /// receipt proofs it produced (for local-path fanout). A missing executor
    /// means the shard was evicted while an apply was in flight: log and drop.
    pub(crate) fn per_shard_apply_done(
        &mut self,
        msg: ExecutorApplyChunksDone,
    ) -> Vec<ReceiptProof> {
        let ExecutorApplyChunksDone { block_hash, shard_uid, apply_result } = msg;
        let Some(executor) = self.per_shard_executors.get_mut(&shard_uid) else {
            tracing::debug!(target: "chunk_executor", %block_hash, ?shard_uid, "apply done for untracked shard; dropping");
            return Vec::new();
        };
        match executor.handle_apply_chunks_done(block_hash, apply_result) {
            Ok(AppliedChunk { receipt_proofs, final_execution_head }) => {
                if let Some(height) = final_execution_head {
                    self.data_distributor_adapter.send(SpiceReceiptProofNeeds {
                        to_shard: shard_uid.shard_id(),
                        change: NeedChange::NoLongerNeededBelow(height),
                    });
                }
                // The just-applied block can make its children in this shard ready.
                // Cross-shard wakeup is handled by the fanout in `coordinator_post_apply`.
                let missing = executor.try_apply_children(&block_hash);
                send_missing_receipt_proofs(&self.data_distributor_adapter, missing);
                receipt_proofs
            }
            Err(err) => {
                tracing::error!(target: "chunk_executor", ?err, %block_hash, ?shard_uid, "per-shard apply postprocessing failed");
                Vec::new()
            }
        }
    }

    /// After a shard applies, progress its receiving shards (their incoming
    /// receipts are now on disk — local-path fanout), then postprocess the block
    /// once all its tracked shards are applied.
    pub(crate) fn coordinator_post_apply(
        &mut self,
        block_hash: &CryptoHash,
        shard_uid: ShardUId,
        outgoing_proofs: &[ReceiptProof],
    ) -> Result<(), Error> {
        // Before the tracking check: a node also splits a parent it applied as a shard caught up
        // for the next epoch.
        self.split_after_resharding_block(block_hash, shard_uid)?;
        self.try_progress_receiving_shards(block_hash, outgoing_proofs);
        // Block postprocessing follows the shards tracked this epoch: a shard caught up for the
        // next epoch also applies blocks they have postprocessed already, and postprocessing one
        // again would move the execution head metric back. A canonical block at or below the
        // final execution head is final, though, so such a shard's own flat head and memtrie roots
        // follow it. A fork the head passed is not.
        let header = self.chain_store.get_block_header(block_hash)?;
        if !self.shard_tracker.tracked_shard_uids(header.prev_hash())?.contains(&shard_uid) {
            if is_descendant_of_final_execution_head(&self.chain_store, &header)
                || !is_canonical(&self.chain_store, header.height(), header.hash())
            {
                return Ok(());
            }
            apply_shard_postprocessing(
                self.runtime_adapter.as_ref(),
                &self.chain_store,
                shard_uid,
                &header,
            );
            return Ok(());
        }
        // Each tracked shard's apply-done lands here; postprocess the block once all
        // of them are applied. `postprocess_block` is idempotent, so being driven here
        // repeatedly is harmless.
        if self.all_tracked_shards_applied(block_hash)? {
            self.postprocess_block(block_hash)?;
        }
        Ok(())
    }

    /// The children with an executor here of `shard_id`, if the block after `block_hash` starts
    /// a shard layout that splits it.
    fn split_children_with_executors(
        &mut self,
        shard_id: ShardId,
        block_hash: &CryptoHash,
    ) -> Result<Vec<ShardId>, Error> {
        let next_shard_layout = self.epoch_manager.get_shard_layout_from_prev_block(block_hash)?;
        let Some(children) = next_shard_layout.get_children_shards_ids(shard_id) else {
            return Ok(Vec::new());
        };
        if children == [shard_id] {
            return Ok(Vec::new());
        }
        Ok(children
            .into_iter()
            .filter(|child| self.executor_for_shard_id(*child).is_some())
            .collect())
    }

    /// Splits `shard_uid` if `block_hash` is its last block before a resharding that splits it,
    /// then retries the children's first blocks. Under spice this happens here, not in block
    /// postprocessing: the split works on the parent's state after `block_hash`, which exists only
    /// once that block is applied. It writes the children's chunk extras at `block_hash`, which
    /// their first applies read.
    fn split_after_resharding_block(
        &mut self,
        block_hash: &CryptoHash,
        shard_uid: ShardUId,
    ) -> Result<(), Error> {
        // A block the epoch manager never recorded, like a fork block a test only stores, ends no
        // epoch.
        match self.epoch_manager.is_next_block_epoch_start(block_hash) {
            Ok(true) => {}
            Ok(false) | Err(EpochError::MissingBlock(_)) => return Ok(()),
            Err(err) => return Err(err.into()),
        }
        let next_epoch_id = self.epoch_manager.get_next_epoch_id_from_prev_block(block_hash)?;
        let next_shard_layout = self.epoch_manager.get_shard_layout(&next_epoch_id)?;
        let Some(children) = next_shard_layout.get_children_shards_uids(shard_uid.shard_id())
        else {
            return Ok(());
        };
        if children == [shard_uid] {
            return Ok(());
        }
        #[cfg(feature = "test_features")]
        if self.adv_skip_split {
            return Ok(());
        }
        let block = self.chain_store.get_block(block_hash)?;
        let mut chain_store = ChainStore::new(
            self.chain_store.store(),
            self.config.save_trie_changes,
            self.transaction_validity_period,
        );
        self.resharding_manager.start_resharding(
            chain_store.store_update(),
            &block,
            shard_uid,
            self.runtime_adapter.get_tries(),
        )?;
        for child in children {
            if let Some(executor) = self.per_shard_executors.get_mut(&child) {
                let missing = executor.try_apply_children(block_hash);
                send_missing_receipt_proofs(&self.data_distributor_adapter, missing);
            }
        }
        Ok(())
    }

    /// Local-path fanout: the receipts `block_hash` sends in `outgoing_proofs` are already on disk,
    /// so retry the parked children of `block_hash` in each locally tracked receiving shard, and in
    /// its split children, which read the receipts naming a split parent.
    fn try_progress_receiving_shards(
        &mut self,
        block_hash: &CryptoHash,
        outgoing_proofs: &[ReceiptProof],
    ) {
        let destinations: HashSet<ShardId> =
            outgoing_proofs.iter().map(|proof| proof.1.to_shard_id).collect();
        for to_shard_id in destinations {
            let children = match self.split_children_with_executors(to_shard_id, block_hash) {
                Ok(children) => children,
                Err(err) => {
                    tracing::error!(target: "chunk_executor", ?err, %block_hash, ?to_shard_id, "failed to look up the split children of a receiving shard");
                    Vec::new()
                }
            };
            for shard_id in iter::once(to_shard_id).chain(children) {
                if let Some(executor) = self.executor_for_shard_id(shard_id) {
                    let missing = executor.try_apply_children(block_hash);
                    send_missing_receipt_proofs(&self.data_distributor_adapter, missing);
                }
            }
        }
    }

    /// Splits each parent applied at its last block before a resharding whose children have no
    /// chunk extra there: a crash between the apply's commit and the split's leaves it so, and the
    /// parent's executor does not apply that block again.
    fn resume_interrupted_splits(&mut self) -> Result<(), Error> {
        let final_execution_head = self.chain_store.spice_final_execution_head()?;
        let blocks = std::iter::once(final_execution_head.last_block_hash)
            .chain(self.chain_store.get_processed_descendants(&final_execution_head)?);
        for block_hash in blocks {
            if !self.epoch_manager.is_next_block_epoch_start(&block_hash)? {
                continue;
            }
            let epoch_id = self.epoch_manager.get_epoch_id(&block_hash)?;
            let next_shard_layout =
                self.epoch_manager.get_shard_layout_from_prev_block(&block_hash)?;
            for shard_uid in self.epoch_manager.get_shard_layout(&epoch_id)?.shard_uids() {
                let Some(children) =
                    next_shard_layout.get_children_shards_uids(shard_uid.shard_id())
                else {
                    continue;
                };
                let chunk_store = self.chain_store.chunk_store();
                let applied = |shard_uid: &ShardUId| match chunk_store
                    .get_chunk_extra(&block_hash, shard_uid)
                {
                    Ok(_) => Ok(true),
                    Err(Error::DBNotFoundErr(_)) => Ok(false),
                    Err(err) => Err(err),
                };
                if children == [shard_uid] || !applied(&shard_uid)? {
                    continue;
                }
                let mut children_applied = false;
                for child in &children {
                    children_applied |= applied(child)?;
                }
                if !children_applied {
                    self.split_after_resharding_block(&block_hash, shard_uid)?;
                }
            }
        }
        Ok(())
    }

    /// Disk-driven head recovery: walk canonical-next from `spice_execution_head`
    /// and postprocess each block whose tracked shards all have `ChunkExtra` on
    /// disk. Used on startup to recover from a crash between apply-commit and
    /// block postprocessing; the hot path postprocesses directly in
    /// `coordinator_post_apply`.
    fn advance_execution_head(&mut self) -> Result<(), Error> {
        loop {
            let head = self.chain_store.spice_execution_head()?.last_block_hash;
            let next = match self.chain_store.get_next_block_hash(&head) {
                Ok(hash) => hash,
                Err(Error::DBNotFoundErr(_)) => return Ok(()),
                Err(err) => return Err(err),
            };
            // `NextBlockHashes` is populated when headers are processed, so the
            // block content for `next` may not be on disk yet. Stop walking
            // until it arrives.
            match self.chain_store.get_block(&next) {
                Ok(_) => {}
                Err(Error::DBNotFoundErr(_)) => return Ok(()),
                Err(err) => return Err(err),
            };
            if !self.all_tracked_shards_applied(&next)? {
                return Ok(());
            }
            self.postprocess_block(&next)?;
        }
    }

    fn postprocess_block(&mut self, block_hash: &CryptoHash) -> Result<(), Error> {
        #[cfg(test)]
        self.postprocessed_blocks.push(*block_hash);
        let block = self.chain_store.get_block(block_hash)?;
        // Before `apply_block_postprocessing`, which is what advances the flat head: the
        // snapshot request freezes the flat heads where they are, at or below the sync block,
        // and once they have moved past it the snapshot could no longer reach the state it is
        // meant to hold.
        if let Err(err) = self.process_snapshot(&block) {
            tracing::error!(target: "state_snapshot", ?err, %block_hash, "failed to request a state snapshot");
        }
        apply_block_postprocessing(
            self.runtime_adapter.as_ref(),
            self.epoch_manager.as_ref(),
            &self.chain_store,
            &block,
        )?;
        // The final execution head may have moved past parked forks, which are then never applied.
        let final_execution_head = self.chain_store.spice_final_execution_head()?;
        for executor in self.per_shard_executors.values_mut() {
            executor.drop_forks_up_to(final_execution_head.height);
        }

        if let Err(err) = self.advertise_snapshot_if_certified() {
            tracing::error!(target: "state_snapshot", ?err, %block_hash, "failed to announce the state snapshot");
        }

        Ok(())
    }

    /// Announces the snapshot this node holds once the block it sits at has its chunks certified.
    fn advertise_snapshot_if_certified(&mut self) -> Result<(), Error> {
        let Some((sync_hash, shard_uids)) =
            self.runtime_adapter.get_tries().state_snapshot_hash_and_shards()
        else {
            return Ok(());
        };

        if self.advertised_snapshot == Some(sync_hash) {
            // No need to re-advertise the snapshot.
            return Ok(());
        }

        let header = self.chain_store.get_block_header(&sync_hash)?;
        if !header.is_spice() {
            // Without spice the snapshot is announced as soon as it is taken.
            return Ok(());
        }

        if !self.chain_store.are_chunks_certified(
            &sync_hash,
            shard_uids.iter().map(|shard_uid| shard_uid.shard_id()),
        ) {
            // Not every snapshotted chunk is certified yet.
            return Ok(());
        }

        let epoch_height =
            self.epoch_manager.get_epoch_height_from_prev_block(header.prev_hash())?;
        self.network_adapter.clone().into_sender().send(
            PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SnapshotHostEvent(
                SnapshotHostEvent::SnapshotCreated {
                    sync_hash,
                    epoch_height,
                    shards: shard_uids.iter().map(|uid| uid.shard_id.into()).collect(),
                },
            )),
        );
        self.advertised_snapshot = Some(sync_hash);
        tracing::info!(target: "state_snapshot", %sync_hash, "announced the state snapshot");

        Ok(())
    }

    /// Requests a state snapshot of the sync block of the epoch containing `block`'s last final
    /// block, unless that snapshot is already wanted or taken, or a flat head has already moved
    /// past the sync block.
    ///
    /// State sync for an epoch hands out the state that epoch's first block left behind.
    /// The snapshot is created here and announced to the network later, once
    /// the chunks are certified.
    fn process_snapshot(&self, block: &Arc<Block>) -> Result<(), Error> {
        let Some(snapshot_callbacks) = &self.snapshot_callbacks else { return Ok(()) };

        let last_final = self.chain_store.get_block_header(block.header().last_final_block())?;
        let Some(sync_hash) = self.chain_store.get_current_epoch_sync_hash(last_final.epoch_id())
        else {
            return Ok(());
        };

        let sync_header = self.chain_store.get_block_header(&sync_hash)?;
        if !sync_header.is_spice() {
            // At the activation epoch `last_final` still sits in the non-spice epoch, in which
            // case the snapshot is taken in the non-spice code path.
            return Ok(());
        }

        if self
            .runtime_adapter
            .get_flat_storage_manager()
            .max_flat_head_height()
            .is_some_and(|height| height > sync_header.height())
        {
            // The snapshot can no longer move the flat head back to the sync block.
            return Ok(());
        }

        let tries = self.runtime_adapter.get_tries();
        if tries.get_flat_storage_manager().snapshot_hash_wanted() == Some(sync_hash)
            || tries.store().get_state_snapshot_hash().ok() == Some(sync_hash)
        {
            return Ok(());
        }

        request_state_snapshot(
            snapshot_callbacks,
            self.epoch_manager.as_ref(),
            &self.shard_tracker,
            &self.chain_store,
            &tries,
            self.chain_store.get_block(&sync_hash)?,
        )
    }

    fn all_tracked_shards_applied(&self, block_hash: &CryptoHash) -> Result<bool, Error> {
        let prev_hash = *self.chain_store.get_block_header(block_hash)?.prev_hash();
        // Gate on shards tracked THIS epoch only: a shard tracked solely for the
        // next epoch has no current-epoch chunk extra and would stall the head.
        self.chain_store
            .are_chunks_applied(block_hash, self.shard_tracker.tracked_shard_uids(&prev_hash)?)
    }

    fn process_all_ready_blocks(&mut self) -> Result<(), Error> {
        let final_execution_head = self.chain_store.spice_final_execution_head()?;
        self.process_all_ready_blocks_from(&final_execution_head)
    }

    /// Park every block descending from `start` into its tracked shards' executors and try
    /// to drain, re-running the boundary bootstrap of any last pre-spice block among them.
    /// A freshly-started node catches up from disk; blocks not yet ready stay parked and are
    /// re-driven by apply-done fanout, incoming receipts, and chunk execution result
    /// endorsements.
    fn process_all_ready_blocks_from(&mut self, start: &Tip) -> Result<(), Error> {
        for block_hash in self.chain_store.get_processed_descendants(start)? {
            // A single bad block must not abort startup recovery for the whole chain;
            // log and continue. Normal runtime triggers (incoming receipts, chunk execution result
            // endorsements, apply-done fanout) re-drive it later.
            if let Err(err) = self.handle_processed_block(&block_hash) {
                tracing::error!(target: "chunk_executor", ?err, %block_hash, "failed to process block during startup recovery; skipping");
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn parked_blocks(&self, shard_id: ShardId) -> Vec<CryptoHash> {
        self.per_shard_executors
            .iter()
            .filter(|(shard_uid, _)| shard_uid.shard_id() == shard_id)
            .flat_map(|(_, executor)| executor.parked_block_hashes())
            .collect()
    }

    #[cfg(test)]
    pub fn park_block(&mut self, shard_uid: ShardUId, header: &BlockHeader) {
        self.get_or_create_per_shard_executor(shard_uid).park_block(header);
    }

    #[cfg(test)]
    pub fn pending_receipts_count(&self) -> usize {
        // Sum across per-shard trackers. Matches the old coordinator-side count
        // under a single-shard regime; may overcount under multi-shard since each
        // shard's tracker keys by source block independently.
        self.per_shard_executors.values().map(|executor| executor.buffered_receipts_count()).sum()
    }
}

impl near_async::messaging::Actor for ChunkExecutorActor {
    fn start_actor(&mut self, _ctx: &mut dyn near_async::futures::DelayedActionRunner<Self>) {
        if !cfg!(feature = "protocol_feature_spice") {
            return;
        }
        if !spice_enabled_at_head_on_startup(&self.chain_store) {
            // The head is still pre-spice, so startup does not resume from the spice execution
            // heads. A last pre-spice block past the last final block still needs its boundary
            // bootstrap re-run: its sends are not persisted.
            let result = self
                .chain_store
                .last_final_block_tip()
                .and_then(|start| self.process_all_ready_blocks_from(&start));
            if let Err(err) = result {
                tracing::error!(
                    target: "chunk_executor",
                    ?err,
                    "failed to re-run boundary bootstrap on startup",
                );
            }
            return;
        }
        // Recover after a crash between apply-commit and block postprocessing: walk
        // forward past anything already-applied on disk before scheduling fresh applies.
        // Idempotent — a clean restart with no pending postprocessing is a no-op.
        if let Err(err) = self.advance_execution_head() {
            tracing::error!(
                target: "chunk_executor",
                ?err,
                "failed to advance execution head on startup",
            );
        }
        if let Err(err) = self.resume_interrupted_splits() {
            tracing::error!(
                target: "chunk_executor",
                ?err,
                "failed to resume interrupted splits on startup",
            );
        }
        if let Err(err) = self.process_all_ready_blocks() {
            tracing::error!(
                target: "chunk_executor",
                ?err,
                "failed when trying to process all ready blocks on startup",
            );
        }
        self.retry_caught_up_shards();
    }
}

impl Handler<ExecutorIncomingUnverifiedReceipts> for ChunkExecutorActor {
    fn handle(&mut self, receipts: ExecutorIncomingUnverifiedReceipts) {
        let ExecutorIncomingUnverifiedReceipts {
            id: ReceiptProofId { source, to_shard: to_shard_id },
            receipt_proof,
        } = receipts;
        let block_hash = source.block_hash;
        tracing::debug!(
            target: "chunk_executor",
            %block_hash,
            ?receipt_proof,
            "received receipts",
        );
        // Route to the destination shard's executor, which owns the buffer for
        // receipts addressed to it.
        if let Err(err) = self.create_executor_if_shard_tracked(to_shard_id, &block_hash) {
            tracing::error!(target: "chunk_executor", ?err, %block_hash, ?to_shard_id, "failed to look up tracking for an incoming receipt");
        }
        // A proof from a split parent's last block names the parent. Without the parent's
        // executor, a child's executor stores it where both children read it.
        let children = match self.split_children_with_executors(to_shard_id, &block_hash) {
            Ok(children) => children,
            Err(err) => {
                tracing::error!(target: "chunk_executor", ?err, %block_hash, ?to_shard_id, "failed to look up the split children of an incoming receipt's shard");
                Vec::new()
            }
        };
        let receiving_shard_id = match children.first() {
            Some(child) if self.executor_for_shard_id(to_shard_id).is_none() => *child,
            _ => to_shard_id,
        };
        // TODO(spice-data-distribution): a dropped delivery is lost: the data manager
        // settled its commitment and does not re-deliver (#16275).
        let Some(executor) = self.executor_for_shard_id(receiving_shard_id) else {
            tracing::debug!(target: "chunk_executor", %block_hash, ?to_shard_id, "receipt for untracked shard; dropping");
            return;
        };
        match executor.handle_incoming_receipt(block_hash, receipt_proof) {
            Ok(missing) => send_missing_receipt_proofs(&self.data_distributor_adapter, missing),
            Err(err) => {
                tracing::error!(target: "chunk_executor", ?err, ?block_hash, "failed while handling incoming receipt");
            }
        }
        for child in children {
            if let Some(executor) = self.executor_for_shard_id(child) {
                let missing = executor.try_apply_children(&block_hash);
                send_missing_receipt_proofs(&self.data_distributor_adapter, missing);
            }
        }
    }
}

impl Handler<ProcessedBlock> for ChunkExecutorActor {
    // TODO(spice): Implement pub(crate) handle functions in ChunkExecutorActor that would return
    // errors/results and use them in tests to make sure we are testing correct errors.
    fn handle(&mut self, ProcessedBlock { block_hash }: ProcessedBlock) {
        if let Err(err) = self.handle_processed_block(&block_hash) {
            tracing::error!(target: "chunk_executor", ?err, ?block_hash, "failed to process block");
        }
    }
}

impl Handler<ExecutionResultEndorsed> for ChunkExecutorActor {
    fn handle(&mut self, ExecutionResultEndorsed { block_hash }: ExecutionResultEndorsed) {
        // A landed chunk execution result lets each shard verify receipts buffered
        // against this source block and unblock parked children gated on it.
        for executor in self.per_shard_executors.values_mut() {
            match executor.handle_execution_result_endorsed(&block_hash) {
                Ok(missing) => send_missing_receipt_proofs(&self.data_distributor_adapter, missing),
                Err(err) => {
                    tracing::error!(target: "chunk_executor", ?err, ?block_hash, "failed while handling execution result endorsed");
                }
            }
        }
    }
}

impl Handler<CatchupFinished> for ChunkExecutorActor {
    fn handle(&mut self, CatchupFinished: CatchupFinished) {
        self.retry_caught_up_shards();
    }
}

impl Handler<ExecutorApplyChunksDone> for ChunkExecutorActor {
    fn handle(&mut self, msg: ExecutorApplyChunksDone) {
        let block_hash = msg.block_hash;
        let shard_uid = msg.shard_uid;
        let outgoing_proofs = self.per_shard_apply_done(msg);
        if let Err(err) = self.coordinator_post_apply(&block_hash, shard_uid, &outgoing_proofs) {
            tracing::error!(target:"chunk_executor", ?err, ?block_hash, "failed to handle apply chunks done");
        }
    }
}

/// Tells the data distributor which receipt proofs a shard's executor misses.
fn send_missing_receipt_proofs(
    data_distributor_adapter: &SpiceDataDistributorAdapter,
    missing: MissingReceiptProofs,
) {
    let mut sources_by_destination: BTreeMap<ShardId, Vec<SpiceChunkId>> = BTreeMap::new();
    for ReceiptProofId { source, to_shard } in missing.ids {
        sources_by_destination.entry(to_shard).or_default().push(source);
    }
    for (to_shard, sources) in sources_by_destination {
        data_distributor_adapter
            .send(SpiceReceiptProofNeeds { to_shard, change: NeedChange::Needed(sources) });
    }
}
