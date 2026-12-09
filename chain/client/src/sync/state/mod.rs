pub mod chain_requests;
mod downloader;
mod network;
mod shard;
mod task_tracker;
mod util;

use crate::metrics;
use crate::sync::peers::{PeerAdvertisedHead, PeerSelector, SyncPeers};
use chain_requests::ChainSenderForStateSync;
use downloader::StateSyncDownloader;
use futures::future::BoxFuture;
use near_async::futures::{FutureSpawner, FutureSpawnerExt};
use near_async::messaging::{AsyncSender, IntoAsyncSender};
use near_async::time::{Clock, Duration, Utc};
use near_chain::chain::{ApplyChunksDoneSender, VerifyBlockHashAndSignatureResult};
use near_chain::types::RuntimeAdapter;
use near_chain::{
    Block, BlockHeader, BlockProcessingArtifact, Chain, Provenance, byzantine_assert,
};
use near_chain_configs::{StateSyncConfig, SyncConcurrency};
use near_chunks::logic::get_shards_cares_about_this_or_next_epoch;
use near_client_primitives::types::{ShardSyncStatus, StateSyncStatus};
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::client::StateRequestUpdate;
use near_network::types::{
    NetworkRequests, PeerManagerMessageRequest, PeerManagerMessageResponse, ReasonForBan,
};
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::state_part::{StatePart, StatePartIndex};
use near_primitives::state_sync::ShardStateSyncResponseHeader;
use near_primitives::types::{BlockHeight, ShardId};
use near_primitives::utils::MaybeValidated;
use near_store::Store;
use network::{StateSyncDownloadSourcePeer, StateSyncDownloadSourcePeerSharedState};
use parking_lot::Mutex;
use shard::{StateSyncShardHandle, run_state_sync_for_shard};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use task_tracker::{TaskHandle, TaskTracker};
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio_util::sync::CancellationToken;

/// Number of blocks past epoch_length that triggers stale sync hash detection.
///
/// During state sync, if a peer's verified height exceeds the sync hash block's
/// height + epoch_length + this threshold, the sync hash is stale and the node
/// restarts from epoch sync.
///
/// Must be large enough to account for epoch stretching due to missing blocks
/// and finality delays. Epoch boundaries require `last_finalized_height + 3
/// >= estimated_next_epoch_start`, so with sparse block production, epochs
/// can extend beyond epoch_length. A 100-block threshold is safe because a
/// false positive would require 100+ blocks without finality — a catastrophic
/// consensus failure, not normal missing blocks.
///
/// Under `test_features`, the threshold is lowered to 5 so tests with
/// epoch_length=10 can trigger stale sync hash detection without needing
/// hundreds of blocks.
#[cfg(not(feature = "test_features"))]
const STALE_SYNC_HASH_THRESHOLD: u64 = 100;
#[cfg(feature = "test_features")]
const STALE_SYNC_HASH_THRESHOLD: u64 = 5;

/// Above the returned height the sync hash is stale: the network has moved past
/// its epoch and no peer still serves its state parts.
pub fn sync_hash_stale_above_height(
    sync_hash_height: BlockHeight,
    epoch_length: u64,
) -> BlockHeight {
    sync_hash_height + epoch_length + STALE_SYNC_HASH_THRESHOLD
}

/// Module that manages state sync. Internally, it spawns multiple tasks to download state sync
/// headers and parts in parallel for the requested shards, but externally, all that it exposes
/// is a single `run` method that should be called periodically, returning that we're either
/// done or still in progress, while updating the externally visible status.
pub struct StateSync {
    clock: Clock,
    store: Store,
    future_spawner: Arc<dyn FutureSpawner>,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    runtime: Arc<dyn RuntimeAdapter>,

    /// Timeout for block requests during state sync.
    block_request_timeout: Duration,
    /// Who we asked for each state sync block, and when.
    last_sync_block_request: HashMap<CryptoHash, (PeerId, Utc)>,

    /// We keep a reference to this so that peer messages received about state sync can be
    /// given to the StateSyncDownloadSourcePeer.
    peer_source_state: Arc<Mutex<StateSyncDownloadSourcePeerSharedState>>,
    network_adapter: AsyncSender<PeerManagerMessageRequest, PeerManagerMessageResponse>,

    /// The main downloading logic.
    downloader: Arc<StateSyncDownloader>,

    /// Internal parallelization limiters as well as status tracker. We need a handle here to
    /// export statuses of the workers to the debug page.
    downloading_task_tracker: TaskTracker,
    computation_task_tracker: TaskTracker,

    /// Multi-sender to handle requests that must be performed on the thread that owns the Chain.
    chain_requests_sender: ChainSenderForStateSync,

    /// There is one entry in this map for each shard that is being synced.
    shard_syncs: HashMap<(CryptoHash, ShardId), StateSyncShardHandle>,

    /// Concurrency limits.
    concurrency_config: SyncConcurrency,
}

impl StateSync {
    /// Note: `future_spawner` is used to spawn futures that perform state sync tasks.
    /// However, there is internal limiting of parallelization as well (to make sure
    /// that we do not overload rocksdb, peers, or external storage), so it is
    /// preferred to pass in a spawner that has a lot of concurrency.
    pub fn new(
        clock: Clock,
        store: Store,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        runtime: Arc<dyn RuntimeAdapter>,
        network_adapter: AsyncSender<PeerManagerMessageRequest, PeerManagerMessageResponse>,
        block_request_timeout: Duration,
        p2p_timeout: Duration,
        retry_backoff: Duration,
        sync_config: &StateSyncConfig,
        chain_requests_sender: ChainSenderForStateSync,
        future_spawner: Arc<dyn FutureSpawner>,
        catchup: bool,
    ) -> Self {
        let peer_source_state =
            Arc::new(Mutex::new(StateSyncDownloadSourcePeerSharedState::default()));
        let peer_source = Arc::new(StateSyncDownloadSourcePeer {
            clock: clock.clone(),
            store: store.clone(),
            request_sender: network_adapter.clone(),
            request_timeout: p2p_timeout,
            state: peer_source_state.clone(),
        }) as Arc<dyn StateSyncDownloadSource>;

        let downloading_task_tracker =
            TaskTracker::new(usize::from(sync_config.concurrency.peer_downloads));
        let downloader = Arc::new(StateSyncDownloader {
            clock: clock.clone(),
            store: store.clone(),
            source: peer_source,
            header_validation_sender: chain_requests_sender.clone().into_async_sender(),
            runtime: runtime.clone(),
            retry_backoff,
            task_tracker: downloading_task_tracker.clone(),
        });

        let num_concurrent_computations = if catchup {
            sync_config.concurrency.apply_during_catchup
        } else {
            sync_config.concurrency.apply
        };
        let computation_task_tracker = TaskTracker::new(usize::from(num_concurrent_computations));

        Self {
            clock,
            store,
            block_request_timeout,
            last_sync_block_request: HashMap::new(),
            peer_source_state,
            network_adapter,
            downloader,
            downloading_task_tracker,
            computation_task_tracker,
            future_spawner,
            epoch_manager,
            runtime,
            chain_requests_sender,
            shard_syncs: HashMap::new(),
            concurrency_config: sync_config.concurrency,
        }
    }

    /// Dropping a `StateSyncShardHandle` cancels its task.
    fn abandon(&mut self) {
        self.shard_syncs.clear();
        self.last_sync_block_request.clear();
    }

    /// Processes a block received while the node is in state sync: checks whether it is one of
    /// the needed blocks (the sync block, its prev block, or an extra block before prev),
    /// validates it, and stores it.
    pub fn receive_block(
        &mut self,
        chain: &mut Chain,
        sync_hash: &CryptoHash,
        block: Arc<Block>,
        peer_id: &PeerId,
    ) {
        let Ok(header) = chain.get_block_header(sync_hash) else {
            return;
        };

        let block: MaybeValidated<Arc<Block>> = block.into();
        let block_hash = *block.hash();
        let prev_hash = *header.prev_hash();

        let is_sync_block = block_hash == *sync_hash;
        let is_prev_block = block_hash == prev_hash;
        if !is_sync_block && !is_prev_block {
            let extra_block_hashes = chain.get_extra_sync_block_hashes(&prev_hash);
            tracing::trace!(target: "sync", ?extra_block_hashes, "receive_block: extra block hashes for state sync");
            if !extra_block_hashes.contains(&block_hash) {
                return;
            }
        }

        if !self.validate_block(chain, &block, peer_id) {
            return;
        }

        tracing::debug!(target: "sync", ?block_hash, is_sync_block, "state sync - save block");
        if is_sync_block {
            chain.save_orphan(block, Provenance::NONE, false);
        } else {
            chain.save_block(block, !is_prev_block);
        }
    }

    /// Verifies a block received during state sync and bans the sender if its hash or signature is
    /// invalid. Returns `true` if the block should be saved.
    fn validate_block(
        &self,
        chain: &Chain,
        block: &MaybeValidated<Arc<Block>>,
        peer_id: &PeerId,
    ) -> bool {
        let block_hash = *block.hash();
        match chain.verify_block_hash_and_signature(block) {
            Ok(VerifyBlockHashAndSignatureResult::Correct) => {}
            Ok(VerifyBlockHashAndSignatureResult::Incorrect) => {
                byzantine_assert!(false);
                tracing::debug!(target: "client", ?block_hash, "block body hash or signature does not match the header during state sync");
                drop(self.network_adapter.send_async(PeerManagerMessageRequest::NetworkRequests(
                    NetworkRequests::BanPeer {
                        peer_id: peer_id.clone(),
                        ban_reason: ReasonForBan::BadBlockHeader,
                    },
                )));
                return false;
            }
            Ok(VerifyBlockHashAndSignatureResult::CannotVerifyBecauseBlockIsOrphan) => {
                tracing::trace!(target: "client", ?block_hash, "cannot verify block during state sync, the parent block is missing");
                return false;
            }
            Err(err) => {
                tracing::error!(target: "client", ?err, ?block_hash, "failed to verify block during state sync");
                return false;
            }
        }
        if let Err(err) = chain.validate_block(block) {
            if err.is_bad_data() {
                byzantine_assert!(false);
                tracing::debug!(target: "client", ?err, ?block_hash, "received an invalid block during state sync");
            } else {
                tracing::trace!(target: "client", ?err, ?block_hash, "could not validate block during state sync, will re-request");
            }
            return false;
        }
        true
    }

    /// Apply a state sync message received from a peer.
    pub fn apply_peer_message(
        &self,
        peer_id: PeerId,
        msg: StateRequestUpdate,
    ) -> Result<(), near_chain::Error> {
        self.peer_source_state.lock().receive_peer_message(peer_id, msg)?;
        Ok(())
    }

    /// Verifies if the node possesses the given block. If the block is absent,
    /// the node should request it from peers.
    ///
    /// the return value is a tuple (request_block, have_block)
    ///
    /// the return value (false, false) means that the node already requested
    /// the block but hasn't received it yet
    fn sync_block_status(
        &self,
        chain: &Chain,
        sync_hash: &CryptoHash,
        block_hash: &CryptoHash,
        now: Utc,
    ) -> (bool, bool) {
        // The sync hash block is saved as an orphan. The other blocks are saved
        // as regular blocks. Check if block exists depending on that.
        let block_exists = if sync_hash == block_hash {
            chain.is_orphan(block_hash)
        } else {
            chain.block_exists(block_hash)
        };

        if block_exists {
            return (false, true);
        }
        let Some((_, last_time)) = self.last_sync_block_request.get(block_hash) else {
            return (true, false);
        };

        let timeout = self.block_request_timeout;
        if (now - *last_time) >= timeout {
            tracing::error!(target: "sync", ?block_hash, ?timeout, "state sync: block request timed out");
            (true, false)
        } else {
            (false, false)
        }
    }

    /// The height must be verified: a peer-claimed one would let a single peer
    /// ask us to delete our data.
    fn cannot_finish(
        &self,
        chain: &Chain,
        block_header: &BlockHeader,
        verified_highest_height: Option<BlockHeight>,
    ) -> bool {
        let stale_above = sync_hash_stale_above_height(block_header.height(), chain.epoch_length);
        if verified_highest_height.is_some_and(|height| height > stale_above) {
            tracing::warn!(
                target: "sync",
                ?block_header,
                ?verified_highest_height,
                "state sync cannot finish, restarting from epoch sync"
            );
            return true;
        }
        false
    }

    /// Checks if the sync blocks are available and requests them if needed.
    fn request_sync_blocks(
        &mut self,
        chain: &Chain,
        block_header: &BlockHeader,
        peers_ahead: &[PeerAdvertisedHead],
        peer_selector: &mut PeerSelector,
    ) -> Vec<(CryptoHash, PeerId)> {
        let now = self.clock.now_utc();

        let sync_hash = *block_header.hash();
        let prev_hash = *block_header.prev_hash();

        let mut needed_block_hashes = vec![prev_hash, sync_hash];
        let mut extra_block_hashes = chain.get_extra_sync_block_hashes(&prev_hash);
        tracing::trace!(target: "sync", ?needed_block_hashes, ?extra_block_hashes, "request_sync_blocks: block hashes for state sync");
        needed_block_hashes.append(&mut extra_block_hashes);
        let mut blocks_to_request = vec![];

        for hash in needed_block_hashes {
            let (request_block, have_block) = self.sync_block_status(chain, &sync_hash, &hash, now);
            tracing::trace!(target: "sync", ?hash, ?request_block, ?have_block, "request_sync_blocks");

            if have_block {
                self.last_sync_block_request.remove(&hash);
            }

            if !request_block {
                tracing::trace!(target: "sync", ?hash, ?have_block, "request_sync_blocks: skipping - no request");
                continue;
            }

            // A request still on file at this point ran out its timeout, so the
            // peer we asked never answered.
            if let Some((asked_peer_id, _)) = self.last_sync_block_request.remove(&hash) {
                peer_selector.record_failed_to_serve(&asked_peer_id, now);
            }

            let peer_info = peer_selector.pick(peers_ahead, now);
            let Some(peer_info) = peer_info else {
                tracing::trace!(target: "sync", ?hash, "request_sync_blocks: skipping - no peer");
                continue;
            };
            let peer_id = peer_info.peer_info.id.clone();
            self.last_sync_block_request.insert(hash, (peer_id.clone(), now));
            blocks_to_request.push((hash, peer_id));
        }

        tracing::trace!(target: "sync", num_blocks_to_request = blocks_to_request.len(), "request_sync_blocks: done");

        blocks_to_request
    }

    /// Main loop for the normal sync handler path. Requests sync blocks,
    /// computes tracking shards, runs shard downloading, and finalizes
    /// by resetting heads when all shards complete.
    pub fn run(
        &mut self,
        sync_status: &mut StateSyncStatus,
        shard_tracker: &ShardTracker,
        chain: &mut Chain,
        peers: &SyncPeers,
        peer_selector: &mut PeerSelector,
        apply_chunks_done_sender: ApplyChunksDoneSender,
    ) -> Result<StateSyncResult, near_chain::Error> {
        let sync_hash = sync_status.sync_hash;
        let block_header = chain.get_block_header(&sync_hash)?;
        if self.cannot_finish(chain, &block_header, peers.verified_highest_height) {
            self.abandon();
            return Ok(StateSyncResult::StaleSyncHash);
        }

        // Waiting for all the sync blocks to be available because they are
        // needed to finalize state sync.
        let blocks_to_request =
            self.request_sync_blocks(chain, &block_header, &peers.peers_ahead, peer_selector);
        if !blocks_to_request.is_empty() {
            return Ok(StateSyncResult::NeedBlocks(blocks_to_request));
        }

        let tracking_shards = get_shards_cares_about_this_or_next_epoch(
            &block_header,
            shard_tracker,
            self.epoch_manager.as_ref(),
        );
        match self.run_with_shards(sync_status, &tracking_shards)? {
            StateSyncShardResult::Completed => {
                tracing::info!(target: "sync", "state sync: all shards are done");
                let mut block_processing_artifacts = BlockProcessingArtifact::default();
                chain.reset_heads_post_state_sync(
                    sync_hash,
                    &mut block_processing_artifacts,
                    apply_chunks_done_sender,
                )?;
                Ok(StateSyncResult::Completed(block_processing_artifacts))
            }
            StateSyncShardResult::InProgress => Ok(StateSyncResult::InProgress),
        }
    }

    /// Main loop that should be called periodically with explicit tracking shards.
    /// Used by the catchup path which computes shards differently.
    pub fn run_with_shards(
        &mut self,
        sync_status: &mut StateSyncStatus,
        tracking_shards: &[ShardId],
    ) -> Result<StateSyncShardResult, near_chain::Error> {
        let sync_hash = sync_status.sync_hash;
        let _span =
            tracing::debug_span!(target: "sync", "run_sync", sync_type = "StateSync").entered();
        tracing::debug!(target: "sync", %sync_hash, ?tracking_shards, "syncing state");

        let mut all_done = true;
        for shard_id in tracking_shards {
            let key = (sync_hash, *shard_id);
            let status = match self.shard_syncs.entry(key) {
                Entry::Occupied(mut entry) => match entry.get_mut().result.try_recv() {
                    Ok(result) => {
                        entry.remove();
                        if let Err(err) = result {
                            tracing::error!(target: "sync", %shard_id, ?err, "state sync failed for shard");
                            return Err(err);
                        }
                        ShardSyncStatus::StateSyncDone
                    }
                    Err(TryRecvError::Closed) => {
                        return Err(near_chain::Error::Other(
                            "Shard result channel somehow closed".to_owned(),
                        ));
                    }
                    Err(TryRecvError::Empty) => entry.get().status(),
                },
                Entry::Vacant(entry) => {
                    if sync_status
                        .sync_status
                        .get(&shard_id)
                        .is_some_and(|status| *status == ShardSyncStatus::StateSyncDone)
                    {
                        continue;
                    }
                    let status = Arc::new(Mutex::new(ShardSyncStatus::StateDownloadHeader));
                    let cancel = CancellationToken::new();
                    let shard_sync = run_state_sync_for_shard(
                        self.store.clone(),
                        *shard_id,
                        sync_hash,
                        self.downloader.clone(),
                        self.runtime.clone(),
                        self.epoch_manager.clone(),
                        self.computation_task_tracker.clone(),
                        status.clone(),
                        self.chain_requests_sender.clone().into_async_sender(),
                        cancel.clone(),
                        self.future_spawner.clone(),
                        self.concurrency_config.per_shard,
                    );
                    let (sender, receiver) = oneshot::channel();

                    self.future_spawner.spawn("shard sync", async move {
                        sender.send(shard_sync.await).ok();
                    });
                    let handle = StateSyncShardHandle { status, result: receiver, cancel };
                    let ret = handle.status();
                    entry.insert(handle);
                    ret
                }
            };
            sync_status.sync_status.insert(*shard_id, status);
            metrics::STATE_SYNC_STAGE
                .with_label_values(&[&shard_id.to_string()])
                .set(status.repr() as i64);
            if status != ShardSyncStatus::StateSyncDone {
                all_done = false;
            }
        }

        // If a shard completed syncing, we just remove it. We will not be syncing it again the next time around,
        // because we would've marked it as completed in the status for that shard.
        self.shard_syncs.retain(|(existing_sync_hash, existing_shard_id), _v| {
            tracking_shards.contains(existing_shard_id) && existing_sync_hash == &sync_hash
        });

        sync_status.download_tasks = self.downloading_task_tracker.statuses();
        sync_status.computation_tasks = self.computation_task_tracker.statuses();
        if all_done {
            // Clean up block request tracking for next round now that state sync is done.
            self.last_sync_block_request.clear();
            Ok(StateSyncShardResult::Completed)
        } else {
            Ok(StateSyncShardResult::InProgress)
        }
    }
}

/// Result of `StateSync::run()` — the full handler path including block
/// requesting and head resetting.
pub enum StateSyncResult {
    /// Need to request blocks from peers before state sync can proceed.
    NeedBlocks(Vec<(CryptoHash, PeerId)>),
    /// State sync still in progress. No action needed by the caller.
    InProgress,
    /// State sync completed and heads have been reset.
    Completed(BlockProcessingArtifact),
    /// The sync hash is stale, so `SyncHandler` returns to epoch sync.
    StaleSyncHash,
}

/// Result of `StateSync::run_with_shards()` — shard downloading only,
/// used by the catchup path.
pub enum StateSyncShardResult {
    /// State sync still in progress. No action needed by the caller.
    InProgress,
    /// The state for all shards was downloaded.
    Completed,
}

/// Abstracts away the source of state sync headers and parts. Only one instance is kept per
/// state sync, NOT per shard.
pub(self) trait StateSyncDownloadSource: Send + Sync + 'static {
    fn download_shard_header(
        &self,
        shard_id: ShardId,
        sync_hash: CryptoHash,
        handle: Arc<TaskHandle>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ShardStateSyncResponseHeader, near_chain::Error>>;

    fn download_shard_part(
        &self,
        shard_id: ShardId,
        sync_hash: CryptoHash,
        part_idx: StatePartIndex,
        handle: Arc<TaskHandle>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<StatePart, near_chain::Error>>;
}

#[cfg(test)]
mod tests {
    use super::StateSync;
    use futures::future::BoxFuture;
    use near_async::futures::FutureSpawner;
    use near_async::messaging::{IntoAsyncSender as _, IntoMultiSender as _, noop};
    use near_async::time::{Duration, FakeClock};
    use near_chain::ChainStoreAccess as _;
    use near_chain::test_utils::setup;
    use near_chain_configs::StateSyncConfig;
    use near_crypto::{KeyType, SecretKey};
    use near_epoch_manager::EpochManagerAdapter as _;
    use near_network::test_utils::MockPeerManagerAdapter;
    use near_network::types::{NetworkRequests, PeerManagerMessageRequest, ReasonForBan};
    use near_primitives::block::Block;
    use near_primitives::merkle::PartialMerkleTree;
    use near_primitives::network::PeerId;
    use near_primitives::test_utils::TestBlockBuilder;
    use std::sync::Arc;

    struct NoopFutureSpawner;

    impl FutureSpawner for NoopFutureSpawner {
        fn spawn_boxed(&self, _name: &'static str, _f: BoxFuture<'static, ()>) {}
    }

    fn build_header_synced_blocks(
        count: usize,
    ) -> (
        near_chain::Chain,
        Arc<dyn near_epoch_manager::EpochManagerAdapter>,
        Arc<dyn near_chain::types::RuntimeAdapter>,
        Vec<Arc<Block>>,
    ) {
        let clock = FakeClock::default();
        let (mut chain, epoch_manager, runtime, signer) = setup(clock.clock());
        let genesis = chain.get_block(&chain.genesis().hash().clone()).unwrap();
        let mut block_merkle_tree = PartialMerkleTree::clone(
            &chain.chain_store().get_block_merkle_tree(genesis.hash()).unwrap(),
        );
        let mut blocks = vec![genesis];
        for _ in 0..count {
            let prev = blocks.last().unwrap();
            let mut builder =
                TestBlockBuilder::from_prev_block(clock.clock(), prev, signer.clone())
                    .block_merkle_tree(&mut block_merkle_tree);
            if prev.header().is_genesis() {
                builder = builder.epoch_sync_data_hash(
                    epoch_manager.compute_epoch_sync_data_hash(prev.hash()).unwrap(),
                );
            }
            let block = builder.build();
            chain.sync_block_headers(vec![block.header().clone().into()]).unwrap();
            blocks.push(block);
        }
        (chain, epoch_manager, runtime, blocks)
    }

    fn make_state_sync(
        chain: &near_chain::Chain,
        epoch_manager: Arc<dyn near_epoch_manager::EpochManagerAdapter>,
        runtime: Arc<dyn near_chain::types::RuntimeAdapter>,
        network_adapter: &Arc<MockPeerManagerAdapter>,
    ) -> StateSync {
        StateSync::new(
            FakeClock::default().clock(),
            chain.chain_store().store(),
            epoch_manager,
            runtime,
            network_adapter.as_async_sender(),
            Duration::seconds(10),
            Duration::seconds(2),
            Duration::seconds(1),
            &StateSyncConfig::default(),
            noop().into_multi_sender(),
            Arc::new(NoopFutureSpawner),
            false,
        )
    }

    #[test]
    fn receive_block_routes_sync_prev_extra_and_unrelated_blocks() {
        let (mut chain, epoch_manager, runtime, blocks) = build_header_synced_blocks(4);
        let network_adapter = Arc::new(MockPeerManagerAdapter::default());
        let mut state_sync = make_state_sync(&chain, epoch_manager, runtime, &network_adapter);
        let peer_id = PeerId::new(SecretKey::from_seed(KeyType::ED25519, "peer").public_key());

        let extra_block = &blocks[2];
        let prev_block = &blocks[3];
        let sync_block = &blocks[4];
        let unrelated_block = &blocks[1];
        let sync_hash = *sync_block.hash();

        // Extra blocks require `prev_block` in store so `get_extra_sync_block_hashes` can find them.
        state_sync.receive_block(&mut chain, &sync_hash, Arc::clone(prev_block), &peer_id);
        assert!(chain.block_exists(prev_block.hash()));
        assert!(!chain.is_orphan(prev_block.hash()));
        assert!(chain.chain_store().get_block_refcount(prev_block.hash()).is_err());

        // An extra block shares the storage path and bumps refcount atomically.
        state_sync.receive_block(&mut chain, &sync_hash, Arc::clone(extra_block), &peer_id);
        assert!(chain.block_exists(extra_block.hash()));
        assert_eq!(chain.chain_store().get_block_refcount(extra_block.hash()).unwrap(), 1);

        // Repeated extra block delivery must not bump refcount again.
        state_sync.receive_block(&mut chain, &sync_hash, Arc::clone(extra_block), &peer_id);
        assert_eq!(chain.chain_store().get_block_refcount(extra_block.hash()).unwrap(), 1);

        // The sync block itself waits in the orphan pool.
        state_sync.receive_block(&mut chain, &sync_hash, Arc::clone(sync_block), &peer_id);
        assert!(chain.is_orphan(&sync_hash));
        assert!(!chain.block_exists(&sync_hash));

        // Unrelated block (below min_height_included or unknown): adjust prev_block's parent out
        // of scope by verifying `blocks[1]` is below `extra` only if excluded; here `blocks[1]`
        // is in `extra` since genesis chunks start at height 0, so test an unknown block hash.
        let clock = FakeClock::default();
        let unrequested = TestBlockBuilder::from_prev_block(
            clock.clock(),
            unrelated_block,
            near_primitives::test_utils::create_test_signer("other").into(),
        )
        .height(99)
        .build();
        state_sync.receive_block(&mut chain, &sync_hash, Arc::clone(&unrequested), &peer_id);
        assert!(!chain.block_exists(unrequested.hash()));
        assert!(!chain.is_orphan(unrequested.hash()));
        assert!(network_adapter.requests.read().is_empty());
    }

    #[test]
    #[cfg_attr(feature = "byzantine_asserts", ignore)]
    fn receive_block_bans_peer_on_invalid_signature() {
        let (mut chain, epoch_manager, runtime, blocks) = build_header_synced_blocks(2);
        let network_adapter = Arc::new(MockPeerManagerAdapter::default());
        let mut state_sync = make_state_sync(&chain, epoch_manager, runtime, &network_adapter);
        let peer_id = PeerId::new(SecretKey::from_seed(KeyType::ED25519, "bad_peer").public_key());

        let sync_hash = *blocks[2].hash();
        let mut forged = (*blocks[2]).clone();
        forged.mut_header().set_signature(Default::default());
        assert_eq!(forged.hash(), &sync_hash);

        state_sync.receive_block(&mut chain, &sync_hash, Arc::new(forged), &peer_id);
        assert!(!chain.is_orphan(&sync_hash));

        let requests = network_adapter.requests.write().drain(..).collect::<Vec<_>>();
        assert!(matches!(
            requests.as_slice(),
            [PeerManagerMessageRequest::NetworkRequests(NetworkRequests::BanPeer {
                peer_id: banned,
                ban_reason: ReasonForBan::BadBlockHeader,
            })] if banned == &peer_id
        ));
    }
}
