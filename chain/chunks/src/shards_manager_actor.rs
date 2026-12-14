//! This module implements ShardManager, which handles chunks requesting and processing.
//! Since blocks only contain chunk headers, full chunks must be communicated separately.
//! For data availability, information in a chunk is divided into parts by Reed Solomon encoding,
//! and each validator holds a subset of parts of each chunk (a validator is called the owner
//! of the parts that they hold). This way, a chunk can be retrieved from any X validators
//! where X is the threshold for the Reed Solomon encoding for retrieving the full information.
//! Currently, X is set to be 1/3 of total validator seats (num_data_parts).
//!
//! **How chunks are propagated in the network
//! Instead sending the full chunk, chunk content is communicated between nodes
//! through PartialEncodedChunk, which includes the chunk header, some parts and
//! receipts of the chunk.  Full chunk can be reconstructed if a node receives
//! enough chunk parts.
//! A node receives partial encoded chunks in three ways,
//! - by requesting it and receiving a PartialEncodedChunkResponse,
//! - by receiving a PartialEncodedChunk, which is sent from the original chunk
//!   producer to the part owners after the chunk is produced
//! - by receiving a PartialEncodedChunkForward, which is sent from part owners
//!   to validators who track the shard, when a validator first receives a part
//!   it owns.
//! Note that last two messages can only be sent from validators to validators,
//! so the only way a non-validator receives a partial encoded chunk is by
//! requesting it.
//!
//! ** Requesting for chunks
//! `ShardsManagerActor` keeps a request pool that stores all requests for chunks that are not completed
//! yet. The requests are managed at the chunk level, instead of individual parts and receipts.
//! A new request can be added by sending it a message RequestChunks or RequestChunksForOrphan
//! (depending on whether the parent block is known). If it is not in the pool yet,
//! `request_partial_encoded_chunk` will be called, which checks which parts or
//! receipts are still needed for the chunk by checking `encoded_chunks` (see the section on
//! ** Storing chunks). This way, the node won't send requests for parts and receipts they already have.
//! It then figures out where to request them, either from the original
//! chunk producer, or a block producer or peer who tracks the shard, and sends out the network
//! requests. Check the logic there for details regarding how targets of requests are chosen.
//!
//! Once a request is added the pool, it can be resent through `resend_chunk_requests`,
//! which is done periodically through the ShardsManagerActor. A request is only removed from
//! the pool when all needed parts and receipts in the requested chunk are received.
//!
//! ** Storing chunks
//! Before a chunk can be reconstructed fully, parts and receipts in the chunk are stored in
//! `encoded_chunks`. Full chunks will be persisted in the database storage after they are
//! reconstructed.
//!
//! ** Forwarding chunks
//! To save messages and time for chunks to propagate among validators, we implemented chunk part
//! forwarding. When a validator receives a part it owns, it forwards the part to
//! other validators who are assigned to track the shard through a PartialEncodedChunkForward message.
//! This saves the number of requests validators need to send to get all parts they need. A forwarded
//! part can only be processed after the node has the corresponding chunk header, either from blocks
//! or partial chunk requests. Before that, they are temporarily stored in `chunk_forwards_cache`.
//! After that, they are processed as a PartialEncodedChunk message containing the cached parts.
//!
//! ** Processing chunks
//! Function `process_partial_encoded_chunk` processes a partial encoded chunk message.
//! 1) validates the parts and receipts in the message
//! 2) merges the parts and receipts are into `encoded_chunks`.
//! 3) forwards newly received owned parts to other validators, if any.
//! 4) checks if there are any forwarded chunk parts in `chunk_forwards_cache` that can be processed.
//! 5) checks if all needed parts and receipts are received and tries to reconstruct the full chunk.
//!    If successful, removes request for the chunk from the request pool. Note that a prerequisite
//!    of this is that the previous block is accepted. If missing the previous block is the only
//!    blocker, there's another chance to trigger this processing again in check_incomplete_chunks,
//!    which is triggered by sending the CheckIncompleteChunks message from the client.
//!
//! ** Validating chunks
//! Before `process_partial_encoded_chunk` returns HaveAllPartsAndReceipts, it will perform
//! the validation steps and return error if validation fails.
//! 1) validate the chunk header is signed by the correct chunk producer and the chunk producer
//!    is not slashed (see `validate_chunk_header_preliminary` and `validate_chunk_header_full`)
//! 2) validate the merkle proofs of the parts and receipts with regarding to the parts root and
//!    receipts root in the chunk header (see the beginning of `process_partial_encoded_chunk`)
//! 3) after the full chunk is reconstructed, validate chunk's proofs in the header matches the body
//!    (see validate_chunk_proofs)
//!
//! We also guarantee that all entries stored inside ShardsManager::encoded_chunks have the chunk header
//! at least "partially" validated by `validate_chunk_header_preliminary` (see the comments there for what "partial"
//! validation means).

use crate::adapter::ShardsManagerRequestFromClient;
use crate::chunk_cache::{EncodedChunksCache, EncodedChunksCacheEntry};
use crate::client::{DecodedChunk, ShardsManagerResponse, ShardsManagerResponseSender};
use crate::logic::{
    chunk_needs_to_be_fetched_from_archival, create_partial_chunk, make_outgoing_receipts_proofs,
    make_partial_encoded_chunk, make_partial_encoded_chunk_from_owned_parts_and_needed_receipts,
    need_part, need_receipt,
};
use crate::metrics;
use ::time::ext::InstantExt as _;
use near_async::ActorSystem;
use near_async::futures::{DelayedActionRunner, DelayedActionRunnerExt};
use near_async::messaging::{self, Handler, HandlerWithContext, Sender};
use near_async::time::Duration;
use near_async::time::{self, Clock};
use near_async::tokio::TokioRuntimeHandle;
use near_chain::byzantine_assert;
use near_chain::near_chain_primitives::error::Error::DBNotFoundErr;
use near_chain::signature_verification::{
    resolve_and_verify_anchored_producer, verify_chunk_header_signature_by_hash,
    verify_chunk_header_signature_by_hash_and_parts,
    verify_chunk_header_signature_with_epoch_manager,
};
use near_chain::types::EpochManagerAdapter;
use near_chain::validate::validate_chunk_proofs;
use near_chain_configs::MutableValidatorSigner;
pub use near_chunks_primitives::Error;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::shards_manager::ShardsManagerRequestFromNetwork;
use near_network::types::{
    AccountIdOrPeerTrackingShard, PartialEncodedChunkForwardMsg, PartialEncodedChunkRequestMsg,
    PartialEncodedChunkResponseMsg,
};
use near_network::types::{NetworkRequests, PeerManagerMessageRequest};
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt;
use near_primitives::bandwidth_scheduler::BandwidthRequests;
use near_primitives::block::Tip;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::{MerklePath, verify_path_with_index};
use near_primitives::receipt::Receipt;
use near_primitives::reed_solomon::{
    reed_solomon_decode, reed_solomon_encode, reed_solomon_part_length,
};
use near_primitives::shard_layout::MAX_SUPPORTED_SHARDS;
use near_primitives::sharding::{
    ChunkHash, EncodedShardChunk, EncodedShardChunkBody, PartialEncodedChunk,
    PartialEncodedChunkPart, PartialEncodedChunkV2, ShardChunk, ShardChunkHeader,
    ShardChunkWithEncoding, TransactionReceipt,
};
use near_primitives::stateless_validation::ChunkProductionKey;
use near_primitives::types::{
    AccountId, BlockHeight, BlockHeightDelta, EpochId, MerkleHash, ShardId,
};
use near_primitives::unwrap_or_return;
use near_primitives::utils::MaybeValidated;
use near_primitives::version::ProtocolFeature;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chunk_store::ChunkStoreAdapter;
use near_store::{DBCol, HEAD_KEY, HEADER_HEAD_KEY, Store};
use rand::Rng;
use rand::seq::IteratorRandom;
use reed_solomon_erasure::galois_8::ReedSolomon;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use tracing::{debug_span, instrument};

pub const CHUNK_REQUEST_RETRY: time::Duration = time::Duration::milliseconds(100);
pub const CHUNK_REQUEST_SWITCH_TO_OTHERS: time::Duration = time::Duration::milliseconds(400);
pub const CHUNK_REQUEST_SWITCH_TO_FULL_FETCH: time::Duration = time::Duration::seconds(3);
const CHUNK_REQUEST_RETRY_MAX: time::Duration = time::Duration::seconds(1000);
/// Maximum number of chunks held in `chunk_forwards_cache` at once. Sized
/// roughly to the mainnet shard count so one height's worth of legitimate
/// forwards fits, while keeping the cache's worst-case memory footprint limited.
const CHUNK_FORWARD_CACHE_SIZE: usize = 10;
// Only request chunks from peers whose latest height >= chunk_height - CHUNK_REQUEST_PEER_HORIZON
const CHUNK_REQUEST_PEER_HORIZON: BlockHeightDelta = 5;

/// Maximum size of a partial encoded chunk (serialized).
/// 20MB should be plenty to fit 4MB of transactions and 4.5MB of outgoing receipts, with some extra
/// safety margin.
const MAX_CHUNK_SIZE_BYTES: usize = 20 * 1024 * 1024;

/// Result of attempting to decode and validate a complete encoded chunk.
#[allow(clippy::large_enum_variant)]
enum ChunkDecodeResult {
    /// Chunk decoded and passed validation.
    Decoded(ShardChunk, PartialEncodedChunk),
    /// Chunk failed validation (malicious chunk producer).
    Invalid(EncodedShardChunk),
}

#[derive(Debug)]
enum ProcessPartialEncodedChunkResult {
    /// The information included in the partial encoded chunk is already known, no processing is needed
    Known,
    /// All parts and receipts in the chunk are received and the chunk has been processed
    HaveAllPartsAndReceipts,
    /// More parts and receipts are needed for processing the full chunk
    NeedMorePartsOrReceipts,
    /// PartialEncodedChunkMessage is received earlier than Block for the same height.
    /// Without the block we cannot restore the epoch and save encoded chunk data.
    /// The chunk is partially processed.
    NeedBlock,
    /// PartialEncodedChunkMessage is received earlier than Block for the same height.
    /// The chunk has been dropped without processing any part of it.
    NeedsBlockChunkDropped(Box<PartialEncodedChunk>),
    /// The PartialEncodedChunk is not within the horizon of the chain head.
    /// The chunk has been dropped without processing any part of it.
    OutsideHorizon,
    /// Chunk body is invalid (malicious chunk producer). The cache entry has
    /// been poisoned and the encoded chunk sent to the client as evidence.
    DecodeFailed,
}

#[derive(Debug, PartialEq, Eq)]
enum ProcessChunkForwardResult {
    /// The forward is not within the horizon of the chain head and was dropped.
    OutsideHorizon,
    /// The chunk header is not known yet. The forward was cached.
    CachedWithoutHeader,
    /// The prev block is not known yet. The forward was cached.
    CachedWithoutPrevBlock,
    /// The forward parts were processed with the known chunk header.
    Processed,
}

#[derive(Clone, Debug)]
pub(crate) struct ChunkRequestInfo {
    height: BlockHeight,
    // hash of the ancestor hash used for the request, i.e., the first block up the
    // parent chain of the block that has missing chunks that is approved
    ancestor_hash: CryptoHash,
    // previous block hash of the chunk
    prev_block_hash: CryptoHash,
    shard_id: ShardId,
    added: time::Instant,
    last_requested: time::Instant,
}

#[derive(Debug)]
pub enum HandleNetworkRequestResult {
    Ok,
    /// request failed and could be retried after some duration
    RetryProcessing(Box<ShardsManagerRequestFromNetwork>, Duration),
    Err,
}

struct RequestPool {
    retry_duration: time::Duration,
    switch_to_others_duration: time::Duration,
    switch_to_full_fetch_duration: time::Duration,
    max_duration: time::Duration,
    requests: HashMap<ChunkHash, ChunkRequestInfo>,
}

impl RequestPool {
    pub fn new(
        retry_duration: time::Duration,
        switch_to_others_duration: time::Duration,
        switch_to_full_fetch_duration: time::Duration,
        max_duration: time::Duration,
    ) -> Self {
        Self {
            retry_duration,
            switch_to_others_duration,
            switch_to_full_fetch_duration,
            max_duration,
            requests: HashMap::default(),
        }
    }
    pub fn contains_key(&self, chunk_hash: &ChunkHash) -> bool {
        self.requests.contains_key(chunk_hash)
    }
    pub fn len(&self) -> usize {
        self.requests.len()
    }

    pub fn insert(&mut self, chunk_hash: ChunkHash, chunk_request: ChunkRequestInfo) {
        self.requests.insert(chunk_hash, chunk_request);
    }

    pub fn get_request_info(&self, chunk_hash: &ChunkHash) -> Option<&ChunkRequestInfo> {
        self.requests.get(chunk_hash)
    }

    pub fn remove(&mut self, chunk_hash: &ChunkHash) {
        self.requests.remove(chunk_hash);
    }

    pub fn fetch(&mut self, current_time: time::Instant) -> Vec<(ChunkHash, ChunkRequestInfo)> {
        let mut removed_requests = HashSet::<ChunkHash>::default();
        let mut requests = Vec::new();
        for (chunk_hash, chunk_request) in &mut self.requests {
            if current_time - chunk_request.added >= self.max_duration {
                tracing::debug!(target: "chunks", ?chunk_hash, shard_id = %chunk_request.shard_id, "evicted chunk requested that was never fetched");
                removed_requests.insert(chunk_hash.clone());
                continue;
            }
            if current_time - chunk_request.last_requested >= self.retry_duration {
                chunk_request.last_requested = current_time;
                requests.push((chunk_hash.clone(), chunk_request.clone()));
            }
        }
        for chunk_hash in removed_requests {
            self.requests.remove(&chunk_hash);
        }
        requests
    }
}

#[derive(Debug)]
pub enum AdvDistributeChunksMode {
    /// Only send chunk parts to the block producer for the chunk's height,
    /// withholding from all other validators. Also drop responses to part
    /// requests so other nodes cannot recover the withheld parts.
    WithholdFromNonBlockProducer,
}

pub struct ShardsManagerActor {
    clock: time::Clock,
    /// Contains validator info about this node. This field is mutable and optional. Use with caution!
    /// Lock the value of mutable validator signer for the duration of a request to ensure consistency.
    /// Please note that the locked value should not be stored anywhere or passed through the thread boundary.
    validator_signer: MutableValidatorSigner,
    store: ChunkStoreAdapter,

    /// Epoch manager used to access information about recent epochs (from Hot storage).
    /// For building PartialChunks from Chunks of the garbage collected epochs, use `view_epoch_manager` instead.
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    /// ShardsManagerActor may need to access historical data to build PartialChunks from Chunks of
    /// the garbage collected epochs. This also requires accessing epoch information from the split
    /// (Hot + Cold) storage. The view epoch manager is used to access epoch info for this purpose only.
    view_epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    peer_manager_adapter: Sender<PeerManagerMessageRequest>,
    client_adapter: ShardsManagerResponseSender,
    rs: ReedSolomon,

    encoded_chunks: EncodedChunksCache,
    requested_partial_encoded_chunks: RequestPool,
    chunk_forwards_cache: lru::LruCache<ChunkHash, HashMap<u64, PartialEncodedChunkPart>>,

    // This is a best-effort cache of the chain's head, not the source of truth. The source
    // of truth is in the chain store and written to by the Client.
    chain_head: Tip,
    // Similarly, this is the best-effort cache of the chain's header_head. This is used to
    // determine how old a chunk is. We don't use the chain_head for that, because if we just
    // ran header sync and are downloading the chunks for older blocks, head is behind while
    // header_head is new, but we would only know that the older chunks are old because
    // header_head is much newer.
    chain_header_head: Tip,
    chunk_request_retry_period: Duration,

    pub adv_distribute_chunks_mode: Option<AdvDistributeChunksMode>,
}

impl messaging::Actor for ShardsManagerActor {
    fn start_actor(&mut self, ctx: &mut dyn DelayedActionRunner<Self>) {
        self.periodically_resend_chunk_requests(ctx)
    }
}

impl Handler<ShardsManagerRequestFromClient> for ShardsManagerActor {
    fn handle(&mut self, msg: ShardsManagerRequestFromClient) {
        self.handle_client_request(msg);
    }
}

impl HandlerWithContext<ShardsManagerRequestFromNetwork> for ShardsManagerActor {
    fn handle(
        &mut self,
        msg: ShardsManagerRequestFromNetwork,
        ctx: &mut dyn DelayedActionRunner<Self>,
    ) {
        match self.handle_network_request(msg) {
            HandleNetworkRequestResult::RetryProcessing(msg, duration) => {
                tracing::debug!(target: "chunks", "retry processing of shards manager request from network message");

                ctx.run_later("retry processing chunk request", duration, move |this, _ctx| {
                    // Schedule retry processing the message once again if requested.
                    // The result is dropped so we do not fall into the infinite retry loop.
                    this.handle_network_request(*msg);
                })
            }
            HandleNetworkRequestResult::Ok => {}
            HandleNetworkRequestResult::Err => {}
        }
    }
}

impl Handler<AdvDistributeChunksMode> for ShardsManagerActor {
    fn handle(&mut self, msg: AdvDistributeChunksMode) {
        tracing::info!(target: "adversary", mode = ?msg, "setting adversary distribute chunks mode");
        self.adv_distribute_chunks_mode = Some(msg);
    }
}

pub fn start_shards_manager(
    actor_system: ActorSystem,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    view_epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    network_adapter: Sender<PeerManagerMessageRequest>,
    client_adapter_for_shards_manager: ShardsManagerResponseSender,
    validator_signer: MutableValidatorSigner,
    store: Store,
    chunk_request_retry_period: Duration,
    chunks_cache_height_horizon: BlockHeightDelta,
) -> TokioRuntimeHandle<ShardsManagerActor> {
    // TODO: make some better API for accessing chain properties like head.
    let chain_head = store
        .get_ser::<Tip>(DBCol::BlockMisc, HEAD_KEY)
        .expect("ShardsManager must be initialized after the chain is initialized");
    let chain_header_head = store
        .get_ser::<Tip>(DBCol::BlockMisc, HEADER_HEAD_KEY)
        .expect("ShardsManager must be initialized after the chain is initialized");
    let shards_manager = ShardsManagerActor::new(
        Clock::real(),
        validator_signer,
        epoch_manager,
        view_epoch_manager,
        shard_tracker,
        network_adapter,
        client_adapter_for_shards_manager,
        store.chunk_store(),
        chain_head,
        chain_header_head,
        chunk_request_retry_period,
        chunks_cache_height_horizon,
    );

    actor_system.spawn_tokio_actor(shards_manager)
}

impl ShardsManagerActor {
    pub fn new(
        clock: time::Clock,
        validator_signer: MutableValidatorSigner,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        view_epoch_manager: Arc<dyn EpochManagerAdapter>,
        shard_tracker: ShardTracker,
        network_adapter: Sender<PeerManagerMessageRequest>,
        client_adapter: ShardsManagerResponseSender,
        store: ChunkStoreAdapter,
        initial_chain_head: Tip,
        initial_chain_header_head: Tip,
        chunk_request_retry_period: Duration,
        chunks_cache_height_horizon: BlockHeightDelta,
    ) -> Self {
        Self {
            clock,
            validator_signer,
            store,
            epoch_manager: epoch_manager.clone(),
            view_epoch_manager: view_epoch_manager.clone(),
            shard_tracker,
            peer_manager_adapter: network_adapter,
            client_adapter,
            rs: ReedSolomon::new(
                epoch_manager.num_data_parts(),
                epoch_manager.num_total_parts() - epoch_manager.num_data_parts(),
            )
            .unwrap(),
            encoded_chunks: EncodedChunksCache::new(chunks_cache_height_horizon),
            requested_partial_encoded_chunks: RequestPool::new(
                CHUNK_REQUEST_RETRY,
                CHUNK_REQUEST_SWITCH_TO_OTHERS,
                CHUNK_REQUEST_SWITCH_TO_FULL_FETCH,
                CHUNK_REQUEST_RETRY_MAX,
            ),
            chunk_forwards_cache: lru::LruCache::new(
                NonZeroUsize::new(CHUNK_FORWARD_CACHE_SIZE).unwrap(),
            ),
            chain_head: initial_chain_head,
            chain_header_head: initial_chain_header_head,
            chunk_request_retry_period,
            adv_distribute_chunks_mode: None,
        }
    }

    pub fn periodically_resend_chunk_requests(
        &mut self,
        delayed_action_runner: &mut dyn DelayedActionRunner<Self>,
    ) {
        delayed_action_runner.run_later(
            "resend_chunk_requests",
            self.chunk_request_retry_period,
            move |this, delayed_action_runner| {
                this.resend_chunk_requests();
                this.periodically_resend_chunk_requests(delayed_action_runner);
            },
        )
    }

    fn update_chain_heads(&mut self, head: Tip, header_head: Tip) {
        self.encoded_chunks.update_largest_seen_height(
            head.height,
            &self.requested_partial_encoded_chunks.requests,
        );
        self.chain_head = head;
        self.chain_header_head = header_head;
    }

    fn request_partial_encoded_chunk(
        &self,
        height: BlockHeight,
        prev_block_hash: &CryptoHash,
        ancestor_hash: &CryptoHash,
        shard_id: ShardId,
        chunk_hash: &ChunkHash,
        force_request_full: bool,
        request_own_parts_from_others: bool,
        request_from_archival: bool,
        me: Option<&AccountId>,
    ) -> Result<(), near_chain::Error> {
        let _span = tracing::debug_span!(
            target: "chunks",
            "request_partial_encoded_chunk",
            ?chunk_hash,
            ?height,
            %shard_id,
            ?prev_block_hash,
            ?request_from_archival)
        .entered();
        let mut bp_to_parts = HashMap::<_, Vec<u64>>::new();

        let cache_entry = self.encoded_chunks.get(chunk_hash);

        let request_full = force_request_full
            || self.shard_tracker.cares_about_shard_this_or_next_epoch(ancestor_hash, shard_id);

        let chunk_producer_account_id = match self
            .epoch_manager
            .get_chunk_producer_info_from_prev_block(prev_block_hash, shard_id)
        {
            Ok(info) => Some(info.take_account_id()),
            Err(EpochError::MissingBlock(_) | EpochError::ChunkProducerSelectionError(_)) => {
                // Orphan (prev_block unprocessed) or invalid shard selection. Target
                // selection falls through to a random shard tracker; for orphans
                // old_block = true forces request_own_parts_from_others, bypassing this.
                None
            }
            Err(err) => return Err(err.into()),
        };

        // In the following we compute which target accounts we should request parts and receipts from
        // First we choose a shard representative target which is either the original chunk producer
        // or a random block producer tracks the shard.
        // If request_from_archival is true (indicating we are requesting a chunk not from the current
        // or the last epoch), request all parts and receipts from the shard representative target
        // For each part, if we are the part owner, we request the part from the shard representative
        // target, otherwise, the part owner
        // For receipts, request them from the shard representative target
        //
        // Also note that the target accounts decided is not necessarily the final destination
        // where requests are sent. We use them to construct AccountIdOrPeerTrackingShard struct,
        // which will be passed to PeerManagerActor. PeerManagerActor will try to request either
        // from the target account or any eligible peer of the node (See comments in
        // AccountIdOrPeerTrackingShard for when target account is used or peer is used)

        // A account that is either the original chunk producer or a random block producer tracking
        // the shard
        let shard_representative_target = if let Some(cp) = chunk_producer_account_id
            .filter(|cp| !request_own_parts_from_others && !request_from_archival && Some(cp) != me)
        {
            Some(cp)
        } else {
            self.get_random_target_tracking_shard(ancestor_hash, shard_id, me)?
        };

        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(ancestor_hash)?;

        for part_ord in 0..self.epoch_manager.num_total_parts() {
            let part_ord = part_ord as u64;
            if cache_entry.is_some_and(|cache_entry| cache_entry.parts.contains_key(&part_ord)) {
                continue;
            }

            // Note: If request_from_archival is true, we potentially call
            // get_part_owner unnecessarily.  It’s probably not worth optimizing
            // though unless you can think of a concise way to do it.
            let part_owner = self.epoch_manager.get_part_owner(&epoch_id, part_ord)?;
            let we_own_part = Some(&part_owner) == me;
            if !request_full && !we_own_part {
                continue;
            }

            // This is false positive, similar to what was reported here:
            // https://github.com/rust-lang/rust-clippy/issues/5940
            #[allow(clippy::if_same_then_else)]
            let fetch_from = if request_from_archival {
                shard_representative_target.clone()
            } else if we_own_part {
                // If missing own part, request it from the chunk producer / node tracking shard
                shard_representative_target.clone()
            } else {
                Some(part_owner)
            };

            bp_to_parts.entry(fetch_from).or_default().push(part_ord);
        }

        let shards_to_fetch_receipts =
        // TODO: only keep shards for which we don't have receipts yet
            if request_full { HashSet::new() } else { self.get_tracking_shards(ancestor_hash) };

        // The loop below will be sending PartialEncodedChunkRequestMsg to various block producers.
        // We need to send such a message to the original chunk producer if we do not have the receipts
        //     for some subset of shards, even if we don't need to request any parts from the original
        //     chunk producer.
        if !shards_to_fetch_receipts.is_empty() {
            bp_to_parts.entry(shard_representative_target.clone()).or_default();
        }

        let no_account_id = me.is_none();
        tracing::debug!(target: "chunks", num_requests = %bp_to_parts.len(), "will send requests to fetch chunk parts");
        for (target_account, part_ords) in bp_to_parts {
            // extra check that we are not sending request to ourselves.
            if no_account_id || me != target_account.as_ref() {
                let prefer_peer = request_from_archival || rand::thread_rng().r#gen::<bool>();
                tracing::debug!(
                    target: "chunks",
                    ?part_ords,
                    %shard_id,
                    ?target_account,
                    prefer_peer,
                    "requesting parts",
                );

                let request = PartialEncodedChunkRequestMsg {
                    chunk_hash: chunk_hash.clone(),
                    part_ords,
                    tracking_shards: if target_account == shard_representative_target {
                        shards_to_fetch_receipts.clone()
                    } else {
                        HashSet::new()
                    },
                };
                let target = AccountIdOrPeerTrackingShard {
                    account_id: target_account,
                    prefer_peer,
                    shard_id,
                    only_archival: request_from_archival,
                    min_height: height.saturating_sub(CHUNK_REQUEST_PEER_HORIZON),
                };

                self.peer_manager_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                    NetworkRequests::PartialEncodedChunkRequest {
                        target,
                        request,
                        create_time: self.clock.now(),
                    },
                ));
            } else {
                tracing::error!(target: "client", ?me, ?part_ords, ?chunk_hash, "requests parts for chunk from self");
            }
        }

        Ok(())
    }

    /// Get a random shard block producer that is not me.
    fn get_random_target_tracking_shard(
        &self,
        parent_hash: &CryptoHash,
        shard_id: ShardId,
        me: Option<&AccountId>,
    ) -> Result<Option<AccountId>, near_chain::Error> {
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(parent_hash).unwrap();
        let block_producers = self
            .epoch_manager
            .get_epoch_block_producers_ordered(&epoch_id)?
            .into_iter()
            .filter_map(|validator_stake| {
                let account_id = validator_stake.take_account_id();
                if self.shard_tracker.cares_about_shard_this_or_next_epoch_for_account_id(
                    &account_id,
                    parent_hash,
                    shard_id,
                ) && me != Some(&account_id)
                {
                    Some(account_id)
                } else {
                    None
                }
            });

        Ok(block_producers.choose(&mut rand::thread_rng()))
    }

    fn get_tracking_shards(&self, parent_hash: &CryptoHash) -> HashSet<ShardId> {
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(parent_hash).unwrap();
        self.epoch_manager
            .shard_ids(&epoch_id)
            .unwrap()
            .into_iter()
            .filter(|chunk_shard_id| {
                self.shard_tracker
                    .cares_about_shard_this_or_next_epoch(parent_hash, *chunk_shard_id)
            })
            .collect::<HashSet<_>>()
    }

    /// Check whether the node should wait for chunk parts being forwarded to it.
    /// The node will wait if it's a block producer or the chunk producer responsible
    /// for producing the *next* chunk in this shard (at `height_created + 1`),
    /// because `send_partial_encoded_chunk_to_chunk_trackers` forwards parts to
    /// that producer.
    /// `ancestor_hash`: a processed ancestor block hash (for epoch resolution)
    /// `height_created`: the height of the chunk being requested
    fn should_wait_for_chunk_forwarding(
        &self,
        ancestor_hash: &CryptoHash,
        height_created: BlockHeight,
        shard_id: ShardId,
        me: Option<&AccountId>,
    ) -> Result<bool, EpochError> {
        // chunks will not be forwarded to non-validators
        let me = match me {
            None => return Ok(false),
            Some(it) => it,
        };
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(ancestor_hash)?;
        let block_producers = self.epoch_manager.get_epoch_block_producers_ordered(&epoch_id)?;
        for bp in block_producers {
            if bp.account_id() == me {
                return Ok(true);
            }
        }
        // Check if we are the *next* chunk producer (height_created + 1), since
        // that's who forwarded parts are sent to. This is a speculative lookup
        // (no block hash for the next height), so use height-based computation.
        let next_height = height_created.checked_add(1).ok_or_else(|| {
            EpochError::ChunkProducerSelectionError(format!(
                "next chunk height overflows, height_created {height_created}"
            ))
        })?;
        let next_chunk_producer = self
            .epoch_manager
            .get_chunk_producer_info(&ChunkProductionKey {
                epoch_id,
                height_created: next_height,
                shard_id,
            })?
            .take_account_id();
        if &next_chunk_producer == me {
            return Ok(true);
        }
        Ok(false)
    }

    /// Only marks this chunk as being requested
    /// Note no requests are actually sent at this point.
    fn request_chunk_single_mark_only(
        &mut self,
        chunk_header: &ShardChunkHeader,
        me: Option<&AccountId>,
    ) {
        self.request_chunk_single(chunk_header, *chunk_header.prev_block_hash(), true, me)
    }

    /// send partial chunk requests for one chunk
    /// `chunk_header`: the chunk being requested
    /// `ancestor_hash`: hash of an ancestor block of the requested chunk.
    ///                  It must satisfy
    ///                  1) it is from the same epoch than `epoch_id`
    ///                  2) it is processed
    ///                  If the above conditions are not met, the request will be dropped
    /// `mark_only`: if true, only add the request to the pool, but do not send it.
    fn request_chunk_single(
        &mut self,
        chunk_header: &ShardChunkHeader,
        ancestor_hash: CryptoHash,
        mark_only: bool,
        me: Option<&AccountId>,
    ) {
        let height = chunk_header.height_created();
        let shard_id = chunk_header.shard_id();
        let chunk_hash = chunk_header.chunk_hash();
        let _span = debug_span!(
            target: "chunks",
            "request_chunk_single",
            ?chunk_hash,
            %shard_id,
            height_created = height)
        .entered();

        if self.requested_partial_encoded_chunks.contains_key(&chunk_hash) {
            tracing::debug!(target: "chunks", height, %shard_id, ?chunk_hash, "not requesting chunk, already being requested");
            return;
        }

        if let Some(entry) = self.encoded_chunks.get(&chunk_header.chunk_hash()) {
            if entry.complete {
                tracing::debug!(target: "chunks", height, %shard_id, ?chunk_hash, "not requesting chunk, already complete");
                return;
            }
        } else {
            // In all code paths that lead to this function, we have already inserted the header.
            // However, if the chunk had just been processed and marked as complete, it might have
            // been removed from the cache if it is out of horizon. So in this case, the chunk is
            // already complete and we don't need to request anything.
            tracing::debug!(target: "chunks", height, %shard_id, ?chunk_hash, "not requesting chunk, already complete and GC-ed");
            return;
        }

        let prev_block_hash = *chunk_header.prev_block_hash();
        self.requested_partial_encoded_chunks.insert(
            chunk_hash.clone(),
            ChunkRequestInfo {
                height,
                prev_block_hash,
                ancestor_hash,
                shard_id,
                last_requested: self.clock.now().into(),
                added: self.clock.now().into(),
            },
        );

        if mark_only {
            tracing::debug!(target: "chunks", height, %shard_id, ?chunk_hash, "marked the chunk as being requested but did not send the request yet");
            return;
        }

        let fetch_from_archival = chunk_needs_to_be_fetched_from_archival(
                &ancestor_hash, &self.chain_header_head.last_block_hash,
            self.epoch_manager.as_ref()).unwrap_or_else(|err| {
                tracing::error!(target: "chunks", ?err, "error during requesting partial encoded chunk, cannot determine whether to request from an archival node, defaulting to not");
                false
            });
        let old_block = self.chain_header_head.last_block_hash != prev_block_hash
            && self.chain_header_head.prev_block_hash != prev_block_hash;

        let should_wait_for_chunk_forwarding = self
            .should_wait_for_chunk_forwarding(
                &ancestor_hash,
                chunk_header.height_created(),
                chunk_header.shard_id(),
                me,
            )
            .unwrap_or_else(|err| {
                tracing::error!(
                    target: "chunks",
                    ?err,
                    ?ancestor_hash,
                    ?prev_block_hash,
                    "failed to determine chunk forwarding, defaulting to no wait"
                );
                false
            });

        // If chunks forwarding is enabled,
        // we purposely do not send chunk request messages right away for new blocks. Such requests
        // will eventually be sent because of the `resend_chunk_requests` loop. However,
        // we want to give some time for any `PartialEncodedChunkForward` messages to arrive
        // before we send requests.
        if !should_wait_for_chunk_forwarding || fetch_from_archival || old_block {
            tracing::debug!(target: "chunks", height, %shard_id, ?chunk_hash, "requesting");
            let request_result = self.request_partial_encoded_chunk(
                height,
                &prev_block_hash,
                &ancestor_hash,
                shard_id,
                &chunk_hash,
                false,
                old_block,
                fetch_from_archival,
                me,
            );
            if let Err(err) = request_result {
                tracing::error!(target: "chunks", ?err, "error during requesting partial encoded chunk");
            }
        } else {
            tracing::debug!(target: "chunks",should_wait_for_chunk_forwarding, fetch_from_archival, old_block,  "delaying the chunk request");
        }
    }

    /// send chunk requests for some chunks in a block
    /// `chunks_to_request`: chunks to request
    /// `prev_hash`: hash of prev block of the block we are requesting missing chunks for
    ///              The function assumes the prev block is accepted
    fn request_chunks(
        &mut self,
        chunks_to_request: Vec<ShardChunkHeader>,
        prev_hash: CryptoHash,
        me: Option<&AccountId>,
    ) {
        let _span = debug_span!(
            target: "chunks",
            "request_chunks",
            ?prev_hash,
            num_chunks_to_request = chunks_to_request.len())
        .entered();
        for chunk_header in chunks_to_request {
            self.request_chunk_single(&chunk_header, prev_hash, false, me);
        }
    }

    /// Request chunks for an orphan block.
    /// `epoch_id`: epoch_id of the orphan block
    /// `ancestor_hash`: because BlockInfo for the immediate parent of an orphan block is not ready,
    ///                we use hash of an ancestor block of this orphan to request chunks. It must
    ///                satisfy
    ///                1) it is from the same epoch than `epoch_id`
    ///                2) it is processed
    ///                If the above conditions are not met, the request will be dropped
    fn request_chunks_for_orphan(
        &mut self,
        chunks_to_request: Vec<ShardChunkHeader>,
        epoch_id: &EpochId,
        ancestor_hash: CryptoHash,
        me: Option<&AccountId>,
    ) {
        let _span = debug_span!(
            target: "chunks",
            "request_chunks_for_orphan",
            ?ancestor_hash,
            ?epoch_id,
            num_chunks_to_request = chunks_to_request.len())
        .entered();
        let ancestor_epoch_id =
            unwrap_or_return!(self.epoch_manager.get_epoch_id_from_prev_block(&ancestor_hash));
        if epoch_id != &ancestor_epoch_id {
            return;
        }

        for chunk_header in chunks_to_request {
            self.request_chunk_single(&chunk_header, ancestor_hash, false, me)
        }
    }

    /// Resend chunk requests if haven't received it within expected time.
    pub fn resend_chunk_requests(&mut self) {
        let _span = tracing::trace_span!(
            target: "client",
            "resend_chunk_requests",
            header_head_height = self.chain_header_head.height,
            pool_size = self.requested_partial_encoded_chunks.len())
        .entered();
        let me = self.validator_signer.get().map(|signer| signer.validator_id().clone());
        // Process chunk one part requests.
        let requests = self.requested_partial_encoded_chunks.fetch(self.clock.now().into());
        for (chunk_hash, chunk_request) in requests {
            let fetch_from_archival =
                chunk_needs_to_be_fetched_from_archival(&chunk_request.ancestor_hash, &self.chain_header_head.last_block_hash,
                self.epoch_manager.as_ref()).unwrap_or_else(|err| {
                debug_assert!(false);
                tracing::error!(target: "chunks", ?err, "error during re-requesting partial encoded chunk, cannot determine whether to request from an archival node, defaulting to not");
                false
            });
            let old_block = self.chain_header_head.last_block_hash != chunk_request.prev_block_hash
                && self.chain_header_head.prev_block_hash != chunk_request.prev_block_hash;

            match self.request_partial_encoded_chunk(
                chunk_request.height,
                &chunk_request.prev_block_hash,
                &chunk_request.ancestor_hash,
                chunk_request.shard_id,
                &chunk_hash,
                self.clock.now() - chunk_request.added
                    >= self.requested_partial_encoded_chunks.switch_to_full_fetch_duration,
                old_block
                    || self.clock.now() - chunk_request.added
                        >= self.requested_partial_encoded_chunks.switch_to_others_duration,
                fetch_from_archival,
                me.as_ref(),
            ) {
                Ok(()) => {}
                Err(err) => {
                    debug_assert!(false);
                    tracing::error!(target: "chunks", ?err, "error during requesting partial encoded chunk");
                }
            }
        }
    }

    fn process_partial_encoded_chunk_request(
        &self,
        request: PartialEncodedChunkRequestMsg,
        route_back: CryptoHash,
        me: Option<&AccountId>,
    ) {
        if matches!(
            self.adv_distribute_chunks_mode,
            Some(AdvDistributeChunksMode::WithholdFromNonBlockProducer)
        ) {
            // In adversarial mode, do not respond to PartialEncodedChunkRequest messages.
            return;
        }
        let _span = tracing::debug_span!(
            target: "chunks",
            "process_partial_encoded_chunk_request",
            chunk_hash = %request.chunk_hash.0)
        .entered();
        tracing::debug!(target: "chunks",
            chunk_hash = %request.chunk_hash.0,
            part_ords = ?request.part_ords,
            shards = ?request.tracking_shards,
            account = ?me);

        let started = self.clock.now();
        let (source, response) = self.prepare_partial_encoded_chunk_response(request);
        let elapsed = (self.clock.now().signed_duration_since(started)).as_seconds_f64();
        let labels = [
            source.name_for_metrics(),
            if response.parts.is_empty() && response.receipts.is_empty() { "failed" } else { "ok" },
        ];
        metrics::PARTIAL_ENCODED_CHUNK_REQUEST_PROCESSING_TIME
            .with_label_values(&labels)
            .observe(elapsed);

        self.peer_manager_adapter.send(PeerManagerMessageRequest::NetworkRequests(
            NetworkRequests::PartialEncodedChunkResponse { route_back, response },
        ));
    }

    /// Finds the parts and receipt proofs asked for in the request, and returns a response
    /// containing whatever was found. See comment for PartialEncodedChunkResponseSource for
    /// an explanation of that part of the return value.
    /// Ensures the receipts in the response are in a deterministic order.
    fn prepare_partial_encoded_chunk_response(
        &self,
        request: PartialEncodedChunkRequestMsg,
    ) -> (PartialEncodedChunkResponseSource, PartialEncodedChunkResponseMsg) {
        let (src, mut response_msg) = self.prepare_partial_encoded_chunk_response_unsorted(request);
        match src {
            PartialEncodedChunkResponseSource::InMemoryCache => {
                metrics::PARTIAL_ENCODED_CHUNK_REQUEST_CACHE_HIT.inc();
            }
            PartialEncodedChunkResponseSource::None
            | PartialEncodedChunkResponseSource::PartialChunkOnDisk
            | PartialEncodedChunkResponseSource::ShardChunkOnDisk => {
                metrics::PARTIAL_ENCODED_CHUNK_REQUEST_CACHE_MISS.inc();
            }
        }
        // Note that the PartialChunks column is a write-once column, and needs
        // the values to be deterministic.
        response_msg.receipts.sort();
        (src, response_msg)
    }

    fn prepare_partial_encoded_chunk_response_unsorted(
        &self,
        request: PartialEncodedChunkRequestMsg,
    ) -> (PartialEncodedChunkResponseSource, PartialEncodedChunkResponseMsg) {
        let PartialEncodedChunkRequestMsg { chunk_hash, part_ords, mut tracking_shards } = request;
        let mut response = PartialEncodedChunkResponseMsg {
            chunk_hash: chunk_hash.clone(),
            parts: vec![],
            receipts: vec![],
        };
        let mut part_ords = part_ords.into_iter().collect::<HashSet<_>>();
        if part_ords.is_empty() && tracking_shards.is_empty() {
            // Don't bother looking up anything if none was requested at all.
            return (PartialEncodedChunkResponseSource::None, response);
        }
        // Try getting data from in-memory cache.
        if let Some(entry) = self.encoded_chunks.get(&chunk_hash) {
            Self::lookup_partial_encoded_chunk_from_cache(
                &mut part_ords,
                &mut tracking_shards,
                &mut response,
                entry,
            );
        }
        if part_ords.is_empty() && tracking_shards.is_empty() {
            // If we found all parts and receipts, return now.
            return (PartialEncodedChunkResponseSource::InMemoryCache, response);
        }

        // Try fetching partial encoded chunk from storage.
        if let Ok(partial_chunk) = self.store.get_partial_chunk(&chunk_hash) {
            Self::lookup_partial_encoded_chunk_from_partial_chunk_storage(
                part_ords,
                tracking_shards,
                &mut response,
                &partial_chunk,
            );
            // If we have found the partial chunk, then the shard chunk would not have
            // anything extra (since we populate the shard chunk iff we track the shard
            // but if that's the case we would've populated all parts and receipts to
            // the partial chunk as well).
            return (PartialEncodedChunkResponseSource::PartialChunkOnDisk, response);
        }

        // If we are an archival node we might have garbage collected the
        // partial chunk while we still keep the full chunk. We can get the
        // chunk, recalculate the parts and respond to the request.
        if let Ok(chunk) = self.store.get_chunk(&chunk_hash) {
            self.lookup_partial_encoded_chunk_from_chunk_storage(
                part_ords,
                tracking_shards,
                &mut response,
                &chunk,
            );
        }

        // Note that we return this source even if we didn't find anything on disk,
        // because we still spent the time to look for it on disk.
        (PartialEncodedChunkResponseSource::ShardChunkOnDisk, response)
    }

    /// Looks up the given part_ords and tracking_shards from the cache, appending
    /// any we have found into the response, and deleting those we have found from
    /// part_ords and tracking_shards.
    fn lookup_partial_encoded_chunk_from_cache(
        part_ords: &mut HashSet<u64>,
        tracking_shards: &mut HashSet<ShardId>,
        response: &mut PartialEncodedChunkResponseMsg,
        entry: &EncodedChunksCacheEntry,
    ) {
        part_ords.retain(|part_ord| {
            if let Some(part) = entry.parts.get(part_ord) {
                response.parts.push(part.clone());
                false
            } else {
                true
            }
        });
        tracking_shards.retain(|shard_id| {
            if let Some(receipt_proof) = entry.receipts.get(shard_id) {
                response.receipts.push(receipt_proof.clone());
                false
            } else {
                true
            }
        });
    }

    /// Looks up the given part_ords and tracking_shards from the partial chunks
    /// storage, appending any we have found into the response, and deleting those we
    /// have found from part_ords and tracking_shards.
    fn lookup_partial_encoded_chunk_from_partial_chunk_storage(
        part_ords: HashSet<u64>,
        tracking_shards: HashSet<ShardId>,
        response: &mut PartialEncodedChunkResponseMsg,
        partial_chunk: &PartialEncodedChunk,
    ) {
        for part in partial_chunk.parts() {
            if part_ords.contains(&part.part_ord) {
                response.parts.push(part.clone());
            }
        }
        for receipt in partial_chunk.prev_outgoing_receipts() {
            if tracking_shards.contains(&receipt.1.to_shard_id) {
                response.receipts.push(receipt.clone());
            }
        }
    }

    /// Looks up the given part_ords and tracking_shards from the cache, appending
    /// any we have found into the response.
    ///
    /// This requires encoding the chunk and as such is computationally
    /// expensive operation.  If possible, the request should be served from
    /// EncodedChunksCacheEntry or PartialEncodedChunk instead.
    // pub for testing
    fn lookup_partial_encoded_chunk_from_chunk_storage(
        &self,
        part_ords: HashSet<u64>,
        tracking_shards: HashSet<ShardId>,
        response: &mut PartialEncodedChunkResponseMsg,
        chunk: &ShardChunk,
    ) {
        let header = chunk.cloned_header();

        // Get outgoing receipts for the chunk and construct vector of their
        // proofs.
        let outgoing_receipts = chunk.prev_outgoing_receipts();
        let outgoing_receipts_proofs = make_outgoing_receipts_proofs(
            &header,
            outgoing_receipts.to_vec(),
            self.view_epoch_manager.as_ref(),
        );
        let present_receipts: HashMap<ShardId, _> = match outgoing_receipts_proofs {
            Ok(receipts) => {
                receipts.into_iter().map(|receipt| (receipt.1.to_shard_id, receipt)).collect()
            }
            Err(e) => {
                tracing::warn!(target: "chunks", chunk_hash = ?chunk.chunk_hash(), ?e, "not sending chunk, failed to make outgoing receipts proofs");
                return;
            }
        };

        // Construct EncodedShardChunk.  If we earlier determined that we will
        // need parity parts, instruct the constructor to calculate them as
        // well.  Otherwise we won’t bother.
        let (parts, encoded_length) = reed_solomon_encode(
            &self.rs,
            &TransactionReceipt(chunk.to_transactions().to_vec(), outgoing_receipts.to_vec()),
        );

        if header.encoded_length() != encoded_length as u64 {
            tracing::warn!(
                target: "chunks",
                chunk_hash = ?chunk.chunk_hash(),
                expected = %header.encoded_length(),
                calculated = %encoded_length,
                "not sending chunk, expected encoded length doesn't match calculated",
            );
            return;
        }

        let content = EncodedShardChunkBody { parts };
        let (encoded_merkle_root, merkle_paths) = content.get_merkle_hash_and_paths();
        if header.encoded_merkle_root() != &encoded_merkle_root {
            tracing::warn!(
                target: "chunks",
                chunk_hash = ?chunk.chunk_hash(),
                expected = ?header.encoded_merkle_root(),
                calculated = ?encoded_merkle_root,
                "not sending chunk, expected encoded merkle root doesn't match calculated",
            );
            return;
        }
        if merkle_paths.len() != content.parts.len() {
            tracing::warn!(
                target: "chunks",
                chunk_hash = ?chunk.chunk_hash(),
                expected = %merkle_paths.len(),
                calculated = %content.parts.len(),
                "not sending chunk, expected number of merkle paths doesn't match calculated",
            );
            return;
        }
        for (part_ord, (part, merkle_proof)) in
            content.parts.into_iter().zip(merkle_paths.into_iter()).enumerate()
        {
            if let Some(part) = part {
                if part_ords.contains(&(part_ord as u64)) {
                    response.parts.push(PartialEncodedChunkPart {
                        part_ord: part_ord as u64,
                        part,
                        merkle_proof,
                    });
                }
            }
        }
        for (shard_id, receipt_proof) in present_receipts {
            if tracking_shards.contains(&shard_id) {
                response.receipts.push(receipt_proof);
            }
        }
    }

    fn decode_encoded_chunk_if_complete(
        &mut self,
        mut chunk: EncodedShardChunk,
        me: Option<&AccountId>,
    ) -> Result<ChunkDecodeResult, Error> {
        let _span = debug_span!(
            target: "chunks",
            "decode_encoded_chunk_if_complete",
            height_included = chunk.cloned_header().height_included(),
            shard_id = %chunk.cloned_header().shard_id(),
            chunk_hash = ?chunk.chunk_hash())
        .entered();

        let encoded_length = chunk.encoded_length();
        if let Err(err) = reed_solomon_decode::<TransactionReceipt>(
            &self.rs,
            chunk.content_mut().parts.as_mut_slice(),
            encoded_length as usize,
        ) {
            tracing::debug!(target: "chunks", ?err, "invalid, failed to decode");
            return Ok(ChunkDecodeResult::Invalid(chunk));
        }

        let (merkle_root, merkle_paths) = chunk.content().get_merkle_hash_and_paths();
        if &merkle_root != chunk.encoded_merkle_root() {
            tracing::debug!(target: "chunks", ?merkle_root, chunk_encoded_merkle_root = ?chunk.encoded_merkle_root(), "invalid, wrong merkle root");
            return Ok(ChunkDecodeResult::Invalid(chunk));
        }

        let chunk = match ShardChunkWithEncoding::from_encoded_shard_chunk(chunk) {
            Ok(chunk) => chunk,
            Err((err, chunk)) => {
                // Not expected to be reachable because reed_solomon_decode above already
                // deserializes the content as TransactionReceipt.
                tracing::error!(target: "chunks", ?err, "invalid, failed to decode");
                return Ok(ChunkDecodeResult::Invalid(*chunk));
            }
        };

        if !validate_chunk_proofs(chunk.to_shard_chunk(), self.epoch_manager.as_ref())? {
            return Ok(ChunkDecodeResult::Invalid(chunk.into_parts().1));
        }

        self.requested_partial_encoded_chunks.remove(&chunk.to_encoded_shard_chunk().chunk_hash());
        match create_partial_chunk(
            &chunk,
            merkle_paths,
            me,
            self.epoch_manager.as_ref(),
            &self.shard_tracker,
        ) {
            Ok(partial_encoded_chunk) => {
                Ok(ChunkDecodeResult::Decoded(chunk.into_parts().0, partial_encoded_chunk))
            }
            Err(err) => {
                self.encoded_chunks.remove(&chunk.to_encoded_shard_chunk().chunk_hash());
                Err(err)
            }
        }
    }

    /// Add a part to current encoded chunk stored in memory. It's present only if One Part was present and signed correctly.
    fn validate_part(
        &self,
        merkle_root: MerkleHash,
        part: &PartialEncodedChunkPart,
        num_total_parts: usize,
        num_data_parts: usize,
    ) -> Result<(), Error> {
        if (part.part_ord as usize) >= num_total_parts {
            return Err(Error::InvalidChunkPartId);
        }

        let max_part_length = reed_solomon_part_length(MAX_CHUNK_SIZE_BYTES, num_data_parts);
        if part.part.len() > max_part_length {
            return Err(Error::InvalidChunkPartSize);
        }

        if !verify_path_with_index(
            merkle_root,
            &part.merkle_proof,
            &part.part,
            part.part_ord,
            num_total_parts as u64,
        ) {
            return Err(Error::InvalidMerkleProof);
        }

        Ok(())
    }

    fn validate_partial_encoded_chunk_forward(
        &self,
        forward: &PartialEncodedChunkForwardMsg,
        num_total_parts: usize,
        num_data_parts: usize,
    ) -> Result<(), Error> {
        let valid_hash = forward.is_valid_hash(); // check hash

        if !valid_hash {
            return Err(Error::InvalidPartMessage);
        }

        // check part merkle proofs
        if forward.parts.len() > self.epoch_manager.num_total_parts() {
            return Err(Error::TooManyChunkParts);
        }
        for part_info in &forward.parts {
            self.validate_part(forward.merkle_root, part_info, num_total_parts, num_data_parts)?;
        }

        // check signature
        let valid_signature = verify_chunk_header_signature_by_hash_and_parts(
            self.epoch_manager.as_ref(),
            &forward.chunk_hash,
            &forward.signature,
            &forward.prev_block_hash,
            forward.shard_id,
        )?;

        if !valid_signature {
            return Err(Error::InvalidChunkSignature);
        }

        Ok(())
    }

    /// Gets the header associated with the chunk hash from the `encoded_chunks` cache.
    /// An error is returned if the chunk is not present or the hash in the associated
    /// header does not match the given hash.
    fn get_partial_encoded_chunk_header(
        &self,
        chunk_hash: &ChunkHash,
    ) -> Result<ShardChunkHeader, Error> {
        let header = self
            .encoded_chunks
            .get(chunk_hash)
            .map(|encoded_chunk| encoded_chunk.header.clone())
            .ok_or(Error::UnknownChunk)?;

        // Check the hashes match
        if header.chunk_hash() != chunk_hash {
            byzantine_assert!(false);
            return Err(Error::InvalidChunkHeader);
        }

        Ok(header)
    }

    fn insert_forwarded_chunk(&mut self, forward: PartialEncodedChunkForwardMsg) {
        let chunk_hash = forward.chunk_hash.clone();
        let num_total_parts = self.epoch_manager.num_total_parts() as u64;
        match self.chunk_forwards_cache.get_mut(&chunk_hash) {
            None => {
                // Never seen this chunk hash before, collect the parts and cache them
                let parts = forward.parts.into_iter().filter_map(|part| {
                    let part_ord = part.part_ord;
                    if part_ord > num_total_parts {
                        tracing::warn!(target: "chunks", "received chunk part with part_ord greater than the total number of chunks");
                        None
                    } else {
                        Some((part_ord, part))
                    }
                }).collect();
                self.chunk_forwards_cache.put(chunk_hash, parts);
            }

            Some(existing_parts) => {
                for part in forward.parts {
                    let part_ord = part.part_ord;
                    if part_ord > num_total_parts {
                        tracing::warn!(target: "chunks", "received chunk part with part_ord greater than the total number of chunks");
                        continue;
                    }
                    existing_parts.insert(part_ord, part);
                }
            }
        }
    }

    fn process_partial_encoded_chunk_forward(
        &mut self,
        forward: PartialEncodedChunkForwardMsg,
        me: Option<&AccountId>,
    ) -> Result<ProcessChunkForwardResult, Error> {
        let chunk_requested =
            self.requested_partial_encoded_chunks.contains_key(&forward.chunk_hash);
        if !chunk_requested && !self.encoded_chunks.height_within_horizon(forward.height_created) {
            metrics::PARTIAL_ENCODED_CHUNK_OUTSIDE_HORIZON.inc();
            return Ok(ProcessChunkForwardResult::OutsideHorizon);
        }

        let num_total_parts = self.epoch_manager.num_total_parts();
        let num_data_parts = self.epoch_manager.num_data_parts();
        let maybe_header = self
            .validate_partial_encoded_chunk_forward(&forward, num_total_parts, num_data_parts)
            .and_then(|_| self.get_partial_encoded_chunk_header(&forward.chunk_hash));

        let header = match maybe_header {
            Ok(header) => Ok(header),
            Err(Error::UnknownChunk) => {
                // We don't know this chunk yet; cache the forwarded part
                // to be used after we get the header.
                self.insert_forwarded_chunk(forward);
                metrics::PARTIAL_ENCODED_CHUNK_FORWARD_CACHED_WITHOUT_HEADER.inc();
                // A normal and expected case, not an error.
                return Ok(ProcessChunkForwardResult::CachedWithoutHeader);
            }
            Err(Error::ChainError(chain_error)) => {
                match chain_error {
                    near_chain::Error::DBNotFoundErr(_) => {
                        // prev_block unknown or ChunkProducers DB not populated yet —
                        // cache the forward for later validation.
                        self.insert_forwarded_chunk(forward);
                        metrics::PARTIAL_ENCODED_CHUNK_FORWARD_CACHED_WITHOUT_PREV_BLOCK.inc();
                        // A normal and expected case, not an error.
                        return Ok(ProcessChunkForwardResult::CachedWithoutPrevBlock);
                    }
                    // Some other error occurred, we don't know how to handle it
                    _ => Err(Error::ChainError(chain_error)),
                }
            }
            Err(err) => Err(err),
        }?;
        // A V2 envelope is fine here even under EarlyKickout: it  is destructured right after validation, never persisted or sent.
        let partial_chunk = PartialEncodedChunk::V2(PartialEncodedChunkV2 {
            header,
            parts: forward.parts,
            prev_outgoing_receipts: Vec::new(),
        });
        self.process_partial_encoded_chunk(MaybeValidated::from_validated(partial_chunk), me)?;
        Ok(ProcessChunkForwardResult::Processed)
    }

    /// Preliminary chunk header validation. Checks shard_id and protocol_version
    /// using epoch-based resolution, and verifies the producer signature at arrival:
    /// under `EarlyKickout` via the anchored producer lookup, otherwise
    /// via epoch-based producer resolution. This drops an unauthenticated
    /// chunk before it is cached, so it cannot claim the dedup slot.
    ///
    // The epoch_id is resolved via a three-layer fallback:
    // 1) if prev_block_hash is processed, we use that
    // 2) if we have sent request for the chunk, we know the `ancestor_hash` from the original
    //    request and we know that get_epoch_id_from_prev_block(ancestor_hash) =
    //    get_epoch_id_from_prev_block(prev_block_hash). Thus, we can calculate epoch_id
    //    from ancestor_hash
    // 3) otherwise, we use the current chain_head to calculate epoch id. In this case,
    //    we are not sure if we are using the correct epoch id, thus `epoch_id_confirmed` is false.
    //    And if the validation fails in this case, we actually can't say if the chunk is actually
    //    invalid. So we must return chain_error instead of return error
    fn validate_chunk_header_preliminary(
        &self,
        header: &ShardChunkHeader,
        anchor: Option<(CryptoHash, EpochId)>,
    ) -> Result<(), Error> {
        let chunk_hash = header.chunk_hash();
        let _span = debug_span!(target: "chunks", "validate_chunk_header_preliminary", ?chunk_hash)
            .entered();

        let (epoch_id, epoch_id_confirmed) = {
            let prev_block_hash = *header.prev_block_hash();
            let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&prev_block_hash);
            if let Ok(epoch_id) = epoch_id {
                (epoch_id, true)
            } else if let Some(request_info) =
                self.requested_partial_encoded_chunks.get_request_info(&chunk_hash)
            {
                let ancestor_hash = request_info.ancestor_hash;
                let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&ancestor_hash)?;
                (epoch_id, true)
            } else {
                // we can safely unwrap here because chain head must already be accepted
                let epoch_id = self
                    .epoch_manager
                    .get_epoch_id_from_prev_block(&self.chain_head.last_block_hash)
                    .unwrap();
                (epoch_id, false)
            }
        };

        // Helper to convert errors to DBNotFoundErr if epoch ID is not confirmed.
        // This allows the caller to re-try chunk validation later.
        let err_mapper = |err: Error| -> Error {
            if epoch_id_confirmed {
                byzantine_assert!(false);
                err
            } else {
                DBNotFoundErr(format!("block {:?}", header.prev_block_hash())).into()
            }
        };

        self.verify_chunk_shard_id(header, epoch_id).map_err(err_mapper)?;
        self.verify_chunk_protocol_version(header, epoch_id).map_err(err_mapper)?;
        // Does not depend on the epoch, so it is not mapped to a retry.
        Self::verify_chunk_bandwidth_requests(header)?;

        let protocol_version = self
            .epoch_manager
            .get_epoch_protocol_version(&epoch_id)
            .map_err(|err| err_mapper(err.into()))?;
        if ProtocolFeature::EarlyKickout.enabled(protocol_version) {
            let Some((prev_prev_block_hash, header_epoch_id)) = anchor else {
                return Err(err_mapper(Error::InvalidChunkHeader));
            };
            if epoch_id_confirmed {
                if header_epoch_id != epoch_id {
                    return Err(err_mapper(Error::InvalidChunkHeader));
                }
            } else {
                let possible_epochs = self
                    .epoch_manager
                    .possible_epochs_of_height_around_tip(&self.chain_head, header.height_created())
                    .map_err(|err| err_mapper(err.into()))?;
                if !possible_epochs.contains(&header_epoch_id) {
                    return Err(err_mapper(Error::InvalidChunkHeader));
                }
            }
            let key = ChunkProductionKey {
                epoch_id: header_epoch_id,
                shard_id: header.shard_id(),
                height_created: header.height_created(),
            };
            let producer = resolve_and_verify_anchored_producer(
                self.epoch_manager.as_ref(),
                &key,
                header.prev_block_hash(),
                &prev_prev_block_hash,
                self.store.store_ref(),
                "chunk",
            )?;
            if !header.signature().verify(chunk_hash.as_ref(), producer.public_key()) {
                return Err(Error::InvalidChunkSignature);
            }
        } else {
            // Pre-`EarlyKickout` path: no producer reassignment exists, so the
            // producer resolved epoch-based from `epoch_id` is authoritative.
            self.verify_chunk_header_signature(header, epoch_id).map_err(err_mapper)?;
        }

        Ok(())
    }

    fn verify_chunk_header_signature(
        &self,
        header: &ShardChunkHeader,
        epoch_id: EpochId,
    ) -> Result<(), Error> {
        let sig_valid = verify_chunk_header_signature_with_epoch_manager(
            self.epoch_manager.as_ref(),
            header,
            epoch_id,
        )?;
        if !sig_valid {
            return Err(Error::InvalidChunkSignature);
        }
        Ok(())
    }

    /// Full chunk header validation when prev_block_hash is known to be processed.
    /// Uses hash-based chunk producer lookup for signature verification (DB-backed
    /// when EarlyKickout is enabled), plus epoch-based shard_id and protocol_version.
    fn validate_chunk_header_full(
        &self,
        header: &ShardChunkHeader,
        epoch_id: EpochId,
    ) -> Result<(), Error> {
        let chunk_hash = header.chunk_hash();
        let _span =
            debug_span!(target: "chunks", "validate_chunk_header_full", ?chunk_hash).entered();

        let sig_valid = verify_chunk_header_signature_by_hash(self.epoch_manager.as_ref(), header)?;
        if !sig_valid {
            byzantine_assert!(false);
            return Err(Error::InvalidChunkSignature);
        }

        self.verify_chunk_shard_id(header, epoch_id)?;
        self.verify_chunk_protocol_version(header, epoch_id)?;
        Self::verify_chunk_bandwidth_requests(header)?;

        Ok(())
    }

    fn verify_chunk_shard_id(
        &self,
        header: &ShardChunkHeader,
        epoch_id: EpochId,
    ) -> Result<(), Error> {
        let shard_ids = self.epoch_manager.shard_ids(&epoch_id)?;
        if !shard_ids.contains(&header.shard_id()) {
            return Err(Error::InvalidChunkShardId);
        }
        Ok(())
    }

    fn verify_chunk_protocol_version(
        &self,
        header: &ShardChunkHeader,
        epoch_id: EpochId,
    ) -> Result<(), Error> {
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(&epoch_id)?;
        header.validate_version(protocol_version).map_err(|_| Error::InvalidChunkHeader)
    }

    /// Rejects more requests than `MAX_SUPPORTED_SHARDS`, not the epoch's shard count:
    /// missing chunks and resharding carry requests over from earlier layouts.
    fn verify_chunk_bandwidth_requests(header: &ShardChunkHeader) -> Result<(), Error> {
        match header.bandwidth_requests() {
            None => {}
            Some(BandwidthRequests::V1(bandwidth_requests)) => {
                if bandwidth_requests.requests.len() > MAX_SUPPORTED_SHARDS {
                    return Err(Error::TooManyBandwidthRequests);
                }
            }
        }
        Ok(())
    }

    /// Inserts the header if it is not already known, and process the forwarded chunk parts cached
    /// for this chunk, if any. Returns true if the header was newly inserted or forwarded parts
    /// were newly processed.
    fn insert_header_if_not_exists_and_process_cached_chunk_forwards(
        &mut self,
        header: &ShardChunkHeader,
    ) -> bool {
        let header_known_before = self.encoded_chunks.get(&header.chunk_hash()).is_some();
        if self.encoded_chunks.get_or_insert_from_header(header).complete {
            return false;
        }
        if let Some(parts) = self.chunk_forwards_cache.pop(&header.chunk_hash()) {
            // Note that we don't need any further validation for the forwarded part.
            // The forwarded part was earlier validated via validate_partial_encoded_chunk_forward,
            // which checks the part against the merkle root in the forward message, and the merkle
            // root is checked against the chunk hash in the forward message, and that chunk hash
            // is used to identify the chunk. Furthermore, it's OK to directly use the header if
            // it is the first time we learn of the header here, because later when we call
            // try_process_chunk_parts_and_receipts, we will perform a header validation if we
            // didn't already.
            self.encoded_chunks.merge_in_partial_encoded_chunk(
                header,
                parts.into_values(),
                Vec::new().into_iter(),
            );
            return true;
        }
        !header_known_before
    }

    /// Processes a partial encoded chunk message, which means
    /// 1) Checks that the partial encoded chunk message is valid, including checking
    ///    header, parts and receipts
    /// 2) If the chunk message is valid, save the parts and receipts in cache
    /// 3) Forwards newly received owned parts to other validators, if any
    /// 4) Processes forwarded chunk parts that haven't been processed yet
    /// 5) Checks if the chunk has all parts and receipts, if so and if the node cares about the shard,
    ///    decodes and persists the full chunk
    ///
    /// Params
    /// `partial_encoded_chunk`: the partial encoded chunk needs to be processed. `MaybeValidated`
    ///                          denotes whether the chunk header has been validated or not
    ///
    /// Returns
    ///  ProcessPartialEncodedChunkResult::Known: if all information in
    ///    the `partial_encoded_chunk` is already known and no further processing is needed
    ///  ProcessPartialEncodedChunkResult::NeedBlock: if the previous block is needed
    ///    to finish processing
    ///  ProcessPartialEncodedChunkResult::NeedMorePartsOrReceipts: if more parts and receipts
    ///    are needed for processing the full chunk
    ///  ProcessPartialEncodedChunkResult::HaveAllPartsAndReceipts: if all parts and
    ///    receipts in the chunk are received and the chunk has been processed.
    ///  ProcessPartialEncodedChunkResult::NeedsBlockChunkDropped: process request is
    ///    received earlier than Block for the same height and the chunk has been dropped
    ///    without processing any part of it.
    ///  ProcessPartialEncodedChunkResult::OutsideHorizon: if the chunk is
    ///    outside of the horizon and the chunk has been dropped without processing any part
    ///    of it.
    #[instrument(
        target = "chunks",
        level = "debug",
        "process_partial_encoded_chunk",
        skip_all,
        fields(
            height = partial_encoded_chunk.get_inner().height_created(),
            height_included = partial_encoded_chunk.get_inner().height_included(),
            shard_id = %partial_encoded_chunk.get_inner().shard_id(),
            chunk_hash = ?partial_encoded_chunk.get_inner().chunk_hash(),
            part_ords = ?partial_encoded_chunk.get_inner().parts().iter().map(|p| p.part_ord).collect::<Vec<_>>(),
            tag_chunk_distribution = true)
    )]
    fn process_partial_encoded_chunk(
        &mut self,
        partial_encoded_chunk: MaybeValidated<PartialEncodedChunk>,
        me: Option<&AccountId>,
    ) -> Result<ProcessPartialEncodedChunkResult, Error> {
        let anchor = {
            let pec = partial_encoded_chunk.get_inner();
            match (pec.prev_prev_block_hash(), pec.epoch_id()) {
                (Some(prev_prev_block_hash), Some(epoch_id)) => {
                    Some((*prev_prev_block_hash, *epoch_id))
                }
                _ => None,
            }
        };
        let chunk = partial_encoded_chunk.get_inner();
        let chunk_hash = chunk.chunk_hash().clone();
        tracing::debug!(
            target: "chunks",
            parts = ?chunk.parts().iter().map(|p| p.part_ord).collect::<Vec<_>>(),
            "process partial encoded chunk");
        // Verify the partial encoded chunk is valid and worth processing
        // 1.a Leave if we received known chunk
        let num_data_parts = self.epoch_manager.num_data_parts();
        if let Some(entry) = self.encoded_chunks.get(&chunk_hash) {
            if entry.complete {
                return Ok(ProcessPartialEncodedChunkResult::Known);
            }
            if entry.decode_failed {
                return Ok(ProcessPartialEncodedChunkResult::DecodeFailed);
            }
            tracing::debug!(target: "chunks", num_parts_in_cache = entry.parts.len(), total_needed = num_data_parts, tag_chunk_distribution = true);
        } else {
            tracing::debug!(target: "chunks", num_parts_in_cache = 0, total_needed = num_data_parts, tag_chunk_distribution = true);
        }

        // 1.b Checking chunk height
        let chunk_requested = self.requested_partial_encoded_chunks.contains_key(&chunk_hash);
        if !chunk_requested {
            let height_created = chunk.height_created();
            if !self.encoded_chunks.height_within_horizon(height_created) {
                metrics::PARTIAL_ENCODED_CHUNK_OUTSIDE_HORIZON.inc();
                tracing::debug!(target: "chunks", ?chunk_hash, height_created, "Dropping a chunk outside of the horizon");
                return Ok(ProcessPartialEncodedChunkResult::OutsideHorizon);
            }
            // We shouldn't process un-requested chunk if we have seen one with same (height_created + shard_id) but different chunk_hash
            if let Some(hash) = self
                .encoded_chunks
                .get_chunk_hash_by_height_and_shard(height_created, chunk.shard_id())
            {
                if *hash != chunk_hash {
                    tracing::debug!(
                        target: "client",
                        ?chunk_hash,
                        height_created,
                        shard_id = %chunk.shard_id(),
                        ?hash,
                        "rejecting un-requested chunk because mismatched hash"
                    );
                    return Err(Error::DuplicateChunkHeight);
                }
            }
        }

        // 1.c checking header validity (preliminary: shard_id + protocol_version only,
        // signature is checked later in validate_chunk_header_full when prev_block is ready)
        match partial_encoded_chunk.validate_with(|pec| {
            let header = pec.cloned_header();
            self.validate_chunk_header_preliminary(&header, anchor).map(|()| true)
        }) {
            Err(Error::ChainError(chain_error)) => match chain_error {
                // validate_chunk_header_preliminary returns DBNotFoundError if the previous
                // block (or the anchor) is not ready. In this case, we still return a valid
                // result instead of an error so the chunk is retried later.
                near_chain::Error::DBNotFoundErr(_) => {
                    tracing::trace!(
                        target: "client",
                        ?chunk_hash,
                        height_created = %partial_encoded_chunk.get_inner().height_created(),
                        shard_id = %partial_encoded_chunk.get_inner().shard_id(),
                        "dropping partial encoded chunk because we don't have enough information to validate it"
                    );
                    return Ok(ProcessPartialEncodedChunkResult::NeedsBlockChunkDropped(Box::new(
                        partial_encoded_chunk.into_inner(),
                    )));
                }
                _ => return Err(chain_error.into()),
            },
            Err(err) => return Err(err),
            Ok(_) => (),
        }
        let PartialEncodedChunkV2 { header, parts, prev_outgoing_receipts } =
            partial_encoded_chunk.into_inner().into();

        // 1.d Checking part_ords' validity
        let num_total_parts = self.epoch_manager.num_total_parts();
        if parts.len() > num_total_parts {
            return Err(Error::TooManyChunkParts);
        }
        for part_info in &parts {
            // TODO: only validate parts we care about
            // https://github.com/near/nearcore/issues/5885
            self.validate_part(
                *header.encoded_merkle_root(),
                part_info,
                num_total_parts,
                num_data_parts,
            )?;
        }

        // 1.e Checking receipts validity
        for proof in &prev_outgoing_receipts {
            // TODO: only validate receipts we care about
            // https://github.com/near/nearcore/issues/5885
            // we can't simply use prev_block_hash to check if the node tracks this shard or not
            // because prev_block_hash may not be ready
            //
            // from_shard_id is not covered by the receipts merkle root, so it must be checked
            // explicitly.
            if proof.1.from_shard_id != header.shard_id()
                || !proof.verify_against_receipt_root(*header.prev_outgoing_receipts_root())
            {
                byzantine_assert!(false);
                return Err(Error::ChainError(near_chain::Error::InvalidReceiptsProof));
            }
        }

        // 2. Consider it valid; merge parts and receipts included in the partial encoded chunk
        // into chunk cache
        let new_part_ords = self.encoded_chunks.merge_in_partial_encoded_chunk(
            &header,
            parts.iter().cloned(),
            prev_outgoing_receipts.into_iter(),
        );

        // 3. Forward my parts to others tracking this chunk's shard
        // It's possible that the previous block has not been processed yet. We will want to
        // forward the chunk parts in this case, so we try our best to estimate current epoch id
        // using the chain head. At epoch boundary, it could happen that this epoch id is not the
        // actual epoch of the block, which is ok. In the worst case, chunk parts are not forwarded to the
        // the right block producers, which may make validators wait for chunks for a little longer,
        // but it doesn't affect the correctness of the protocol.
        if let Ok(epoch_id) =
            self.epoch_manager.get_epoch_id_from_prev_block(header.prev_block_hash())
        {
            self.send_partial_encoded_chunk_to_chunk_trackers(
                &header,
                parts.into_iter(),
                new_part_ords,
                &epoch_id,
                header.prev_block_hash(),
                // Parent is processed: anchor the next producer on it so an active
                // blacklist forwards to the real (reassigned) producer.
                Some(header.prev_block_hash()),
                me,
            )?;
        } else {
            let epoch_id = self
                .epoch_manager
                .get_epoch_id_from_prev_block(&self.chain_head.last_block_hash)?;
            self.send_partial_encoded_chunk_to_chunk_trackers(
                &header,
                parts.into_iter(),
                new_part_ords,
                &epoch_id,
                &self.chain_head.last_block_hash.clone(),
                // Parent not processed: no anchor, keep the static sampler.
                None,
                me,
            )?;
        };

        // 4. Process the forwarded parts in chunk_forwards_cache.
        self.insert_header_if_not_exists_and_process_cached_chunk_forwards(&header);

        // 5. Check if the chunk is complete; requesting more if not.
        let result = self.try_process_chunk_parts_and_receipts(&header, me)?;
        match result {
            ProcessPartialEncodedChunkResult::NeedMorePartsOrReceipts => {
                // This may be the first time we see this chunk, so mark it in the request pool.
                // If it's not already requested for, next time we resend requests we would
                // request the chunk.
                self.request_chunk_single_mark_only(&header, me);
            }
            _ => {}
        }
        Ok(result)
    }

    fn process_partial_encoded_chunk_response(
        &mut self,
        response: PartialEncodedChunkResponseMsg,
        me: Option<&AccountId>,
    ) -> Result<(), Error> {
        let header = self.get_partial_encoded_chunk_header(&response.chunk_hash)?;
        // A V2 envelope is fine here even under EarlyKickout: it  is destructured right after validation, never persisted or sent.
        let partial_chunk = PartialEncodedChunk::new(header, response.parts, response.receipts);
        // We already know the header signature is valid because we read it from the
        // shard manager.
        self.process_partial_encoded_chunk(MaybeValidated::from_validated(partial_chunk), me)?;
        Ok(())
    }

    /// Let the ShardsManager know about the chunk header, when encountering that chunk header
    /// from the block and the chunk is possibly not yet known to the ShardsManager.
    fn process_chunk_header_from_block(
        &mut self,
        header: &ShardChunkHeader,
        me: Option<&AccountId>,
    ) -> Result<(), Error> {
        if self.insert_header_if_not_exists_and_process_cached_chunk_forwards(header) {
            self.try_process_chunk_parts_and_receipts(header, me)?;
        }
        Ok(())
    }

    /// Checks if the chunk has all parts and receipts, if so and if the node cares about the shard,
    /// decodes and persists the full chunk
    /// `header`: header of the chunk. It must be known by `ShardsManager`, either
    ///           by previous call to `process_partial_encoded_chunk` or `request_partial_encoded_chunk`
    fn try_process_chunk_parts_and_receipts(
        &mut self,
        header: &ShardChunkHeader,
        me: Option<&AccountId>,
    ) -> Result<ProcessPartialEncodedChunkResult, Error> {
        let chunk_hash = header.chunk_hash();
        let _span = debug_span!(
            target: "chunks",
            "try_process_chunk_parts_and_receipts",
            height_included = header.height_included(),
            ?chunk_hash)
        .entered();
        // The logic from now on requires previous block is processed because
        // calculating owner parts requires that, so we first check
        // whether prev_block_hash is in the chain, if not, returns NeedBlock
        let prev_block_hash = header.prev_block_hash();
        let epoch_id = match self.epoch_manager.get_epoch_id_from_prev_block(&prev_block_hash) {
            Ok(epoch_id) => epoch_id,
            Err(_) => {
                tracing::debug!(target: "chunks", ?prev_block_hash, "block not found");
                return Ok(ProcessPartialEncodedChunkResult::NeedBlock);
            }
        };
        // Full validation (including signature via hash-based DB lookup) now that
        // prev_block is processed. Preliminary validation only checks structural fields
        // (shard_id, protocol_version) — the signature is deferred to here.
        if let Some(chunk_entry) = self.encoded_chunks.get(&chunk_hash) {
            if !chunk_entry.header_fully_validated {
                let res = self.validate_chunk_header_full(header, epoch_id);
                match res {
                    Ok(()) => {
                        self.encoded_chunks.mark_entry_validated(&chunk_hash);
                    }
                    Err(err) => {
                        return match err {
                            Error::ChainError(chain_error) => {
                                tracing::debug!(target: "chunks", ?chain_error);
                                Err(chain_error.into())
                            }
                            err => {
                                // the chunk header is invalid
                                // remove this entry from the cache and remove the request from the request pool
                                tracing::debug!(target: "chunks", ?err, "chunk header is invalid");
                                self.encoded_chunks.remove(&chunk_hash);
                                self.requested_partial_encoded_chunks.remove(&chunk_hash);
                                Err(err)
                            }
                        };
                    }
                }
            }
        } else {
            tracing::debug!(target: "chunks", ?chunk_hash, "unknown chunk");
            return Err(Error::UnknownChunk);
        }

        // Now check whether we have all parts and receipts needed for the given chunk
        // Note that have_all_parts and have_all_receipts don't mean that we have every part and receipt
        // in this chunk, it simply means that we have the parts and receipts that we need for this
        // chunk. See comments in has_all_parts and has_all_receipts to see the conditions.
        // we can safely unwrap here because we already checked that chunk_hash exist in encoded_chunks
        let entry = self.encoded_chunks.get(&chunk_hash).unwrap();
        let have_all_parts = self.has_all_parts(&prev_block_hash, entry, me)?;
        let have_all_receipts = self.has_all_receipts(&prev_block_hash, entry)?;
        let num_data_parts = self.epoch_manager.num_data_parts();
        let can_reconstruct = entry.parts.len() >= num_data_parts;

        if can_reconstruct {
            self.encoded_chunks.mark_can_reconstruct(&chunk_hash);
        }

        if have_all_receipts {
            self.encoded_chunks.mark_received_all_receipts(&chunk_hash);
        }

        let chunk_producer = self
            .epoch_manager
            .get_chunk_producer_info_from_prev_block(&prev_block_hash, header.shard_id())?
            .take_account_id();

        if have_all_parts {
            self.encoded_chunks.mark_received_all_parts(&chunk_hash);
            if self.encoded_chunks.mark_chunk_for_inclusion(&chunk_hash) {
                self.client_adapter.send(
                    ShardsManagerResponse::ChunkHeaderReadyForInclusion {
                        chunk_header: header.clone(),
                        chunk_producer: chunk_producer.clone(),
                    }
                    .span_wrap(),
                );
            }
        }
        // we can safely unwrap here because we already checked that chunk_hash exist in encoded_chunks
        let entry = self.encoded_chunks.get(&chunk_hash).unwrap();

        let cares_about_shard = self
            .shard_tracker
            .cares_about_shard_this_or_next_epoch(&prev_block_hash, header.shard_id());

        tracing::debug!(target: "chunks", cares_about_shard, can_reconstruct, have_all_parts, have_all_receipts);
        if !cares_about_shard && have_all_parts && have_all_receipts {
            // If we don't care about the shard, we only need the parts and the receipts that we
            // own, before marking the chunk as completed.
            let partial_chunk = make_partial_encoded_chunk_from_owned_parts_and_needed_receipts(
                header.clone(),
                entry.parts.values().cloned(),
                entry.receipts.values().cloned(),
                me,
                self.epoch_manager.as_ref(),
                &self.shard_tracker,
            )?;

            self.complete_chunk(partial_chunk, None);
            return Ok(ProcessPartialEncodedChunkResult::HaveAllPartsAndReceipts);
        }

        // If we can reconstruct the chunk, then all parts and receipts are available so we can
        // always complete the chunk.
        if can_reconstruct {
            let mut encoded_chunk = EncodedShardChunk::from_header(
                header.clone(),
                self.epoch_manager.num_total_parts(),
            );

            for (part_ord, part_entry) in &entry.parts {
                encoded_chunk.content_mut().parts[*part_ord as usize] =
                    Some(part_entry.part.clone());
            }
            let num_fetched_parts = encoded_chunk.content().num_fetched_parts();
            assert!(
                num_fetched_parts >= num_data_parts,
                "expected enough parts to reconstruct chunk, got {num_fetched_parts}/{num_data_parts}",
            );

            match self.decode_encoded_chunk_if_complete(encoded_chunk, me)? {
                ChunkDecodeResult::Decoded(shard_chunk, partial_chunk) => {
                    // For consistency, only persist shard_chunk if we actually care about the
                    // shard. Don't persist if we don't care about the shard, even if we
                    // accidentally got enough parts to reconstruct the full shard.
                    if cares_about_shard {
                        self.complete_chunk(partial_chunk, Some(shard_chunk));
                    } else {
                        self.complete_chunk(partial_chunk, None);
                    }
                    return Ok(ProcessPartialEncodedChunkResult::HaveAllPartsAndReceipts);
                }
                ChunkDecodeResult::Invalid(encoded_chunk) => {
                    tracing::warn!(
                        target: "chunks",
                        ?chunk_hash,
                        height = header.height_created(),
                        shard_id = %header.shard_id(),
                        %chunk_producer,
                        "chunk decode failed, poisoning cache entry",
                    );
                    metrics::CHUNK_DECODE_FAILED_TOTAL
                        .with_label_values(&[&header.shard_id().to_string()])
                        .inc();
                    // Build a PartialEncodedChunk from the cache entry's parts
                    // (which include merkle proofs) for persisting to
                    // DBCol::PartialChunks so block-syncing peers can fetch them.
                    let entry = self
                        .encoded_chunks
                        .get(&chunk_hash)
                        .expect("cache entry must exist; we just decoded from it");
                    let partial_chunk = make_partial_encoded_chunk(
                        header.clone(),
                        entry.parts.values().cloned().collect(),
                        entry.receipts.values().cloned().collect(),
                        self.epoch_manager.as_ref(),
                    )?;
                    self.encoded_chunks.mark_decode_failed(&chunk_hash);
                    self.requested_partial_encoded_chunks.remove(&chunk_hash);
                    self.client_adapter.send(
                        ShardsManagerResponse::ChunkCompleted {
                            partial_chunk,
                            decoded_chunk: DecodedChunk::Invalid(encoded_chunk),
                        }
                        .span_wrap(),
                    );
                    return Ok(ProcessPartialEncodedChunkResult::DecodeFailed);
                }
            }
        }
        Ok(ProcessPartialEncodedChunkResult::NeedMorePartsOrReceipts)
    }

    /// A helper function to be called after a chunk is considered complete
    fn complete_chunk(
        &mut self,
        partial_chunk: PartialEncodedChunk,
        shard_chunk: Option<ShardChunk>,
    ) {
        let _span = debug_span!(target: "chunks", "complete_chunk").entered();
        let chunk_hash = partial_chunk.chunk_hash();
        self.encoded_chunks.mark_entry_complete(&chunk_hash);
        self.encoded_chunks.remove_from_cache_if_outside_horizon(&chunk_hash);
        self.requested_partial_encoded_chunks.remove(&chunk_hash);
        tracing::debug!(target: "chunks", ?chunk_hash, "completed chunk");
        let decoded_chunk = match shard_chunk {
            Some(chunk) => DecodedChunk::Valid(chunk),
            None => DecodedChunk::None,
        };
        self.client_adapter.send(
            ShardsManagerResponse::ChunkCompleted { partial_chunk, decoded_chunk }.span_wrap(),
        );
    }

    /// Try to process chunks in the chunk cache whose previous block hash is `prev_block_hash` and
    /// who are not marked as complete yet
    /// This function is needed because chunks in chunk cache will only be marked as complete after
    /// the previous block is accepted. So we need to check if there are any chunks can be marked as
    /// complete when a new block is accepted.
    fn check_incomplete_chunks(&mut self, prev_block_hash: &CryptoHash, me: Option<&AccountId>) {
        let _span =
            tracing::debug_span!(target: "chunks", "check_incomplete_chunks", ?prev_block_hash)
                .entered();
        let mut chunks_to_process = vec![];
        if let Some(chunk_hashes) = self.encoded_chunks.get_incomplete_chunks(prev_block_hash) {
            for chunk_hash in chunk_hashes {
                tracing::debug!(target: "chunks", ?chunk_hash, "incomplete chunk");
                if let Some(entry) = self.encoded_chunks.get(chunk_hash) {
                    chunks_to_process.push(entry.header.clone());
                }
            }
        }
        for header in chunks_to_process {
            tracing::debug!(target: "chunks",
                chunk_hash = ?header.chunk_hash(),
                ?prev_block_hash,
                "try to process incomplete chunk");
            if let Err(err) = self.try_process_chunk_parts_and_receipts(&header, me) {
                tracing::error!(target: "chunks", ?err, "unexpected error processing orphan chunk");
            }
        }
    }

    /// Send the parts of the partial_encoded_chunk that are owned by `self.me()` to the
    /// other validators that are tracking the shard.
    fn send_partial_encoded_chunk_to_chunk_trackers(
        &self,
        chunk_header: &ShardChunkHeader,
        parts: impl Iterator<Item = PartialEncodedChunkPart>,
        part_ords: HashSet<u64>,
        epoch_id: &EpochId,
        latest_block_hash: &CryptoHash,
        // Grandparent anchor for resolving the next chunk's producer. `Some` only
        // when the current chunk's parent is processed (so its ChunkProducers row
        // exists); `None` on the orphan/fallback path routes to the static sampler.
        anchor: Option<&CryptoHash>,
        me: Option<&AccountId>,
    ) -> Result<(), Error> {
        let me = match me {
            Some(me) => me,
            None => return Ok(()),
        };
        let owned_parts = parts
            .filter(|part| {
                part_ords.contains(&part.part_ord)
                    && self
                        .epoch_manager
                        .get_part_owner(epoch_id, part.part_ord)
                        .is_ok_and(|owner| &owner == me)
            })
            .collect::<Vec<_>>();

        if owned_parts.is_empty() {
            return Ok(());
        }

        let forward =
            PartialEncodedChunkForwardMsg::from_header_and_parts(chunk_header, owned_parts);

        // Here we concatenate the lists of block producers for the current epoch
        // and for the next. The loop below performs deduplication.
        let next_epoch_id = self.epoch_manager.get_next_epoch_id(latest_block_hash)?;
        let this_epoch_block_producers =
            self.epoch_manager.get_epoch_block_producers_ordered(&epoch_id)?;
        let next_epoch_block_producers =
            self.epoch_manager.get_epoch_block_producers_ordered(&next_epoch_id)?;
        let block_producers: Vec<_> =
            this_epoch_block_producers.into_iter().chain(next_epoch_block_producers).collect();

        let current_chunk_height = chunk_header.height_created();

        // Parts are forwarded to all block producers (of this epoch or next)
        // which care about the shard.
        let shard_id = chunk_header.shard_id();
        let mut accounts_forwarded_to = HashSet::new();
        accounts_forwarded_to.insert(me.clone());
        let next_chunk_height =
            current_chunk_height.checked_add(1).ok_or(Error::InvalidChunkHeader)?;
        let next_chunk_producer = self
            .epoch_manager
            .get_chunk_producer_info_anchored(anchor, epoch_id, next_chunk_height, shard_id)?
            .take_account_id();
        for bp in block_producers {
            let bp_account_id = bp.take_account_id();

            if self.shard_tracker.cares_about_shard_this_or_next_epoch_for_account_id(
                &bp_account_id,
                latest_block_hash,
                shard_id,
            ) {
                if accounts_forwarded_to.insert(bp_account_id.clone()) {
                    self.peer_manager_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                        NetworkRequests::PartialEncodedChunkForward {
                            account_id: bp_account_id,
                            forward: forward.clone(),
                        },
                    ));
                }
            }
        }

        if accounts_forwarded_to.insert(next_chunk_producer.clone()) {
            self.peer_manager_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                NetworkRequests::PartialEncodedChunkForward {
                    account_id: next_chunk_producer,
                    forward,
                },
            ));
        }

        Ok(())
    }

    /// Returns true if we have all the necessary receipts for this chunk entry to process it.
    /// NOTE: this doesn't mean that we got *all* the receipts.
    /// It means that we have all receipts included in this chunk sending to the shards we track.
    fn has_all_receipts(
        &self,
        prev_block_hash: &CryptoHash,
        chunk_entry: &EncodedChunksCacheEntry,
    ) -> Result<bool, Error> {
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(prev_block_hash)?;
        for shard_id in self.epoch_manager.shard_ids(&epoch_id)? {
            if !chunk_entry.receipts.contains_key(&shard_id) {
                if need_receipt(prev_block_hash, shard_id, &self.shard_tracker) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Returns true if we have all the parts that are needed to validate the block.
    /// NOTE: this doesn't mean that we got *all* the parts (as given verifier only needs the ones
    /// for which it is the 'owner').
    fn has_all_parts(
        &self,
        prev_block_hash: &CryptoHash,
        chunk_entry: &EncodedChunksCacheEntry,
        me: Option<&AccountId>,
    ) -> Result<bool, Error> {
        for part_ord in 0..self.epoch_manager.num_total_parts() {
            let part_ord = part_ord as u64;
            if !chunk_entry.parts.contains_key(&part_ord) {
                if need_part(prev_block_hash, part_ord, me, self.epoch_manager.as_ref())? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    #[instrument(target = "client", level = "debug", "distribute_encoded_chunk", skip_all, fields(
        height = %partial_chunk.height_created(),
        shard_id = %partial_chunk.shard_id(),
        chunk_hash = ?partial_chunk.chunk_hash(),
        tag_chunk_distribution = true
    ))]
    fn distribute_encoded_chunk(
        &mut self,
        partial_chunk: PartialEncodedChunk,
        encoded_chunk: &EncodedShardChunk,
        merkle_paths: &[MerklePath],
        outgoing_receipts: Vec<Receipt>,
        me: Option<&AccountId>,
    ) -> Result<(), Error> {
        let shard_id = encoded_chunk.shard_id();
        let _timer = metrics::DISTRIBUTE_ENCODED_CHUNK_TIME
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        // TODO: if the number of validators exceeds the number of parts, this logic must be changed
        let chunk_header = encoded_chunk.cloned_header();
        #[cfg(not(feature = "test_features"))]
        debug_assert_eq!(chunk_header, partial_chunk.cloned_header());
        let prev_block_hash = chunk_header.prev_block_hash();

        let mut block_producer_mapping = HashMap::new();
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&prev_block_hash)?;

        let anchor =
            partial_chunk.prev_prev_block_hash().copied().zip(partial_chunk.epoch_id().copied());

        for part_ord in 0..self.epoch_manager.num_total_parts() {
            let part_ord = part_ord as u64;
            let to_whom = self.epoch_manager.get_part_owner(&epoch_id, part_ord).unwrap();

            let entry = block_producer_mapping.entry(to_whom).or_insert_with(Vec::new);
            entry.push(part_ord);
        }

        // Receipt proofs need to be distributed to the block producers of the next epoch
        // because they already start tracking the shard in the current epoch.
        let next_epoch_id = self.epoch_manager.get_next_epoch_id(prev_block_hash)?;
        let next_epoch_block_producers =
            self.epoch_manager.get_epoch_block_producers_ordered(&next_epoch_id)?;
        for bp in next_epoch_block_producers {
            if !block_producer_mapping.contains_key(bp.account_id()) {
                block_producer_mapping.insert(bp.account_id().clone(), vec![]);
            }
        }

        let receipt_proofs = make_outgoing_receipts_proofs(
            &chunk_header,
            outgoing_receipts,
            self.epoch_manager.as_ref(),
        )?
        .into_iter()
        .map(Arc::new)
        .collect::<Vec<_>>();
        for (to_whom, part_ords) in block_producer_mapping {
            let part_receipt_proofs = receipt_proofs
                .iter()
                .filter(|proof| {
                    let proof_shard_id = proof.1.to_shard_id;
                    self.shard_tracker.cares_about_shard_this_or_next_epoch_for_account_id(
                        &to_whom,
                        &prev_block_hash,
                        proof_shard_id,
                    )
                })
                .cloned()
                .collect();

            let partial_encoded_chunk = encoded_chunk
                .create_partial_encoded_chunk_with_arc_receipts(
                    part_ords,
                    part_receipt_proofs,
                    &merkle_paths,
                    anchor,
                );

            if Some(&to_whom) != me {
                if matches!(
                    self.adv_distribute_chunks_mode,
                    Some(AdvDistributeChunksMode::WithholdFromNonBlockProducer)
                ) {
                    let block_producer = self
                        .epoch_manager
                        .get_block_producer(&epoch_id, chunk_header.height_created())
                        .unwrap();
                    if to_whom != block_producer {
                        continue;
                    }
                }
                self.peer_manager_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                    NetworkRequests::PartialEncodedChunkMessage {
                        account_id: to_whom,
                        partial_encoded_chunk,
                    },
                ));
            }
        }

        // Add it to the set of chunks to be included in the next block
        let (parts, receipts) = partial_chunk.into_parts_and_receipt_proofs();
        self.encoded_chunks.merge_in_partial_encoded_chunk(&chunk_header, parts, receipts);
        self.encoded_chunks.mark_chunk_for_inclusion(&chunk_header.chunk_hash());

        Ok(())
    }

    pub fn handle_client_request(&mut self, request: ShardsManagerRequestFromClient) {
        let _span = tracing::debug_span!(
            target: "chunks",
            "shards_manager_request_from_client",
            "type" = <&'static str>::from(&request)
        )
        .entered();
        let me = self.validator_signer.get().map(|signer| signer.validator_id().clone());
        let me = me.as_ref();
        match request {
            ShardsManagerRequestFromClient::ProcessChunkHeaderFromBlock(chunk_header) => {
                if let Err(e) = self.process_chunk_header_from_block(&chunk_header, me) {
                    tracing::warn!(target: "chunks", ?e, "error processing chunk header from block");
                }
            }
            ShardsManagerRequestFromClient::UpdateChainHeads { head, header_head } => {
                self.update_chain_heads(head, header_head)
            }
            ShardsManagerRequestFromClient::DistributeEncodedChunk {
                partial_chunk,
                encoded_chunk,
                merkle_paths,
                outgoing_receipts,
            } => {
                if let Err(e) = self.distribute_encoded_chunk(
                    partial_chunk,
                    &encoded_chunk,
                    &merkle_paths,
                    outgoing_receipts,
                    me,
                ) {
                    tracing::warn!(target: "chunks", ?e, "error distributing encoded chunk");
                }
            }
            ShardsManagerRequestFromClient::RequestChunks { chunks_to_request, prev_hash } => {
                self.request_chunks(chunks_to_request, prev_hash, me)
            }
            ShardsManagerRequestFromClient::RequestChunksForOrphan {
                chunks_to_request,
                epoch_id,
                ancestor_hash,
            } => self.request_chunks_for_orphan(chunks_to_request, &epoch_id, ancestor_hash, me),
            ShardsManagerRequestFromClient::CheckIncompleteChunks(prev_block_hash) => {
                self.check_incomplete_chunks(&prev_block_hash, me)
            }
            ShardsManagerRequestFromClient::ProcessOrRequestChunk {
                candidate_chunk,
                request_header,
                prev_hash,
            } => {
                if let Err(err) = self.process_partial_encoded_chunk(candidate_chunk.into(), me) {
                    tracing::debug!(target: "chunks", ?err, "error processing partial encoded chunk");
                    self.request_chunk_single(&request_header, prev_hash, false, me);
                }
            }
            ShardsManagerRequestFromClient::ProcessOrRequestChunkForOrphan {
                candidate_chunk,
                request_header,
                ancestor_hash,
                epoch_id,
            } => {
                if let Err(e) = self.process_partial_encoded_chunk(candidate_chunk.into(), me) {
                    tracing::debug!(target: "chunks", ?e, "error processing partial encoded chunk");
                    self.request_chunks_for_orphan(
                        vec![request_header],
                        &epoch_id,
                        ancestor_hash,
                        me,
                    );
                }
            }
        }
    }

    pub fn handle_network_request(
        &mut self,
        request: ShardsManagerRequestFromNetwork,
    ) -> HandleNetworkRequestResult {
        let _span = tracing::debug_span!(
            target: "chunks",
            "shards_manager_request_from_network",
            "type" = <&'static str>::from(&request)
        )
        .entered();
        let me = self.validator_signer.get().map(|signer| signer.validator_id().clone());
        let me = me.as_ref();
        match request {
            ShardsManagerRequestFromNetwork::ProcessPartialEncodedChunk(partial_encoded_chunk, recv_permit) => {
                match self.process_partial_encoded_chunk(partial_encoded_chunk.into(), me) {
                    Ok(ProcessPartialEncodedChunkResult::NeedsBlockChunkDropped(chunk)) => {
                        const RETRY_CHUNK_PROCESSING_DELAY: Duration = Duration::milliseconds(10);
                        return HandleNetworkRequestResult::RetryProcessing(
                            Box::new(ShardsManagerRequestFromNetwork::ProcessPartialEncodedChunk(*chunk, recv_permit)),
                            RETRY_CHUNK_PROCESSING_DELAY);
                    },
                    Ok(ProcessPartialEncodedChunkResult::Known) |
                    Ok(ProcessPartialEncodedChunkResult::HaveAllPartsAndReceipts) |
                    Ok(ProcessPartialEncodedChunkResult::NeedMorePartsOrReceipts) |
                    Ok(ProcessPartialEncodedChunkResult::NeedBlock) |
                    Ok(ProcessPartialEncodedChunkResult::OutsideHorizon) |
                    Ok(ProcessPartialEncodedChunkResult::DecodeFailed) => { return HandleNetworkRequestResult::Ok; }
                    Err(e) => {
                        tracing::debug!(target: "chunks", ?e, "error processing partial encoded chunk");
                        return HandleNetworkRequestResult::Err;
                    },
                }
            }
            ShardsManagerRequestFromNetwork::ProcessPartialEncodedChunkForward(
                partial_encoded_chunk_forward,
                _recv_permit,
            ) => {
                self.process_partial_encoded_chunk_forward(partial_encoded_chunk_forward, me)
                    .map_or_else(
                        |e| {
                        tracing::debug!(target: "chunks", ?e, "error processing partial encoded chunk forward");
                        return HandleNetworkRequestResult::Err;
                        },
                        |_|{ return HandleNetworkRequestResult::Ok; }
                    )
            }
            ShardsManagerRequestFromNetwork::ProcessPartialEncodedChunkResponse {
                partial_encoded_chunk_response,
                received_time,
                recv_permit: _recv_permit,
            } => {
                metrics::PARTIAL_ENCODED_CHUNK_RESPONSE_DELAY.observe(
                    (self.clock.now().signed_duration_since(received_time)).as_seconds_f64(),
                );
                self.process_partial_encoded_chunk_response(partial_encoded_chunk_response, me)
                    .map_or_else(
                        |e| {
                            tracing::debug!(target: "chunks", ?e, "error processing partial encoded chunk response");
                            return HandleNetworkRequestResult::Err;
                        },
                        |_| { return HandleNetworkRequestResult::Ok; }
                    )
            }
            ShardsManagerRequestFromNetwork::ProcessPartialEncodedChunkRequest {
                partial_encoded_chunk_request,
                route_back,
                recv_permit: _recv_permit,
            } => {
                self.process_partial_encoded_chunk_request(
                    partial_encoded_chunk_request,
                    route_back,
                    me,
                );
                HandleNetworkRequestResult::Ok
            }
        }
    }
}

/// Indicates where we fetched the response to a PartialEncodedChunkRequest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartialEncodedChunkResponseSource {
    /// No lookup was performed.
    None,
    /// We only had to look into the in-memory partial chunk cache.
    InMemoryCache,
    /// We had to look at the PartialChunk column on disk.
    PartialChunkOnDisk,
    /// We had to look at the ShardChunk column on disk, and if we found it,
    /// reconstructed the partial chunk from it.
    ShardChunkOnDisk,
}

impl PartialEncodedChunkResponseSource {
    /// Returns the name to be used for exporting prometheus metrics.
    pub fn name_for_metrics(&self) -> &'static str {
        match self {
            PartialEncodedChunkResponseSource::None => "none",
            PartialEncodedChunkResponseSource::InMemoryCache => "cache",
            PartialEncodedChunkResponseSource::PartialChunkOnDisk => "partial",
            PartialEncodedChunkResponseSource::ShardChunkOnDisk => "chunk",
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::logic::{make_outgoing_receipts_proofs, persist_chunk};
    use crate::test_utils::*;
    use assert_matches::assert_matches;
    use near_async::messaging::IntoSender;
    use near_async::time::FakeClock;
    use near_chain_configs::MutableConfigValue;
    use near_chain_configs::default_chunks_cache_height_horizon;
    use near_network::types::NetworkRequests;
    use near_primitives::bandwidth_scheduler::{
        BandwidthRequest, BandwidthRequestBitmap, BandwidthRequestsV1,
    };
    use near_primitives::borsh::{self, BorshDeserialize};
    use near_primitives::hash::CryptoHash;
    use near_primitives::sharding::ShardChunkHeaderInner;
    use near_primitives::test_utils::create_test_signer;
    use near_primitives::types::EpochId;
    use near_primitives::validator_signer::EmptyValidatorSigner;
    use near_primitives::version::{PROTOCOL_VERSION, ProtocolVersion};
    use std::sync::Arc;

    fn mutable_validator_signer(account_id: &AccountId) -> MutableValidatorSigner {
        MutableConfigValue::new(
            Some(Arc::new(EmptyValidatorSigner::new(account_id.clone()))),
            "validator_signer",
        )
    }

    /// should not request partial encoded chunk from self
    #[test]
    fn test_request_partial_encoded_chunk_from_self() {
        let fixture = ChunkTestFixture::default();
        let clock = FakeClock::default();

        // `me` = chunk producer for the mock chunk's shard and height.
        // The point of the test: requests for that chunk's parts must never
        // target self; fallback selection should pick a different BP target.
        let me = fixture
            .epoch_manager
            .get_chunk_producer_info(&ChunkProductionKey {
                epoch_id: EpochId::default(),
                height_created: fixture.mock_chunk_header.height_created(),
                shard_id: fixture.mock_chunk_header.shard_id(),
            })
            .unwrap()
            .take_account_id();

        let mut shards_manager = ShardsManagerActor::new(
            clock.clock(),
            mutable_validator_signer(&me),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        let added = clock.now().into();
        shards_manager.requested_partial_encoded_chunks.insert(
            fixture.mock_chunk_header.chunk_hash().clone(),
            ChunkRequestInfo {
                height: fixture.mock_chunk_header.height_created(),
                ancestor_hash: *fixture.mock_chunk_header.prev_block_hash(),
                prev_block_hash: *fixture.mock_chunk_header.prev_block_hash(),
                shard_id: fixture.mock_chunk_header.shard_id(),
                added,
                last_requested: added,
            },
        );
        clock.advance(CHUNK_REQUEST_RETRY * 2);
        shards_manager.resend_chunk_requests();

        // Inspect ALL emitted PartialEncodedChunkRequest messages: none should
        // target `me`, and at least one should have a non-None targeted
        // account (proving the BP-fallback path fired).
        let mut request_count = 0;
        let mut had_targeted_account = false;
        while let Some(msg) = fixture.mock_network.pop() {
            if let NetworkRequests::PartialEncodedChunkRequest { target, .. } =
                msg.as_network_requests_ref()
            {
                request_count += 1;
                assert_ne!(
                    target.account_id.as_ref(),
                    Some(&me),
                    "should not request chunk parts from self"
                );
                if target.account_id.is_some() {
                    had_targeted_account = true;
                }
            }
        }
        assert!(request_count > 0, "expected at least one PartialEncodedChunkRequest");
        assert!(
            had_targeted_account,
            "expected at least one request to target a non-self block producer (fallback path)"
        );
    }

    #[test]
    fn test_resend_chunk_requests() {
        // Test that resending chunk requests won't request for parts the node already received
        let mut fixture = ChunkTestFixture::new(true, 3, 6, 1, true, pre_early_kickout_version());
        let clock = FakeClock::default();
        let mut shards_manager = ShardsManagerActor::new(
            clock.clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        // process chunk part 0
        let partial_encoded_chunk = fixture.make_partial_encoded_chunk(&[0]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::NeedBlock);

        // should not request part 0
        shards_manager.request_chunk_single(
            &fixture.mock_chunk_header,
            CryptoHash::default(),
            false,
            Some(&fixture.mock_shard_tracker),
        );
        let collect_request_parts = |fixture: &mut ChunkTestFixture| -> HashSet<u64> {
            let mut parts = HashSet::new();
            while let Some(r) = fixture.mock_network.pop() {
                match r.as_network_requests_ref() {
                    NetworkRequests::PartialEncodedChunkRequest { request, .. } => {
                        for part_ord in &request.part_ords {
                            parts.insert(*part_ord);
                        }
                    }
                    _ => {}
                }
            }
            parts
        };
        let requested_parts = collect_request_parts(&mut fixture);
        assert_eq!(
            requested_parts,
            (1..fixture.mock_chunk_parts.len() as u64).collect::<HashSet<_>>()
        );

        // process chunk part 1
        let partial_encoded_chunk = fixture.make_partial_encoded_chunk(&[1]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::NeedBlock);

        // resend request and check chunk part 0 and 1 are not requested again
        clock.advance(CHUNK_REQUEST_RETRY * 2);
        shards_manager.resend_chunk_requests();

        let requested_parts = collect_request_parts(&mut fixture);
        assert_eq!(
            requested_parts,
            (2..fixture.mock_chunk_parts.len() as u64).collect::<HashSet<_>>()
        );

        // immediately resend chunk requests
        // this should not send any new requests because it doesn't pass the time check
        shards_manager.resend_chunk_requests();
        let requested_parts = collect_request_parts(&mut fixture);
        assert_eq!(requested_parts, HashSet::new());
    }

    #[test]
    fn test_invalid_chunk() {
        // Test that process_partial_encoded_chunk will reject invalid chunk
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        // part id > num parts
        let mut partial_encoded_chunk = fixture.make_partial_encoded_chunk(&[0]);
        let bad_part_ord = fixture.mock_chunk_parts.len() as u64;
        match &mut partial_encoded_chunk {
            PartialEncodedChunk::V1(chunk) => chunk.parts[0].part_ord = bad_part_ord,
            PartialEncodedChunk::V2(chunk) => chunk.parts[0].part_ord = bad_part_ord,
            PartialEncodedChunk::V3(chunk) => chunk.parts[0].part_ord = bad_part_ord,
        }
        let result = shards_manager.process_partial_encoded_chunk(
            MaybeValidated::from(partial_encoded_chunk),
            Some(&fixture.mock_shard_tracker),
        );
        assert_matches!(result, Err(Error::InvalidChunkPartId));

        // TODO: add more test cases
    }

    #[test]
    fn test_chunk_forwarding_dedup() {
        // Tests that we only forward a chunk if it's the first time we receive it.
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_chunk_part_owner),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let count_num_forward_msgs = |fixture: &ChunkTestFixture| {
            fixture
                .mock_network
                .requests
                .read()
                .iter()
                .filter(|request| match request.as_network_requests_ref() {
                    NetworkRequests::PartialEncodedChunkForward { .. } => true,
                    _ => false,
                })
                .count()
        };
        let non_owned_part_ords: Vec<u64> = (0..(fixture.epoch_manager.num_total_parts() as u64))
            .filter(|ord| !fixture.mock_part_ords.contains(ord))
            .collect();
        // Received 3 partial encoded chunks; the owned part is received 3 times, but should
        // only forward the part on receiving it the first time.
        let mut partial_encoded_chunks = vec![
            fixture
                .make_partial_encoded_chunk(&[non_owned_part_ords[0], fixture.mock_part_ords[0]]),
            fixture
                .make_partial_encoded_chunk(&[non_owned_part_ords[1], fixture.mock_part_ords[0]]),
            fixture
                .make_partial_encoded_chunk(&[non_owned_part_ords[2], fixture.mock_part_ords[0]]),
        ];
        shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunks.remove(0)),
                Some(&fixture.mock_chunk_part_owner),
            )
            .unwrap();
        let num_forward_msgs_after_first_receiving = count_num_forward_msgs(&fixture);
        assert!(num_forward_msgs_after_first_receiving > 0);
        shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunks.remove(0)),
                Some(&fixture.mock_chunk_part_owner),
            )
            .unwrap();
        shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunks.remove(0)),
                Some(&fixture.mock_chunk_part_owner),
            )
            .unwrap();
        let num_forward_msgs_after_receiving_duplicates = count_num_forward_msgs(&fixture);
        assert_eq!(
            num_forward_msgs_after_receiving_duplicates,
            num_forward_msgs_after_first_receiving
        );
    }

    #[derive(PartialEq, Eq, Debug)]
    struct RequestChunksResult {
        marked_as_requested: bool,
        sent_request_message_immediately: bool,
        sent_request_message_after_timeout: bool,
    }

    /// Make ShardsManager request a chunk when run as the given account ID.
    fn run_request_chunks_with_account(
        fixture: &ChunkTestFixture,
        account_id: Option<AccountId>,
    ) -> RequestChunksResult {
        let clock = FakeClock::default();
        let validator = MutableConfigValue::new(
            account_id.clone().map(|id| Arc::new(EmptyValidatorSigner::new(id))),
            "validator_signer",
        );
        let mut shards_manager = ShardsManagerActor::new(
            clock.clock(),
            validator,
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        shards_manager.insert_header_if_not_exists_and_process_cached_chunk_forwards(
            &fixture.mock_chunk_header,
        );
        shards_manager.request_chunks(
            vec![fixture.mock_chunk_header.clone()],
            *fixture.mock_chunk_header.prev_block_hash(),
            account_id.as_ref(),
        );
        let marked_as_requested = shards_manager
            .requested_partial_encoded_chunks
            .contains_key(&fixture.mock_chunk_header.chunk_hash());

        let mut sent_request_message_immediately = false;
        while let Some(_) = fixture.mock_network.pop() {
            sent_request_message_immediately = true;
        }
        clock.advance(CHUNK_REQUEST_RETRY * 2);
        shards_manager.resend_chunk_requests();
        let mut sent_request_message_after_timeout = false;
        while let Some(_) = fixture.mock_network.pop() {
            sent_request_message_after_timeout = true;
        }
        RequestChunksResult {
            marked_as_requested,
            sent_request_message_immediately,
            sent_request_message_after_timeout,
        }
    }

    #[test]
    // test that
    // when a non validator requests chunks, the request is sent immediately
    // when a validator requests chunks, the request is recorded but not sent, because it
    // will wait for chunks being forwarded
    fn test_chunk_forward_non_validator() {
        // A non-validator that tracks all shards should request immediately.
        let mut fixture = ChunkTestFixture::new(false, 3, 12, 12, true, PROTOCOL_VERSION);
        assert_eq!(
            run_request_chunks_with_account(&mut fixture, None),
            RequestChunksResult {
                marked_as_requested: true,
                sent_request_message_immediately: true,
                sent_request_message_after_timeout: true,
            }
        );

        // still a non-validator because the account id is not a validator account id
        assert_eq!(
            run_request_chunks_with_account(&mut fixture, None),
            RequestChunksResult {
                marked_as_requested: true,
                sent_request_message_immediately: true,
                sent_request_message_after_timeout: true,
            }
        );

        // when a tracking chunk producer request chunks, the request should not be send
        // immediately.
        let account_id = Some(fixture.mock_shard_tracker.clone());
        assert_eq!(
            run_request_chunks_with_account(&mut fixture, account_id),
            RequestChunksResult {
                marked_as_requested: true,
                sent_request_message_immediately: false,
                sent_request_message_after_timeout: true,
            }
        );
    }

    #[test]
    // Test that when a validator receives a chunk before the chunk header, it should store
    // the forward and use it when it receives the header
    fn test_receive_forward_before_header() {
        // Here we test the case when the chunk is received, its previous block is not processed yet
        // We want to verify that the chunk forward can be stored and wait to be processed in this
        // case too
        let fixture = ChunkTestFixture::new(true, 2, 4, 4, false, pre_early_kickout_version());
        let clock = FakeClock::default();
        let mut shards_manager = ShardsManagerActor::new(
            clock.clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let (most_parts, other_parts) = {
            let mut most_parts = fixture.mock_chunk_parts.clone();
            let n = most_parts.len();
            let other_parts = most_parts.split_off(n - (n / 4));
            (most_parts, other_parts)
        };
        let forward = PartialEncodedChunkForwardMsg::from_header_and_parts(
            &fixture.mock_chunk_header,
            most_parts,
        );
        // The validator receives the chunk forward
        assert!(
            shards_manager
                .process_partial_encoded_chunk_forward(forward, Some(&fixture.mock_shard_tracker))
                .is_ok()
        );
        let partial_encoded_chunk = fixture.wrap_partial_encoded_chunk(
            fixture.mock_chunk_header.clone(),
            other_parts,
            Vec::new(),
        );
        // The validator receives a chunk header with the rest of the parts it needed
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();

        match result {
            ProcessPartialEncodedChunkResult::NeedBlock => (),
            other_result => panic!("Expected NeedBlock, but got {:?}", other_result),
        }
        // Now try to request for this chunk, first explicitly, and then through resend_chunk_requests.
        // No requests should have been sent since all the required parts were contained in the
        // forwarded parts.
        shards_manager.request_chunks_for_orphan(
            vec![fixture.mock_chunk_header.clone()],
            &EpochId::default(),
            CryptoHash::default(),
            Some(&fixture.mock_shard_tracker),
        );
        clock.advance(CHUNK_REQUEST_RETRY * 2);
        shards_manager.resend_chunk_requests();
        assert!(
            fixture
                .mock_network
                .requests
                .read()
                .iter()
                .find(|r| {
                    match r.as_network_requests_ref() {
                        NetworkRequests::PartialEncodedChunkRequest { .. } => true,
                        _ => false,
                    }
                })
                .is_none()
        );
    }

    #[test]
    // Test that when a validator receives a chunk forward before the chunk header, and that the
    // chunk header first arrives as part of a block, it should store the forward and use it
    // when it receives the header.
    fn test_receive_forward_before_chunk_header_from_block() {
        let fixture = ChunkTestFixture::default();
        let clock = FakeClock::default();
        let mut shards_manager = ShardsManagerActor::new(
            clock.clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let forward = PartialEncodedChunkForwardMsg::from_header_and_parts(
            &fixture.mock_chunk_header,
            fixture.mock_chunk_parts.clone(),
        );
        // The validator receives the chunk forward
        assert!(
            shards_manager
                .process_partial_encoded_chunk_forward(forward, Some(&fixture.mock_shard_tracker))
                .is_ok(),
        );
        // The validator then receives the block, which is missing chunks; it notifies the
        // ShardsManager of the chunk header, and ShardsManager is able to complete the chunk
        // because of the forwarded parts.shards_manager
        shards_manager.insert_header_if_not_exists_and_process_cached_chunk_forwards(
            &fixture.mock_chunk_header,
        );
        let process_result = shards_manager
            .try_process_chunk_parts_and_receipts(
                &fixture.mock_chunk_header,
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        match process_result {
            ProcessPartialEncodedChunkResult::HaveAllPartsAndReceipts => {}
            _ => {
                panic!("Unexpected process_result: {:?}", process_result);
            }
        }
        assert_eq!(fixture.count_chunk_completion_messages(), 1);
        // Requesting it again should not send any actual requests as the chunk is already
        // complete. Sleeping and resending later should also not send any requests.
        shards_manager.request_chunk_single(
            &fixture.mock_chunk_header,
            *fixture.mock_chunk_header.prev_block_hash(),
            false,
            Some(&fixture.mock_shard_tracker),
        );

        clock.advance(CHUNK_REQUEST_RETRY * 2);
        shards_manager.resend_chunk_requests();
        assert!(
            fixture
                .mock_network
                .requests
                .read()
                .iter()
                .find(|r| {
                    match r.as_network_requests_ref() {
                        NetworkRequests::PartialEncodedChunkRequest { .. } => true,
                        _ => false,
                    }
                })
                .is_none()
        );
    }

    #[test]
    fn test_chunk_cache_hit_for_produced_chunk() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        shards_manager
            .distribute_encoded_chunk(
                fixture.make_partial_encoded_chunk(&fixture.all_part_ords),
                &fixture.mock_encoded_chunk,
                &fixture.mock_merkle_paths,
                fixture.mock_outgoing_receipts.clone(),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::InMemoryCache);
        assert_eq!(response.parts.len(), fixture.all_part_ords.len());
    }

    #[test]
    fn test_chunk_cache_hit_for_received_chunk() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        shards_manager
            .process_partial_encoded_chunk(
                fixture.make_partial_encoded_chunk(&fixture.all_part_ords).into(),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::InMemoryCache);
        assert_eq!(response.parts.len(), fixture.all_part_ords.len());
    }

    #[test]
    fn test_mismatched_height_rejected_at_arrival() {
        let fixture = early_kickout_fixture();
        let mut shards_manager = make_shards_manager(&fixture);

        let epoch_id = fixture.mock_epoch_id;
        let shard_id = fixture.mock_chunk_header.shard_id();
        let bad_height = fixture.mock_chunk_header.height_created() + 3;
        let producer = fixture
            .epoch_manager
            .get_chunk_producer_info(&ChunkProductionKey {
                epoch_id,
                shard_id,
                height_created: bad_height,
            })
            .unwrap()
            .take_account_id();
        let signer = create_test_signer(producer.as_str());

        let mut header = fixture.mock_chunk_header.clone();
        let ShardChunkHeader::V3(ref mut v3) = header else {
            panic!("fixture must produce a V3 chunk header");
        };
        let ShardChunkHeaderInner::V5(ref mut inner) = v3.inner else {
            panic!("fixture must produce a V5 inner");
        };
        inner.height_created = bad_height;
        v3.init(); // recompute the chunk_hash for the modified inner
        v3.signature = signer.sign_bytes(v3.hash.as_ref());

        let chunk_hash = header.chunk_hash().clone();
        let partial = fixture.wrap_partial_encoded_chunk(
            header,
            fixture.mock_chunk_parts.clone(),
            Vec::new(),
        );

        let result = shards_manager.process_partial_encoded_chunk(
            MaybeValidated::from(partial),
            Some(&fixture.mock_shard_tracker),
        );

        assert_matches!(
            result,
            Err(Error::ChainError(near_chain::Error::InvalidPartialChunkStateWitness(_)))
        );
        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_none(),
            "a header whose height does not match its anchor must not be cached at arrival"
        );
    }

    #[test]
    fn test_chunk_response_for_uncached_partial_chunk() {
        let mut fixture = ChunkTestFixture::default();
        let shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        persist_chunk(
            Arc::new(fixture.make_partial_encoded_chunk(&fixture.all_part_ords)),
            None,
            &mut fixture.chain_store,
        );

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::PartialChunkOnDisk);
        assert_eq!(response.parts.len(), fixture.all_part_ords.len());
    }

    #[test]
    fn test_chunk_response_for_uncached_shard_chunk() {
        let mut fixture = ChunkTestFixture::default();
        let shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        let mut update = fixture.chain_store.store_update();
        let shard_chunk = fixture.mock_encoded_chunk.decode_chunk().unwrap();
        update.save_chunk(shard_chunk);
        update.commit();

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::ShardChunkOnDisk);
        assert_eq!(response.parts.len(), fixture.all_part_ords.len());
    }

    #[test]
    fn test_chunk_response_combining_cache_and_partial_chunks() {
        let mut fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        // Split the part ords into two groups.
        assert!(fixture.all_part_ords.len() >= 2);
        let (cache_ords, partial_ords) =
            fixture.all_part_ords.split_at(fixture.all_part_ords.len() / 2);

        shards_manager
            .process_partial_encoded_chunk(
                fixture.make_partial_encoded_chunk(cache_ords).into(),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();

        persist_chunk(
            Arc::new(fixture.make_partial_encoded_chunk(partial_ords)),
            None,
            &mut fixture.chain_store,
        );
        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::PartialChunkOnDisk);
        assert_eq!(response.parts.len(), fixture.all_part_ords.len());
    }

    #[test]
    fn test_chunk_response_combining_cache_and_shard_chunks() {
        let mut fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        // Only add half of the parts to the cache.
        assert!(fixture.all_part_ords.len() >= 2);

        shards_manager
            .process_partial_encoded_chunk(
                fixture
                    .make_partial_encoded_chunk(
                        &fixture.all_part_ords[0..fixture.all_part_ords.len() / 2],
                    )
                    .into(),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();

        let mut update = fixture.chain_store.store_update();
        let shard_chunk = fixture.mock_encoded_chunk.decode_chunk().unwrap();
        update.save_chunk(shard_chunk);
        update.commit();

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::ShardChunkOnDisk);
        assert_eq!(response.parts.len(), fixture.all_part_ords.len());
    }

    #[test]
    fn test_chunk_response_combining_cache_and_partial_chunks_with_some_missing() {
        let mut fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        // Split the part ords into three groups; put one in cache, the second in partial
        // and the third is missing. We should return the first two groups.
        assert!(fixture.all_part_ords.len() >= 3);
        let n = fixture.all_part_ords.len();
        let cache_ords = &fixture.all_part_ords.as_slice()[0..n / 3];
        let partial_ords = &fixture.all_part_ords.as_slice()[n / 3..(n * 2 / 3)];

        shards_manager
            .process_partial_encoded_chunk(
                fixture.make_partial_encoded_chunk(cache_ords).into(),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();

        persist_chunk(
            Arc::new(fixture.make_partial_encoded_chunk(partial_ords)),
            None,
            &mut fixture.chain_store,
        );
        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: fixture.all_part_ords.clone(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::PartialChunkOnDisk);
        assert_eq!(response.parts.len(), n * 2 / 3);
    }

    #[test]
    fn test_chunk_response_empty_request() {
        let fixture = ChunkTestFixture::default();
        let shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: Vec::new(),
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::None);
        assert!(response.parts.is_empty());
    }

    #[test]
    fn test_chunk_response_for_nonexistent_chunk() {
        let fixture = ChunkTestFixture::default();
        let shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: vec![0],
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::ShardChunkOnDisk);
        assert!(response.parts.is_empty());
    }

    #[test]
    fn test_chunk_response_for_request_including_invalid_part_ord() {
        let mut fixture = ChunkTestFixture::default();
        let shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let mut update = fixture.chain_store.store_update();
        let shard_chunk = fixture.mock_encoded_chunk.decode_chunk().unwrap();
        update.save_chunk(shard_chunk);
        update.commit();

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: vec![0, fixture.epoch_manager.num_total_parts() as u64],
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::ShardChunkOnDisk);
        // part 0 should be returned; part N should be ignored.
        assert_eq!(response.parts.len(), 1);
    }

    #[test]
    fn test_chunk_response_for_request_with_duplicate_part_ords() {
        // We should not return any duplicates.
        let mut fixture = ChunkTestFixture::default();
        let shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let mut update = fixture.chain_store.store_update();
        let shard_chunk = fixture.mock_encoded_chunk.decode_chunk().unwrap();
        update.save_chunk(shard_chunk);
        update.commit();

        let (source, response) =
            shards_manager.prepare_partial_encoded_chunk_response(PartialEncodedChunkRequestMsg {
                chunk_hash: fixture.mock_chunk_header.chunk_hash().clone(),
                part_ords: vec![0, 1, 0, 1, 0, 1, 0, 1],
                tracking_shards: HashSet::new(),
            });
        assert_eq!(source, PartialEncodedChunkResponseSource::ShardChunkOnDisk);
        assert_eq!(response.parts.len(), 2);
    }

    #[test]
    fn test_report_chunk_for_inclusion_to_client() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_chunk_part_owner),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );
        let part = fixture.make_partial_encoded_chunk(&fixture.mock_part_ords);
        shards_manager
            .process_partial_encoded_chunk(
                part.clone().into(),
                Some(&fixture.mock_chunk_part_owner),
            )
            .unwrap();
        assert_eq!(fixture.count_chunk_ready_for_inclusion_messages(), 1);

        // test that chunk inclusion message is only sent once.
        shards_manager
            .process_partial_encoded_chunk(part.into(), Some(&fixture.mock_chunk_part_owner))
            .unwrap();
        assert_eq!(fixture.count_chunk_ready_for_inclusion_messages(), 0);
    }

    /// Drain all messages from the client adapter, returning all
    /// `ShardsManagerResponse` variants except
    /// `ChunkHeaderReadyForInclusion`.
    fn drain_client_messages(fixture: &ChunkTestFixture) -> Vec<ShardsManagerResponse> {
        let mut messages = vec![];
        while let Some(msg) = fixture.mock_client_adapter.pop() {
            match msg.span_unwrap() {
                ShardsManagerResponse::ChunkHeaderReadyForInclusion { .. } => {}
                other => messages.push(other),
            }
        }
        messages
    }

    /// Helper: create a ShardsManager from the fixture with all shards tracked.
    fn make_shards_manager(fixture: &ChunkTestFixture) -> ShardsManagerActor {
        ShardsManagerActor::new(
            FakeClock::default().clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        )
    }

    fn early_kickout_fixture() -> ChunkTestFixture {
        ChunkTestFixture::new(
            false,
            3,
            6,
            6,
            true,
            ProtocolFeature::EarlyKickout.protocol_version(),
        )
    }

    fn pre_early_kickout_version() -> ProtocolVersion {
        ProtocolFeature::EarlyKickout.protocol_version() - 1
    }

    #[test]
    fn test_orphan_chunk_request_graceful_degradation() {
        // Orphan request path: prev_block_hash is unknown to the epoch manager (parent
        // unprocessed). Verify it executes without panic and still emits network requests
        // across request_partial_encoded_chunk, should_wait_for_chunk_forwarding and
        // resend_chunk_requests.
        let mut fixture = ChunkTestFixture::new(true, 3, 6, 6, true, pre_early_kickout_version());
        let clock = FakeClock::default();
        let mut shards_manager = ShardsManagerActor::new(
            clock.clock(),
            mutable_validator_signer(&fixture.mock_shard_tracker),
            Arc::new(fixture.epoch_manager.clone()),
            Arc::new(fixture.epoch_manager.clone()),
            fixture.shard_tracker.clone(),
            fixture.mock_network.as_sender(),
            fixture.mock_client_adapter.as_sender(),
            fixture.store.clone(),
            fixture.mock_chain_head.clone(),
            fixture.mock_chain_head.clone(),
            Duration::hours(1),
            default_chunks_cache_height_horizon(),
        );

        // Orphan fixture: prev_block_hash is unknown, ancestor_hash is known (genesis).
        let prev_block_hash = *fixture.mock_chunk_header.prev_block_hash();
        let ancestor_hash = CryptoHash::default();
        assert_ne!(
            prev_block_hash, ancestor_hash,
            "orphan fixture should have different prev_block_hash and ancestor_hash"
        );

        // Verify should_wait_for_chunk_forwarding returns Ok(false) when `me` isn't the
        // next chunk producer. Use a chunk-only producer as `me` so the block-producer
        // short-circuit doesn't fire, and the next-chunk-producer CPK lookup is exercised.
        let chunk_only_producer: AccountId = "test_cp_0".parse().unwrap();
        let epoch_id = EpochId::default();
        let bps = fixture.epoch_manager.get_epoch_block_producers_ordered(&epoch_id).unwrap();
        assert!(
            !bps.iter().any(|bp| bp.account_id() == &chunk_only_producer),
            "test_cp_0 must not be a block producer for this test to exercise the next-producer lookup path"
        );
        let result = shards_manager.should_wait_for_chunk_forwarding(
            &ancestor_hash,
            fixture.mock_chunk_header.height_created(),
            fixture.mock_chunk_header.shard_id(),
            Some(&chunk_only_producer),
        );
        assert_eq!(
            result,
            Ok(false),
            "should return false when `me` isn't the next chunk producer"
        );

        assert_matches!(
            shards_manager.should_wait_for_chunk_forwarding(
                &ancestor_hash,
                BlockHeight::MAX,
                fixture.mock_chunk_header.shard_id(),
                Some(&chunk_only_producer),
            ),
            Err(EpochError::ChunkProducerSelectionError(_))
        );

        // Symmetric positive case: when `me` IS the next chunk producer, returns Ok(true).
        let next_chunk_producer = fixture
            .epoch_manager
            .get_chunk_producer_info(&ChunkProductionKey {
                epoch_id,
                height_created: fixture.mock_chunk_header.height_created() + 1,
                shard_id: fixture.mock_chunk_header.shard_id(),
            })
            .unwrap()
            .take_account_id();
        // Sanity: next chunk producer must be chunk-only, otherwise the BP
        // short-circuit fires first and Ok(true) doesn't prove the CPK lookup ran.
        assert!(
            !bps.iter().any(|bp| bp.account_id() == &next_chunk_producer),
            "next chunk producer must be chunk-only to exercise the CPK lookup; got {next_chunk_producer}"
        );
        let result = shards_manager.should_wait_for_chunk_forwarding(
            &ancestor_hash,
            fixture.mock_chunk_header.height_created(),
            fixture.mock_chunk_header.shard_id(),
            Some(&next_chunk_producer),
        );
        assert_eq!(result, Ok(true), "next chunk producer should wait for forwarding");

        // Process a partial chunk first to insert the header into the cache. Without this,
        // request_chunk_single returns early ("already complete and GC-ed").
        let partial_encoded_chunk = fixture.make_partial_encoded_chunk(&[0]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::NeedBlock);

        // Request chunks for orphan — exercises request_partial_encoded_chunk with unknown
        // prev_block_hash. chunk_producer_account_id is None (MissingBlock), and the
        // old_block = true path picks a random shard-tracking target.
        shards_manager.request_chunks_for_orphan(
            vec![fixture.mock_chunk_header.clone()],
            &EpochId::default(),
            ancestor_hash,
            Some(&fixture.mock_shard_tracker),
        );

        // Verify requests were actually sent (didn't error out or get suppressed).
        let collect_request_parts = |fixture: &mut ChunkTestFixture| -> HashSet<u64> {
            let mut parts = HashSet::new();
            while let Some(r) = fixture.mock_network.pop() {
                match r.as_network_requests_ref() {
                    NetworkRequests::PartialEncodedChunkRequest { request, .. } => {
                        for part_ord in &request.part_ords {
                            parts.insert(*part_ord);
                        }
                    }
                    _ => {}
                }
            }
            parts
        };
        let requested_parts = collect_request_parts(&mut fixture);
        assert!(
            !requested_parts.is_empty(),
            "chunk part requests should be sent despite unknown prev_block_hash"
        );

        // Verify resend also works — the stored ChunkRequestInfo has the unknown
        // prev_block_hash, and request_partial_encoded_chunk should degrade gracefully again.
        clock.advance(CHUNK_REQUEST_RETRY * 2);
        shards_manager.resend_chunk_requests();
        let resent_parts = collect_request_parts(&mut fixture);
        assert!(
            !resent_parts.is_empty(),
            "resent chunk requests should also work with unknown prev_block_hash"
        );
    }

    #[test]
    fn test_decode_failure_poisons_cache_and_sends_invalid_chunk() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = make_shards_manager(&fixture);

        let (header, parts) = fixture.make_malicious_encoded_chunk();
        let chunk_hash = header.chunk_hash();

        let partial_encoded_chunk =
            fixture.wrap_partial_encoded_chunk(header.clone(), parts, vec![]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::DecodeFailed);

        let entry = shards_manager.encoded_chunks.get(chunk_hash).unwrap();
        assert!(entry.decode_failed);

        let messages = drain_client_messages(&fixture);
        assert_eq!(messages.len(), 1);
        assert_matches!(
            messages[0],
            ShardsManagerResponse::ChunkCompleted { decoded_chunk: DecodedChunk::Invalid(_), .. }
        );
    }

    #[test]
    fn test_late_parts_rejected_after_decode_failure() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = make_shards_manager(&fixture);

        let (header, parts) = fixture.make_malicious_encoded_chunk();
        let partial_encoded_chunk =
            fixture.wrap_partial_encoded_chunk(header.clone(), parts, vec![]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::DecodeFailed);
        drain_client_messages(&fixture);

        // Send more parts for the same chunk hash. Should be rejected immediately.
        let late_part = fixture.wrap_partial_encoded_chunk(header, vec![], vec![]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(late_part),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::DecodeFailed);

        // No additional ChunkCompleted messages should be sent.
        let messages = drain_client_messages(&fixture);
        assert!(messages.is_empty());
    }

    #[test]
    fn test_bad_chunk_proofs_sends_invalid_chunk() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = make_shards_manager(&fixture);

        let (header, parts) = fixture.make_malicious_chunk_bad_proofs();
        let chunk_hash = header.chunk_hash().clone();

        let partial_encoded_chunk = fixture.wrap_partial_encoded_chunk(header, parts, vec![]);
        let result = shards_manager
            .process_partial_encoded_chunk(
                MaybeValidated::from(partial_encoded_chunk),
                Some(&fixture.mock_shard_tracker),
            )
            .unwrap();
        assert_matches!(result, ProcessPartialEncodedChunkResult::DecodeFailed);

        let entry = shards_manager.encoded_chunks.get(&chunk_hash).unwrap();
        assert!(entry.decode_failed);

        let messages = drain_client_messages(&fixture);
        assert_eq!(messages.len(), 1);
        assert_matches!(
            messages[0],
            ShardsManagerResponse::ChunkCompleted { decoded_chunk: DecodedChunk::Invalid(_), .. }
        );
    }

    #[test]
    fn test_receipt_proof_with_mismatched_from_shard_id_rejected() {
        let fixture = ChunkTestFixture::default();
        let mut shards_manager = make_shards_manager(&fixture);

        let header = &fixture.mock_chunk_header;
        let mut proof = make_outgoing_receipts_proofs(header, vec![], &fixture.epoch_manager)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert_eq!(proof.1.from_shard_id, header.shard_id());
        proof.1.from_shard_id = fixture
            .epoch_manager
            .get_shard_layout(&EpochId::default())
            .unwrap()
            .shard_ids()
            .find(|shard_id| *shard_id != header.shard_id())
            .unwrap();

        let partial_encoded_chunk =
            fixture.wrap_partial_encoded_chunk(header.clone(), vec![], vec![proof]);
        let result = shards_manager.process_partial_encoded_chunk(
            MaybeValidated::from(partial_encoded_chunk),
            Some(&fixture.mock_shard_tracker),
        );
        assert_matches!(result, Err(Error::ChainError(near_chain::Error::InvalidReceiptsProof)));

        assert!(
            shards_manager.encoded_chunks.get(fixture.mock_chunk_header.chunk_hash()).is_none()
        );
    }

    /// An orphan chunk forward (unprocessed prev block) is cached, not rejected,
    /// via the MissingBlock -> DBNotFoundErr mapping.
    #[test]
    fn test_forward_cached_on_unprocessed_prev_block() {
        let fixture = ChunkTestFixture::new(
            true,
            3,
            6,
            6,
            true,
            ProtocolFeature::EarlyKickout.protocol_version(),
        );
        let mut shards_manager = make_shards_manager(&fixture);

        let forward = PartialEncodedChunkForwardMsg::from_header_and_parts(
            &fixture.mock_chunk_header,
            fixture.mock_chunk_parts.clone(),
        );
        let chunk_hash = forward.chunk_hash.clone();

        // The forward should be accepted (Ok) and cached, not rejected.
        assert_matches!(
            shards_manager
                .process_partial_encoded_chunk_forward(forward, Some(&fixture.mock_shard_tracker)),
            Ok(ProcessChunkForwardResult::CachedWithoutPrevBlock),
            "forward should be cached, not rejected"
        );

        // Verify the forward was inserted into the cache.
        assert!(
            shards_manager.chunk_forwards_cache.peek(&chunk_hash).is_some(),
            "forward should be in chunk_forwards_cache"
        );
    }

    #[test]
    fn test_bad_signature_chunk_rejected_at_arrival() {
        let fixture = early_kickout_fixture();

        // Re-sign the chunk header with a key that does not belong to the
        // resolved chunk producer, so the hash-based signature check fails
        // during full validation.
        let mut bad_header = fixture.mock_chunk_header.clone();
        {
            let ShardChunkHeader::V3(ref mut v3) = bad_header else {
                panic!("fixture must produce a V3 chunk header");
            };
            let bogus_signer = create_test_signer("bogus_producer");
            v3.signature = bogus_signer.sign_bytes(v3.hash.as_ref());
        }

        let mut shards_manager = make_shards_manager(&fixture);

        let chunk_hash = bad_header.chunk_hash().clone();
        let partial_encoded_chunk = fixture.wrap_partial_encoded_chunk(
            bad_header,
            fixture.mock_chunk_parts.clone(),
            Vec::new(),
        );

        // preliminary validation resolves the producer from the anchor
        // and verifies the signature, so the bad signature is caught before the chunk is cached.
        let result = shards_manager.process_partial_encoded_chunk(
            MaybeValidated::from(partial_encoded_chunk),
            Some(&fixture.mock_shard_tracker),
        );

        assert_matches!(result, Err(Error::InvalidChunkSignature));

        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_none(),
            "a header with an invalid producer signature must not be cached at arrival"
        );
    }

    #[test]
    fn test_cached_bad_chunk_evicted_by_full_validation() {
        let fixture = early_kickout_fixture();
        let mut shards_manager = make_shards_manager(&fixture);

        let mut header = fixture.mock_chunk_header.clone();
        let ShardChunkHeader::V3(ref mut v3) = header else {
            panic!("fixture must produce a V3 chunk header");
        };
        let wrong_producer = create_test_signer("not_the_real_producer");
        v3.signature = wrong_producer.sign_bytes(v3.hash.as_ref());
        let chunk_hash = header.chunk_hash().clone();

        // Deposit the chunk directly into the cache, bypassing arrival verification, and confirm
        // it is there — this is the state a chunk reaches when it slips past arrival.
        shards_manager.encoded_chunks.get_or_insert_from_header(&header);
        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_some(),
            "chunk should be deposited in the cache before validation"
        );

        // Full validation (the parent is genesis, already processed) re-resolves the real producer
        // from the parent, rejects the bad signature, and evicts the entry.
        let result = shards_manager
            .try_process_chunk_parts_and_receipts(&header, Some(&fixture.mock_shard_tracker));

        assert_matches!(result, Err(Error::InvalidChunkSignature));
        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_none(),
            "an invalid chunk must be evicted from the cache by full validation"
        );
    }

    /// `num_requests` requests to distinct shard ids, mostly outside the fixture's layout.
    fn make_bandwidth_requests(num_requests: usize) -> BandwidthRequests {
        let requests = (0..num_requests)
            .map(|to_shard| {
                let mut requested_values_bitmap = BandwidthRequestBitmap::new();
                requested_values_bitmap.set_bit(0, true);
                BandwidthRequest { to_shard: to_shard.try_into().unwrap(), requested_values_bitmap }
            })
            .collect();
        BandwidthRequests::V1(BandwidthRequestsV1 { requests })
    }

    /// Processes a chunk with the mock parts and the header re-signed with `requests`.
    fn process_chunk_with_bandwidth_requests(
        fixture: &ChunkTestFixture,
        shards_manager: &mut ShardsManagerActor,
        requests: BandwidthRequests,
    ) -> (ChunkHash, Result<ProcessPartialEncodedChunkResult, Error>) {
        let header = fixture.make_chunk_header_with_bandwidth_requests(requests);
        let chunk_hash = header.chunk_hash().clone();
        let partial_encoded_chunk =
            fixture.wrap_partial_encoded_chunk(header, fixture.mock_chunk_parts.clone(), vec![]);
        let result = shards_manager.process_partial_encoded_chunk(
            MaybeValidated::from(partial_encoded_chunk),
            Some(&fixture.mock_shard_tracker),
        );
        (chunk_hash, result)
    }

    #[test]
    fn test_chunk_with_too_many_bandwidth_requests_rejected_at_arrival() {
        let fixture = early_kickout_fixture();
        let mut shards_manager = make_shards_manager(&fixture);

        let requests = make_bandwidth_requests(MAX_SUPPORTED_SHARDS + 1);
        let (chunk_hash, result) =
            process_chunk_with_bandwidth_requests(&fixture, &mut shards_manager, requests);

        assert_matches!(result, Err(Error::TooManyBandwidthRequests));
        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_none(),
            "a chunk with too many bandwidth requests must not be cached at arrival"
        );
    }

    #[test]
    fn test_chunk_with_too_many_bandwidth_requests_evicted_by_full_validation() {
        let fixture = early_kickout_fixture();
        let mut shards_manager = make_shards_manager(&fixture);

        let requests = make_bandwidth_requests(MAX_SUPPORTED_SHARDS + 1);
        let header = fixture.make_chunk_header_with_bandwidth_requests(requests);
        let chunk_hash = header.chunk_hash().clone();

        // Deposit the header directly into the cache, as a header taken from a block is.
        shards_manager.encoded_chunks.get_or_insert_from_header(&header);

        let result = shards_manager
            .try_process_chunk_parts_and_receipts(&header, Some(&fixture.mock_shard_tracker));

        assert_matches!(result, Err(Error::TooManyBandwidthRequests));
        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_none(),
            "a chunk with too many bandwidth requests must be evicted by full validation"
        );
    }

    /// More requests than the epoch has shards are accepted, e.g. a list made before a merge.
    #[test]
    fn test_chunk_with_bandwidth_requests_at_limit_accepted() {
        let fixture = early_kickout_fixture();
        let mut shards_manager = make_shards_manager(&fixture);

        let requests = make_bandwidth_requests(MAX_SUPPORTED_SHARDS);
        let (_, result) =
            process_chunk_with_bandwidth_requests(&fixture, &mut shards_manager, requests);

        assert_matches!(result, Ok(ProcessPartialEncodedChunkResult::HaveAllPartsAndReceipts));
    }

    #[test]
    fn test_v2_message_on_early_kickout_epoch_rejected() {
        let fixture = early_kickout_fixture();
        let mut shards_manager = make_shards_manager(&fixture);

        let chunk_hash = fixture.mock_chunk_header.chunk_hash().clone();
        let partial = PartialEncodedChunk::V2(PartialEncodedChunkV2 {
            header: fixture.mock_chunk_header.clone(),
            parts: fixture.mock_chunk_parts.clone(),
            prev_outgoing_receipts: Vec::new(),
        });

        let result = shards_manager.process_partial_encoded_chunk(
            MaybeValidated::from(partial),
            Some(&fixture.mock_shard_tracker),
        );

        assert_matches!(result, Err(Error::InvalidChunkHeader));
        assert!(
            shards_manager.encoded_chunks.get(&chunk_hash).is_none(),
            "an anchorless V2 chunk on an EarlyKickout epoch must not be cached"
        );
    }

    #[test]
    fn test_v3_borsh_round_trip() {
        let fixture = early_kickout_fixture();
        let chunk = fixture.make_partial_encoded_chunk(&fixture.all_part_ords);
        assert_matches!(chunk, PartialEncodedChunk::V3(_));

        let bytes = borsh::to_vec(&chunk).unwrap();
        let decoded = PartialEncodedChunk::try_from_slice(&bytes).unwrap();

        assert_eq!(chunk, decoded);
        assert_eq!(decoded.prev_prev_block_hash(), Some(&fixture.mock_grandparent_hash));
        assert_eq!(decoded.epoch_id(), Some(&fixture.mock_epoch_id));
    }
}
