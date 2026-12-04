//! Fetch engine and serve side for SPICE data distribution.

mod code_chunks;
mod data_id;
mod encode;
mod heights;
mod item;
mod items;
mod orphans;
mod policy;
mod pull;
mod request;
mod sender;
mod serve;
mod serve_cap;

pub use data_id::{CodedId, DataId, ReceiptProofId};
pub(crate) use data_id::{Decoded, RequestedId};
pub(crate) use encode::{EncodedData, EncodedLengthTooLarge, encode};
use heights::{ChainHeights, ExpiredHeights, LowestNeededHeights};
use item::VerifiedCodedPart;
pub(crate) use item::{AssembledDataError, SpiceData};
use item::{BadCodeBytes, CodedItem, ExecutedChunk, FetchItem, PartInsertResult};
use items::{Items, PullOnlyLane};
use near_async::time::Instant;
use near_chain::{Block, Error};
use near_chain_configs::MutableValidatorSigner;
use near_crypto::PublicKey;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_epoch_manager::{EpochManagerAdapter, epoch_chunk_producers_for_shard};
use near_primitives::block::Tip;
use near_primitives::block_header::BlockHeader;
use near_primitives::epoch_info::EpochInfo;
use near_primitives::hash::CryptoHash;
use near_primitives::reed_solomon::ReedSolomonEncoderCache;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::spice::partial_data::{
    SpiceDataBody, SpiceDataCommitment, SpiceDataIdentifier, SpiceDataPart, SpicePartialData,
    SpiceVerifiedPartialData, VerifyPartialDataError,
};
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, MAX_CONTRACTS_PER_REQUEST, SpiceChunkContractAccesses,
};
use near_primitives::types::EpochId;
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use near_primitives::utils::get_execution_results_key;
use near_store::DBCol;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use orphans::OrphanPool;
pub(crate) use policy::ServePolicies;
use policy::{contract_code, receipt_proof, witness};
pub(crate) use pull::{Config as PullConfig, PullRequest};
use pull::{Deliveries, Pulls};
pub use request::RequesterFault;
pub(crate) use request::{CheckRequestError, DataRequestChecker, RequestedItem, Requester};
use sender::AuthenticatedSender;
pub(crate) use serve::{Push, PushError, ServeError, ServeOutcome, SpiceDataServer};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;

/// Share of the parts an item is encoded into that suffice to decode it.
pub const DATA_PARTS_RATIO: f64 = 0.6;

/// Max total number of parts a single batched request (and response) may carry. At least the
/// chunk producers of any shard, so no item has more parts.
pub(crate) const MAX_REQUESTED_PARTS: usize = 128;

/// Max items in a part's Merkle proof: the height of a tree over `MAX_REQUESTED_PARTS` parts.
pub(crate) const MAX_MERKLE_PROOF_ITEMS: usize =
    MAX_REQUESTED_PARTS.next_power_of_two().ilog2() as usize;

/// Max number of entries `(data_id, ordinals)` a single batched request may carry.
/// This caps the encodes (CPU).
pub(crate) const MAX_REQUESTED_DATA_IDS: usize = 32;

/// Max number of witness entries a single batched request may carry. Serving one encodes a
/// witness of up to 64 MiB.
pub(crate) const MAX_REQUESTED_WITNESSES: usize = 2;

/// Max number of contract code entries a single batched request may carry. Serving one reads
/// and sends up to 4 MiB.
pub(crate) const MAX_REQUESTED_CODES: usize = 4;

#[cfg(test)]
mod tests;

/// What the message got wrong.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SenderFault {
    #[error("message carries more parts than allowed")]
    TooManyParts,
    #[error("message carries the same part ordinal twice")]
    DuplicateOrdinal,
    #[error("commitment settled as garbage: {0}")]
    GarbageCommitment(AssembledDataError),
    #[error("part merkle proof does not verify against the commitment root")]
    InvalidMerkleProof,
    #[error("sender already sent parts under another commitment")]
    ConflictingCommitment,
    #[error("sender is not a producer of the item")]
    NotAProducer,
    #[error("message is not signed with a key the sender may use for the item")]
    InvalidSignature,
    #[error("message body does not have the shape its id's kind carries")]
    KindMismatch,
    #[error("contract code bytes do not hash to the code hash")]
    BadCodeBytes,
}

impl From<VerifyPartialDataError> for SenderFault {
    fn from(err: VerifyPartialDataError) -> Self {
        match err {
            VerifyPartialDataError::InvalidSignature => SenderFault::InvalidSignature,
            VerifyPartialDataError::KindMismatch => SenderFault::KindMismatch,
        }
    }
}

/// Outcome of accepting parts for an item.
#[must_use]
#[derive(Debug)]
pub(crate) enum PartsOutcome {
    /// Parts accepted; no commitment decoded.
    Collecting,
    /// A commitment decoded to this data, which matches the committed hash and the id.
    Decoded(Decoded),
    /// The item is done, or the commitment was already settled, to data or to garbage; The parts
    /// were probably OK, but we don't need them any more.
    AlreadySettled,
    /// Parts this node does not take: too old, never needed here, or a message that fails a check
    /// made before its sender is authenticated.
    NotWanted,
}

/// The producers of `chunk` in the epoch of `epoch_info` and `shard_layout`, in the parts'
/// encoding order. Fetching and serving both take part ordinals from this list.
fn producers_in_epoch(
    epoch_info: &EpochInfo,
    shard_layout: &ShardLayout,
    chunk: &SpiceChunkId,
) -> Result<Vec<AccountId>, Error> {
    Ok(epoch_chunk_producers_for_shard(epoch_info, shard_layout, chunk.shard_id)?)
}

/// The largest encoded length a commitment for `id` may claim; for contract code, the largest
/// blob.
fn max_encoded_length(id: &DataId) -> u64 {
    match id {
        DataId::Coded(id) => max_coded_length(id),
        DataId::ContractCode(_) => contract_code::MAX_LENGTH,
    }
}

/// The largest encoded length a commitment for the coded `id` may claim.
fn max_coded_length(id: &CodedId) -> u64 {
    match id {
        CodedId::ReceiptProof(_) => receipt_proof::MAX_ENCODED_LENGTH,
        CodedId::Witness(_) => witness::MAX_ENCODED_LENGTH,
    }
}

/// What a processed block yields.
#[must_use]
#[derive(Debug, Default)]
pub(crate) struct ProcessedBlockOutput {
    /// Requests for the pullable items, grouped by producer.
    pub(crate) pull_requests: Vec<PullRequest>,
    /// Data decoded from parked parts.
    pub(crate) decoded: Vec<Decoded>,
}

/// A change in which receipt proofs into one shard the chunk executor needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NeedChange {
    /// The proofs from these chunks are missing.
    Needed(Vec<SpiceChunkId>),
    /// No proof from a block below this height is needed.
    NoLongerNeededBelow(BlockHeight),
    /// No proof is needed: the shard is no longer applied.
    NoLongerNeeded,
}

/// A change in which contract code the chunk validator needs for one chunk.
/// Sent for each chunk still missing code at every processed block; a removed item is tracked
/// again only by a later `Needed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeNeedChange {
    /// The chunk misses this code. Needs only accumulate: a hash left out of a later
    /// `Needed` is still pulled until delivered, released by `NoLongerNeeded` or expired.
    Needed { hashes: HashSet<CodeHash> },
    /// The chunk was dropped: endorsed or evicted.
    NoLongerNeeded,
}

/// Owns the per-item fetch state: what this node still needs, the parts received so far
/// and who sent them, the pull requests outstanding, and when an item stops being
/// relevant.
pub(crate) struct SpiceDataManager {
    encoders: ReedSolomonEncoderCache,
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    validator_signer: MutableValidatorSigner,
    /// All tracked items, in any state.
    items: Items,
    /// Items whose decode was handed to the consumer. Only their data can be "done".
    delivered_items: Deliveries,
    /// Handles pull recovery.
    pulls: Pulls,
    /// Tracks the heights observed.
    heights: ChainHeights,
    /// Parts for untracked items that may still be needed. Handed to an item when it is tracked,
    /// dropped when their block's trigger or a certification shows they are not, and by age as the
    /// final head advances.
    orphans: OrphanPool,
    /// Processed blocks at or above the lowest needed height of any kind, with their heights.
    processed_blocks: HashMap<CryptoHash, BlockHeight>,
}

impl SpiceDataManager {
    pub(crate) fn new(
        pull_config: PullConfig,
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        shard_tracker: ShardTracker,
        validator_signer: MutableValidatorSigner,
    ) -> Self {
        Self {
            pulls: Pulls::new(pull_config),
            encoders: ReedSolomonEncoderCache::new(DATA_PARTS_RATIO),
            chain_store,
            epoch_manager,
            shard_tracker,
            validator_signer,
            items: Items::default(),
            delivered_items: Deliveries::new(),
            heights: ChainHeights::default(),
            orphans: OrphanPool::default(),
            processed_blocks: HashMap::new(),
        }
    }

    fn me(&self) -> Option<AccountId> {
        self.validator_signer.get().map(|signer| signer.validator_id().clone())
    }

    /// The ids of every data kind pushed to this node from `block`.
    fn needed_items(&self, block: &BlockHeader) -> Result<Vec<CodedId>, Error> {
        let epoch_manager = self.epoch_manager.as_ref();
        let me = self.me();
        let mut ids =
            receipt_proof::needed_items(epoch_manager, &self.shard_tracker, me.as_ref(), block)?;
        ids.extend(witness::needed_items(epoch_manager, &self.shard_tracker, me.as_ref(), block)?);
        Ok(ids)
    }

    /// Whether `id` is pushed to this node.
    fn is_pushed_to_me(&self, id: &CodedId) -> Result<bool, Error> {
        let me = self.me();
        match id {
            CodedId::ReceiptProof(id) => {
                receipt_proof::is_pushed_to(self.epoch_manager.as_ref(), me.as_ref(), id)
            }
            CodedId::Witness(_) => Ok(witness::is_pushed_to(me.as_ref())),
        }
    }

    /// Whether the item is completed as far as data distribution is concerned.
    fn is_done(&self, id: &CodedId) -> bool {
        let store = self.chain_store.store();
        match id {
            CodedId::ReceiptProof(id) => receipt_proof::is_done(&store, &id.source, id.to_shard),
            CodedId::Witness(chunk_id) => witness::is_done(&store, self.me().as_ref(), chunk_id),
        }
    }

    /// Whether this node may start tracking the untracked `id` of a processed block.
    fn may_still_be_tracked(&self, id: &CodedId) -> Result<bool, Error> {
        match id {
            CodedId::ReceiptProof(_) => Ok(receipt_proof::may_still_be_tracked()),
            CodedId::Witness(chunk_id) => witness::may_still_be_tracked(
                &self.chain_store,
                self.epoch_manager.as_ref(),
                &self.shard_tracker,
                self.me().as_ref(),
                chunk_id,
            ),
        }
    }

    /// The keys the producer `account_id` of `item` may sign its parts with.
    fn signing_keys(&self, item: &CodedItem, account_id: &AccountId) -> Vec<PublicKey> {
        self.epoch_manager
            .get_validator_signing_keys(&item.epoch_id, &item.next_epoch_id, account_id)
            .expect("a producer of a tracked item should be a validator in its block's epoch")
    }

    /// Index of the producer of `item` that `sender` is, if it signed with one of its keys.
    fn producer_signed_by(
        &self,
        item: &CodedItem,
        sender: &AuthenticatedSender,
    ) -> Result<usize, SenderFault> {
        let index = item.producer_index(sender.account_id()).ok_or(SenderFault::NotAProducer)?;
        if !self.signing_keys(item, sender.account_id()).contains(sender.key()) {
            return Err(SenderFault::InvalidSignature);
        }
        Ok(index)
    }

    /// Whether an item for `id` exists, in any state.
    #[cfg(test)]
    pub(crate) fn is_tracking(&self, id: &DataId) -> bool {
        self.items.contains(id)
    }

    /// Tracks the items a processed block needs or makes pullable, marks done the witnesses of
    /// the chunks it certifies, and settles the parts parked for its items. Returns the data
    /// decoded from parked parts. Idempotent. Fails only on a read of the block's stored chain or
    /// epoch data.
    fn track_block(&mut self, block: &Block) -> Result<Vec<Decoded>, Error> {
        let ids = self.needed_items(block.header())?;
        self.track_pushed(block.header(), ids)?;
        let opened = self.apply_core_statements(block)?;
        let mut decoded = self.release_parked(block.header())?;
        for id in opened {
            decoded.extend(self.hand_over_parked(&id));
        }
        Ok(decoded)
    }

    /// Opens the items `block` makes pullable, tracking the witnesses this node may still track,
    /// and marks done the witnesses of the chunks it certifies, dropping the parts parked for
    /// them. Returns the witnesses it started tracking.
    fn apply_core_statements(&mut self, block: &Block) -> Result<Vec<CodedId>, Error> {
        let opened = self.mark_pullable_by(block)?;
        for id in witness::certified_by(block) {
            self.mark_done(&DataId::Coded(id.clone()));
            self.orphans.take(&id);
        }
        Ok(opened)
    }

    /// Starts tracking each of `ids`, pushed to this node from `block`, that it doesn't already have
    /// or track.
    fn track_pushed(&mut self, block: &BlockHeader, ids: Vec<CodedId>) -> Result<(), Error> {
        let height = block.height();
        if self.is_fork_at_or_below_final_head(block)? {
            return Ok(());
        }
        let new_items = ids
            .into_iter()
            .filter(|id| {
                let data_id = DataId::Coded(id.clone());
                !self.heights.expired(&data_id, height)
                    && !self.items.contains(&data_id)
                    && !self.is_done(id)
            })
            .map(|id| self.new_item(block, id))
            .collect::<Result<Vec<_>, Error>>()?;
        for item in new_items {
            self.items.insert_push(item);
        }
        Ok(())
    }

    /// Whether `block` is off the canonical chain at or below the final head, so it can never be
    /// applied.
    fn is_fork_at_or_below_final_head(&self, block: &BlockHeader) -> Result<bool, Error> {
        Ok(self.heights.at_or_below_final_head(block.height())
            && self.canonical_block_hash(block.height())? != Some(*block.hash()))
    }

    /// A new item for `id` from `block`.
    fn new_item(&self, block: &BlockHeader, id: CodedId) -> Result<FetchItem, Error> {
        let epoch_info = self.epoch_manager.get_epoch_info(block.epoch_id())?;
        let shard_layout = self.epoch_manager.get_shard_layout(block.epoch_id())?;
        let producers = producers_in_epoch(&epoch_info, &shard_layout, id.producing_chunk())?;
        let item = CodedItem::new(
            id,
            block.height(),
            *block.epoch_id(),
            *block.next_epoch_id(),
            producers,
        );
        Ok(FetchItem::Coded(item))
    }

    /// Applies a change in the receipt proofs into `to_shard` the chunk executor needs, and stops
    /// pulling the delivered items now saved. Returns the receipt-proof pull requests to send now.
    pub(crate) fn on_receipt_proof_needs(
        &mut self,
        to_shard: ShardId,
        change: NeedChange,
        now: Instant,
    ) -> Vec<PullRequest> {
        match change {
            NeedChange::Needed(sources) => {
                for source in sources {
                    let id = ReceiptProofId { source, to_shard };
                    if let Err(err) = self.track_missing_receipt_proof(&id) {
                        tracing::error!(target: "spice_data_distribution", ?err, ?id, "failed to track a receipt proof the chunk executor misses");
                    }
                }
            }
            NeedChange::NoLongerNeededBelow(height) => {
                let lane = PullOnlyLane::ReceiptsInto(to_shard);
                for id in self.items.pull_only_ids_in(lane, ..height) {
                    self.remove_item(&id);
                }
            }
            NeedChange::NoLongerNeeded => {
                for id in self.items.pull_only_ids_in(PullOnlyLane::ReceiptsInto(to_shard), ..) {
                    self.remove_item(&id);
                }
            }
        }
        self.handle_done_items();
        self.pulls.receipt_proofs_to_issue(now, &self.items, &mut self.delivered_items)
    }

    /// Applies a change in the contract code the chunk validator needs for `chunk`. Returns the
    /// contract code pull requests to send now.
    pub(crate) fn on_contract_code_needs(
        &mut self,
        chunk: SpiceChunkId,
        change: CodeNeedChange,
        now: Instant,
    ) -> Vec<PullRequest> {
        match change {
            CodeNeedChange::Needed { hashes } => {
                if let Err(err) = self.track_needed_code(&chunk, hashes) {
                    tracing::error!(target: "spice_data_distribution", ?err, ?chunk, "failed to track the contract code a chunk misses");
                }
            }
            CodeNeedChange::NoLongerNeeded => self.release_code(&chunk),
        }
        self.pulls.code_to_issue(now, &self.items, &mut self.delivered_items)
    }

    /// Records the sender of `accesses` as a holder of its chunk's code: sending accesses proves it
    /// executed the chunk. Accesses for a block not known yet are kept until a need for the chunk
    /// arrives. Returns the contract code pull requests to send now.
    pub(crate) fn on_contract_accesses(
        &mut self,
        accesses: SpiceChunkContractAccesses,
        now: Instant,
    ) -> Vec<PullRequest> {
        if let Err(err) = self.record_code_holder(accesses) {
            tracing::debug!(target: "spice_data_distribution", ?err, "contract accesses not recorded");
        }
        self.pulls.code_to_issue(now, &self.items, &mut self.delivered_items)
    }

    fn record_code_holder(&mut self, accesses: SpiceChunkContractAccesses) -> Result<(), Error> {
        if accesses.contracts().len() > MAX_CONTRACTS_PER_REQUEST {
            return Ok(());
        }
        let chunk = accesses.chunk_id().clone();
        let Some(header) = self.chain_store.get_block_header_if_exists(&chunk.block_hash) else {
            if let Some(sender) = self.unknown_block_accesses_sender(&accesses)? {
                self.items.park_code_claim(sender, accesses);
            }
            return Ok(());
        };
        let sender =
            self.contract_accesses_sender(header.epoch_id(), header.next_epoch_id(), &accesses)?;
        if let Some(sender) = sender {
            self.items.add_code_holder(&chunk, header.height(), sender);
        }
        Ok(())
    }

    /// The chunk producer that signed `accesses`, for a block not known yet. Such a block is past
    /// the final head, so the producer is one of the final head's epoch or the next; the exact
    /// epoch is checked when a need for the chunk arrives.
    fn unknown_block_accesses_sender(
        &self,
        accesses: &SpiceChunkContractAccesses,
    ) -> Result<Option<AccountId>, Error> {
        let final_head = self.chain_store.final_head()?;
        // The epoch after the next one is not known yet, so a block of the next epoch is checked
        // against that epoch's keys only.
        for (epoch_id, next_epoch_id) in [
            (final_head.epoch_id, final_head.next_epoch_id),
            (final_head.next_epoch_id, final_head.next_epoch_id),
        ] {
            let shard_layout = self.epoch_manager.get_shard_layout(&epoch_id)?;
            if shard_layout.get_shard_index(accesses.chunk_id().shard_id).is_err() {
                continue;
            }
            let sender = self.contract_accesses_sender(&epoch_id, &next_epoch_id, accesses)?;
            if sender.is_some() {
                return Ok(sender);
            }
        }
        Ok(None)
    }

    /// The chunk producer of the chunk's shard in `epoch_id` that signed `accesses` with its key in
    /// `epoch_id` or `next_epoch_id`, if any.
    // TODO(spice-data-distribution): verify contract accesses once, in the actor, for both this
    // manager and the chunk validator, which checks the same signature.
    fn contract_accesses_sender(
        &self,
        epoch_id: &EpochId,
        next_epoch_id: &EpochId,
        accesses: &SpiceChunkContractAccesses,
    ) -> Result<Option<AccountId>, Error> {
        let producers = self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(epoch_id, accesses.chunk_id().shard_id)?;
        Ok(producers.into_iter().find(|account_id| {
            let Ok(public_keys) =
                self.epoch_manager.get_validator_signing_keys(epoch_id, next_epoch_id, account_id)
            else {
                return false;
            };
            public_keys.iter().any(|public_key| accesses.verify_signature(public_key))
        }))
    }

    /// Records that `chunk` needs each of `hashes`, held by the chunk's holders and by the
    /// producers bound to its decoded witness. Nothing for a chunk on a fork at or below the final
    /// head or below the witness kind's lowest needed height.
    fn track_needed_code(
        &mut self,
        chunk: &SpiceChunkId,
        hashes: HashSet<CodeHash>,
    ) -> Result<(), Error> {
        let header = self.chain_store.get_block_header(&chunk.block_hash)?;
        if self.is_fork_at_or_below_final_head(&header)?
            || self.heights.expired(&DataId::witness(chunk.clone()), header.height())
        {
            return Ok(());
        }
        for accesses in self.items.take_parked_code_claims(chunk) {
            let sender = self.contract_accesses_sender(
                header.epoch_id(),
                header.next_epoch_id(),
                &accesses,
            )?;
            if let Some(sender) = sender {
                self.items.add_code_holder(chunk, header.height(), sender);
            }
        }
        let witness_producers = self.decoded_witness_producers(chunk);
        let needing = ExecutedChunk { height: header.height(), chunk: chunk.clone() };
        self.items.track_code_need(&needing, hashes, &witness_producers);
        Ok(())
    }

    /// The producers bound to any commitment that decoded the witness of `chunk`; none once the
    /// witness is done or untracked.
    fn decoded_witness_producers(&self, chunk: &SpiceChunkId) -> Vec<AccountId> {
        let Some(witness) = self.items.coded(&CodedId::Witness(chunk.clone())) else {
            return Vec::new();
        };
        witness.decoded_contributors().into_iter().cloned().collect()
    }

    /// Stops fetching the contract code anchored at `chunk`, and forgets the chunk's holders.
    fn release_code(&mut self, chunk: &SpiceChunkId) {
        let Some(header) = self.chain_store.get_block_header_if_exists(&chunk.block_hash) else {
            return;
        };
        for id in self.items.release_code(chunk, header.height()) {
            self.remove_item(&id);
        }
    }

    /// Tracks the receipt proof `id`, which the chunk executor misses, unless it is tracked or
    /// done, and makes it pullable. A proof pushed to this node is skipped below the kind's lowest
    /// needed height, where it expires.
    fn track_missing_receipt_proof(&mut self, id: &ReceiptProofId) -> Result<(), Error> {
        let coded_id = CodedId::ReceiptProof(id.clone());
        let data_id = DataId::Coded(coded_id.clone());
        if self.items.contains(&data_id) || self.is_done(&coded_id) {
            return Ok(());
        }
        let block = self.chain_store.get_block_header(&id.source.block_hash)?;
        if self.is_fork_at_or_below_final_head(&block)? {
            return Ok(());
        }
        let pushed = self.is_pushed_to_me(&coded_id)?;
        if pushed && self.heights.expired(&data_id, block.height()) {
            return Ok(());
        }
        let source = &id.source;
        debug_assert!(
            !block.is_spice()
                || self.chain_store.store().exists(
                    DBCol::execution_results(),
                    &get_execution_results_key(&source.block_hash, source.shard_id),
                ),
            "the chunk executor misses only receipt proofs from certified chunks",
        );
        let item = self.new_item(&block, coded_id)?;
        if pushed {
            self.items.insert_push(item);
        } else {
            self.items.insert_pull_only(item);
        }
        self.items.mark_pullable(&data_id);
        Ok(())
    }

    /// Opens to pulling the items `block` makes pullable, first tracking the untracked witnesses
    /// this node may still track. Returns the witnesses it started tracking.
    fn mark_pullable_by(&mut self, block: &Block) -> Result<Vec<CodedId>, Error> {
        let epoch_manager = self.epoch_manager.as_ref();
        let mut ids = receipt_proof::made_pullable_by(&self.chain_store, epoch_manager, block)?;
        let mut opened = Vec::new();
        if let Some(me) = &self.me() {
            let witnesses = witness::made_pullable_by(&self.chain_store, epoch_manager, me, block)?;
            for id in &witnesses {
                let data_id = DataId::Coded(id.clone());
                if !self.items.contains(&data_id) && self.may_still_be_tracked(id)? {
                    let header = self.chain_store.get_block_header(id.block_hash())?;
                    self.track_pushed(&header, vec![id.clone()])?;
                    if self.items.contains(&data_id) {
                        opened.push(id.clone());
                    }
                }
            }
            ids.extend(witnesses);
        }
        for id in ids {
            let id = DataId::Coded(id);
            if !self.items.is_marked_done(&id) {
                self.items.mark_pullable(&id);
            }
        }
        Ok(opened)
    }

    /// Handles a processed block. Returns the pull requests to send now and the data decoded
    /// from parts that waited for the block.
    pub(crate) fn on_block_processed(
        &mut self,
        block_hash: &CryptoHash,
        now: Instant,
    ) -> ProcessedBlockOutput {
        match self.lowest_needed_heights() {
            Ok(lowest_needed) => self.on_lowest_needed(lowest_needed),
            Err(err) => {
                tracing::error!(target: "spice_data_distribution", ?err, "failed to read the lowest needed heights");
            }
        }
        let final_height = match self.chain_store.final_head() {
            Ok(final_head) => {
                self.on_final_head(final_head.height);
                Some(final_head.height)
            }
            Err(err) => {
                tracing::error!(target: "spice_data_distribution", ?err, "failed to read the final head");
                None
            }
        };
        let decoded = match self.chain_store.get_block(block_hash) {
            Ok(block) => self
                .track_block(&block)
                .expect("chain and epoch data of a processed block should be readable"),
            Err(err) => {
                tracing::error!(target: "spice_data_distribution", ?err, ?block_hash, "failed to read the block");
                Vec::new()
            }
        };
        // After the hand-over, so parked parts never age out on the trigger that takes them.
        if let Some(final_height) = final_height {
            self.orphans.drop_aged(final_height);
        }
        self.handle_done_items();
        ProcessedBlockOutput {
            pull_requests: self.pulls.to_issue(now, &self.items, &mut self.delivered_items),
            decoded,
        }
    }

    /// The lowest height whose pushed items of each kind may still be needed.
    fn lowest_needed_heights(&self) -> Result<LowestNeededHeights, Error> {
        Ok(LowestNeededHeights {
            receipt_proofs: receipt_proof::lowest_needed_height(&self.chain_store)?,
            witnesses: witness::lowest_needed_height(&self.chain_store)?,
        })
    }

    /// The block from which the processed blocks are walked on startup: the lower of the final
    /// execution head and the last block certified as of the final head, raised so that every
    /// canonical block from it up to the final execution head has its uncertified chunks. After
    /// state sync, the blocks below the sync block's grandparent have none. Fails before the
    /// first final execution head is recorded.
    pub(crate) fn startup_cutoff(&self) -> Result<Tip, Error> {
        let final_execution_head = self.chain_store.spice_final_execution_head()?;
        let last_certified = witness::last_certified_as_of_final_head(&self.chain_store)?;
        let lowest = final_execution_head.height.min(last_certified.height());
        let mut cutoff = Arc::unwrap_or_clone(final_execution_head);
        for height in (lowest..cutoff.height).rev() {
            let block_hash = match self.chain_store.get_block_hash_by_height(height) {
                Ok(block_hash) => block_hash,
                Err(Error::DBNotFoundErr(_)) => continue,
                Err(err) => return Err(err),
            };
            let header = self.chain_store.get_block_header(&block_hash)?;
            let has_uncertified_chunks = header.is_genesis()
                || !header.is_spice()
                || self
                    .chain_store
                    .store()
                    .exists(DBCol::uncertified_chunks(), block_hash.as_ref());
            if !has_uncertified_chunks {
                break;
            }
            cutoff = Tip::from_header(&header);
        }
        Ok(cutoff)
    }

    /// Handles a signed message of parts. A message that fails a check made before the signature
    /// (size bounds, unreadable epoch data, a sender that is not a producer) is not wanted, so it
    /// blames no sender. Parts for a block not processed
    /// yet wait for it. Otherwise the whole message is checked before any part is inserted, so a bad message
    /// leaves the item untouched. A checked message counts as the sender's answer to its pending
    /// request. Decoded data is checked against the commitment and the id before it is returned.
    pub(crate) fn on_parts_received(
        &mut self,
        data: SpicePartialData,
    ) -> Result<PartsOutcome, SenderFault> {
        let id = DataId::from(data.id());
        let within_size_bounds = match data.body() {
            SpiceDataBody::Coded { commitment, parts } => {
                !parts.is_empty()
                    && parts.len() <= MAX_REQUESTED_PARTS
                    && parts.iter().all(|part| part.merkle_proof.len() <= MAX_MERKLE_PROOF_ITEMS)
                    && commitment.encoded_length <= max_encoded_length(&id)
            }
            SpiceDataBody::Blob { bytes } => bytes.len() as u64 <= max_encoded_length(&id),
        };
        if !within_size_bounds {
            return Ok(PartsOutcome::NotWanted);
        }
        let coded_id = match &id {
            DataId::ContractCode(code_hash) if self.items.contains(&id) => {
                return self.receive_blob(code_hash, data);
            }
            DataId::ContractCode(_) => return Ok(PartsOutcome::NotWanted),
            DataId::Coded(coded_id) => coded_id,
        };
        let Some(item) = self.items.coded(coded_id) else {
            return self.handle_untracked_item(coded_id.clone(), data);
        };
        let Some(producer_index) = item.producer_index(data.sender()) else {
            return Ok(PartsOutcome::NotWanted);
        };
        let keys = self.signing_keys(item, data.sender());
        let (_, verified) = AuthenticatedSender::verify(data, &keys)?;
        let SpiceVerifiedPartialData::Coded(verified) = verified else {
            unreachable!("a coded id verifies only with a coded body");
        };
        self.add_parts(coded_id, producer_index, &verified.commitment, verified.parts)
    }

    /// Handles a blob for the tracked code item of `code_hash`. Its sender must produce the chunk
    /// the message names, any chunk at or above the witness kind's lowest needed height, so an
    /// answer to a pull sent before a re-aim is still taken. The sender need not be a holder:
    /// the hash alone makes the bytes valid.
    fn receive_blob(
        &mut self,
        code_hash: &CodeHash,
        data: SpicePartialData,
    ) -> Result<PartsOutcome, SenderFault> {
        let SpiceDataIdentifier::ContractCode { block_hash, shard_id, .. } = data.id() else {
            unreachable!("a contract code item is keyed by a contract code id");
        };
        let chunk = SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id };
        let Some(header) = self.chain_store.get_block_header_if_exists(&chunk.block_hash) else {
            return Ok(PartsOutcome::NotWanted);
        };
        if self.heights.expired(&DataId::witness(chunk.clone()), header.height()) {
            return Ok(PartsOutcome::NotWanted);
        }
        let sender = data.sender().clone();
        // An unreadable epoch, a shard outside its layout and a sender that is not a producer
        // all come before the signature, so none of them is the named sender's fault.
        let Ok(producers) = self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(header.epoch_id(), chunk.shard_id)
        else {
            return Ok(PartsOutcome::NotWanted);
        };
        if !producers.contains(&sender) {
            return Ok(PartsOutcome::NotWanted);
        }
        let Ok(keys) = self.epoch_manager.get_validator_signing_keys(
            header.epoch_id(),
            header.next_epoch_id(),
            &sender,
        ) else {
            return Ok(PartsOutcome::NotWanted);
        };
        let (_, verified) = AuthenticatedSender::verify(data, &keys)?;
        let SpiceVerifiedPartialData::Blob(blob) = verified else {
            unreachable!("a contract code id verifies only with a blob body");
        };
        let id = DataId::ContractCode(code_hash.clone());
        self.pulls.record_answer(&id, &sender);
        let item = self.items.code_mut(code_hash);
        let item = item.expect("receive_blob is called for a tracked code item");
        match item.insert_blob(&sender, blob.bytes) {
            Ok(decoded) => {
                self.remove_item(&id);
                Ok(PartsOutcome::Decoded(decoded))
            }
            Err(BadCodeBytes) => Err(SenderFault::BadCodeBytes),
        }
    }

    /// Adds the parts the producer at `producer_index` signed to the tracked item `id`.
    fn add_parts(
        &mut self,
        coded_id: &CodedId,
        producer_index: usize,
        commitment: &SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    ) -> Result<PartsOutcome, SenderFault> {
        let id = &DataId::Coded(coded_id.clone());
        let item = self.items.coded_mut(coded_id);
        let item = item.expect("parts are added only to a tracked coded item");
        let total_parts = item.producers.len();
        if parts.len() > total_parts {
            return Err(SenderFault::TooManyParts);
        }
        if item.commitments().is_none() {
            return Ok(PartsOutcome::AlreadySettled);
        }
        let mut ordinals = HashSet::with_capacity(parts.len());
        let mut verified = Vec::with_capacity(parts.len());
        for SpiceDataPart { part_ord, part, merkle_proof } in parts {
            if !ordinals.insert(part_ord) {
                return Err(SenderFault::DuplicateOrdinal);
            }
            let part =
                VerifiedCodedPart::verify(commitment, total_parts, part_ord, part, &merkle_proof)
                    .ok_or(SenderFault::InvalidMerkleProof)?;
            verified.push(part);
        }
        self.pulls.record_answer(id, &item.producers[producer_index].account_id);
        let encoder = self.encoders.entry(total_parts);
        for part in verified {
            match item.insert_part(&encoder, producer_index, part) {
                PartInsertResult::Decoded(data) => {
                    self.delivered_items.insert(id.clone(), None);
                    return Ok(PartsOutcome::Decoded(data));
                }
                PartInsertResult::Garbage(error) => {
                    return Err(SenderFault::GarbageCommitment(error));
                }
                PartInsertResult::ConflictingCommitment => {
                    return Err(SenderFault::ConflictingCommitment);
                }
                PartInsertResult::AlreadySettled => return Ok(PartsOutcome::AlreadySettled),
                PartInsertResult::Accepted | PartInsertResult::Duplicate => {}
            }
        }
        Ok(PartsOutcome::Collecting)
    }

    /// Records the lowest needed heights and stops tracking the items pushed to this node below
    /// their kind's. Below the lowest one, processed blocks are forgotten.
    fn on_lowest_needed(&mut self, lowest_needed: LowestNeededHeights) {
        let ExpiredHeights { receipt_proofs, witnesses } =
            self.heights.update_lowest_needed(lowest_needed);
        if receipt_proofs.is_none() && witnesses.is_none() {
            return;
        }
        let expired_receipt_proofs = receipt_proofs.into_iter().flat_map(|heights| {
            self.items
                .push_ids_in(heights)
                .filter(|id| matches!(id, DataId::Coded(CodedId::ReceiptProof(_))))
        });
        let expired_witnesses = witnesses.clone().into_iter().flat_map(|heights| {
            self.items
                .push_ids_in(heights)
                .filter(|id| matches!(id, DataId::Coded(CodedId::Witness(_))))
        });
        let mut expired: Vec<DataId> =
            expired_receipt_proofs.chain(expired_witnesses).cloned().collect();
        if let Some(heights) = witnesses {
            expired
                .extend(self.items.pull_only_ids_in(PullOnlyLane::ContractCode, heights.clone()));
            self.items.prune_code_below(heights.end);
        }
        for id in expired {
            self.remove_item(&id);
        }
        if let Some(lowest) = self.heights.lowest_needed() {
            self.processed_blocks.retain(|_, block_height| *block_height >= lowest);
        }
    }

    /// Removes the items at heights newly at or below the final head at `final_height` that are
    /// off the canonical chain, which can never be applied, and every done receipt proof at or
    /// below it. A done receipt proof is kept only to settle late parts, and the head of the shard
    /// it goes to need not pass it: the shard may stop being applied. A done witness stays until
    /// it expires: a fork above the final head can still list its chunk as uncertified.
    fn on_final_head(&mut self, final_height: BlockHeight) {
        let Some(from) = self.heights.update_final_head(final_height) else {
            return;
        };
        let mut removed: Vec<DataId> = self
            .items
            .done_ids_in(..=final_height)
            .filter(|id| matches!(id, DataId::Coded(CodedId::ReceiptProof(_))))
            .cloned()
            .collect();
        for height in self.items.heights_in((from, Bound::Included(final_height))) {
            let canonical = match self.canonical_block_hash(height) {
                Ok(canonical) => canonical,
                Err(err) => {
                    tracing::error!(target: "spice_data_distribution", ?err, height, "failed to read the canonical block");
                    continue;
                }
            };
            removed.extend(
                self.items
                    .ids_in(height..=height)
                    .filter(|(_, id)| {
                        let item = self.items.get(id).expect("an indexed id is tracked");
                        Some(item.chunk().block_hash) != canonical
                    })
                    .map(|(_, id)| id.clone()),
            );
        }
        for id in removed {
            self.remove_item(&id);
        }
    }

    /// Hash of the canonical block at `height`; `None` if the canonical chain has none there.
    fn canonical_block_hash(&self, height: BlockHeight) -> Result<Option<CryptoHash>, Error> {
        match self.chain_store.get_block_hash_by_height(height) {
            Ok(hash) => Ok(Some(hash)),
            Err(Error::DBNotFoundErr(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Marks the delivered items that are done, and stops pulling them.
    fn handle_done_items(&mut self) {
        let done: Vec<DataId> = self
            .delivered_items
            .keys()
            .filter(|id| matches!(id, DataId::Coded(id) if self.is_done(id)))
            .cloned()
            .collect();
        for id in done {
            self.mark_done(&id);
        }
    }

    /// Stops pulling the tracked item `id` and settles its later parts; does nothing for an
    /// untracked one.
    fn mark_done(&mut self, id: &DataId) {
        if !self.items.contains(id) {
            return;
        }
        self.delivered_items.remove(id);
        self.items.stop_pulling(id);
        self.pulls.forget_requests(id);
        self.items.mark_done(id);
    }

    fn remove_item(&mut self, id: &DataId) {
        if self.items.remove(id).is_none() {
            return;
        }
        self.pulls.forget_requests(id);
        self.delivered_items.remove(id);
    }
}

/// Removes `id` from `index` under `height`, dropping the height once it holds no id.
fn remove_indexed(
    index: &mut BTreeMap<BlockHeight, HashSet<DataId>>,
    height: BlockHeight,
    id: &DataId,
) {
    if let Some(ids) = index.get_mut(&height) {
        ids.remove(id);
        if ids.is_empty() {
            index.remove(&height);
        }
    }
}
