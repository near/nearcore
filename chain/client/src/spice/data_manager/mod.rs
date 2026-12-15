//! Fetch engine and serve side for SPICE data distribution.

mod certification;
mod code_holders;
mod data_id;
mod encode;
mod heights;
mod item;
mod items;
mod orphans;
mod policy;
mod pull;
mod received;
mod request;
mod serve;
mod serve_cap;

use crate::spice::data_distributor_wire::Authenticated;
use crate::spice::produces_shard_in;
#[cfg(test)]
pub use data_id::DataId;
pub(crate) use data_id::{AtHeight, ContractCodeId, Decoded};
pub use data_id::{CodedId, ReceiptProofId};
pub(crate) use encode::{EncodedData, EncodedLengthTooLarge, encode};
use heights::{ChainHeights, ExpiredHeights, LowestNeededHeights};
use item::PartInsertResult;
use item::VerifiedCodedPart;
pub(crate) use item::{AssembledDataError, SpiceData};
use items::Items;
use near_async::time::Instant;
use near_chain::{Block, Error};
use near_chain_configs::MutableValidatorSigner;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_epoch_manager::{EpochManagerAdapter, epoch_chunk_producers_for_shard};
use near_primitives::block::Tip;
use near_primitives::block_header::BlockHeader;
use near_primitives::epoch_info::EpochInfo;
use near_primitives::hash::CryptoHash;
use near_primitives::reed_solomon::ReedSolomonEncoderCache;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::spice::partial_data::{CodeBlob, SpiceDataCommitment, SpiceDataPart};
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use near_primitives::utils::get_execution_results_key;
use near_store::DBCol;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use orphans::OrphanPool;
pub(crate) use policy::ServePolicies;
pub(crate) use policy::contract_code::MAX_CONTRACT_SIZE;
use policy::{receipt_proof, witness};
use pull::{CodeAnswer, Deliveries, Pulls};
pub(crate) use pull::{Config as PullConfig, PullRequest};
pub(crate) use received::{ContractAccesses, ReceivedData};
pub use request::RequesterFault;
pub(crate) use request::{NonEmptyOrdinals, RequestedItem, Requester};
pub(crate) use serve::{Push, PushError, ServeError, ServeOutcome, SpiceDataServer};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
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

/// What a message from an authenticated sender got wrong.
#[derive(Debug, strum::IntoStaticStr, thiserror::Error)]
#[strum(serialize_all = "snake_case")]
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
    #[error("contract code does not hash to the code hash its id names")]
    CodeHashMismatch,
}

impl SenderFault {
    pub(crate) fn as_str(&self) -> &'static str {
        self.into()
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
    /// Parts this node does not take: too old, or never needed here.
    NotWanted,
}

/// Outcome of accepting contract accesses from an authenticated sender.
#[must_use]
#[derive(Debug)]
pub(crate) enum ContractAccessesOutcome {
    /// The block is known, the sender produces the chunk, and it sent the chunk's accesses for
    /// the first time.
    FromProducer(Authenticated<ContractAccesses>),
    /// The block is not known yet; the accesses are kept until it is processed.
    Parked,
    /// Accesses this node does not keep: a repeat from a sender already recorded or parked for
    /// the chunk; for a chunk below the witness kind's lowest needed height; for a block not known
    /// yet, from a sender producing the chunk's shard in neither epoch of the header head or over
    /// its parking budget; or the chain could not be read.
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

/// The largest encoded length a commitment for the coded `id` may claim.
pub(crate) fn max_coded_length(id: &CodedId) -> u64 {
    match id {
        CodedId::ReceiptProof(_) => receipt_proof::MAX_ENCODED_LENGTH,
        CodedId::Witness(_) => witness::MAX_ENCODED_LENGTH,
    }
}

/// The result of handling a processed block.
#[must_use]
#[derive(Debug, Default)]
pub(crate) struct ProcessedBlockOutput {
    /// Requests for the pullable items, grouped by producer.
    pub(crate) pull_requests: Vec<PullRequest>,
    /// The block's parked messages handed over.
    pub(crate) handed_over: ParkedOutput,
}

/// A message parked while its block was unknown: its kind and what it was for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParkedMessage {
    Parts(CodedId),
    ContractAccesses(SpiceChunkId),
}

/// A fault found when a message parked while its block was unknown is handed over.
#[derive(Debug)]
pub(crate) struct ParkedSenderFault {
    /// The parked message's kind and the item or chunk it is for.
    pub(crate) message: ParkedMessage,
    /// The authenticated sender of the message.
    pub(crate) sender: AccountId,
    pub(crate) fault: SenderFault,
}

/// The result of handing over the messages parked for a block.
#[derive(Debug, Default)]
pub(crate) struct ParkedOutput {
    /// Data decoded from parked parts.
    pub(crate) decoded: Vec<Decoded>,
    /// Parked contract accesses, each from a producer of its chunk sending them for the first
    /// time.
    pub(crate) producer_accesses: Vec<Authenticated<ContractAccesses>>,
    /// Faults of the senders of parked messages.
    pub(crate) sender_faults: Vec<ParkedSenderFault>,
}

impl ParkedOutput {
    fn extend(&mut self, other: ParkedOutput) {
        self.decoded.extend(other.decoded);
        self.producer_accesses.extend(other.producer_accesses);
        self.sender_faults.extend(other.sender_faults);
    }
}

/// The result of handling one contract accesses message.
pub(crate) struct ContractAccessesOutput {
    /// Code pulls to the sender as a newly recorded holder; empty for any other outcome.
    pub(crate) pull_requests: Vec<PullRequest>,
    pub(crate) outcome: ContractAccessesOutcome,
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

/// The contract code one chunk misses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeNeedChange {
    /// The chunk misses exactly `hashes` now, possibly none.
    Missing { hashes: HashSet<CodeHash> },
    /// The chunk needs no contract code any more.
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
    /// Parts for untracked items that may still be needed, and contract accesses for chunks of
    /// blocks not known yet. Parts are handed to an item when it is tracked, accesses once their
    /// block is processed; parts are dropped when their block's trigger or a certification shows
    /// they are not needed, and both by age as the final head advances.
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

    /// Whether an item for `id` exists, in any state.
    #[cfg(test)]
    pub(crate) fn is_tracking(&self, id: &DataId) -> bool {
        self.items.tracks(id)
    }

    /// Tracks the items a processed block needs or makes pullable, marks done the witnesses of
    /// the chunks it certifies, and settles what was parked for it. Idempotent. Fails only on a
    /// read of the block's stored chain or epoch data.
    fn track_block(&mut self, block: &Block) -> Result<ParkedOutput, Error> {
        self.heights.update_highest_processed(block.header().height());
        let ids = self.needed_items(block.header())?;
        self.track_pushed(block.header(), ids)?;
        let opened = self.apply_core_statements(block)?;
        let mut handed_over = self.release_parked(block.header())?;
        for id in opened {
            handed_over.extend(self.hand_over_parked(&id));
        }
        Ok(handed_over)
    }

    /// Opens the items `block` makes pullable, tracking the witnesses this node may still track,
    /// and marks done the witnesses of the chunks it certifies, dropping the parts parked for
    /// them. Returns the witnesses it started tracking.
    fn apply_core_statements(&mut self, block: &Block) -> Result<Vec<CodedId>, Error> {
        let opened = self.mark_pullable_by(block)?;
        for id in witness::certified_by(block) {
            self.mark_done(&id);
            self.orphans.take(&id);
        }
        Ok(opened)
    }

    /// Starts tracking each of `ids`, pushed to this node from `block`, that it doesn't already have
    /// or track.
    fn track_pushed(&mut self, block: &BlockHeader, ids: Vec<CodedId>) -> Result<(), Error> {
        if self.is_fork_at_or_below_final_head(block)? {
            return Ok(());
        }
        for id in ids {
            let id = AtHeight::new(block, id).expect("an id pushed from a block belongs to it");
            let Some(admission) = self.items.admit_push(&self.heights, id) else {
                continue;
            };
            if self.is_done(admission.id()) {
                continue;
            }
            let producers = self.producers_of(block, admission.id())?;
            self.items.insert_push(admission, producers);
        }
        Ok(())
    }

    /// The header of the block `id` belongs to, with `id` at that block's height; `None` while the
    /// header is not stored.
    fn block_header_of<Id: data_id::InBlock>(
        &self,
        id: Id,
    ) -> Option<(Arc<BlockHeader>, AtHeight<Id>)> {
        let header = self.chain_store.get_block_header_if_exists(id.block_hash())?;
        let id = AtHeight::new(&header, id).expect("the store keys a header by its hash");
        Some((header, id))
    }

    /// Whether `block` is off the canonical chain at or below the final head, so it can never be
    /// applied.
    fn is_fork_at_or_below_final_head(&self, block: &BlockHeader) -> Result<bool, Error> {
        Ok(self.heights.at_or_below_final_head(block.height())
            && self.canonical_block_hash(block.height())? != Some(*block.hash()))
    }

    /// The producers of the coded `id` from `block`.
    fn producers_of(&self, block: &BlockHeader, id: &CodedId) -> Result<Vec<AccountId>, Error> {
        let epoch_info = self.epoch_manager.get_epoch_info(block.epoch_id())?;
        let shard_layout = self.epoch_manager.get_shard_layout(block.epoch_id())?;
        producers_in_epoch(&epoch_info, &shard_layout, id.producing_chunk())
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
                for id in self.items.pull_only_ids_in(to_shard, ..height) {
                    self.remove_item(&id);
                }
            }
            NeedChange::NoLongerNeeded => {
                for id in self.items.pull_only_ids_in(to_shard, ..) {
                    self.remove_item(&id);
                }
            }
        }
        self.handle_done_items();
        self.pulls.receipt_proofs_to_issue(now, &self.items, &mut self.delivered_items)
    }

    /// Applies a change in the contract code the chunk validator needs for `chunk`. An empty
    /// `Missing` keeps the chunk's holders; `NoLongerNeeded` forgets them. Returns the contract
    /// code pull requests to send now.
    pub(crate) fn on_contract_code_needs(
        &mut self,
        chunk: SpiceChunkId,
        change: CodeNeedChange,
        now: Instant,
    ) -> Vec<PullRequest> {
        match change {
            CodeNeedChange::Missing { hashes } => {
                if let Err(err) = self.track_needed_code(&chunk, hashes) {
                    tracing::error!(target: "spice_data_distribution", ?err, ?chunk, "failed to track the contract code a chunk misses");
                }
            }
            CodeNeedChange::NoLongerNeeded => self.release_code(chunk),
        }
        self.pulls.code_to_issue(now, &self.items, &mut self.delivered_items)
    }

    /// Applies the validator's confirmation that it stored the delivered code `code_hash`: each
    /// chunk in `needs` misses exactly its hashes now. Then forgets the code's pulls, so a later
    /// need for it starts afresh. Returns the contract code pull requests to send now.
    pub(crate) fn on_contract_code_stored(
        &mut self,
        code_hash: CodeHash,
        needs: Vec<(SpiceChunkId, HashSet<CodeHash>)>,
        now: Instant,
    ) -> Vec<PullRequest> {
        for (chunk, hashes) in needs {
            if let Err(err) = self.track_needed_code(&chunk, hashes) {
                tracing::error!(target: "spice_data_distribution", ?err, ?chunk, ?code_hash, "failed to track the contract code a chunk misses after a delivery");
            }
        }
        self.pulls.forget_code(&code_hash);
        self.pulls.code_to_issue(now, &self.items, &mut self.delivered_items)
    }

    /// Accepts contract accesses, recording a producer of a known block's chunk as a holder of
    /// the chunk's code: sending accesses proves it executed the chunk. Accesses for a block not
    /// known yet are kept until it is processed. A sender that does not produce the chunk of a
    /// known block is at fault. Only a newly recorded holder issues code pulls.
    pub(crate) fn on_contract_accesses(
        &mut self,
        accesses: Authenticated<ContractAccesses>,
        now: Instant,
    ) -> Result<ContractAccessesOutput, SenderFault> {
        let outcome = self.record_code_holder(accesses)?;
        let pull_requests = match outcome {
            ContractAccessesOutcome::FromProducer(_) => {
                self.pulls.code_to_issue(now, &self.items, &mut self.delivered_items)
            }
            ContractAccessesOutcome::Parked | ContractAccessesOutcome::NotWanted => Vec::new(),
        };
        Ok(ContractAccessesOutput { pull_requests, outcome })
    }

    /// Records the sender of `accesses` as a holder if its block is known and it produces the
    /// chunk, and parks accesses for a block not known yet.
    fn record_code_holder(
        &mut self,
        accesses: Authenticated<ContractAccesses>,
    ) -> Result<ContractAccessesOutcome, SenderFault> {
        let Some((header, chunk)) = self.block_header_of(accesses.payload().chunk.clone()) else {
            return Ok(self.park_contract_accesses(accesses));
        };
        let sender = accesses.sender();
        match produces_shard_in(
            self.epoch_manager.as_ref(),
            header.epoch_id(),
            chunk.id().shard_id,
            sender,
        ) {
            Ok(true) => {
                if self.items.add_code_holder(&self.heights, &chunk, sender.clone()) {
                    Ok(ContractAccessesOutcome::FromProducer(accesses))
                } else {
                    Ok(ContractAccessesOutcome::NotWanted)
                }
            }
            Ok(false) => Err(SenderFault::NotAProducer),
            // The block's epoch data may not be stored yet, as during epoch sync.
            Err(err) => {
                tracing::debug!(target: "spice_data_distribution", ?err, ?chunk, ?sender, "epoch data of a block is unreadable; dropping contract accesses");
                Ok(ContractAccessesOutcome::NotWanted)
            }
        }
    }

    /// Records that `chunk` misses exactly `hashes`. Nothing for a chunk whose block header is not
    /// stored, on a fork at or below the final head, or below the witness kind's lowest needed
    /// height.
    fn track_needed_code(
        &mut self,
        chunk: &SpiceChunkId,
        hashes: HashSet<CodeHash>,
    ) -> Result<(), Error> {
        let Some((header, chunk_at_height)) = self.block_header_of(chunk.clone()) else {
            tracing::debug!(target: "spice_data_distribution", ?chunk, "block header of a chunk missing code is not stored");
            return Ok(());
        };
        if self.is_fork_at_or_below_final_head(&header)? {
            return Ok(());
        }
        self.items.track_code_need(&self.heights, &chunk_at_height, hashes);
        Ok(())
    }

    /// Forgets `chunk`'s code items and holders.
    fn release_code(&mut self, chunk: SpiceChunkId) {
        let Some((_, chunk)) = self.block_header_of(chunk) else {
            return;
        };
        self.items.release_code(&chunk);
    }

    /// Tracks the receipt proof `id`, which the chunk executor misses, unless it is tracked, done
    /// or its source block header is not stored, and makes it pullable. A proof pushed to this
    /// node is skipped below the kind's lowest needed height, where it expires.
    fn track_missing_receipt_proof(&mut self, id: &ReceiptProofId) -> Result<(), Error> {
        let coded_id = CodedId::ReceiptProof(id.clone());
        if self.items.contains(&coded_id) || self.is_done(&coded_id) {
            return Ok(());
        }
        let Some((block, proof)) = self.block_header_of(id.clone()) else {
            tracing::debug!(target: "spice_data_distribution", ?id, "source block header of a missing receipt proof is not stored");
            return Ok(());
        };
        if self.is_fork_at_or_below_final_head(&block)? {
            return Ok(());
        }
        let admission = if self.is_pushed_to_me(&coded_id)? {
            let Some(admission) = self.items.admit_push(&self.heights, proof.clone().into()) else {
                return Ok(());
            };
            Some(admission)
        } else {
            None
        };
        let source = &id.source;
        debug_assert!(
            !block.is_spice()
                || self.chain_store.store().exists(
                    DBCol::execution_results(),
                    &get_execution_results_key(&source.block_hash, source.shard_id),
                ),
            "the chunk executor misses only receipt proofs from certified chunks",
        );
        let producers = self.producers_of(&block, &coded_id)?;
        match admission {
            Some(admission) => self.items.insert_push(admission, producers),
            None => self.items.insert_pull_only(proof, producers),
        }
        self.items.mark_pullable(&coded_id);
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
                if !self.items.contains(id) && self.may_still_be_tracked(id)? {
                    let header = self.chain_store.get_block_header(id.block_hash())?;
                    self.track_pushed(&header, vec![id.clone()])?;
                    if self.items.contains(id) {
                        opened.push(id.clone());
                    }
                }
            }
            ids.extend(witnesses);
        }
        for id in ids {
            if !self.items.is_done(&id) {
                self.items.mark_pullable(&id);
            }
        }
        Ok(opened)
    }

    /// Handles a processed block. Returns the pull requests to send now and the result of handing
    /// over the messages parked for the block.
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
        let handed_over = match self.chain_store.get_block(block_hash) {
            Ok(block) => self
                .track_block(&block)
                .expect("chain and epoch data of a processed block should be readable"),
            Err(err) => {
                tracing::error!(target: "spice_data_distribution", ?err, ?block_hash, "failed to read the block");
                ParkedOutput::default()
            }
        };
        // After the hand-over, so parked parts never age out on the trigger that takes them.
        if let Some(final_height) = final_height {
            self.orphans.drop_aged(final_height);
        }
        self.handle_done_items();
        ProcessedBlockOutput {
            pull_requests: self.pulls.to_issue(now, &self.items, &mut self.delivered_items),
            handed_over,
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
        let last_certified = certification::last_certified_as_of_final_head(&self.chain_store)?;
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

    /// Handles parts from an authenticated sender. Parts for a block not processed yet wait for
    /// it. Otherwise the whole message is checked before any part is inserted, so a bad message
    /// leaves the item untouched. A checked message counts as the sender's answer to its pending
    /// request. Decoded data is checked against the commitment and the id before it is returned.
    /// Contract code is checked against the code hash its id names.
    pub(crate) fn on_parts_received(
        &mut self,
        data: Authenticated<ReceivedData>,
    ) -> Result<PartsOutcome, SenderFault> {
        let (sender, data) = data.into_parts();
        let (id, commitment, parts) = match data {
            ReceivedData::Blob { id, blob } => {
                if blob.code_hash() != &id.code_hash {
                    self.exclude_bad_code_sender(&id.code_hash, sender);
                    return Err(SenderFault::CodeHashMismatch);
                }
                return match self.pulls.code_answer(&id.code_hash, &sender) {
                    CodeAnswer::Asked => self.receive_blob(sender, id.chunk, blob),
                    CodeAnswer::AlreadyDelivered => Ok(PartsOutcome::AlreadySettled),
                    CodeAnswer::NotAsked => Ok(PartsOutcome::NotWanted),
                };
            }
            ReceivedData::Coded { id, commitment, parts } => (id, commitment, parts),
        };
        let Some(item) = self.items.coded(&id) else {
            return self.handle_untracked_item(id, sender, commitment, parts);
        };
        let producer_index = item.producer_index(&sender).ok_or(SenderFault::NotAProducer)?;
        self.add_parts(&id, producer_index, &commitment, parts)
    }

    /// Handles a blob from a sender asked for its code. The sender must produce the chunk the
    /// message names, at or above the witness kind's lowest needed height. The code is handed over
    /// and not pulled again until the consumer confirms storing it.
    fn receive_blob(
        &mut self,
        sender: AccountId,
        chunk: SpiceChunkId,
        blob: CodeBlob,
    ) -> Result<PartsOutcome, SenderFault> {
        let Some((header, chunk)) = self.block_header_of(chunk) else {
            return Ok(PartsOutcome::NotWanted);
        };
        if self.heights.code_expired(&chunk) {
            return Ok(PartsOutcome::NotWanted);
        }
        // A shard outside the epoch's layout names no producers.
        let Ok(producers) = self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(header.epoch_id(), chunk.id().shard_id)
        else {
            return Ok(PartsOutcome::NotWanted);
        };
        if !producers.contains(&sender) {
            return Err(SenderFault::NotAProducer);
        }
        self.pulls.record_code_delivery(blob.code_hash(), &sender);
        Ok(PartsOutcome::Decoded(Decoded::ContractCode(blob)))
    }

    /// Stops asking `sender`, which signed bytes not hashing to `code_hash`, for that code while it
    /// is pulled: until certification passes the highest processed height, so every chunk known by
    /// then stops routing the code to it.
    fn exclude_bad_code_sender(&mut self, code_hash: &CodeHash, sender: AccountId) {
        if !self.pulls.record_bad_code_answer(code_hash, &sender) {
            return;
        }
        let Some(until) = self.heights.highest_processed() else {
            tracing::debug!(target: "spice_data_distribution", ?code_hash, ?sender, "no block processed yet; not excluding a bad code sender");
            return;
        };
        self.items.exclude_code_sender(code_hash, sender, until);
    }

    /// Adds the parts the producer at `producer_index` signed to the tracked item `id`.
    fn add_parts(
        &mut self,
        coded_id: &CodedId,
        producer_index: usize,
        commitment: &SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    ) -> Result<PartsOutcome, SenderFault> {
        let item = self.items.coded_mut(coded_id);
        let item = item.expect("parts are added only to a tracked coded item");
        let total_parts = item.producers.len();
        if parts.len() > total_parts {
            return Err(SenderFault::TooManyParts);
        }
        if item.is_done() {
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
        self.pulls.record_answer(coded_id, &item.producers[producer_index].account_id);
        let encoder = self.encoders.entry(total_parts);
        for part in verified {
            match item.insert_part(&encoder, producer_index, part) {
                PartInsertResult::Decoded(data) => {
                    self.delivered_items.insert(coded_id.clone(), None);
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
    /// their kind's, and the contract code items, holders and pulls below the witness kind's.
    /// Below the lowest one, processed blocks are forgotten.
    fn on_lowest_needed(&mut self, lowest_needed: LowestNeededHeights) {
        let ExpiredHeights { receipt_proofs, witnesses } =
            self.heights.update_lowest_needed(lowest_needed);
        if receipt_proofs.is_none() && witnesses.is_none() {
            return;
        }
        let expired_receipt_proofs = receipt_proofs.into_iter().flat_map(|heights| {
            self.items.push_ids_in(heights).filter(|id| matches!(id, CodedId::ReceiptProof(_)))
        });
        let expired_witnesses = witnesses.clone().into_iter().flat_map(|heights| {
            self.items.push_ids_in(heights).filter(|id| matches!(id, CodedId::Witness(_)))
        });
        let expired: Vec<CodedId> =
            expired_receipt_proofs.chain(expired_witnesses).cloned().collect();
        if let Some(heights) = witnesses {
            self.items.prune_code_below(heights.end);
            self.pulls.prune_code_below(heights.end);
        }
        for id in expired {
            self.remove_item(&id);
        }
        if let Some(lowest) = self.heights.lowest_needed() {
            self.processed_blocks.retain(|_, block_height| *block_height >= lowest);
        }
    }

    /// Removes the items and code holders at heights newly at or below the final head at
    /// `final_height` that are off the canonical chain, which can never be applied, and every done
    /// receipt proof at or below it. A done receipt proof is kept only to settle late parts, and
    /// the head of the shard it goes to need not pass it: the shard may stop being applied. A done
    /// witness stays until it expires: a fork above the final head can still list its chunk as
    /// uncertified.
    fn on_final_head(&mut self, final_height: BlockHeight) {
        let Some(from) = self.heights.update_final_head(final_height) else {
            return;
        };
        let mut removed: Vec<CodedId> = self
            .items
            .done_receipt_proofs_in(..=final_height)
            .map(|id| CodedId::ReceiptProof(id.clone()))
            .inspect(|id| debug_assert!(self.items.is_done(id), "a scheduled proof is done"))
            .collect();
        for height in self.items.heights_in((from, Bound::Included(final_height))) {
            let canonical = match self.canonical_block_hash(height) {
                Ok(canonical) => canonical,
                Err(err) => {
                    tracing::error!(target: "spice_data_distribution", ?err, height, "failed to read the canonical block");
                    continue;
                }
            };
            removed.extend(self.items.coded_off_canonical(height, canonical));
            self.items.prune_code_off_canonical(height, canonical);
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
        let done: Vec<CodedId> =
            self.delivered_items.keys().filter(|id| self.is_done(id)).cloned().collect();
        for id in done {
            self.mark_done(&id);
        }
    }

    /// Stops pulling the tracked item `id` and settles its later parts; does nothing for an
    /// untracked one.
    fn mark_done(&mut self, id: &CodedId) {
        if !self.items.contains(id) {
            return;
        }
        self.delivered_items.remove(id);
        self.items.stop_pulling(id);
        self.pulls.forget_requests(id);
        self.items.mark_done(id);
    }

    fn remove_item(&mut self, id: &CodedId) {
        if !self.items.remove(id) {
            return;
        }
        self.pulls.forget_requests(id);
        self.delivered_items.remove(id);
    }
}

/// Removes `id` from `index` under `height`, dropping the height once it holds no id.
fn remove_indexed<Id: Eq + Hash>(
    index: &mut BTreeMap<BlockHeight, HashSet<Id>>,
    height: BlockHeight,
    id: &Id,
) {
    if let Some(ids) = index.get_mut(&height) {
        ids.remove(id);
        if ids.is_empty() {
            index.remove(&height);
        }
    }
}
