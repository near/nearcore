//! Fetch engine and serve side for SPICE data distribution.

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

pub(crate) use data_id::Decoded;
pub use data_id::{DataId, ReceiptProofId};
pub(crate) use encode::{EncodedData, EncodedLengthTooLarge, encode};
use heights::{ChainHeights, ExpiredHeights, LowestNeededHeights};
use item::VerifiedCodedPart;
pub(crate) use item::{AssembledDataError, SpiceData};
use item::{Assembly, BadCodeBytes, FetchItem, PartInsertResult};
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
use near_primitives::stateless_validation::contract_distribution::CodeHash;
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
    #[error("message carries no parts")]
    EmptyMessage,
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
    #[error("commitment claims an encoded length over its kind's cap")]
    EncodedLengthTooLarge,
    #[error("part merkle proof is longer than any item's tree is tall")]
    MerkleProofTooLong,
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
    /// The part that we do not need. Too old or shouldn't ended up here at all.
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
        DataId::ReceiptProof(_) => receipt_proof::MAX_ENCODED_LENGTH,
        DataId::Witness(_) => witness::MAX_ENCODED_LENGTH,
        DataId::ContractCode(_) => contract_code::MAX_LENGTH,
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeNeedChange {
    /// The chunk misses this code. `holders` sent contract accesses for the chunk, which proves
    /// they executed it.
    Needed { hashes: HashSet<CodeHash>, holders: HashSet<AccountId> },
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
    fn needed_items(&self, block: &BlockHeader) -> Result<Vec<DataId>, Error> {
        let epoch_manager = self.epoch_manager.as_ref();
        let me = self.me();
        let mut ids =
            receipt_proof::needed_items(epoch_manager, &self.shard_tracker, me.as_ref(), block)?;
        ids.extend(witness::needed_items(epoch_manager, &self.shard_tracker, me.as_ref(), block)?);
        Ok(ids)
    }

    /// Whether `id` is pushed to this node.
    fn is_pushed_to_me(&self, id: &DataId) -> Result<bool, Error> {
        let me = self.me();
        match id {
            DataId::ReceiptProof(id) => {
                receipt_proof::is_pushed_to(self.epoch_manager.as_ref(), me.as_ref(), id)
            }
            DataId::Witness(_) => Ok(witness::is_pushed_to(me.as_ref())),
            DataId::ContractCode(_) => Ok(false),
        }
    }

    /// Whether the item is completed as far as data distribution is concerned.
    fn is_done(&self, id: &DataId) -> bool {
        let store = self.chain_store.store();
        match id {
            DataId::ReceiptProof(id) => receipt_proof::is_done(&store, &id.source, id.to_shard),
            DataId::Witness(chunk_id) => witness::is_done(&store, self.me().as_ref(), chunk_id),
            DataId::ContractCode(_) => false,
        }
    }

    /// Whether this node may start tracking the untracked `id` of a processed block.
    fn may_still_be_tracked(&self, id: &DataId) -> Result<bool, Error> {
        match id {
            DataId::ReceiptProof(_) => Ok(receipt_proof::may_still_be_tracked()),
            DataId::Witness(chunk_id) => witness::may_still_be_tracked(
                &self.chain_store,
                self.epoch_manager.as_ref(),
                &self.shard_tracker,
                self.me().as_ref(),
                chunk_id,
            ),
            DataId::ContractCode(_) => Ok(false),
        }
    }

    /// The keys the producer `account_id` of `item` may sign its parts with.
    fn signing_keys(&self, item: &FetchItem, account_id: &AccountId) -> Vec<PublicKey> {
        self.epoch_manager
            .get_validator_signing_keys(&item.epoch_id, &item.next_epoch_id, account_id)
            .expect("a producer of a tracked item should be a validator in its block's epoch")
    }

    /// Index of the producer of the coded `item` that `sender` is, if it signed with one of its
    /// keys.
    fn producer_signed_by(
        &self,
        item: &FetchItem,
        sender: &AuthenticatedSender,
    ) -> Result<usize, SenderFault> {
        let coded = item.coded().expect("parked parts are of coded items");
        let index = coded.producer_index(sender.account_id()).ok_or(SenderFault::NotAProducer)?;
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
    fn apply_core_statements(&mut self, block: &Block) -> Result<Vec<DataId>, Error> {
        let opened = self.mark_pullable_by(block)?;
        for id in witness::certified_by(block) {
            self.mark_done(&id);
            self.orphans.take(&id);
        }
        Ok(opened)
    }

    /// Starts tracking each of `ids`, pushed to this node from `block`, that it doesn't already have
    /// or track.
    fn track_pushed(&mut self, block: &BlockHeader, ids: Vec<DataId>) -> Result<(), Error> {
        let height = block.height();
        if self.is_fork_at_or_below_final_head(block)? {
            return Ok(());
        }
        let new_items = ids
            .into_iter()
            .filter(|id| {
                !self.heights.expired(id, height) && !self.items.contains(id) && !self.is_done(id)
            })
            .map(|id| Ok((self.new_item(block, &id)?, id)))
            .collect::<Result<Vec<_>, Error>>()?;
        for (item, id) in new_items {
            self.items.insert_push(id, item);
        }
        Ok(())
    }

    /// Whether `block` is off the canonical chain at or below the final head, so it can never be
    /// applied.
    fn is_fork_at_or_below_final_head(&self, block: &BlockHeader) -> Result<bool, Error> {
        Ok(self.heights.at_or_below_final_head(block.height())
            && self.canonical_block_hash(block.height())? != Some(*block.hash()))
    }

    /// A new item for the coded `id` from `block`.
    fn new_item(&self, block: &BlockHeader, id: &DataId) -> Result<FetchItem, Error> {
        let epoch_info = self.epoch_manager.get_epoch_info(block.epoch_id())?;
        let shard_layout = self.epoch_manager.get_shard_layout(block.epoch_id())?;
        let producing_chunk = id.producing_chunk().expect("a new item from a block is coded");
        let producers = producers_in_epoch(&epoch_info, &shard_layout, producing_chunk)?;
        Ok(FetchItem::new(block.height(), *block.epoch_id(), *block.next_epoch_id(), producers))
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
                    let id = DataId::ReceiptProof(ReceiptProofId { source, to_shard });
                    if let Err(err) = self.track_missing_item(&id) {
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
            CodeNeedChange::Needed { hashes, holders } => {
                if let Err(err) = self.track_needed_code(&chunk, hashes, &holders) {
                    tracing::error!(target: "spice_data_distribution", ?err, ?chunk, "failed to track the contract code a chunk misses");
                }
            }
            CodeNeedChange::NoLongerNeeded => self.release_code(&chunk),
        }
        self.pulls.code_to_issue(now, &self.items, &mut self.delivered_items)
    }

    /// Tracks each of `hashes`, which `chunk` misses, as a pullable item, or re-aims its item at
    /// `chunk` if `chunk` is higher than its anchor, and adds `holders` and the producers bound
    /// to the decoded witness of `chunk` as its holders. Nothing for a chunk on a fork at or below
    /// the final head or below the witness kind's lowest needed height.
    fn track_needed_code(
        &mut self,
        chunk: &SpiceChunkId,
        hashes: HashSet<CodeHash>,
        holders: &HashSet<AccountId>,
    ) -> Result<(), Error> {
        let header = self.chain_store.get_block_header(&chunk.block_hash)?;
        if self.is_fork_at_or_below_final_head(&header)?
            || self.heights.expired(&DataId::Witness(chunk.clone()), header.height())
        {
            return Ok(());
        }
        let witness_producers = self.decoded_witness_producers(chunk);
        let anchor_producers = self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(header.epoch_id(), chunk.shard_id)?;
        let (height, epoch_id, next_epoch_id) =
            (header.height(), *header.epoch_id(), *header.next_epoch_id());
        for code_hash in hashes {
            let id = DataId::ContractCode(code_hash);
            match self.items.get(&id) {
                None => {
                    let item = FetchItem::new_blob(height, epoch_id, next_epoch_id, chunk.clone());
                    self.items.insert_pull_only(id.clone(), item);
                    self.items.mark_pullable(&id);
                }
                Some(item) if item.height < height => self.items.reanchor(
                    &id,
                    chunk.clone(),
                    height,
                    epoch_id,
                    next_epoch_id,
                    &anchor_producers,
                ),
                Some(_) => {}
            }
            let blob = self
                .items
                .get_mut(&id)
                .and_then(FetchItem::blob_mut)
                .expect("the code item was tracked above");
            blob.add_holders(holders.iter().chain(&witness_producers), chunk);
        }
        Ok(())
    }

    /// The producers bound to the commitment this node decoded the witness of `chunk` under.
    fn decoded_witness_producers(&self, chunk: &SpiceChunkId) -> Vec<AccountId> {
        let witness = self.items.get(&DataId::Witness(chunk.clone()));
        let Some(coded) = witness.and_then(FetchItem::coded) else {
            return Vec::new();
        };
        coded.decoded_contributors().into_iter().cloned().collect()
    }

    /// Stops fetching the contract code anchored at `chunk`.
    fn release_code(&mut self, chunk: &SpiceChunkId) {
        let Some(header) = self.chain_store.get_block_header_if_exists(&chunk.block_hash) else {
            return;
        };
        let height = header.height();
        let anchored: Vec<DataId> = self
            .items
            .pull_only_ids_in(PullOnlyLane::ContractCode, height..=height)
            .into_iter()
            .filter(|id| {
                let blob = self.items.get(id).and_then(FetchItem::blob);
                blob.is_some_and(|blob| &blob.anchor == chunk)
            })
            .collect();
        for id in anchored {
            self.remove_item(&id);
        }
    }

    /// Tracks `id`, which the chunk executor misses, unless it is tracked or done, and makes it
    /// pullable. An item pushed to this node is skipped below its kind's lowest needed height,
    /// where it expires.
    fn track_missing_item(&mut self, id: &DataId) -> Result<(), Error> {
        if self.items.contains(id) || self.is_done(id) {
            return Ok(());
        }
        let block_hash = id.block_hash().expect("the chunk executor misses receipt proofs");
        let block = self.chain_store.get_block_header(block_hash)?;
        if self.is_fork_at_or_below_final_head(&block)? {
            return Ok(());
        }
        let pushed = self.is_pushed_to_me(id)?;
        if pushed && self.heights.expired(id, block.height()) {
            return Ok(());
        }
        let source = id.producing_chunk().expect("the chunk executor misses receipt proofs");
        debug_assert!(
            !block.is_spice()
                || self.chain_store.store().exists(
                    DBCol::execution_results(),
                    &get_execution_results_key(&source.block_hash, source.shard_id),
                ),
            "the chunk executor misses only receipt proofs from certified chunks",
        );
        let item = self.new_item(&block, id)?;
        if pushed {
            self.items.insert_push(id.clone(), item);
        } else {
            self.items.insert_pull_only(id.clone(), item);
        }
        self.items.mark_pullable(id);
        Ok(())
    }

    /// Opens to pulling the items `block` makes pullable, first tracking the untracked witnesses
    /// this node may still track. Returns the witnesses it started tracking.
    fn mark_pullable_by(&mut self, block: &Block) -> Result<Vec<DataId>, Error> {
        let epoch_manager = self.epoch_manager.as_ref();
        let mut ids = receipt_proof::made_pullable_by(&self.chain_store, epoch_manager, block)?;
        let mut opened = Vec::new();
        if let Some(me) = &self.me() {
            let witnesses = witness::made_pullable_by(&self.chain_store, epoch_manager, me, block)?;
            for id in &witnesses {
                if !self.items.contains(id) && self.may_still_be_tracked(id)? {
                    let block_hash = id.block_hash().expect("a witness has a block");
                    let header = self.chain_store.get_block_header(block_hash)?;
                    self.track_pushed(&header, vec![id.clone()])?;
                    if self.items.contains(id) {
                        opened.push(id.clone());
                    }
                }
            }
            ids.extend(witnesses);
        }
        for id in ids {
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

    /// Handles a signed message of parts. Parts for a block not processed yet wait for it.
    /// Otherwise the whole message is checked before any part is inserted, so a bad message
    /// leaves the item untouched. A checked message counts as the sender's answer to its pending
    /// request. Decoded data is checked against the commitment and the id before it is returned.
    pub(crate) fn on_parts_received(
        &mut self,
        data: SpicePartialData,
    ) -> Result<PartsOutcome, SenderFault> {
        let id = DataId::from(data.id());
        match data.body() {
            SpiceDataBody::Coded { commitment, parts } => {
                if parts.is_empty() {
                    return Err(SenderFault::EmptyMessage);
                }
                if parts.len() > MAX_REQUESTED_PARTS {
                    return Err(SenderFault::TooManyParts);
                }
                if parts.iter().any(|part| part.merkle_proof.len() > MAX_MERKLE_PROOF_ITEMS) {
                    return Err(SenderFault::MerkleProofTooLong);
                }
                if commitment.encoded_length > max_encoded_length(&id) {
                    return Err(SenderFault::EncodedLengthTooLarge);
                }
            }
            SpiceDataBody::Blob { bytes } => {
                if bytes.len() as u64 > max_encoded_length(&id) {
                    return Err(SenderFault::EncodedLengthTooLarge);
                }
            }
        }
        let Some(item) = self.items.get(&id) else {
            if matches!(id, DataId::ContractCode(_)) {
                return Ok(PartsOutcome::NotWanted);
            }
            return self.handle_untracked_item(id, data);
        };
        match &item.assembly {
            Assembly::Coded(coded) => {
                let producer_index =
                    coded.producer_index(data.sender()).ok_or(SenderFault::NotAProducer)?;
                let keys = self.signing_keys(item, data.sender());
                let (_, verified) = AuthenticatedSender::verify(data, &keys)?;
                let SpiceVerifiedPartialData::Coded(verified) = verified else {
                    unreachable!("a coded id verifies only with a coded body");
                };
                self.add_parts(&id, producer_index, &verified.commitment, verified.parts)
            }
            Assembly::Blob(_) => self.receive_blob(&id, data),
        }
    }

    /// Handles a blob for the tracked contract code item `id`. Its sender must produce the chunk
    /// the message names, any chunk at or above the witness kind's lowest needed height, so an
    /// answer to a pull sent before a re-aim is still taken.
    fn receive_blob(
        &mut self,
        id: &DataId,
        data: SpicePartialData,
    ) -> Result<PartsOutcome, SenderFault> {
        let SpiceDataIdentifier::ContractCode { block_hash, shard_id, .. } = data.id() else {
            unreachable!("a contract code item is keyed by a contract code id");
        };
        let chunk = SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id };
        let Some(header) = self.chain_store.get_block_header_if_exists(&chunk.block_hash) else {
            return Ok(PartsOutcome::NotWanted);
        };
        if self.heights.expired(&DataId::Witness(chunk.clone()), header.height()) {
            return Ok(PartsOutcome::NotWanted);
        }
        let sender = data.sender().clone();
        let producers = self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(header.epoch_id(), chunk.shard_id)
            .map_err(|_| SenderFault::NotAProducer)?;
        if !producers.contains(&sender) {
            return Err(SenderFault::NotAProducer);
        }
        let keys = self
            .epoch_manager
            .get_validator_signing_keys(header.epoch_id(), header.next_epoch_id(), &sender)
            .map_err(|_| SenderFault::InvalidSignature)?;
        let (_, verified) = AuthenticatedSender::verify(data, &keys)?;
        let SpiceVerifiedPartialData::Blob(blob) = verified else {
            unreachable!("a contract code id verifies only with a blob body");
        };
        self.pulls.record_answer(id, &sender);
        let item = self.items.get_mut(id).and_then(FetchItem::blob_mut);
        let item = item.expect("receive_blob is called for a tracked blob");
        match item.insert_blob(&blob.code_hash, &sender, blob.bytes) {
            Ok(decoded) => {
                self.remove_item(id);
                Ok(PartsOutcome::Decoded(decoded))
            }
            Err(BadCodeBytes) => Err(SenderFault::BadCodeBytes),
        }
    }

    /// Adds the parts the producer at `producer_index` signed to the tracked item `id`.
    fn add_parts(
        &mut self,
        id: &DataId,
        producer_index: usize,
        commitment: &SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    ) -> Result<PartsOutcome, SenderFault> {
        let item = self.items.get_mut(id).and_then(FetchItem::coded_mut);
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
            match item.insert_part(&encoder, id, producer_index, part) {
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
            self.items.push_ids_in(heights).filter(|id| matches!(id, DataId::ReceiptProof(_)))
        });
        let expired_witnesses = witnesses.clone().into_iter().flat_map(|heights| {
            self.items.push_ids_in(heights).filter(|id| matches!(id, DataId::Witness(_)))
        });
        let mut expired: Vec<DataId> =
            expired_receipt_proofs.chain(expired_witnesses).cloned().collect();
        if let Some(heights) = witnesses {
            expired.extend(self.items.pull_only_ids_in(PullOnlyLane::ContractCode, heights));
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
            .filter(|id| matches!(id, DataId::ReceiptProof(_)))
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
                        Some(item.chunk(id).block_hash) != canonical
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
        let done: Vec<DataId> =
            self.delivered_items.keys().filter(|id| self.is_done(id)).cloned().collect();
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
