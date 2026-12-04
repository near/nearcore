use super::{CodedId, DataId, Decoded, RequestedId};
use borsh::{BorshDeserialize, BorshSerialize};
use near_primitives::hash::hash;
use near_primitives::merkle::{MerklePath, verify_path_with_index};
use near_primitives::reed_solomon::{
    InsertPartResult, ReedSolomonEncoder, ReedSolomonEncoderDeserialize,
    ReedSolomonEncoderSerialize, ReedSolomonPartsTracker, reed_solomon_part_length,
};
use near_primitives::sharding::ReceiptProof;
use near_primitives::spice::partial_data::SpiceDataCommitment;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::stateless_validation::contract_distribution::{CodeBytes, CodeHash};
use near_primitives::types::{AccountId, BlockHeight, EpochId, SpiceChunkId};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, BorshSerialize, BorshDeserialize)]
pub(crate) enum SpiceData {
    ReceiptProof(ReceiptProof),
    StateWitness(Box<SpiceChunkStateWitness>),
}

impl ReedSolomonEncoderSerialize for SpiceData {}

impl ReedSolomonEncoderDeserialize for SpiceData {}

#[derive(Debug)]
pub(super) struct ItemProducer {
    pub(super) account_id: AccountId,
    /// The commitment of its first verified part; parts under any other are refused.
    pub(super) commitment: Option<SpiceDataCommitment>,
}

/// An item produced by others and fetched by us. Its id is part of it, and the item maps key
/// items by that id, so an id and its item are always of the same kind.
pub(crate) enum FetchItem {
    Coded(CodedItem),
    Code(CodeItem),
}

/// A witness or a receipt proof, collected from erasure-coded parts, one ordinal per producer.
pub(crate) struct CodedItem {
    pub(super) id: CodedId,
    /// Height of the item's block.
    pub(super) height: BlockHeight,
    /// Epoch of the item's block.
    pub(super) epoch_id: EpochId,
    /// Epoch after that block's. Producers may sign with their keys in either.
    pub(super) next_epoch_id: EpochId,
    /// The item's producers, in the parts' encoding order.
    pub(super) producers: Vec<ItemProducer>,
    state: FetchState,
}

enum FetchState {
    /// Each commitment seen, with its state.
    Fetching(HashMap<SpiceDataCommitment, CommitmentState>),
    /// The consumer has the item; parts are no longer taken.
    Done,
}

impl FetchState {
    /// The commitments that decoded; none once done.
    fn decoded_commitments(&self) -> impl Iterator<Item = &SpiceDataCommitment> {
        let commitments = match self {
            FetchState::Fetching(commitments) => Some(commitments),
            FetchState::Done => None,
        };
        commitments.into_iter().flatten().filter_map(|(commitment, state)| {
            matches!(state, CommitmentState::Decoded).then_some(commitment)
        })
    }
}

#[derive(Debug)]
pub(super) enum CommitmentState {
    /// Collecting parts toward a decode.
    Tracking(CodedTracker),
    /// Decoded to the item's data. Nothing more can arrive under it.
    Decoded,
    /// Decoded to garbage. Nothing more can arrive under it.
    Garbage,
}

/// A chunk a holder is known to have executed, with its block's height.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExecutedChunk {
    pub(super) height: BlockHeight,
    pub(super) chunk: SpiceChunkId,
}

/// Contract code, fetched whole from a holder.
pub(crate) struct CodeItem {
    pub(super) code_hash: CodeHash,
    /// Height of the anchor's block. Only moves up.
    pub(super) height: BlockHeight,
    /// The chunk the item belongs to: the highest chunk known to need the code.
    pub(super) anchor: SpiceChunkId,
    /// Producers shown to have the code by signed contract accesses or a decoded witness, each
    /// with the highest such chunk.
    pub(super) holders: HashMap<AccountId, ExecutedChunk>,
    /// Senders of bytes that do not hash to the item's code hash; not asked again by this item.
    bad_senders: HashSet<AccountId>,
}

impl FetchItem {
    pub(super) fn id(&self) -> DataId {
        match self {
            FetchItem::Coded(item) => DataId::Coded(item.id.clone()),
            FetchItem::Code(item) => DataId::ContractCode(item.code_hash.clone()),
        }
    }

    /// Height of the item's block; for contract code, of its anchor's block.
    pub(super) fn height(&self) -> BlockHeight {
        match self {
            FetchItem::Coded(item) => item.height,
            FetchItem::Code(item) => item.height,
        }
    }

    /// The chunk the item belongs to: a coded item's producing chunk, or a code item's anchor.
    pub(super) fn chunk(&self) -> &SpiceChunkId {
        match self {
            FetchItem::Coded(item) => item.id.producing_chunk(),
            FetchItem::Code(item) => &item.anchor,
        }
    }

    /// Drops the commitments; later parts are answered with `AlreadySettled`. A code item is never
    /// done: it is removed on delivery.
    pub(super) fn mark_done(&mut self) {
        if let FetchItem::Coded(item) = self {
            item.mark_done();
        }
    }

    pub(super) fn is_done(&self) -> bool {
        matches!(self, FetchItem::Coded(item) if item.is_done())
    }

    /// Each source pool with the ordinals to ask it for: for a coded item, the producers bound to
    /// each commitment still collecting parts, with its missing ordinals; for a code item, the
    /// holders not known to send bad bytes, with `{0}`, while any is known.
    pub(super) fn pools(&self) -> Vec<(Vec<&AccountId>, Vec<u64>)> {
        match self {
            FetchItem::Coded(item) => item
                .live_pools()
                .map(|(pool, tracker)| (pool, tracker.missing_ordinals()))
                .collect(),
            FetchItem::Code(item) => {
                let pool: Vec<&AccountId> = item.sources().collect();
                if pool.is_empty() { Vec::new() } else { vec![(pool, vec![0])] }
            }
        }
    }

    /// Producers not bound to any commitment, each with its own ordinal. None for a code item,
    /// whose sources own no part of their own.
    pub(super) fn unbound_producers(&self) -> Vec<(u64, &AccountId)> {
        match self {
            FetchItem::Coded(item) => item.unbound_producers().collect(),
            FetchItem::Code(_) => Vec::new(),
        }
    }

    /// What a request for the item to `target` asks for: for a code item, the code at the chunk
    /// `target` is known to have executed.
    pub(super) fn requested_id(&self, target: &AccountId) -> RequestedId {
        match self {
            FetchItem::Coded(item) => RequestedId::Coded(item.id.clone()),
            FetchItem::Code(item) => {
                let executed = item.holders.get(target).expect("code is pulled from its holders");
                RequestedId::ContractCode {
                    code_hash: item.code_hash.clone(),
                    chunk: executed.chunk.clone(),
                }
            }
        }
    }
}

impl CodedItem {
    pub(crate) fn new(
        id: CodedId,
        height: BlockHeight,
        epoch_id: EpochId,
        next_epoch_id: EpochId,
        producers: Vec<AccountId>,
    ) -> Self {
        let producers = producers
            .into_iter()
            .map(|account_id| ItemProducer { account_id, commitment: None })
            .collect();
        Self {
            id,
            height,
            epoch_id,
            next_epoch_id,
            producers,
            state: FetchState::Fetching(HashMap::new()),
        }
    }

    pub(super) fn mark_done(&mut self) {
        self.state = FetchState::Done;
    }

    fn is_done(&self) -> bool {
        matches!(self.state, FetchState::Done)
    }

    /// The producers bound to any commitment that decoded.
    pub(super) fn decoded_contributors(&self) -> HashSet<&AccountId> {
        self.state
            .decoded_commitments()
            .flat_map(|commitment| self.contributors(commitment))
            .collect()
    }

    /// Each commitment seen, with its state; `None` once the item is done.
    pub(super) fn commitments(&self) -> Option<&HashMap<SpiceDataCommitment, CommitmentState>> {
        match &self.state {
            FetchState::Fetching(commitments) => Some(commitments),
            FetchState::Done => None,
        }
    }

    /// Each commitment still collecting parts, with the producers bound to it and its tracker.
    pub(super) fn live_pools(&self) -> impl Iterator<Item = (Vec<&AccountId>, &CodedTracker)> {
        self.commitments().into_iter().flatten().filter_map(|(commitment, state)| match state {
            CommitmentState::Tracking(tracker) => {
                Some((self.contributors(commitment).into_iter().collect(), tracker))
            }
            CommitmentState::Decoded | CommitmentState::Garbage => None,
        })
    }

    /// Producers not bound to any commitment, each with its own ordinal.
    pub(super) fn unbound_producers(&self) -> impl Iterator<Item = (u64, &AccountId)> {
        self.producers
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.commitment.is_none())
            .map(|(ordinal, slot)| (ordinal as u64, &slot.account_id))
    }

    /// Senders contributed to `commitment`.
    pub(super) fn contributors(&self, commitment: &SpiceDataCommitment) -> HashSet<&AccountId> {
        self.producers
            .iter()
            .filter(|slot| slot.commitment.as_ref() == Some(commitment))
            .map(|slot| &slot.account_id)
            .collect()
    }

    /// Index of the producer with `account_id`; `None` if it is not a producer of the item.
    pub(super) fn producer_index(&self, account_id: &AccountId) -> Option<usize> {
        self.producers.iter().position(|slot| &slot.account_id == account_id)
    }

    /// Inserts a verified part sent by the producer at `producer_index`, under its commitment.
    /// Any claim binds the producer to the commitment; a claim of the wrong width or part length
    /// settles the commitment as garbage. A decoding insert settles it in the same call. A done
    /// item takes no part and binds no producer.
    pub(crate) fn insert_part(
        &mut self,
        encoder: &Arc<ReedSolomonEncoder>,
        producer_index: usize,
        verified: VerifiedCodedPart,
    ) -> PartInsertResult {
        let VerifiedCodedPart { commitment, total_parts, ordinal, part } = verified;
        let id = &self.id;
        let FetchState::Fetching(commitments) = &mut self.state else {
            return PartInsertResult::AlreadySettled;
        };
        let bound = &mut self.producers[producer_index].commitment;
        if bound.as_ref().is_some_and(|bound| bound != &commitment) {
            return PartInsertResult::ConflictingCommitment;
        }
        *bound = Some(commitment.clone());

        if matches!(
            commitments.get(&commitment),
            Some(CommitmentState::Decoded | CommitmentState::Garbage)
        ) {
            return PartInsertResult::AlreadySettled;
        }
        let encoded_length =
            usize::try_from(commitment.encoded_length).expect("encoded length should fit in usize");
        // equal widths plus a verified proof imply the ordinal is in range
        let result = if total_parts != encoder.total_parts() {
            PartInsertResult::Garbage(AssembledDataError::WrongTotalParts)
        } else if part.len() != reed_solomon_part_length(encoded_length, encoder.data_parts()) {
            PartInsertResult::Garbage(AssembledDataError::WrongPartLength)
        } else {
            let state = commitments.entry(commitment.clone()).or_insert_with(|| {
                CommitmentState::Tracking(CodedTracker::new(encoder.clone(), encoded_length))
            });
            let CommitmentState::Tracking(tracker) = state else {
                unreachable!("a settled commitment was returned above");
            };
            tracker.insert_part(id, &commitment, ordinal, part)
        };
        match &result {
            PartInsertResult::Decoded(_) => {
                commitments.insert(commitment.clone(), CommitmentState::Decoded);
            }
            PartInsertResult::Garbage(_) => {
                commitments.insert(commitment.clone(), CommitmentState::Garbage);
            }
            PartInsertResult::Accepted
            | PartInsertResult::Duplicate
            | PartInsertResult::AlreadySettled
            | PartInsertResult::ConflictingCommitment => {}
        }
        if let PartInsertResult::Garbage(error) = &result {
            let contributors = self.contributors(&commitment);
            tracing::debug!(target: "spice_data_distribution", ?id, ?error, ?contributors, "commitment settled as garbage");
        }
        result
    }
}

impl CodeItem {
    /// A code item anchored at `anchor`, whose block is at `height`.
    pub(super) fn new(code_hash: CodeHash, height: BlockHeight, anchor: SpiceChunkId) -> Self {
        Self { code_hash, height, anchor, holders: HashMap::new(), bad_senders: HashSet::new() }
    }

    /// Moves the anchor up to `needing`, at a height above the current one.
    pub(super) fn move_anchor_up(&mut self, needing: &ExecutedChunk) {
        debug_assert!(self.height < needing.height, "the anchor only moves up");
        self.height = needing.height;
        self.anchor = needing.chunk.clone();
    }

    /// The holders not known to send bad bytes.
    fn sources(&self) -> impl Iterator<Item = &AccountId> {
        self.holders.keys().filter(|holder| !self.bad_senders.contains(*holder))
    }

    /// Adds `holders`, each known to have executed `executed`. An existing holder moves to
    /// `executed` only when it is higher, so a holder's chunk never moves down.
    pub(super) fn add_holders<'a>(
        &mut self,
        holders: impl IntoIterator<Item = &'a AccountId>,
        executed: &ExecutedChunk,
    ) {
        for holder in holders {
            match self.holders.get_mut(holder) {
                Some(known) if known.height < executed.height => *known = executed.clone(),
                Some(_) => {}
                None => {
                    self.holders.insert(holder.clone(), executed.clone());
                }
            }
        }
    }

    /// Forgets the holders whose known chunk is below `height`: producers drop a chunk's contract
    /// accesses once it is certified, so they no longer serve the code for it.
    pub(super) fn forget_holders_below(&mut self, height: BlockHeight) {
        self.holders.retain(|_, executed| executed.height >= height);
    }

    /// Delivers `bytes` as the item's code if they hash to its code hash. Otherwise records
    /// `sender` as a sender of bad bytes and leaves the item otherwise untouched.
    pub(super) fn insert_blob(
        &mut self,
        sender: &AccountId,
        bytes: Box<[u8]>,
    ) -> Result<Decoded, BadCodeBytes> {
        if hash(&bytes) != self.code_hash.0 {
            self.bad_senders.insert(sender.clone());
            return Err(BadCodeBytes);
        }
        Ok(Decoded::ContractCode(self.code_hash.clone(), CodeBytes(bytes.into())))
    }

    #[cfg(test)]
    pub(super) fn bad_senders(&self) -> &HashSet<AccountId> {
        &self.bad_senders
    }
}

/// The bytes do not hash to the code hash they were sent for.
#[derive(Debug)]
pub(super) struct BadCodeBytes;

/// A coded part whose merkle proof was verified against its commitment's root;
/// [`Self::verify`] is the only way to construct one.
#[derive(Debug)]
pub(crate) struct VerifiedCodedPart {
    commitment: SpiceDataCommitment,
    /// Leaf count of the tree the proof was verified against.
    total_parts: usize,
    ordinal: usize,
    part: Box<[u8]>,
}

impl VerifiedCodedPart {
    pub(crate) fn verify(
        commitment: &SpiceDataCommitment,
        total_parts: usize,
        ordinal: u64,
        part: Box<[u8]>,
        merkle_proof: &MerklePath,
    ) -> Option<Self> {
        if !verify_path_with_index(
            commitment.root,
            merkle_proof,
            &part,
            ordinal,
            total_parts as u64,
        ) {
            return None;
        }
        // the index check above bounds the ordinal by `total_parts`, a usize
        let ordinal = usize::try_from(ordinal).expect("verified ordinal fits in usize");
        Some(Self { commitment: commitment.clone(), total_parts, ordinal, part })
    }
}

/// Accumulates parts toward decoding under one claimed commitment.
pub(crate) struct CodedTracker {
    parts: ReedSolomonPartsTracker<SpiceData>,
}

impl fmt::Debug for CodedTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodedTracker")
            .field("parts_present", &self.parts.data_parts_present())
            .field("parts_required", &self.parts.data_parts_required())
            .field("encoded_length", &self.parts.encoded_length())
            .finish()
    }
}

impl CodedTracker {
    fn new(encoder: Arc<ReedSolomonEncoder>, encoded_length: usize) -> Self {
        Self { parts: ReedSolomonPartsTracker::new(encoder, encoded_length) }
    }

    /// Ordinals not held yet.
    pub(super) fn missing_ordinals(&self) -> Vec<u64> {
        (0..self.parts.total_parts())
            .filter(|ordinal| !self.parts.has_part(*ordinal))
            .map(|ordinal| ordinal as u64)
            .collect()
    }

    /// Inserts a part; the decoding insert checks the data against `commitment`'s hash
    /// and `id`.
    fn insert_part(
        &mut self,
        id: &CodedId,
        commitment: &SpiceDataCommitment,
        ordinal: usize,
        part: Box<[u8]>,
    ) -> PartInsertResult {
        match self.parts.insert_part(ordinal, part, None) {
            InsertPartResult::Accepted => PartInsertResult::Accepted,
            InsertPartResult::PartAlreadyAvailable => PartInsertResult::Duplicate,
            InsertPartResult::InvalidPartOrd => {
                unreachable!("verified ordinal is below the tracker's part count")
            }
            InsertPartResult::Decoded(result) => {
                let checked =
                    result.map_err(|_| AssembledDataError::Undecodable).and_then(|data| {
                        if hash(&borsh::to_vec(&data).unwrap()) != commitment.hash {
                            return Err(AssembledDataError::HashMismatch);
                        }
                        id.verify_data(data)
                    });
                match checked {
                    Ok(data) => PartInsertResult::Decoded(data),
                    Err(error) => PartInsertResult::Garbage(error),
                }
            }
        }
    }
}

#[must_use = "a Decoded carries the delivered data"]
#[derive(Debug)]
pub(crate) enum PartInsertResult {
    Accepted,
    Duplicate,
    /// The commitment was already settled, to data or to garbage; the part was not needed.
    AlreadySettled,
    /// The commitment decoded to this data, which matches the committed hash and the id.
    Decoded(Decoded),
    /// The commitment settled without data.
    Garbage(AssembledDataError),
    /// The sender already sent parts under another commitment. Part ignored.
    ConflictingCommitment,
}

/// Why a commitment settled without data
#[derive(Debug, thiserror::Error)]
pub(crate) enum AssembledDataError {
    #[error("part was verified against a different total parts count")]
    WrongTotalParts,
    #[error("part length does not match the commitment's encoded length")]
    WrongPartLength,
    #[error("decoding assembled data failed")]
    Undecodable,
    #[error("decoded data does not match the committed hash")]
    HashMismatch,
    #[error("decoded data doesn't match id")]
    IdAndDataMismatch,
    #[error("decoded receipt proof to_shard_id is invalid")]
    InvalidToShardId,
    #[error("decoded receipt proof from_shard_id is invalid")]
    InvalidFromShardId,
    #[error("decoded witness is of another chunk")]
    InvalidWitnessChunkId,
}
