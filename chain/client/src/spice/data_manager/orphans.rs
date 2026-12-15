use super::received::ContractAccesses;
use super::{
    AtHeight, CodedId, ContractAccessesOutcome, DATA_PARTS_RATIO, MAX_MERKLE_PROOF_ITEMS,
    ParkedMessage, ParkedOutput, ParkedSenderFault, PartsOutcome, SenderFault, SpiceDataManager,
    witness,
};
use crate::spice::data_distributor_wire::Authenticated;
use crate::spice::produces_shard_in;
use bytesize::ByteSize;
use itertools::Itertools as _;
use near_chain::Error;
use near_epoch_manager::epoch_chunk_producers_for_shard;
use near_primitives::block_header::BlockHeader;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::MerklePathItem;
use near_primitives::reed_solomon::{reed_solomon_num_data_parts, reed_solomon_part_length};
use near_primitives::spice::partial_data::{SpiceDataCommitment, SpiceDataPart};
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, EpochId, ShardId, SpiceChunkId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem;

/// Bytes of parked messages a producer of a shard with `producers` producers may be charged for
/// at a time: two of its largest honest parts.
pub(super) fn sender_budget(producers: usize) -> u64 {
    let data_parts = reed_solomon_num_data_parts(producers, DATA_PARTS_RATIO);
    let part_bytes = reed_solomon_part_length(witness::MAX_ENCODED_LENGTH as usize, data_parts);
    let proof_bytes = MAX_MERKLE_PROOF_ITEMS * size_of::<MerklePathItem>();
    2 * (part_bytes + proof_bytes) as u64
}

/// The least a parked message is charged, however few bytes its parts and their proofs hold.
pub(super) const MIN_PARKED_MESSAGE_CHARGE: u64 = ByteSize::kib(32).0;

/// The least parked contract accesses are charged, however few hashes they list. Small, since
/// honest accesses list a few hashes and park next to a sender's parts. Accesses share the
/// sender's budget with its parts, so a sender whose parts fill it has its accesses refused; the
/// validator then learns the hashes from the witness.
pub(super) const MIN_PARKED_ACCESSES_CHARGE: u64 = ByteSize::kib(1).0;

/// What parking `accesses` costs their sender: the bytes of their hashes and chunk id, at least
/// `MIN_PARKED_ACCESSES_CHARGE`.
fn accesses_charge(accesses: &ContractAccesses) -> u64 {
    let hash_bytes = (accesses.hashes.len() as u64).saturating_mul(size_of::<CodeHash>() as u64);
    hash_bytes.saturating_add(size_of::<SpiceChunkId>() as u64).max(MIN_PARKED_ACCESSES_CHARGE)
}

/// Final-head heights a parked block is kept for: 4-5 minutes of blocks, enough for a node
/// restart.
pub(super) const PARKED_BLOCK_MAX_AGE: BlockHeight = 256;

/// Parts received for an untracked item.
#[derive(Debug)]
pub(super) struct ParkedParts {
    sender: AccountId,
    commitment: SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
}

impl ParkedParts {
    #[cfg(test)]
    pub(super) fn parts(&self) -> &[SpiceDataPart] {
        &self.parts
    }

    #[cfg(test)]
    pub(super) fn new(
        sender: AccountId,
        commitment: SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    ) -> Self {
        Self { sender, commitment, parts }
    }

    /// What parking the message costs its sender: the bytes its parts and their proofs hold,
    /// at least `MIN_PARKED_MESSAGE_CHARGE`.
    fn charge(&self) -> u64 {
        let bytes = self.parts.iter().fold(0u64, |bytes, part| {
            let proof_bytes = part.merkle_proof.len() * size_of::<MerklePathItem>();
            bytes.saturating_add(part.part.len() as u64).saturating_add(proof_bytes as u64)
        });
        bytes.max(MIN_PARKED_MESSAGE_CHARGE)
    }
}

/// Outcome of parking a message.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ParkOutcome {
    Parked,
    /// Already parked: every part under the same sender, item and commitment, or accesses from
    /// the same sender for the chunk; nothing changed.
    AlreadyParked,
    /// Parking it would take the sender over its cap; nothing changed.
    SenderOverCap,
}

/// Parts for untracked items and contract accesses for chunks of unknown blocks, grouped by
/// block. At most `sender_budget` per chunk producer of each shard of a parked block's possible
/// epochs: about 1.8 GiB on mainnet (100 producers, 8 shards), 2.5 GiB on testnet (20, 10),
/// twice that across two disjoint epochs.
#[derive(Default)]
pub(super) struct OrphanPool {
    blocks: HashMap<CryptoHash, ParkedBlock>,
    /// The parked blocks by the final head height at which their first message was parked.
    by_parked_at: BTreeMap<BlockHeight, HashSet<CryptoHash>>,
    /// What each sender's parked messages for each shard are charged.
    charged: HashMap<(AccountId, ShardId), u64>,
}

/// What one parked message was charged, and to which sender and shard.
struct Charge {
    key: (AccountId, ShardId),
    bytes: u64,
}

struct ParkedBlock {
    parked_at: BlockHeight,
    items: HashMap<CodedId, ParkedItem>,
    /// Contract accesses for the block's chunks, each sender's first per shard.
    accesses: HashMap<(ShardId, AccountId), (Charge, Authenticated<ContractAccesses>)>,
}

impl ParkedBlock {
    fn is_empty(&self) -> bool {
        self.items.is_empty() && self.accesses.is_empty()
    }
}

#[derive(Default)]
struct ParkedItem {
    messages: Vec<(Charge, ParkedParts)>,
    /// The ordinals parked under each sender's commitment.
    // TODO(spice-data-distribution): Drop once the network layer drops replayed messages.
    ordinals: HashMap<(AccountId, SpiceDataCommitment), HashSet<u64>>,
}

impl OrphanPool {
    /// Parks the parts of `parked` for `id` not yet parked under the same sender, item and commitment,
    /// with this node's final head at `node_final_height`, unless its sender would go over
    /// `budget`.
    pub(super) fn park(
        &mut self,
        id: CodedId,
        mut parked: ParkedParts,
        budget: u64,
        node_final_height: BlockHeight,
    ) -> ParkOutcome {
        let block_hash = *id.block_hash();
        let key = (parked.sender.clone(), parked.commitment.clone());
        let mut seen = self
            .blocks
            .get(&block_hash)
            .and_then(|block| block.items.get(&id))
            .and_then(|item| item.ordinals.get(&key))
            .cloned()
            .unwrap_or_default();
        parked.parts.retain(|part| seen.insert(part.part_ord));
        if parked.parts.is_empty() {
            return ParkOutcome::AlreadyParked;
        }
        let shard_id = id.producing_chunk().shard_id;
        let Some(charge) = self.charge(&parked.sender, shard_id, parked.charge(), budget) else {
            return ParkOutcome::SenderOverCap;
        };
        let item = self.block_mut(block_hash, node_final_height).items.entry(id).or_default();
        item.ordinals.insert(key, seen);
        item.messages.push((charge, parked));
        ParkOutcome::Parked
    }

    /// Parks `accesses`, with this node's final head at `node_final_height`, unless their sender
    /// already has accesses parked for the chunk or would go over `budget`.
    pub(super) fn park_accesses(
        &mut self,
        accesses: Authenticated<ContractAccesses>,
        budget: u64,
        node_final_height: BlockHeight,
    ) -> ParkOutcome {
        let chunk = &accesses.payload().chunk;
        let block_hash = chunk.block_hash;
        let key = (chunk.shard_id, accesses.sender().clone());
        if self.blocks.get(&block_hash).is_some_and(|block| block.accesses.contains_key(&key)) {
            return ParkOutcome::AlreadyParked;
        }
        let Some(charge) = self.charge(&key.1, key.0, accesses_charge(accesses.payload()), budget)
        else {
            return ParkOutcome::SenderOverCap;
        };
        self.block_mut(block_hash, node_final_height).accesses.insert(key, (charge, accesses));
        ParkOutcome::Parked
    }

    /// Removes the contract accesses parked for chunks of `block_hash` and refunds their senders.
    pub(super) fn take_accesses(
        &mut self,
        block_hash: &CryptoHash,
    ) -> Vec<Authenticated<ContractAccesses>> {
        let Some(block) = self.blocks.get_mut(block_hash) else {
            return Vec::new();
        };
        let parked = mem::take(&mut block.accesses);
        self.remove_if_empty(block_hash);
        parked
            .into_values()
            .map(|(charge, accesses)| {
                self.refund(charge);
                accesses
            })
            .collect()
    }

    /// The items of `block_hash` with parked messages.
    pub(super) fn parked_ids(&self, block_hash: &CryptoHash) -> Vec<CodedId> {
        self.blocks
            .get(block_hash)
            .map_or_else(Vec::new, |block| block.items.keys().cloned().collect())
    }

    /// Removes the messages parked for `id` and refunds their senders.
    pub(super) fn take(&mut self, id: &CodedId) -> Vec<ParkedParts> {
        let block_hash = id.block_hash();
        let Some(block) = self.blocks.get_mut(block_hash) else {
            return Vec::new();
        };
        let Some(item) = block.items.remove(id) else {
            return Vec::new();
        };
        self.remove_if_empty(block_hash);
        item.messages
            .into_iter()
            .map(|(charge, parked)| {
                self.refund(charge);
                parked
            })
            .collect()
    }

    /// Drops, and refunds, the blocks parked `PARKED_BLOCK_MAX_AGE` or more heights below
    /// `node_final_height`.
    pub(super) fn drop_aged(&mut self, node_final_height: BlockHeight) {
        let Some(oldest_kept) = node_final_height
            .checked_sub(PARKED_BLOCK_MAX_AGE)
            .and_then(|aged| aged.checked_add(1))
        else {
            return;
        };
        let kept = self.by_parked_at.split_off(&oldest_kept);
        for block_hash in mem::replace(&mut self.by_parked_at, kept).into_values().flatten() {
            let block = self.blocks.remove(&block_hash).expect("indexed blocks should be parked");
            for item in block.items.into_values() {
                for (charge, _) in item.messages {
                    self.refund(charge);
                }
            }
            for (charge, _) in block.accesses.into_values() {
                self.refund(charge);
            }
        }
    }

    /// Charges `sender`'s messages for `shard_id` another `bytes`, unless that takes them over
    /// `budget`.
    fn charge(
        &mut self,
        sender: &AccountId,
        shard_id: ShardId,
        bytes: u64,
        budget: u64,
    ) -> Option<Charge> {
        let key = (sender.clone(), shard_id);
        let charged = self.charged.get(&key).copied().unwrap_or(0);
        let new_charge = charged.checked_add(bytes).filter(|charged| *charged <= budget)?;
        self.charged.insert(key.clone(), new_charge);
        Some(Charge { key, bytes })
    }

    fn refund(&mut self, charge: Charge) {
        let Charge { key, bytes } = charge;
        let charged = self.charged.get_mut(&key).expect("a parked sender should be charged");
        *charged -= bytes;
        if *charged == 0 {
            self.charged.remove(&key);
        }
    }

    /// The parked block `block_hash`, created with this node's final head at
    /// `node_final_height` if it has nothing parked.
    fn block_mut(
        &mut self,
        block_hash: CryptoHash,
        node_final_height: BlockHeight,
    ) -> &mut ParkedBlock {
        self.blocks.entry(block_hash).or_insert_with(|| {
            self.by_parked_at.entry(node_final_height).or_default().insert(block_hash);
            ParkedBlock {
                parked_at: node_final_height,
                items: HashMap::new(),
                accesses: HashMap::new(),
            }
        })
    }

    /// Forgets the block `block_hash` once nothing is parked for it.
    fn remove_if_empty(&mut self, block_hash: &CryptoHash) {
        let Some(block) = self.blocks.get(block_hash) else {
            return;
        };
        if !block.is_empty() {
            return;
        }
        let parked_at = block.parked_at;
        self.blocks.remove(block_hash);
        if let Some(hashes) = self.by_parked_at.get_mut(&parked_at) {
            hashes.remove(block_hash);
            if hashes.is_empty() {
                self.by_parked_at.remove(&parked_at);
            }
        }
    }
}

impl SpiceDataManager {
    /// Records the block as processed and settles what was parked for it: hands over the contract
    /// accesses for its chunks, hands the parts for its items to the tracked items, keeps those of
    /// the items this node may still track and drops the rest.
    pub(super) fn release_parked(&mut self, block: &BlockHeader) -> Result<ParkedOutput, Error> {
        self.processed_blocks.insert(*block.hash(), block.height());
        let (producer_accesses, sender_faults) = self.hand_over_parked_accesses(block)?;
        let mut handed_over =
            ParkedOutput { decoded: Vec::new(), producer_accesses, sender_faults };
        for id in self.orphans.parked_ids(block.hash()) {
            if self.items.contains(&id) {
                handed_over.extend(self.hand_over_parked(&id));
            } else if !self.may_still_be_tracked(&id)? {
                self.orphans.take(&id);
            }
            // Kept parts are checked again only when their chunk is certified, so a dead fork's
            // parts hold their sender's budget until the age limit; the budget bounds that, and
            // re-checking every parked item at each trigger would cost a scan per block.
        }
        Ok(handed_over)
    }

    /// Feeds the parts parked for the tracked item `id` to it. Returns the data decoded, one entry
    /// per decoded commitment, and the faults of the parts' senders.
    pub(super) fn hand_over_parked(&mut self, id: &CodedId) -> ParkedOutput {
        let mut handed_over = ParkedOutput::default();
        for ParkedParts { sender, commitment, parts, .. } in self.orphans.take(id) {
            let item =
                self.items.coded(id).expect("parked parts are handed only to a tracked item");
            let producer_index = item.producer_index(&sender).ok_or(SenderFault::NotAProducer);
            let result =
                producer_index.and_then(|index| self.add_parts(id, index, &commitment, parts));
            match result {
                Ok(PartsOutcome::Decoded(data)) => handed_over.decoded.push(data),
                Ok(
                    PartsOutcome::Collecting
                    | PartsOutcome::AlreadySettled
                    | PartsOutcome::NotWanted,
                ) => {}
                Err(fault) => handed_over.sender_faults.push(ParkedSenderFault {
                    message: ParkedMessage::Parts(id.clone()),
                    sender,
                    fault,
                }),
            }
        }
        handed_over
    }

    /// The contract accesses parked for chunks of the block `header`: those of the chunk's
    /// producers not yet recorded as holders of its chunk's code, each recorded as one, and the
    /// faults of the other senders.
    fn hand_over_parked_accesses(
        &mut self,
        header: &BlockHeader,
    ) -> Result<(Vec<Authenticated<ContractAccesses>>, Vec<ParkedSenderFault>), Error> {
        let mut producer_accesses = Vec::new();
        let mut sender_faults = Vec::new();
        for accesses in self.orphans.take_accesses(header.hash()) {
            let chunk = &accesses.payload().chunk;
            let sender = accesses.sender();
            if !produces_shard_in(
                self.epoch_manager.as_ref(),
                header.epoch_id(),
                chunk.shard_id,
                sender,
            )? {
                sender_faults.push(ParkedSenderFault {
                    message: ParkedMessage::ContractAccesses(chunk.clone()),
                    sender: sender.clone(),
                    fault: SenderFault::NotAProducer,
                });
                continue;
            }
            let chunk_at_height = AtHeight::of_chunk(header, chunk.shard_id);
            if self.items.add_code_holder(&self.heights, &chunk_at_height, sender.clone()) {
                producer_accesses.push(accesses);
            }
        }
        Ok((producer_accesses, sender_faults))
    }

    /// Parks contract accesses for a chunk of a block not known yet, if their sender produces the
    /// chunk's shard in an epoch of the header head, is within its parking budget, and has no
    /// accesses parked for the chunk already.
    pub(super) fn park_contract_accesses(
        &mut self,
        accesses: Authenticated<ContractAccesses>,
    ) -> ContractAccessesOutcome {
        let shard_id = accesses.payload().chunk.shard_id;
        let header_head = self.chain_store.header_head().expect("header head should be stored");
        let block_epochs = [header_head.epoch_id, header_head.next_epoch_id];
        let budget = match self.parking_budget(shard_id, accesses.sender(), &block_epochs) {
            Ok(budget) => budget,
            Err(err) => {
                tracing::debug!(target: "spice_data_distribution", ?err, "epoch data of the header head is unreadable; dropping contract accesses");
                return ContractAccessesOutcome::NotWanted;
            }
        };
        // Without the header the block's epoch is a guess, so a miss is no proof of a fault.
        let Some(budget) = budget else {
            return ContractAccessesOutcome::NotWanted;
        };
        let final_height = match self.chain_store.final_head() {
            Ok(final_head) => final_head.height,
            Err(err) => {
                tracing::error!(target: "spice_data_distribution", ?err, "failed to read the final head");
                return ContractAccessesOutcome::NotWanted;
            }
        };
        match self.orphans.park_accesses(accesses, budget, final_height) {
            ParkOutcome::Parked => ContractAccessesOutcome::Parked,
            ParkOutcome::AlreadyParked | ParkOutcome::SenderOverCap => {
                ContractAccessesOutcome::NotWanted
            }
        }
    }

    /// Parks parts `sender` sent for an untracked item: of a block not processed yet, or of a
    /// processed block while this node may still track the item.
    pub(super) fn handle_untracked_item(
        &mut self,
        id: CodedId,
        sender: AccountId,
        commitment: SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    ) -> Result<PartsOutcome, SenderFault> {
        if self.processed_blocks.contains_key(id.block_hash()) {
            match self.may_still_be_tracked(&id) {
                Ok(true) => {}
                Ok(false) => return Ok(PartsOutcome::NotWanted),
                Err(err) => {
                    tracing::error!(target: "spice_data_distribution", ?err, ?id, "failed to check whether an item may still be tracked");
                    return Ok(PartsOutcome::NotWanted);
                }
            }
        }
        let (header, at_height) = self.block_header_of(id.clone()).unzip();
        if at_height.is_some_and(|id| self.heights.expired(&id)) {
            return Ok(PartsOutcome::NotWanted);
        }
        let block_epochs = match &header {
            Some(header) => vec![*header.epoch_id()],
            None => {
                let header_head =
                    self.chain_store.header_head().expect("header head should be stored");
                vec![header_head.epoch_id, header_head.next_epoch_id]
            }
        };
        let budget = match self.parking_budget(
            id.producing_chunk().shard_id,
            &sender,
            &block_epochs,
        ) {
            Ok(budget) => budget,
            // The block's epoch data may not be stored yet, as during epoch sync, or at all.
            Err(err) => {
                tracing::debug!(target: "spice_data_distribution", ?err, block_hash = %id.block_hash(), "epoch data of a block is unreadable; dropping its parts");
                return Ok(PartsOutcome::NotWanted);
            }
        };
        let Some(budget) = budget else {
            // Without the header the block's epoch is a guess, so a miss is no proof of a fault.
            return match header {
                Some(_) => Err(SenderFault::NotAProducer),
                None => Ok(PartsOutcome::NotWanted),
            };
        };
        // A block off the canonical chain at or below the final head is never processed.
        if header
            .as_ref()
            .is_some_and(|header| self.is_fork_at_or_below_final_head(header).unwrap_or(true))
        {
            return Ok(PartsOutcome::NotWanted);
        }
        let final_height = match self.chain_store.final_head() {
            Ok(final_head) => final_head.height,
            Err(err) => {
                tracing::error!(target: "spice_data_distribution", ?err, "failed to read the final head");
                return Ok(PartsOutcome::NotWanted);
            }
        };
        let parked = ParkedParts { sender, commitment, parts };
        match self.orphans.park(id, parked, budget, final_height) {
            ParkOutcome::Parked | ParkOutcome::AlreadyParked => Ok(PartsOutcome::Collecting),
            ParkOutcome::SenderOverCap => Ok(PartsOutcome::NotWanted),
        }
    }

    /// The bytes `sender` may park for `shard_id` if it produces the shard in one of
    /// `block_epochs`; `None` if it produces it in none. An epoch whose layout lacks the shard adds
    /// nothing.
    fn parking_budget(
        &self,
        shard_id: ShardId,
        sender: &AccountId,
        block_epochs: &[EpochId],
    ) -> Result<Option<u64>, Error> {
        let mut budget = None;
        for epoch_id in block_epochs {
            let shard_layout = self.epoch_manager.get_shard_layout(epoch_id)?;
            if !shard_layout.shard_ids().contains(&shard_id) {
                continue;
            }
            let epoch_info = self.epoch_manager.get_epoch_info(epoch_id)?;
            let producers = epoch_chunk_producers_for_shard(&epoch_info, &shard_layout, shard_id)?;
            if producers.contains(sender) {
                budget = budget.max(Some(sender_budget(producers.len())));
            }
        }
        Ok(budget)
    }
}
