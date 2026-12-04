use super::sender::AuthenticatedSender;
use super::{
    DATA_PARTS_RATIO, DataId, Decoded, MAX_MERKLE_PROOF_ITEMS, PartsOutcome, SenderFault,
    SpiceDataManager, producers_in_epoch, witness,
};
use bytesize::ByteSize;
use itertools::Itertools as _;
use near_chain::Error;
use near_crypto::PublicKey;
use near_primitives::block_header::BlockHeader;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::MerklePathItem;
use near_primitives::reed_solomon::{reed_solomon_num_data_parts, reed_solomon_part_length};
use near_primitives::spice::partial_data::{
    SpiceDataCommitment, SpiceDataPart, SpicePartialData, SpiceVerifiedCodedData,
    SpiceVerifiedPartialData,
};
use near_primitives::types::{AccountId, BlockHeight, EpochId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem;

/// Bytes of parked messages a producer of an item with `producers` producers may be charged for
/// at a time: two of its largest honest parts.
pub(super) fn sender_budget(producers: usize) -> u64 {
    let data_parts = reed_solomon_num_data_parts(producers, DATA_PARTS_RATIO);
    let part_bytes = reed_solomon_part_length(witness::MAX_ENCODED_LENGTH as usize, data_parts);
    let proof_bytes = MAX_MERKLE_PROOF_ITEMS * size_of::<MerklePathItem>();
    2 * (part_bytes + proof_bytes) as u64
}

/// The least a parked message is charged, however few bytes its parts and their proofs hold.
pub(super) const PARKED_MESSAGE_CHARGE: u64 = ByteSize::kib(32).0;

/// Final-head heights a parked block is kept for: 4-5 minutes of blocks, enough for a node
/// restart.
pub(super) const PARKED_BLOCK_MAX_AGE: BlockHeight = 256;

/// Parts received for an untracked item.
#[derive(Debug)]
pub(super) struct ParkedParts {
    sender: AuthenticatedSender,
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
        sender: AuthenticatedSender,
        commitment: SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    ) -> Self {
        Self { sender, commitment, parts }
    }

    /// What parking the message costs its sender: the bytes its parts and their proofs hold,
    /// at least `PARKED_MESSAGE_CHARGE`.
    fn charge(&self) -> u64 {
        let bytes = self.parts.iter().fold(0u64, |bytes, part| {
            let proof_bytes = part.merkle_proof.len() * size_of::<MerklePathItem>();
            bytes.saturating_add(part.part.len() as u64).saturating_add(proof_bytes as u64)
        });
        bytes.max(PARKED_MESSAGE_CHARGE)
    }
}

/// The keys a producer of a parked item may sign it with, and the bytes it may park.
struct ParkingRights {
    keys: Vec<PublicKey>,
    budget: u64,
}

/// Outcome of parking a message.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ParkOutcome {
    Parked,
    /// Every part is already parked under the same sender, item and commitment; nothing changed.
    AlreadyParked,
    /// Parking it would take the sender over its cap; nothing changed.
    SenderOverCap,
}

/// Messages for untracked items, grouped by block.
/// At most `sender_budget` per chunk producer of a parked block's possible epochs: about
/// 1.8 GiB on mainnet (100 producers, 8 shards), 2.5 GiB on testnet (20, 10), twice that across
/// two disjoint epochs.
#[derive(Default)]
pub(super) struct OrphanPool {
    blocks: HashMap<CryptoHash, ParkedBlock>,
    /// The parked blocks by the final head height at which their first message was parked.
    by_parked_at: BTreeMap<BlockHeight, HashSet<CryptoHash>>,
    charged: HashMap<AccountId, u64>,
}

struct ParkedBlock {
    parked_at: BlockHeight,
    items: HashMap<DataId, ParkedItem>,
}

#[derive(Default)]
struct ParkedItem {
    messages: Vec<ParkedParts>,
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
        id: DataId,
        mut parked: ParkedParts,
        budget: u64,
        node_final_height: BlockHeight,
    ) -> ParkOutcome {
        let block_hash = *id.block_hash().expect("only coded data is parked");
        let key = (parked.sender.account_id().clone(), parked.commitment.clone());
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
        let charged = self.charged.get(parked.sender.account_id()).copied().unwrap_or(0);
        let Some(new_charge) =
            charged.checked_add(parked.charge()).filter(|charge| *charge <= budget)
        else {
            return ParkOutcome::SenderOverCap;
        };
        self.charged.insert(parked.sender.account_id().clone(), new_charge);
        let block = self.blocks.entry(block_hash).or_insert_with(|| {
            self.by_parked_at.entry(node_final_height).or_default().insert(block_hash);
            ParkedBlock { parked_at: node_final_height, items: HashMap::new() }
        });
        let item = block.items.entry(id).or_default();
        item.ordinals.insert(key, seen);
        item.messages.push(parked);
        ParkOutcome::Parked
    }

    /// The items of `block_hash` with parked messages.
    pub(super) fn parked_ids(&self, block_hash: &CryptoHash) -> Vec<DataId> {
        self.blocks
            .get(block_hash)
            .map_or_else(Vec::new, |block| block.items.keys().cloned().collect())
    }

    /// Removes the messages parked for `id` and refunds their senders.
    pub(super) fn take(&mut self, id: &DataId) -> Vec<ParkedParts> {
        let block_hash = id.block_hash().expect("only coded data is parked");
        let Some(block) = self.blocks.get_mut(block_hash) else {
            return Vec::new();
        };
        let Some(item) = block.items.remove(id) else {
            return Vec::new();
        };
        if block.items.is_empty() {
            let parked_at = block.parked_at;
            self.blocks.remove(block_hash);
            if let Some(hashes) = self.by_parked_at.get_mut(&parked_at) {
                hashes.remove(block_hash);
                if hashes.is_empty() {
                    self.by_parked_at.remove(&parked_at);
                }
            }
        }
        for parked in &item.messages {
            self.refund(parked);
        }
        item.messages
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
            for parked in block.items.values().flat_map(|item| &item.messages) {
                self.refund(parked);
            }
        }
    }

    fn refund(&mut self, parked: &ParkedParts) {
        let account_id = parked.sender.account_id();
        let charged = self.charged.get_mut(account_id).expect("a parked sender should be charged");
        *charged -= parked.charge();
        if *charged == 0 {
            self.charged.remove(account_id);
        }
    }
}

impl SpiceDataManager {
    /// Records the block as processed and settles the parts parked for its items: hands them to
    /// the tracked items, keeps those of the items this node may still track and drops the rest.
    /// Returns the data decoded.
    pub(super) fn release_parked(&mut self, block: &BlockHeader) -> Result<Vec<Decoded>, Error> {
        self.processed_blocks.insert(*block.hash(), block.height());
        let mut decoded = Vec::new();
        for id in self.orphans.parked_ids(block.hash()) {
            if self.items.contains(&id) {
                decoded.extend(self.hand_over_parked(&id));
            } else if !self.may_still_be_tracked(&id)? {
                self.orphans.take(&id);
            }
            // Kept parts are checked again only when their chunk is certified, so a dead fork's
            // parts hold their sender's budget until the age limit; the budget bounds that, and
            // re-checking every parked item at each trigger would cost a scan per block.
        }
        Ok(decoded)
    }

    /// Feeds the parts parked for the tracked item `id` to it. Returns the data decoded, one entry
    /// per decoded commitment.
    pub(super) fn hand_over_parked(&mut self, id: &DataId) -> Vec<Decoded> {
        let mut decoded = Vec::new();
        for ParkedParts { sender, commitment, parts, .. } in self.orphans.take(id) {
            let item = self.items.get(id).expect("parked parts are handed only to a tracked item");
            let producer_index = self.producer_signed_by(item, &sender);
            let result =
                producer_index.and_then(|index| self.add_parts(id, index, &commitment, parts));
            match result {
                Ok(PartsOutcome::Decoded(data)) => decoded.push(data),
                Ok(
                    PartsOutcome::Collecting
                    | PartsOutcome::AlreadySettled
                    | PartsOutcome::NotWanted,
                ) => {}
                Err(fault) => {
                    tracing::debug!(target: "spice_data_distribution", ?fault, ?id, ?sender, "rejected parked parts");
                }
            }
        }
        decoded
    }

    /// Parks parts for an untracked item: of a block not processed yet, or of a processed block
    /// while this node may still track the item.
    pub(super) fn handle_untracked_item(
        &mut self,
        id: DataId,
        data: SpicePartialData,
    ) -> Result<PartsOutcome, SenderFault> {
        if self.processed_blocks.contains_key(id.block_hash().expect("only coded data is parked")) {
            match self.may_still_be_tracked(&id) {
                Ok(true) => {}
                Ok(false) => return Ok(PartsOutcome::NotWanted),
                Err(err) => {
                    tracing::error!(target: "spice_data_distribution", ?err, ?id, "failed to check whether an item may still be tracked");
                    return Ok(PartsOutcome::NotWanted);
                }
            }
        }
        let header = self
            .chain_store
            .get_block_header_if_exists(id.block_hash().expect("only coded data is parked"));
        if header.as_ref().is_some_and(|header| self.heights.expired(&id, header.height())) {
            return Ok(PartsOutcome::NotWanted);
        }
        let block_epochs = match &header {
            Some(header) => vec![(*header.epoch_id(), *header.next_epoch_id())],
            None => {
                let header_head =
                    self.chain_store.header_head().expect("header head should be stored");
                // The epoch after the next is not known yet, so a block in the next epoch takes
                // the next epoch's keys only.
                vec![
                    (header_head.epoch_id, header_head.next_epoch_id),
                    (header_head.next_epoch_id, header_head.next_epoch_id),
                ]
            }
        };
        let rights = match self.parking_rights(&id, data.sender(), &block_epochs) {
            Ok(rights) => rights,
            // The block's epoch data may not be stored yet, as during epoch sync, or at all.
            Err(err) => {
                tracing::debug!(target: "spice_data_distribution", ?err, block_hash = %id.block_hash().expect("only coded data is parked"), "epoch data of a block is unreadable; dropping its parts");
                return Ok(PartsOutcome::NotWanted);
            }
        };
        let Some(ParkingRights { keys, budget }) = rights else {
            // Without the header the block's epoch is a guess, so a miss is no proof of a fault.
            return match header {
                Some(_) => Err(SenderFault::NotAProducer),
                None => Ok(PartsOutcome::NotWanted),
            };
        };
        let (sender, verified) = AuthenticatedSender::verify(data, &keys)?;
        let SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData { commitment, parts, .. }) =
            verified
        else {
            unreachable!("a coded id verifies only with a coded body");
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

    /// What `sender` may park for `id` if it produces `id` for a block in one of `block_epochs`,
    /// each a block's epoch and the next; `None` if it produces `id` in none. An epoch whose
    /// layout lacks the item's shard adds nothing.
    fn parking_rights(
        &self,
        id: &DataId,
        sender: &AccountId,
        block_epochs: &[(EpochId, EpochId)],
    ) -> Result<Option<ParkingRights>, Error> {
        let source_shard = id.producing_chunk().expect("only coded data is parked").shard_id;
        let mut keys = Vec::new();
        let mut budget = 0;
        for (epoch_id, next_epoch_id) in block_epochs {
            // The validator lookup comes first, so a non-validator costs no producer list.
            let sender_keys = match self.epoch_manager.get_validator_signing_keys(
                epoch_id,
                next_epoch_id,
                sender,
            ) {
                Ok(sender_keys) => sender_keys,
                Err(EpochError::NotAValidator(..)) => continue,
                Err(err) => return Err(err.into()),
            };
            let shard_layout = self.epoch_manager.get_shard_layout(epoch_id)?;
            if !shard_layout.shard_ids().contains(&source_shard) {
                continue;
            }
            let epoch_info = self.epoch_manager.get_epoch_info(epoch_id)?;
            let chunk = id.producing_chunk().expect("only coded data is parked");
            let producers = producers_in_epoch(&epoch_info, &shard_layout, chunk)?;
            if !producers.contains(sender) {
                continue;
            }
            budget = budget.max(sender_budget(producers.len()));
            for key in sender_keys {
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        Ok((!keys.is_empty()).then_some(ParkingRights { keys, budget }))
    }
}
