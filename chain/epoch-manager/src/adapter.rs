use crate::{Anchor, AnchorEpoch, EpochManagerHandle, EpochManagerUpdate};
use near_chain_primitives::Error;
use near_crypto::{PublicKey, Signature};
use near_primitives::block::{Block, Tip};
use near_primitives::epoch_block_info::BlockInfo;
use near_primitives::epoch_info::EpochInfo;
use near_primitives::epoch_manager::EpochConfig;
use near_primitives::epoch_sync::EpochSyncProofLastEpochData;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::{ShardInfo, ShardLayout};
use near_primitives::sharding::ShardChunkHeader;
use near_primitives::stateless_validation::ChunkProductionKey;
use near_primitives::stateless_validation::validator_assignment::ChunkValidatorAssignments;
#[cfg(feature = "test_features")]
use near_primitives::types::ValidatorId;
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{
    AccountId, ApprovalStake, BlockHeight, EpochHeight, EpochId, NonZeroEpochHeight, ShardId,
    ShardIndex, ValidatorInfoIdentifier,
};
use near_primitives::utils::get_block_shard_id;
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_primitives::views::EpochValidatorInfo;
use near_store::adapter::StoreAdapter;
use near_store::adapter::epoch_store::EpochStoreUpdateAdapter;
use near_store::{DBCol, ShardUId};
use std::cmp::Ordering;
#[cfg(feature = "test_features")]
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

/// Height distance from a chunk's grandparent anchor to the chunk, absent
/// skipped slots: a chunk anchored at block `A` is nominally at height
/// `A.height() + CHUNK_GRANDPARENT_ANCHOR_HEIGHT_OFFSET`. The chunk-producer
/// row writer (`EpochManager::write_chunk_producer_rows`) samples at this offset, and
/// witness validation uses it as the anchor-implied minimum chunk height.
pub const CHUNK_GRANDPARENT_ANCHOR_HEIGHT_OFFSET: BlockHeight = 2;

/// A trait that abstracts the interface of the EpochManager. The two
/// implementations are EpochManagerHandle and KeyValueEpochManager. Strongly
/// prefer the former whenever possible. The latter is for legacy tests.
///
/// TODO - Most of the methods here take the epoch id as an argument but often
/// the protocol version would be sufficient. Rename those methods by adding
/// "_from_epoch_id" suffix and add the more precise methods using only the
/// protocol version. This may simplify the usage of the EpochManagerAdapter in
/// a few places where it's cumbersome to get the epoch id.
pub trait EpochManagerAdapter: Send + Sync {
    fn get_epoch_config_from_protocol_version(
        &self,
        protocol_version: ProtocolVersion,
    ) -> EpochConfig;

    fn get_block_info(&self, hash: &CryptoHash) -> Result<Arc<BlockInfo>, EpochError>;

    fn get_epoch_info(&self, epoch_id: &EpochId) -> Result<Arc<EpochInfo>, EpochError>;

    fn get_shard_layout(&self, epoch_id: &EpochId) -> Result<ShardLayout, EpochError>;

    /// Fork-order-dependent across same-parent boundary siblings (last `set_epoch_start`
    /// wins) — do not use on consensus paths; use `get_epoch_start_height` (the `BlockInfo`
    /// walk) instead.
    fn get_epoch_start_from_epoch_id(&self, epoch_id: &EpochId) -> Result<BlockHeight, EpochError>;

    /// Number of Reed-Solomon parts we split each chunk into.
    ///
    /// Note: this shouldn't be too large, our Reed-Solomon supports at most 256
    /// parts.
    fn num_total_parts(&self) -> usize;

    fn genesis_protocol_version(&self) -> ProtocolVersion;

    /// Check if epoch exists.
    fn epoch_exists(&self, epoch_id: &EpochId) -> bool {
        self.get_epoch_info(epoch_id).is_ok()
    }

    /// How many Reed-Solomon parts are data parts.
    ///
    /// That is, fetching this many parts should be enough to reconstruct a
    /// chunk, if there are no errors.
    fn num_data_parts(&self) -> usize {
        let total_parts = self.num_total_parts();
        if total_parts <= 3 { 1 } else { (total_parts - 1) / 3 }
    }

    /// Returns `account_id` that is supposed to have the `part_id`.
    fn get_part_owner(&self, epoch_id: &EpochId, part_id: u64) -> Result<AccountId, EpochError> {
        let epoch_info = self.get_epoch_info(&epoch_id)?;
        let settlement = epoch_info.block_producers_settlement();
        let validator_id = settlement[part_id as usize % settlement.len()];
        Ok(epoch_info.get_validator(validator_id).account_id().clone())
    }

    fn get_epoch_config(&self, epoch_id: &EpochId) -> Result<EpochConfig, EpochError> {
        let protocol_version = self.get_epoch_info(epoch_id)?.protocol_version();
        Ok(self.get_epoch_config_from_protocol_version(protocol_version))
    }

    /// Returns true, if given hash is the last block of an epoch that already finished.
    /// `is_next_block_epoch_start` works even if we didn't fully process the provided block.
    /// This function works even if we garbage collected `BlockInfo` of the first block of the epoch.
    /// Thus, this function is better suited for use in garbage collection.
    fn is_last_block_in_finished_epoch(&self, hash: &CryptoHash) -> Result<bool, EpochError> {
        match self.get_epoch_info(&EpochId(*hash)) {
            Ok(_) => Ok(true),
            Err(err @ EpochError::IOErr(_)) => Err(err),
            Err(EpochError::EpochOutOfBounds(_) | EpochError::MissingBlock(_)) => Ok(false),
            Err(err) => {
                tracing::warn!(target: "epoch_manager", ?err, "unexpected error in is_last_block_in_finished_epoch");
                Ok(false)
            }
        }
    }

    /// Returns true, if the block with the given `block_hash` is the last block in its epoch.
    fn is_next_block_epoch_start(&self, block_hash: &CryptoHash) -> Result<bool, EpochError> {
        let block_info = self.get_block_info(block_hash)?;
        self.is_next_block_in_next_epoch(&block_info)
    }

    /// Returns true, if the block the `BlockInfo` describes is the last block in its
    /// epoch. Reads that epoch's first `BlockInfo` and its `EpochInfo` from the store.
    fn is_next_block_in_next_epoch(&self, block_info: &BlockInfo) -> Result<bool, EpochError>;

    /// Computes the `epoch_sync_data_hash` for the block built on top of `prev_hash`.
    /// It is `Some` only for the first block of an epoch. Used by the block producer,
    /// header validation, and tests.
    fn compute_epoch_sync_data_hash(
        &self,
        prev_hash: &CryptoHash,
    ) -> Result<Option<CryptoHash>, EpochError> {
        if !self.is_next_block_epoch_start(prev_hash)? {
            return Ok(None);
        }
        let epoch_id = self.get_epoch_id_from_prev_block(prev_hash)?;
        let next_epoch_id = self.get_next_epoch_id_from_prev_block(prev_hash)?;
        let last_block_info = self.get_block_info(prev_hash)?;
        let prev_epoch_id = *last_block_info.epoch_id();
        let prev_epoch_first_block_info =
            self.get_block_info(last_block_info.epoch_first_block())?;
        let prev_epoch_prev_last_block_info = self.get_block_info(last_block_info.prev_hash())?;
        let last_epoch = EpochSyncProofLastEpochData {
            epoch_info: self.get_epoch_info(&prev_epoch_id)?.as_ref().clone(),
            next_epoch_info: self.get_epoch_info(&epoch_id)?.as_ref().clone(),
            next_next_epoch_info: self.get_epoch_info(&next_epoch_id)?.as_ref().clone(),
            first_block_in_epoch: prev_epoch_first_block_info.as_ref().clone(),
            last_block_in_epoch: last_block_info.as_ref().clone(),
            second_last_block_in_epoch: prev_epoch_prev_last_block_info.as_ref().clone(),
        };
        Ok(Some(last_epoch.compute_epoch_sync_data_hash()))
    }

    /// Returns true if the block after the one being produced will belong to a new epoch.
    ///
    /// Parameters:
    ///  - `block_height`: the height of the block being produced
    ///  - `parent_hash`: hash of the parent block (the block we're building on top of)
    ///  - `last_final_block_hash`: hash of the last final block after this block is produced
    fn is_produced_block_last_in_epoch(
        &self,
        block_height: BlockHeight,
        parent_hash: &CryptoHash,
        last_final_block_hash: &CryptoHash,
    ) -> Result<bool, EpochError>;

    /// Returns true if the block after the one being produced will be the last in the epoch.
    /// **Can produce false positives**, but will never return a false negative.
    ///
    /// Parameters:
    ///  - `block_height`: the height of the block being produced
    ///  - `parent_hash`: hash of the parent block (the block we're building on top of)
    fn is_next_block_possibly_last_in_epoch(
        &self,
        block_height: BlockHeight,
        parent_hash: &CryptoHash,
    ) -> Result<bool, EpochError>;

    /// Checks if resharding can be scheduled in 2 epochs from now (assuming `block_hash` belongs
    /// to the current epoch), based on `min_epochs_between_resharding`.
    ///
    /// Returns `true` if no resharding occurred in the last `min_epochs_between_resharding`
    /// epochs (including the next one). The cooldown is non-zero by type: allowing
    /// back-to-back reshardings is unsafe (see `DynamicReshardingConfig`).
    fn can_reshard(
        &self,
        block_hash: &CryptoHash,
        min_epochs_between_resharding: NonZeroEpochHeight,
    ) -> Result<bool, EpochError>;

    /// Get epoch id given hash of previous block.
    fn get_epoch_id_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<EpochId, EpochError> {
        if self.is_next_block_epoch_start(parent_hash)? {
            self.get_next_epoch_id(parent_hash)
        } else {
            self.get_epoch_id(parent_hash)
        }
    }

    /// Get epoch height given hash of previous block.
    fn get_epoch_height_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<EpochHeight, EpochError> {
        let epoch_id = self.get_epoch_id_from_prev_block(parent_hash)?;
        self.get_epoch_info(&epoch_id).map(|info| info.epoch_height())
    }

    /// Get next epoch id given hash of the current block.
    fn get_next_epoch_id(&self, block_hash: &CryptoHash) -> Result<EpochId, EpochError> {
        let block_info = self.get_block_info(block_hash)?;
        let first_block_info = self.get_block_info(block_info.epoch_first_block())?;
        Ok(EpochId(*first_block_info.prev_hash()))
    }

    /// Get next epoch id given hash of previous block.
    fn get_next_epoch_id_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<EpochId, EpochError> {
        if self.is_next_block_epoch_start(parent_hash)? {
            // Because we ID epochs based on the last block of T - 2, this is ID for next next epoch.
            Ok(EpochId(*parent_hash))
        } else {
            self.get_next_epoch_id(parent_hash)
        }
    }

    /// Get the list of shard ids
    fn shard_ids(&self, epoch_id: &EpochId) -> Result<Vec<ShardId>, EpochError> {
        Ok(self.get_shard_layout(epoch_id)?.shard_ids().collect())
    }

    /// Get the list of `ShardUId`s for the epoch. Prefer this over `shard_ids`
    /// when the caller needs the layout-version-qualified identifier (`ShardId`
    /// is reserved for protocol/RPC serialization and validator-assignment
    /// queries).
    fn shard_uids(&self, epoch_id: &EpochId) -> Result<Vec<ShardUId>, EpochError> {
        Ok(self.get_shard_layout(epoch_id)?.shard_uids().collect())
    }

    /// For each `ShardId` in the current block, returns its parent `ShardInfo`
    /// from previous block.
    ///
    /// Most of the times parent of the shard is the shard itself, unless a
    /// resharding happened and some shards were split.
    /// The resulting Vec will always be of the same length as the `shard_ids`
    /// argument.
    fn get_prev_shard_infos(
        &self,
        prev_hash: &CryptoHash,
        shard_ids: Vec<ShardId>,
    ) -> Result<Vec<ShardInfo>, Error> {
        let shard_layout = self.get_shard_layout_from_prev_block(prev_hash)?;
        let prev_shard_layout = self.get_shard_layout(&self.get_epoch_id(prev_hash)?)?;
        let is_resharding_boundary =
            self.is_next_block_epoch_start(prev_hash)? && prev_shard_layout != shard_layout;

        let mut result = vec![];
        if is_resharding_boundary {
            for shard_id in shard_ids {
                let parent_shard_id = shard_layout.get_parent_shard_id(shard_id)?;
                let parent_shard_uid =
                    ShardUId::from_shard_id_and_layout(parent_shard_id, &prev_shard_layout);
                let parent_shard_index = prev_shard_layout.get_shard_index(parent_shard_id)?;
                result.push(ShardInfo {
                    shard_index: parent_shard_index,
                    shard_uid: parent_shard_uid,
                });
            }
            Ok(result)
        } else {
            for shard_id in shard_ids {
                let shard_index = shard_layout.get_shard_index(shard_id)?;
                let shard_uid = ShardUId::from_shard_id_and_layout(shard_id, &shard_layout);
                result.push(ShardInfo { shard_index, shard_uid });
            }
            Ok(result)
        }
    }

    /// For a `ShardId` in the current block, returns its parent `ShardId`
    /// from previous block.
    ///
    /// Most of the times parent of the shard is the shard itself, unless a
    /// resharding happened and some shards were split.
    /// If there was no resharding, it just returns the `shard_id` as is, without any validation.
    ///
    /// TODO(wacban) - rename to reflect the new return type
    fn get_prev_shard_id_from_prev_hash(
        &self,
        prev_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<(ShardLayout, ShardId, ShardIndex), EpochError> {
        let shard_layout = self.get_shard_layout_from_prev_block(prev_hash)?;
        let prev_shard_layout = self.get_shard_layout(&self.get_epoch_id(prev_hash)?)?;
        let is_resharding_boundary =
            self.is_next_block_epoch_start(prev_hash)? && prev_shard_layout != shard_layout;

        if is_resharding_boundary {
            let parent_shard_id = shard_layout.get_parent_shard_id(shard_id)?;
            let parent_shard_index = prev_shard_layout.get_shard_index(parent_shard_id)?;
            Ok((prev_shard_layout, parent_shard_id, parent_shard_index))
        } else {
            let shard_index = shard_layout.get_shard_index(shard_id)?;
            Ok((shard_layout, shard_id, shard_index))
        }
    }

    /// Returns a vector of chunk headers, each of which corresponds to the chunk in the `prev_block`
    /// This function is important when the block after `prev_block` has different number of chunks
    /// from `prev_block` in cases of resharding.
    /// In block production and processing, often we need to get the previous chunks of chunks
    /// in the current block, this function provides a way to do so while handling sharding changes
    /// correctly.
    /// For example, if `prev_block` has two shards 0, 1 and the block after `prev_block` will have
    /// 4 shards 0, 1, 2, 3, 0 and 1 split from shard 0 and 2 and 3 split from shard 1.
    /// `get_prev_chunk_headers(epoch_manager, prev_block)` will return
    /// `[prev_block.chunks()[0], prev_block.chunks()[0], prev_block.chunks()[1], prev_block.chunks()[1]]`
    fn get_prev_chunk_headers(&self, prev_block: &Block) -> Result<Vec<ShardChunkHeader>, Error> {
        let epoch_id = self.get_epoch_id_from_prev_block(prev_block.hash())?;
        let shard_ids = self.shard_ids(&epoch_id)?;

        let prev_shard_infos = self.get_prev_shard_infos(prev_block.hash(), shard_ids)?;
        let prev_chunks = prev_block.chunks();
        Ok(prev_shard_infos
            .into_iter()
            .map(|shard_info| prev_chunks.get(shard_info.shard_index()).unwrap().clone())
            .collect())
    }

    fn get_prev_chunk_header(
        &self,
        prev_block: &Block,
        shard_id: ShardId,
    ) -> Result<ShardChunkHeader, Error> {
        let (_, prev_shard_id, prev_shard_index) =
            self.get_prev_shard_id_from_prev_hash(prev_block.hash(), shard_id)?;
        Ok(prev_block
            .chunks()
            .get(prev_shard_index)
            .ok_or(Error::InvalidShardId(prev_shard_id))?
            .clone())
    }

    /// Get shard layout given hash of previous block.
    fn get_shard_layout_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<ShardLayout, EpochError> {
        let epoch_id = self.get_epoch_id_from_prev_block(parent_hash)?;
        self.get_shard_layout(&epoch_id)
    }

    /// Given the `parent_hash` of a block, returns true if that block starts a
    /// new epoch with a different shard layout.
    fn is_resharding_boundary(&self, parent_hash: &CryptoHash) -> Result<bool, EpochError> {
        if !self.is_next_block_epoch_start(parent_hash)? {
            return Ok(false);
        }
        let shard_layout = self.get_shard_layout_from_prev_block(parent_hash)?;
        let prev_shard_layout = self.get_shard_layout(&self.get_epoch_id(parent_hash)?)?;
        Ok(shard_layout != prev_shard_layout)
    }

    /// Whether a resharding took effect at the start of `block_hash`'s epoch:
    /// that epoch's shard layout differs from the previous epoch's. Accepts any
    /// block in the epoch.
    fn is_resharding_epoch(&self, block_hash: &CryptoHash) -> Result<bool, EpochError> {
        let block_info = self.get_block_info(block_hash)?;
        let shard_layout = self.get_shard_layout(block_info.epoch_id())?;
        let prev_epoch_id = self.get_prev_epoch_id_from_prev_block(block_info.prev_hash())?;
        let prev_shard_layout = self.get_shard_layout(&prev_epoch_id)?;
        Ok(shard_layout != prev_shard_layout)
    }

    /// Get *static* shard layout for the given protocol version. If the protocol version uses
    /// dynamic resharding, there is no specific layout assigned to that version, so this method
    /// returns `None`.
    ///
    /// **Tip:** Consider using `get_shard_layout` instead.
    fn get_static_shard_layout_for_protocol_version(
        &self,
        protocol_version: ProtocolVersion,
    ) -> Option<ShardLayout>;

    /// Get [`EpochId`] from a block belonging to the epoch.
    fn get_epoch_id(&self, block_hash: &CryptoHash) -> Result<EpochId, EpochError>;

    /// Which of the two epochs is earlier.
    ///
    /// This is well-defined because finality gadget guarantees that we cannot
    /// have two different epochs on two forks.
    fn compare_epoch_id(
        &self,
        epoch_id: &EpochId,
        other_epoch_id: &EpochId,
    ) -> Result<Ordering, EpochError> {
        if epoch_id.0 == other_epoch_id.0 {
            return Ok(Ordering::Equal);
        }
        match (
            self.get_epoch_start_from_epoch_id(epoch_id),
            self.get_epoch_start_from_epoch_id(other_epoch_id),
        ) {
            (Ok(index1), Ok(index2)) => Ok(index1.cmp(&index2)),
            (Ok(_), Err(_)) => self.get_epoch_info(other_epoch_id).map(|_| Ordering::Less),
            (Err(_), Ok(_)) => self.get_epoch_info(epoch_id).map(|_| Ordering::Greater),
            (Err(_), Err(_)) => Err(EpochError::EpochOutOfBounds(*epoch_id)), // other_epoch_id may be out of bounds as well
        }
    }

    /// Get epoch start from a block belonging to the epoch.
    fn get_epoch_start_height(&self, block_hash: &CryptoHash) -> Result<BlockHeight, EpochError> {
        let epoch_first_block = *self.get_block_info(block_hash)?.epoch_first_block();
        self.get_block_info(&epoch_first_block).map(|block_info| block_info.height())
    }

    /// Get previous epoch id by hash of previous block.
    fn get_prev_epoch_id_from_prev_block(
        &self,
        prev_block_hash: &CryptoHash,
    ) -> Result<EpochId, EpochError> {
        if self.is_next_block_epoch_start(prev_block_hash)? {
            self.get_epoch_id(prev_block_hash)
        } else {
            // get previous epoch_id
            let prev_block_info = self.get_block_info(prev_block_hash)?;
            let epoch_first_block_info =
                self.get_block_info(prev_block_info.epoch_first_block())?;
            self.get_epoch_id(epoch_first_block_info.prev_hash())
        }
    }

    fn get_estimated_next_epoch_start(
        &self,
        block_info: &BlockInfo,
    ) -> Result<BlockHeight, EpochError> {
        let epoch_length = self.get_epoch_config(block_info.epoch_id())?.epoch_length;
        let estimated_next_epoch_start =
            self.get_block_info(block_info.epoch_first_block())?.height() + epoch_length;
        Ok(estimated_next_epoch_start)
    }

    /// _If_ the next epoch will use a new protocol version, returns an
    /// estimated block height for when the epoch switch occurs.
    ///
    /// This is very approximate and is used for logging only.
    fn get_estimated_protocol_upgrade_block_height(
        &self,
        block_hash: CryptoHash,
    ) -> Result<Option<BlockHeight>, EpochError> {
        let cur_epoch_info = self.get_epoch_info(&self.get_epoch_id(&block_hash)?)?;
        let next_epoch_info = self.get_epoch_info(&self.get_next_epoch_id(&block_hash)?)?;
        if cur_epoch_info.protocol_version() != next_epoch_info.protocol_version() {
            let block_info = self.get_block_info(&block_hash)?;
            let estimated_next_epoch_start = self.get_estimated_next_epoch_start(&block_info)?;
            Ok(Some(estimated_next_epoch_start))
        } else {
            Ok(None)
        }
    }

    fn get_all_block_producers_settlement(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Arc<[ValidatorStake]>, EpochError>;

    /// Epoch block producers ordered by their order in the proposals.
    /// Returns EpochError if height is outside of known boundaries.
    fn get_epoch_block_producers_ordered(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Vec<ValidatorStake>, EpochError>;

    fn get_epoch_block_approvers_ordered(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<Vec<ApprovalStake>, EpochError>;

    /// Returns all the chunk producers for a given epoch.
    fn get_epoch_chunk_producers(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Vec<ValidatorStake>, EpochError>;

    /// Returns AccountIds of chunk producers that are assigned to a given shard-id in a given epoch.
    fn get_epoch_chunk_producers_for_shard(
        &self,
        epoch_id: &EpochId,
        shard_id: ShardId,
    ) -> Result<Vec<AccountId>, EpochError> {
        let epoch_info = self.get_epoch_info(&epoch_id)?;
        let shard_layout = self.get_shard_layout(&epoch_id)?;
        epoch_chunk_producers_for_shard(&epoch_info, &shard_layout, shard_id)
    }

    /// Returns all validators for a given epoch.
    fn get_epoch_all_validators(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Vec<ValidatorStake>, EpochError> {
        Ok(self.get_epoch_info(epoch_id)?.validators_iter().collect::<Vec<_>>())
    }

    /// Block producers for given height for the main block. Return EpochError if outside of known boundaries.
    /// TODO: Deprecate in favour of get_block_producer_info
    fn get_block_producer(
        &self,
        epoch_id: &EpochId,
        height: BlockHeight,
    ) -> Result<AccountId, EpochError> {
        self.get_block_producer_info(epoch_id, height).map(|validator| validator.take_account_id())
    }

    /// Block producers and stake for given height for the main block. Return EpochError if outside of known boundaries.
    fn get_block_producer_info(
        &self,
        epoch_id: &EpochId,
        height: BlockHeight,
    ) -> Result<ValidatorStake, EpochError> {
        let epoch_info = self.get_epoch_info(epoch_id)?;
        let validator_id = epoch_info.sample_block_producer(height);
        Ok(epoch_info.get_validator(validator_id))
    }

    /// Chunk producer info for given height for given shard. Return EpochError if outside of known boundaries.
    fn get_chunk_producer_info(
        &self,
        key: &ChunkProductionKey,
    ) -> Result<ValidatorStake, EpochError> {
        let epoch_info = self.get_epoch_info(&key.epoch_id)?;
        let shard_layout = self.get_shard_layout(&key.epoch_id)?;
        let Some(validator_id) =
            epoch_info.sample_chunk_producer(&shard_layout, key.shard_id, key.height_created)
        else {
            return Err(EpochError::ChunkProducerSelectionError(format!(
                "Invalid shard {} for height {}",
                key.shard_id, key.height_created,
            )));
        };
        Ok(epoch_info.get_validator(validator_id))
    }

    /// Grandparent anchor of a chunk whose parent is `prev_block_hash`:
    /// `block_info(prev_block_hash).prev_hash()`. Returns `None` when the chunk
    /// has no real grandparent — the parent is the genesis block, or the chunk
    /// is a genesis chunk (`prev_block_hash == CryptoHash::default()`) — in
    /// which case producer resolution falls back to the plain sampler.
    fn grandparent_anchor(
        &self,
        prev_block_hash: &CryptoHash,
    ) -> Result<Option<CryptoHash>, EpochError> {
        if prev_block_hash == &CryptoHash::default() {
            return Ok(None);
        }
        let prev_block_info = self.get_block_info(prev_block_hash)?;
        if prev_block_info.is_genesis() {
            return Ok(None);
        }
        Ok(Some(*prev_block_info.prev_hash()))
    }

    /// Anchored chunk producer lookup (cross-epoch-anchor rule).
    ///
    /// When EarlyKickout is enabled for the chunk's epoch and `anchor` (the
    /// chunk's grandparent block) is in the same epoch as the chunk, reads the
    /// producer from the ChunkProducers DB column keyed by the anchor and
    /// errors on miss. Otherwise — feature off, no anchor (low height), or the
    /// anchor belongs to a previous epoch (first <=2 blocks of an epoch, where
    /// the kickout blacklist is provably empty) — samples plainly from the
    /// chunk's own epoch at `height_created`.
    ///
    /// Errors with `MissingBlock` when the anchor block has not been processed
    /// (node is two or more blocks behind the chunk).
    ///
    /// This cross-epoch-anchor rule is the authoritative statement; the kickout
    /// aggregator (`EpochManager::anchored_chunk_producers_for_aggregator`)
    /// mirrors it and must stay in lockstep so stats track the producers
    /// consensus actually resolved.
    ///
    /// For non-consensus routing paths that look ahead of consensus, see
    /// [`Self::predict_chunk_producer_info`].
    fn get_chunk_producer_info_anchored(
        &self,
        anchor: Option<&CryptoHash>,
        chunk_epoch_id: &EpochId,
        height_created: BlockHeight,
        shard_id: ShardId,
    ) -> Result<ValidatorStake, EpochError>;

    /// Anchored chunk producer lookup for the chunk built on `prev_block_hash`:
    /// derives the chunk's epoch, height and grandparent anchor from the parent
    /// block, then resolves via [`Self::get_chunk_producer_info_anchored`].
    ///
    /// Only safe to call when `prev_block_hash` has been processed (registered
    /// with the epoch manager via `record_block_info`).
    fn get_chunk_producer_info_from_prev_block(
        &self,
        prev_block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<ValidatorStake, EpochError> {
        let chunk_epoch_id = self.get_epoch_id_from_prev_block(prev_block_hash)?;
        // Read the parent `BlockInfo` once for both height and anchor (the standalone
        // `grandparent_anchor` would re-read it); this is a hot signature-verification path.
        let prev_block_info = self.get_block_info(prev_block_hash)?;
        let height_created = prev_block_info.height() + 1;
        // Mirrors `grandparent_anchor`: no real grandparent for a genesis chunk
        // (`prev == default`) or when the parent is the genesis block.
        let anchor = if prev_block_hash == &CryptoHash::default() || prev_block_info.is_genesis() {
            None
        } else {
            Some(*prev_block_info.prev_hash())
        };
        self.get_chunk_producer_info_anchored(
            anchor.as_ref(),
            &chunk_epoch_id,
            height_created,
            shard_id,
        )
    }

    /// Best-effort prediction of the chunk producer for `key`, accounting for
    /// the early-kickout blacklist at `tip_hash`.
    ///
    /// Intended for non-consensus routing paths (`forward_tx`,
    /// `active_validator`) that look ahead of consensus:
    /// - When `EarlyKickout` is disabled for `key.epoch_id`, `tip_hash` is
    ///   default/missing, or `tip_hash` is not in `key.epoch_id` (e.g. epoch
    ///   boundaries or `next_epoch_id` lookups), falls back to plain
    ///   [`Self::get_chunk_producer_info`].
    /// - When `key.height_created == tip.height() + 1` and `tip_hash`'s next
    ///   block is in `key.epoch_id`, returns the exact committed row via
    ///   [`Self::get_chunk_producer_info_from_prev_block`] when present.
    /// - Otherwise (heights further ahead, or absent committed row), samples
    ///   with `sample_chunk_producer_excluding` using the cached blacklist at
    ///   `tip_hash`, falling back to plain sampling if the blacklist cannot be
    ///   computed.
    fn predict_chunk_producer_info(
        &self,
        tip_hash: &CryptoHash,
        key: &ChunkProductionKey,
    ) -> Result<ValidatorStake, EpochError>;

    /// Returns the per-shard set of chunk producers whose cumulative epoch stats are past the
    /// early-kickout thresholds, computed from the aggregator's stats up to the anchor's
    /// last-final block. The epoch is the anchor's own (via `get_epoch_id`), mirroring
    /// `write_chunk_producer_rows`. Gated by `ProtocolFeature::EarlyKickout`: empty when the
    /// feature is off, and empty for early-epoch anchors (the aggregator basis still sits in
    /// the previous epoch, then the start-of-epoch grace applies).
    ///
    /// Test-only: production reads the written `DBCol::ChunkProducers` rows instead.
    #[cfg(feature = "test_features")]
    fn get_chunk_producer_blacklist(
        &self,
        anchor_hash: &CryptoHash,
    ) -> Result<HashMap<ShardId, HashSet<ValidatorId>>, EpochError>;

    /// Gets the chunk validators for a given height and shard.
    fn get_chunk_validator_assignments(
        &self,
        epoch_id: &EpochId,
        shard_id: ShardId,
        height: BlockHeight,
    ) -> Result<Arc<ChunkValidatorAssignments>, EpochError>;

    fn get_validator_by_account_id(
        &self,
        epoch_id: &EpochId,
        account_id: &AccountId,
    ) -> Result<ValidatorStake, EpochError> {
        let epoch_info = self.get_epoch_info(epoch_id)?;
        epoch_info
            .get_validator_by_account(account_id)
            .ok_or_else(|| EpochError::NotAValidator(account_id.clone(), *epoch_id))
    }

    /// Returns the public keys `account_id` may use to sign data about block
    /// `block_hash`: its key in the block's epoch and, if it is also a validator in the next
    /// epoch with a different key, that key too.
    /// Fails if `account_id` isn't a validator in the block's epoch.
    fn get_validator_signing_keys_for_block(
        &self,
        block_hash: &CryptoHash,
        account_id: &AccountId,
    ) -> Result<Vec<PublicKey>, EpochError> {
        let epoch_id = self.get_epoch_id(block_hash)?;
        let next_epoch_id = self.get_next_epoch_id(block_hash)?;
        self.get_validator_signing_keys(&epoch_id, &next_epoch_id, account_id)
    }

    /// Returns the public keys `account_id` may use to sign data about a block from
    /// epoch `epoch_id`.
    /// Fails if `account_id` isn't a validator in `epoch_id`.
    fn get_validator_signing_keys(
        &self,
        epoch_id: &EpochId,
        next_epoch_id: &EpochId,
        account_id: &AccountId,
    ) -> Result<Vec<PublicKey>, EpochError> {
        let mut keys =
            vec![self.get_validator_by_account_id(epoch_id, account_id)?.take_public_key()];
        match self.get_validator_by_account_id(next_epoch_id, account_id) {
            Ok(validator) => {
                if !keys.contains(validator.public_key()) {
                    keys.push(validator.take_public_key());
                }
            }
            Err(EpochError::NotAValidator(..)) => {}
            Err(err) => return Err(err),
        }
        Ok(keys)
    }

    /// Returns the distinct keys of `account_id` in those of `epoch_ids` it is a validator in.
    fn get_validator_keys_in_epochs(
        &self,
        epoch_ids: &[EpochId],
        account_id: &AccountId,
    ) -> Result<Vec<PublicKey>, EpochError> {
        let mut keys = Vec::new();
        for epoch_id in epoch_ids {
            let validator = match self.get_validator_by_account_id(epoch_id, account_id) {
                Ok(validator) => validator,
                Err(EpochError::NotAValidator(..)) => continue,
                Err(err) => return Err(err),
            };
            if !keys.contains(validator.public_key()) {
                keys.push(validator.take_public_key());
            }
        }
        Ok(keys)
    }

    /// WARNING: this call may be expensive.
    ///
    /// This function is intended for diagnostic use in logging & rpc, don't use
    /// it for "production" code.
    fn get_validator_info(
        &self,
        epoch_identifier: ValidatorInfoIdentifier,
    ) -> Result<EpochValidatorInfo, EpochError>;

    fn record_block_info(
        &self,
        block_info: BlockInfo,
        random_value: CryptoHash,
    ) -> Result<EpochManagerUpdate, EpochError>;

    /// Epoch active protocol version.
    fn get_epoch_protocol_version(
        &self,
        epoch_id: &EpochId,
    ) -> Result<ProtocolVersion, EpochError> {
        self.get_epoch_info(epoch_id).map(|info| info.protocol_version())
    }

    fn get_next_epoch_protocol_version(
        &self,
        block_hash: &CryptoHash,
    ) -> Result<ProtocolVersion, EpochError> {
        self.get_epoch_protocol_version(&self.get_next_epoch_id(block_hash)?)
    }

    /// Get protocol version of next epoch with hash of previous block.network
    fn get_next_epoch_protocol_version_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<ProtocolVersion, EpochError> {
        self.get_epoch_protocol_version(&self.get_next_epoch_id_from_prev_block(parent_hash)?)
    }

    // TODO #3488 this likely to be updated
    fn is_chunk_producer_for_epoch(
        &self,
        epoch_id: &EpochId,
        account_id: &AccountId,
    ) -> Result<bool, EpochError> {
        Ok(self.get_epoch_chunk_producers(epoch_id)?.iter().any(|v| v.account_id() == account_id))
    }

    /// Epoch Manager init procedure that is necessary after Epoch Sync.
    fn init_after_epoch_sync(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        prev_epoch_first_block_info: &BlockInfo,
        prev_epoch_prev_last_block_info: &BlockInfo,
        prev_epoch_last_block_info: &BlockInfo,
        prev_epoch_id: &EpochId,
        prev_epoch_info: &EpochInfo,
        epoch_id: &EpochId,
        epoch_info: &EpochInfo,
        next_epoch_id: &EpochId,
        next_epoch_info: &EpochInfo,
    );

    /// Write `DBCol::ChunkProducers` rows for the current epoch's first block after
    /// epoch sync, which installs that `BlockInfo` outside `record_block_info`.
    /// Writes into `store_update` so it commits atomically with the block.
    /// Takes `epoch_info` of the block's epoch because `init_after_epoch_sync` writes
    /// it into the same uncommitted update, so the store can't return it yet.
    fn write_chunk_producer_rows_after_epoch_sync(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        block_info: &BlockInfo,
        epoch_info: &EpochInfo,
    ) -> Result<(), EpochError>;

    /// Write the `DBCol::AggregatedEpochStats` row of the current epoch's first block after
    /// epoch sync, which installs that `BlockInfo` outside `record_block_info`. Writes into
    /// `store_update` so it commits atomically with the block.
    fn set_aggregated_epoch_stats_after_epoch_sync(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        block_info: &BlockInfo,
        prev_block_info: &BlockInfo,
        epoch_info: &EpochInfo,
    ) -> Result<(), EpochError>;

    /// Write the `DBCol::AggregatedEpochStats` rows of `block_hashes`, a chain in height order
    /// stored without `record_block_info`, as the cloud archival readers store blocks. Each
    /// block's and its parent's `BlockInfo` and the block's `EpochInfo` must be committed, and
    /// the first block's parent row too unless that block starts an epoch. Each row after the
    /// first is computed from the row before it in memory, so all rows go into one update.
    fn set_aggregated_epoch_stats_for_stored_blocks(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        block_hashes: &[CryptoHash],
    ) -> Result<(), EpochError>;

    /// Verify validator signature for the given epoch.
    fn verify_validator_signature(
        &self,
        epoch_id: &EpochId,
        account_id: &AccountId,
        data: &[u8],
        signature: &Signature,
    ) -> Result<bool, Error> {
        let validator = self.get_validator_by_account_id(epoch_id, account_id)?;
        Ok(signature.verify(data, validator.public_key()))
    }

    fn cares_about_shard_in_epoch(
        &self,
        epoch_id: &EpochId,
        account_id: &AccountId,
        shard_id: ShardId,
    ) -> Result<bool, EpochError> {
        let epoch_info = self.get_epoch_info(epoch_id)?;

        let shard_layout = self.get_shard_layout(epoch_id)?;
        let shard_index = shard_layout.get_shard_index(shard_id)?;

        let chunk_producers_settlement = epoch_info.chunk_producers_settlement();
        let chunk_producers = chunk_producers_settlement
            .get(shard_index)
            .ok_or_else(|| EpochError::ShardingError(format!("invalid shard id {shard_id}")))?;
        for validator_id in chunk_producers {
            if epoch_info.validator_account_id(*validator_id) == account_id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn cares_about_shard_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
        account_id: &AccountId,
        shard_id: ShardId,
    ) -> Result<bool, EpochError> {
        let epoch_id = self.get_epoch_id_from_prev_block(parent_hash)?;
        self.cares_about_shard_in_epoch(&epoch_id, account_id, shard_id)
    }

    // `shard_id` always refers to a shard in the current epoch that the next block from `parent_hash` belongs
    // If shard layout will change next epoch, returns true if it cares about any shard
    // that `shard_id` will split to
    fn cares_about_shard_next_epoch_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
        account_id: &AccountId,
        shard_id: ShardId,
    ) -> Result<bool, EpochError> {
        let next_epoch_id = self.get_next_epoch_id_from_prev_block(parent_hash)?;
        if self.will_shard_layout_change(parent_hash)? {
            let shard_layout = self.get_shard_layout(&next_epoch_id)?;
            // With dynamic resharding, multiple shard layout changes can happen within the
            // GC window. Callers like gc_state() may pass shard IDs from old epochs that were
            // split several epochs ago. Return false since no validator is assigned to a shard
            // that no longer exists.
            let Some(split_shards) = shard_layout.get_children_shards_ids(shard_id) else {
                return Ok(false);
            };
            for next_shard_id in split_shards {
                if self.cares_about_shard_in_epoch(&next_epoch_id, account_id, next_shard_id)? {
                    return Ok(true);
                }
            }
            Ok(false)
        } else {
            self.cares_about_shard_in_epoch(&next_epoch_id, account_id, shard_id)
        }
    }

    // `shard_id` always refers to a shard in the current epoch that the next block from `parent_hash` belongs
    // If shard layout changed after the prev epoch, returns true if the account cared about the parent shard
    fn cared_about_shard_prev_epoch_from_prev_block(
        &self,
        parent_hash: &CryptoHash,
        account_id: &AccountId,
        shard_id: ShardId,
    ) -> Result<bool, EpochError> {
        let (_layout, parent_shard_id, _index) =
            self.get_prev_shard_id_from_prev_hash(parent_hash, shard_id)?;
        let prev_epoch_id = self.get_prev_epoch_id_from_prev_block(parent_hash)?;

        self.cares_about_shard_in_epoch(&prev_epoch_id, account_id, parent_shard_id)
    }

    fn will_shard_layout_change(&self, parent_hash: &CryptoHash) -> Result<bool, EpochError> {
        let epoch_id = self.get_epoch_id_from_prev_block(parent_hash)?;
        let next_epoch_id = self.get_next_epoch_id_from_prev_block(parent_hash)?;
        let shard_layout = self.get_shard_layout(&epoch_id)?;
        let next_shard_layout = self.get_shard_layout(&next_epoch_id)?;
        Ok(shard_layout != next_shard_layout)
    }

    /// Tries to estimate in which epoch the given height would reside.
    /// Looks at the previous, current and next epoch around the tip
    /// and adds them to the result if the height might be inside the epoch.
    /// It returns a list of possible epochs instead of a single value
    /// because sometimes it's impossible to determine the exact epoch
    /// in which the height will be. The exact starting height of the
    /// next epoch isn't known until it actually starts, so it's impossible
    /// to determine the exact epoch for heights which are ahead of the tip.
    fn possible_epochs_of_height_around_tip(
        &self,
        tip: &Tip,
        height: BlockHeight,
    ) -> Result<Vec<EpochId>, EpochError> {
        // If the tip is at the genesis block, it has to be handled in a special way.
        // For genesis block, epoch_first_block() is the dummy block (11111...)
        // with height 0, which could cause issues with estimating the epoch end
        // if the genesis height is nonzero. It's easier to handle it manually.
        if tip.prev_block_hash == CryptoHash::default() {
            if tip.height == height {
                return Ok(vec![tip.epoch_id]);
            }

            if height > tip.height {
                return Ok(vec![tip.next_epoch_id]);
            }

            return Ok(vec![]);
        }

        // See if the height is in the current epoch
        let current_epoch_first_block_hash =
            *self.get_block_info(&tip.last_block_hash)?.epoch_first_block();
        let current_epoch_first_block_info =
            self.get_block_info(&current_epoch_first_block_hash)?;

        let current_epoch_start = current_epoch_first_block_info.height();
        let current_epoch_length = self.get_epoch_config(&tip.epoch_id)?.epoch_length;
        let current_epoch_estimated_end = current_epoch_start.saturating_add(current_epoch_length);

        // All blocks with height lower than the estimated end are guaranteed to reside in the current epoch.
        // The situation is clear here.
        if (current_epoch_start..current_epoch_estimated_end).contains(&height) {
            return Ok(vec![tip.epoch_id]);
        }

        // If the height is higher than the current epoch's estimated end, then it's
        // not clear in which epoch it'll be. Under normal circumstances it would be
        // in the next epoch, but with missing blocks the current epoch could stretch out
        // past its estimated end, so the height might end up being in the current epoch,
        // even though its height is higher than the estimated end.
        if height >= current_epoch_estimated_end {
            return Ok(vec![tip.epoch_id, tip.next_epoch_id]);
        }

        // Finally try the previous epoch.
        // First and last blocks of the previous epoch are already known, so the situation is clear.
        let prev_epoch_last_block_hash = current_epoch_first_block_info.prev_hash();
        let prev_epoch_last_block_info = self.get_block_info(prev_epoch_last_block_hash)?;
        let prev_epoch_first_block_info =
            self.get_block_info(prev_epoch_last_block_info.epoch_first_block())?;

        // If the current epoch is the epoch after genesis, then the previous
        // epoch contains only the genesis block. This case has to be handled separately
        // because epoch_first_block() points to the dummy block (1111..), which has height 0.
        if tip.epoch_id == EpochId(CryptoHash::default()) {
            let genesis_block_info = prev_epoch_last_block_info;
            if height == genesis_block_info.height() {
                return Ok(vec![*genesis_block_info.epoch_id()]);
            } else {
                return Ok(vec![]);
            }
        }

        if (prev_epoch_first_block_info.height()..=prev_epoch_last_block_info.height())
            .contains(&height)
        {
            return Ok(vec![*prev_epoch_last_block_info.epoch_id()]);
        }

        // The height doesn't belong to any of the epochs around the tip, return an empty Vec.
        Ok(vec![])
    }

    /// Returns the parent shard UID that will be split in the next epoch, if any.
    ///
    /// Compares the shard layout of `epoch_id` with the next epoch's layout (derived from
    /// `last_block_hash`). If they differ, returns the parent shard being split. Returns `None`
    /// if no resharding is pending.
    fn get_resharding_parent_shard_uid(
        &self,
        epoch_id: &EpochId,
        last_block_hash: &CryptoHash,
    ) -> Result<Option<ShardUId>, EpochError> {
        let next_epoch_id = self.get_next_epoch_id(last_block_hash)?;
        let current_layout = self.get_shard_layout(epoch_id)?;
        let next_layout = self.get_shard_layout(&next_epoch_id)?;
        if current_layout == next_layout {
            return Ok(None);
        }
        let split_parent_shard_uids = next_layout.get_split_parent_shard_uids();
        // There should be exactly one shard split when layout changes
        debug_assert!(split_parent_shard_uids.len() == 1);
        Ok(split_parent_shard_uids.into_iter().next())
    }

    /// Get all static shard layouts from the given `latest_protocol_version` (inclusive) back to
    /// `earliest_protocol_version` (or genesis version if `None`), ordered from newest to oldest.
    /// Protocol versions for which dynamic resharding is enabled are skipped.
    fn get_shard_layout_history(
        &self,
        latest_protocol_version: ProtocolVersion,
        earliest_protocol_version: Option<ProtocolVersion>,
    ) -> Vec<ShardLayout>;

    /// Get the shard split to include in the block header, if any.
    ///
    /// This method is expected to be called during the production of the last block of an epoch.
    /// The returned split should be included in the header of the produced block. It will be used
    /// to derive layout for epoch `N+2` (where `N` is the current epoch).
    ///
    /// Parameters:
    ///  - `protocol_version`: protocol version of the current epoch
    ///  - `parent_hash`: hash of the parent of the block being produced
    ///  - `chunk_headers`: chunk headers from the block, used to collect proposed shard splits
    ///
    /// Returns `Some((shard_id, boundary_account))` if a shard split should be scheduled.
    fn get_upcoming_shard_split(
        &self,
        protocol_version: ProtocolVersion,
        parent_hash: &CryptoHash,
        chunk_headers: &[ShardChunkHeader],
    ) -> Result<Option<(ShardId, AccountId)>, EpochError>;
}

/// AccountIds of the chunk producers assigned to `shard_id` in the epoch of `epoch_info` and
/// `shard_layout`, in the epoch's settlement order.
pub fn epoch_chunk_producers_for_shard(
    epoch_info: &EpochInfo,
    shard_layout: &ShardLayout,
    shard_id: ShardId,
) -> Result<Vec<AccountId>, EpochError> {
    let shard_index = shard_layout.get_shard_index(shard_id)?;
    let chunk_producers = epoch_info
        .chunk_producers_settlement()
        .get(shard_index)
        .ok_or_else(|| EpochError::ShardingError(format!("invalid shard id {shard_id}")))?;
    Ok(chunk_producers
        .iter()
        .map(|index| epoch_info.validator_account_id(*index).clone())
        .collect())
}

impl EpochManagerAdapter for EpochManagerHandle {
    fn num_total_parts(&self) -> usize {
        let epoch_manager = self.read();
        let genesis_protocol_version = epoch_manager.config.genesis_protocol_version();
        let seats = epoch_manager
            .config
            .for_protocol_version(genesis_protocol_version)
            .num_block_producer_seats;
        if seats > 1 { seats as usize } else { 2 }
    }

    fn genesis_protocol_version(&self) -> ProtocolVersion {
        let epoch_manager = self.read();
        epoch_manager.config.genesis_protocol_version()
    }

    fn get_block_info(&self, hash: &CryptoHash) -> Result<Arc<BlockInfo>, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_block_info(hash)
    }

    fn get_epoch_config_from_protocol_version(
        &self,
        protocol_version: ProtocolVersion,
    ) -> EpochConfig {
        let epoch_manager = self.read();
        epoch_manager.get_epoch_config(protocol_version)
    }

    fn get_epoch_info(&self, epoch_id: &EpochId) -> Result<Arc<EpochInfo>, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_epoch_info(epoch_id)
    }

    fn get_shard_layout(&self, epoch_id: &EpochId) -> Result<ShardLayout, EpochError> {
        self.read().get_shard_layout(epoch_id)
    }

    fn is_next_block_in_next_epoch(&self, block_info: &BlockInfo) -> Result<bool, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.is_next_block_in_next_epoch(block_info)
    }

    fn is_produced_block_last_in_epoch(
        &self,
        block_height: BlockHeight,
        parent_hash: &CryptoHash,
        last_final_block_hash: &CryptoHash,
    ) -> Result<bool, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.is_produced_block_last_in_epoch(
            block_height,
            parent_hash,
            last_final_block_hash,
        )
    }

    fn is_next_block_possibly_last_in_epoch(
        &self,
        block_height: BlockHeight,
        parent_hash: &CryptoHash,
    ) -> Result<bool, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.is_next_block_possibly_last_in_epoch(block_height, parent_hash)
    }

    fn can_reshard(
        &self,
        block_hash: &CryptoHash,
        min_epochs_between_resharding: NonZeroEpochHeight,
    ) -> Result<bool, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.can_reshard(block_hash, min_epochs_between_resharding)
    }

    fn get_epoch_start_from_epoch_id(&self, epoch_id: &EpochId) -> Result<BlockHeight, EpochError> {
        self.read().store.get_epoch_start(epoch_id)
    }

    fn get_static_shard_layout_for_protocol_version(
        &self,
        protocol_version: ProtocolVersion,
    ) -> Option<ShardLayout> {
        let epoch_manager = self.read();
        epoch_manager.get_epoch_config(protocol_version).static_shard_layout()
    }

    fn get_epoch_id(&self, block_hash: &CryptoHash) -> Result<EpochId, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_epoch_id(block_hash)
    }

    fn get_all_block_producers_settlement(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Arc<[ValidatorStake]>, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_all_block_producers_settlement(epoch_id)
    }

    fn get_epoch_block_producers_ordered(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Vec<ValidatorStake>, EpochError> {
        let epoch_manager = self.read();
        Ok(epoch_manager.get_all_block_producers_ordered(epoch_id)?.to_vec())
    }

    fn get_epoch_block_approvers_ordered(
        &self,
        parent_hash: &CryptoHash,
    ) -> Result<Vec<ApprovalStake>, EpochError> {
        let current_epoch_id = self.get_epoch_id_from_prev_block(parent_hash)?;
        let next_epoch_id = self.get_next_epoch_id_from_prev_block(parent_hash)?;
        let epoch_manager = self.read();
        epoch_manager.get_all_block_approvers_ordered(parent_hash, current_epoch_id, next_epoch_id)
    }

    fn get_epoch_chunk_producers(
        &self,
        epoch_id: &EpochId,
    ) -> Result<Vec<ValidatorStake>, EpochError> {
        let epoch_manager = self.read();
        Ok(epoch_manager.get_all_chunk_producers(epoch_id)?.to_vec())
    }

    fn get_chunk_producer_info_anchored(
        &self,
        anchor: Option<&CryptoHash>,
        chunk_epoch_id: &EpochId,
        height_created: BlockHeight,
        shard_id: ShardId,
    ) -> Result<ValidatorStake, EpochError> {
        // Gate on the CHUNK's epoch. At epoch boundaries where the anchor's
        // epoch predates EarlyKickout activation, the cross-epoch arm below
        // routes to the plain sampler — no DB entry is needed there.
        // TODO(early-kickout): add a cache layer to avoid hitting the DB on every lookup.
        // One option is a large RocksDB memtable for this column.
        let chunk_protocol_version = self.get_epoch_protocol_version(chunk_epoch_id)?;
        if ProtocolFeature::EarlyKickout.enabled(chunk_protocol_version) {
            // `CryptoHash::default()` means no grandparent (chunk at genesis
            // or genesis + 1).
            if let Some(anchor) = anchor.filter(|hash| *hash != &CryptoHash::default()) {
                // Errors with MissingBlock when the anchor is unprocessed.
                let anchor_epoch_id = self.get_epoch_id(anchor)?;
                if &anchor_epoch_id == chunk_epoch_id {
                    let epoch_manager = self.read();
                    let key = get_block_shard_id(anchor, shard_id);
                    return match epoch_manager
                        .store
                        .store_ref()
                        .get_ser::<ValidatorStake>(DBCol::ChunkProducers, &key)
                    {
                        Some(validator) => Ok(validator),
                        None => Err(EpochError::ChunkProducerNotInDB(*anchor, shard_id)),
                    };
                }
                // Anchor in a previous epoch: the chunk is within the first
                // <=2 blocks of its epoch, where the kickout blacklist is
                // provably empty — the plain sampler is exact.
            }
        }
        // Feature off, no anchor, or cross-epoch anchor — plain sampling
        // from the chunk's own epoch.
        let cpk = ChunkProductionKey { epoch_id: *chunk_epoch_id, height_created, shard_id };
        self.get_chunk_producer_info(&cpk)
    }

    fn predict_chunk_producer_info(
        &self,
        tip_hash: &CryptoHash,
        key: &ChunkProductionKey,
    ) -> Result<ValidatorStake, EpochError> {
        let protocol_version = self.get_epoch_protocol_version(&key.epoch_id)?;
        if !ProtocolFeature::EarlyKickout.enabled(protocol_version) {
            return self.get_chunk_producer_info(key);
        }
        if tip_hash == &CryptoHash::default() {
            return self.get_chunk_producer_info(key);
        }
        let Ok(tip_info) = self.get_block_info(tip_hash) else {
            return self.get_chunk_producer_info(key);
        };
        if tip_info.epoch_id() != &key.epoch_id {
            return self.get_chunk_producer_info(key);
        }
        if key.height_created == tip_info.height() + 1
            && self.get_epoch_id_from_prev_block(tip_hash).ok().as_ref() == Some(&key.epoch_id)
        {
            if let Ok(validator) =
                self.get_chunk_producer_info_from_prev_block(tip_hash, key.shard_id)
            {
                return Ok(validator);
            }
        }
        let epoch_manager = self.read();
        let epoch_info = epoch_manager.get_epoch_info(&key.epoch_id)?;
        let shard_layout = epoch_manager.get_shard_layout(&key.epoch_id)?;
        let computed = epoch_manager.get_epoch_start_height_from_info(&tip_info).and_then(
            |epoch_start_height| {
                let anchor = Anchor {
                    hash: *tip_hash,
                    height: tip_info.height(),
                    final_hash: *tip_info.last_final_block_hash(),
                    final_height: tip_info.last_finalized_height(),
                    epoch_start_height,
                };
                let epoch = AnchorEpoch {
                    epoch_id: &key.epoch_id,
                    epoch_info: epoch_info.as_ref(),
                    shard_layout: &shard_layout,
                };
                epoch_manager.chunk_producer_blacklist_at_anchor(&anchor, &epoch)
            },
        );
        let validator_id = match computed {
            Ok(computed) => {
                let empty = HashSet::new();
                let shard_blacklist = computed.blacklist.get(&key.shard_id).unwrap_or(&empty);
                epoch_info.sample_chunk_producer_excluding(
                    &shard_layout,
                    key.shard_id,
                    key.height_created,
                    shard_blacklist,
                )
            }
            Err(_) => {
                epoch_info.sample_chunk_producer(&shard_layout, key.shard_id, key.height_created)
            }
        };
        let Some(validator_id) = validator_id else {
            return Err(EpochError::ChunkProducerSelectionError(format!(
                "Invalid shard {} for height {}",
                key.shard_id, key.height_created,
            )));
        };
        Ok(epoch_info.get_validator(validator_id))
    }

    #[cfg(feature = "test_features")]
    fn get_chunk_producer_blacklist(
        &self,
        anchor_hash: &CryptoHash,
    ) -> Result<HashMap<ShardId, HashSet<ValidatorId>>, EpochError> {
        // The anchor's own epoch, matching the row writer's gate and sample epoch.
        let epoch_id = self.get_epoch_id(anchor_hash)?;
        let protocol_version = self.get_epoch_protocol_version(&epoch_id)?;
        if !ProtocolFeature::EarlyKickout.enabled(protocol_version) {
            return Ok(HashMap::new());
        }
        // Like `write_chunk_producer_rows`, compute the blacklist from the stats up to the
        // anchor's last final block, via the shared helper, so this live read agrees with the
        // stored row. Read-guard methods directly; adapter methods would re-take `self.read()`
        // and deadlock.
        let epoch_manager = self.read();
        let anchor_info = epoch_manager.get_block_info(anchor_hash)?;
        let anchor = Anchor {
            hash: *anchor_hash,
            height: anchor_info.height(),
            final_hash: *anchor_info.last_final_block_hash(),
            final_height: anchor_info.last_finalized_height(),
            epoch_start_height: epoch_manager.get_epoch_start_height_from_info(&anchor_info)?,
        };
        let epoch_info = epoch_manager.get_epoch_info(&epoch_id)?;
        let shard_layout = epoch_manager.get_shard_layout(&epoch_id)?;
        let epoch = AnchorEpoch {
            epoch_id: &epoch_id,
            epoch_info: epoch_info.as_ref(),
            shard_layout: &shard_layout,
        };
        Ok(epoch_manager.chunk_producer_blacklist_at_anchor(&anchor, &epoch)?.blacklist.clone())
    }

    fn get_chunk_validator_assignments(
        &self,
        epoch_id: &EpochId,
        shard_id: ShardId,
        height: BlockHeight,
    ) -> Result<Arc<ChunkValidatorAssignments>, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_chunk_validator_assignments(epoch_id, shard_id, height)
    }

    fn get_validator_info(
        &self,
        epoch_id: ValidatorInfoIdentifier,
    ) -> Result<EpochValidatorInfo, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_validator_info(epoch_id)
    }

    fn record_block_info(
        &self,
        block_info: BlockInfo,
        random_value: CryptoHash,
    ) -> Result<EpochManagerUpdate, EpochError> {
        let mut epoch_manager = self.write();
        epoch_manager.record_block_info(block_info, random_value.0)
    }

    fn init_after_epoch_sync(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        prev_epoch_first_block_info: &BlockInfo,
        prev_epoch_prev_last_block_info: &BlockInfo,
        prev_epoch_last_block_info: &BlockInfo,
        prev_epoch_id: &EpochId,
        prev_epoch_info: &EpochInfo,
        epoch_id: &EpochId,
        epoch_info: &EpochInfo,
        next_epoch_id: &EpochId,
        next_epoch_info: &EpochInfo,
    ) {
        let mut epoch_manager = self.write();
        epoch_manager.init_after_epoch_sync(
            store_update,
            prev_epoch_first_block_info,
            prev_epoch_prev_last_block_info,
            prev_epoch_last_block_info,
            prev_epoch_id,
            prev_epoch_info,
            epoch_id,
            epoch_info,
            next_epoch_id,
            next_epoch_info,
        );
    }

    fn write_chunk_producer_rows_after_epoch_sync(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        block_info: &BlockInfo,
        epoch_info: &EpochInfo,
    ) -> Result<(), EpochError> {
        self.read().write_first_block_chunk_producer_rows(store_update, block_info, epoch_info)
    }

    fn set_aggregated_epoch_stats_after_epoch_sync(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        block_info: &BlockInfo,
        prev_block_info: &BlockInfo,
        epoch_info: &EpochInfo,
    ) -> Result<(), EpochError> {
        self.read().set_aggregated_epoch_stats_for_first_block(
            store_update,
            block_info,
            prev_block_info,
            epoch_info,
        )
    }

    fn set_aggregated_epoch_stats_for_stored_blocks(
        &self,
        store_update: &mut EpochStoreUpdateAdapter,
        block_hashes: &[CryptoHash],
    ) -> Result<(), EpochError> {
        let epoch_manager = self.read();
        let mut last_computed_stats = None;
        for block_hash in block_hashes {
            let block_info = epoch_manager.get_block_info(block_hash)?;
            let prev_block_info = epoch_manager.get_block_info(block_info.prev_hash())?;
            let stats = epoch_manager.compute_aggregated_epoch_stats_with_parent(
                &block_info,
                &prev_block_info,
                last_computed_stats.take(),
            )?;
            store_update.set_aggregated_epoch_stats(block_hash, &stats);
            last_computed_stats = Some(stats);
        }
        Ok(())
    }

    fn get_shard_layout_history(
        &self,
        latest_protocol_version: ProtocolVersion,
        earliest_protocol_version: Option<ProtocolVersion>,
    ) -> Vec<ShardLayout> {
        let epoch_manager = self.read();
        epoch_manager.get_shard_layout_history(latest_protocol_version, earliest_protocol_version)
    }

    fn get_upcoming_shard_split(
        &self,
        protocol_version: ProtocolVersion,
        parent_hash: &CryptoHash,
        chunk_headers: &[ShardChunkHeader],
    ) -> Result<Option<(ShardId, AccountId)>, EpochError> {
        let epoch_manager = self.read();
        epoch_manager.get_upcoming_shard_split(protocol_version, parent_hash, chunk_headers)
    }
}
