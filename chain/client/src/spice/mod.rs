pub mod chunk_executor_actor;
pub mod chunk_validator_actor;
pub mod data_distributor_actor;
mod data_distributor_wire;
pub mod data_manager;
pub mod timer;

#[cfg(test)]
mod tests;

use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::types::{AccountId, BlockHeight, EpochId, ShardId};
use near_store::adapter::chain_store::ChainStoreAdapter;

/// Whether `account_id` is a chunk producer of `shard_id` in `epoch_id`. A shard outside the
/// epoch's layout has no producers in it.
pub(crate) fn produces_shard_in(
    epoch_manager: &dyn EpochManagerAdapter,
    epoch_id: &EpochId,
    shard_id: ShardId,
    account_id: &AccountId,
) -> Result<bool, EpochError> {
    if !epoch_manager.get_shard_layout(epoch_id)?.shard_ids().any(|id| id == shard_id) {
        return Ok(false);
    }
    Ok(epoch_manager.get_epoch_chunk_producers_for_shard(epoch_id, shard_id)?.contains(account_id))
}

/// Hash of the canonical block at `height`; `None` if the canonical chain has none there.
pub(crate) fn canonical_block_hash(
    chain_store: &ChainStoreAdapter,
    height: BlockHeight,
) -> Result<Option<CryptoHash>, Error> {
    match chain_store.get_block_hash_by_height(height) {
        Ok(hash) => Ok(Some(hash)),
        Err(Error::DBNotFoundErr(_)) => Ok(None),
        Err(err) => Err(err),
    }
}
