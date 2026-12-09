pub mod chunk_executor_actor;
pub mod chunk_validator_actor;
pub mod data_distributor_actor;
mod data_distributor_wire;
pub mod data_manager;
pub mod timer;

#[cfg(test)]
mod tests;

use near_epoch_manager::EpochManagerAdapter;
use near_primitives::errors::EpochError;
use near_primitives::types::{AccountId, EpochId, ShardId};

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
