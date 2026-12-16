use crate::Chain;
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_primitives::block::Tip;
use near_store::adapter::StoreAdapter as _;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::flat::{FlatStorageManager, FlatStorageStatus};
use std::sync::Arc;

/// The tip whose epoch's shards a starting node opens: the head, or under spice the execution head
/// while it trails the head across a split whose parent's flat storage is not split yet. The node
/// then still applies the parent's last blocks and splits it, while the head's epoch has only the
/// children.
pub(crate) fn tip_for_shards_on_startup(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
) -> Result<Arc<Tip>, Error> {
    let head = chain_store.head()?;
    let execution_head = match chain_store.spice_execution_head() {
        Ok(execution_head) => execution_head,
        Err(Error::DBNotFoundErr(_)) => return Ok(head),
        Err(err) => return Err(err),
    };
    // An execution head above the head does not trail it: `undo-block` rewinds only the head,
    // leaving the execution head on the block it removed.
    if execution_head.epoch_id == head.epoch_id || execution_head.height > head.height {
        return Ok(head);
    }
    let Some(parent_shard_uid) = epoch_manager.get_resharding_parent_shard_uid(
        &execution_head.epoch_id,
        &execution_head.last_block_hash,
    )?
    else {
        return Ok(head);
    };
    match chain_store.flat_store().get_flat_storage_status(parent_shard_uid) {
        FlatStorageStatus::Ready(_) => Ok(execution_head),
        FlatStorageStatus::Disabled
        | FlatStorageStatus::Empty
        | FlatStorageStatus::Creation(_)
        | FlatStorageStatus::Resharding(_) => Ok(head),
    }
}

impl Chain {
    pub fn init_flat_storage(&self) -> Result<(), Error> {
        let chain_head =
            tip_for_shards_on_startup(self.chain_store(), self.epoch_manager.as_ref())?;
        let flat_storage_manager = self.runtime_adapter.get_flat_storage_manager();
        init_flat_storage_for_current_epoch(
            &chain_head,
            self.epoch_manager.as_ref(),
            &flat_storage_manager,
        )?;

        // Create flat storage for the shards in the next epoch. This only
        // matters during resharding where the shards in the next epoch are
        // different than in the current epoch. The flat storage for the
        // children shards is initially created at the end of the resharding.
        // This method here is only needed when the node is restarted after
        // resharding is finished but before switching to the new shard layout.
        init_flat_storage_for_next_epoch(
            &chain_head,
            self.epoch_manager.as_ref(),
            &flat_storage_manager,
        )?;

        Ok(())
    }
}

fn init_flat_storage_for_current_epoch(
    chain_head: &Tip,
    epoch_manager: &dyn EpochManagerAdapter,
    flat_storage_manager: &FlatStorageManager,
) -> Result<(), Error> {
    let epoch_id = &chain_head.epoch_id;
    tracing::trace!(target: "chain", ?epoch_id, "init flat storage for the current epoch");

    let shard_ids = epoch_manager.shard_ids(epoch_id)?;
    for shard_id in shard_ids {
        let shard_uid = shard_id_to_uid(epoch_manager, shard_id, &chain_head.epoch_id)?;
        let status = flat_storage_manager.get_flat_storage_status(shard_uid);
        match status {
            FlatStorageStatus::Ready(_) => {
                flat_storage_manager.create_flat_storage_for_shard(shard_uid).unwrap();
            }
            FlatStorageStatus::Creation(_) => {
                panic!("Flat storage creation is no longer supported");
            }
            FlatStorageStatus::Empty | FlatStorageStatus::Disabled => {}
            FlatStorageStatus::Resharding(_status) => {
                panic!("Call flat storage resume resharding operation first!!");
            }
        }
    }
    Ok(())
}

fn init_flat_storage_for_next_epoch(
    chain_head: &Tip,
    epoch_manager: &dyn EpochManagerAdapter,
    flat_storage_manager: &FlatStorageManager,
) -> Result<(), Error> {
    if !epoch_manager.will_shard_layout_change(&chain_head.last_block_hash)? {
        return Ok(());
    }

    let next_epoch_id = &chain_head.next_epoch_id;
    tracing::trace!(target: "chain", ?next_epoch_id, "init flat storage for the next epoch");

    let shard_ids = epoch_manager.shard_ids(next_epoch_id)?;
    for shard_id in shard_ids {
        let shard_uid = shard_id_to_uid(epoch_manager, shard_id, next_epoch_id)?;
        let status = flat_storage_manager.get_flat_storage_status(shard_uid);
        match status {
            FlatStorageStatus::Ready(_) => {
                flat_storage_manager.create_flat_storage_for_shard(shard_uid).unwrap();
            }
            FlatStorageStatus::Creation(_) => {
                panic!("Flat storage creation is no longer supported");
            }
            FlatStorageStatus::Empty | FlatStorageStatus::Disabled => {}
            FlatStorageStatus::Resharding(_) => {
                // The flat storage for children shards will be created
                // separately in the resharding process.
            }
        }
    }
    Ok(())
}
