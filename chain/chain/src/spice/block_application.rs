use crate::Block;
use crate::metrics::BLOCK_HEIGHT_SPICE_EXECUTION_HEAD;
use crate::types::{RuntimeAdapter, Tip};
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_primitives::block::BlockHeader;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardUId;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};
use std::collections::HashSet;

/// Block-level postprocessing. Owns the entire commit lifecycle because the work
/// straddles the commit boundary, unlike `apply_chunk_postprocessing` which
/// takes `&mut StoreUpdate` and lets the caller commit.
///
/// **Pre-commit phase.** Forward-only writes to `spice_execution_head` and
/// `spice_final_execution_head`, both into one `StoreUpdate` so the heads
/// advance atomically. Forward-only setters make the writes idempotent.
///
/// **Post-commit phase.** Flat-storage advance and memtrie GC. These touch
/// subsystems outside the spice `StoreUpdate` — flat storage commits its own
/// internal updates, memtrie GC mutates an in-memory cache. They must observe
/// the durably-written heads before they run, otherwise a reader between pre-
/// and post-commit would see an inconsistent split. Both ops are idempotent.
///
/// Calling twice on the same block reaches the same end state.
///
/// Both follow the final execution head only for the shards this node has applied up to it. The
/// head waits only on the shards tracked this epoch, so any other shard, like one caught up for
/// the next epoch, can lag behind it. Such a shard follows each final block it applies instead,
/// see `apply_shard_postprocessing`.
///
/// When the final execution head enters a new epoch, it also drops the memtries this node no
/// longer needs, which block processing does at the epoch's first block without spice.
pub fn apply_block_postprocessing(
    runtime_adapter: &dyn RuntimeAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    shard_tracker: &ShardTracker,
    chain_store: &ChainStoreAdapter,
    block: &Block,
) -> Result<(), Error> {
    let prev_final_execution_head = match chain_store.spice_final_execution_head() {
        Ok(head) => Some(head),
        Err(Error::DBNotFoundErr(_)) => None,
        Err(err) => return Err(err),
    };
    let mut store_update = chain_store.store().store_update();
    let new_final = store_update.chain_store_update().update_spice_final_execution_head(block)?;
    store_update
        .chain_store_update()
        .set_spice_execution_head(&Tip::from_header(block.header()))?;
    BLOCK_HEIGHT_SPICE_EXECUTION_HEAD.set(block.header().height() as i64);
    store_update.commit();

    let Some(new_final) = new_final else { return Ok(()) };
    let chunk_store = chain_store.chunk_store();
    let shard_uids_applied_up_to_new_final: Vec<ShardUId> = epoch_manager
        .get_shard_layout_from_prev_block(block.header().prev_hash())?
        .shard_uids()
        .filter(|shard_uid| {
            chunk_store.get_chunk_extra(&new_final.last_block_hash, shard_uid).is_ok()
        })
        .collect();
    update_flat_storage_head(runtime_adapter, &shard_uids_applied_up_to_new_final, &new_final);
    gc_memtrie_roots(runtime_adapter, chain_store, &shard_uids_applied_up_to_new_final, &new_final);
    if prev_final_execution_head.is_none_or(|head| head.epoch_id != new_final.epoch_id) {
        // Every block of the previous epoch is final and applied by now, so keep only the memtries
        // of the shards some block from the final execution head on still applies.
        let shard_uids = shards_tracked_from_final_execution_head(
            chain_store,
            epoch_manager,
            shard_tracker,
            &new_final,
        )?;
        runtime_adapter.get_tries().retain_memtries(&shard_uids.into_iter().collect::<Vec<_>>());
    }
    Ok(())
}

/// The shards this node tracks this or next epoch in any epoch from the final execution head's up
/// to the chain head's: those some canonical block from the final execution head on applies. The
/// tracked shards change only at epoch boundaries, so this looks up one block per epoch.
pub fn shards_tracked_from_final_execution_head(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    shard_tracker: &ShardTracker,
    final_execution_head: &Tip,
) -> Result<HashSet<ShardUId>, Error> {
    let mut shard_uids = HashSet::new();
    let mut block_hash = chain_store.head()?.last_block_hash;
    loop {
        let header = chain_store.get_block_header(&block_hash)?;
        shard_uids.extend(shard_tracker.tracked_shard_uids_this_or_next_epoch(header.prev_hash())?);
        if header.epoch_id() == &final_execution_head.epoch_id
            || header.height() <= final_execution_head.height
        {
            return Ok(shard_uids);
        }
        // The last block of the previous epoch.
        let epoch_first_block = *epoch_manager.get_block_info(&block_hash)?.epoch_first_block();
        block_hash = *chain_store.get_block_header(&epoch_first_block)?.prev_hash();
    }
}

/// Flat-storage advance and memtrie GC for `shard_uid` alone, which has just applied
/// `final_block`, a block at or below the final execution head. The head passed that block without
/// the shard, so `apply_block_postprocessing` left the shard alone, but the block is final: the
/// shard follows it like a caught-up shard does without spice.
pub fn apply_shard_postprocessing(
    runtime_adapter: &dyn RuntimeAdapter,
    chain_store: &ChainStoreAdapter,
    shard_uid: ShardUId,
    final_block: &BlockHeader,
) {
    let final_block = Tip::from_header(final_block);
    update_flat_storage_head(runtime_adapter, &[shard_uid], &final_block);
    gc_memtrie_roots(runtime_adapter, chain_store, &[shard_uid], &final_block);
}

fn update_flat_storage_head(
    runtime_adapter: &dyn RuntimeAdapter,
    shard_uids: &[ShardUId],
    final_execution_head: &Tip,
) {
    // TODO(spice): Evaluate if using block before final_execution_head still
    // makes sense for spice. For now it's used mainly because it's used for
    // updating flat head without spice with the following reasoning: using
    // prev_block_hash should be required for `StateSnapshot` to be able to
    // make snapshot of flat storage at the epoch boundary.
    let new_flat_head = final_execution_head.prev_block_hash;
    // TODO(spice): handle state sync and resharding edge cases when updating
    // flat head.
    if new_flat_head == CryptoHash::default() {
        return;
    }
    let flat_storage_manager = runtime_adapter.get_flat_storage_manager();
    for &shard_uid in shard_uids {
        if flat_storage_manager.get_flat_storage_for_shard(shard_uid).is_none() {
            continue;
        }
        flat_storage_manager.update_flat_storage_for_shard(shard_uid, new_flat_head);
    }
}

fn gc_memtrie_roots(
    runtime_adapter: &dyn RuntimeAdapter,
    chain_store: &ChainStoreAdapter,
    shard_uids: &[ShardUId],
    final_execution_head: &Tip,
) {
    let header = chain_store.get_block_header(&final_execution_head.last_block_hash).unwrap();
    let Some(prev_height) = header.prev_height() else {
        return;
    };
    let tries = runtime_adapter.get_tries();
    for &shard_uid in shard_uids {
        tries.delete_memtrie_roots_up_to_height(shard_uid, prev_height);
    }
}
