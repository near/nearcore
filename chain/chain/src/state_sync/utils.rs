use crate::chain::VerifyBlockHashAndSignatureResult;
use crate::spice::core::{CertificationWindow, certification_window};
use crate::types::BlockHeader;
use crate::{Chain, ChainStoreAccess, ChainStoreUpdate, byzantine_assert};
use borsh::BorshDeserialize;
use near_chain_primitives::error::Error;
use near_primitives::block::{Block, Tip};
use near_primitives::hash::CryptoHash;
use near_primitives::types::{BlockHeight, EpochHeight, EpochId};
use near_primitives::utils::MaybeValidated;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::{DBCol, Store, StoreUpdate};
use std::sync::Arc;

fn get_state_sync_new_chunks(store: &Store, block_hash: &CryptoHash) -> Option<Vec<u8>> {
    store.get_ser(DBCol::StateSyncNewChunks, block_hash.as_ref())
}

fn iter_state_sync_hashes_keys<'a>(store: &'a Store) -> impl Iterator<Item = EpochId> + 'a {
    store
        .iter(DBCol::StateSyncHashes)
        .map(|(k, _v)| EpochId::try_from_slice(&k).expect("borsh deserialization should not fail"))
}

/// Saves new chunk info and returns whether there are at least 2 chunks per shard in the epoch for header.prev_hash()
fn save_epoch_new_chunks<T: ChainStoreAccess>(
    chain_store: &T,
    store_update: &mut StoreUpdate,
    header: &BlockHeader,
) -> bool {
    let Some(mut num_new_chunks) =
        get_state_sync_new_chunks(&chain_store.store(), header.prev_hash())
    else {
        // This might happen in the case of epoch sync where we save individual headers without having all
        // headers that belong to the epoch.
        return false;
    };

    // This shouldn't happen because block headers in the same epoch should have chunks masks
    // of the same length, but we log it here in case it happens for some reason. We return false because if this
    // happens, it's some bug in this state sync logic, because the chunk mask length of headers are checked when
    // they're verified. So in this case we shouldn't fail to commit this store update and store this block header
    if num_new_chunks.len() != header.chunk_mask().len() {
        tracing::error!(
            block_hash=%header.hash(), chunk_mask_len=%header.chunk_mask().len(), stored_len=%num_new_chunks.len(),
            "block header's chunk mask not of the same length as stored value in DBCol::StateSyncNewChunks",
        );
        return false;
    }

    let done = every_shard_has_enough_new_chunks(&num_new_chunks);

    count_new_chunks(&mut num_new_chunks, header);

    store_update.set_ser(DBCol::StateSyncNewChunks, header.hash().as_ref(), &num_new_chunks);
    done
}

fn on_new_epoch(store_update: &mut StoreUpdate, header: &BlockHeader) {
    let num_new_chunks = vec![0u8; header.chunk_mask().len()];
    store_update.set_ser(DBCol::StateSyncNewChunks, header.hash().as_ref(), &num_new_chunks);
}

fn remove_old_epochs(
    store: &Store,
    store_update: &mut StoreUpdate,
    header: &BlockHeader,
    prev_header: &BlockHeader,
) {
    let min_epoch_height_to_keep = cloud_head_epoch_height(store);
    for epoch_id in iter_state_sync_hashes_keys(store) {
        if &epoch_id != header.epoch_id() && &epoch_id != prev_header.epoch_id() {
            if should_keep_sync_hash(store, &epoch_id, min_epoch_height_to_keep) {
                continue;
            }
            store_update.delete(DBCol::StateSyncHashes, epoch_id.as_ref());
        }
    }
}

/// Returns true if the sync hash for this epoch should be kept because the
/// cloud archival writer hasn't consumed it yet.
fn should_keep_sync_hash(
    store: &Store,
    epoch_id: &EpochId,
    min_epoch_height_to_keep: Option<EpochHeight>,
) -> bool {
    let Some(min_height) = min_epoch_height_to_keep else {
        return false;
    };
    let Ok(epoch_info) = store.epoch_store().get_epoch_info(epoch_id) else {
        return false;
    };
    epoch_info.epoch_height() >= min_height
}

/// Returns the epoch height of the latest fully-archived epoch, if cloud archival is active.
fn cloud_head_epoch_height(store: &Store) -> Option<EpochHeight> {
    let prev_epoch_end = store.cloud_archival_store().writer_prev_epoch_end()?;
    let block_info = store.epoch_store().get_block_info(&prev_epoch_end).ok()?;
    let epoch_info = store.epoch_store().get_epoch_info(block_info.epoch_id()).ok()?;
    Some(epoch_info.epoch_height())
}

/// A shard's state at the sync block is reachable once the epoch holds this many new chunks
/// in it, which is what makes the sync block the one to sync from.
const NEW_CHUNKS_PER_SHARD: u8 = 2;

/// Adds a header's new chunks to a running per-shard count, which stops at the threshold.
fn count_new_chunks(num_new_chunks: &mut [u8], header: &BlockHeader) {
    for (num_new_chunks, new_chunk) in num_new_chunks.iter_mut().zip(header.chunk_mask().iter()) {
        if *new_chunk && *num_new_chunks < NEW_CHUNKS_PER_SHARD {
            *num_new_chunks += 1;
        }
    }
}

/// Whether every shard reached the threshold.
fn every_shard_has_enough_new_chunks(num_new_chunks: &[u8]) -> bool {
    num_new_chunks.iter().all(|num_chunks| *num_chunks >= NEW_CHUNKS_PER_SHARD)
}

fn has_enough_new_chunks(store: &Store, block_hash: &CryptoHash) -> Option<bool> {
    let Some(num_new_chunks) = get_state_sync_new_chunks(store, block_hash) else {
        // This might happen in the case of epoch sync where we save individual headers without having all
        // headers that belong to the epoch.
        return None;
    };
    Some(every_shard_has_enough_new_chunks(&num_new_chunks))
}

/// The epoch's first block, walking back along the final chain from `last_final`, which must
/// belong to `epoch_id`. `None` when a header on that walk is missing. The chain holds every
/// header between a final block and the start of its epoch, so a missing one means the store
/// is inconsistent.
fn first_block_of_epoch<T: ChainStoreAccess>(
    chain_store: &T,
    last_final: Arc<BlockHeader>,
    epoch_id: &EpochId,
) -> Option<Arc<BlockHeader>> {
    let mut first = last_final;
    loop {
        let Some(prev) = chain_store.get_block_header_if_exists(first.prev_hash()) else {
            tracing::error!(
                target: "state_sync",
                ?epoch_id,
                missing_header_hash = ?first.prev_hash(),
                "header missing on the walk to the epoch's first block, no sync hash recorded",
            );
            return None;
        };
        if prev.epoch_id() != epoch_id || prev.height() == chain_store.get_genesis_height() {
            return Some(first);
        }
        first = prev;
    }
}

/// Records the epoch's first block as the sync hash, once it is final.
///
/// The non-spice rule below waits for two new chunks in every shard, because a chunk that is
/// missing leaves that shard's state trailing the previous epoch, so an earlier block would
/// not be a well-defined anchor for every shard. Spice blocks can miss chunks too, but the
/// chunk executor applies every shard at every block and treats a missing chunk as an empty
/// one - no transactions, incoming receipts still processed. So every shard advances at every
/// height, and every (block, shard) gets an execution result that a later block certifies.
/// That leaves nothing for the non-spice rule to protect against: the epoch's first block is
/// the earliest well-defined anchor, and state sync no longer waits several blocks into the
/// epoch. If spice ever stops executing missing chunks, this rule has to change with it.
///
/// Finality still matters: the sync hash must not move under a reorg, so the block is recorded
/// only once `last_final_block` has reached this epoch.
fn on_new_spice_header<T: ChainStoreAccess>(
    chain_store: &T,
    store_update: &mut StoreUpdate,
    header: &BlockHeader,
) {
    let epoch_id = header.epoch_id();
    let Some(last_final) = chain_store.get_block_header_if_exists(header.last_final_block()) else {
        return;
    };
    if last_final.epoch_id() != epoch_id {
        // Finality has not reached this epoch yet, so its first block is not final.
        return;
    }
    if last_final.height() == chain_store.get_genesis_height() {
        return;
    }
    let Some(first) = first_block_of_epoch(chain_store, last_final, epoch_id) else {
        return;
    };
    store_update.set_ser(DBCol::StateSyncHashes, epoch_id.as_ref(), first.hash());
    store_update.delete_all(DBCol::StateSyncNewChunks);
}

/// Save num new chunks info and store the state sync hash if it has been found. We store it only
/// once it becomes final.
/// This should only be called if DBCol::StateSyncHashes does not yet have an entry for header.epoch_id().
/// The logic should still be correct if it is, but it's unnecessary and will waste a lot of time if called
/// on a header far away from the epoch start.
fn on_new_header<T: ChainStoreAccess>(
    chain_store: &T,
    store_update: &mut StoreUpdate,
    header: &BlockHeader,
) {
    if header.is_spice() {
        return on_new_spice_header(chain_store, store_update, header);
    }

    let done = save_epoch_new_chunks(chain_store, store_update, header);
    if !done {
        return;
    }

    // Now check if the sync hash is known and finalized. The sync hash is the block after the first block with at least 2
    // chunks per shard in the epoch. Note that we cannot just check if the current header.last_final_block() is the sync
    // hash, because even though this function is called for each header, it is not guaranteed that we'll see every block
    // by checking header.last_final_block(), because it is possible for the final block to jump by more than one upon a new
    // head update. So here we iterate backwards until we find it, if it exists yet.

    let epoch_id = header.epoch_id();
    let last_final_hash = header.last_final_block();

    let Some(mut sync) = chain_store.get_block_header_if_exists(last_final_hash) else {
        return;
    };
    loop {
        let Some(sync_prev) = chain_store.get_block_header_if_exists(sync.prev_hash()) else {
            return;
        };
        if sync_prev.epoch_id() != epoch_id
            || sync_prev.height() == chain_store.get_genesis_height()
        {
            return;
        }
        if has_enough_new_chunks(&chain_store.store(), sync_prev.hash()) != Some(true) {
            return;
        }

        let Some(sync_prev_prev) = chain_store.get_block_header_if_exists(sync_prev.prev_hash())
        else {
            return;
        };
        let Some(prev_prev_done) =
            has_enough_new_chunks(&chain_store.store(), sync_prev_prev.hash())
        else {
            return;
        };

        if !prev_prev_done {
            // `sync_prev_prev` doesn't have enough new chunks, and `sync_prev` does, meaning `sync` is the first final
            // valid sync block
            store_update.set_ser(DBCol::StateSyncHashes, epoch_id.as_ref(), sync.hash());
            store_update.delete_all(DBCol::StateSyncNewChunks);
            return;
        }
        sync = sync_prev;
    }
}

/// The epoch's sync block derived from its own blocks, for a store that never recorded it.
/// `update_sync_hashes` skips a header whose prev is absent, so a node that took the epoch's
/// headers out of order carries no row however far its final head runs.
///
/// Applies the same rule as `save_epoch_new_chunks`, counting from the epoch's first block to
/// its last, and stops at the final head, above which a block can still be dropped. `None`
/// while the chain cannot name the block yet. Under spice the rule is just the epoch's first
/// block, so the walk ends immediately.
pub fn derive_epoch_sync_hash(
    chain_store: &ChainStoreAdapter,
    old_epoch_end: &CryptoHash,
) -> Result<Option<CryptoHash>, Error> {
    let final_height = chain_store.final_head()?.height;
    let Some(mut block_hash) = next_final_block(chain_store, old_epoch_end, final_height)? else {
        return Ok(None);
    };
    let first_header = chain_store.get_block_header(&block_hash)?;
    let epoch_id = *first_header.epoch_id();
    if first_header.is_spice() {
        // Spice takes the epoch's first block, and `next_final_block` already held it to the
        // final head. See `on_new_spice_header`.
        return Ok(Some(block_hash));
    }
    // The epoch's first block counts as none, whatever its own mask says, which is what
    // `on_new_epoch` stores for it.
    let mut num_new_chunks = vec![0u8; first_header.chunk_mask().len()];
    while let Some(next_hash) = next_final_block(chain_store, &block_hash, final_height)? {
        block_hash = next_hash;
        let header = chain_store.get_block_header(&block_hash)?;
        // The count belongs to one epoch, so an epoch that ends without covering every
        // shard has no sync block, the same as `on_new_epoch` resetting the count.
        if header.epoch_id() != &epoch_id {
            return Ok(None);
        }
        count_new_chunks(&mut num_new_chunks, &header);
        if every_shard_has_enough_new_chunks(&num_new_chunks) {
            // This block is the first to reach the threshold, and the sync block is the
            // one after it.
            return next_final_block(chain_store, &block_hash, final_height);
        }
    }
    Ok(None)
}

/// The block after `block_hash`, while `block_hash` is below the final head. The chain always
/// holds the block after a final one, and above the final head a block can still be dropped, so
/// two nodes would read different ones.
fn next_final_block(
    chain_store: &ChainStoreAdapter,
    block_hash: &CryptoHash,
    final_height: BlockHeight,
) -> Result<Option<CryptoHash>, Error> {
    if chain_store.get_block_height(block_hash)? >= final_height {
        return Ok(None);
    }
    Ok(Some(chain_store.get_next_block_hash(block_hash)?))
}

/// Updates information in the DB related to calculating the correct "sync_hash" for this header's epoch,
/// if it hasn't already been found.
pub(crate) fn update_sync_hashes<T: ChainStoreAccess>(
    chain_store: &T,
    store_update: &mut StoreUpdate,
    header: &BlockHeader,
) {
    let sync_hash = chain_store.get_current_epoch_sync_hash(header.epoch_id());
    if sync_hash.is_some() || header.height() == chain_store.get_genesis_height() {
        return;
    }

    // During epoch sync, we save headers whose prev headers might not exist, so we just do nothing in this case.
    // This means that we might not be able to state sync for this epoch, but for now this is not a problem.
    let Some(prev_header) = chain_store.get_block_header_if_exists(header.prev_hash()) else {
        return;
    };

    if prev_header.height() == chain_store.get_genesis_height() {
        on_new_epoch(store_update, header);
        return;
    }
    if prev_header.epoch_id() != header.epoch_id() {
        // Here we remove any sync hashes stored for old epochs after saving [0,...,0] in the StateSyncNewChunks
        // column for this block. This means we will no longer remember sync hashes for these old epochs, which
        // should be fine as we only care to state sync to (and provide state parts for) the latest state
        on_new_epoch(store_update, header);
        remove_old_epochs(&chain_store.store(), store_update, header, &prev_header);
        return;
    }

    on_new_header(chain_store, store_update, header)
}

/// Returns whether `tip.last_block_hash` is the block that will appear immediately before the "sync_hash" block.
/// That is, whether it is going to be the prev_hash of the "sync_hash" block, when it is found.
///
/// `tip.last_block_hash` is the prev_hash of the future "sync_hash" block iff it is the first block for which the
/// number of new chunks in the epoch in each shard is at least 2
///
/// This function can only return true before we save the "sync_hash" block to the `StateSyncHashes` column,
/// because it relies on data stored in the `StateSyncNewChunks` column, which is cleaned up after that.
///
/// This is used when making state snapshots, because in that case we don't need to wait for the "sync_hash"
/// block to be finalized to take a snapshot of the state as of its prev prev block
pub(crate) fn is_sync_prev_hash(chain_store: &ChainStoreAdapter, tip: &Tip) -> Result<bool, Error> {
    // Usually, if we're returning true from this function, this call to get_current_epoch_sync_hash()
    // will return None because we're calling it during block preprocessing and the sync hash hasn't been
    // found yet. But we still need to check this because it's possible that the sync hash was found
    // during header sync, in which case the contents of the StateSyncNewChunks column will have been cleared,
    // and the conditions below can't be checked.
    if let Some(sync_hash) = chain_store.get_current_epoch_sync_hash(&tip.epoch_id) {
        let sync_header = chain_store.get_block_header(&sync_hash)?;
        return Ok(sync_header.prev_hash() == &tip.last_block_hash);
    }
    let store = chain_store.store_ref();
    let Some(new_chunks) = get_state_sync_new_chunks(store, &tip.last_block_hash) else {
        return Ok(false);
    };
    let done = new_chunks.iter().all(|num_chunks| *num_chunks >= 2);
    if !done {
        return Ok(false);
    }
    let Some(prev_new_chunks) = get_state_sync_new_chunks(store, &tip.prev_block_hash) else {
        return Ok(false);
    };
    let prev_done = prev_new_chunks.iter().all(|num_chunks| *num_chunks >= 2);
    Ok(!prev_done)
}

impl Chain {
    /// Find the hash that should be used as the reference point when requesting state sync
    /// headers and parts from other nodes for the epoch the block with hash `block_hash` belongs to.
    /// If syncing to the state of that epoch (the new way), this block hash might not yet be known,
    /// in which case this returns None. If syncing to the state of the previous epoch (the old way),
    /// it's the hash of the first block in that epoch.
    pub fn get_sync_hash(&self, block_hash: &CryptoHash) -> Result<Option<CryptoHash>, Error> {
        if block_hash == self.genesis().hash() {
            // We shouldn't be trying to sync state from before the genesis block
            return Ok(None);
        }
        let header = self.get_block_header(block_hash)?;
        Ok(self.chain_store.get_current_epoch_sync_hash(header.epoch_id()))
    }

    /// Whether this node's header chain shows the chunks of the sync block `sync_hash` certified
    /// by a final block.
    ///
    /// Always `true` without spice.
    pub fn is_sync_block_certified_by_final_block(
        &self,
        sync_hash: &CryptoHash,
    ) -> Result<bool, Error> {
        let sync_header = self.get_block_header(sync_hash)?;
        if !sync_header.is_spice() {
            return Ok(true);
        }
        let header_head = self.get_block_header(&self.header_head()?.last_block_hash)?;

        Ok(self.chain_store.get_block_header_if_exists(header_head.last_final_block()).is_some_and(
            |last_final| {
                last_final.prev_last_certified_block_epoch_id() == Some(sync_header.epoch_id())
            },
        ))
    }

    /// Select the block hash we are using to sync state. It will sync with the state before applying the
    /// content of such block.
    pub fn find_sync_hash(&self) -> Result<Option<CryptoHash>, Error> {
        let header_head = self.header_head()?;
        let sync_hash = match self.get_sync_hash(&header_head.last_block_hash)? {
            Some(h) => h,
            None => return Ok(None),
        };

        let genesis_hash = self.genesis().hash();
        tracing::trace!(
            target: "sync",
            ?header_head,
            ?sync_hash,
            ?genesis_hash,
            "find_sync_hash");
        assert_ne!(&sync_hash, genesis_hash);
        Ok(Some(sync_hash))
    }

    /// Processes a block received while the node is in state sync: checks whether it is one of
    /// the needed blocks (the sync block, its prev block, or an extra block before prev),
    /// validates it, and stores it.
    ///
    /// Returns `Err(Error::InvalidSignature)` if the block body hash or signature is invalid.
    pub fn receive_state_sync_block(
        &mut self,
        sync_hash: &CryptoHash,
        block: Arc<Block>,
    ) -> Result<(), Error> {
        let Ok(header) = self.get_block_header(sync_hash) else {
            return Ok(());
        };

        let block: MaybeValidated<Arc<Block>> = block.into();
        let block_hash = *block.hash();
        let prev_hash = *header.prev_hash();

        let is_sync_block = block_hash == *sync_hash;
        let is_prev_block = block_hash == prev_hash;
        if !is_sync_block && !is_prev_block {
            let extra_block_hashes =
                self.get_extra_sync_block_hashes(&prev_hash).inspect_err(|err| {
                    // State sync requests the block again once the error is gone.
                    tracing::error!(target: "sync", ?err, ?block_hash, "cannot get extra sync block hashes, dropping block");
                })?;
            tracing::trace!(target: "sync", ?extra_block_hashes, "receive_state_sync_block: extra block hashes for state sync");
            if !extra_block_hashes.contains(&block_hash) {
                return Ok(());
            }
        }

        match self.verify_block_hash_and_signature(&block)? {
            VerifyBlockHashAndSignatureResult::Correct => {}
            VerifyBlockHashAndSignatureResult::Incorrect => {
                byzantine_assert!(false);
                tracing::debug!(target: "client", ?block_hash, "block body hash or signature does not match the header during state sync");
                return Err(Error::InvalidSignature);
            }
            VerifyBlockHashAndSignatureResult::CannotVerifyBecauseBlockIsOrphan => {
                tracing::trace!(target: "client", ?block_hash, "cannot verify block during state sync, the parent block is missing");
                return Ok(());
            }
        }
        if let Err(err) = self.validate_block(&block) {
            if err.is_bad_data() {
                byzantine_assert!(false);
            }
            return Err(err);
        }

        tracing::trace!(target: "sync", ?block_hash, is_sync_block, "state sync - save block");
        if is_sync_block {
            self.save_state_sync_block(block);
            return Ok(());
        }

        if self.chain_store.block_exists(&block_hash) {
            return Ok(());
        }
        let mut chain_store_update = ChainStoreUpdate::new(&mut self.chain_store);
        // Save the block and, for extra blocks before `prev_hash`, increment its refcount in the
        // same store update. `prev_hash` gets referenced later when the sync block is processed,
        // whereas extra blocks are only kept alive for incoming receipt collection and state
        // finalization.
        if !is_prev_block {
            chain_store_update.inc_block_refcount(&block_hash);
        }
        chain_store_update.save_block(block.into_inner());
        chain_store_update.commit();
        Ok(())
    }

    /// Returns the hashes of all extra blocks which must be downloaded for state sync.
    /// Excludes the sync hash block and its prev block.
    ///
    /// For each shard, the node needs blocks going back to (and including)
    /// the last new chunk before the sync hash block, to be used in:
    ///
    ///  - set_state_finalize upon completing state sync
    ///  - collect_incoming_receipts_from_chunks when processing blocks after state sync
    ///
    /// Under spice it returns the certification window instead.
    ///
    /// Gaps that are expected while the sync blocks are still downloading give
    /// a short list: an empty list while the sync prev block is missing, and a
    /// window that ends at the first missing block body under spice. The node
    /// downloads the missing block and calls this method again. Any other
    /// error, such as a missing header or a store error, is returned.
    pub fn get_extra_sync_block_hashes(
        &self,
        sync_prev_hash: &CryptoHash,
    ) -> Result<Vec<CryptoHash>, Error> {
        // Get the sync prev block. It's possible that the block is not yet available.
        // It's ok because we will retry this method later.
        let sync_prev_block = match self.get_block(&sync_prev_hash) {
            Ok(block) => block,
            Err(Error::DBNotFoundErr(_)) => return Ok(vec![]),
            Err(err) => return Err(err),
        };

        if sync_prev_block.header().is_spice() {
            return self.get_spice_certification_window_hashes(&sync_prev_block);
        }

        let Some(min_height_included) = sync_prev_block.chunks().min_height_included() else {
            tracing::debug!(target: "sync", ?sync_prev_hash, "cannot find the min block height to sync from");
            return Ok(vec![]);
        };

        let mut extra_block_hashes = vec![];
        let mut next_hash = *sync_prev_block.header().prev_hash();
        loop {
            // The node has the headers of all blocks before the sync block, so
            // a missing header here is an error, not a block still to download.
            let next_header = self.get_block_header(&next_hash)?;

            if next_header.height() < min_height_included {
                break;
            }
            extra_block_hashes.push(next_hash);
            // Genesis has no prev block, so the walk ends here.
            if next_header.is_genesis() {
                break;
            }

            next_hash = *next_header.prev_hash();
        }
        Ok(extra_block_hashes)
    }

    fn get_spice_certification_window_hashes(
        &self,
        sync_prev_block: &Block,
    ) -> Result<Vec<CryptoHash>, Error> {
        let window = certification_window(
            &self.chain_store.store().chain_store(),
            self.epoch_manager.as_ref(),
            sync_prev_block.header().prev_hash(),
        )?;
        match window {
            CertificationWindow::Complete(window) => Ok(window),
            // The missing body is downloaded next, and the next walk goes on past it.
            CertificationWindow::MissingBody { mut known, missing } => {
                known.push(missing);
                Ok(known)
            }
        }
    }
}
