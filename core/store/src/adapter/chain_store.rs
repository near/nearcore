use super::{StoreAdapter, StoreUpdateAdapter, StoreUpdateHolder};
use crate::db::{GC_STOP_HEIGHT_KEY, SPICE_EXECUTION_HEAD_KEY, SPICE_FINAL_EXECUTION_HEAD_KEY};
use crate::light_client_block::StoredLightClientBlock;
use crate::{
    CHUNK_TAIL_KEY, DBCol, FINAL_HEAD_KEY, FORK_TAIL_KEY, HEAD_KEY, HEADER_HEAD_KEY,
    LARGEST_TARGET_HEIGHT_KEY, Store, StoreUpdate, TAIL_KEY, get_genesis_height,
};
use near_chain_primitives::Error;
use near_primitives::block::{Block, BlockHeader, Tip};
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::PartialMerkleTree;
use near_primitives::receipt::{ProcessedReceiptMetadata, Receipt, ReceiptToTxInfo};
use near_primitives::shard_layout::ShardUId;
use near_primitives::sharding::{ReceiptProof, ShardChunk, ShardProof};
use near_primitives::state_sync::{ShardStateSyncResponseHeader, StateHeaderKey};
use near_primitives::transaction::{ExecutionOutcomeWithProof, TransactionEnvelope};
use near_primitives::types::{BlockHeight, EpochId, NumBlocks, ShardId, SpiceChunkId};
use near_primitives::utils::{
    get_block_shard_id, get_outcome_id_block_hash, get_receipt_proof_key,
    get_receipt_proof_target_shard_prefix, index_to_bytes,
};
use near_primitives::views::LightClientBlockView;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

#[derive(Clone)]
pub struct ChainStoreAdapter {
    store: Store,
    /// Genesis block height, lazily initialized.
    genesis_height: OnceLock<BlockHeight>,
}

impl StoreAdapter for ChainStoreAdapter {
    fn store_ref(&self) -> &Store {
        &self.store
    }
}

impl ChainStoreAdapter {
    pub fn new(store: Store) -> Self {
        Self { store, genesis_height: OnceLock::new() }
    }

    pub fn store_update(&self) -> ChainStoreUpdateAdapter<'static> {
        ChainStoreUpdateAdapter {
            store_update: StoreUpdateHolder::Owned(self.store.store_update()),
        }
    }

    /// Helper method to lazily initialize and retrieve the genesis height.
    fn get_or_init_genesis_height(&self) -> BlockHeight {
        *self.genesis_height.get_or_init(|| {
            get_genesis_height(&self.store).expect("Genesis height not found in storage")
        })
    }

    /// The chain head.
    pub fn head(&self) -> Result<Arc<Tip>, Error> {
        option_to_not_found(self.store.caching_get_ser(DBCol::BlockMisc, HEAD_KEY), "HEAD")
    }

    /// The chain Blocks Tail height.
    pub fn tail(&self) -> BlockHeight {
        self.store
            .get_ser(DBCol::BlockMisc, TAIL_KEY)
            .unwrap_or_else(|| self.get_or_init_genesis_height())
    }

    /// The chain Chunks Tail height.
    pub fn chunk_tail(&self) -> BlockHeight {
        self.store
            .get_ser(DBCol::BlockMisc, CHUNK_TAIL_KEY)
            .unwrap_or_else(|| self.get_or_init_genesis_height())
    }

    /// Tail height of the fork cleaning process.
    pub fn fork_tail(&self) -> BlockHeight {
        self.store
            .get_ser(DBCol::BlockMisc, FORK_TAIL_KEY)
            .unwrap_or_else(|| self.get_or_init_genesis_height())
    }

    /// Head of the header chain (not the same thing as head_header).
    pub fn header_head(&self) -> Result<Arc<Tip>, Error> {
        option_to_not_found(
            self.store.caching_get_ser(DBCol::BlockMisc, HEADER_HEAD_KEY),
            "HEADER_HEAD",
        )
    }

    /// Header of the block at the head of the block chain (not the same thing as header_head).
    pub fn head_header(&self) -> Result<Arc<BlockHeader>, Error> {
        let last_block_hash = self.head()?.last_block_hash;
        option_to_not_found(
            self.store.caching_get_ser(DBCol::BlockHeader, last_block_hash.as_ref()),
            format_args!("BLOCK HEADER: {}", last_block_hash),
        )
    }

    /// The chain final head, as established by block processing. It is monotonically
    /// increasing, with the exception of state sync resetting it back to genesis.
    pub fn final_head(&self) -> Result<Arc<Tip>, Error> {
        option_to_not_found(
            self.store.caching_get_ser(DBCol::BlockMisc, FINAL_HEAD_KEY),
            "FINAL HEAD",
        )
    }

    /// Tip of the last final block as the head's header records it, or [`Self::final_head`]
    /// while the head records none, as genesis and the first blocks after it do.
    ///
    /// Derived from headers, so the block body may not be present.
    pub fn last_final_block_tip(&self) -> Result<Arc<Tip>, Error> {
        let last_final_block = *self.head_header()?.last_final_block();
        if last_final_block == CryptoHash::default() {
            return self.final_head();
        }
        let last_final_header = self.get_block_header(&last_final_block)?;
        Ok(Arc::new(Tip::from_header(last_final_header.as_ref())))
    }

    pub fn spice_final_execution_head(&self) -> Result<Arc<Tip>, Error> {
        option_to_not_found(
            self.store.caching_get_ser(DBCol::BlockMisc, SPICE_FINAL_EXECUTION_HEAD_KEY),
            "SPICE FINAL EXECUTION HEAD",
        )
    }

    pub fn spice_execution_head(&self) -> Result<Arc<Tip>, Error> {
        option_to_not_found(
            self.store.caching_get_ser(DBCol::BlockMisc, SPICE_EXECUTION_HEAD_KEY),
            "SPICE EXECUTION HEAD",
        )
    }

    /// The block that garbage collection counts the epochs to keep back from: the head or, for
    /// spice, the final execution head while it is behind the head. The blocks after it, which this
    /// node may not have applied yet, need the same epochs behind them as the head does without
    /// spice, e.g. for the base blocks of their transactions.
    pub fn gc_head(&self) -> Result<Arc<Tip>, Error> {
        let head = self.head()?;
        match self.spice_final_execution_head() {
            Ok(execution_head) if execution_head.height < head.height => Ok(execution_head),
            Ok(_) | Err(Error::DBNotFoundErr(_)) => Ok(head),
            Err(err) => Err(err),
        }
    }

    /// Largest approval target height sent by us
    pub fn largest_target_height(&self) -> BlockHeight {
        self.store.get_ser(DBCol::BlockMisc, LARGEST_TARGET_HEIGHT_KEY).unwrap_or(0)
    }

    pub fn gc_stop_height(&self) -> BlockHeight {
        self.store
            .get_ser(DBCol::BlockMisc, GC_STOP_HEIGHT_KEY)
            .unwrap_or_else(|| self.get_or_init_genesis_height())
    }

    /// Get full block.
    pub fn get_block(&self, block_hash: &CryptoHash) -> Result<Arc<Block>, Error> {
        option_to_not_found(
            self.store.caching_get_ser(DBCol::Block, block_hash.as_ref()),
            format_args!("BLOCK: {}", block_hash),
        )
    }

    /// Returns a number of references for Block with `block_hash`
    pub fn get_block_refcount(&self, block_hash: &CryptoHash) -> Result<u64, Error> {
        option_to_not_found(
            self.store.get_ser(DBCol::BlockRefCount, block_hash.as_ref()),
            format_args!("BLOCK REFCOUNT: {}", block_hash),
        )
    }

    /// Does this full block exist?
    pub fn block_exists(&self, h: &CryptoHash) -> bool {
        self.store.exists(DBCol::Block, h.as_ref())
    }

    /// Get block header, if stored.
    pub fn get_block_header_if_exists(&self, h: &CryptoHash) -> Option<Arc<BlockHeader>> {
        self.store.caching_get_ser(DBCol::BlockHeader, h.as_ref())
    }

    pub fn get_block_header(&self, h: &CryptoHash) -> Result<Arc<BlockHeader>, Error> {
        option_to_not_found(self.get_block_header_if_exists(h), format_args!("BLOCK HEADER: {}", h))
    }

    pub fn get_block_height(&self, hash: &CryptoHash) -> Result<BlockHeight, Error> {
        if hash == &CryptoHash::default() {
            Ok(self.get_or_init_genesis_height())
        } else {
            Ok(self.get_block_header(hash)?.height())
        }
    }

    pub fn get_previous_header(&self, header: &BlockHeader) -> Result<Arc<BlockHeader>, Error> {
        self.get_block_header(header.prev_hash())
    }

    /// Returns hash of the block on the main chain for given height.
    pub fn get_block_hash_by_height(&self, height: BlockHeight) -> Result<CryptoHash, Error> {
        option_to_not_found(
            self.store.caching_get_ser(DBCol::BlockHeight, &index_to_bytes(height)),
            format_args!("BLOCK HEIGHT: {}", height),
        )
        .map(|v| *v)
    }

    /// Returns a hashmap of epoch id -> set of all blocks got for current (height, epoch_id)
    pub fn get_all_block_hashes_by_height(
        &self,
        height: BlockHeight,
    ) -> Arc<HashMap<EpochId, HashSet<CryptoHash>>> {
        self.store.get_ser(DBCol::BlockPerHeight, &index_to_bytes(height)).unwrap_or_default()
    }

    pub fn get_all_header_hashes_by_height(&self, height: BlockHeight) -> HashSet<CryptoHash> {
        self.store.get_ser(DBCol::HeaderHashesByHeight, &index_to_bytes(height)).unwrap_or_default()
    }

    /// Returns block header from the current chain for given height if present.
    pub fn get_block_header_by_height(
        &self,
        height: BlockHeight,
    ) -> Result<Arc<BlockHeader>, Error> {
        let hash = self.get_block_hash_by_height(height)?;
        self.get_block_header(&hash)
    }

    /// Returns if given block header is on the current chain.
    ///
    /// This is done by fetching header by height and checking that it's the
    /// same one as provided.
    pub fn is_on_current_chain(&self, header: &BlockHeader) -> Result<bool, Error> {
        let chain_header = self.get_block_header_by_height(header.height())?;
        Ok(chain_header.hash() == header.hash())
    }

    pub fn get_next_block_hash(&self, hash: &CryptoHash) -> Result<CryptoHash, Error> {
        option_to_not_found(
            self.store.get_ser(DBCol::NextBlockHashes, hash.as_ref()),
            format_args!("NEXT BLOCK HASH: {}", hash),
        )
    }

    /// The height of the canonical block that includes `chunk`, which the unique ids of its
    /// external calls need. `None` when it holds none, or no block on the canonical chain
    /// includes it: a fork block, or none at all. That block can only be a child of the block
    /// the chunk was made on.
    // TODO(spice): look for a fork block in `all_next_block_hashes`.
    pub fn get_external_call_height_included(
        &self,
        chunk: &ShardChunk,
    ) -> Result<Option<BlockHeight>, Error> {
        if !chunk.to_transactions().iter().any(|tx| tx.as_unsigned().is_some()) {
            return Ok(None);
        }
        let block_hash = match self.get_next_block_hash(chunk.prev_block()) {
            Ok(block_hash) => block_hash,
            Err(Error::DBNotFoundErr(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        let block = self.get_block(&block_hash)?;
        let included = block
            .chunks()
            .iter()
            .any(|header| header.is_new_chunk() && header.chunk_hash() == chunk.chunk_hash());
        Ok(included.then(|| block.header().height()))
    }

    pub fn get_outgoing_receipts(
        &self,
        prev_block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<Arc<Vec<Receipt>>, Error> {
        option_to_not_found(
            self.store
                .get_ser(DBCol::OutgoingReceipts, &get_block_shard_id(prev_block_hash, shard_id)),
            format_args!("OUTGOING RECEIPT: {} {}", prev_block_hash, shard_id),
        )
    }

    /// For spice, the ids of the incoming receipts the chunk of `shard_id` in `block_hash`
    /// processed, or `None` if the row does not exist.
    pub fn get_spice_incoming_receipt_ids(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Option<Vec<CryptoHash>> {
        self.store
            .get_ser(DBCol::spice_incoming_receipt_ids(), &get_block_shard_id(block_hash, shard_id))
    }

    pub fn get_processed_receipt_ids(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<Arc<Vec<ProcessedReceiptMetadata>>, Error> {
        option_to_not_found(
            self.store
                .get_ser(DBCol::ProcessedReceiptIds, &get_block_shard_id(block_hash, shard_id)),
            format_args!("PROCESSED RECEIPT IDS: {} {}", block_hash, shard_id),
        )
    }

    pub fn get_incoming_receipts(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<Arc<Vec<ReceiptProof>>, Error> {
        option_to_not_found(
            self.store.get_ser(DBCol::IncomingReceipts, &get_block_shard_id(block_hash, shard_id)),
            format_args!("INCOMING RECEIPT: {} {}", block_hash, shard_id),
        )
    }

    pub fn get_blocks_to_catchup(&self, prev_hash: &CryptoHash) -> Vec<CryptoHash> {
        self.store.get_ser(DBCol::BlocksToCatchup, prev_hash.as_ref()).unwrap_or_default()
    }

    pub fn get_receipt_proof(
        &self,
        block_hash: &CryptoHash,
        to_shard_id: ShardId,
        from_shard_id: ShardId,
    ) -> Option<ReceiptProof> {
        let key = get_receipt_proof_key(block_hash, from_shard_id, to_shard_id);
        self.store.get_ser(DBCol::receipt_proofs(), &key)
    }

    pub fn iter_receipt_proofs_for_shard(
        &self,
        block_hash: &CryptoHash,
        to_shard_id: ShardId,
    ) -> Vec<ReceiptProof> {
        let prefix = get_receipt_proof_target_shard_prefix(block_hash, to_shard_id);
        self.store
            .iter_prefix_ser::<ReceiptProof>(DBCol::receipt_proofs(), &prefix)
            .map(|kv| kv.1)
            .collect()
    }

    pub fn receipt_proof_exists(
        &self,
        block_hash: &CryptoHash,
        to_shard_id: ShardId,
        from_shard_id: ShardId,
    ) -> bool {
        let key = get_receipt_proof_key(block_hash, from_shard_id, to_shard_id);
        self.store.exists(DBCol::receipt_proofs(), &key)
    }

    pub fn get_transaction(&self, tx_hash: &CryptoHash) -> Option<Arc<TransactionEnvelope>> {
        self.store.get_ser(DBCol::Transactions, tx_hash.as_ref())
    }

    /// Fetch a receipt by id, if it is stored in the store.
    ///
    /// Note that not _all_ receipts are persisted. Some receipts are ephemeral,
    /// get processed immediately after creation and don't even get to the
    /// database.
    pub fn get_receipt(&self, receipt_id: &CryptoHash) -> Option<Arc<Receipt>> {
        self.store.get_ser(DBCol::Receipts, receipt_id.as_ref())
    }

    pub fn get_block_merkle_tree(
        &self,
        block_hash: &CryptoHash,
    ) -> Result<PartialMerkleTree, Error> {
        option_to_not_found(
            self.store.get_ser(DBCol::BlockMerkleTree, block_hash.as_ref()),
            format_args!("BLOCK MERKLE TREE: {}", block_hash),
        )
    }

    pub fn get_block_hash_from_ordinal(
        &self,
        block_ordinal: NumBlocks,
    ) -> Result<CryptoHash, Error> {
        option_to_not_found(
            self.store.get_ser(DBCol::BlockOrdinal, &index_to_bytes(block_ordinal)),
            format_args!("BLOCK ORDINAL: {}", block_ordinal),
        )
    }

    pub fn get_block_merkle_tree_from_ordinal(
        &self,
        block_ordinal: NumBlocks,
    ) -> Result<PartialMerkleTree, Error> {
        let block_hash = self.get_block_hash_from_ordinal(block_ordinal)?;
        self.get_block_merkle_tree(&block_hash)
    }

    pub fn get_epoch_light_client_block(
        &self,
        hash: &CryptoHash,
    ) -> Result<Arc<LightClientBlockView>, Error> {
        option_to_not_found(
            self.store
                .get_ser::<StoredLightClientBlock>(DBCol::EpochLightClientBlocks, hash.as_ref())
                .map(|stored| Arc::new(LightClientBlockView::from(stored))),
            format_args!("EPOCH LIGHT CLIENT BLOCK: {}", hash),
        )
    }

    pub fn is_height_processed(&self, height: BlockHeight) -> bool {
        self.store.exists(DBCol::ProcessedBlockHeights, &index_to_bytes(height))
    }

    pub fn get_outcome_by_id_and_block_hash(
        &self,
        id: &CryptoHash,
        block_hash: &CryptoHash,
    ) -> Option<ExecutionOutcomeWithProof> {
        self.store
            .get_ser(DBCol::TransactionResultForBlock, &get_outcome_id_block_hash(id, block_hash))
    }

    /// Whether `outcome_id` in block `block_hash` is a transaction's outcome rather than a receipt's.
    pub fn is_transaction_outcome(&self, outcome_id: &CryptoHash, block_hash: &CryptoHash) -> bool {
        self.store.exists(DBCol::Transactions, outcome_id.as_ref())
            || self.get_external_call_hash(outcome_id, block_hash).is_some()
    }

    /// The hash of the external call whose copy in block `block_hash` has unique id `unique_id`.
    pub fn get_external_call_hash(
        &self,
        unique_id: &CryptoHash,
        block_hash: &CryptoHash,
    ) -> Option<CryptoHash> {
        self.store.get_ser(
            DBCol::ExternalCallTransactions,
            &get_outcome_id_block_hash(unique_id, block_hash),
        )
    }

    /// Returns the receipt-to-tx origin info for a given receipt_id, if stored.
    pub fn get_receipt_to_tx(&self, receipt_id: &CryptoHash) -> Option<ReceiptToTxInfo> {
        self.store.get_ser(DBCol::ReceiptToTx, receipt_id.as_ref())
    }

    /// Returns a vector of Outcome ids for given block and shard id
    pub fn get_outcomes_by_block_hash_and_shard_id(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Vec<CryptoHash> {
        self.store
            .get_ser(DBCol::OutcomeIds, &get_block_shard_id(block_hash, shard_id))
            .unwrap_or_default()
    }

    /// For spice, the block that certified `chunk_id`'s execution result, or
    /// `None` when the chunk is not yet certified (as of the final head).
    pub fn get_chunk_certifying_block(&self, chunk_id: &SpiceChunkId) -> Option<CryptoHash> {
        self.store.get_ser(
            DBCol::chunk_certifying_block(),
            &get_block_shard_id(&chunk_id.block_hash, chunk_id.shard_id),
        )
    }

    /// For spice, whether the chunks of `block_hash` in all of `shard_ids` are certified (as of
    /// the final head).
    pub fn are_chunks_certified(
        &self,
        block_hash: &CryptoHash,
        shard_ids: impl IntoIterator<Item = ShardId>,
    ) -> bool {
        shard_ids.into_iter().all(|shard_id| {
            let chunk_id = SpiceChunkId { block_hash: *block_hash, shard_id };
            self.get_chunk_certifying_block(&chunk_id).is_some()
        })
    }

    /// For spice, whether this node has applied the chunks of `block_hash` in all of
    /// `shard_uids`: the chunk executor can lag behind certification.
    pub fn are_chunks_applied(
        &self,
        block_hash: &CryptoHash,
        shard_uids: impl IntoIterator<Item = ShardUId>,
    ) -> Result<bool, Error> {
        let chunk_store = self.chunk_store();
        for shard_uid in shard_uids {
            match chunk_store.get_chunk_extra(block_hash, &shard_uid) {
                Ok(_) => {}
                Err(Error::DBNotFoundErr(_)) => return Ok(false),
                Err(err) => return Err(err),
            }
        }
        Ok(true)
    }

    /// Hashes of every processed block descending from `start`, `start` excluded, in
    /// increasing height order.
    pub fn get_processed_descendants(&self, start: &Tip) -> Result<Vec<CryptoHash>, Error> {
        let head_height = self.head()?.height;
        let mut descendants = HashSet::from([start.last_block_hash]);
        let mut ordered = Vec::new();
        for height in start.height + 1..=head_height {
            let mut block_hashes: Vec<CryptoHash> =
                self.get_all_block_hashes_by_height(height).values().flatten().copied().collect();
            block_hashes.sort();
            for block_hash in block_hashes {
                let header = self.get_block_header(&block_hash)?;
                if descendants.contains(header.prev_hash()) {
                    descendants.insert(block_hash);
                    ordered.push(block_hash);
                }
            }
        }
        Ok(ordered)
    }

    /// Returns a vector of all known processed next block hashes.
    pub fn get_all_next_block_hashes(&self, block_hash: &CryptoHash) -> Vec<CryptoHash> {
        self.store.get_ser(DBCol::all_next_block_hashes(), block_hash.as_ref()).unwrap_or_default()
    }

    pub fn get_state_header(
        &self,
        shard_id: ShardId,
        block_hash: CryptoHash,
    ) -> Result<ShardStateSyncResponseHeader, Error> {
        let key = borsh::to_vec(&StateHeaderKey(shard_id, block_hash)).unwrap();
        self.store
            .get_ser(DBCol::StateHeaders, &key)
            .ok_or_else(|| Error::Other("Cannot get shard_state_header".into()))
    }

    pub fn get_current_epoch_sync_hash(&self, epoch_id: &EpochId) -> Option<CryptoHash> {
        self.store.get_ser(DBCol::StateSyncHashes, epoch_id.as_ref())
    }

    pub fn get_genesis_height(&self) -> BlockHeight {
        self.get_or_init_genesis_height()
    }
}

pub struct ChainStoreUpdateAdapter<'a> {
    store_update: StoreUpdateHolder<'a>,
}

impl Into<StoreUpdate> for ChainStoreUpdateAdapter<'static> {
    fn into(self) -> StoreUpdate {
        self.store_update.into()
    }
}

impl ChainStoreUpdateAdapter<'static> {
    pub fn commit(self) {
        let store_update: StoreUpdate = self.into();
        store_update.commit();
    }
}

impl<'a> StoreUpdateAdapter for ChainStoreUpdateAdapter<'a> {
    fn store_update(&mut self) -> &mut StoreUpdate {
        &mut self.store_update
    }
}

impl<'a> ChainStoreUpdateAdapter<'a> {
    pub fn new(store_update: &'a mut StoreUpdate) -> Self {
        Self { store_update: StoreUpdateHolder::Reference(store_update) }
    }

    /// Note: Typically while saving the block header we would also like to update
    /// block_header_hashes_by_height and update block_merkle_tree
    /// This is a primitive function and changing only the BlockHeader column can lead to inconsistencies
    pub fn set_block_header_only(&mut self, header: &BlockHeader) {
        self.store_update.insert_ser(DBCol::BlockHeader, header.hash().as_ref(), header);
    }

    /// Note: Typically block_header_hashes_by_height is saved while saving the block header
    /// This is a primitive function and changing only the HeaderHashesByHeight column can lead to inconsistencies
    /// Use with update_block_header_hashes_by_height
    pub fn set_block_header_hashes_by_height(
        &mut self,
        height: BlockHeight,
        hash_set: &HashSet<CryptoHash>,
    ) {
        self.store_update.set_ser(DBCol::HeaderHashesByHeight, &index_to_bytes(height), hash_set);
    }

    /// Note: Typically block_merkle_tree is saved while saving the block header
    /// This is a primitive function and changing only the BlockMerkleTree column can lead to inconsistencies
    pub fn set_block_merkle_tree(
        &mut self,
        block_hash: &CryptoHash,
        block_merkle_tree: &PartialMerkleTree,
    ) {
        self.store_update.set_ser(DBCol::BlockMerkleTree, block_hash.as_ref(), block_merkle_tree);
    }

    pub fn set_block_ordinal(&mut self, block_ordinal: NumBlocks, block_hash: &CryptoHash) {
        self.store_update.set_ser(DBCol::BlockOrdinal, &index_to_bytes(block_ordinal), block_hash);
    }

    pub fn set_block_height(&mut self, hash: &CryptoHash, height: BlockHeight) {
        self.store_update.set_ser(DBCol::BlockHeight, &index_to_bytes(height), hash);
    }

    pub fn delete_block_height(&mut self, height: BlockHeight) {
        self.store_update.delete(DBCol::BlockHeight, &index_to_bytes(height));
    }

    pub fn set_header_head(&mut self, header_head: &Tip) {
        self.store_update.set_ser(DBCol::BlockMisc, HEADER_HEAD_KEY, header_head);
    }

    pub fn set_final_head(&mut self, final_head: &Tip) {
        self.store_update.set_ser(DBCol::BlockMisc, FINAL_HEAD_KEY, final_head);
    }

    /// This function is normally clubbed with set_block_header_only
    /// This is a primitive function and changing only the HeaderHashesByHeight column can lead to inconsistencies
    pub fn update_block_header_hashes_by_height(&mut self, header: &BlockHeader) {
        let height = header.height();
        let mut hash_set =
            self.store_update.store.chain_store().get_all_header_hashes_by_height(height);
        hash_set.insert(*header.hash());
        self.set_block_header_hashes_by_height(height, &hash_set);
    }

    pub fn set_outgoing_receipt(
        &mut self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        outgoing_receipts: &[Receipt],
    ) {
        self.store_update.set_ser(
            DBCol::OutgoingReceipts,
            &get_block_shard_id(block_hash, shard_id),
            &outgoing_receipts,
        );
    }

    pub fn set_incoming_receipt(
        &mut self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        incoming_receipts: &[ReceiptProof],
    ) {
        self.store_update.set_ser(
            DBCol::IncomingReceipts,
            &get_block_shard_id(block_hash, shard_id),
            &incoming_receipts,
        );
    }

    /// Writes the `ProcessedReceiptIds` metadata index and increments the
    /// refcount of each processed `Receipt` (the `DBCol::Receipts` rc-column).
    /// The caller builds `metadata` (including any `ReceiptToTxGc` markers gated
    /// on the `save_receipt_to_tx` config) so this stays raw I/O.
    pub fn set_processed_receipt_ids(
        &mut self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        metadata: &[ProcessedReceiptMetadata],
        receipts: &[Receipt],
    ) {
        self.store_update.set_ser(
            DBCol::ProcessedReceiptIds,
            &get_block_shard_id(block_hash, shard_id),
            &metadata,
        );
        for receipt in receipts {
            let bytes = borsh::to_vec(receipt).expect("borsh cannot fail");
            self.store_update.increment_refcount(
                DBCol::Receipts,
                receipt.get_hash().as_ref(),
                &bytes,
            );
        }
    }

    /// For spice, writes the ids of the incoming receipts the chunk processed and increments the
    /// refcount of each one's body in `DBCol::Receipts`.
    pub fn set_spice_incoming_receipts(
        &mut self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        receipts: &[Receipt],
    ) {
        let receipt_ids: Vec<CryptoHash> =
            receipts.iter().map(|receipt| *receipt.receipt_id()).collect();
        self.store_update.set_ser(
            DBCol::spice_incoming_receipt_ids(),
            &get_block_shard_id(block_hash, shard_id),
            &receipt_ids,
        );
        for receipt in receipts {
            let bytes = borsh::to_vec(receipt).expect("borsh cannot fail");
            self.store_update.increment_refcount(
                DBCol::Receipts,
                receipt.get_hash().as_ref(),
                &bytes,
            );
        }
    }

    /// This method does not consult the `save_tx_outcomes` config gate; the caller
    /// decides whether to invoke it.
    pub fn set_outcomes_with_proofs(
        &mut self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        outcomes: &[(CryptoHash, ExecutionOutcomeWithProof)],
    ) {
        let mut outcome_ids = Vec::with_capacity(outcomes.len());
        for (outcome_id, outcome_with_proof) in outcomes {
            outcome_ids.push(*outcome_id);
            self.store_update.insert_ser(
                DBCol::TransactionResultForBlock,
                &get_outcome_id_block_hash(outcome_id, block_hash),
                outcome_with_proof,
            );
        }
        self.store_update.set_ser(
            DBCol::OutcomeIds,
            &get_block_shard_id(block_hash, shard_id),
            &outcome_ids,
        );
    }

    /// Unlike `ChainStoreUpdate::save_receipt_to_tx`, this method does not consult
    /// the `save_receipt_to_tx` config gate — the caller decides whether to invoke
    /// it.
    pub fn set_receipt_to_tx(&mut self, receipt_to_tx: &[(CryptoHash, ReceiptToTxInfo)]) {
        for (receipt_id, info) in receipt_to_tx {
            self.store_update.insert_ser(DBCol::ReceiptToTx, receipt_id.as_ref(), info);
        }
    }

    /// Records the transaction hash of each external call copy in block `block_hash`, keyed by the
    /// copy's unique id.
    pub fn set_external_call_hashes(
        &mut self,
        block_hash: &CryptoHash,
        external_calls: &[(CryptoHash, CryptoHash)],
    ) {
        for (unique_id, tx_hash) in external_calls {
            self.store_update.insert_ser(
                DBCol::ExternalCallTransactions,
                &get_outcome_id_block_hash(unique_id, block_hash),
                tx_hash,
            );
        }
    }

    pub fn set_spice_final_execution_head(&mut self, tip: &Tip) {
        self.store_update.set_ser(DBCol::BlockMisc, SPICE_FINAL_EXECUTION_HEAD_KEY, tip);
    }

    /// Forward-only: advance the SPICE final execution head to `block`'s last final
    /// block when that is higher than the current head (or none is set), writing via
    /// this update, and return the (possibly advanced) head.
    ///
    /// The "current head" comparison reads the committed `Store`, not pending writes
    /// queued in this `StoreUpdate`. That's intentional: this setter is called at
    /// most once per `apply_block_postprocessing` invocation, which owns its own
    /// `StoreUpdate` and commits before the next finalize runs. The forward-only
    /// check guards against inter-update races (a concurrent finalize already
    /// committed a higher head), not intra-update races.
    pub fn update_spice_final_execution_head(
        &mut self,
        block: &Block,
    ) -> Result<Option<Arc<Tip>>, Error> {
        let chain_store = self.store_update.store.chain_store();
        let current = match chain_store.spice_final_execution_head() {
            Ok(head) => Some(head),
            Err(Error::DBNotFoundErr(_)) => None,
            Err(err) => return Err(err),
        };
        if block.header().last_final_block() == &CryptoHash::default() {
            return Ok(current);
        }
        let last_final_header = chain_store.get_block_header(block.header().last_final_block())?;
        let advance = match &current {
            None => true,
            Some(head) => head.height < last_final_header.height(),
        };
        if advance {
            let tip = Arc::new(Tip::from_header(&last_final_header));
            self.set_spice_final_execution_head(&tip);
            return Ok(Some(tip));
        }
        Ok(current)
    }

    /// Forward-only: writes the SPICE execution head only when `tip` is higher
    /// than the current head (or none is set). The execution-head scan only moves
    /// forward by construction; this is belt-and-suspenders against an
    /// out-of-order / fork re-run. Differs from
    /// `Self::set_spice_execution_head`, which is unconditional.
    ///
    /// Same intra-update caveat as `update_spice_final_execution_head`: the check
    /// reads the committed `Store`, not pending writes in this `StoreUpdate`. Safe
    /// because callers issue at most one write per `StoreUpdate`.
    pub fn set_spice_execution_head(&mut self, tip: &Tip) -> Result<(), Error> {
        let current_height = match self.store_update.store.chain_store().spice_execution_head() {
            Ok(head) => Some(head.height),
            Err(Error::DBNotFoundErr(_)) => None,
            Err(err) => return Err(err),
        };
        let should_write = match current_height {
            None => true,
            Some(height) => height < tip.height,
        };
        if should_write {
            self.store_update.set_ser(DBCol::BlockMisc, SPICE_EXECUTION_HEAD_KEY, tip);
        }
        Ok(())
    }

    pub fn set_receipt_proof(&mut self, block_hash: &CryptoHash, receipt_proof: &ReceiptProof) {
        let ShardProof { from_shard_id, to_shard_id, .. } = receipt_proof.1;
        let key = get_receipt_proof_key(block_hash, from_shard_id, to_shard_id);
        self.store_update.set_ser(DBCol::receipt_proofs(), &key, receipt_proof);
    }

    /// For spice, records a chunk's certifying block; written once, at finality.
    pub fn set_chunk_certifying_block(
        &mut self,
        chunk_id: &SpiceChunkId,
        certifying_block_hash: &CryptoHash,
    ) {
        self.store_update.insert_ser(
            DBCol::chunk_certifying_block(),
            &get_block_shard_id(&chunk_id.block_hash, chunk_id.shard_id),
            certifying_block_hash,
        );
    }
}

pub fn option_to_not_found<T, F>(res: Option<T>, field_name: F) -> Result<T, Error>
where
    F: std::string::ToString,
{
    res.ok_or_else(|| Error::DBNotFoundErr(field_name.to_string()))
}
