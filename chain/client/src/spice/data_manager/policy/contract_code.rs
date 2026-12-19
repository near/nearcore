use crate::metrics;
use crate::spice::chunk_executor_actor::get_contract_accesses;
use bytesize::ByteSize;
use near_chain::Error;
use near_chain::spice::all_stake_fallback::ChunkRecipients;
use near_chain::spice::core::get_uncertified_chunks;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block_header::BlockHeader;
use near_primitives::shard_layout::ShardUId;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, ShardId, SpiceChunkId};
use near_store::StorageError::MissingTrieValue;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::trie_store::TrieStoreAdapter;
use near_store::{TrieDBStorage, TrieStorage};
use std::sync::Arc;

/// The largest contract code a node accepts. >= `vm::LimitConfig::max_contract_size`.
pub(crate) const MAX_CONTRACT_SIZE: u64 = ByteSize::mib(4).0;

/// Contract code on a producer: served from the trie for the chunks it executed, to the chunks'
/// recipients.
pub(crate) struct ContractCodeServePolicy {
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
}

impl ContractCodeServePolicy {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
    ) -> Self {
        Self { chain_store, epoch_manager }
    }

    /// Whether `account` is a recipient of the chunk of `shard_id` in `chunk_block_header`: one of
    /// its designated validators, or a validator of its epoch once the all-stake fallback is open
    /// for the chunk, which for a fallback-only chunk is from its production and otherwise as of
    /// the block after the chain head.
    pub(in crate::spice::data_manager) fn is_recipient(
        &self,
        chunk_block_header: &BlockHeader,
        shard_id: ShardId,
        account: &AccountId,
    ) -> Result<bool, Error> {
        let epoch_manager = self.epoch_manager.as_ref();
        if ChunkRecipients::at_production(epoch_manager, chunk_block_header, shard_id)?
            .contains(account)
        {
            return Ok(true);
        }
        let head = self.chain_store.head()?;
        let chunk_id = SpiceChunkId { block_hash: *chunk_block_header.hash(), shard_id };
        let Some(chunk_info) = get_uncertified_chunks(&self.chain_store, &head.last_block_hash)?
            .into_iter()
            .find(|info| info.chunk_id == chunk_id)
        else {
            return Ok(false);
        };
        let recipients = ChunkRecipients::carried_at(
            epoch_manager,
            chunk_block_header,
            &chunk_info,
            head.height + 1,
        )?;
        Ok(recipients.contains(account))
    }

    /// The code of `code_hash`, if `chunk`'s stored contract accesses list it and the trie of
    /// `shard_uid`, `chunk`'s shard, holds it.
    pub(in crate::spice::data_manager) fn stored_code(
        &self,
        chunk: &SpiceChunkId,
        shard_uid: ShardUId,
        code_hash: &CodeHash,
    ) -> Result<Option<Box<[u8]>>, Error> {
        let store = self.chain_store.store();
        let Some(accesses) = get_contract_accesses(&store, &chunk.block_hash, chunk.shard_id)
        else {
            return Ok(None);
        };
        if !accesses.contains(code_hash) {
            return Ok(None);
        }
        let storage = TrieDBStorage::new(TrieStoreAdapter::new(store), shard_uid);
        match storage.retrieve_raw_bytes(&code_hash.0) {
            Ok(bytes) => Ok(Some(Box::from(&*bytes))),
            Err(MissingTrieValue(err)) => {
                tracing::debug!(target: "spice_data_distribution", ?err, ?chunk, ?code_hash, "accessed contract code is missing from the trie");
                metrics::SPICE_DATA_SERVE_CODE_MISSING_FROM_TRIE.inc();
                Ok(None)
            }
            Err(err) => Err(err.into()),
        }
    }
}
