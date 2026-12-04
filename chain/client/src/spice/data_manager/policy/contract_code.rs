use crate::spice::chunk_executor_actor::get_contract_accesses;
use bytesize::ByteSize;
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::SpiceChunkId;
use near_store::StorageError::MissingTrieValue;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::trie_store::TrieStoreAdapter;
use near_store::{TrieDBStorage, TrieStorage};
use std::sync::Arc;

/// The largest contract code: the runtime config's `max_contract_size`.
// TODO(spice-data-distribution): read `max_contract_size` of the chunk's epoch instead.
pub(in crate::spice::data_manager) const MAX_LENGTH: u64 = ByteSize::mib(4).0;

/// Contract code on a producer: served from the trie for the chunks it executed.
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

    /// The code of `code_hash`, if `chunk`'s stored contract accesses list it and the trie of
    /// `chunk`'s shard holds it.
    pub(in crate::spice::data_manager) fn stored_code(
        &self,
        chunk: &SpiceChunkId,
        code_hash: &CodeHash,
    ) -> Result<Option<Vec<u8>>, Error> {
        let store = self.chain_store.store();
        let Some(accesses) = get_contract_accesses(&store, &chunk.block_hash, chunk.shard_id)
        else {
            return Ok(None);
        };
        if !accesses.contains(code_hash) {
            return Ok(None);
        }
        let epoch_id = self.epoch_manager.get_epoch_id(&chunk.block_hash)?;
        let shard_uid = shard_id_to_uid(self.epoch_manager.as_ref(), chunk.shard_id, &epoch_id)?;
        let storage = TrieDBStorage::new(TrieStoreAdapter::new(store), shard_uid);
        match storage.retrieve_raw_bytes(&code_hash.0) {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(MissingTrieValue(err)) => {
                tracing::debug!(target: "spice_data_distribution", ?err, ?chunk, ?code_hash, "accessed contract code is missing from the trie");
                Ok(None)
            }
            Err(err) => Err(err.into()),
        }
    }
}
