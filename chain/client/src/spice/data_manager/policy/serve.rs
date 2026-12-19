use super::contract_code::ContractCodeServePolicy;
use super::receipt_proof::ReceiptProofServePolicy;
use super::witness::WitnessServePolicy;
use crate::spice::data_manager::{CodedId, SpiceData};
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block_header::BlockHeader;
use near_primitives::shard_layout::ShardUId;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, ShardId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::HashSet;
use std::sync::Arc;

/// Each data type's chain-dependent properties for a node serving it: who receives the data,
/// and where it is stored.
pub(crate) struct ServePolicies {
    receipt_proofs: ReceiptProofServePolicy,
    witnesses: WitnessServePolicy,
    contract_code: ContractCodeServePolicy,
}

impl ServePolicies {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
    ) -> Self {
        Self {
            receipt_proofs: ReceiptProofServePolicy::new(
                chain_store.clone(),
                epoch_manager.clone(),
            ),
            witnesses: WitnessServePolicy::new(chain_store.clone(), epoch_manager.clone()),
            contract_code: ContractCodeServePolicy::new(chain_store, epoch_manager),
        }
    }

    /// The nodes `id`'s data is pushed to.
    pub(crate) fn recipients(&self, id: &CodedId) -> Result<HashSet<AccountId>, Error> {
        match id {
            CodedId::ReceiptProof(id) => self.receipt_proofs.recipients(id),
            CodedId::Witness(id) => self.witnesses.recipients(id),
        }
    }

    /// The data `id` names, if this node has it in the store.
    pub(crate) fn stored_data(&self, id: &CodedId) -> Option<SpiceData> {
        match id {
            CodedId::ReceiptProof(id) => {
                self.receipt_proofs.stored_data(id).map(SpiceData::ReceiptProof)
            }
            CodedId::Witness(id) => self
                .witnesses
                .stored_data(id)
                .map(|witness| SpiceData::StateWitness(Box::new(witness))),
        }
    }

    /// The contract code `chunk` accessed, if this node has it in the store.
    pub(crate) fn stored_accesses(&self, chunk: &SpiceChunkId) -> Option<HashSet<CodeHash>> {
        self.witnesses.stored_accesses(chunk)
    }

    /// Whether `account` is a recipient of the code the chunk of `shard_id` in
    /// `chunk_block_header` accessed.
    pub(crate) fn is_code_recipient(
        &self,
        chunk_block_header: &BlockHeader,
        shard_id: ShardId,
        account: &AccountId,
    ) -> Result<bool, Error> {
        self.contract_code.is_recipient(chunk_block_header, shard_id, account)
    }

    /// The code of `code_hash`, if `chunk`, of shard `shard_uid`, accessed it and this node has it.
    pub(crate) fn stored_code(
        &self,
        chunk: &SpiceChunkId,
        shard_uid: ShardUId,
        code_hash: &CodeHash,
    ) -> Result<Option<Box<[u8]>>, Error> {
        self.contract_code.stored_code(chunk, shard_uid, code_hash)
    }
}
