use super::contract_code::ContractCodeServePolicy;
use super::receipt_proof::ReceiptProofServePolicy;
use super::witness::WitnessServePolicy;
use crate::spice::data_manager::{CodedId, SpiceData};
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, SpiceChunkId};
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

    /// The code of `code_hash`, if `chunk` accessed it and this node has it.
    pub(crate) fn stored_code(
        &self,
        chunk: &SpiceChunkId,
        code_hash: &CodeHash,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.contract_code.stored_code(chunk, code_hash)
    }
}
