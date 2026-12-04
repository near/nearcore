use super::contract_code::ContractCodeServePolicy;
use super::receipt_proof::ReceiptProofServePolicy;
use super::witness::WitnessServePolicy;
use crate::spice::data_manager::{DataId, SpiceData};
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

    /// The nodes `id`'s data is pushed to; `None` for contract code, which is only pulled.
    pub(crate) fn recipients(&self, id: &DataId) -> Result<Option<HashSet<AccountId>>, Error> {
        match id {
            DataId::ReceiptProof(id) => self.receipt_proofs.recipients(id).map(Some),
            DataId::Witness(id) => self.witnesses.recipients(id).map(Some),
            DataId::ContractCode(_) => Ok(None),
        }
    }

    /// The coded data `id` names, if this node has it in the store; `None` for contract code,
    /// read with [`Self::stored_code`].
    pub(crate) fn stored_data(&self, id: &DataId) -> Option<SpiceData> {
        match id {
            DataId::ReceiptProof(id) => {
                self.receipt_proofs.stored_data(id).map(SpiceData::ReceiptProof)
            }
            DataId::Witness(id) => self
                .witnesses
                .stored_data(id)
                .map(|witness| SpiceData::StateWitness(Box::new(witness))),
            DataId::ContractCode(_) => None,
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
