use super::DataId;
use near_primitives::spice::partial_data::{SpiceDataCommitment, SpiceDataPart};
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::SpiceChunkId;
use std::collections::BTreeSet;

/// Parts of `id` a producer sent, encoded under `commitment`.
#[derive(Debug, Clone)]
pub(crate) struct ReceivedData {
    pub(crate) id: DataId,
    pub(crate) commitment: SpiceDataCommitment,
    pub(crate) parts: Vec<SpiceDataPart>,
}

/// The contract code a chunk accessed, as its sender lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContractAccesses {
    pub(crate) chunk: SpiceChunkId,
    pub(crate) hashes: BTreeSet<CodeHash>,
}
