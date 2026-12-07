use super::CodedId;
use near_primitives::spice::partial_data::{CodeBlob, SpiceDataCommitment, SpiceDataPart};
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::SpiceChunkId;
use std::collections::BTreeSet;

/// Data a producer sent, of the kind its id names.
#[derive(Debug, Clone)]
pub(crate) enum ReceivedData {
    /// Parts of `id` encoded under `commitment`.
    Coded { id: CodedId, commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
    /// Contract code sent about `chunk`.
    Blob { code_hash: CodeHash, chunk: SpiceChunkId, blob: CodeBlob },
}

/// The contract code a chunk accessed, as its sender lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContractAccesses {
    pub(crate) chunk: SpiceChunkId,
    pub(crate) hashes: BTreeSet<CodeHash>,
}
