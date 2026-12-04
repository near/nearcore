use super::item::{AssembledDataError, SpiceData};
use near_primitives::hash::CryptoHash;
use near_primitives::sharding::ReceiptProof;
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::stateless_validation::contract_distribution::{CodeBytes, CodeHash};
use near_primitives::types::{ShardId, SpiceChunkId};
use strum::IntoStaticStr;

/// Identity of one piece of distributed data the engine serves or tracks.
/// Methods depend only on the id and the data it names, never on the chain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum DataId {
    /// Produced by `source`'s producers, needed by next-block producers of `to_shard`.
    ReceiptProof(ReceiptProofId),
    /// The state witness of a chunk. Produced by the chunk's producers, needed by its
    /// validators.
    Witness(SpiceChunkId),
    /// Contract code. Served by the producers of a chunk that accessed it, needed by the
    /// validators of such chunks.
    ContractCode(CodeHash),
}

/// Identity of the receipts one chunk's execution sends to one shard.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReceiptProofId {
    /// The chunk whose execution produced the receipts.
    pub source: SpiceChunkId,
    /// The destination shard of the receipts.
    pub to_shard: ShardId,
}

/// Decoded data with the id it was checked against.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Decoded {
    ReceiptProof(ReceiptProofId, ReceiptProof),
    Witness(Box<SpiceChunkStateWitness>),
    ContractCode(CodeHash, CodeBytes),
}

impl ReceiptProofId {
    pub fn new(block_hash: CryptoHash, from_shard_id: ShardId, to_shard_id: ShardId) -> Self {
        Self { source: SpiceChunkId { block_hash, shard_id: from_shard_id }, to_shard: to_shard_id }
    }
}

impl DataId {
    pub fn receipt_proof(
        block_hash: CryptoHash,
        from_shard_id: ShardId,
        to_shard_id: ShardId,
    ) -> Self {
        Self::ReceiptProof(ReceiptProofId::new(block_hash, from_shard_id, to_shard_id))
    }

    /// The chunk whose producers produce the data; `None` for contract code, which no chunk
    /// produces.
    pub(crate) fn producing_chunk(&self) -> Option<&SpiceChunkId> {
        match self {
            DataId::ReceiptProof(id) => Some(&id.source),
            DataId::Witness(chunk_id) => Some(chunk_id),
            DataId::ContractCode(_) => None,
        }
    }

    /// Hash of the block the data belongs to; `None` for contract code.
    pub(crate) fn block_hash(&self) -> Option<&CryptoHash> {
        self.producing_chunk().map(|chunk| &chunk.block_hash)
    }

    /// The id on the wire of coded data; `None` for contract code, whose wire id also names the
    /// chunk it is asked about.
    pub(crate) fn coded_wire_id(&self) -> Option<SpiceDataIdentifier> {
        match self {
            DataId::ReceiptProof(ReceiptProofId { source, to_shard }) => {
                Some(SpiceDataIdentifier::ReceiptProof {
                    block_hash: source.block_hash,
                    from_shard_id: source.shard_id,
                    to_shard_id: *to_shard,
                })
            }
            DataId::Witness(chunk_id) => Some(SpiceDataIdentifier::Witness {
                block_hash: chunk_id.block_hash,
                shard_id: chunk_id.shard_id,
            }),
            DataId::ContractCode(_) => None,
        }
    }

    /// Pairs decoded `data` with this id, if it is the data the id names.
    pub(crate) fn verify_data(&self, data: SpiceData) -> Result<Decoded, AssembledDataError> {
        match (self, data) {
            (DataId::ReceiptProof(id), SpiceData::ReceiptProof(proof)) => {
                if proof.1.to_shard_id != id.to_shard {
                    return Err(AssembledDataError::InvalidToShardId);
                }
                if proof.1.from_shard_id != id.source.shard_id {
                    return Err(AssembledDataError::InvalidFromShardId);
                }
                Ok(Decoded::ReceiptProof(id.clone(), proof))
            }
            (DataId::Witness(chunk_id), SpiceData::StateWitness(witness)) => {
                if witness.chunk_id() != chunk_id {
                    return Err(AssembledDataError::InvalidWitnessChunkId);
                }
                Ok(Decoded::Witness(witness))
            }
            (DataId::ReceiptProof(_), SpiceData::StateWitness(_))
            | (DataId::Witness(_), SpiceData::ReceiptProof(_))
            | (DataId::ContractCode(_), _) => Err(AssembledDataError::IdAndDataMismatch),
        }
    }
}

impl From<&SpiceDataIdentifier> for DataId {
    fn from(id: &SpiceDataIdentifier) -> Self {
        match id {
            SpiceDataIdentifier::ReceiptProof { block_hash, from_shard_id, to_shard_id } => {
                Self::receipt_proof(*block_hash, *from_shard_id, *to_shard_id)
            }
            SpiceDataIdentifier::Witness { block_hash, shard_id } => {
                Self::Witness(SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id })
            }
            SpiceDataIdentifier::ContractCode { code_hash, .. } => {
                Self::ContractCode(code_hash.clone())
            }
        }
    }
}
