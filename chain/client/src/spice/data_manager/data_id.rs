use super::item::{AssembledDataError, SpiceData};
use near_primitives::hash::CryptoHash;
use near_primitives::sharding::ReceiptProof;
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::stateless_validation::contract_distribution::{CodeBytes, CodeHash};
use near_primitives::types::{ShardId, SpiceChunkId};

/// Identity of one piece of distributed data the engine serves or tracks.
/// Methods depend only on the id and the data it names, never on the chain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DataId {
    /// Data erasure coded by the producers of the chunk that produces it.
    Coded(CodedId),
    /// Contract code. Served by the producers of a chunk that accessed it, needed by the
    /// validators of such chunks.
    ContractCode(CodeHash),
}

/// Identity of data produced by one chunk's producers and erasure coded among them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CodedId {
    /// Produced by `source`'s producers, needed by next-block producers of `to_shard`.
    ReceiptProof(ReceiptProofId),
    /// The state witness of a chunk. Produced by the chunk's producers, needed by its
    /// validators.
    Witness(SpiceChunkId),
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
        Self::Coded(CodedId::ReceiptProof(ReceiptProofId::new(
            block_hash,
            from_shard_id,
            to_shard_id,
        )))
    }

    pub fn witness(chunk_id: SpiceChunkId) -> Self {
        Self::Coded(CodedId::Witness(chunk_id))
    }

    /// The kind of data, as a metric label.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            DataId::Coded(CodedId::ReceiptProof(_)) => "receipt_proof",
            DataId::Coded(CodedId::Witness(_)) => "witness",
            DataId::ContractCode(_) => "contract_code",
        }
    }
}

impl From<CodedId> for DataId {
    fn from(id: CodedId) -> Self {
        Self::Coded(id)
    }
}

impl CodedId {
    /// The chunk whose producers produce the data.
    pub(crate) fn producing_chunk(&self) -> &SpiceChunkId {
        match self {
            CodedId::ReceiptProof(id) => &id.source,
            CodedId::Witness(chunk_id) => chunk_id,
        }
    }

    /// Hash of the block the data belongs to.
    pub(crate) fn block_hash(&self) -> &CryptoHash {
        &self.producing_chunk().block_hash
    }

    /// Pairs decoded `data` with this id, if it is the data the id names.
    pub(crate) fn verify_data(&self, data: SpiceData) -> Result<Decoded, AssembledDataError> {
        match (self, data) {
            (CodedId::ReceiptProof(id), SpiceData::ReceiptProof(proof)) => {
                if proof.1.to_shard_id != id.to_shard {
                    return Err(AssembledDataError::InvalidToShardId);
                }
                if proof.1.from_shard_id != id.source.shard_id {
                    return Err(AssembledDataError::InvalidFromShardId);
                }
                Ok(Decoded::ReceiptProof(id.clone(), proof))
            }
            (CodedId::Witness(chunk_id), SpiceData::StateWitness(witness)) => {
                if witness.chunk_id() != chunk_id {
                    return Err(AssembledDataError::InvalidWitnessChunkId);
                }
                Ok(Decoded::Witness(witness))
            }
            (CodedId::ReceiptProof(_), SpiceData::StateWitness(_))
            | (CodedId::Witness(_), SpiceData::ReceiptProof(_)) => {
                Err(AssembledDataError::IdAndDataMismatch)
            }
        }
    }
}

/// What one pull asks one producer for: the item, and for contract code the chunk the producer
/// is asked about.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum RequestedId {
    Coded(CodedId),
    ContractCode { code_hash: CodeHash, chunk: SpiceChunkId },
}

impl RequestedId {
    /// The item requested.
    pub(crate) fn data_id(&self) -> DataId {
        match self {
            Self::Coded(id) => DataId::Coded(id.clone()),
            Self::ContractCode { code_hash, .. } => DataId::ContractCode(code_hash.clone()),
        }
    }

    /// The chunk whose producers serve the item: the coded data's producing chunk, or the chunk a
    /// contract code request claims.
    pub(crate) fn producing_chunk(&self) -> &SpiceChunkId {
        match self {
            Self::Coded(id) => id.producing_chunk(),
            Self::ContractCode { chunk, .. } => chunk,
        }
    }

    /// The shards the id names.
    pub(crate) fn shard_ids(&self) -> Vec<ShardId> {
        match self {
            Self::Coded(CodedId::ReceiptProof(id)) => vec![id.source.shard_id, id.to_shard],
            Self::Coded(CodedId::Witness(chunk_id))
            | Self::ContractCode { chunk: chunk_id, .. } => {
                vec![chunk_id.shard_id]
            }
        }
    }
}

impl From<CodedId> for RequestedId {
    fn from(id: CodedId) -> Self {
        Self::Coded(id)
    }
}

impl From<&SpiceDataIdentifier> for RequestedId {
    fn from(id: &SpiceDataIdentifier) -> Self {
        match id {
            SpiceDataIdentifier::ReceiptProof { block_hash, from_shard_id, to_shard_id } => {
                Self::Coded(CodedId::ReceiptProof(ReceiptProofId::new(
                    *block_hash,
                    *from_shard_id,
                    *to_shard_id,
                )))
            }
            SpiceDataIdentifier::Witness { block_hash, shard_id } => {
                Self::Coded(CodedId::Witness(SpiceChunkId {
                    block_hash: *block_hash,
                    shard_id: *shard_id,
                }))
            }
            SpiceDataIdentifier::ContractCode { block_hash, shard_id, code_hash } => {
                Self::ContractCode {
                    code_hash: code_hash.clone(),
                    chunk: SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id },
                }
            }
        }
    }
}

impl From<&SpiceDataIdentifier> for DataId {
    fn from(id: &SpiceDataIdentifier) -> Self {
        RequestedId::from(id).data_id()
    }
}
