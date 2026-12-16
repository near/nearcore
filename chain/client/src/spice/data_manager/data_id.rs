use super::item::{AssembledDataError, SpiceData};
use near_primitives::block_header::BlockHeader;
use near_primitives::hash::CryptoHash;
use near_primitives::sharding::ReceiptProof;
use near_primitives::spice::partial_data::CodeBlob;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{BlockHeight, ShardId, SpiceChunkId};
use std::iter;

/// Identity of a tracked item of any kind, as tests name it.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DataId {
    /// Data erasure coded by the producers of the chunk that produces it.
    Coded(CodedId),
    /// Contract code one chunk misses. Served by the producers of any chunk that accessed it.
    ContractCode { chunk: SpiceChunkId, code_hash: CodeHash },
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

/// An id of data that belongs to one block, with that block's height read from the block's header.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct AtHeight<Id> {
    id: Id,
    height: BlockHeight,
}

/// An id of data that belongs to one block.
pub(crate) trait InBlock {
    /// Hash of the block the data belongs to.
    fn block_hash(&self) -> &CryptoHash;
}

impl InBlock for CodedId {
    fn block_hash(&self) -> &CryptoHash {
        CodedId::block_hash(self)
    }
}

impl InBlock for ReceiptProofId {
    fn block_hash(&self) -> &CryptoHash {
        &self.source.block_hash
    }
}

impl InBlock for SpiceChunkId {
    fn block_hash(&self) -> &CryptoHash {
        &self.block_hash
    }
}

impl<Id: InBlock> AtHeight<Id> {
    /// `id` at the height of the block `header` heads; `None` if `id` belongs to another block.
    pub(crate) fn new(header: &BlockHeader, id: Id) -> Option<Self> {
        (id.block_hash() == header.hash()).then(|| Self { id, height: header.height() })
    }
}

impl AtHeight<SpiceChunkId> {
    /// The chunk of shard `shard_id` in the block `header` heads.
    pub(crate) fn of_chunk(header: &BlockHeader, shard_id: ShardId) -> Self {
        Self { id: SpiceChunkId { block_hash: *header.hash(), shard_id }, height: header.height() }
    }
}

impl<Id> AtHeight<Id> {
    /// `id` at `height`, taken on trust.
    #[cfg(test)]
    pub(crate) fn assumed(id: Id, height: BlockHeight) -> Self {
        Self { id, height }
    }

    pub(crate) fn id(&self) -> &Id {
        &self.id
    }

    /// Height of the block the data belongs to.
    pub(crate) fn height(&self) -> BlockHeight {
        self.height
    }

    pub(crate) fn into_id(self) -> Id {
        self.id
    }
}

impl From<AtHeight<ReceiptProofId>> for AtHeight<CodedId> {
    fn from(proof: AtHeight<ReceiptProofId>) -> Self {
        Self { id: CodedId::ReceiptProof(proof.id), height: proof.height }
    }
}

/// Decoded data with the id it was checked against.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Decoded {
    ReceiptProof(ReceiptProofId, ReceiptProof),
    Witness(Box<SpiceChunkStateWitness>),
    ContractCode(CodeBlob),
}

impl ReceiptProofId {
    pub fn new(block_hash: CryptoHash, from_shard_id: ShardId, to_shard_id: ShardId) -> Self {
        Self { source: SpiceChunkId { block_hash, shard_id: from_shard_id }, to_shard: to_shard_id }
    }
}

#[cfg(test)]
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

    /// The kind of data, as a metric label.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            CodedId::ReceiptProof(_) => "receipt_proof",
            CodedId::Witness(_) => "witness",
        }
    }

    /// The shards the id names.
    pub(crate) fn shard_ids(&self) -> impl Iterator<Item = ShardId> {
        let to_shard = match self {
            CodedId::ReceiptProof(id) => Some(id.to_shard),
            CodedId::Witness(_) => None,
        };
        iter::once(self.producing_chunk().shard_id).chain(to_shard)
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

/// Identity of one contract code that the chunk `chunk` accessed.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ContractCodeId {
    pub(crate) chunk: SpiceChunkId,
    pub(crate) code_hash: CodeHash,
}
