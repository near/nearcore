//! The ids the data distributor actor puts on the wire for the data manager's ids.

#[cfg(test)]
use crate::spice::data_manager::DataId;
use crate::spice::data_manager::{CodedId, RequestedId};
use near_primitives::spice::partial_data::SpiceDataIdentifier;

pub(crate) fn wire_id(id: &RequestedId) -> SpiceDataIdentifier {
    match id {
        RequestedId::Coded(CodedId::ReceiptProof(id)) => SpiceDataIdentifier::ReceiptProof {
            block_hash: id.source.block_hash,
            from_shard_id: id.source.shard_id,
            to_shard_id: id.to_shard,
        },
        RequestedId::Coded(CodedId::Witness(chunk_id)) => SpiceDataIdentifier::Witness {
            block_hash: chunk_id.block_hash,
            shard_id: chunk_id.shard_id,
        },
        RequestedId::ContractCode { code_hash, chunk } => SpiceDataIdentifier::ContractCode {
            block_hash: chunk.block_hash,
            shard_id: chunk.shard_id,
            code_hash: code_hash.clone(),
        },
    }
}

/// The wire id of a witness or receipt proof.
#[cfg(test)]
pub(crate) fn coded_wire_id(id: &DataId) -> SpiceDataIdentifier {
    let DataId::Coded(id) = id else { panic!("contract code has no wire id without a chunk") };
    wire_id(&RequestedId::from(id.clone()))
}
