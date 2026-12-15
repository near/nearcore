use crate::spice::data_distributor_wire::wire_id;
use crate::spice::data_manager::{CodedId, RequestedId};
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::SpiceCodedDataIdentifier;
use near_primitives::types::ShardId;

#[test]
fn wire_id_inverts_the_requested_id_read_from_the_wire() {
    let block_hash = hash(b"block");
    let ids = [
        SpiceCodedDataIdentifier::ReceiptProof {
            block_hash,
            from_shard_id: ShardId::new(1),
            to_shard_id: ShardId::new(2),
        },
        SpiceCodedDataIdentifier::Witness { block_hash, shard_id: ShardId::new(3) },
    ];
    for id in ids {
        assert_eq!(wire_id(&RequestedId::Coded(CodedId::from(&id))), id);
    }
}
