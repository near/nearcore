use crate::spice::data_manager::CodedId;
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::SpiceCodedDataIdentifier;
use near_primitives::types::ShardId;

#[test]
fn a_coded_id_read_from_the_wire_converts_back_to_the_same_wire_id() {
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
        assert_eq!(SpiceCodedDataIdentifier::from(&CodedId::from(&id)), id);
    }
}
