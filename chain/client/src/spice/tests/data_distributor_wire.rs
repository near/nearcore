use crate::spice::data_distributor_wire::{data_id, wire_id};
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::types::ShardId;

#[test]
fn wire_id_inverts_the_data_id_read_from_the_wire() {
    let block_hash = hash(b"block");
    let ids = [
        SpiceDataIdentifier::ReceiptProof {
            block_hash,
            from_shard_id: ShardId::new(1),
            to_shard_id: ShardId::new(2),
        },
        SpiceDataIdentifier::Witness { block_hash, shard_id: ShardId::new(3) },
    ];
    for id in ids {
        assert_eq!(wire_id(&data_id(&id)), id);
    }
}
