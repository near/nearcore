use crate::spice::data_distributor_wire::wire_id;
use crate::spice::data_manager::RequestedId;
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::ShardId;

#[test]
fn wire_id_inverts_the_requested_id_read_from_the_wire() {
    let block_hash = hash(b"block");
    let ids = [
        SpiceDataIdentifier::ReceiptProof {
            block_hash,
            from_shard_id: ShardId::new(1),
            to_shard_id: ShardId::new(2),
        },
        SpiceDataIdentifier::Witness { block_hash, shard_id: ShardId::new(3) },
        SpiceDataIdentifier::ContractCode {
            block_hash,
            shard_id: ShardId::new(4),
            code_hash: CodeHash(CryptoHash::hash_bytes(b"code")),
        },
    ];
    for id in ids {
        assert_eq!(wire_id(&RequestedId::from(&id)), id);
    }
}
