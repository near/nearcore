use super::*;
use bytesize::ByteSize;
use near_parameters::{RuntimeConfig, RuntimeConfigStore};
use near_primitives::chains::{MAINNET, TESTNET};
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};

/// One small part under a commitment claiming `encoded_length`.
fn claiming(encoded_length: u64) -> (SpiceDataCommitment, Vec<SpiceDataPart>) {
    let (mut commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    commitment.encoded_length = encoded_length;
    parts.truncate(1);
    (commitment, parts)
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_encoded_length_over_its_kinds_cap_is_rejected_for_a_tracked_item_and_an_orphan() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain);
    let tracked = manager.track_needed_proof(&blocks[0]);
    assert!(manager.is_tracking(&tracked));
    let unknown_block = hash(b"unknown block");
    let orphan_proof = DataId::receipt_proof(unknown_block, ShardId::new(0), ShardId::new(1));
    let orphan_witness = DataId::Coded(CodedId::Witness(SpiceChunkId {
        block_hash: unknown_block,
        shard_id: ShardId::new(0),
    }));
    let cases = [
        (&tracked, receipt_proof::MAX_ENCODED_LENGTH),
        (&orphan_proof, receipt_proof::MAX_ENCODED_LENGTH),
        (&orphan_witness, witness::MAX_ENCODED_LENGTH),
    ];
    for (id, cap) in cases {
        for encoded_length in [cap + 1, u64::MAX] {
            let (commitment, parts) = claiming(encoded_length);
            let result = manager.manager.verify_from(&producers()[0], id, &commitment, parts);
            assert_matches!(
                result,
                Err(PartialDataError::Rejected(Rejected::SizeOutOfBounds)),
                "{id:?}"
            );
        }
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_encoded_length_at_its_kinds_cap_is_accepted() {
    let (chain, _) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let unknown_block = hash(b"unknown block");
    let cases = [
        (
            DataId::receipt_proof(unknown_block, ShardId::new(0), ShardId::new(1)),
            receipt_proof::MAX_ENCODED_LENGTH,
        ),
        (
            DataId::Coded(CodedId::Witness(SpiceChunkId {
                block_hash: unknown_block,
                shard_id: ShardId::new(0),
            })),
            witness::MAX_ENCODED_LENGTH,
        ),
    ];
    for (id, cap) in cases {
        let (commitment, parts) = claiming(cap);

        let result = manager.receive_from(&producers()[0], &id, &commitment, parts);

        assert_matches!(result, Ok(PartsOutcome::Collecting), "{id:?}");
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_encoded_length_at_the_receipt_proof_cap_is_collected_for_a_tracked_item() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let (commitment, mut parts) =
        encode_garbage_to_wire(receipt_proof::MAX_ENCODED_LENGTH as usize);
    parts.truncate(1);

    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
}

/// One small part with a Merkle proof of `proof_items` items.
fn with_proof_items(proof_items: usize) -> (SpiceDataCommitment, Vec<SpiceDataPart>) {
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(1);
    let item = MerklePathItem { hash: CryptoHash::default(), direction: Direction::Left };
    parts[0].merkle_proof = vec![item; proof_items];
    (commitment, parts)
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_merkle_proof_taller_than_any_items_tree_is_rejected_for_a_tracked_item_and_an_orphan() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain);
    let tracked = manager.track_needed_proof(&blocks[0]);
    assert!(manager.is_tracking(&tracked));
    let orphan = DataId::receipt_proof(hash(b"unknown block"), ShardId::new(0), ShardId::new(1));
    for id in [&tracked, &orphan] {
        let (commitment, parts) = with_proof_items(MAX_MERKLE_PROOF_ITEMS + 1);

        let result = manager.manager.verify_from(&producers()[0], id, &commitment, parts);

        assert_matches!(
            result,
            Err(PartialDataError::Rejected(Rejected::SizeOutOfBounds)),
            "{id:?}"
        );
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_merkle_proof_as_tall_as_the_tallest_tree_is_parked() {
    let (chain, _) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let orphan = DataId::receipt_proof(hash(b"unknown block"), ShardId::new(0), ShardId::new(1));
    let (commitment, parts) = with_proof_items(MAX_MERKLE_PROOF_ITEMS);

    let result = manager.receive_from(&producers()[0], &orphan, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
}

/// An item's parts are its chunk producers', which an epoch's chunk-producer seats bound.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn max_requested_parts_covers_the_chunk_producers_of_every_epoch_with_spice() {
    for chain_id in [MAINNET, TESTNET] {
        let config_store = EpochConfigStore::for_chain_id(chain_id, None).unwrap();
        for protocol_version in ProtocolFeature::Spice.protocol_version()..=PROTOCOL_VERSION {
            let seats = config_store.get_config(protocol_version).num_chunk_producer_seats;

            assert!(seats as usize <= MAX_REQUESTED_PARTS, "{chain_id} {protocol_version}");
        }
    }
}

/// The runtime configs of every protocol version with SPICE.
fn spice_runtime_configs() -> Vec<Arc<RuntimeConfig>> {
    let config_store = RuntimeConfigStore::new();
    let configs: Vec<_> = (ProtocolFeature::Spice.protocol_version()..=PROTOCOL_VERSION)
        .map(|protocol_version| config_store.get_config(protocol_version).clone())
        .collect();
    assert!(!configs.is_empty(), "no protocol version has SPICE");
    configs
}

/// The receipts one chunk sends one shard fit in the grant; the proof and the encoding add little.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn the_receipt_proof_cap_is_above_the_largest_bandwidth_grant() {
    for config in spice_runtime_configs() {
        let max_single_grant = config.bandwidth_scheduler_config.max_single_grant;

        assert!(max_single_grant + ByteSize::mib(1).0 <= receipt_proof::MAX_ENCODED_LENGTH);
    }
}

/// A witness's state proof, incoming receipts and transactions are bounded by soft limits that
/// one item may overshoot; the witness cap stays above their sum.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn the_witness_cap_is_above_the_runtime_limits_on_a_witness() {
    for config in spice_runtime_configs() {
        let limits = &config.wasm_config.limit_config;
        let witness_config = &config.witness_config;
        let pre_state = witness_config.main_storage_proof_size_soft_limit
            + limits.per_receipt_storage_proof_size_limit as u64
            + witness_config.new_transactions_validation_state_size_soft_limit;
        let incoming_receipts = config.bandwidth_scheduler_config.max_shard_bandwidth;
        let transactions =
            witness_config.combined_transactions_size_limit as u64 + limits.max_transaction_size;

        let bound = pre_state + incoming_receipts + transactions + ByteSize::mib(1).0;

        assert!(bound <= witness::MAX_ENCODED_LENGTH, "{bound} bytes");
    }
}
