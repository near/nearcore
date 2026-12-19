use crate::bandwidth_scheduler::BandwidthRequests;
use crate::congestion_info::CongestionInfo;
use crate::reed_solomon::reed_solomon_encode;
use crate::sharding::shard_chunk_header_inner::ShardChunkHeaderInnerV4;
use crate::sharding::{
    EncodedShardChunkBody, ShardChunk, ShardChunkHeader, ShardChunkHeaderInner, ShardChunkHeaderV1,
    ShardChunkHeaderV3, ShardChunkV1, ShardChunkWithEncoding, TransactionReceipt,
};
use crate::types::StateRoot;
use crate::validator_signer::EmptyValidatorSigner;
use near_primitives_core::hash::CryptoHash;
use near_primitives_core::types::{Balance, BlockHeight, Gas, ProtocolVersion, ShardId};
use near_primitives_core::version::PROD_GENESIS_PROTOCOL_VERSION;

type ShardChunkReedSolomon = reed_solomon_erasure::galois_8::ReedSolomon;

/// The shard_ids, state_roots and congestion_infos must be in the same order.
pub fn genesis_chunks(
    state_roots: Vec<StateRoot>,
    congestion_infos: Vec<CongestionInfo>,
    shard_ids: &[ShardId],
    initial_gas_limit: Gas,
    genesis_height: BlockHeight,
    genesis_protocol_version: ProtocolVersion,
) -> Vec<ShardChunk> {
    assert!(genesis_protocol_version > PROD_GENESIS_PROTOCOL_VERSION);
    let rs = ShardChunkReedSolomon::new(1, 2).unwrap();
    let state_roots = if state_roots.len() == shard_ids.len() {
        state_roots
    } else {
        assert_eq!(state_roots.len(), 1);
        std::iter::repeat(state_roots[0]).take(shard_ids.len()).collect()
    };

    let mut chunks = vec![];

    let num = shard_ids.len();
    assert_eq!(state_roots.len(), num);

    for (shard_index, &shard_id) in shard_ids.iter().enumerate() {
        let state_root = state_roots[shard_index];
        let congestion_info = congestion_infos[shard_index];

        let mut chunk = genesis_chunk(
            &rs,
            genesis_height,
            initial_gas_limit,
            shard_id,
            state_root,
            congestion_info,
        );
        chunk.set_height_included(genesis_height);
        chunks.push(chunk);
    }

    chunks
}

// Creates the genesis encoded shard chunk. The genesis chunks have most of the
// fields set to defaults. The remaining fields are set to the provided values.
fn genesis_chunk(
    rs: &ShardChunkReedSolomon,
    genesis_height: u64,
    initial_gas_limit: Gas,
    shard_id: ShardId,
    state_root: CryptoHash,
    congestion_info: CongestionInfo,
) -> ShardChunk {
    // TODO(spice): convert genesis chunk into tx-only chunk same as regular chunk.
    let (chunk, _) = ShardChunkWithEncoding::new(
        CryptoHash::default(),
        state_root,
        CryptoHash::default(),
        genesis_height,
        shard_id,
        Gas::ZERO,
        initial_gas_limit,
        Balance::ZERO,
        vec![],
        vec![],
        vec![],
        CryptoHash::default(),
        CryptoHash::default(),
        congestion_info,
        BandwidthRequests::empty(),
        None,
        &EmptyValidatorSigner::default().into(),
        rs,
    );
    let encoded_chunk = chunk.into_parts().1;
    encoded_chunk.decode_chunk().expect("Failed to decode genesis chunk")
}

pub fn pinet_genesis_chunks(
    state_roots: Vec<StateRoot>,
    congestion_infos: Vec<CongestionInfo>,
    shard_ids: &[ShardId],
    initial_gas_limit: Gas,
    genesis_height: BlockHeight,
) -> Vec<ShardChunk> {
    assert_eq!(state_roots.len(), shard_ids.len());
    assert_eq!(congestion_infos.len(), shard_ids.len());

    let rs = ShardChunkReedSolomon::new(1, 2).unwrap();
    let (parts, encoded_length) = reed_solomon_encode(&rs, &TransactionReceipt(vec![], vec![]));
    let (encoded_merkle_root, _) = EncodedShardChunkBody { parts }.get_merkle_hash_and_paths();

    let mut chunks = vec![];
    for ((&shard_id, state_root), congestion_info) in
        shard_ids.iter().zip(state_roots).zip(congestion_infos)
    {
        let inner = ShardChunkHeaderInner::V4(ShardChunkHeaderInnerV4 {
            prev_block_hash: CryptoHash::default(),
            prev_state_root: state_root,
            prev_outcome_root: CryptoHash::default(),
            encoded_merkle_root,
            encoded_length: encoded_length as u64,
            height_created: genesis_height,
            shard_id,
            prev_gas_used: Gas::ZERO,
            gas_limit: initial_gas_limit,
            prev_balance_burnt: Balance::ZERO,
            prev_outgoing_receipts_root: CryptoHash::default(),
            tx_root: CryptoHash::default(),
            prev_validator_proposals: vec![],
            congestion_info,
            bandwidth_requests: BandwidthRequests::empty(),
        });
        let header = ShardChunkHeaderV3::from_inner(inner, &EmptyValidatorSigner::default().into());
        let mut chunk = ShardChunk::new(ShardChunkHeader::V3(header), vec![], vec![]);
        chunk.set_height_included(genesis_height);
        chunks.push(chunk);
    }

    chunks
}

pub fn prod_genesis_chunks(
    state_roots: Vec<StateRoot>,
    shard_ids: &[ShardId],
    initial_gas_limit: Gas,
    genesis_height: BlockHeight,
) -> Vec<ShardChunk> {
    assert_eq!(state_roots.len(), 1);
    assert_eq!(shard_ids.len(), 1);

    let rs = ShardChunkReedSolomon::new(1, 2).unwrap();
    let (transaction_receipts_parts, encoded_length) =
        reed_solomon_encode(&rs, &TransactionReceipt(vec![], vec![]));
    let content = EncodedShardChunkBody { parts: transaction_receipts_parts };
    let (encoded_merkle_root, _) = content.get_merkle_hash_and_paths();

    let header = ShardChunkHeaderV1::new(
        CryptoHash::default(),
        state_roots[0],
        CryptoHash::default(),
        encoded_merkle_root,
        encoded_length as u64,
        genesis_height,
        shard_ids[0],
        Gas::ZERO,
        initial_gas_limit,
        Balance::ZERO,
        CryptoHash::default(),
        CryptoHash::default(),
        vec![],
        &EmptyValidatorSigner::default().into(),
    );

    let mut chunk = ShardChunk::V1(ShardChunkV1 {
        chunk_hash: header.chunk_hash().clone(),
        header,
        transactions: vec![],
        prev_outgoing_receipts: vec![],
    });
    chunk.set_height_included(genesis_height);

    vec![chunk]
}
