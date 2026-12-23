use crate::setup::builder::TestLoopBuilder;
use crate::setup::network_rules::NetworkRequestsMatcher;
use borsh::BorshDeserialize;
use near_chain::{Block, Error, Provenance};
use near_client::Client;
use near_o11y::testonly::init_test_logger;
use near_primitives::sharding::{ShardChunkHeader, ShardChunkHeaderInner};
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::ShardId;
use near_primitives::validator_signer::ValidatorSigner;
use std::collections::BTreeMap;
use std::sync::Arc;

const NOT_BREAKING_CHANGE_MSG: &str = "Not a breaking change";
const BLOCK_NOT_PARSED_MSG: &str = "Corrupt block didn't parse";

/// We ensure there are SOME change between these blocks.
/// We check that they are NOT in fields that can be mutated and still pass validation by design.
fn is_breaking_block_change(original: &Block, corrupt: &Block) -> bool {
    original.header().latest_protocol_version() == corrupt.header().latest_protocol_version()
        && original.header().timestamp() == corrupt.header().timestamp()
        && original != corrupt
}

/// Parses the corrupt block, recomputes its body hash, resigns it, and starts processing it.
///
/// Returns `Ok(processing_error)` if corrupt block was parsed and its processing failed.
/// Returns `Ok(reason)` if corrupt block wasn't parsed or had changes that are not breaking by design.
/// Returns `Err(reason)` if corrupt block was not rejected.
fn check_corrupt_block(
    client: &mut Client,
    signer: &ValidatorSigner,
    corrupt_block_vec: Vec<u8>,
    correct_block: &Block,
    corrupted_bit_idx: usize,
) -> Result<String, String> {
    let Ok(mut corrupt_block) = Block::try_from_slice(corrupt_block_vec.as_slice()) else {
        return Ok(BLOCK_NOT_PARSED_MSG.to_string());
    };
    let body_hash = corrupt_block.compute_block_body_hash().unwrap();
    corrupt_block.mut_header().set_block_body_hash(body_hash);
    corrupt_block.mut_header().resign(signer);

    if !is_breaking_block_change(correct_block, &corrupt_block) {
        return Ok(NOT_BREAKING_CHANGE_MSG.to_string());
    }

    // `start_process_block` returns after validation and does not wait for chunk application,
    // which runs as test loop events. Waiting here would never return.
    match client.start_process_block(Arc::new(corrupt_block).into(), Provenance::NONE) {
        Ok(()) => Err(format!("Corrupt block with bit {corrupted_bit_idx} flipped was accepted.")),
        // The block was not rejected. It waits for chunks and may be accepted later.
        Err(Error::ChunksMissing(_)) => Err(format!(
            "Corrupt block with bit {corrupted_bit_idx} flipped was not rejected, it waits for chunks."
        )),
        Err(e) => Ok(e.to_string()),
    }
}

/// Sets `shard_id` of all chunk headers in a block to 100.
/// Expects the block to fail processing with `InvalidShardId`.
#[test]
fn test_change_shard_id_to_invalid() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().build();
    let validator_signer = create_test_signer(env.node_datas[0].account_id.as_str());
    let mut node = env.validator_mut();
    let client = &mut node.client_actor().client;

    // Use an already processed block: it carries valid approvals, so processing the corrupt
    // copy reaches the shard id check instead of failing the earlier approvals check.
    let head = client.chain.head().unwrap();
    let mut block = client.chain.get_block(&head.last_block_hash).unwrap();

    // 1. Corrupt chunks
    let bad_shard_id = ShardId::new(100);
    let mut new_chunks = vec![];
    for chunk in block.chunks().iter_raw() {
        let mut new_chunk = chunk.clone();
        match &mut new_chunk {
            ShardChunkHeader::V1(new_chunk) => new_chunk.inner.shard_id = bad_shard_id,
            ShardChunkHeader::V2(new_chunk) => new_chunk.inner.shard_id = bad_shard_id,
            ShardChunkHeader::V3(new_chunk) => match &mut new_chunk.inner {
                ShardChunkHeaderInner::V1(inner) => inner.shard_id = bad_shard_id,
                ShardChunkHeaderInner::V2(inner) => inner.shard_id = bad_shard_id,
                ShardChunkHeaderInner::V3(inner) => inner.shard_id = bad_shard_id,
                ShardChunkHeaderInner::V4(inner) => inner.shard_id = bad_shard_id,
                ShardChunkHeaderInner::V5(inner) => inner.shard_id = bad_shard_id,
                ShardChunkHeaderInner::V6(inner) => inner.shard_id = bad_shard_id,
            },
        };
        new_chunks.push(new_chunk);
    }
    let mut_block = Arc::make_mut(&mut block);
    mut_block.set_chunks(new_chunks);

    // 2. Rehash and resign
    let body_hash = mut_block.compute_block_body_hash().unwrap();
    mut_block.mut_header().set_block_body_hash(body_hash);
    mut_block.mut_header().resign(&validator_signer);

    // Try to process corrupt block and expect code to notice invalid shard_id
    let res = client.process_block_test(block.into(), Provenance::NONE);
    match res {
        Err(Error::InvalidShardId(shard_id)) => assert_eq!(shard_id, bad_shard_id),
        Err(e) => panic!("Failed with error {e:?} instead of Error::InvalidShardId(100)."),
        Ok(_) => panic!("Block processing of a corrupt block succeeded."),
    }
}

/// Take the next block of the validator and keep it from the RPC node. This is the correct
/// block.
/// For each bit of the correct block, make one corrupt block:
/// - serialize the correct block
/// - flip the bit
/// - deserialize the result
/// - resign the result with the validator key
/// If the corrupt block can be parsed, the RPC node tries to process it and must fail.
/// After all corrupt blocks, the RPC node processes the correct block and must succeed,
/// then the chain and execution must still make progress.
///
/// Checks are performed for all bits even if some of them fail.
/// Results are accumulated in `errs` and `oks` vectors.
/// Test fails if
/// - `errs` is not empty which means that for some bit the corrupt block was not rejected.
/// - `oks` only contain trivial errors which means that nothing was checked actually.
/// - the correct block cannot be processed after all corrupt blocks.
///
/// `oks` should include various validation errors that correspond to data changed with a bit flip.
/// The sanity check prints how many corrupt blocks each reason rejected.
#[test]
fn slow_test_check_process_flipped_block_fails() {
    // Note: intentionally not initializing logging because otherwise this test logs too much.
    let mut env = TestLoopBuilder::new().enable_rpc().build();
    let validator_signer = create_test_signer(env.node_datas[0].account_id.as_str());

    // Drop the broadcast of the next block, so the RPC node does not get it.
    let height = env.validator().head().height + 1;
    let drop_block_rule = env
        .node_network(0)
        .drop_messages(NetworkRequestsMatcher::block_broadcasts(height..height + 1));
    env.validator_runner().run_until_head_height(height);
    let correct_block = env.validator().client().chain.get_block_by_height(height).unwrap();
    let block_vec = borsh::to_vec(&correct_block).unwrap();

    let mut rpc_node = env.rpc_node_mut();
    let client = &mut rpc_node.client_actor().client;

    // List of reasons `check_corrupt_block` returned `Err`.
    // Should be empty.
    let mut errs = vec![];
    // List of reasons `check_corrupt_block` returned `Ok`.
    // Should contain various validation errors.
    let mut oks = vec![];
    for corrupted_bit_idx in 0..block_vec.len() * 8 {
        let mut corrupt_block_vec = block_vec.clone();
        corrupt_block_vec[corrupted_bit_idx / 8] ^= 1 << (corrupted_bit_idx % 8);
        match check_corrupt_block(
            client,
            &validator_signer,
            corrupt_block_vec,
            &correct_block,
            corrupted_bit_idx,
        ) {
            Err(e) => errs.push(e),
            Ok(o) => oks.push(o),
        }
    }

    assert!(errs.is_empty(), "some corrupt blocks were not rejected: {errs:?}");
    // Number of corrupt blocks per rejection reason.
    let mut reason_counts = BTreeMap::<&str, usize>::new();
    for ok in &oks {
        *reason_counts.entry(ok.as_str()).or_default() += 1;
    }
    // An orphan is not checked against its unknown parent, so it does not count either.
    let orphan_msg = Error::Orphan.to_string();
    let num_rejected_by_validation = oks
        .iter()
        .filter(|e| {
            *e != NOT_BREAKING_CHANGE_MSG && *e != BLOCK_NOT_PARSED_MSG && **e != orphan_msg
        })
        .count();
    assert!(
        num_rejected_by_validation > 0,
        "no corrupt block reached block validation: each one either failed to parse, was an orphan, or changed only fields that may change: {reason_counts:#?}"
    );

    // The corrupt blocks must not affect processing of the correct block. The RPC node may not
    // have the chunk parts. Then the block waits for them in the missing chunks pool.
    drop_block_rule.remove();
    let correct_hash = *correct_block.hash();
    match client.start_process_block(correct_block.into(), Provenance::NONE) {
        Ok(()) | Err(Error::ChunksMissing(_)) => {}
        Err(e) => panic!("correct block failed: {e:?}"),
    }
    env.rpc_runner().run_until_head_height(height + 3);
    // With SPICE, execution runs behind block processing. Check that it also kept up.
    env.rpc_runner().run_until_executed_height(height + 3);
    let rpc_chain = &env.rpc_node().client().chain;
    assert_eq!(rpc_chain.get_block_by_height(height).unwrap().hash(), &correct_hash);
}
