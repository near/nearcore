use crate::test_utils::setup;
use crate::{Block, BlockHeader, Chain, Error};
use assert_matches::assert_matches;
use near_async::time::Clock;
use near_epoch_manager::EpochManagerAdapter;
use near_o11y::testonly::init_test_logger;
use near_primitives::epoch_block_info::BlockInfo;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::PartialMerkleTree;
use near_primitives::test_utils::TestBlockBuilder;
use near_primitives::validator_signer::ValidatorSigner;
use near_store::DBCol;
use near_store::adapter::StoreAdapter;
use std::sync::Arc;

fn build_blocks(
    chain: &Chain,
    epoch_manager: &dyn EpochManagerAdapter,
    signer: Arc<ValidatorSigner>,
    num_blocks: u64,
) -> Vec<Arc<Block>> {
    let mut blocks = vec![chain.get_block(&chain.genesis().hash().clone()).unwrap()];
    let mut block_merkle_tree = PartialMerkleTree::default();
    for i in 0..num_blocks as usize {
        // Only the first block after genesis is epoch-start; later prev blocks are
        // not yet in the epoch manager, so compute the hash only where it applies.
        let epoch_sync_data_hash = if blocks[i].header().is_genesis() {
            epoch_manager.compute_epoch_sync_data_hash(blocks[i].hash()).unwrap()
        } else {
            None
        };
        blocks.push(
            TestBlockBuilder::from_prev_block(Clock::real(), &blocks[i], signer.clone())
                .block_merkle_tree(&mut block_merkle_tree)
                .epoch_sync_data_hash(epoch_sync_data_hash)
                .build(),
        );
    }
    blocks
}

#[test]
fn chain_sync_headers() {
    init_test_logger();
    let (mut chain, epoch_manager, _, bls_signer) = setup(Clock::real());
    assert_eq!(chain.header_head().unwrap().height, 0);
    let mut blocks = build_blocks(&chain, epoch_manager.as_ref(), bls_signer, 4);

    chain
        .sync_block_headers(blocks.drain(1..).map(|block| block.header().clone().into()).collect())
        .unwrap();
    assert_eq!(chain.header_head().unwrap().height, 4);
}

#[test]
fn chain_sync_headers_keeps_head_consistent_on_bad_header() {
    init_test_logger();
    let (mut chain, epoch_manager, _, bls_signer) = setup(Clock::real());
    let blocks = build_blocks(&chain, epoch_manager.as_ref(), bls_signer, 5);

    let mut headers: Vec<Arc<BlockHeader>> =
        blocks[1..=4].iter().map(|block| block.header().clone().into()).collect();
    // The last header is unknown but invalid, so the batch fails after the
    // valid prefix has already been committed.
    let mut bad_header = blocks[5].header().clone();
    bad_header.set_prev_hash(CryptoHash::default());
    bad_header.init();
    headers.push(bad_header.into());

    let err = chain.sync_block_headers(headers).unwrap_err();
    assert_matches!(err, Error::InvalidSignature);
    assert_eq!(chain.header_head().unwrap().height, 4);

    // The valid successor is accepted on the next batch instead of being
    // stranded behind a header head that never advanced.
    chain.sync_block_headers(vec![blocks[5].header().clone().into()]).unwrap();
    assert_eq!(chain.header_head().unwrap().height, 5);
}

// Reproduces a bug where a header sync response with MAX_HEADERS headers and one extra header could
// stall header sync.
#[test]
fn chain_sync_headers_does_not_stall_on_fully_known_response() {
    init_test_logger();
    let (mut chain, epoch_manager, _, bls_signer) = setup(Clock::real());
    // Matches near_client::sync::header::MAX_BLOCK_HEADERS.
    const MAX_HEADERS: u64 = 512;
    let blocks = build_blocks(&chain, epoch_manager.as_ref(), bls_signer, MAX_HEADERS + 1);

    let mut headers: Vec<Arc<BlockHeader>> = blocks[1..=MAX_HEADERS as usize]
        .iter()
        .map(|block| block.header().clone().into())
        .collect();
    let mut bad_header = blocks[MAX_HEADERS as usize + 1].header().clone();
    bad_header.set_prev_hash(CryptoHash::default());
    bad_header.init();
    headers.push(bad_header.into());

    let err = chain.sync_block_headers(headers).unwrap_err();
    assert_matches!(err, Error::InvalidSignature);

    // An honest peer answers with exactly the range that is already stored, so
    // the all_known shortcut skips it.
    chain
        .sync_block_headers(
            blocks[1..=MAX_HEADERS as usize]
                .iter()
                .map(|block| block.header().clone().into())
                .collect(),
        )
        .unwrap();

    // Head should advance despite the previous invalid data
    assert_eq!(chain.header_head().unwrap().height, MAX_HEADERS);
}

/// A copy of `block`'s header re-signed by its producer. It has a new hash, and the approvals
/// still verify because they sign only the parent and the height.
fn resigned_copy(block: &Block, signer: &ValidatorSigner) -> Arc<BlockHeader> {
    let mut header = block.header().clone();
    header.set_timestamp(header.raw_timestamp() + 1);
    header.resign(signer);
    assert_ne!(header.hash(), block.hash());
    Arc::new(header)
}

/// Checks that header sync accepts a re-signed copy above the header head's last final block,
/// which can still become final, and skips copies at or below it, which never can. `blocks[3]`
/// is that final block.
fn assert_skips_copies_at_or_below_final(
    chain: &mut Chain,
    epoch_manager: &dyn EpochManagerAdapter,
    signer: &ValidatorSigner,
    blocks: &[Arc<Block>],
) {
    let above_final = resigned_copy(&blocks[4], signer);
    chain.sync_block_headers(vec![above_final.clone()]).unwrap();
    assert!(chain.get_block_header(above_final.hash()).is_ok());
    assert!(epoch_manager.get_block_info(above_final.hash()).is_ok());

    let at_or_below_final: Vec<_> =
        blocks[1..=3].iter().map(|block| resigned_copy(block, signer)).collect();
    chain.sync_block_headers(at_or_below_final.clone()).unwrap();
    for header in &at_or_below_final {
        assert!(chain.get_block_header(header.hash()).is_err());
        assert!(epoch_manager.get_block_info(header.hash()).is_err());
    }
}

/// A node that processed the blocks, so its final head is the same block.
#[test]
fn chain_sync_headers_skips_old_headers_after_block_processing() {
    init_test_logger();
    let (mut chain, epoch_manager, _, bls_signer) = setup(Clock::real());
    let blocks = build_blocks(&chain, epoch_manager.as_ref(), bls_signer.clone(), 5);
    for block in &blocks[1..] {
        chain.process_block_test(block.clone()).unwrap();
    }
    assert_eq!(chain.final_head().unwrap().height, 3);

    assert_skips_copies_at_or_below_final(&mut chain, epoch_manager.as_ref(), &bls_signer, &blocks);
}

/// A syncing node has processed no blocks, so its final head is still genesis, as it is after
/// epoch sync or state sync.
#[test]
fn chain_sync_headers_skips_old_headers_while_syncing() {
    init_test_logger();
    let (mut chain, epoch_manager, _, bls_signer) = setup(Clock::real());
    let blocks = build_blocks(&chain, epoch_manager.as_ref(), bls_signer.clone(), 5);
    chain
        .sync_block_headers(blocks[1..].iter().map(|block| block.header().clone().into()).collect())
        .unwrap();
    assert_eq!(chain.final_head().unwrap().height, 0);
    let header_head =
        chain.get_block_header(&chain.header_head().unwrap().last_block_hash).unwrap();
    assert_eq!(header_head.last_final_block(), blocks[3].hash());

    assert_skips_copies_at_or_below_final(&mut chain, epoch_manager.as_ref(), &bls_signer, &blocks);
}

#[spice_only_test]
fn chain_sync_headers_records_spice_block_info() {
    init_test_logger();
    let (mut chain, epoch_manager, _, bls_signer) = setup(Clock::real());
    let blocks = build_blocks(&chain, epoch_manager.as_ref(), bls_signer, 3);

    chain
        .sync_block_headers(blocks[1..].iter().map(|block| block.header().clone().into()).collect())
        .unwrap();

    for block in &blocks[1..] {
        let block_info = epoch_manager.get_block_info(block.hash()).unwrap();
        assert_eq!(
            block_info.last_certified_block_epoch(),
            block.header().prev_last_certified_block_epoch_id(),
        );
        assert_matches!(block_info.as_ref(), BlockInfo::V5(_));
    }
}

/// Builds a chain of `num_blocks` blocks on top of genesis and processes them.
fn process_blocks(
    chain: &mut Chain,
    signer: Arc<ValidatorSigner>,
    num_blocks: u64,
) -> Vec<Arc<Block>> {
    let mut blocks = vec![chain.get_block(&chain.genesis().hash().clone()).unwrap()];
    for i in 0..num_blocks as usize {
        let block =
            TestBlockBuilder::from_prev_block(Clock::real(), &blocks[i], signer.clone()).build();
        chain.process_block_test(block.clone()).unwrap();
        blocks.push(block);
    }
    blocks
}

#[test]
fn extra_sync_block_hashes_without_sync_prev_block() {
    init_test_logger();
    let (chain, _, _, _) = setup(Clock::real());

    // The sync prev block is not downloaded yet, so there are no extra blocks
    // to ask for until it arrives.
    let unknown_hash = CryptoHash::hash_bytes(b"sync prev block");
    assert_eq!(chain.get_extra_sync_block_hashes(&unknown_hash).unwrap(), vec![]);
}

#[test]
fn extra_sync_block_hashes_at_genesis() {
    init_test_logger();
    let (chain, _, _, _) = setup(Clock::real());

    // When genesis is the sync prev block, no block comes before it.
    let genesis_hash = *chain.genesis().hash();
    assert_eq!(chain.get_extra_sync_block_hashes(&genesis_hash).unwrap(), vec![]);
}

#[test]
fn extra_sync_block_hashes_walks_back_to_min_height_included() {
    init_test_logger();
    let (mut chain, _, _, signer) = setup(Clock::real());
    let blocks = process_blocks(&mut chain, signer, 4);
    let sync_prev_block = &blocks[4];

    let expected: Vec<CryptoHash> = if sync_prev_block.header().is_spice() {
        // With spice the extra blocks are the certification window, which
        // stops before genesis. These blocks certify no chunks, so the window
        // reaches back to the block after genesis.
        blocks[1..4].iter().rev().map(|block| *block.hash()).collect()
    } else {
        let min_height_included = sync_prev_block.chunks().min_height_included().unwrap();
        blocks[..4]
            .iter()
            .rev()
            .filter(|block| block.header().height() >= min_height_included)
            .map(|block| *block.hash())
            .collect()
    };
    assert!(!expected.is_empty());
    assert_eq!(chain.get_extra_sync_block_hashes(sync_prev_block.hash()).unwrap(), expected);
}

#[test]
fn extra_sync_block_hashes_returns_error_for_missing_header() {
    init_test_logger();
    let (mut chain, _, _, signer) = setup(Clock::real());
    let blocks = process_blocks(&mut chain, signer, 4);
    let sync_prev_block = &blocks[4];
    // The walk goes through block 3 only if that block is at or above the min
    // height included, which holds for blocks that carry the genesis chunks.
    assert!(sync_prev_block.chunks().min_height_included().unwrap() <= blocks[3].header().height());

    let mut store_update = chain.chain_store().store().store_update();
    store_update.delete(DBCol::BlockHeader, blocks[3].hash().as_bytes());
    store_update.commit();

    let err = chain.get_extra_sync_block_hashes(sync_prev_block.hash()).unwrap_err();
    assert_matches!(err, Error::DBNotFoundErr(_));
}
