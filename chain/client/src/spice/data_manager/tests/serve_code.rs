use super::*;
use crate::spice::data_manager::certification;
use crate::spice::data_manager::policy::witness;
use crate::spice::data_manager::serve::PRIORITY_HEIGHTS_BELOW_CUTOFF;
use crate::spice::data_manager::serve_cap::CODE_RECORD_FINAL_HEIGHTS;
use crate::spice::tests::store_code;
use itertools::Itertools as _;
use near_chain::spice::all_stake_fallback::{
    SPICE_FALLBACK_CERTIFICATION_DELAY, fallback_only_shard,
};
use near_chain::test_utils::{
    produce_spice_block_certifying_nothing, produce_spice_block_certifying_parent,
};
use near_parameters::RuntimeConfigStore;
use near_primitives::hash::hash;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::stateless_validation::validator_assignment::ChunkValidatorAssignments;
use near_primitives::types::BlockHeight;
use near_primitives::version::PROTOCOL_VERSION;

const CODE: &[u8] = b"contract code";

fn code_hash(code: &[u8]) -> CodeHash {
    CodeHash(hash(code))
}

/// The chunk of shard 0 in `block`.
fn chunk_of(block: &Block) -> SpiceChunkId {
    SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(0) }
}

/// The item asking for `code` at `chunk`.
fn code_item(chunk: &SpiceChunkId, code: &[u8]) -> RequestedItem {
    RequestedItem::ContractCode(ContractCodeId { chunk: chunk.clone(), code_hash: code_hash(code) })
}

/// What `server`, as the first producer of `chunk`'s shard, sends `requester` for `code` at
/// `chunk`.
fn serve_code(
    server: &mut SpiceDataServer,
    requester: &Requester,
    chunk: &SpiceChunkId,
    code: &[u8],
) -> Result<ServeOutcome, ServeError> {
    let me = shard_producer(chunk.shard_id.into(), 0);
    server.requested_parts(&me, requester, &code_item(chunk, code), test_now())
}

/// The designated validators of `chunk`.
fn designated(chain: &Chain, chunk: &SpiceChunkId) -> Arc<ChunkValidatorAssignments> {
    let header = chain.chain_store.get_block_header(&chunk.block_hash).unwrap();
    chain
        .epoch_manager
        .get_chunk_validator_assignments(header.epoch_id(), chunk.shard_id, header.height())
        .unwrap()
}

/// A validator designated for every one of `chunks`, other than their shard's first producer.
fn designated_for_all(chain: &Chain, chunks: &[&SpiceChunkId]) -> AccountId {
    let candidates = designated(chain, chunks[0]).ordered_chunk_validators();
    candidates
        .into_iter()
        .filter(|account| *account != shard_producer(chunks[0].shard_id.into(), 0))
        .find(|account| chunks.iter().all(|chunk| designated(chain, chunk).contains(account)))
        .expect("a validator is designated for every chunk")
}

/// A validator of `chunk`'s epoch not designated for it.
fn non_designated(chain: &Chain, chunk: &SpiceChunkId) -> AccountId {
    let designated = designated(chain, chunk);
    let header = chain.chain_store.get_block_header(&chunk.block_hash).unwrap();
    let epoch_info = chain.epoch_manager.get_epoch_info(header.epoch_id()).unwrap();
    epoch_info
        .validators_iter()
        .map(|validator| validator.take_account_id())
        .find(|validator| !designated.contains(validator))
        .expect("every validator is designated for the chunk")
}

/// A server whose background budgets are both spent.
fn server_without_background_budget(chain: &Chain) -> SpiceDataServer {
    server_with_background_budget(chain, 0, 0)
}

/// A server whose demoted budget holds `demoted_bytes` and whose unverified budget holds
/// `unverified_bytes`, neither refilling.
fn server_with_budgets(
    chain: &Chain,
    demoted_bytes: u64,
    unverified_bytes: u64,
) -> SpiceDataServer {
    let budget = |burst_bytes| BudgetConfig { bytes_per_second: 0, burst_bytes };
    test_server_with(
        chain,
        ServeConfig { unverified: budget(unverified_bytes), demoted: budget(demoted_bytes) },
    )
}

#[spice_only_test]
fn a_designated_validator_gets_accessed_code_twice_on_its_cap_and_then_only_from_a_background_budget()
 {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_without_background_budget(&chain);
    let validator = designated_for_all(&chain, &[&chunk]);
    let requester = Requester::Verified(validator.clone());

    for copies in 1..=2 {
        assert_matches!(
            serve_code(&mut server, &requester, &chunk, CODE),
            Ok(ServeOutcome::Served(ServedData::Code { id, bytes }))
                if id.code_hash == code_hash(CODE) && id.chunk == chunk && &*bytes == CODE
        );
        let charged = server.served_code().copies(&code_hash(CODE), &validator);
        assert_eq!(charged, Some(copies), "the cap is the code twice");
    }
    assert_matches!(serve_code(&mut server, &requester, &chunk, CODE), Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn a_code_recipient_over_its_cap_draws_on_the_demoted_budget() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_with_budgets(&chain, 0, CODE.len() as u64);
    let validator = designated_for_all(&chain, &[&chunk]);
    let requester = Requester::Verified(validator.clone());
    for _ in 0..2 {
        let served = serve_code(&mut server, &requester, &chunk, CODE);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    }

    let over_cap = serve_code(&mut server, &requester, &chunk, CODE);
    let spent = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(over_cap, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    assert_matches!(spent, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_code().copies(&code_hash(CODE), &validator), Some(2));
}

#[spice_only_test]
fn an_over_cap_code_request_draws_on_the_unverified_budget_once_the_demoted_one_is_spent() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_with_budgets(&chain, 0, CODE.len() as u64);
    let validator = designated_for_all(&chain, &[&chunk]);
    let requester = Requester::Verified(validator.clone());
    for _ in 0..2 {
        let served = serve_code(&mut server, &requester, &chunk, CODE);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    }

    let fallback = serve_code(&mut server, &requester, &chunk, CODE);
    let unverified = serve_code(&mut server, &Requester::Unverified(validator), &chunk, CODE);

    assert_matches!(fallback, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    // The fallback answer was charged to the unverified budget.
    assert_matches!(unverified, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn a_designated_validator_within_its_code_cap_is_served_while_every_background_budget_is_spent() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_without_background_budget(&chain);
    let requester = Requester::Verified(designated_for_all(&chain, &[&chunk]));

    let served = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
}

/// Produces blocks on `tip` until certification passes `height`, and returns the new tip.
fn certify_past(chain: &mut Chain, tip: &Arc<Block>, height: BlockHeight) -> Arc<Block> {
    let mut block = tip.clone();
    while witness::lowest_needed_height(&chain.chain_store).unwrap() <= height {
        assert!(block.header().height() < height + 10, "never certified");
        block = produce_spice_block_certifying_parent(chain, &block);
    }
    block
}

fn final_height(chain: &Chain) -> BlockHeight {
    chain.chain_store.final_head().unwrap().height
}

/// Asserts that a code record whose first copy was served at final height `first_final_height`
/// still counts by the final head.
fn assert_within_the_final_height_window(chain: &Chain, first_final_height: BlockHeight) {
    assert!(final_height(chain) < first_final_height + CODE_RECORD_FINAL_HEIGHTS);
}

#[spice_only_test]
fn a_requester_over_the_code_cap_is_served_again_once_the_final_head_advances() {
    let (mut chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_without_background_budget(&chain);
    let validator = designated_for_all(&chain, &[&chunk]);
    let requester = Requester::Verified(validator.clone());
    let first_final_height = final_height(&chain);
    for _ in 0..2 {
        let served = serve_code(&mut server, &requester, &chunk, CODE);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    }

    let mut tip = blocks[0].clone();
    while final_height(&chain) < first_final_height + CODE_RECORD_FINAL_HEIGHTS {
        assert_matches!(
            serve_code(&mut server, &requester, &chunk, CODE),
            Ok(ServeOutcome::Refused)
        );
        assert!(tip.header().height() < blocks[0].header().height() + 10, "never final");
        tip = produce_spice_block_certifying_nothing(&mut chain, &tip);
    }
    let lowest_uncertified = certification::lowest_uncertified_height(&chain.chain_store).unwrap();
    assert!(lowest_uncertified <= blocks[0].header().height(), "the chunk is uncertified");

    assert_matches!(
        serve_code(&mut server, &requester, &chunk, CODE),
        Ok(ServeOutcome::Served(ServedData::Code { .. }))
    );
    assert_eq!(server.served_code().copies(&code_hash(CODE), &validator), Some(1));
}

#[spice_only_test]
fn a_requester_claiming_the_same_code_at_several_heights_is_served_at_most_twice_its_size() {
    let (chain, blocks) = chain_with_shards_and_blocks(1, 3);
    let chunks: Vec<_> = blocks.iter().map(|block| chunk_of(block)).collect();
    for chunk in &chunks {
        store_code(&chain, chunk, &[CODE], &[CODE]);
    }
    let mut server = server_without_background_budget(&chain);
    let requester = Requester::Verified(designated_for_all(&chain, &chunks.iter().collect_vec()));

    for chunk in &chunks[..2] {
        let served = serve_code(&mut server, &requester, chunk, CODE);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    }
    let third = serve_code(&mut server, &requester, &chunks[2], CODE);

    assert_matches!(third, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn a_code_record_counts_for_its_window_after_the_chunk_is_certified() {
    let (mut chain, blocks) = chain_with_shards_and_blocks(1, 1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_without_background_budget(&chain);
    let validator = designated_for_all(&chain, &[&chunk]);
    let requester = Requester::Verified(validator.clone());
    let first_final_height = final_height(&chain);
    for _ in 0..2 {
        let served = serve_code(&mut server, &requester, &chunk, CODE);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    }

    certify_past(&mut chain, &blocks[0], blocks[0].header().height());
    assert_within_the_final_height_window(&chain, first_final_height);

    assert_matches!(serve_code(&mut server, &requester, &chunk, CODE), Ok(ServeOutcome::Refused));
    assert_eq!(server.served_code().copies(&code_hash(CODE), &validator), Some(2));
}

#[spice_only_test]
fn a_code_request_for_a_chunk_within_priority_heights_below_the_cutoff_is_served_under_the_usual_lanes()
 {
    let (mut chain, blocks) = chain_with_shards_and_blocks(1, 1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    certify_past(&mut chain, &blocks[0], blocks[0].header().height());
    let mut server = server_with_budgets(&chain, 0, CODE.len() as u64);
    let validator = designated_for_all(&chain, &[&chunk]);

    let verified = serve_code(&mut server, &Requester::Verified(validator.clone()), &chunk, CODE);
    let unverified =
        serve_code(&mut server, &Requester::Unverified(validator.clone()), &chunk, CODE);
    let unverified_again =
        serve_code(&mut server, &Requester::Unverified(validator.clone()), &chunk, CODE);

    assert_matches!(verified, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    assert_eq!(server.served_code().copies(&code_hash(CODE), &validator), Some(1));
    assert_matches!(unverified, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    assert_matches!(unverified_again, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn a_code_recipients_request_for_a_chunk_more_than_priority_heights_below_the_cutoff_draws_on_the_demoted_budget()
 {
    let (mut chain, blocks) = build_chain(1, 1, 100, &[]);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let height = blocks[0].header().height();
    certify_past(&mut chain, &blocks[0], height + PRIORITY_HEIGHTS_BELOW_CUTOFF);
    // Each budget admits one answer and does not refill.
    let mut server = server_with_budgets(&chain, 1, 1);
    let validator = designated_for_all(&chain, &[&chunk]);
    let requester = Requester::Verified(validator.clone());

    let validators = serve_code(&mut server, &requester, &chunk, CODE);
    let unverified = serve_code(&mut server, &Requester::Unverified(validator), &chunk, CODE);
    let validators_again = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(validators, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    // The validator's answer left the unverified budget untouched.
    assert_matches!(unverified, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    // A `Priority` answer would leave the validator within its cap.
    assert_matches!(validators_again, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_code().len(), 0);
}

#[spice_only_test]
fn an_unverified_code_request_is_served_from_the_unverified_budget() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_with_background_budget(&chain, 0, CODE.len() as u64);
    let requester = Requester::Unverified(designated_for_all(&chain, &[&chunk]));

    let first = serve_code(&mut server, &requester, &chunk, CODE);
    let second = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(
        first,
        Ok(ServeOutcome::Served(ServedData::Code { bytes, .. })) if &*bytes == CODE
    );
    assert_matches!(second, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_code().len(), 0);
}

#[spice_only_test]
fn an_unverified_code_request_refused_by_its_budget_reads_no_code() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    let mut server = server_without_background_budget(&chain);

    let served =
        serve_code(&mut server, &Requester::Unverified(producers()[1].clone()), &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn code_missing_from_the_claimed_chunks_accesses_is_not_stored_and_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    let other: &[u8] = b"other code";
    store_code(&chain, &chunk, &[other], &[CODE, other]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(designated_for_all(&chain, &[&chunk]));

    let served = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::NotStored));
    assert_eq!(server.served_code().len(), 0);
}

#[spice_only_test]
fn accessed_code_missing_from_the_trie_is_not_stored_and_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(designated_for_all(&chain, &[&chunk]));

    let served = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::NotStored));
    assert_eq!(server.served_code().len(), 0);
}

#[spice_only_test]
fn code_of_a_chunk_without_stored_accesses_is_not_stored_and_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(designated_for_all(&chain, &[&chunk]));

    let served = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::NotStored));
    assert_eq!(server.served_code().len(), 0);
}

#[spice_only_test]
fn a_code_request_to_a_node_not_producing_the_claimed_chunk_is_a_fault() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(designated_for_all(&chain, &[&chunk]));

    let served = server.requested_parts(
        &shard_producer(1, 0),
        &requester,
        &code_item(&chunk, CODE),
        test_now(),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::NotAProducer)));
}

/// The number of blocks after which the fallback of the first block's chunks is open at the
/// head's next height: nothing else is certified, so they are certifiable since their own height,
/// 1.
const BLOCKS_OPENING_THE_FALLBACK: usize = SPICE_FALLBACK_CERTIFICATION_DELAY as usize;

#[spice_only_test]
fn a_validator_not_designated_for_the_chunk_draws_on_the_unverified_budget_until_its_fallback_opens()
 {
    let (mut chain, blocks) = chain_with_fallback_validators(BLOCKS_OPENING_THE_FALLBACK - 1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_with_background_budget(&chain, 0, CODE.len() as u64);
    let validator = non_designated(&chain, &chunk);
    let requester = Requester::Verified(validator.clone());
    let background = serve_code(&mut server, &requester, &chunk, CODE);
    let spent = serve_code(&mut server, &requester, &chunk, CODE);
    assert_matches!(background, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    assert_matches!(spent, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_code().len(), 0);
    let tip = blocks.last().unwrap();

    process_block_at(&mut chain, tip, tip.header().height() + 1);

    let served = serve_code(&mut server, &requester, &chunk, CODE);
    assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    assert_eq!(server.served_code().copies(&code_hash(CODE), &validator), Some(1));
}

/// The first block taking a fallback-only slot in `chain_with_fallback_validators`, with the
/// chain processed up to it, and the chunk that slot picks.
fn fallback_only_chunk() -> (Chain, SpiceChunkId) {
    // Epochs of 100 blocks over 2 shards open a slot every 50 heights.
    let (chain, blocks) = chain_with_fallback_validators(50);
    let block = blocks.last().unwrap();
    let shard_id = fallback_only_shard(chain.epoch_manager.as_ref(), block.header())
        .unwrap()
        .expect("the block takes a fallback-only slot");
    (chain, SpiceChunkId { block_hash: *block.hash(), shard_id })
}

#[spice_only_test]
fn a_fallback_only_chunks_code_is_served_to_a_validator_of_its_epoch_not_designated_for_it() {
    let (chain, chunk) = fallback_only_chunk();
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(non_designated(&chain, &chunk));

    let served = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })));
}

#[spice_only_test]
fn an_account_outside_the_chunks_epoch_draws_on_the_unverified_budget_even_while_its_fallback_is_open()
 {
    let (chain, chunk) = fallback_only_chunk();
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = server_with_background_budget(&chain, 0, CODE.len() as u64);
    let requester = Requester::Verified(account("outsider.near"));

    let background = serve_code(&mut server, &requester, &chunk, CODE);
    let spent = serve_code(&mut server, &requester, &chunk, CODE);

    assert_matches!(background, Ok(ServeOutcome::Served(ServedData::Code { .. })));
    assert_matches!(spent, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_code().len(), 0);
}

/// A validator pulls the witnesses its pull gate makes pullable at its newest block, as of the
/// block's parent; a producer whose head is that parent serves the code of those chunks.
#[spice_only_test]
fn a_holder_at_the_requesters_parent_serves_every_code_its_pull_gate_made_needed() {
    let (chain, blocks) = chain_with_fallback_validators(BLOCKS_OPENING_THE_FALLBACK);
    let parent = blocks.last().unwrap();
    assert_eq!(chain.head().unwrap().last_block_hash, *parent.hash());
    let newest = build_block_at(&chain, parent, parent.header().height() + 1);
    let validator = non_designated(&chain, &chunk_of(&blocks[0]));
    let pullable = witness::made_pullable_by(
        &chain.chain_store.store().chain_store(),
        chain.epoch_manager.as_ref(),
        &validator,
        &newest,
    )
    .unwrap();
    let chunks: Vec<SpiceChunkId> = pullable
        .into_iter()
        .map(|id| match id {
            CodedId::Witness(chunk) => chunk,
            CodedId::ReceiptProof(_) => unreachable!("the pull gate returns witnesses"),
        })
        .collect();
    assert!(chunks.contains(&chunk_of(&blocks[0])), "the fallback opens at the newest block");
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator);

    for chunk in &chunks {
        let code = format!("code of {chunk:?}").into_bytes();
        store_code(&chain, chunk, &[&code], &[&code]);
        let served = serve_code(&mut server, &requester, chunk, &code);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Code { .. })), "{chunk:?}");
    }
}

#[test]
fn the_code_length_cap_is_the_runtime_contract_size_limit() {
    let config = RuntimeConfigStore::new().get_config(PROTOCOL_VERSION).clone();
    assert_eq!(
        policy::contract_code::MAX_CONTRACT_SIZE,
        config.wasm_config.limit_config.max_contract_size
    );
}
