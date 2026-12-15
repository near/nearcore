use crate::spice::all_stake_fallback::{
    ChunkRecipients, SPICE_FALLBACK_CERTIFICATION_DELAY, all_stake_fallback_assignment,
    fallback_only_shard_index, is_fallback_only_chunk,
};
use crate::spice::core::SpiceCoreReader;
use crate::spice::core_writer_actor::ProcessedBlock;
use crate::spice::tests::core::{
    block_builder, block_certification_core_statements, build_block, core_reader,
    core_writer_actor, endorse_chunk, endorsement_into_core_statement,
    invalid_execution_result_for_chunk, process_block, setup, setup_with_validators,
    test_chunk_endorsement, test_execution_result_for_chunk,
};
use crate::test_utils::get_chain_with_genesis_and_epoch_config_store;
use crate::{Block, Chain};
use assert_matches::assert_matches;
use near_async::messaging::Handler as _;
use near_async::time::Clock;
use near_chain_configs::DEFAULT_GC_NUM_EPOCHS_TO_KEEP;
use near_chain_configs::test_genesis::{
    TestEpochConfigBuilder, TestGenesisBuilder, ValidatorsSpec,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::block_body::SpiceCoreStatement;
use near_primitives::errors::InvalidSpiceCoreStatementsError;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::ShardChunkHeader;
use near_primitives::spice::chunk_endorsement::SpiceChunkEndorsement;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{
    AccountId, AccountInfo, Balance, BlockHeight, BlockHeightDelta, EpochHeight, NumSeats, ShardId,
    SpiceChunkId,
};
use std::collections::HashSet;
use std::sync::Arc;

fn first_shard_chunk_id(block: &Block) -> SpiceChunkId {
    let shard_id = block.chunks().iter_raw().next().unwrap().shard_id();
    SpiceChunkId { block_hash: *block.hash(), shard_id }
}

// Builds a block on `prev`, processes it, and returns it.
fn append_block(
    chain: &mut Chain,
    prev: &Block,
    statements: Vec<SpiceCoreStatement>,
) -> Arc<Block> {
    let block = build_block(chain, prev, statements);
    process_block(chain, block.clone());
    block
}

// Appends empty blocks onto `from` until the tip reaches `target_height`, returning that tip.
fn advance_to_height(
    chain: &mut Chain,
    from: &Arc<Block>,
    target_height: BlockHeight,
) -> Arc<Block> {
    let mut tip = from.clone();
    while tip.header().height() < target_height {
        tip = append_block(chain, &tip, vec![]);
    }
    tip
}

// Endorsement core statements from `accounts` for `chunk` in `block`.
fn endorsement_statements(
    accounts: &[AccountId],
    block: &Block,
    chunk: &ShardChunkHeader,
) -> Vec<SpiceCoreStatement> {
    accounts
        .iter()
        .map(|account| {
            endorsement_into_core_statement(test_chunk_endorsement(account.as_str(), block, chunk))
        })
        .collect()
}

// The execution-result core statement for `chunk` in `block`.
fn execution_result_statement(block: &Block, chunk: &ShardChunkHeader) -> SpiceCoreStatement {
    SpiceCoreStatement::ChunkExecutionResult {
        chunk_id: SpiceChunkId { block_hash: *block.hash(), shard_id: chunk.shard_id() },
        execution_result: test_execution_result_for_chunk(chunk),
    }
}

// `accounts`' endorsements for `chunk` plus its execution result (the shape of a certifying block).
fn endorsements_and_execution_result(
    accounts: &[AccountId],
    block: &Block,
    chunk: &ShardChunkHeader,
) -> Vec<SpiceCoreStatement> {
    let mut statements = endorsement_statements(accounts, block, chunk);
    statements.push(execution_result_statement(block, chunk));
    statements
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_eligible_false_when_parent_not_certified() {
    let (mut chain, core_reader) = setup();
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let block2 = append_block(&mut chain, &block1, vec![]); // prev(block2) = block1 is uncertified

    // Even arbitrarily far in the future, block2 is not eligible while its parent block1 is
    // uncertified.
    let eligible = core_reader
        .fallback_eligible_in_carrying_block(100, block2.hash(), &first_shard_chunk_id(&block2))
        .unwrap();
    assert!(!eligible);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_eligible_respects_delay_after_parent_certified() {
    let (mut chain, core_reader) = setup();
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let block2 = append_block(&mut chain, &block1, vec![]);
    // block3 includes block1's endorsements + results, certifying it. cert_height(block1) =
    // block3.height().
    let block3 = append_block(&mut chain, &block2, block_certification_core_statements(&block1));

    let chunk = first_shard_chunk_id(&block2);
    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let cert_height = block3.header().height();
    let eligible_at = |height| {
        core_reader.fallback_eligible_in_carrying_block(height, block3.hash(), &chunk).unwrap()
    };

    assert!(!eligible_at(cert_height + delay - 1));
    assert!(eligible_at(cert_height + delay));
    // Monotone: stays eligible far past the window.
    assert!(eligible_at(cert_height + delay + 50));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_eligible_false_when_height_below_delay() {
    let (mut chain, core_reader) = setup();
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let block2 = append_block(&mut chain, &block1, vec![]);

    // carrying_height < delay is false (covers genesis / spice activation).
    let below_delay = SPICE_FALLBACK_CERTIFICATION_DELAY - 1;
    assert!(
        !core_reader
            .fallback_eligible_in_carrying_block(
                below_delay,
                block2.hash(),
                &first_shard_chunk_id(&block2)
            )
            .unwrap()
    );
}

// More validators than the default chunk-validator mandate count per shard (68), so each chunk's
// designated assignment is a strict subset and there are non-designated validators to exercise
// the all-stake fallback path.
fn many_validators() -> Vec<String> {
    (0..100).map(|i| format!("test{i}")).collect()
}

// Certifies `block` using only each chunk's designated validators.
fn certify_block_designated(chain: &Chain, block: &Block) -> Vec<SpiceCoreStatement> {
    let epoch_id = block.header().epoch_id();
    let mut statements = Vec::new();
    for chunk in block.chunks().iter_raw() {
        let assignments = chain
            .epoch_manager
            .get_chunk_validator_assignments(epoch_id, chunk.shard_id(), block.header().height())
            .unwrap();
        statements.extend(endorsements_and_execution_result(
            &assignments.ordered_chunk_validators(),
            block,
            chunk,
        ));
    }
    statements
}

// Finds a (chunk header, validator) where the validator is NOT in the chunk's designated
// assignment, so its endorsement is only admissible via the all-stake fallback.
fn find_non_designated(
    chain: &Chain,
    block: &Block,
    validators: &[String],
) -> (ShardChunkHeader, AccountId) {
    let epoch_id = block.header().epoch_id();
    for chunk in block.chunks().iter_raw() {
        let assignments = chain
            .epoch_manager
            .get_chunk_validator_assignments(epoch_id, chunk.shard_id(), block.header().height())
            .unwrap();
        for validator in validators {
            let account: AccountId = validator.parse().unwrap();
            if !assignments.contains(&account) {
                return (chunk.clone(), account);
            }
        }
    }
    panic!("no non-designated validator found; increase validator count");
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_admits_non_designated_endorsement_only_when_eligible() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]); // target chunk's block
    let block3 = append_block(&mut chain, &block2, certify_block1); // certifies block1

    // block3 certifies block1, so cert_height(block1) = block3.height(). block2's chunks become
    // fallback-eligible once the block including their endorsement is at height
    // cert_height + SPICE_FALLBACK_CERTIFICATION_DELAY or above. Advance empty blocks so `tip` sits
    // at cert_height + SPICE_FALLBACK_CERTIFICATION_DELAY - 1 and `prev` one block below it: then a
    // block built on `tip` lands exactly at the window (eligible) and one built on `prev` lands
    // just below it (ineligible).
    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let cert_height = block3.header().height();
    let prev = advance_to_height(&mut chain, &block3, cert_height + delay - 2);
    let tip = append_block(&mut chain, &prev, vec![]);

    let (chunk_header, non_designated) = find_non_designated(&chain, &block2, &validators);
    let endorsement = test_chunk_endorsement(non_designated.as_str(), &block2, &chunk_header);
    let core_endorsement = endorsement_into_core_statement(endorsement);

    // Built on `tip`, this block lands at the window: the non-designated endorsement is admitted.
    let eligible_block = build_block(&chain, &tip, vec![core_endorsement.clone()]);
    assert_eq!(eligible_block.header().height(), cert_height + delay);
    core_reader.validate_core_statements_in_block(&eligible_block).unwrap();

    // Built on `prev`, this block lands just below the window: the same endorsement is rejected as
    // irrelevant.
    let ineligible_block = build_block(&chain, &prev, vec![core_endorsement]);
    assert_eq!(ineligible_block.header().height(), cert_height + delay - 1);
    assert_matches!(
        core_reader.validate_core_statements_in_block(&ineligible_block),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            reason: "endorsement is irrelevant",
            ..
        })
    );
}

// Splits `validators` into (designated, non_designated) for `chunk` as of `block`.
pub(super) fn split_designated(
    chain: &Chain,
    block: &Block,
    chunk: &ShardChunkHeader,
    validators: &[String],
) -> (Vec<AccountId>, Vec<AccountId>) {
    let assignments = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            block.header().epoch_id(),
            chunk.shard_id(),
            block.header().height(),
        )
        .unwrap();
    let mut designated = Vec::new();
    let mut non_designated = Vec::new();
    for validator in validators {
        let account: AccountId = validator.parse().unwrap();
        if assignments.contains(&account) {
            designated.push(account);
        } else {
            non_designated.push(account);
        }
    }
    (designated, non_designated)
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_all_stake_certification_when_designated_insufficient() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, certify_block1);

    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let cert_height = block3.header().height();
    let tip = advance_to_height(&mut chain, &block3, cert_height + delay - 1);

    let (chunk_header, _) = find_non_designated(&chain, &block2, &validators);
    let (designated, non_designated) =
        split_designated(&chain, &block2, &chunk_header, &validators);
    let designated_assignment = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            block2.header().epoch_id(),
            chunk_header.shard_id(),
            block2.header().height(),
        )
        .unwrap();
    let all_stake =
        all_stake_fallback_assignment(chain.epoch_manager.as_ref(), block2.header().epoch_id())
            .unwrap();
    // A designated subset below both thresholds: 2/3 of designated stake and 1/3 of total stake.
    let designated_subset = &designated[..designated.len() / 3];
    let designated_subset_set: HashSet<AccountId> = designated_subset.iter().cloned().collect();
    assert!(!designated_assignment.is_endorsed(&designated_subset_set));
    assert!(!all_stake.is_endorsed_by_more_than_one_third(&designated_subset_set));

    // Block at the window (eligible): non-designated + partial designated certifies via all-stake.
    let mut all_stake_endorsers = non_designated;
    all_stake_endorsers.extend_from_slice(designated_subset);
    let all_stake_endorser_set: HashSet<AccountId> = all_stake_endorsers.iter().cloned().collect();
    assert!(all_stake.is_endorsed_by_more_than_one_third(&all_stake_endorser_set));
    let certifying_block = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(&all_stake_endorsers, &block2, &chunk_header),
    );
    core_reader.validate_core_statements_in_block(&certifying_block).unwrap();

    // Same window block but only the partial designated set: neither path reaches the threshold, so
    // the included result is rejected.
    let insufficient_block = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(designated_subset, &block2, &chunk_header),
    );
    assert_matches!(
        core_reader.validate_core_statements_in_block(&insufficient_block),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            reason: "execution results included without enough corresponding endorsement",
            ..
        })
    );
}

// The designated endorsements on chain hold less than 2/3 of the designated stake but more than
// 1/3 of all stake. Once the chunk is fallback-eligible, they certify it with no new endorsement:
// the producer adds the execution result alone, and validation accepts it.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_execution_result_certified_by_on_chain_endorsements_once_eligible() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let mut core_writer = core_writer_actor(&chain);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, certify_block1);

    // Setup: half of the designated validators endorse.
    let chunk_header = block2.chunks().iter_raw().next().unwrap().clone();
    let chunk_id = SpiceChunkId { block_hash: *block2.hash(), shard_id: chunk_header.shard_id() };
    let (designated, _) = split_designated(&chain, &block2, &chunk_header, &validators);
    let endorsers = &designated[..designated.len() / 2];
    let endorser_set: HashSet<AccountId> = endorsers.iter().cloned().collect();
    let designated_assignment = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            block2.header().epoch_id(),
            chunk_header.shard_id(),
            block2.header().height(),
        )
        .unwrap();
    let all_stake =
        all_stake_fallback_assignment(chain.epoch_manager.as_ref(), block2.header().epoch_id())
            .unwrap();
    assert!(!designated_assignment.is_endorsed(&endorser_set));
    assert!(all_stake.is_endorsed_by_more_than_one_third(&endorser_set));

    // Setup: the endorsements land on chain before the window opens, so they certify nothing yet.
    // This node received one of them directly, with the execution result.
    let block4 = append_block(
        &mut chain,
        &block3,
        endorsement_statements(endorsers, &block2, &chunk_header),
    );
    endorse_chunk(&chain, &mut core_writer, &chunk_id, &[endorsers[0].to_string()]);
    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let cert_height = block3.header().height();
    let prev = advance_to_height(&mut chain, &block4, cert_height + delay - 2);
    let tip = append_block(&mut chain, &prev, vec![]);
    let result_statement = execution_result_statement(&block2, &chunk_header);

    // Check: on `tip`, the next block lands at the window. The producer adds the result, and
    // validation accepts the block.
    let statements = core_reader
        .core_statements_for_next_block(tip.header(), tip.header().height() + 1)
        .unwrap();
    assert_eq!(statements, vec![result_statement.clone()]);
    let eligible_block = build_block(&chain, &tip, statements);
    core_reader.validate_core_statements_in_block(&eligible_block).unwrap();

    // Check: on `prev`, the next block lands just below the window. The producer leaves the result
    // out, and validation rejects a block that carries it.
    let statements = core_reader
        .core_statements_for_next_block(prev.header(), prev.header().height() + 1)
        .unwrap();
    assert_eq!(statements, vec![]);
    let ineligible_block = build_block(&chain, &prev, vec![result_statement.clone()]);
    assert_matches!(
        core_reader.validate_core_statements_in_block(&ineligible_block),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            index: 0,
            reason: "execution results included without enough corresponding endorsement",
        })
    );

    // Check: on `prev` with one height skipped, the next block lands at the window. The producer
    // adds the result, and validation accepts the block.
    let skipped_height = prev.header().height() + 2;
    let statements =
        core_reader.core_statements_for_next_block(prev.header(), skipped_height).unwrap();
    assert_eq!(statements, vec![result_statement]);
    let skipped_height_block = block_builder(&chain, &prev)
        .height(skipped_height)
        .spice_core_statements(statements)
        .build();
    core_reader.validate_core_statements_in_block(&skipped_height_block).unwrap();
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_producer_counts_endorsements_of_different_results_separately() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let mut core_writer = core_writer_actor(&chain);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, certify_block1);

    // Setup: designated validators holding just over 1/3 of all stake, split into two halves that
    // endorse different results. Neither half certifies, and the two together would.
    let chunk_header = block2.chunks().iter_raw().next().unwrap().clone();
    let chunk_id = SpiceChunkId { block_hash: *block2.hash(), shard_id: chunk_header.shard_id() };
    let (designated, _) = split_designated(&chain, &block2, &chunk_header, &validators);
    let all_stake =
        all_stake_fallback_assignment(chain.epoch_manager.as_ref(), block2.header().epoch_id())
            .unwrap();
    let as_set = |accounts: &[AccountId]| accounts.iter().cloned().collect::<HashSet<_>>();
    let endorser_count = (1..=designated.len())
        .find(|&count| all_stake.is_endorsed_by_more_than_one_third(&as_set(&designated[..count])))
        .unwrap();
    let (endorsers_of_result, endorsers_of_other_result) =
        designated[..endorser_count].split_at(endorser_count / 2);
    assert!(!all_stake.is_endorsed_by_more_than_one_third(&as_set(endorsers_of_result)));
    assert!(!all_stake.is_endorsed_by_more_than_one_third(&as_set(endorsers_of_other_result)));

    // Setup: both halves land on chain before the window opens. This node received one endorsement
    // of the first result directly, with the result.
    let mut statements = endorsement_statements(endorsers_of_result, &block2, &chunk_header);
    statements.extend(endorsers_of_other_result.iter().map(|account| {
        endorsement_into_core_statement(SpiceChunkEndorsement::new(
            chunk_id.clone(),
            invalid_execution_result_for_chunk(&chunk_header),
            &create_test_signer(account.as_str()),
        ))
    }));
    let block4 = append_block(&mut chain, &block3, statements);
    endorse_chunk(&chain, &mut core_writer, &chunk_id, &[endorsers_of_result[0].to_string()]);
    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let tip = advance_to_height(&mut chain, &block4, block3.header().height() + delay - 1);

    // Check: at the window, the producer adds no result, and validation agrees that a block
    // carrying the first result is not certified.
    let statements = core_reader
        .core_statements_for_next_block(tip.header(), tip.header().height() + 1)
        .unwrap();
    assert_eq!(statements, vec![]);
    let block_with_result =
        build_block(&chain, &tip, vec![execution_result_statement(&block2, &chunk_header)]);
    assert_matches!(
        core_reader.validate_core_statements_in_block(&block_with_result),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            index: 0,
            reason: "execution results included without enough corresponding endorsement",
        })
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_producer_leaves_out_chunk_certified_by_endorsements_without_result() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let mut core_writer = core_writer_actor(&chain);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, certify_block1);

    // Setup: the designated validators split into two halves, neither certifying alone.
    let chunk_header = block2.chunks().iter_raw().next().unwrap().clone();
    let (designated, _) = split_designated(&chain, &block2, &chunk_header, &validators);
    let (on_chain, from_fork) = designated.split_at(designated.len() / 2);
    let designated_assignment = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            block2.header().epoch_id(),
            chunk_header.shard_id(),
            block2.header().height(),
        )
        .unwrap();
    let as_set = |accounts: &[AccountId]| accounts.iter().cloned().collect::<HashSet<_>>();
    assert!(!designated_assignment.is_endorsed(&as_set(on_chain)));
    assert!(!designated_assignment.is_endorsed(&as_set(from_fork)));
    assert!(designated_assignment.is_endorsed(&as_set(&designated)));

    // Setup: a fork block carries `from_fork`'s endorsements. This node's core writer stores
    // them, but the block carries no execution result, so the node never gets it.
    let fork_block = append_block(
        &mut chain,
        &block3,
        endorsement_statements(from_fork, &block2, &chunk_header),
    );
    core_writer.handle(ProcessedBlock { block_hash: *fork_block.hash() });
    let tip =
        append_block(&mut chain, &block3, endorsement_statements(on_chain, &block2, &chunk_header));

    // Check: on `tip`, the stored `from_fork` endorsements would complete certification, but this
    // node lacks the result, so the producer leaves the chunk out and builds a valid block.
    let statements = core_reader
        .core_statements_for_next_block(tip.header(), tip.header().height() + 1)
        .unwrap();
    assert_eq!(statements, vec![]);
    let next_block = build_block(&chain, &tip, statements);
    core_reader.validate_core_statements_in_block(&next_block).unwrap();
}

// Like the designated path, once on-chain endorsements reach the all-stake threshold (more than
// 1/3 of total epoch stake) the block must include the execution result; the certifying endorser
// set is rejected when the result is omitted.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_all_stake_certification_requires_execution_result() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, certify_block1);

    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let cert_height = block3.header().height();
    let tip = advance_to_height(&mut chain, &block3, cert_height + delay - 1);

    let (chunk_header, _) = find_non_designated(&chain, &block2, &validators);
    let (designated, non_designated) =
        split_designated(&chain, &block2, &chunk_header, &validators);
    let designated_subset = &designated[..designated.len() / 3];

    // Non-designated + sub-quorum designated hold more than 1/3 of total stake but the block omits
    // the execution result.
    let mut all_stake_endorsers = non_designated;
    all_stake_endorsers.extend_from_slice(designated_subset);
    let all_stake =
        all_stake_fallback_assignment(chain.epoch_manager.as_ref(), block2.header().epoch_id())
            .unwrap();
    let all_stake_endorser_set: HashSet<AccountId> = all_stake_endorsers.iter().cloned().collect();
    assert!(all_stake.is_endorsed_by_more_than_one_third(&all_stake_endorser_set));
    let endorsements = endorsement_statements(&all_stake_endorsers, &block2, &chunk_header);
    let block_without_result = build_block(&chain, &tip, endorsements);
    assert_matches!(
        core_reader.validate_core_statements_in_block(&block_without_result),
        Err(InvalidSpiceCoreStatementsError::NoExecutionResultForEndorsedChunk { .. })
    );
}

// A designated endorsement already carried in the ancestry cannot be re-included, even once the
// chunk is fallback-eligible (when the wider non-designated admissibility opens up).
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_rejects_reincluded_designated_endorsement_when_eligible() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, certify_block1);

    let (chunk_header, _) = find_non_designated(&chain, &block2, &validators);
    let (designated, _) = split_designated(&chain, &block2, &chunk_header, &validators);
    let endorser = designated[0].clone();
    let endorsement = || {
        endorsement_into_core_statement(test_chunk_endorsement(
            endorser.as_str(),
            &block2,
            &chunk_header,
        ))
    };

    // The designated endorsement lands on chain, moving into the chunk's present endorsements.
    let block4 = append_block(&mut chain, &block3, vec![endorsement()]);

    let delay = SPICE_FALLBACK_CERTIFICATION_DELAY;
    let cert_height = block3.header().height();
    let tip = advance_to_height(&mut chain, &block4, cert_height + delay - 1);

    // Re-including the already-on-chain designated endorsement in an eligible block is rejected.
    let reinclude = build_block(&chain, &tip, vec![endorsement()]);
    assert!(reinclude.header().height() >= cert_height + delay);
    assert_matches!(
        core_reader.validate_core_statements_in_block(&reinclude),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            reason: "endorsement is irrelevant",
            ..
        })
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_eligible_when_one_block_certifies_several_blocks() {
    let (mut chain, core_reader) = setup();
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let block2 = append_block(&mut chain, &block1, vec![]);
    let block3 = append_block(&mut chain, &block2, vec![]);

    // block4 certifies block1 and block2 at once, so the oldest uncertified block jumps from
    // block1 straight to block3 without block2 ever having been the oldest.
    let mut statements = block_certification_core_statements(&block1);
    statements.extend(block_certification_core_statements(&block2));
    let block4 = append_block(&mut chain, &block3, statements);

    let uncertified = core_reader.get_uncertified_chunks(block4.hash()).unwrap();
    assert!(uncertified.iter().all(|info| info.chunk_id.block_hash != *block1.hash()));
    assert!(uncertified.iter().all(|info| info.chunk_id.block_hash != *block2.hash()));
    let block3_chunks: Vec<_> =
        uncertified.iter().filter(|info| info.chunk_id.block_hash == *block3.hash()).collect();
    assert!(!block3_chunks.is_empty());
    for chunk_info in block3_chunks {
        assert_eq!(chunk_info.certifiable_since_height, Some(block4.header().height()));
    }
    // block4's own chunks are not certifiable yet: block3 is still uncertified.
    for chunk_info in &uncertified {
        if chunk_info.chunk_id.block_hash == *block4.hash() {
            assert_eq!(chunk_info.certifiable_since_height, None);
        }
    }

    let chunk = first_shard_chunk_id(&block3);
    let stamped = block4.header().height();
    let eligible_at = |height| {
        core_reader.fallback_eligible_in_carrying_block(height, block4.hash(), &chunk).unwrap()
    };
    assert!(!eligible_at(stamped + SPICE_FALLBACK_CERTIFICATION_DELAY - 1));
    assert!(eligible_at(stamped + SPICE_FALLBACK_CERTIFICATION_DELAY));
}

const FALLBACK_ONLY_SCHEDULE_EPOCH_LENGTH: BlockHeightDelta = 400;
const FALLBACK_ONLY_SCHEDULE_NUM_SHARDS: usize = 4;

/// The heights in `heights` at which `shard_index` takes a slot.
fn fallback_only_heights(
    epoch_height: EpochHeight,
    shard_index: usize,
    heights: impl IntoIterator<Item = BlockHeight>,
) -> Vec<BlockHeight> {
    heights
        .into_iter()
        .filter(|height| {
            fallback_only_shard_index(
                FALLBACK_ONLY_SCHEDULE_EPOCH_LENGTH,
                epoch_height,
                FALLBACK_ONLY_SCHEDULE_NUM_SHARDS,
                *height,
            ) == Some(shard_index)
        })
        .collect()
}

#[test]
fn test_each_shard_takes_one_slot_per_cycle() {
    let scheduled: Vec<_> = (0..FALLBACK_ONLY_SCHEDULE_NUM_SHARDS)
        .map(|shard_index| fallback_only_heights(0, shard_index, 1000..1400))
        .collect();
    assert_eq!(scheduled, vec![vec![1200], vec![1300], vec![1000], vec![1100]]);
}

#[test]
fn test_slots_rotate_across_epochs() {
    let scheduled: Vec<_> = (0..FALLBACK_ONLY_SCHEDULE_NUM_SHARDS as u64)
        .map(|epoch_height| fallback_only_heights(epoch_height, 0, 1000..1400))
        .collect();
    assert_eq!(scheduled, vec![vec![1200], vec![1100], vec![1000], vec![1300]]);
}

#[test]
fn test_schedule_picks_one_shard_at_the_maximum_height() {
    // blocks_between is 1 here, so the largest height qualifies and the shard arithmetic runs on it.
    let num_shards = FALLBACK_ONLY_SCHEDULE_NUM_SHARDS;
    let scheduled = fallback_only_shard_index(
        num_shards as BlockHeightDelta,
        EpochHeight::MAX,
        num_shards,
        BlockHeight::MAX,
    );
    assert!(scheduled.is_some_and(|shard_index| shard_index < num_shards));
}

#[test]
fn test_no_fallback_only_chunk_when_epoch_shorter_than_shard_count() {
    assert!((1000..1010).all(|height| fallback_only_shard_index(5, 0, 6, height).is_none()));
}

#[test]
fn test_a_skipped_slot_height_drops_the_slot() {
    let without_the_slot_height = (1000..1400).filter(|height| *height != 1200);
    assert_eq!(fallback_only_heights(0, 0, without_the_slot_height), Vec::<BlockHeight>::new());
}

// Walks the chain until a block carries a fallback-only chunk. Each step certifies the block two
// heights back, since a block may not skip an earlier chunk's execution result.
pub(super) fn grow_chain_to_fallback_only_block(
    chain: &mut Chain,
    bound: usize,
) -> (Arc<Block>, ShardId) {
    let mut blocks = vec![chain.genesis_block()];
    for _ in 0..bound {
        let parent = blocks.last().unwrap().clone();
        let statements = if blocks.len() >= 3 {
            certify_block_designated(chain, &blocks[blocks.len() - 2])
        } else {
            vec![]
        };
        let block = append_block(chain, &parent, statements);
        let fallback_only_shard =
            block.chunks().iter_raw().map(|chunk| chunk.shard_id()).find(|shard_id| {
                is_fallback_only_chunk(chain.epoch_manager.as_ref(), block.header(), *shard_id)
                    .unwrap()
            });
        if let Some(shard_id) = fallback_only_shard {
            return (block, shard_id);
        }
        blocks.push(block);
    }
    panic!("no fallback-only block within {bound} heights");
}

// 14 equal stakes and a target of 2 mandates per shard give each validator one mandate, so it is
// designated for one shard: at most 3 of 14 per shard, under 1/3 of total stake, asserted below.
pub(super) fn chain_with_minority_designated_stake() -> (Vec<String>, Chain) {
    chain_with_validator_stakes(&[Balance::from_near(100); 14])
}

fn chain_with_validator_stakes(stakes: &[Balance]) -> (Vec<String>, Chain) {
    init_test_logger();
    let validators: Vec<String> = (0..stakes.len()).map(|i| format!("test{i}")).collect();
    let validator_infos = validators
        .iter()
        .zip(stakes)
        .map(|(account_id, stake)| AccountInfo {
            public_key: create_test_signer(account_id).public_key(),
            account_id: account_id.parse().unwrap(),
            amount: *stake,
        })
        .collect();
    let num_validators = validators.len() as NumSeats;
    let validators_spec = ValidatorsSpec::raw(validator_infos, num_validators, num_validators, 0);
    let genesis = TestGenesisBuilder::new()
        .genesis_time_from_clock(&Clock::real())
        .shard_layout(ShardLayout::multi_shard(6, 0))
        .validators_spec(validators_spec)
        .build();
    let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
        .target_validator_mandates_per_shard(2)
        .build_store_for_genesis_protocol_version();
    let chain = get_chain_with_genesis_and_epoch_config_store(
        Clock::real(),
        genesis,
        epoch_config_store,
        DEFAULT_GC_NUM_EPOCHS_TO_KEEP,
    );
    (validators, chain)
}

fn setup_with_minority_designated_stake() -> (Vec<String>, Chain, SpiceCoreReader) {
    let (validators, chain) = chain_with_minority_designated_stake();
    let core_reader = core_reader(&chain);
    (validators, chain, core_reader)
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_rejects_designated_only_certification_of_fallback_only_chunk() {
    let (validators, mut chain, core_reader) = setup_with_minority_designated_stake();
    let (fallback_only_block, shard_id) = grow_chain_to_fallback_only_block(&mut chain, 40);
    let chunk_header = fallback_only_block
        .chunks()
        .iter_raw()
        .find(|chunk| chunk.shard_id() == shard_id)
        .unwrap()
        .clone();
    // Certifying the parent leaves the fallback-only chunk as the oldest uncertified one.
    let parent = chain.chain_store().get_block(fallback_only_block.header().prev_hash()).unwrap();
    let parent_certification = certify_block_designated(&chain, &parent);
    let tip = append_block(&mut chain, &fallback_only_block, parent_certification);
    let uncertified = core_reader.get_uncertified_chunks(tip.hash()).unwrap();
    let chunk_id = SpiceChunkId { block_hash: *fallback_only_block.hash(), shard_id };
    assert!(uncertified.iter().all(|info| info.chunk_id.block_hash != *parent.hash()));
    assert!(uncertified.iter().any(|info| info.chunk_id == chunk_id));
    assert!(
        is_fallback_only_chunk(
            chain.epoch_manager.as_ref(),
            fallback_only_block.header(),
            shard_id
        )
        .unwrap()
    );

    let (designated, non_designated) =
        split_designated(&chain, &fallback_only_block, &chunk_header, &validators);
    let all_stake = all_stake_fallback_assignment(
        chain.epoch_manager.as_ref(),
        fallback_only_block.header().epoch_id(),
    )
    .unwrap();
    // The whole designated set must not hold more than 1/3 of total stake, or a designated-only
    // block would certify on the all-stake path and prove nothing about the designated rule.
    let mut endorsers: HashSet<AccountId> = designated.iter().cloned().collect();
    assert!(!all_stake.is_endorsed_by_more_than_one_third(&endorsers));

    let designated_only = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(&designated, &fallback_only_block, &chunk_header),
    );
    assert_matches!(
        core_reader.validate_core_statements_in_block(&designated_only),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            reason: "execution results included without enough corresponding endorsement",
            ..
        })
    );

    // Topping the designated set up to more than 1/3 of total stake certifies, so the rejection
    // above is the designated rule being skipped, not an unreachable threshold.
    for account in non_designated {
        if all_stake.is_endorsed_by_more_than_one_third(&endorsers) {
            break;
        }
        endorsers.insert(account);
    }
    assert!(
        all_stake.is_endorsed_by_more_than_one_third(&endorsers),
        "fallback set must be able to certify"
    );
    let mut all_stake_endorsers: Vec<AccountId> = endorsers.into_iter().collect();
    all_stake_endorsers.sort();

    let all_stake_block = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(
            &all_stake_endorsers,
            &fallback_only_block,
            &chunk_header,
        ),
    );
    core_reader.validate_core_statements_in_block(&all_stake_block).unwrap();
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_rejects_exactly_one_third_of_stake_and_accepts_one_yocto_above() {
    // test0 and test1 differ from 100 NEAR by one yocto, so a set can hold exactly 1/3 of the
    // 1500 NEAR total or one yocto more.
    let stake = Balance::from_near(100);
    let one_yocto = Balance::from_yoctonear(1);
    let mut stakes =
        vec![stake.checked_add(one_yocto).unwrap(), stake.checked_sub(one_yocto).unwrap()];
    stakes.extend([stake; 13]);
    let (validators, mut chain) = chain_with_validator_stakes(&stakes);
    let core_reader = core_reader(&chain);
    let (fallback_only_block, shard_id) = grow_chain_to_fallback_only_block(&mut chain, 40);
    let chunk_header = fallback_only_block
        .chunks()
        .iter_raw()
        .find(|chunk| chunk.shard_id() == shard_id)
        .unwrap()
        .clone();
    let parent = chain.chain_store().get_block(fallback_only_block.header().prev_hash()).unwrap();
    let parent_certification = certify_block_designated(&chain, &parent);
    let tip = append_block(&mut chain, &fallback_only_block, parent_certification);

    let accounts: Vec<AccountId> =
        validators.iter().map(|account_id| account_id.parse().unwrap()).collect();
    let exactly_one_third = accounts[2..7].to_vec();
    let one_yocto_above_one_third = [&accounts[0..1], &accounts[2..6]].concat();
    let all_stake = all_stake_fallback_assignment(
        chain.epoch_manager.as_ref(),
        fallback_only_block.header().epoch_id(),
    )
    .unwrap();
    let stake_of = |endorsers: &[AccountId]| -> u128 {
        all_stake
            .assignments()
            .iter()
            .filter(|(account_id, _)| endorsers.contains(account_id))
            .map(|(_, stake)| stake.as_yoctonear())
            .sum()
    };
    let total_stake = stake_of(&accounts);
    assert_eq!(stake_of(&exactly_one_third) * 3, total_stake);
    assert_eq!(stake_of(&one_yocto_above_one_third), total_stake / 3 + 1);

    let exactly_one_third_block = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(&exactly_one_third, &fallback_only_block, &chunk_header),
    );
    assert_matches!(
        core_reader.validate_core_statements_in_block(&exactly_one_third_block),
        Err(InvalidSpiceCoreStatementsError::InvalidCoreStatement {
            reason: "execution results included without enough corresponding endorsement",
            ..
        })
    );

    let one_yocto_above_block = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(
            &one_yocto_above_one_third,
            &fallback_only_block,
            &chunk_header,
        ),
    );
    core_reader.validate_core_statements_in_block(&one_yocto_above_block).unwrap();
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_validate_rejects_skipping_an_uncertified_fallback_only_chunk() {
    let (validators, mut chain, core_reader) = setup_with_minority_designated_stake();
    let (fallback_only_block, shard_id) = grow_chain_to_fallback_only_block(&mut chain, 40);
    let chunk_of = |block: &Block| {
        block.chunks().iter_raw().find(|chunk| chunk.shard_id() == shard_id).unwrap().clone()
    };
    let chunk_header = chunk_of(&fallback_only_block);
    let parent = chain.chain_store().get_block(fallback_only_block.header().prev_hash()).unwrap();
    let parent_certification = certify_block_designated(&chain, &parent);
    let next_block = append_block(&mut chain, &fallback_only_block, parent_certification);

    // Every designated endorsement lands, which empties missing_endorsements without certifying
    // the chunk: only more than 1/3 of total stake can do that.
    let (designated, _) =
        split_designated(&chain, &fallback_only_block, &chunk_header, &validators);
    let tip = append_block(
        &mut chain,
        &next_block,
        endorsement_statements(&designated, &fallback_only_block, &chunk_header),
    );
    let chunk_id = SpiceChunkId { block_hash: *fallback_only_block.hash(), shard_id };
    let chunk_info = core_reader
        .get_uncertified_chunks(tip.hash())
        .unwrap()
        .into_iter()
        .find(|info| info.chunk_id == chunk_id)
        .expect("the fallback-only chunk is still uncertified");
    assert!(chunk_info.missing_endorsements.is_empty());

    // Certifying the same shard one height later would endorse a child before its parent.
    let later_chunk = chunk_of(&next_block);
    let (later_designated, _) = split_designated(&chain, &next_block, &later_chunk, &validators);
    let skipping_block = build_block(
        &chain,
        &tip,
        endorsements_and_execution_result(&later_designated, &next_block, &later_chunk),
    );
    assert_matches!(
        core_reader.validate_core_statements_in_block(&skipping_block),
        Err(InvalidSpiceCoreStatementsError::SkippedExecutionResult { .. })
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_schedule_fires_at_a_slot_boundary_on_a_real_chain() {
    let (mut chain, _core_reader) = setup();
    let epoch_id = chain.epoch_manager.get_epoch_id(chain.genesis_block().hash()).unwrap();
    let epoch_length = chain.epoch_manager.get_epoch_config(&epoch_id).unwrap().epoch_length;
    let num_shards = chain.epoch_manager.get_shard_layout(&epoch_id).unwrap().num_shards();
    let blocks_between = epoch_length / num_shards;
    let (fallback_only_block, _) =
        grow_chain_to_fallback_only_block(&mut chain, epoch_length as usize);
    assert_eq!(fallback_only_block.header().height() % blocks_between, 0);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn chunk_recipients_hold_only_the_designated_validators_until_the_fallback_opens_then_the_epoch() {
    let validators = many_validators();
    let (mut chain, core_reader) = setup_with_validators(&validators);
    let genesis = chain.genesis_block();
    let block1 = append_block(&mut chain, &genesis, vec![]);
    let certify_block1 = certify_block_designated(&chain, &block1);
    let block2 = append_block(&mut chain, &block1, vec![]);
    // Certifies block1, so block2's chunks are certifiable since block3.
    let block3 = append_block(&mut chain, &block2, certify_block1);

    let (chunk_header, non_designated) = find_non_designated(&chain, &block2, &validators);
    let (designated, _) = split_designated(&chain, &block2, &chunk_header, &validators);
    let chunk_id = SpiceChunkId { block_hash: *block2.hash(), shard_id: chunk_header.shard_id() };
    let chunk_info = core_reader.uncertified_chunk_info(block3.hash(), &chunk_id).unwrap().unwrap();
    let recipients_at = |carrying_height| {
        ChunkRecipients::carried_at(
            chain.epoch_manager.as_ref(),
            block2.header(),
            &chunk_info,
            carrying_height,
        )
        .unwrap()
    };

    let opening_height = block3.header().height() + SPICE_FALLBACK_CERTIFICATION_DELAY;
    let before = recipients_at(opening_height - 1);
    assert!(designated.iter().all(|account| before.contains(account)));
    assert!(!before.contains(&non_designated));
    let after = recipients_at(opening_height);
    assert!(designated.iter().all(|account| after.contains(account)));
    assert!(after.contains(&non_designated));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn chunk_recipients_at_production_hold_every_epoch_validator_only_for_a_fallback_only_chunk() {
    let (validators, mut chain) = chain_with_minority_designated_stake();
    let (fallback_only_block, fallback_only_shard) =
        grow_chain_to_fallback_only_block(&mut chain, 40);
    let epoch_manager = chain.epoch_manager.as_ref();

    let fallback_only = ChunkRecipients::at_production(
        epoch_manager,
        fallback_only_block.header(),
        fallback_only_shard,
    )
    .unwrap();
    for validator in &validators {
        assert!(fallback_only.contains(&validator.parse().unwrap()));
    }

    let other_chunk = fallback_only_block
        .chunks()
        .iter_raw()
        .find(|chunk| chunk.shard_id() != fallback_only_shard)
        .unwrap()
        .clone();
    let (designated, non_designated) =
        split_designated(&chain, &fallback_only_block, &other_chunk, &validators);
    let other = ChunkRecipients::at_production(
        epoch_manager,
        fallback_only_block.header(),
        other_chunk.shard_id(),
    )
    .unwrap();
    assert!(designated.iter().all(|account| other.contains(account)));
    assert!(non_designated.iter().all(|account| !other.contains(account)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn chunk_recipients_never_hold_an_account_outside_the_chunks_epoch() {
    let (_validators, mut chain) = chain_with_minority_designated_stake();
    let (fallback_only_block, fallback_only_shard) =
        grow_chain_to_fallback_only_block(&mut chain, 40);

    let recipients = ChunkRecipients::at_production(
        chain.epoch_manager.as_ref(),
        fallback_only_block.header(),
        fallback_only_shard,
    )
    .unwrap();
    assert!(!recipients.contains(&"not-a-validator".parse().unwrap()));
}
