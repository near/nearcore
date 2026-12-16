use crate::spice::boundary::is_last_pre_spice_block;
use crate::spice::core::SpiceCoreReader;
use crate::spice::core_writer_actor::{
    ExecutionResultEndorsed, InvalidSpiceEndorsementError, ProcessChunkError, SpiceCoreWriterActor,
};
use crate::spice::tests::all_stake_fallback::{
    chain_with_minority_designated_stake, grow_chain_to_fallback_only_block, split_designated,
};
use crate::spice::tests::core::endorse_chunk;
use crate::spice::tests::pre_spice::{
    build_pre_spice_block, grow_to_last_pre_spice_block, save_and_record_block,
    setup_pre_spice_chain_with_epoch_length,
};
use crate::test_utils::{
    SpiceKeyRotationSetup, get_chain_with_genesis, get_fake_next_block_chunk_headers,
    process_block_sync, setup_spice_key_rotation,
};
use crate::{BlockProcessingArtifact, Chain, Provenance};
use assert_matches::assert_matches;
use itertools::Itertools as _;
use near_async::messaging::{IntoSender as _, Sender, noop};
use near_async::time::Clock;
use near_chain_configs::test_genesis::{TestGenesisBuilder, ValidatorsSpec};
use near_chain_configs::{Genesis, MutableConfigValue, TrackedShardsConfig};
use near_crypto::Signature;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_o11y::testonly::init_test_logger;
use near_primitives::block::Block;
use near_primitives::block_body::SpiceCoreStatement;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::ShardChunkHeader;
use near_primitives::spice::chunk_endorsement::testonly_create_chunk_endorsement;
use near_primitives::spice::chunk_endorsement::{SpiceChunkEndorsement, SpiceVerifiedEndorsement};
use near_primitives::test_utils::{
    TestBlockBuilder, create_test_signer, pre_spice_protocol_version,
};
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::types::{AccountId, ChunkExecutionResult, ShardId, SpiceChunkId};
use near_primitives::version::ProtocolFeature;
use near_store::adapter::StoreAdapter as _;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_with_execution_result_already_present() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());

    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();
    for validator in test_validators() {
        let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }
    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert!(execution_results.contains_key(&chunk_header.shard_id()));

    let endorsement = test_chunk_endorsement(&test_validators()[0], &block, chunk_header);
    assert!(core_writer_actor.process_chunk_endorsement(endorsement).is_ok());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_is_ok_with_unknown_block() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();
    let endorsement = test_chunk_endorsement(&test_validators()[0], &block, chunk_header);
    assert!(core_writer_actor.process_chunk_endorsement(endorsement).is_ok());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_does_not_record_result_without_enough_endorsements() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let endorsement = test_chunk_endorsement(&test_validators()[0], &block, chunk_header);
    core_writer_actor.process_chunk_endorsement(endorsement).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert!(!execution_results.contains_key(&chunk_header.shard_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_does_not_record_result_with_enough_endorsements() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    for validator in test_validators() {
        let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert!(execution_results.contains_key(&chunk_header.shard_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_results_endorsed_notification_is_sent() {
    let (executor_sc, mut executor_rc) = unbounded_channel();
    let (validator_sc, mut validator_rc) = unbounded_channel();
    let (mut chain, core_writer_actor) =
        setup_with_senders(sender_from_channel(executor_sc), sender_from_channel(validator_sc));
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();

    for chunk_header in chunks.iter_raw() {
        assert_matches!(executor_rc.try_recv(), Err(TryRecvError::Empty));
        assert_matches!(validator_rc.try_recv(), Err(TryRecvError::Empty));
        for validator in test_validators() {
            let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
            core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
        }
    }

    assert_eq!(
        executor_rc.try_recv().unwrap(),
        ExecutionResultEndorsed { block_hash: *block.hash() }
    );
    assert_matches!(executor_rc.try_recv(), Err(TryRecvError::Empty));

    assert_eq!(
        validator_rc.try_recv().unwrap(),
        ExecutionResultEndorsed { block_hash: *block.hash() }
    );
    assert_matches!(validator_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_with_irrelevant_endorsement() {
    // We use a lot of validators to make sure that not all are required to validate all shards.
    let validators = (0..100).map(|i| format!("test{i}")).collect_vec();
    let num_shards = 3;
    let sharding_version = 3;
    let (mut chain, core_writer_actor) = setup_with_genesis(
        TestGenesisBuilder::new()
            .shard_layout(ShardLayout::multi_shard(num_shards, sharding_version))
            .validators_spec(ValidatorsSpec::desired_roles(
                &["producer"],
                &validators.iter().map(String::as_str).collect_vec(),
            ))
            .build(),
    );

    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let irrelevant_validator =
        find_irrelevant_validator(&validators, chain, &block, chunk_header.shard_id());
    let endorsement = test_chunk_endorsement(&irrelevant_validator, &block, chunk_header);
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidEndorsement(
            InvalidSpiceEndorsementError::EndorsementIsNotRelevant
        ))
    );
    assert!(!core_writer_actor.core_reader.endorsement_exists(
        block.hash(),
        chunk_header.shard_id(),
        &AccountId::from_str(&irrelevant_validator).unwrap()
    ));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_bad_account_id() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let endorsement = test_chunk_endorsement("bad-account", &block, chunk_header);
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidEndorsement(
            InvalidSpiceEndorsementError::AccountIsNotValidator
        ))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_bad_shard_id() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let execution_result = test_execution_result_for_chunk(chunk_header);
    let signer = create_test_signer(&test_validators()[0]);
    let endorsement = SpiceChunkEndorsement::new(
        SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(42) },
        execution_result,
        &signer,
    );
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidEndorsement(InvalidSpiceEndorsementError::InvalidShardId))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_bad_signature() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let execution_result = test_execution_result_for_chunk(chunk_header);
    let endorsement = testonly_create_chunk_endorsement(
        SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        AccountId::from_str(&test_validators()[0]).unwrap(),
        Signature::default(),
        execution_result,
    );
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidEndorsement(InvalidSpiceEndorsementError::InvalidSignature))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_with_unknown_block_and_bad_signature() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let execution_result = test_execution_result_for_chunk(chunk_header);
    let endorsement = testonly_create_chunk_endorsement(
        SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        AccountId::from_str(&test_validators()[0]).unwrap(),
        Signature::default(),
        execution_result,
    );
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidPendingEndorsement(
            InvalidSpiceEndorsementError::InvalidSignature
        ))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_with_unknown_block_and_non_validator_account() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let endorsement = test_chunk_endorsement("bad-account", &block, chunk_header);
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidPendingEndorsement(
            InvalidSpiceEndorsementError::AccountIsNotValidator
        ))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_process_chunk_endorsement_fails_with_unknown_block_and_wrong_shard_id() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let execution_result = test_execution_result_for_chunk(chunk_header);
    let signer = create_test_signer(&test_validators()[0]);
    let endorsement = SpiceChunkEndorsement::new(
        SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(42) },
        execution_result,
        &signer,
    );
    assert_matches!(
        core_writer_actor.process_chunk_endorsement(endorsement),
        Err(ProcessChunkError::InvalidPendingEndorsement(
            InvalidSpiceEndorsementError::InvalidShardId
        ))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_for_block_without_endorsements() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    assert!(core_writer_actor.handle_processed_block(*block.hash()).is_ok());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_for_block_with_endorsements() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let all_validators = test_validators();
    let (in_block_validators, in_core_validators) =
        all_validators.split_at(all_validators.len() / 2);
    assert!(in_block_validators.len() >= in_core_validators.len());

    let block_core_statements = in_block_validators
        .iter()
        .map(|validator| {
            let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
            endorsement_into_core_statement(endorsement)
        })
        .collect_vec();

    let next_block = build_block(&mut chain, &block, block_core_statements);
    process_block(&mut chain, next_block.clone());
    core_writer_actor.handle_processed_block(*next_block.hash()).unwrap();

    assert!(
        core_writer_actor
            .core_reader
            .get_execution_results_by_shard_id(block.header())
            .unwrap()
            .is_empty()
    );
    for validator in in_core_validators {
        let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }
    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert!(execution_results.contains_key(&chunk_header.shard_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_for_block_with_final_endorsement_and_no_execution_result() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let all_validators = test_validators();
    let (in_block_validators, in_core_validators) =
        all_validators.split_at(all_validators.len() / 2);
    assert!(in_block_validators.len() >= in_core_validators.len());

    for validator in in_core_validators {
        let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }
    assert!(
        core_writer_actor
            .core_reader
            .get_execution_results_by_shard_id(block.header())
            .unwrap()
            .is_empty()
    );

    let block_core_statements = in_block_validators
        .iter()
        .map(|validator| {
            let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
            endorsement_into_core_statement(endorsement)
        })
        .collect_vec();
    let next_block = build_block(&mut chain, &block, block_core_statements);

    process_block(&mut chain, next_block.clone());
    core_writer_actor.handle_processed_block(*next_block.hash()).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert!(execution_results.contains_key(&chunk_header.shard_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_with_endorsements_for_chunk_certified_on_another_fork() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let all_validators = test_validators();
    let execution_result = test_execution_result_for_chunk(&chunk_header);
    let endorsement = |validator: &str| {
        endorsement_into_core_statement(test_chunk_endorsement(validator, &block, chunk_header))
    };
    let (early_endorsers, late_endorsers) = all_validators.split_at(all_validators.len() / 2);

    // Sub-threshold endorsements land on chain first, without certifying the chunk.
    let early_endorsements = early_endorsers.iter().map(|v| endorsement(v)).collect_vec();
    let accumulating = build_block(&mut chain, &block, early_endorsements.clone());
    process_block(&mut chain, accumulating.clone());
    core_writer_actor.handle_processed_block(*accumulating.hash()).unwrap();

    // The certifying fork adds the remaining endorsements and the result. Certifying via a core
    // statement stores the result without populating uncertified_execution_results.
    let mut certifying_statements = late_endorsers.iter().map(|v| endorsement(v)).collect_vec();
    certifying_statements.push(SpiceCoreStatement::ChunkExecutionResult {
        chunk_id: SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        execution_result: execution_result.clone(),
    });
    let certifying_fork = build_block(&mut chain, &accumulating, certifying_statements);
    process_block(&mut chain, certifying_fork.clone());
    core_writer_actor.handle_processed_block(*certifying_fork.hash()).unwrap();

    // A sibling fork lacking the certifying block re-emits its still-uncertified endorsements. The
    // globally stored endorsements re-cross the threshold and must not need the uncertified result.
    let endorsing_fork = build_block(&mut chain, &block, early_endorsements);
    process_block(&mut chain, endorsing_fork.clone());
    core_writer_actor.handle_processed_block(*endorsing_fork.hash()).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert_eq!(execution_results.get(&chunk_header.shard_id()), Some(&Arc::new(execution_result)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn cross_fork_certification_without_a_received_result_waits_for_the_carrying_block() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let all_validators = test_validators();
    let execution_result = test_execution_result_for_chunk(&chunk_header);
    let endorsement = |validator: &str| {
        endorsement_into_core_statement(test_chunk_endorsement(validator, &block, chunk_header))
    };
    let (fork_a_endorsers, fork_b_endorsers) = all_validators.split_at(all_validators.len() / 2);

    // Each fork carries sub-threshold endorsements and no execution result. Together they cross
    // the threshold, and the writer never received the endorsements directly.
    let fork_a_endorsements = fork_a_endorsers.iter().map(|v| endorsement(v)).collect_vec();
    let fork_a = build_block(&mut chain, &block, fork_a_endorsements.clone());
    process_block(&mut chain, fork_a.clone());
    core_writer_actor.handle_processed_block(*fork_a.hash()).unwrap();

    let fork_b = build_block(
        &mut chain,
        &block,
        fork_b_endorsers.iter().map(|v| endorsement(v)).collect_vec(),
    );
    process_block(&mut chain, fork_b.clone());
    core_writer_actor.handle_processed_block(*fork_b.hash()).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert_eq!(execution_results.get(&chunk_header.shard_id()), None);

    // A child of fork_b carries fork_a's endorsements and the execution result, which certifies
    // the chunk on that fork.
    let mut carrying_statements = fork_a_endorsements;
    carrying_statements.push(SpiceCoreStatement::ChunkExecutionResult {
        chunk_id: SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        execution_result: execution_result.clone(),
    });
    let carrying_block = build_block(&mut chain, &fork_b, carrying_statements);
    process_block(&mut chain, carrying_block.clone());
    core_writer_actor.handle_processed_block(*carrying_block.hash()).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert_eq!(execution_results.get(&chunk_header.shard_id()), Some(&Arc::new(execution_result)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_for_block_with_execution_results() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let all_validators = test_validators();
    let mut block_core_statements = all_validators
        .iter()
        .map(|validator| {
            let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
            endorsement_into_core_statement(endorsement)
        })
        .collect_vec();
    let execution_result = test_execution_result_for_chunk(&chunk_header);
    block_core_statements.push(SpiceCoreStatement::ChunkExecutionResult {
        chunk_id: SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        execution_result: execution_result.clone(),
    });

    let next_block = build_block(&mut chain, &block, block_core_statements);
    process_block(&mut chain, next_block.clone());
    core_writer_actor.handle_processed_block(*next_block.hash()).unwrap();
    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert_eq!(execution_results.get(&chunk_header.shard_id()), Some(&Arc::new(execution_result)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_processes_pending_endorsements() {
    let (mut chain, core_writer_actor) = setup();
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    for validator in test_validators() {
        let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }

    assert!(
        core_writer_actor
            .core_reader
            .get_execution_results_by_shard_id(block.header())
            .unwrap()
            .is_empty()
    );
    process_block(&mut chain, block.clone());
    core_writer_actor.handle_processed_block(*block.hash()).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert_eq!(
        execution_results.get(&chunk_header.shard_id()),
        Some(&Arc::new(test_execution_result_for_chunk(&chunk_header)))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_processes_pending_endorsements_with_invalid_endorsement() {
    // We use a lot of validators to make sure that not all are required to validate all shards.
    let validators = (0..100).map(|i| format!("test{i}")).collect_vec();
    let num_shards = 3;
    let sharding_version = 3;
    let (mut chain, core_writer_actor) = setup_with_genesis(
        TestGenesisBuilder::new()
            .shard_layout(ShardLayout::multi_shard(num_shards, sharding_version))
            .validators_spec(ValidatorsSpec::desired_roles(
                &["producer"],
                &validators.iter().map(String::as_str).collect_vec(),
            ))
            .build(),
    );
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    for validator in &validators {
        let endorsement = test_chunk_endorsement(validator, &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }

    assert!(
        core_writer_actor
            .core_reader
            .get_execution_results_by_shard_id(block.header())
            .unwrap()
            .is_empty()
    );
    process_block(&mut chain, block.clone());
    core_writer_actor.handle_processed_block(*block.hash()).unwrap();

    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    assert_eq!(
        execution_results.get(&chunk_header.shard_id()),
        Some(&Arc::new(test_execution_result_for_chunk(&chunk_header)))
    );

    let irrelevant_validator =
        find_irrelevant_validator(&validators, chain, &block, chunk_header.shard_id());
    assert!(!core_writer_actor.core_reader.endorsement_exists(
        block.hash(),
        chunk_header.shard_id(),
        &AccountId::from_str(&irrelevant_validator).unwrap()
    ))
}

/// Sends the producer's endorsement of the first block of the epoch in which its key rotates,
/// before that block is known, signed with its key from before the rotation or after it. Returns
/// whether the endorsement is recorded once the block is processed.
fn records_pending_endorsement_across_key_rotation(sign_with_new_key: bool) -> bool {
    let SpiceKeyRotationSetup {
        mut chain,
        producer,
        new_signer,
        rotation_epoch_id,
        first_rotated_block: block,
        ..
    } = setup_spice_key_rotation();
    let core_writer_actor = new_core_writer_actor(&chain);
    // While the block is unknown, endorsements are checked against the keys of the final head's
    // epoch and the next one, which is where the block is.
    assert_eq!(chain.chain_store().final_head().unwrap().next_epoch_id, rotation_epoch_id);

    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();
    let chunk_id = SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() };
    let signer = if sign_with_new_key {
        new_signer
    } else {
        Arc::new(create_test_signer(producer.as_str()))
    };
    let endorsement = SpiceChunkEndorsement::new(
        chunk_id.clone(),
        test_execution_result_for_chunk(chunk_header),
        &signer,
    );
    // Ok means the endorsement passed the check without its block and is kept as pending.
    core_writer_actor.process_chunk_endorsement(endorsement).unwrap();

    process_block(&mut chain, block.clone());
    core_writer_actor.handle_processed_block(*block.hash()).unwrap();
    core_writer_actor.core_reader.endorsement_exists(block.hash(), chunk_id.shard_id, &producer)
}

/// An endorsement of a chunk in epoch X may be signed with the endorser's key in X or X+1. One
/// received before its block is known passes a first check against the keys of the final head's
/// epoch and the next one, so it is checked again once the block shows its epoch.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_pending_endorsement_signed_with_key_rotated_out_by_its_block_is_dropped() {
    assert!(!records_pending_endorsement_across_key_rotation(false));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_pending_endorsement_signed_with_key_of_its_block_is_recorded() {
    assert!(records_pending_endorsement_across_key_rotation(true));
}

/// Endorsements of the last pre-spice block's chunks that arrive before the block wait
/// as pending like any spice endorsement, and are recorded once the block is processed
/// even though the block itself is pre-spice.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handle_processed_block_records_pending_endorsements_for_last_pre_spice_block() {
    check_records_pending_endorsements_for_last_pre_spice_block(TrackedShardsConfig::NoShards);
}

/// A tracked shard whose pre-spice artifacts are missing cannot be checked against local
/// synthesis; its certified result is still recorded rather than failing the block.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_records_last_pre_spice_results_of_tracked_shards_without_local_artifacts() {
    check_records_pending_endorsements_for_last_pre_spice_block(TrackedShardsConfig::AllShards);
}

/// A certified result of a pre-spice chunk that contradicts this node's own pre-spice
/// apply means the node's state diverged from the network's, so the node halts.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
#[should_panic(expected = "does not match local synthesis")]
fn test_certified_last_pre_spice_result_mismatching_local_apply_panics() {
    init_test_logger();
    let mut chain = setup_pre_spice_chain_with_epoch_length(2, 5);
    let validator_signer = MutableConfigValue::new(None, "validator_signer");
    let core_writer_actor = SpiceCoreWriterActor::new(
        chain.chain_store().chain_store(),
        chain.epoch_manager.clone(),
        ShardTracker::new(
            TrackedShardsConfig::AllShards,
            chain.epoch_manager.clone(),
            validator_signer.clone(),
        ),
        validator_signer,
        core_reader(&chain),
        noop().into_sender(),
        noop().into_sender(),
    );
    let (last_pre_spice, _) = grow_to_last_pre_spice_block(&mut chain);
    let shard_layout =
        chain.epoch_manager.get_shard_layout(last_pre_spice.header().epoch_id()).unwrap();
    let shard_uid = shard_layout.shard_uids().next().unwrap();
    let mut store_update = chain.chain_store.store_update();
    store_update.save_outgoing_receipt(last_pre_spice.hash(), shard_uid.shard_id(), vec![]);
    store_update.save_chunk_extra(
        last_pre_spice.hash(),
        &shard_uid,
        ChunkExtra::new_with_only_state_root(&CryptoHash::hash_bytes(b"local")).into(),
    );
    store_update.commit();

    let chunks = last_pre_spice.chunks();
    let chunk_header =
        chunks.iter_raw().find(|chunk| chunk.shard_id() == shard_uid.shard_id()).unwrap();
    let endorsement = test_chunk_endorsement("test1", &last_pre_spice, chunk_header);
    let _ = core_writer_actor.process_chunk_endorsement(endorsement);
}

fn check_records_pending_endorsements_for_last_pre_spice_block(
    tracked_shards_config: TrackedShardsConfig,
) {
    init_test_logger();
    let mut chain = setup_pre_spice_chain_with_epoch_length(2, 5);
    let validator_signer = MutableConfigValue::new(None, "validator_signer");
    let core_writer_actor = SpiceCoreWriterActor::new(
        chain.chain_store().chain_store(),
        chain.epoch_manager.clone(),
        ShardTracker::new(
            tracked_shards_config,
            chain.epoch_manager.clone(),
            validator_signer.clone(),
        ),
        validator_signer,
        core_reader(&chain),
        noop().into_sender(),
        noop().into_sender(),
    );
    let epoch_manager = chain.epoch_manager.clone();
    let spice_protocol_version = ProtocolFeature::Spice.protocol_version();
    let all_shards: Vec<ShardId> =
        chain.genesis_block().chunks().iter_raw().map(|chunk| chunk.shard_id()).collect();
    let (last_pre_spice, prev_block) = grow_to_last_pre_spice_block(&mut chain);

    // A sibling last pre-spice block whose endorsements arrive before the block does.
    let block = build_pre_spice_block(&chain, &prev_block, &all_shards, spice_protocol_version);
    // Endorsements of a block already on disk are recorded on arrival, so they only go
    // pending if the sibling is not the tip saved above.
    assert_ne!(block.hash(), last_pre_spice.hash(), "sibling must not be the saved tip");
    let chunks = block.chunks();
    for chunk_header in chunks.iter_raw() {
        let endorsement = test_chunk_endorsement("test1", &block, chunk_header);
        core_writer_actor.process_chunk_endorsement(endorsement).unwrap();
    }
    // With the block unknown the endorsements can only have been buffered as pending,
    // not recorded.
    assert!(
        core_writer_actor
            .core_reader
            .get_execution_results_by_shard_id(block.header())
            .unwrap()
            .is_empty(),
        "endorsements of an unknown block should not certify anything"
    );

    save_and_record_block(&mut chain, &block, pre_spice_protocol_version());
    // Only the last pre-spice block takes the boundary branch of `handle_processed_block`;
    // any other pre-spice block returns without touching pending endorsements.
    assert!(
        is_last_pre_spice_block(epoch_manager.as_ref(), block.hash()).unwrap(),
        "sibling should be a last pre-spice block"
    );
    core_writer_actor.handle_processed_block(*block.hash()).unwrap();

    // The regression check: processing the block drains the pending endorsements and
    // records them.
    let execution_results =
        core_writer_actor.core_reader.get_execution_results_by_shard_id(block.header()).unwrap();
    for chunk_header in chunks.iter_raw() {
        assert_eq!(
            execution_results.get(&chunk_header.shard_id()),
            Some(&Arc::new(test_execution_result_for_chunk(chunk_header))),
            "pending endorsement of shard {} should be recorded once the block is processed",
            chunk_header.shard_id()
        );
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_send_execution_result_endorsements_with_endorsements_but_without_execution_result() {
    let (executor_sc, mut executor_rc) = unbounded_channel();
    let (validator_sc, mut validator_rc) = unbounded_channel();
    let (mut chain, core_writer_actor) =
        setup_with_senders(sender_from_channel(executor_sc), sender_from_channel(validator_sc));
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());
    let chunks = block.chunks();
    let chunk_header = chunks.iter_raw().next().unwrap();

    let endorsement = test_chunk_endorsement(&test_validators()[0], &block, chunk_header);
    let block_core_statements = vec![endorsement_into_core_statement(endorsement)];
    let next_block = build_block(&mut chain, &block, block_core_statements);
    process_block(&mut chain, next_block.clone());
    core_writer_actor.handle_processed_block(*next_block.hash()).unwrap();
    assert_matches!(executor_rc.try_recv(), Err(TryRecvError::Empty));
    assert_matches!(validator_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_send_execution_result_endorsements_with_endorsements_and_execution_results() {
    let (executor_sc, mut executor_rc) = unbounded_channel();
    let (validator_sc, mut validator_rc) = unbounded_channel();
    let (mut chain, core_writer_actor) =
        setup_with_senders(sender_from_channel(executor_sc), sender_from_channel(validator_sc));
    let genesis = chain.genesis_block();
    let block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, block.clone());

    let mut block_core_statements = Vec::new();

    let all_validators = test_validators();
    for chunk_header in block.chunks().iter_raw() {
        for validator in &all_validators {
            let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
            block_core_statements.push(endorsement_into_core_statement(endorsement));
        }
        block_core_statements.push(SpiceCoreStatement::ChunkExecutionResult {
            chunk_id: SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
            execution_result: test_execution_result_for_chunk(&chunk_header),
        });
    }
    let next_block = build_block(&mut chain, &block, block_core_statements);
    process_block(&mut chain, next_block.clone());
    core_writer_actor.handle_processed_block(*next_block.hash()).unwrap();

    let mut executor_notifications = Vec::new();
    while let Ok(event) = executor_rc.try_recv() {
        executor_notifications.push(event);
    }
    assert_eq!(executor_notifications, vec![ExecutionResultEndorsed { block_hash: *block.hash() }]);

    let mut validator_notifications = Vec::new();
    while let Ok(event) = validator_rc.try_recv() {
        validator_notifications.push(event);
    }
    assert_eq!(
        validator_notifications,
        vec![ExecutionResultEndorsed { block_hash: *block.hash() }]
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_send_execution_result_endorsements_with_execution_results_for_several_blocks() {
    let (executor_sc, mut executor_rc) = unbounded_channel();
    let (validator_sc, mut validator_rc) = unbounded_channel();
    let (mut chain, core_writer_actor) =
        setup_with_senders(sender_from_channel(executor_sc), sender_from_channel(validator_sc));
    let genesis = chain.genesis_block();
    let parent_block = build_block(&mut chain, &genesis, vec![]);
    process_block(&mut chain, parent_block.clone());
    let current_block = build_block(&mut chain, &parent_block, vec![]);
    process_block(&mut chain, current_block.clone());

    let all_validators = test_validators();

    let mut core_statements = Vec::new();

    for block in [&parent_block, &current_block] {
        for chunk_header in block.chunks().iter_raw() {
            for validator in &all_validators {
                let endorsement = test_chunk_endorsement(&validator, &block, chunk_header);
                core_statements.push(endorsement_into_core_statement(endorsement));
            }
            core_statements.push(SpiceCoreStatement::ChunkExecutionResult {
                chunk_id: SpiceChunkId {
                    block_hash: *block.hash(),
                    shard_id: chunk_header.shard_id(),
                },
                execution_result: test_execution_result_for_chunk(&chunk_header),
            });
        }
    }

    let next_block = build_block(&mut chain, &current_block, core_statements);
    process_block(&mut chain, next_block.clone());
    core_writer_actor.handle_processed_block(*next_block.hash()).unwrap();

    let current_block_notification = ExecutionResultEndorsed { block_hash: *current_block.hash() };
    let parent_block_notification = ExecutionResultEndorsed { block_hash: *parent_block.hash() };

    let mut executor_notifications = Vec::new();
    while let Ok(event) = executor_rc.try_recv() {
        executor_notifications.push(event);
    }

    let mut validator_notifications = Vec::new();
    while let Ok(event) = validator_rc.try_recv() {
        validator_notifications.push(event);
    }

    assert_eq!(executor_notifications.len(), 2);
    assert!(executor_notifications.contains(&current_block_notification));
    assert!(executor_notifications.contains(&parent_block_notification));

    assert_eq!(validator_notifications.len(), 2);
    assert!(validator_notifications.contains(&current_block_notification));
    assert!(validator_notifications.contains(&parent_block_notification));
}

fn block_builder(chain: &Chain, prev_block: &Block) -> TestBlockBuilder {
    let block_producer = chain
        .epoch_manager
        .get_block_producer_info(prev_block.header().epoch_id(), prev_block.header().height() + 1)
        .unwrap();
    let signer = Arc::new(create_test_signer(block_producer.account_id().as_str()));
    TestBlockBuilder::from_prev_block(Clock::real(), prev_block, signer)
        .chunks(get_fake_next_block_chunk_headers(&prev_block, chain.epoch_manager.as_ref()))
}

fn build_block(
    chain: &Chain,
    prev_block: &Block,
    spice_core_statements: Vec<SpiceCoreStatement>,
) -> Arc<Block> {
    block_builder(chain, prev_block).spice_core_statements(spice_core_statements).build()
}

#[track_caller]
fn process_block(chain: &mut Chain, block: Arc<Block>) {
    process_block_sync(
        chain,
        block.into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
}

fn test_validators() -> Vec<String> {
    (0..4).map(|i| format!("test{i}")).collect()
}

fn sender_from_channel<T: Send>(sc: UnboundedSender<T>) -> Sender<T> {
    Sender::from_fn(move |event| {
        sc.send(event).unwrap();
    })
}

fn setup() -> (Chain, SpiceCoreWriterActor) {
    setup_with_senders(noop().into_sender(), noop().into_sender())
}

fn core_reader(chain: &Chain) -> SpiceCoreReader {
    SpiceCoreReader::new(
        chain.chain_store().chain_store(),
        chain.epoch_manager.clone(),
        Gas::from_teragas(100),
    )
}

fn setup_with_senders(
    chunk_executor_sender: Sender<ExecutionResultEndorsed>,
    spice_chunk_validator_sender: Sender<ExecutionResultEndorsed>,
) -> (Chain, SpiceCoreWriterActor) {
    init_test_logger();

    let num_shards = 3;

    let shard_layout = ShardLayout::multi_shard(num_shards, 0);

    let validators = test_validators();
    let validators_spec =
        ValidatorsSpec::desired_roles(&validators.iter().map(|v| v.as_str()).collect_vec(), &[]);

    let genesis = TestGenesisBuilder::new()
        .genesis_time_from_clock(&Clock::real())
        .shard_layout(shard_layout)
        .validators_spec(validators_spec)
        .build();

    let chain = get_chain_with_genesis(Clock::real(), genesis);
    let core_writer_actor = SpiceCoreWriterActor::new(
        chain.chain_store().chain_store(),
        chain.epoch_manager.clone(),
        chain.shard_tracker.clone(),
        MutableConfigValue::new(None, "validator_signer"),
        core_reader(&chain),
        chunk_executor_sender,
        spice_chunk_validator_sender,
    );
    (chain, core_writer_actor)
}

fn setup_with_genesis(genesis: Genesis) -> (Chain, SpiceCoreWriterActor) {
    let chain = get_chain_with_genesis(Clock::real(), genesis);
    let core_writer_actor = new_core_writer_actor(&chain);
    (chain, core_writer_actor)
}

fn new_core_writer_actor(chain: &Chain) -> SpiceCoreWriterActor {
    SpiceCoreWriterActor::new(
        chain.chain_store().chain_store(),
        chain.epoch_manager.clone(),
        chain.shard_tracker.clone(),
        MutableConfigValue::new(None, "validator_signer"),
        core_reader(chain),
        noop().into_sender(),
        noop().into_sender(),
    )
}

fn test_execution_result_for_chunk(chunk_header: &ShardChunkHeader) -> ChunkExecutionResult {
    ChunkExecutionResult {
        // Using chunk_hash makes sure that each chunk has a different execution result.
        chunk_extra: ChunkExtra::new_with_only_state_root(&chunk_header.chunk_hash().0),
        outgoing_receipts_root: CryptoHash::default(),
        split_children_congestion_info: None,
    }
}

fn test_chunk_endorsement(
    validator: &str,
    block: &Block,
    chunk_header: &ShardChunkHeader,
) -> SpiceChunkEndorsement {
    let execution_result = test_execution_result_for_chunk(chunk_header);
    let signer = create_test_signer(&validator);
    SpiceChunkEndorsement::new(
        SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        execution_result,
        &signer,
    )
}

fn endorsement_into_verified(endorsement: SpiceChunkEndorsement) -> SpiceVerifiedEndorsement {
    let signer = create_test_signer(endorsement.account_id().as_str());
    endorsement.into_verified(&[signer.public_key()]).unwrap()
}

fn endorsement_into_core_statement(endorsement: SpiceChunkEndorsement) -> SpiceCoreStatement {
    let verified = endorsement_into_verified(endorsement);
    verified
        .to_stored()
        .into_core_statement(verified.chunk_id().clone(), verified.account_id().clone())
}

fn find_irrelevant_validator(
    validators: &[String],
    chain: Chain,
    block: &Block,
    shard_id: ShardId,
) -> String {
    let chunk_validator_assignments = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            &block.header().epoch_id(),
            shard_id,
            block.header().height(),
        )
        .unwrap();
    let irrelevant_validator = validators
        .iter()
        .find(|validator| {
            !chunk_validator_assignments.contains(&AccountId::from_str(validator).unwrap())
        })
        .unwrap();
    irrelevant_validator.clone()
}

// Checks the writer reads the fallback-only flag from the chunk's own block instead of from the
// head's uncertified chunks, which never list a chunk whose block is off the head's chain.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_designated_endorsements_do_not_certify_a_fallback_only_chunk_off_the_head_chain() {
    let (validators, mut chain) = chain_with_minority_designated_stake();
    let mut core_writer_actor = new_core_writer_actor(&chain);

    let (fallback_only_block, shard_id) = grow_chain_to_fallback_only_block(&mut chain, 40);
    let parent = chain.chain_store().get_block(fallback_only_block.header().prev_hash()).unwrap();

    // A longer branch off the same parent takes the head.
    let fork_block = build_block(&mut chain, &parent, vec![]);
    process_block(&mut chain, fork_block.clone());
    let fork_tip = build_block(&mut chain, &fork_block, vec![]);
    process_block(&mut chain, fork_tip.clone());
    let head = chain.chain_store().head().unwrap();
    assert_eq!(head.last_block_hash, *fork_tip.hash());
    let chunk_id = SpiceChunkId { block_hash: *fallback_only_block.hash(), shard_id };
    assert!(
        core_writer_actor
            .core_reader
            .uncertified_chunk_info(&head.last_block_hash, &chunk_id)
            .unwrap()
            .is_none(),
        "the chunk should be absent from the head's uncertified set",
    );

    // Every designated validator endorses. Only more than 1/3 of total stake may certify a
    // fallback-only chunk, and the designated set alone is below that, so nothing should be stored.
    let chunks = fallback_only_block.chunks();
    let chunk_header =
        chunks.iter_raw().find(|chunk| chunk.shard_id() == shard_id).unwrap().clone();
    drop(chunks);
    let (designated, _) =
        split_designated(&chain, &fallback_only_block, &chunk_header, &validators);
    let designated: Vec<String> = designated.iter().map(|account| account.to_string()).collect();
    endorse_chunk(&chain, &mut core_writer_actor, &chunk_id, &designated);

    let execution_results = core_writer_actor
        .core_reader
        .get_execution_results_by_shard_id(fallback_only_block.header())
        .unwrap();
    assert_eq!(execution_results.get(&shard_id), None);
}
