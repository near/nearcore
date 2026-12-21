//! Spice data distribution under injected faults. The producers hold too little stake to certify
//! a chunk on their own, so certification advances only while witnesses reach the validators that
//! produce nothing. Each test arms a fault against a producer, then asserts the fault fired and
//! that every recipient endorsed and certification kept advancing;
//! `test_spice_partial_data_faults_starve_the_recipients` is the control in which it stops. A
//! recipient whose code is still on its way when its chunk is certified need not endorse it, but
//! must release it.
//!
//! Faults are keyed by the sending account, so every recipient sees the same treatment and all of
//! them are asserted on: a fault reaching only some recipients is a harness bug.
//! `test_spice_a_recipient_whose_code_never_arrives_releases_the_chunk_once_it_is_certified`
//! starves one recipient through the network rules instead, not through the fault harness.
// TODO(spice-data-distribution): assert how many chunks the recipient endorsed rather than that it
// endorsed at all. Under dropped or delayed pushes the slower recipient recovers a fraction of what
// the faster one does, which having endorsed cannot tell apart from recovering every chunk.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::setup::spice_partial_data_faults::{
    SpiceDataKind, SpicePartialDataFaults, SpicePartialDataObserved,
};
use crate::setup::state::NodeExecutionData;
use crate::utils::account::create_account_id;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_client::spice::data_manager::DATA_PARTS_RATIO;
use near_network::types::NetworkRequests;
use near_o11y::testonly::init_test_logger;
use near_primitives::gas::Gas;
use near_primitives::reed_solomon::reed_solomon_num_data_parts;
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::types::{AccountId, Balance, BlockHeight, ShardId, SpiceChunkId};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;

const NUM_PRODUCERS: usize = 4;
/// Chunk validators that produce nothing. With four producers, three of them hold enough stake
/// that the producers cannot certify alone.
const NUM_VALIDATORS: usize = 3;

struct Setup {
    env: TestLoopEnv,
    producers: Vec<AccountId>,
    recipients: Vec<AccountId>,
    faults: Arc<Mutex<SpicePartialDataFaults>>,
    observed: Arc<Mutex<SpicePartialDataObserved>>,
}

fn setup() -> Setup {
    let setup = setup_with_shards(1, NUM_PRODUCERS);
    let node = setup.env.node_for_account(&setup.recipients[0]);
    let head = node.head();
    let epoch_manager = node.client().epoch_manager.as_ref();
    let producers: HashSet<AccountId> = setup.producers.iter().cloned().collect();
    for shard_id in epoch_manager.shard_ids(&head.epoch_id).unwrap() {
        let assignments = epoch_manager
            .get_chunk_validator_assignments(&head.epoch_id, shard_id, head.height)
            .unwrap();
        assert!(
            !assignments.is_endorsed(&producers),
            "the producers certify without the recipients, so chain progress proves nothing"
        );
    }
    setup
}

/// A setup with `num_shards` shards and `num_producers` producers spread over them. Receipt proofs
/// only travel between shards, so testing them needs more than one.
fn setup_with_shards(num_shards: usize, num_producers: usize) -> Setup {
    init_test_logger();
    let mut builder = TestLoopBuilder::new().validators(num_producers, NUM_VALIDATORS);
    if num_shards > 1 {
        builder = builder.num_shards(num_shards);
    }
    let mut env = builder.build();
    let account_ids = |nodes: &[NodeExecutionData]| {
        nodes.iter().map(|n| n.account_id.clone()).collect::<Vec<_>>()
    };
    let producers = account_ids(&env.node_datas[..num_producers]);
    let recipients = account_ids(&env.node_datas[num_producers..]);
    let (faults, observed) = env.install_spice_partial_data_faults();
    Setup { env, producers, recipients, faults, observed }
}

/// The shards of the current epoch, and the producers of each.
fn shard_producers(env: &TestLoopEnv, observer: &AccountId) -> Vec<(ShardId, Vec<AccountId>)> {
    let node = env.node_for_account(observer);
    let epoch_id = node.head().epoch_id;
    let epoch_manager = node.client().epoch_manager.as_ref();
    epoch_manager
        .shard_ids(&epoch_id)
        .unwrap()
        .into_iter()
        .map(|shard_id| {
            let producers =
                epoch_manager.get_epoch_chunk_producers_for_shard(&epoch_id, shard_id).unwrap();
            (shard_id, producers)
        })
        .collect()
}

/// Runs `heights` blocks past the certified frontier, panicking if the chain stalls.
fn run_past_certified_frontier(env: &mut TestLoopEnv, observer: &AccountId, heights: BlockHeight) {
    let target = env.node_for_account(observer).last_certified_block_header().height() + heights;
    env.runner_for_account(observer).run_until_certified(target);
}

/// Heights to run when the data arrives by push.
const PUSH_HEIGHTS: BlockHeight = 4;
/// Heights to run when the data has to be pulled. Four is not enough: pulls all go to the one
/// producer still answering, and it serves its requesters unevenly.
const PULL_HEIGHTS: BlockHeight = 8;

/// Parts of an item that have to arrive for a recipient to decode it without asking anyone. Faults
/// are armed against whole producer sets, which only lines up with the data while there is one
/// shard, so this asserts that rather than assuming it.
fn single_shard_decode_threshold(env: &TestLoopEnv, observer: &AccountId) -> usize {
    let shards = shard_producers(env, observer);
    let [(_, producers)] = &shards[..] else {
        panic!("faults are armed per producer set, which needs a single shard");
    };
    reed_solomon_num_data_parts(producers.len(), DATA_PARTS_RATIO)
}

fn assert_endorsed(observed: &SpicePartialDataObserved, recipients: &[AccountId]) {
    for recipient in recipients {
        assert!(observed.endorsements.contains_key(recipient), "{recipient} never endorsed");
    }
}

#[spice_only_test]
fn test_spice_partial_data_faults_with_one_answering_producer() {
    let Setup { mut env, producers, recipients, faults, observed } = setup();
    // All but one producer goes silent, leaving too few parts to decode from pushes alone, so a
    // recipient can only finish an item by requesting it from the one that still answers.
    let silent = &producers[1..];
    assert!(
        NUM_PRODUCERS - silent.len() < single_shard_decode_threshold(&env, &recipients[0]),
        "the producers left alone still push enough parts to decode, so recovery never runs"
    );
    faults.lock().drop_from.extend(silent.iter().cloned());
    // With every accesses message gone too, a recipient has nothing but what it pulls.
    faults.lock().drop_contract_accesses_from.extend(producers.iter().cloned());

    run_past_certified_frontier(&mut env, &recipients[0], PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.dropped > 0, "no push was dropped");
    assert!(observed.dropped_contract_accesses > 0, "no accesses message was dropped");
    for recipient in &recipients {
        assert!(
            observed.data_requests.contains_key(recipient),
            "{recipient} never had to request the dropped data"
        );
    }
    assert_endorsed(&observed, &recipients);
}

/// Each shard's producers, ordered by shard id.
fn producers_of_both_shards(
    env: &TestLoopEnv,
    observer: &AccountId,
) -> (Vec<AccountId>, Vec<AccountId>) {
    let mut shards = shard_producers(env, observer);
    shards.sort_by_key(|(shard_id, _)| *shard_id);
    let [(_, first_shard_producers), (_, second_shard_producers)] = &shards[..] else {
        panic!("expected two shards")
    };
    (first_shard_producers.clone(), second_shard_producers.clone())
}

/// The receipt-proof twin of `test_spice_partial_data_faults_with_one_answering_producer`: silence most of one shard's
/// producers for receipt proofs, pushes and answers alike, leaving too few pushed parts to
/// decode, so the other shard's producers can only keep applying, and certification
/// advancing, by requesting the rest from the producer still answering. Contrast `test_spice_partial_data_faults_starve_receipt_proofs`, where the
/// whole shard goes silent and certification stops for good.
#[spice_only_test]
fn test_spice_partial_data_faults_with_one_answering_receipt_proof_producer() {
    let Setup { mut env, producers, recipients, faults, observed } = setup_with_shards(2, 8);
    let (source_producers, other_producers) = producers_of_both_shards(&env, &recipients[0]);
    assert_eq!(source_producers.len() + other_producers.len(), producers.len());
    // With four producers per shard a proof decodes from two parts, so three silent
    // producers leave one pushed part — not enough without requesting.
    let silent = &source_producers[1..];
    assert!(
        source_producers.len() - silent.len()
            < reed_solomon_num_data_parts(source_producers.len(), DATA_PARTS_RATIO),
        "the producers left alone still push enough parts to decode, so recovery never runs"
    );
    faults.lock().only_kind = Some(SpiceDataKind::ReceiptProof);
    faults.lock().drop_from.extend(silent.iter().cloned());

    run_past_certified_frontier(&mut env, &recipients[0], 2 * PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.dropped > 0, "no receipt proof was dropped");
    // The dropped proofs' recipients are the other shard's producers; every one of them
    // has to request the missing parts to keep applying its shard.
    for recipient in &other_producers {
        assert!(
            observed.data_requests.contains_key(recipient),
            "{recipient} never had to request the dropped receipt proofs"
        );
    }
    assert_endorsed(&observed, &recipients);
}

/// One honest producer is enough: three of one shard's four producers corrupt every
/// receipt proof part they send, so nothing they push or serve verifies and they never
/// back a commitment. A recipient completes the proof from the one producer whose push
/// verified, while its own-ordinal asks to the other three keep failing. Liars backing
/// fabricated commitments are covered by the manager's unit tests.
#[spice_only_test]
fn test_spice_partial_data_faults_with_a_single_honest_receipt_proof_producer() {
    let Setup { mut env, producers, recipients, faults, observed } = setup_with_shards(2, 8);
    let (source_producers, other_producers) = producers_of_both_shards(&env, &recipients[0]);
    assert_eq!(source_producers.len() + other_producers.len(), producers.len());
    let liars = &source_producers[1..];
    assert!(
        source_producers.len() - liars.len()
            < reed_solomon_num_data_parts(source_producers.len(), DATA_PARTS_RATIO),
        "the honest producers alone push enough parts to decode, so recovery never runs"
    );
    faults.lock().only_kind = Some(SpiceDataKind::ReceiptProof);
    faults.lock().corrupt_from.extend(liars.iter().cloned());

    run_past_certified_frontier(&mut env, &recipients[0], 2 * PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.corrupted > 0, "no receipt proof was corrupted");
    for recipient in &other_producers {
        assert!(
            observed.data_requests.contains_key(recipient),
            "{recipient} never had to request the honest receipt proof parts"
        );
    }
    assert_endorsed(&observed, &recipients);
}

/// The witness twin of the single honest receipt proof producer: three of the four producers
/// corrupt every witness part they send, so a recipient holds one verified part, too few to
/// decode, and completes the witness from the honest producer once the gate opens.
#[spice_only_test]
fn test_spice_partial_data_faults_with_a_single_honest_witness_producer() {
    let Setup { mut env, producers, recipients, faults, observed } = setup();
    let liars = &producers[1..];
    assert!(
        NUM_PRODUCERS - liars.len() < single_shard_decode_threshold(&env, &recipients[0]),
        "the honest producer alone pushes enough parts to decode, so recovery never runs"
    );
    faults.lock().only_kind = Some(SpiceDataKind::Witness);
    faults.lock().corrupt_from.extend(liars.iter().cloned());

    run_past_certified_frontier(&mut env, &recipients[0], PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.corrupted > 0, "no witness part was corrupted");
    for recipient in &recipients {
        assert!(
            observed.data_requests.contains_key(recipient),
            "{recipient} never had to request the honest witness parts"
        );
    }
    assert_endorsed(&observed, &recipients);
}

#[spice_only_test]
fn test_spice_partial_data_faults_with_delayed_pushes() {
    let Setup { mut env, producers, recipients, faults, observed } = setup();
    let delayed = &producers[1..];
    assert!(
        NUM_PRODUCERS - delayed.len() < single_shard_decode_threshold(&env, &recipients[0]),
        "the producers left alone still push enough parts to decode, so recovery never runs"
    );
    // A recipient has to start requesting before the pushes land.
    let delay = Duration::seconds(2);
    faults.lock().delay_from.extend(delayed.iter().cloned().map(|producer| (producer, delay)));

    run_past_certified_frontier(&mut env, &recipients[0], PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.delayed > 0, "no push was delayed");
    for recipient in &recipients {
        assert!(
            observed.data_requests.contains_key(recipient),
            "the delay never outlasted {recipient}'s pull gate"
        );
    }
    assert_endorsed(&observed, &recipients);
}

#[spice_only_test]
fn test_spice_partial_data_faults_with_corrupted_parts() {
    let Setup { mut env, producers, recipients, faults, observed } = setup();
    // The part is signed but fails its merkle proof, so a recipient has to reject the part without
    // rejecting the item. The producers left alone still push enough parts to decode.
    assert!(
        NUM_PRODUCERS - 1 >= single_shard_decode_threshold(&env, &recipients[0]),
        "one silent producer alone stops the decode"
    );
    faults.lock().corrupt_from.insert(producers[0].clone());

    run_past_certified_frontier(&mut env, &recipients[0], PUSH_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.corrupted > 0, "no part was corrupted");
    assert!(
        observed.data_requests.is_empty(),
        "the corrupted part pushed a recipient into pulling"
    );
    assert_endorsed(&observed, &recipients);
}

#[spice_only_test]
fn test_spice_partial_data_faults_with_equivocating_producer() {
    let Setup { mut env, producers, recipients, faults, observed } = setup();
    // Two commitments for one item from one producer, both holding a part that verifies. The
    // honest one still decodes, so the conflicting tracker must not displace it.
    faults.lock().equivocate_from.insert(producers[0].clone());

    run_past_certified_frontier(&mut env, &recipients[0], PUSH_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.equivocated > 0, "no conflicting commitment was sent");
    assert!(
        observed.data_requests.is_empty(),
        "the conflicting commitment pushed a recipient into pulling"
    );
    assert_endorsed(&observed, &recipients);
}

#[spice_only_test]
fn test_spice_partial_data_faults_with_dropped_contract_accesses() {
    let Setup { mut env, producers, recipients, faults, observed } = setup();
    faults.lock().drop_contract_accesses_from.extend(producers.iter().cloned());

    run_past_certified_frontier(&mut env, &recipients[0], PUSH_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.dropped_contract_accesses > 0, "no accesses message was dropped");
    assert!(observed.data_requests.is_empty(), "the pushed parts were enough; nothing to pull");
    assert_endorsed(&observed, &recipients);
}

/// The fault-free baseline for the fault tests: pushes alone carry every witness, so the recipients
/// endorse without ever requesting. Without it the `data_requests` assertions elsewhere would also
/// pass on a chain that requests all the time for unrelated reasons.
#[spice_only_test]
fn test_spice_partial_data_faults_none_armed() {
    let Setup { mut env, producers: _, recipients, faults: _, observed } = setup();

    run_past_certified_frontier(&mut env, &recipients[0], PUSH_HEIGHTS);

    let observed = observed.lock();
    assert_eq!(observed.dropped + observed.delayed + observed.corrupted + observed.equivocated, 0);
    assert!(observed.data_requests.is_empty(), "a healthy chain requested data");
    assert_endorsed(&observed, &recipients);
}

/// Producers are designated validators of their own chunks, and so is a validator applying every
/// shard itself: none of them is sent a witness, so none may hold a pending chunk, while the
/// recipients that do validate still endorse. A recipient holds no chunk that a block below its
/// head certifies: the report of the head block's trigger may still be on its way.
#[spice_only_test]
fn test_spice_no_node_holds_pending_chunks_for_a_shard_it_applies_itself() {
    /// Blocks to run, checking after every event.
    const BLOCKS: BlockHeight = 8;
    init_test_logger();
    let mut env = TestLoopBuilder::new()
        .validators(NUM_PRODUCERS, NUM_VALIDATORS)
        .config_modifier(|config, index| {
            if index == NUM_PRODUCERS {
                config.tracked_shards_config = TrackedShardsConfig::AllShards;
            }
        })
        .build();
    let (_, observed) = env.install_spice_partial_data_faults();
    let applying: Vec<AccountId> =
        env.node_datas[..=NUM_PRODUCERS].iter().map(|n| n.account_id.clone()).collect();
    let validating: Vec<AccountId> =
        env.node_datas[NUM_PRODUCERS + 1..].iter().map(|n| n.account_id.clone()).collect();
    let head = env.node_for_account(&validating[0]).head();
    let assignments = env
        .node_for_account(&validating[0])
        .client()
        .epoch_manager
        .get_chunk_validator_assignments(&head.epoch_id, ShardId::new(0), head.height + 1)
        .unwrap();
    assert!(
        applying.iter().any(|account| assignments.contains(account)),
        "no node applying the shard is designated, so the check would pass vacuously"
    );

    let applying_nodes: Vec<NodeExecutionData> = env.node_datas[..=NUM_PRODUCERS].to_vec();
    let validating_nodes: Vec<NodeExecutionData> = env.node_datas[NUM_PRODUCERS + 1..].to_vec();
    let target = env.node_for_account(&validating[0]).head().height + BLOCKS;
    let mut held_by_recipients = 0;
    env.runner_for_account(&validating[0]).run_until(
        |node| {
            for node_data in &applying_nodes {
                let validator =
                    node.data.get(&node_data.spice_chunk_validator_sender.actor_handle());
                let account = &node_data.account_id;
                assert!(validator.pending_chunks().is_empty(), "{account} holds a pending chunk");
            }
            for node_data in &validating_nodes {
                let validator =
                    node.data.get(&node_data.spice_chunk_validator_sender.actor_handle());
                let recipient = TestLoopNode { data: node.data, node_data };
                let head_height = recipient.head().height;
                let account = &node_data.account_id;
                for chunk in validator.pending_chunks() {
                    held_by_recipients += 1;
                    if let Some((certified_at, _)) =
                        recipient.certifying_height_and_endorsers(&chunk)
                    {
                        assert!(
                            certified_at >= head_height,
                            "{account} holds {chunk:?}, certified at {certified_at} below its head {head_height}"
                        );
                    }
                }
            }
            node.head().height >= target
        },
        Duration::seconds(BLOCKS as i64 * 2),
    );

    assert!(held_by_recipients > 0, "no recipient held a chunk, so the check passed vacuously");
    assert_endorsed(&observed.lock(), &validating);
}

/// The control for the fault tests: with every producer silent the recipients have nothing to
/// validate and never endorse, and without their stake certification stops while blocks keep being
/// produced. If this ever keeps certifying, the others are passing without the data path.
#[spice_only_test]
fn test_spice_partial_data_faults_starve_the_recipients() {
    /// Enough for anything already in flight to land, and then for a stall to be unambiguous.
    const STARVED_BLOCKS: usize = 8;

    let Setup { mut env, producers, recipients, faults, observed } = setup();
    faults.lock().drop_from.extend(producers.iter().cloned());

    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(STARVED_BLOCKS);
    let draining = env.node_for_account(&recipients[0]).last_certified_block_header().height();
    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(STARVED_BLOCKS);

    let node = env.node_for_account(&recipients[0]);
    let certified = node.last_certified_block_header().height();
    assert_eq!(certified, draining, "certification kept going without the recipients");
    assert!(node.head().height > certified, "blocks stopped being produced too");
    let observed = observed.lock();
    assert!(observed.dropped > 0, "no push was dropped");
    for recipient in &recipients {
        assert!(
            !observed.endorsements.contains_key(recipient),
            "{recipient} endorsed without data"
        );
    }
}

/// Receipt proofs only travel between shards, so this is the one test with more than one. It
/// certifies first with nothing armed, proving the proofs flow, then drops the ones a whole shard
/// sends: without them the other shard cannot apply, and certification stops for good while blocks
/// keep being produced.
#[spice_only_test]
fn test_spice_partial_data_faults_starve_receipt_proofs() {
    /// Enough for the shards to exchange receipt proofs and certify a few chunks.
    const HEALTHY_BLOCKS: usize = 4;
    /// Enough for anything already in flight to land, and then for a stall to be unambiguous.
    const STARVED_BLOCKS: usize = 8;

    let Setup { mut env, producers, recipients, faults, observed } = setup_with_shards(2, 8);
    let (source_producers, other_producers) = producers_of_both_shards(&env, &recipients[0]);
    assert_eq!(
        source_producers.len() + other_producers.len(),
        producers.len(),
        "every producer serves a shard"
    );

    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(HEALTHY_BLOCKS);
    let healthy = env.node_for_account(&recipients[0]).last_certified_block_header().height();
    assert!(healthy > 0, "nothing certified before a fault was armed");

    faults.lock().only_kind = Some(SpiceDataKind::ReceiptProof);
    faults.lock().drop_from.extend(source_producers.iter().cloned());

    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(STARVED_BLOCKS);
    let draining = env.node_for_account(&recipients[0]).last_certified_block_header().height();
    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(STARVED_BLOCKS);

    let node = env.node_for_account(&recipients[0]);
    let certified = node.last_certified_block_header().height();
    assert_eq!(certified, draining, "certification kept going without the receipt proofs");
    assert!(node.head().height > certified, "blocks stopped being produced too");
    assert!(observed.lock().dropped > 0, "no receipt proof was dropped");
}

/// Faults and delayed endorsements are separate handlers on the same peer manager, and the
/// endorsement one consumes what it delays. Counting endorsements is an observer rather than a
/// handler so that arming both still records them.
#[spice_only_test]
fn test_spice_partial_data_faults_alongside_delayed_endorsements() {
    /// Blocks an endorsement is held back for.
    const ENDORSEMENT_DELAY: BlockHeight = 2;
    /// Blocks to run. Certification crawls while endorsements are held back, so this waits on
    /// blocks rather than on certified height.
    const BLOCKS: usize = 14;

    let Setup { mut env, producers, recipients, faults, observed } = setup();
    env.delay_endorsements_propagation(ENDORSEMENT_DELAY);
    faults.lock().corrupt_from.insert(producers[0].clone());

    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(BLOCKS);

    let observed = observed.lock();
    assert!(observed.corrupted > 0, "no part was corrupted");
    assert_endorsed(&observed, &recipients);
}

/// A skipped height grows the certification lag by one block. Every push still lands before the
/// witness gate opens, so a healthy chain asks for nothing.
#[spice_only_test]
fn test_spice_partial_data_faults_none_armed_with_a_skipped_block() {
    let Setup { env, recipients, observed, .. } = setup();
    let skipped_height = env.node_for_account(&recipients[0]).head().height + 3;
    let mut env = env.drop(DropCondition::BlocksByHeight(HashSet::from([skipped_height])));

    // Past the skipped height, and then the usual push heights.
    run_past_certified_frontier(&mut env, &recipients[0], 3 + PUSH_HEIGHTS);

    let node = env.node_for_account(&recipients[0]);
    assert!(
        node.client().chain.chain_store().get_block_hash_by_height(skipped_height).is_err(),
        "height {skipped_height} was not skipped"
    );
    let observed = observed.lock();
    assert!(observed.data_requests.is_empty(), "a healthy chain requested data");
    assert_endorsed(&observed, &recipients);
}

/// A validator that applies no shard advances its final execution head with consensus finality.
/// Only its endorsements count besides the producers', so certification stalls while it is down
/// and the chunks it missed are below that head when it restarts. Certification resumes only if
/// it pulls their witnesses.
#[spice_only_test]
fn test_spice_partial_data_faults_restart_pulls_witnesses_below_the_final_execution_head() {
    /// Blocks the validator is down for.
    const DOWNTIME: usize = 6;

    let Setup { env, producers, recipients, observed, .. } = setup();
    let restarted = recipients[0].clone();
    let mut env = recipients[1..]
        .iter()
        .fold(env, |env, recipient| env.drop(DropCondition::EndorsementsFrom(recipient.clone())));
    run_past_certified_frontier(&mut env, &restarted, PUSH_HEIGHTS);
    assert!(
        !observed.lock().data_requests.contains_key(&restarted),
        "the validator pulled before it went down"
    );

    let identifier = env.get_node_data_by_account_id(&restarted).identifier.clone();
    let killed_state = env.kill_node(&identifier);
    env.runner_for_account(&producers[0]).run_for_number_of_blocks(DOWNTIME);
    env.restart_node(&format!("{identifier}-restart"), killed_state);
    env.install_spice_partial_data_faults();
    let head_while_down = env.node_for_account(&producers[0]).head().height;
    env.runner_for_account(&restarted).run_until_head_height(head_while_down);
    {
        let node = env.node_for_account(&restarted);
        let final_execution_head =
            node.client().chain.chain_store().spice_final_execution_head().unwrap();
        assert!(
            node.last_certified_block_header().height() < final_execution_head.height,
            "certification does not lag the final execution head, so nothing is below it"
        );
    }

    run_past_certified_frontier(&mut env, &restarted, PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(
        observed.data_requests.contains_key(&restarted),
        "the restarted validator never pulled the witnesses it missed"
    );
    assert_endorsed(&observed, &[restarted]);
}

/// As `setup`, with a compiled contract cache that keeps nothing, so every recipient fetches the
/// code a chunk accesses.
fn setup_with_cold_code_cache() -> Setup {
    init_test_logger();
    let mut env = TestLoopBuilder::new()
        .validators(NUM_PRODUCERS, NUM_VALIDATORS)
        .add_user_account(&contract_owner(), Balance::from_near(100))
        .disable_compiled_contract_cache()
        .build();
    let account_ids = |nodes: &[NodeExecutionData]| {
        nodes.iter().map(|n| n.account_id.clone()).collect::<Vec<_>>()
    };
    let producers = account_ids(&env.node_datas[..NUM_PRODUCERS]);
    let recipients = account_ids(&env.node_datas[NUM_PRODUCERS..]);
    let (faults, observed) = env.install_spice_partial_data_faults();
    Setup { env, producers, recipients, faults, observed }
}

fn contract_owner() -> AccountId {
    create_account_id("contract-owner")
}

/// Deploys the test contract, arms `arm` once the deploy is included, and calls the contract
/// through the first producer's node. Returns the chunks of the heights that include the call and
/// the next, one of which executes it.
fn call_contract_under(
    env: &mut TestLoopEnv,
    producers: &[AccountId],
    arm: impl FnOnce(),
) -> Vec<SpiceChunkId> {
    let node = &producers[0];
    let owner = &contract_owner();
    let deploy = env.node_for_account(node).tx_deploy_test_contract(owner);
    let deploy_hash = env.node_for_account(node).submit_tx(deploy);
    env.runner_for_account(node).run_until_included(&[deploy_hash]);
    arm();
    let call = env.node_for_account(node).tx_call(
        owner,
        owner,
        "log_something",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    let call_hash = env.node_for_account(node).submit_tx(call);
    let call_height = env.runner_for_account(node).run_until_included(&[call_hash]);
    env.runner_for_account(node).run_for_number_of_blocks(1);
    let node = env.node_for_account(node);
    let chain_store = node.client().chain.chain_store();
    (call_height..=call_height + 1)
        .map(|height| SpiceChunkId {
            block_hash: chain_store.get_block_hash_by_height(height).unwrap(),
            shard_id: ShardId::new(0),
        })
        .collect()
}

fn assert_endorsed_chunks(
    observed: &SpicePartialDataObserved,
    recipients: &[AccountId],
    chunks: &[SpiceChunkId],
) {
    for recipient in recipients {
        let endorsed = observed.endorsements.get(recipient).cloned().unwrap_or_default();
        for chunk in chunks {
            assert!(endorsed.contains(chunk), "{recipient} never endorsed {chunk:?}");
        }
    }
}

/// Each of `chunks` endorsed by some recipient. A recipient whose code is still on its way when the
/// chunk is certified drops the chunk and never endorses it, so not every recipient need endorse.
fn assert_endorsed_by_a_recipient(
    observed: &SpicePartialDataObserved,
    recipients: &[AccountId],
    chunks: &[SpiceChunkId],
) {
    for chunk in chunks {
        let endorsed = recipients.iter().any(|recipient| {
            observed.endorsements.get(recipient).is_some_and(|endorsed| endorsed.contains(chunk))
        });
        assert!(endorsed, "no recipient endorsed {chunk:?}");
    }
}

#[spice_only_test]
fn test_spice_contract_code_reaches_a_recipient_when_all_but_one_holder_drop_it() {
    let Setup { mut env, producers, recipients, faults, observed } = setup_with_cold_code_cache();
    let chunks = call_contract_under(&mut env, &producers, || {
        let mut faults = faults.lock();
        faults.only_kind = Some(SpiceDataKind::ContractCode);
        faults.drop_from.extend(producers.iter().cloned());
    });
    env.runner_for_account(&recipients[0])
        .run_until(|_| observed.lock().dropped > 0, Duration::seconds(10));
    faults.lock().drop_from.remove(&producers[0]);

    run_past_certified_frontier(&mut env, &recipients[0], PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.dropped > 0, "no code response was dropped");
    assert_endorsed_by_a_recipient(&observed, &recipients, &chunks);
    for recipient in &recipients {
        let node_data = env.get_node_data_by_account_id(recipient);
        let pending = env
            .test_loop
            .data
            .get(&node_data.spice_chunk_validator_sender.actor_handle())
            .pending_chunks();
        let endorsed = observed.endorsements.get(recipient).cloned().unwrap_or_default();
        for chunk in &chunks {
            assert!(
                endorsed.contains(chunk) || !pending.contains(chunk),
                "{recipient} neither endorsed {chunk:?} nor released it"
            );
        }
    }
}

/// A recipient whose code never arrives cannot endorse the chunk that calls the contract, and the
/// others certify it without that recipient. The chunk leaves the recipient once it is reported
/// certified, which is the only way out: it is canonical, unendorsed, and far from LRU eviction.
#[spice_only_test]
fn test_spice_a_recipient_whose_code_never_arrives_releases_the_chunk_once_it_is_certified() {
    let Setup { mut env, producers, recipients, faults: _, observed } =
        setup_with_cold_code_cache();
    let starved = recipients[0].clone();
    let rule = env.node_network_for_account(&starved).drop_incoming(NetworkRequestsMatcher::new(
        |request| {
            matches!(
                request,
                NetworkRequests::SpicePartialData { partial_data, .. }
                    if matches!(partial_data.id(), SpiceDataIdentifier::ContractCode(_))
            )
        },
    ));
    let chunks = call_contract_under(&mut env, &producers, || {});

    run_past_certified_frontier(&mut env, &starved, PULL_HEIGHTS);

    assert!(rule.matched() > 0, "no code response to {starved} was dropped");
    let observed = observed.lock();
    assert!(observed.data_requests.contains_key(&starved), "{starved} never asked for code");
    let endorsed_by_starved = observed.endorsements.get(&starved).cloned().unwrap_or_default();
    assert!(
        chunks.iter().any(|chunk| !endorsed_by_starved.contains(chunk)),
        "{starved} endorsed every call chunk, so the dropped code was not needed"
    );
    assert_endorsed_chunks(&observed, &recipients[1..], &chunks);
    let node = env.node_for_account(&starved);
    for chunk in &chunks {
        assert!(node.certifying_height_and_endorsers(chunk).is_some(), "{chunk:?} not certified");
    }
    let node_data = env.get_node_data_by_account_id(&starved);
    let pending = env
        .test_loop
        .data
        .get(&node_data.spice_chunk_validator_sender.actor_handle())
        .pending_chunks();
    for chunk in &chunks {
        assert!(
            !pending.contains(chunk),
            "{starved} still holds {chunk:?} after its certification"
        );
    }
}

#[spice_only_test]
fn test_spice_contract_code_arrives_from_the_witness_producers_without_accesses_messages() {
    let Setup { mut env, producers, recipients, faults, observed } = setup_with_cold_code_cache();
    let chunks = call_contract_under(&mut env, &producers, || {
        faults.lock().drop_contract_accesses_from.extend(producers.iter().cloned());
    });

    run_past_certified_frontier(&mut env, &recipients[0], PULL_HEIGHTS);

    let observed = observed.lock();
    assert!(observed.dropped_contract_accesses > 0, "no accesses message was dropped");
    assert_endorsed_chunks(&observed, &recipients, &chunks);
}

#[spice_only_test]
fn test_spice_contract_code_dropped_by_every_holder_starves_the_recipients() {
    const STARVED_BLOCKS: usize = 8;

    let Setup { mut env, producers, recipients, faults, observed } = setup_with_cold_code_cache();
    let chunks = call_contract_under(&mut env, &producers, || {
        let mut faults = faults.lock();
        faults.only_kind = Some(SpiceDataKind::ContractCode);
        faults.drop_from.extend(producers.iter().cloned());
    });

    env.runner_for_account(&recipients[0]).run_for_number_of_blocks(STARVED_BLOCKS);

    let node = env.node_for_account(&recipients[0]);
    let last_chunk_height = node.block(chunks.last().unwrap().block_hash).header().height();
    assert!(
        node.last_certified_block_header().height() < last_chunk_height,
        "certification passed the chunks that need the code"
    );
    let observed = observed.lock();
    assert!(observed.dropped > 0, "no code response was dropped");
    for recipient in &recipients {
        let endorsed = observed.endorsements.get(recipient).cloned().unwrap_or_default();
        assert!(
            chunks.iter().any(|chunk| !endorsed.contains(chunk)),
            "{recipient} endorsed every chunk without code"
        );
    }
}
