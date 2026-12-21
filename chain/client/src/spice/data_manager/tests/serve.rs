use super::*;
use crate::spice::data_manager::certification;
use crate::spice::data_manager::serve::PRIORITY_HEIGHTS_BELOW_CUTOFF;
use crate::spice::tests::store_code;
use near_async::time::Duration;
use near_chain::test_utils::{
    get_chain_with_genesis_and_epoch_config_store, get_chain_with_num_shards,
    produce_spice_block_certifying_parent,
};
use near_chain_configs::test_genesis::{
    TestEpochConfigBuilder, TestGenesisBuilder, ValidatorsSpec,
};
use near_chain_configs::{GCConfig, MIN_GC_NUM_EPOCHS_TO_KEEP};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::utils::{get_contract_accesses_key, get_witnesses_key};
use near_store::DBCol;
use num_rational::Rational32;

fn unverified() -> Requester {
    Requester::Unverified(account("requester.near"))
}

/// A validator of the test chains that produces nothing of shard 0.
fn validator() -> AccountId {
    shard_producer(1, 0)
}

/// A stored receipt proof and a stored witness at `block`, with the bytes of one of their parts.
fn stored_items(chain: &Chain, block: &Block) -> [(CodedId, u64); 2] {
    let proof = receipt_data(0, 1);
    save_proof(chain, block, &proof);
    let witness = witness_data(block, 0);
    save_witness(chain, block, &witness);
    let part_length = |data: &SpiceData| {
        reed_solomon_part_length(borsh::object_length(data).unwrap(), DATA_PARTS) as u64
    };
    [(receipt_id(block, 0, 1), part_length(&proof)), (witness_id(block, 0), part_length(&witness))]
}

/// Serves `requested` of `id` to `requester` from the first producer; the number of parts served.
fn serve(
    server: &mut SpiceDataServer,
    requester: &Requester,
    id: &CodedId,
    requested: &BTreeSet<u64>,
) -> usize {
    served_parts(server.requested_parts(
        &producers()[0],
        requester,
        &requested_item(id, requested.clone()),
        test_now(),
    ))
}

/// A two-shard chain of five-block epochs validated by `test-producer-0` and `test-producer-1`,
/// with only its genesis block.
fn chain_with_short_epochs() -> Chain {
    let genesis = TestGenesisBuilder::new()
        .shard_layout(ShardLayout::multi_shard(2, 0))
        .epoch_length(5)
        // Leaves the total supply unchanged at epoch boundaries, which test blocks don't account
        // for.
        .max_inflation_rate(Rational32::from_integer(0))
        .validators_spec(ValidatorsSpec::desired_roles(
            &["test-producer-0", "test-producer-1"],
            &[],
        ))
        .build();
    let epoch_config_store = TestEpochConfigBuilder::build_store_from_genesis(&genesis);
    get_chain_with_genesis_and_epoch_config_store(
        Clock::real(),
        genesis,
        epoch_config_store,
        MIN_GC_NUM_EPOCHS_TO_KEEP,
    )
}

fn all_ordinals() -> BTreeSet<u64> {
    (0..TOTAL_PARTS as u64).collect()
}

fn served_parts(outcome: Result<ServeOutcome, ServeError>) -> usize {
    match outcome {
        Ok(ServeOutcome::Served(ServedData::Coded { parts, .. })) => parts.len(),
        other => panic!("expected parts, got {other:?}"),
    }
}

#[spice_only_test]
fn a_producer_serves_the_requested_parts_of_its_stored_proof_under_the_pushed_commitment() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let data = receipt_data(0, 1);
    save_proof(&chain, &blocks[0], &data);
    let mut server = test_server(&chain);
    let me = &producers()[0];

    let pushed = server.build_push(me, &id, &data).unwrap();
    // One data part and one parity part.
    let requested = [1, DATA_PARTS as u64];
    let served = server
        .requested_parts(me, &unverified(), &requested_item(&id, ordinals(&requested)), test_now())
        .unwrap();

    let (commitment, parts) = encode_to_wire(&encoder(), &data);
    assert_eq!(pushed.commitment, commitment);
    assert_matches!(
        served,
        ServeOutcome::Served(ServedData::Coded { commitment: served_commitment, parts: served_parts, .. })
            if served_commitment == commitment
                && served_parts == parts_with_ordinals(&parts, &requested)
    );
}

#[spice_only_test]
fn data_over_its_kinds_cap_is_neither_pushed_nor_served() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let item = MerklePathItem { hash: CryptoHash::default(), direction: Direction::Left };
    let item_length = borsh::object_length(&item).unwrap() as u64;
    let items = receipt_proof::MAX_ENCODED_LENGTH / item_length + 1;
    let data = receipt_data_with_proof(0, 1, vec![item; items as usize]);
    save_proof(&chain, &blocks[0], &data);
    let mut server = test_server(&chain);
    let me = &producers()[0];

    let pushed = server.build_push(me, &id, &data);
    let served =
        server.requested_parts(me, &unverified(), &requested_item(&id, ordinals(&[0])), test_now());

    assert_matches!(pushed.err(), Some(PushError::DataTooLarge(_)));
    assert_matches!(served, Err(ServeError::DataTooLarge(_)));
}

#[spice_only_test]
fn a_push_carries_only_the_pushing_producers_own_part() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let data = receipt_data(0, 1);
    let mut server = test_server(&chain);

    let pushed = server.build_push(&producers()[2], &id, &data).unwrap();

    let (_, parts) = encode_to_wire(&encoder(), &data);
    assert_eq!(pushed.part, parts[2]);
}

#[spice_only_test]
fn a_push_never_goes_to_a_producer() {
    // For this test we need a node that is a chunk producer of both shard 0 (so it produces the
    // proof) and shard 1 (so it is a recipient), because we want to test that a push skips it.
    // `get_chain_with_num_shards` has a single validator, so `me` is that node.
    let mut chain = get_chain_with_num_shards(Clock::real(), 2);
    let genesis_block = chain.genesis_block();
    let block = process_block_at(&mut chain, &genesis_block, 1);
    let id = receipt_id(&block, 0, 1);
    let me = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), ShardId::new(0))
        .unwrap()
        .remove(0);
    let server = test_server(&chain);
    let policies =
        ServePolicies::new(chain.chain_store.store().chain_store(), chain.epoch_manager.clone());
    assert!(policies.recipients(&id).unwrap().contains(&me));

    let recipients = server.push_recipients(&id).unwrap();

    assert!(!recipients.contains(&me));
}

#[spice_only_test]
fn a_proof_below_the_final_execution_head_is_still_served() {
    let (chain, blocks) = chain_with_blocks(2);
    let id = receipt_id(&blocks[0], 0, 1);
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));
    set_final_execution_head(&chain.chain_store.store(), &blocks[1]);
    let mut server = test_server(&chain);

    let served = server
        .requested_parts(
            &producers()[0],
            &unverified(),
            &requested_item(&id, ordinals(&[0])),
            test_now(),
        )
        .unwrap();

    assert_matches!(served, ServeOutcome::Served(ServedData::Coded { .. }));
}

#[spice_only_test]
fn a_request_to_a_node_that_is_not_a_producer_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));
    let mut server = test_server(&chain);

    let served = server.requested_parts(
        &account("outsider.near"),
        &unverified(),
        &requested_item(&id, ordinals(&[0])),
        test_now(),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::NotAProducer)));
}

#[spice_only_test]
fn a_proof_not_in_the_store_serves_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let mut server = test_server(&chain);

    let served = server
        .requested_parts(
            &producers()[0],
            &unverified(),
            &requested_item(&id, ordinals(&[0])),
            test_now(),
        )
        .unwrap();

    assert_matches!(served, ServeOutcome::NotStored);
}

#[spice_only_test]
fn an_ordinal_outside_the_producer_set_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));
    let mut server = test_server(&chain);

    let served = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&id, ordinals(&[0, TOTAL_PARTS as u64])),
        test_now(),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::OrdinalOutsideProducerSet)));
}

#[spice_only_test]
fn a_shard_outside_the_layout_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    let bad_shard_id = 7;

    let unknown_from = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&receipt_id(&blocks[0], bad_shard_id, 1), ordinals(&[0])),
        test_now(),
    );
    let unknown_to = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&receipt_id(&blocks[0], 0, bad_shard_id), ordinals(&[0])),
        test_now(),
    );

    assert_matches!(unknown_from, Err(ServeError::Requester(RequesterFault::UnknownShard)));
    assert_matches!(unknown_to, Err(ServeError::Requester(RequesterFault::UnknownShard)));
}

#[spice_only_test]
fn a_witness_shard_outside_the_layout_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);

    let served = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&witness_id(&blocks[0], 7), ordinals(&[0])),
        test_now(),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::UnknownShard)));
}

#[spice_only_test]
fn a_producer_serves_the_requested_parts_of_its_stored_witness_under_the_pushed_commitment() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = witness_id(&blocks[0], 0);
    let data = witness_data(&blocks[0], 0);
    save_witness(&chain, &blocks[0], &data);
    let mut server = test_server(&chain);
    let me = &producers()[0];

    let pushed = server.build_push(me, &id, &data).unwrap();
    let requested = [1, DATA_PARTS as u64];
    let served = server
        .requested_parts(me, &unverified(), &requested_item(&id, ordinals(&requested)), test_now())
        .unwrap();

    let (commitment, parts) = encode_to_wire(&encoder(), &data);
    assert_eq!(pushed.commitment, commitment);
    assert_eq!(pushed.part, parts[0]);
    assert_matches!(
        served,
        ServeOutcome::Served(ServedData::Coded { commitment: served_commitment, parts: served_parts, .. })
            if served_commitment == commitment
                && served_parts == parts_with_ordinals(&parts, &requested)
    );
}

#[spice_only_test]
fn a_witness_push_goes_to_the_chunks_validators_that_do_not_produce_it() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = witness_id(&blocks[0], 0);
    let server = test_server(&chain);
    let validators: HashSet<AccountId> = chain
        .epoch_manager
        .get_chunk_validator_assignments(blocks[0].header().epoch_id(), ShardId::new(0), 1)
        .unwrap()
        .ordered_chunk_validators()
        .into_iter()
        .collect();
    let expected: HashSet<AccountId> =
        validators.iter().filter(|account| !producers().contains(account)).cloned().collect();
    assert!(!expected.is_empty(), "the push needs a recipient that is not a producer");
    assert!(validators.len() > expected.len(), "a producer must validate the chunk too");

    let recipients = server.push_recipients(&id).unwrap();

    assert_eq!(recipients, expected);
}

#[spice_only_test]
fn a_push_goes_to_its_push_recipients() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = witness_id(&blocks[0], 0);
    let mut server = test_server(&chain);
    let recipients = server.push_recipients(&id).unwrap();
    assert!(!recipients.is_empty());

    let pushed = server.build_push(&producers()[0], &id, &witness_data(&blocks[0], 0)).unwrap();

    assert_eq!(pushed.recipients, recipients);
}

#[spice_only_test]
fn a_witness_not_in_the_store_serves_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);

    let served = server
        .requested_parts(
            &producers()[0],
            &unverified(),
            &requested_item(&witness_id(&blocks[0], 0), ordinals(&[0])),
            test_now(),
        )
        .unwrap();

    assert_matches!(served, ServeOutcome::NotStored);
}

#[spice_only_test]
fn a_proof_from_an_epochs_first_block_is_served_through_the_next_epoch_until_gc_collects_it() {
    let mut chain = chain_with_short_epochs();
    let genesis_block = chain.genesis_block();
    let mut block = produce_spice_block_certifying_parent(&mut chain, &genesis_block);
    // Far enough from genesis that GC collects blocks while the proof is still served.
    let mut epochs_entered = 0;
    while epochs_entered < MIN_GC_NUM_EPOCHS_TO_KEEP {
        let next_block = produce_spice_block_certifying_parent(&mut chain, &block);
        if next_block.header().epoch_id() != block.header().epoch_id() {
            epochs_entered += 1;
        }
        block = next_block;
    }
    // No state sync or catch-up into an epoch applies from before the epoch's first block.
    let proof_block = block.clone();
    let prev_epoch_start =
        chain.epoch_manager.get_epoch_start_height(proof_block.header().prev_hash()).unwrap();
    let id = receipt_id(&proof_block, 0, 1);
    save_proof(&chain, &proof_block, &receipt_data(0, 1));
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(proof_block.header().epoch_id(), ShardId::new(0))
        .unwrap()
        .swap_remove(0);
    let mut server = test_server(&chain);
    let gc_config = GCConfig { gc_blocks_limit: 100, ..GCConfig::default() };

    // Served while the head is in the next epoch, as far as a node syncing into the proof's
    // epoch lags the producer.
    let next_epoch_id = loop {
        block = produce_spice_block_certifying_parent(&mut chain, &block);
        if block.header().epoch_id() != proof_block.header().epoch_id() {
            break *block.header().epoch_id();
        }
    };
    while block.header().epoch_id() == &next_epoch_id {
        set_final_execution_head(&chain.chain_store.store(), &block);
        chain.clear_data(&gc_config).unwrap();
        assert_eq!(chain.chain_store.tail(), prev_epoch_start - 1, "gc lags the head");
        let served = server.requested_parts(
            &producer,
            &unverified(),
            &requested_item(&id, ordinals(&[0])),
            test_now(),
        );
        assert_matches!(
            served,
            Ok(ServeOutcome::Served(ServedData::Coded { .. })),
            "not served with head at {}",
            block.header().height()
        );
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }

    let max_height =
        proof_block.header().height() + (MIN_GC_NUM_EPOCHS_TO_KEEP + 1) * chain.epoch_length;
    while chain.chain_store.receipt_proof_exists(
        proof_block.hash(),
        ShardId::new(1),
        ShardId::new(0),
    ) {
        assert!(block.header().height() < max_height, "gc never collected the proof");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
        set_final_execution_head(&chain.chain_store.store(), &block);
        chain.clear_data(&gc_config).unwrap();
    }
    let served = server.requested_parts(
        &producer,
        &unverified(),
        &requested_item(&id, ordinals(&[0])),
        test_now(),
    );
    assert_matches!(served, Ok(ServeOutcome::NotStored) | Err(ServeError::Chain(_)));
}

#[spice_only_test]
fn a_validators_serve_cap_counts_only_its_first_two_full_answers() {
    let (chain, blocks) = chain_with_blocks(1);
    let height = blocks[0].header().height();
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    for (id, part_length) in stored_items(&chain, &blocks[0]) {
        let full_answer = TOTAL_PARTS as u64 * part_length;

        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(server.served_bytes().served(height, &id, &validator()), Some(full_answer));
        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(server.served_bytes().served(height, &id, &validator()), Some(2 * full_answer));
        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(server.served_bytes().served(height, &id, &validator()), Some(2 * full_answer));
    }
}

/// Produces blocks certifying their parents on top of `block` until the lowest uncertified height
/// is above `height`; the last block.
fn certify_past(chain: &mut Chain, block: &Arc<Block>, height: BlockHeight) -> Arc<Block> {
    let mut block = block.clone();
    while certification::lowest_uncertified_height(&chain.chain_store).unwrap() <= height {
        assert!(block.header().height() < height + 10, "never certified");
        block = produce_spice_block_certifying_parent(chain, &block);
    }
    block
}

/// A two-shard chain with one processed block, in an epoch long enough for every block the tests
/// certify on top of it.
fn chain_with_one_long_epoch_block() -> (Chain, Arc<Block>) {
    let (chain, blocks) = build_chain(2, 1, 100, &[]);
    (chain, blocks[0].clone())
}

#[spice_only_test]
fn a_record_is_dropped_once_its_block_falls_below_the_lowest_priority_height() {
    let (mut chain, old) = chain_with_one_long_epoch_block();
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    let [(old_id, _), _] = stored_items(&chain, &old);
    serve(&mut server, &requester, &old_id, &all_ordinals());
    assert!(server.served_bytes().served(old.header().height(), &old_id, &validator()).is_some());

    let block =
        certify_past(&mut chain, &old, old.header().height() + PRIORITY_HEIGHTS_BELOW_CUTOFF);
    let [(new_id, _), _] = stored_items(&chain, &block);
    serve(&mut server, &requester, &new_id, &all_ordinals());

    assert_eq!(server.served_bytes().served(old.header().height(), &old_id, &validator()), None);
    assert!(server.served_bytes().served(block.header().height(), &new_id, &validator()).is_some());
}

#[spice_only_test]
fn a_validators_repeats_of_a_receipt_proof_within_priority_heights_of_the_cutoff_are_capped() {
    let (mut chain, old) = chain_with_one_long_epoch_block();
    let height = old.header().height();
    let [(id, part_length), _] = stored_items(&chain, &old);
    certify_past(&mut chain, &old, height);
    let lowest_uncertified = certification::lowest_uncertified_height(&chain.chain_store).unwrap();
    assert!(lowest_uncertified <= height + PRIORITY_HEIGHTS_BELOW_CUTOFF);
    // The demoted budget admits one answer, the unverified one none, and neither refills.
    let budget = |burst_bytes| BudgetConfig { bytes_per_second: 0, burst_bytes };
    let mut server =
        test_server_with(&chain, ServeConfig { unverified: budget(0), demoted: budget(1) });
    let requester = Requester::Verified(validator());
    let full_answer = TOTAL_PARTS as u64 * part_length;
    let now = test_now();

    for _ in 0..3 {
        let served = serve_all_at(&mut server, &requester, &id, now);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    }
    let fourth = serve_all_at(&mut server, &requester, &id, now);

    assert_eq!(server.served_bytes().served(height, &id, &validator()), Some(2 * full_answer));
    // Uncapped, the fourth answer would be served on `Priority` too.
    assert_matches!(fourth, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn the_lane_follows_the_final_head_as_it_moves() {
    let (mut chain, old) = chain_with_one_long_epoch_block();
    let height = old.header().height();
    let [(id, _), _] = stored_items(&chain, &old);
    // Each budget admits one answer and does not refill.
    let budget = BudgetConfig { bytes_per_second: 0, burst_bytes: 1 };
    let mut server =
        test_server_with(&chain, ServeConfig { unverified: budget.clone(), demoted: budget });
    let requester = Requester::Verified(validator());
    let now = test_now();
    let before = serve_all_at(&mut server, &requester, &id, now);
    assert_matches!(before, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_eq!(server.served_bytes().len(), 1, "served on `Priority` before the final head moves");

    certify_past(&mut chain, &old, height + PRIORITY_HEIGHTS_BELOW_CUTOFF);
    let after = serve_all_at(&mut server, &requester, &id, now);
    let unverified = serve_all_at(&mut server, &unverified(), &id, now);
    let after_again = serve_all_at(&mut server, &requester, &id, now);

    assert_matches!(after, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    // The validator's answer left the unverified budget untouched.
    assert_matches!(unverified, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    // A `Priority` answer as of the old final head would leave the validator within its cap.
    assert_matches!(after_again, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn a_validators_pull_of_a_receipt_proof_more_than_priority_heights_below_the_cutoff_draws_on_the_demoted_budget()
 {
    let (mut chain, old) = chain_with_one_long_epoch_block();
    let height = old.header().height();
    let [(id, _), _] = stored_items(&chain, &old);
    certify_past(&mut chain, &old, height + PRIORITY_HEIGHTS_BELOW_CUTOFF);
    // Each budget admits one answer and does not refill.
    let budget = BudgetConfig { bytes_per_second: 0, burst_bytes: 1 };
    let mut server =
        test_server_with(&chain, ServeConfig { unverified: budget.clone(), demoted: budget });
    let requester = Requester::Verified(validator());
    let now = test_now();

    let validators = serve_all_at(&mut server, &requester, &id, now);
    let unverified = serve_all_at(&mut server, &unverified(), &id, now);
    let validators_again = serve_all_at(&mut server, &requester, &id, now);

    assert_matches!(validators, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    // The validator's answer left the unverified budget untouched.
    assert_matches!(unverified, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    // A `Priority` answer would leave the validator within its cap.
    assert_matches!(validators_again, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_bytes().len(), 0);
}

#[spice_only_test]
fn a_request_that_would_cross_the_cap_is_served_and_leaves_the_cap_unchanged() {
    let (chain, blocks) = chain_with_blocks(1);
    let height = blocks[0].header().height();
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    for (id, part_length) in stored_items(&chain, &blocks[0]) {
        // Nine of the cap's ten parts.
        serve(&mut server, &requester, &id, &ordinals(&[0, 1, 2, 3, 4]));
        serve(&mut server, &requester, &id, &ordinals(&[0, 1, 2, 3]));

        assert_eq!(serve(&mut server, &requester, &id, &ordinals(&[0, 1])), 2);
        assert_eq!(server.served_bytes().served(height, &id, &validator()), Some(9 * part_length));
        assert_eq!(serve(&mut server, &requester, &id, &ordinals(&[0])), 1);
        assert_eq!(server.served_bytes().served(height, &id, &validator()), Some(10 * part_length));
    }
}

#[spice_only_test]
fn a_faulty_request_over_a_full_cap_is_still_a_fault() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    for (id, _) in stored_items(&chain, &blocks[0]) {
        for _ in 0..3 {
            serve(&mut server, &requester, &id, &all_ordinals());
        }

        let served = server.requested_parts(
            &producers()[0],
            &requester,
            &requested_item(&id, ordinals(&[TOTAL_PARTS as u64])),
            test_now(),
        );

        assert_matches!(
            served,
            Err(ServeError::Requester(RequesterFault::OrdinalOutsideProducerSet))
        );
    }
}

#[spice_only_test]
fn unverified_requests_are_served_and_leave_no_record() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    for (id, _) in stored_items(&chain, &blocks[0]) {
        for _ in 0..3 {
            assert_eq!(serve(&mut server, &unverified(), &id, &all_ordinals()), TOTAL_PARTS);
        }
    }

    assert_eq!(server.served_bytes().len(), 0);
}

#[spice_only_test]
fn an_over_cap_request_for_an_item_no_longer_stored_charges_no_budget() {
    let (chain, blocks) = chain_with_blocks(1);
    // The demoted budget admits one answer, the unverified one none, and neither refills.
    let budget = |burst_bytes| BudgetConfig { bytes_per_second: 0, burst_bytes };
    let mut server =
        test_server_with(&chain, ServeConfig { unverified: budget(0), demoted: budget(1) });
    let requester = Requester::Verified(validator());
    let [(proof, _), (witness, _)] = stored_items(&chain, &blocks[0]);
    let now = test_now();
    for id in [&witness, &proof, &witness, &proof] {
        let served = serve_all_at(&mut server, &requester, id, now);
        assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    }
    let mut store_update = chain.chain_store.store().store_update();
    store_update.delete(DBCol::witnesses(), &get_witnesses_key(blocks[0].hash(), ShardId::new(0)));
    store_update.commit();

    let not_stored = serve_all_at(&mut server, &requester, &witness, now);
    let stored = serve_all_at(&mut server, &requester, &proof, now);

    assert_matches!(not_stored, Ok(ServeOutcome::NotStored));
    // Both requests are over the cap; the first left the demoted budget's one answer unspent.
    assert_matches!(stored, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
}

/// Serves every ordinal of `id` to `requester` from the first producer at `now`.
fn serve_all_at(
    server: &mut SpiceDataServer,
    requester: &Requester,
    id: &CodedId,
    now: Instant,
) -> Result<ServeOutcome, ServeError> {
    server.requested_parts(&producers()[0], requester, &requested_item(id, all_ordinals()), now)
}

#[spice_only_test]
fn an_unverified_requesters_service_stops_at_the_background_budget_while_a_validators_within_its_cap_is_unaffected()
 {
    let (chain, blocks) = chain_with_blocks(1);
    let [(id, part_length), _] = stored_items(&chain, &blocks[0]);
    let full_answer = TOTAL_PARTS as u64 * part_length;
    let mut server = server_with_background_budget(&chain, 0, full_answer);
    let now = test_now();

    let first = serve_all_at(&mut server, &unverified(), &id, now);
    let second = serve_all_at(&mut server, &unverified(), &id, now);
    let validators = serve_all_at(&mut server, &Requester::Verified(validator()), &id, now);

    assert_matches!(first, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(second, Ok(ServeOutcome::Refused));
    assert_matches!(validators, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
}

#[spice_only_test]
fn a_validator_over_its_serve_cap_draws_on_the_demoted_budget_then_on_the_unverified_one() {
    let (chain, blocks) = chain_with_blocks(1);
    let [(id, part_length), _] = stored_items(&chain, &blocks[0]);
    let full_answer = TOTAL_PARTS as u64 * part_length;
    let mut server = server_with_background_budget(&chain, 0, full_answer);
    let requester = Requester::Verified(validator());
    let now = test_now();
    // Two full answers fill the serve cap without touching the budgets.
    for _ in 0..2 {
        assert_matches!(
            serve_all_at(&mut server, &requester, &id, now),
            Ok(ServeOutcome::Served(ServedData::Coded { .. }))
        );
    }

    let over_cap = serve_all_at(&mut server, &requester, &id, now);
    let fallback = serve_all_at(&mut server, &requester, &id, now);
    let spent = serve_all_at(&mut server, &requester, &id, now);
    let unverified = serve_all_at(&mut server, &unverified(), &id, now);

    assert_matches!(over_cap, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(fallback, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(spent, Ok(ServeOutcome::Refused));
    // The fallback answer was charged to the unverified budget.
    assert_matches!(unverified, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn an_admitted_background_request_for_an_item_not_stored_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let [(id, _), _] = stored_items(&chain, &blocks[0]);
    let mut server = server_with_background_budget(&chain, 0, 1);
    let not_stored = receipt_id(&blocks[0], 0, 0);
    let now = test_now();

    let missing = serve_all_at(&mut server, &unverified(), &not_stored, now);
    let stored = serve_all_at(&mut server, &unverified(), &id, now);

    assert_matches!(missing, Ok(ServeOutcome::NotStored));
    assert_matches!(stored, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
}

#[spice_only_test]
fn a_served_witness_carries_the_contract_code_its_chunk_accessed() {
    let (chain, blocks) = chain_with_blocks(1);
    let [_, (id, _)] = stored_items(&chain, &blocks[0]);
    let CodedId::Witness(chunk) = &id else { panic!("not a witness") };
    store_code(&chain, chunk, &[b"accessed code"], &[]);
    let mut server = test_server(&chain);

    for requester in [Requester::Verified(validator()), unverified()] {
        let served = serve_all_at(&mut server, &requester, &id, test_now());
        assert_matches!(
            served,
            Ok(ServeOutcome::Served(ServedData::Coded {
                item: ServedCodedItem::Witness { chunk: served_chunk, accesses },
                ..
            })) if served_chunk == *chunk
                && accesses == HashSet::from([CodeHash(hash(b"accessed code"))]),
            "{requester:?}"
        );
    }
}

#[spice_only_test]
fn a_witness_whose_contract_accesses_were_collected_is_not_stored_and_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let [(proof, _), (witness, _)] = stored_items(&chain, &blocks[0]);
    let CodedId::Witness(chunk) = &witness else { panic!("not a witness") };
    let mut update = chain.chain_store.store().store_update();
    update.delete(
        DBCol::contract_accesses(),
        &get_contract_accesses_key(&chunk.block_hash, chunk.shard_id),
    );
    update.commit();
    let mut server = server_with_background_budget(&chain, 0, 1);
    let now = test_now();

    let verified = serve_all_at(&mut server, &Requester::Verified(validator()), &witness, now);
    let unverified_witness = serve_all_at(&mut server, &unverified(), &witness, now);
    let unverified_proof = serve_all_at(&mut server, &unverified(), &proof, now);

    assert_matches!(verified, Ok(ServeOutcome::NotStored));
    assert_matches!(unverified_witness, Ok(ServeOutcome::NotStored));
    assert_eq!(server.served_bytes().len(), 0);
    // The one byte of the unverified budget is still there.
    assert_matches!(unverified_proof, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
}

#[spice_only_test]
fn a_verified_requester_that_validates_neither_the_items_epoch_nor_the_next_draws_on_the_unverified_budget()
 {
    let (chain, blocks) = chain_with_blocks(1);
    let [(id, part_length), _] = stored_items(&chain, &blocks[0]);
    let full_answer = TOTAL_PARTS as u64 * part_length;
    let mut server = server_with_background_budget(&chain, 0, full_answer);
    let former_validator = Requester::Verified(account("former-validator.near"));
    let now = test_now();

    let first = serve_all_at(&mut server, &former_validator, &id, now);
    let second = serve_all_at(&mut server, &former_validator, &id, now);
    let unverified = serve_all_at(&mut server, &unverified(), &id, now);

    assert_matches!(first, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(second, Ok(ServeOutcome::Refused));
    // The answer was charged to the unverified budget.
    assert_matches!(unverified, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_bytes().len(), 0);
}

#[spice_only_test]
fn a_validator_of_an_epoch_outside_the_final_heads_epoch_window_draws_on_the_unverified_budget() {
    let mut chain = chain_with_short_epochs();
    let genesis_block = chain.genesis_block();
    let proof_block = produce_spice_block_certifying_parent(&mut chain, &genesis_block);
    let id = receipt_id(&proof_block, 0, 1);
    save_proof(&chain, &proof_block, &receipt_data(0, 1));
    let proof_epoch = *proof_block.header().epoch_id();
    let producers = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(&proof_epoch, ShardId::new(0))
        .unwrap();
    let requester = account("test-producer-1");
    let epoch_info = chain.epoch_manager.get_epoch_info(&proof_epoch).unwrap();
    assert!(epoch_info.account_is_validator(&requester));
    let mut block = proof_block.clone();
    loop {
        let final_epoch = chain.chain_store.final_head().unwrap().epoch_id;
        if final_epoch != proof_epoch && &final_epoch != proof_block.header().next_epoch_id() {
            break;
        }
        assert!(block.header().height() < 30, "the final head never left the window");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }
    let mut server = server_with_background_budget(&chain, 0, 1);
    let mut serve = |requester: &Requester| {
        server.requested_parts(
            &producers[0],
            requester,
            &requested_item(&id, ordinals(&[0])),
            test_now(),
        )
    };

    let first = serve(&Requester::Verified(requester.clone()));
    let second = serve(&Requester::Verified(requester));
    let unverified = serve(&unverified());

    assert_matches!(first, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(second, Ok(ServeOutcome::Refused));
    // The answer was charged to the unverified budget.
    assert_matches!(unverified, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_bytes().len(), 0);
}

#[spice_only_test]
fn a_validators_pull_from_the_epoch_after_the_final_heads_is_served_on_priority() {
    let mut chain = chain_with_short_epochs();
    let genesis_block = chain.genesis_block();
    let mut block = produce_spice_block_certifying_parent(&mut chain, &genesis_block);
    while chain.chain_store.final_head().unwrap().epoch_id == *block.header().epoch_id() {
        assert!(block.header().height() < 30, "the head never left the final head's epoch");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }
    let final_head = chain.chain_store.final_head().unwrap();
    assert_eq!(block.header().epoch_id(), &final_head.next_epoch_id);
    assert_ne!(block.header().next_epoch_id(), &final_head.epoch_id);
    let id = receipt_id(&block, 0, 1);
    save_proof(&chain, &block, &receipt_data(0, 1));
    let me = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), ShardId::new(0))
        .unwrap()
        .swap_remove(0);
    let requester = account("test-producer-1");
    let epoch_info = chain.epoch_manager.get_epoch_info(block.header().epoch_id()).unwrap();
    assert!(epoch_info.account_is_validator(&requester));
    let mut server = server_with_background_budget(&chain, 0, 0);

    let served = server.requested_parts(
        &me,
        &Requester::Verified(requester.clone()),
        &requested_item(&id, ordinals(&[0])),
        test_now(),
    );

    assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert!(server.served_bytes().served(block.header().height(), &id, &requester).is_some());
}

#[spice_only_test]
fn a_validators_pull_from_the_epoch_before_the_final_heads_is_served_on_priority() {
    let mut chain = chain_with_short_epochs();
    let genesis_block = chain.genesis_block();
    let first_block = produce_spice_block_certifying_parent(&mut chain, &genesis_block);
    let mut block = first_block.clone();
    while chain.chain_store.final_head().unwrap().epoch_id == *first_block.header().epoch_id() {
        assert!(block.header().height() < 30, "the final head never left the first epoch");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }
    let final_head = chain.chain_store.final_head().unwrap();
    // The final head is the first block of its epoch, so its parent is the last of the one before.
    let final_header = chain.chain_store.get_block_header(&final_head.last_block_hash).unwrap();
    let item = chain.chain_store.get_block(final_header.prev_hash()).unwrap();
    assert_eq!(item.header().next_epoch_id(), &final_head.epoch_id);
    assert_ne!(item.header().epoch_id(), &final_head.epoch_id);
    assert_ne!(item.header().epoch_id(), &final_head.next_epoch_id);
    let id = receipt_id(&item, 0, 1);
    save_proof(&chain, &item, &receipt_data(0, 1));
    let me = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(item.header().epoch_id(), ShardId::new(0))
        .unwrap()
        .swap_remove(0);
    let requester = account("test-producer-1");
    let epoch_info = chain.epoch_manager.get_epoch_info(item.header().epoch_id()).unwrap();
    assert!(epoch_info.account_is_validator(&requester));
    let mut server = server_with_background_budget(&chain, 0, 0);

    let served = server.requested_parts(
        &me,
        &Requester::Verified(requester.clone()),
        &requested_item(&id, ordinals(&[0])),
        test_now(),
    );

    assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert!(server.served_bytes().served(item.header().height(), &id, &requester).is_some());
}

#[spice_only_test]
fn a_validator_joining_in_the_epoch_after_the_items_is_served_on_priority() {
    let (chain, blocks) = chain_with_blocks(1);
    let requester = validator();
    let without_requester = EpochId(hash(b"without the requester"));
    store_epoch(&chain, &without_requester, |info| {
        info.validator_to_index.remove(&requester);
    });
    let with_requester = EpochId(hash(b"with the requester"));
    store_epoch(&chain, &with_requester, |_| {});
    let block = TestBlockBuilder::from_prev_block(
        Clock::real(),
        &blocks[0],
        Arc::new(create_test_signer(producers()[0].as_str())),
    )
    .height(2)
    .epoch_id(without_requester)
    .next_epoch_id(with_requester)
    .build();
    let mut final_head = Tip::clone(&chain.chain_store.final_head().unwrap());
    final_head.epoch_id = without_requester;
    final_head.next_epoch_id = with_requester;
    let mut store_update = chain.chain_store.store().store_update();
    store_update.chain_store_update().set_block_header_only(block.header());
    store_update.chain_store_update().set_final_head(&final_head);
    store_update.commit();
    let id = receipt_id(&block, 0, 1);
    save_proof(&chain, &block, &receipt_data(0, 1));
    let mut server = server_with_background_budget(&chain, 0, 0);

    let served = server.requested_parts(
        &producers()[0],
        &Requester::Verified(requester.clone()),
        &requested_item(&id, ordinals(&[0])),
        test_now(),
    );

    assert_matches!(served, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert!(server.served_bytes().served(2, &id, &requester).is_some());
}

#[spice_only_test]
fn a_request_refused_for_the_background_budget_reads_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = server_with_background_budget(&chain, 0, 0);
    let not_stored = receipt_id(&blocks[0], 0, 1);

    let served = serve_all_at(&mut server, &unverified(), &not_stored, test_now());

    assert_matches!(served, Ok(ServeOutcome::Refused));
}

#[spice_only_test]
fn one_background_answer_may_take_the_budget_into_debt_and_later_requests_wait_for_the_refill() {
    let (chain, blocks) = chain_with_blocks(1);
    let [_, (id, part_length)] = stored_items(&chain, &blocks[0]);
    let full_answer = TOTAL_PARTS as u64 * part_length;
    let mut server = server_with_background_budget(&chain, 1000, 1);
    let clock = FakeClock::default();

    let first = serve_all_at(&mut server, &unverified(), &id, clock.now());
    // The answer took the one byte left and `full_answer - 1` more; that much refill only gets
    // the balance back to zero.
    clock.advance(Duration::milliseconds((full_answer - 1) as i64));
    let at_zero = serve_all_at(&mut server, &unverified(), &id, clock.now());
    clock.advance(Duration::milliseconds(1));
    let refilled = serve_all_at(&mut server, &unverified(), &id, clock.now());

    assert_matches!(first, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(at_zero, Ok(ServeOutcome::Refused));
    assert_matches!(refilled, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
}

#[spice_only_test]
fn a_validator_over_its_serve_cap_is_served_while_unverified_requests_have_spent_their_budget() {
    let (chain, blocks) = chain_with_blocks(1);
    let [(id, part_length), _] = stored_items(&chain, &blocks[0]);
    let full_answer = TOTAL_PARTS as u64 * part_length;
    let mut server = server_with_background_budget(&chain, 0, full_answer);
    let requester = Requester::Verified(validator());
    let now = test_now();
    assert_matches!(
        serve_all_at(&mut server, &unverified(), &id, now),
        Ok(ServeOutcome::Served(ServedData::Coded { .. }))
    );
    assert_matches!(serve_all_at(&mut server, &unverified(), &id, now), Ok(ServeOutcome::Refused));
    // Two full answers fill the serve cap.
    for _ in 0..2 {
        assert_matches!(
            serve_all_at(&mut server, &requester, &id, now),
            Ok(ServeOutcome::Served(ServedData::Coded { .. }))
        );
    }

    let over_cap = serve_all_at(&mut server, &requester, &id, now);

    assert_matches!(over_cap, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
}

#[spice_only_test]
fn a_background_answer_of_one_part_is_charged_the_items_encoded_length() {
    let (chain, blocks) = chain_with_blocks(1);
    let [_, (id, part_length)] = stored_items(&chain, &blocks[0]);
    let encoded_length = assert_matches!(
        serve_all_at(&mut test_server(&chain), &unverified(), &id, test_now()),
        Ok(ServeOutcome::Served(ServedData::Coded { commitment, .. })) => commitment.encoded_length
    );
    assert!(encoded_length > part_length);
    let mut server = server_with_background_budget(&chain, 0, encoded_length);
    let one_part = requested_item(&id, BTreeSet::from([0]));
    let now = test_now();

    let first = server.requested_parts(&producers()[0], &unverified(), &one_part, now);
    let second = server.requested_parts(&producers()[0], &unverified(), &one_part, now);

    assert_matches!(first, Ok(ServeOutcome::Served(ServedData::Coded { .. })));
    assert_matches!(second, Ok(ServeOutcome::Refused));
}
