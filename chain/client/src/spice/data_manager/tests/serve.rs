use super::*;
use crate::spice::data_manager::policy::witness;
use near_chain::test_utils::{
    get_chain_with_genesis_and_epoch_config_store, get_chain_with_num_shards,
    produce_spice_block_certifying_parent,
};
use near_chain_configs::test_genesis::{
    TestEpochConfigBuilder, TestGenesisBuilder, ValidatorsSpec,
};
use near_chain_configs::{GCConfig, MIN_GC_NUM_EPOCHS_TO_KEEP};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::utils::get_witnesses_key;
use near_store::DBCol;
use num_rational::Rational32;

fn unverified() -> Requester {
    Requester::Unverified(account("requester.near"))
}

fn validator() -> AccountId {
    account("validator.near")
}

/// A stored receipt proof and a stored witness at `block`, with the bytes of one of their parts.
fn stored_items(chain: &Chain, block: &Block) -> [(DataId, u64); 2] {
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
    id: &DataId,
    requested: &BTreeSet<u64>,
) -> usize {
    served_parts(server.requested_parts(
        &producers()[0],
        requester,
        &requested_item(id, requested.clone()),
    ))
}

fn all_ordinals() -> BTreeSet<u64> {
    (0..TOTAL_PARTS as u64).collect()
}

fn served_parts(outcome: Result<ServeOutcome, ServeError>) -> usize {
    match outcome {
        Ok(ServeOutcome::Served { parts, .. }) => parts.len(),
        other => panic!("expected parts, got {other:?}"),
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_producer_serves_the_requested_parts_of_its_stored_proof_under_the_pushed_commitment() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let data = receipt_data(0, 1);
    save_proof(&chain, &blocks[0], &data);
    let mut server = test_server(&chain);
    let me = &producers()[0];

    let pushed = server.build_push(me, coded(&id), &data).unwrap();
    // One data part and one parity part.
    let requested = [1, DATA_PARTS as u64];
    let served = server
        .requested_parts(me, &unverified(), &requested_item(&id, ordinals(&requested)))
        .unwrap();

    let (commitment, parts) = encode_to_wire(&encoder(), &data);
    assert_eq!(pushed.commitment, commitment);
    assert_matches!(
        served,
        ServeOutcome::Served { commitment: served_commitment, parts: served_parts }
            if served_commitment == commitment
                && served_parts == parts_with_ordinals(&parts, &requested)
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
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

    let pushed = server.build_push(me, coded(&id), &data);
    let served = server.requested_parts(me, &unverified(), &requested_item(&id, ordinals(&[0])));

    assert_matches!(pushed.err(), Some(PushError::DataTooLarge(_)));
    assert_matches!(served, Err(ServeError::DataTooLarge(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_push_carries_only_the_pushing_producers_own_part() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let data = receipt_data(0, 1);
    let mut server = test_server(&chain);

    let pushed = server.build_push(&producers()[2], coded(&id), &data).unwrap();

    let (_, parts) = encode_to_wire(&encoder(), &data);
    assert_eq!(pushed.part, parts[2]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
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
    let mut server = test_server(&chain);
    let policies =
        ServePolicies::new(chain.chain_store.store().chain_store(), chain.epoch_manager.clone());
    assert!(policies.recipients(coded(&id)).unwrap().contains(&me));

    let pushed = server.build_push(&me, coded(&id), &receipt_data(0, 1)).unwrap();

    assert!(!pushed.recipients.contains(&me));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_proof_below_the_final_execution_head_is_still_served() {
    let (chain, blocks) = chain_with_blocks(2);
    let id = receipt_id(&blocks[0], 0, 1);
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));
    set_final_execution_head(&chain.chain_store.store(), &blocks[1]);
    let mut server = test_server(&chain);

    let served = server
        .requested_parts(&producers()[0], &unverified(), &requested_item(&id, ordinals(&[0])))
        .unwrap();

    assert_matches!(served, ServeOutcome::Served { .. });
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_request_to_a_node_that_is_not_a_producer_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));
    let mut server = test_server(&chain);

    let served = server.requested_parts(
        &account("outsider.near"),
        &unverified(),
        &requested_item(&id, ordinals(&[0])),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::NotAProducer)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_proof_not_in_the_store_serves_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    let mut server = test_server(&chain);

    let served = server
        .requested_parts(&producers()[0], &unverified(), &requested_item(&id, ordinals(&[0])))
        .unwrap();

    assert_matches!(served, ServeOutcome::NotStored);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_ordinal_outside_the_producer_set_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = receipt_id(&blocks[0], 0, 1);
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));
    let mut server = test_server(&chain);

    let served = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&id, ordinals(&[0, TOTAL_PARTS as u64])),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::OrdinalOutsideProducerSet)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_shard_outside_the_layout_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    let bad_shard_id = 7;

    let unknown_from = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&receipt_id(&blocks[0], bad_shard_id, 1), ordinals(&[0])),
    );
    let unknown_to = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&receipt_id(&blocks[0], 0, bad_shard_id), ordinals(&[0])),
    );

    assert_matches!(unknown_from, Err(ServeError::Requester(RequesterFault::UnknownShard)));
    assert_matches!(unknown_to, Err(ServeError::Requester(RequesterFault::UnknownShard)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_witness_shard_outside_the_layout_is_refused() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);

    let served = server.requested_parts(
        &producers()[0],
        &unverified(),
        &requested_item(&witness_id(&blocks[0], 7), ordinals(&[0])),
    );

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::UnknownShard)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_producer_serves_the_requested_parts_of_its_stored_witness_under_the_pushed_commitment() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = witness_id(&blocks[0], 0);
    let data = witness_data(&blocks[0], 0);
    save_witness(&chain, &blocks[0], &data);
    let mut server = test_server(&chain);
    let me = &producers()[0];

    let pushed = server.build_push(me, coded(&id), &data).unwrap();
    let requested = [1, DATA_PARTS as u64];
    let served = server
        .requested_parts(me, &unverified(), &requested_item(&id, ordinals(&requested)))
        .unwrap();

    let (commitment, parts) = encode_to_wire(&encoder(), &data);
    assert_eq!(pushed.commitment, commitment);
    assert_eq!(pushed.part, parts[0]);
    assert_matches!(
        served,
        ServeOutcome::Served { commitment: served_commitment, parts: served_parts }
            if served_commitment == commitment
                && served_parts == parts_with_ordinals(&parts, &requested)
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_witness_push_goes_to_the_chunks_validators_that_do_not_produce_it() {
    let (chain, blocks) = chain_with_blocks(1);
    let id = witness_id(&blocks[0], 0);
    let mut server = test_server(&chain);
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

    let pushed =
        server.build_push(&producers()[0], coded(&id), &witness_data(&blocks[0], 0)).unwrap();

    assert_eq!(pushed.recipients, expected);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_witness_not_in_the_store_serves_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);

    let served = server
        .requested_parts(
            &producers()[0],
            &unverified(),
            &requested_item(&witness_id(&blocks[0], 0), ordinals(&[0])),
        )
        .unwrap();

    assert_matches!(served, ServeOutcome::NotStored);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_proof_from_an_epochs_first_block_is_served_through_the_next_epoch_until_gc_collects_it() {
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
    let mut chain = get_chain_with_genesis_and_epoch_config_store(
        Clock::real(),
        genesis,
        epoch_config_store,
        MIN_GC_NUM_EPOCHS_TO_KEEP,
    );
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
        let served =
            server.requested_parts(&producer, &unverified(), &requested_item(&id, ordinals(&[0])));
        assert_matches!(
            served,
            Ok(ServeOutcome::Served { .. }),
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
    let served =
        server.requested_parts(&producer, &unverified(), &requested_item(&id, ordinals(&[0])));
    assert_matches!(served, Ok(ServeOutcome::NotStored) | Err(ServeError::Chain(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_validators_first_two_full_answers_are_charged_and_later_ones_are_served_uncharged() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    for (id, part_length) in stored_items(&chain, &blocks[0]) {
        let full_answer = TOTAL_PARTS as u64 * part_length;

        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(server.served_bytes().served(&served_id(&id), &validator()), Some(full_answer));
        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(
            server.served_bytes().served(&served_id(&id), &validator()),
            Some(2 * full_answer)
        );
        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        assert_eq!(
            server.served_bytes().served(&served_id(&id), &validator()),
            Some(2 * full_answer)
        );
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_record_is_dropped_once_its_block_is_certified() {
    let (mut chain, blocks) = chain_with_blocks(1);
    let old = &blocks[0];
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    let [(old_id, _), _] = stored_items(&chain, old);
    serve(&mut server, &requester, &old_id, &all_ordinals());
    assert!(server.served_bytes().served(&served_id(&old_id), &validator()).is_some());

    let mut block = old.clone();
    while witness::lowest_needed_height(&chain.chain_store).unwrap() <= old.header().height() {
        assert!(block.header().height() < old.header().height() + 10, "never certified");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }
    let [(new_id, _), _] = stored_items(&chain, &block);
    serve(&mut server, &requester, &new_id, &all_ordinals());

    assert_eq!(server.served_bytes().served(&served_id(&old_id), &validator()), None);
    assert!(server.served_bytes().served(&served_id(&new_id), &validator()).is_some());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_verified_request_for_a_certified_item_is_served_uncharged() {
    let (mut chain, blocks) = chain_with_blocks(1);
    let old = &blocks[0];
    let mut block = old.clone();
    while witness::lowest_needed_height(&chain.chain_store).unwrap() <= old.header().height() {
        assert!(block.header().height() < old.header().height() + 10, "never certified");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());

    for (id, _) in stored_items(&chain, old) {
        for _ in 0..3 {
            assert_eq!(serve(&mut server, &requester, &id, &all_ordinals()), TOTAL_PARTS);
        }
    }

    assert_eq!(server.served_bytes().len(), 0);
    assert_eq!(server.over_cap_requested_bytes(), 0);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_request_that_would_cross_the_cap_is_served_and_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    for (id, part_length) in stored_items(&chain, &blocks[0]) {
        // Nine of the cap's ten parts.
        serve(&mut server, &requester, &id, &ordinals(&[0, 1, 2, 3, 4]));
        serve(&mut server, &requester, &id, &ordinals(&[0, 1, 2, 3]));

        assert_eq!(serve(&mut server, &requester, &id, &ordinals(&[0, 1])), 2);
        assert_eq!(
            server.served_bytes().served(&served_id(&id), &validator()),
            Some(9 * part_length)
        );
        assert_eq!(serve(&mut server, &requester, &id, &ordinals(&[0])), 1);
        assert_eq!(
            server.served_bytes().served(&served_id(&id), &validator()),
            Some(10 * part_length)
        );
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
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
        );

        assert_matches!(
            served,
            Err(ServeError::Requester(RequesterFault::OrdinalOutsideProducerSet))
        );
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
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

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_request_over_the_cap_is_counted_even_when_the_item_is_no_longer_stored() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    let [_, (id, part_length)] = stored_items(&chain, &blocks[0]);
    let full_cap = 2 * TOTAL_PARTS as u64 * part_length;
    for _ in 0..2 {
        serve(&mut server, &requester, &id, &all_ordinals());
    }
    let mut store_update = chain.chain_store.store().store_update();
    store_update.delete(DBCol::witnesses(), &get_witnesses_key(blocks[0].hash(), ShardId::new(0)));
    store_update.commit();

    let served =
        server.requested_parts(&producers()[0], &requester, &requested_item(&id, all_ordinals()));
    assert_matches!(served, Ok(ServeOutcome::NotStored));
    assert_eq!(server.served_bytes().served(&served_id(&id), &validator()), Some(full_cap));
    assert_eq!(server.over_cap_requested_bytes(), TOTAL_PARTS as u64 * part_length);
}
