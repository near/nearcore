use super::*;
use crate::spice::data_manager::orphans::{
    PARKED_BLOCK_MAX_AGE, PARKED_MESSAGE_CHARGE, sender_budget,
};
use near_store::FINAL_HEAD_KEY;

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_an_unprocessed_block_are_parked_and_decoded_at_its_trigger_once() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain).manager;
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let now = Clock::real().now();

    let result = manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
    assert_eq!(manager.on_block_processed(blocks[0].hash(), now).decoded, vec![]);
    let decoded = manager.on_block_processed(blocks[1].hash(), now).decoded;
    assert_eq!(decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
    assert_eq!(manager.on_block_processed(blocks[1].hash(), now).decoded, vec![]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_replayed_message_for_an_unprocessed_block_is_collecting_and_decodes_once_at_its_trigger() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let id = receipt_id(&blocks[0], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let result = manager.receive_from(&producers()[0], &id, &commitment, parts.clone());
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    let replayed = manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(replayed, Ok(PartsOutcome::Collecting));
    let decoded = manager.on_block_processed(blocks[0].hash(), Clock::real().now()).decoded;
    assert_eq!(decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_parked_by_several_producers_are_decoded_together_at_the_trigger() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain).manager;
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let now = Clock::real().now();
    for (producer, part) in producers().iter().zip(parts).take(DATA_PARTS) {
        let result = manager.receive_from(producer, &id, &commitment, vec![part]);
        assert_matches!(result, Ok(PartsOutcome::Collecting));
    }

    let decoded = manager.on_block_processed(blocks[1].hash(), now).decoded;

    assert_eq!(decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_parked_message_with_a_bad_merkle_proof_is_dropped_at_the_trigger_and_the_rest_decode() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain).manager;
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let now = Clock::real().now();
    let producers = producers();
    let mut broken = parts_with_ordinals(&parts, &[0]);
    broken[0].part[0] ^= 1;
    let result = manager.receive_from(&producers[0], &id, &commitment, broken);
    assert_matches!(result, Ok(PartsOutcome::Collecting));
    for (producer, part) in producers.iter().zip(parts).skip(1).take(DATA_PARTS) {
        let result = manager.receive_from(producer, &id, &commitment, vec![part]);
        assert_matches!(result, Ok(PartsOutcome::Collecting));
    }

    let decoded = manager.on_block_processed(blocks[1].hash(), now).decoded;

    assert_eq!(decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_an_unknown_block_are_decoded_once_it_is_processed() {
    let (mut chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let block = build_block_at(&chain, &blocks[0], 2);
    let id = receipt_id(&block, 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let result = manager.receive_from(&producers()[0], &id, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    process_block_sync(
        &mut chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    let output = manager.on_block_processed(block.hash(), Clock::real().now());

    assert_eq!(output.decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

/// Parts for an unknown block are parked by the producers of the header head's epochs, and
/// handed over at the trigger only from the producers of their block's epoch.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parked_parts_from_a_sender_not_producing_the_item_in_its_blocks_epoch_are_dropped_at_hand_over()
{
    let (mut chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let sender = shard_producers(1)[0].clone();
    move_header_head_to_epoch_where_producing_shard_0(&chain, &sender);
    let block = build_block_at(&chain, &blocks[0], 2);
    let id = receipt_id(&block, 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let result = manager.receive_from(&sender, &id, &commitment, parts.clone());
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    process_block_sync(
        &mut chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    let output = manager.on_block_processed(block.hash(), Clock::real().now());

    assert_eq!(output.decoded, vec![]);
    let result = manager.receive_from(&producers()[0], &id, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_a_block_whose_epoch_data_is_not_stored_are_rejected() {
    let (chain, _) = chain_with_blocks(1);
    let manager = TestManager::new(&chain).manager;
    let mut header_head = Tip::clone(&chain.header_head().unwrap());
    header_head.epoch_id = EpochId(hash(b"not stored"));
    header_head.next_epoch_id = header_head.epoch_id;
    let mut store_update = chain.chain_store.store().store_update();
    store_update.chain_store_update().set_header_head(&header_head);
    store_update.commit();
    let id = DataId::receipt_proof(hash(b"unknown block"), ShardId::new(0), ShardId::new(1));
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));

    let result = manager.verify_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Err(WireError::Rejected(Rejected::UnknownEpoch)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_parked_receipt_proof_into_an_unknown_shard_is_not_wanted_when_its_block_is_processed() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let id = DataId::receipt_proof(*blocks[0].hash(), ShardId::new(0), ShardId::new(42));
    let sender = &producers()[0];
    let result = manager.receive_from(sender, &id, &commitment, parts.clone());
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    let output = manager.on_block_processed(blocks[0].hash(), Clock::real().now());

    assert_eq!(output.decoded, vec![]);
    let result = manager.receive_from(sender, &id, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_parked_for_a_block_are_decoded_at_its_trigger_after_a_higher_block_was_processed() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain).manager;
    let id = receipt_id(&blocks[0], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let now = Clock::real().now();
    let result = manager.receive_from(&producers()[0], &id, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    assert_eq!(manager.on_block_processed(blocks[1].hash(), now).decoded, vec![]);
    assert_eq!(
        manager.on_block_processed(blocks[0].hash(), now).decoded,
        vec![decoded_data(&id, receipt_data(0, 1))]
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_an_untracked_item_of_a_processed_block_are_not_wanted() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(1, 1));
    // Pushed to this node, which produces its source chunk itself.
    let unneeded = receipt_id(&blocks[0], 1, 1);
    let sender = &shard_producers(1)[1];
    let receive = |manager: &mut TestManager| {
        manager.manager.receive_from(sender, &unneeded, &commitment, parts.clone())
    };
    assert_matches!(receive(&mut manager), Ok(PartsOutcome::Collecting));

    manager.track_block(&blocks[0]);

    assert_matches!(receive(&mut manager), Ok(PartsOutcome::NotWanted));
}

/// A producer's charge covers only parts that may still be used: the trigger that finds no use
/// for what it parked frees it, so its next push parks at once rather than after the age limit.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_producer_whose_parked_parts_are_swept_can_park_its_next_push() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(1, 1));
    // Pushed to this node, which produces its source chunk itself.
    let unneeded = receipt_id(&blocks[0], 1, 1);
    let sender = &shard_producers(1)[1];
    let result = manager.manager.receive_from(sender, &unneeded, &commitment, parts.clone());
    assert_matches!(result, Ok(PartsOutcome::Collecting));
    // The parked parts and the next push are each charged the minimum; the filler leaves room for
    // one of them alone.
    let mut filler = parts[0].clone();
    filler.part = vec![0; (sender_budget(TOTAL_PARTS) - 2 * PARKED_MESSAGE_CHARGE + 1) as usize]
        .into_boxed_slice();
    filler.merkle_proof = vec![];
    let unknown = DataId::receipt_proof(hash(b"unknown block"), ShardId::new(1), ShardId::new(1));
    let result = manager.manager.receive_from(sender, &unknown, &commitment, vec![filler]);
    assert_matches!(result, Ok(PartsOutcome::Collecting));
    let next_id = receipt_id(&blocks[1], 1, 1);
    let push_next = |manager: &mut TestManager| {
        manager.manager.receive_from(sender, &next_id, &commitment, parts.clone())
    };
    assert_matches!(push_next(&mut manager), Ok(PartsOutcome::NotWanted));

    manager.track_block(&blocks[0]);

    assert_matches!(push_next(&mut manager), Ok(PartsOutcome::Collecting));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_a_stored_block_not_processed_yet_are_parked_after_a_higher_block_is_tracked() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    manager.track_block(&blocks[2]);

    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
    let decoded = manager.manager.track_block(&blocks[1]).unwrap();
    assert_eq!(decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_an_untracked_item_of_a_processed_block_at_the_final_execution_head_are_refused_before_the_sender_is_checked()
 {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let unneeded = receipt_id(&blocks[1], 1, 0);
    manager.on_block_processed(&blocks[0]);
    manager.on_block_processed(&blocks[1]);
    manager.set_final_execution_head(&blocks[1]);
    manager.on_block_processed(&blocks[2]);

    let result =
        manager.manager.receive_from(&shard_producers(1)[0], &unneeded, &commitment, parts.clone());
    assert_matches!(result, Ok(PartsOutcome::NotWanted));

    // Refused before the sender is looked up.
    let result =
        manager.manager.receive_from(&shard_producers(0)[0], &unneeded, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}

/// No block below the final execution head is processed again, so parked parts would never be released.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_an_untracked_item_of_a_stored_block_below_the_final_execution_head_are_not_wanted() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    manager.set_final_execution_head(&blocks[1]);
    manager.on_block_processed(&blocks[2]);
    let id = receipt_id(&blocks[0], 0, 1);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));

    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}

/// The final head can pass a block whose trigger is still queued.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_a_canonical_block_at_or_below_the_final_head_not_processed_yet_are_decoded_at_its_trigger()
 {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    manager.set_final_head(&blocks[2]);
    manager.on_block_processed(&blocks[0]);

    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
    let output = manager.manager.on_block_processed(blocks[1].hash(), manager.clock.now());
    assert_eq!(output.decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_a_fork_block_at_or_below_the_final_head_are_not_wanted() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let fork_at_3 = process_block_at(&mut chain, &blocks[1], 3);
    let canonical_at_4 = process_block_at(&mut chain, &blocks[1], 4);
    let fork_id = receipt_id(&fork_at_3, 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    manager.set_final_head(&canonical_at_4);
    manager.on_block_processed(&blocks[0]);

    let result = manager.manager.receive_from(&producers()[0], &fork_id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}

/// Parts for a fork block above the final head wait for its trigger, even when a block at its
/// height was processed.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_a_fork_block_not_processed_yet_are_decoded_at_its_trigger() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    manager.on_block_processed(&blocks[0]);
    manager.on_block_processed(&blocks[1]);
    let fork_at_2 = process_block_at(&mut chain, &blocks[0], 2);
    let fork_id = receipt_id(&fork_at_2, 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);

    let result = manager.manager.receive_from(&producers()[0], &fork_id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
    let output = manager.manager.on_block_processed(fork_at_2.hash(), manager.clock.now());
    assert_eq!(output.decoded, vec![decoded_data(&fork_id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn sender_over_its_cap_gets_not_wanted_and_its_earlier_parts_still_decode_at_trigger() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let sender = &producers()[0];
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let earlier = receipt_id(&blocks[1], 0, 1);
    let refused = receipt_id(&blocks[0], 0, 1);
    let result = manager.manager.receive_from(sender, &earlier, &commitment, parts.clone());
    assert_matches!(result, Ok(PartsOutcome::Collecting));
    // The earlier message, a few small parts, is charged the minimum.
    let room = sender_budget(TOTAL_PARTS) - PARKED_MESSAGE_CHARGE;
    let filler = |bytes: u64| {
        let mut part = parts[0].clone();
        part.part = vec![0; bytes as usize].into_boxed_slice();
        part.merkle_proof = vec![];
        vec![part]
    };
    let unknown = DataId::receipt_proof(hash(b"unknown block"), ShardId::new(0), ShardId::new(1));
    let result = manager.manager.receive_from(sender, &unknown, &commitment, filler(room + 1));
    assert_matches!(result, Ok(PartsOutcome::NotWanted));
    let result = manager.manager.receive_from(sender, &unknown, &commitment, filler(room));
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    let result = manager.manager.receive_from(sender, &refused, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
    assert_eq!(manager.manager.track_block(&blocks[0]).unwrap(), vec![]);
    let decoded = manager.manager.track_block(&blocks[1]).unwrap();
    assert_eq!(decoded, vec![decoded_data(&earlier, receipt_data(0, 1))]);
}

/// The final head can pass a block whose trigger is still queued.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_are_dropped_once_final_head_advances_by_age_limit_past_where_they_were_parked() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    manager.set_final_head(&blocks[0]);
    manager.on_block_processed(&blocks[0]);
    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::Collecting));
    let mut aged = Tip::from_header(blocks[2].header());
    aged.height = blocks[0].header().height() + PARKED_BLOCK_MAX_AGE;
    let mut store_update = manager.store.store_update();
    store_update.chain_store_update().set_final_head(&aged);
    store_update.commit();
    manager.on_block_processed(&blocks[2]);

    let output = manager.manager.on_block_processed(blocks[1].hash(), manager.clock.now());

    assert!(manager.is_tracking(&id));
    assert_eq!(output.decoded, vec![]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_reaching_age_limit_on_their_own_blocks_trigger_are_decoded() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let id = receipt_id(&blocks[1], 0, 1);
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    manager.set_final_head(&blocks[0]);
    manager.on_block_processed(&blocks[0]);
    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);
    assert_matches!(result, Ok(PartsOutcome::Collecting));
    let mut aged = Tip::from_header(blocks[1].header());
    aged.height = blocks[0].header().height() + PARKED_BLOCK_MAX_AGE;
    let mut store_update = manager.store.store_update();
    store_update.chain_store_update().set_final_head(&aged);
    store_update.commit();

    let output = manager.manager.on_block_processed(blocks[1].hash(), manager.clock.now());

    assert_eq!(output.decoded, vec![decoded_data(&id, receipt_data(0, 1))]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_unknown_block_are_not_wanted_while_final_head_is_unreadable() {
    let (chain, _) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain);
    let id = DataId::receipt_proof(hash(b"unknown block"), ShardId::new(0), ShardId::new(1));
    let (commitment, mut parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    parts.truncate(DATA_PARTS);
    let mut store_update = manager.store.store_update();
    store_update.delete(DBCol::BlockMisc, FINAL_HEAD_KEY);
    store_update.commit();

    let result = manager.manager.receive_from(&producers()[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}

/// Moves the stored header head into a new epoch in which `producer` also produces shard 0.
fn move_header_head_to_epoch_where_producing_shard_0(chain: &Chain, producer: &AccountId) {
    let epoch_id = EpochId(hash(b"reassigned"));
    let shard_index = info_shard_index(chain, 0);
    store_epoch(chain, &epoch_id, |info| {
        let index = info.validator_to_index[producer];
        info.chunk_producers_settlement[shard_index].push(index);
    });
    let mut header_head = Tip::from_header(
        &chain.get_block_header(&chain.header_head().unwrap().last_block_hash).unwrap(),
    );
    header_head.epoch_id = epoch_id;
    header_head.next_epoch_id = epoch_id;
    let mut store_update = chain.chain_store.store().store_update();
    store_update.chain_store_update().set_header_head(&header_head);
    store_update.commit();
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_a_block_with_a_known_header_from_a_producer_only_of_the_header_heads_epoch_are_its_fault()
 {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let sender = shard_producers(1)[0].clone();
    move_header_head_to_epoch_where_producing_shard_0(&chain, &sender);
    let id = receipt_id(&blocks[0], 0, 1);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));

    let result = manager.receive_from(&sender, &id, &commitment, parts);

    assert_matches!(result, Err(SenderFault::NotAProducer));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parts_for_an_unknown_block_from_a_producer_only_of_the_header_heads_next_epoch_are_parked() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let sender = shard_producers(1)[0].clone();
    let epoch_id = EpochId(hash(b"current"));
    let next_epoch_id = EpochId(hash(b"next"));
    store_epoch(&chain, &epoch_id, |_| {});
    let shard_index = info_shard_index(&chain, 0);
    store_epoch(&chain, &next_epoch_id, |info| {
        let index = info.validator_to_index[&sender];
        info.chunk_producers_settlement[shard_index].push(index);
    });
    let mut header_head = Tip::clone(&chain.header_head().unwrap());
    header_head.epoch_id = epoch_id;
    header_head.next_epoch_id = next_epoch_id;
    let mut store_update = chain.chain_store.store().store_update();
    store_update.chain_store_update().set_header_head(&header_head);
    store_update.commit();
    let block = build_block_at(&chain, &blocks[0], 2);
    let id = receipt_id(&block, 0, 1);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));

    let result = manager.receive_from(&sender, &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::Collecting));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_sender_not_producing_the_item_cannot_park_parts_for_an_unknown_block() {
    let (chain, blocks) = chain_with_blocks(1);
    let mut manager = TestManager::new(&chain).manager;
    let block = build_block_at(&chain, &blocks[0], 2);
    let id = receipt_id(&block, 0, 1);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));

    let result = manager.receive_from(&shard_producers(1)[0], &id, &commitment, parts);

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}
