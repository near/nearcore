use super::*;

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_pullable_item_asks_one_backer_per_live_tracker_for_its_gaps_and_every_unbound_producer_for_its_own_ordinal()
 {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let encoder = encoder();
    let (first, first_parts) = encode_to_wire(&encoder, &receipt_data(0, 1));
    let (second, second_parts) = encode_to_wire(&encoder, &other_receipt_data(0, 1));
    let producers = producers();
    manager.push_and_assert_collecting(
        &producers[0],
        &id,
        &first,
        parts_with_ordinals(&first_parts, &[0]),
    );
    manager.push_and_assert_collecting(
        &producers[1],
        &id,
        &second,
        parts_with_ordinals(&second_parts, &[1]),
    );
    manager.certify_up_to(1);

    let requests = manager.on_block_processed(&blocks[1]);

    assert_eq!(
        wants_for(requests, &id),
        BTreeMap::from([
            (producers[0].clone(), ordinals(&[1, 2, 3, 4])),
            (producers[1].clone(), ordinals(&[0, 2, 3, 4])),
            (producers[2].clone(), ordinals(&[2])),
            (producers[3].clone(), ordinals(&[3])),
            (producers[4].clone(), ordinals(&[4])),
        ])
    );
    assert_eq!(manager.pulling_from(&id), producers.iter().cloned().collect());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn settled_commitment_producers_are_not_pulled_from() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let (honest, honest_parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let (fake, fake_parts) = encode_garbage_to_wire(30);
    let producers = producers();
    // Three liars complete the fake, which decodes to garbage and settles.
    manager.push_and_assert_collecting(
        &producers[0],
        &id,
        &fake,
        parts_with_ordinals(&fake_parts, &[0]),
    );
    manager.push_and_assert_collecting(
        &producers[1],
        &id,
        &fake,
        parts_with_ordinals(&fake_parts, &[1]),
    );
    let result = manager.manager.receive_from(
        &producers[2],
        &id,
        &fake,
        parts_with_ordinals(&fake_parts, &[2]),
    );
    assert_matches!(result, Err(SenderFault::GarbageCommitment(_)));
    // A fourth liar answers only after the fake settled.
    let result = manager.manager.receive_from(
        &producers[4],
        &id,
        &fake,
        parts_with_ordinals(&fake_parts, &[4]),
    );
    assert_matches!(result, Ok(PartsOutcome::AlreadySettled));
    manager.push_and_assert_collecting(
        &producers[3],
        &id,
        &honest,
        parts_with_ordinals(&honest_parts, &[3]),
    );
    manager.certify_up_to(1);

    let requests = manager.on_block_processed(&blocks[1]);

    assert_eq!(
        wants_for(requests, &id),
        BTreeMap::from([(producers[3].clone(), ordinals(&[0, 1, 2, 4]))])
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_outstanding_request_is_re_sent_once_request_timeout_has_elapsed() {
    let (chain, blocks) = chain_with_blocks(4);
    let request_timeout = PullConfig::default().request_timeout;
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let producers = producers();
    let pool = [producers[0].clone(), producers[1].clone()];
    manager.push_and_assert_collecting(
        &pool[0],
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[0]),
    );
    manager.push_and_assert_collecting(
        &pool[1],
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[1]),
    );
    // Only height 1 is pullable, so the later blocks add no items of their own.
    manager.certify_up_to(1);

    let only_backer = |wants: &BTreeMap<AccountId, BTreeSet<u64>>| -> AccountId {
        let [backer]: [AccountId; 1] = pool
            .iter()
            .filter(|producer| wants.contains_key(*producer))
            .cloned()
            .collect::<Vec<_>>()
            .try_into()
            .unwrap_or_else(|asked| panic!("not exactly one backer asked: {asked:?}"));
        backer
    };
    let expected = |backer: &AccountId| {
        BTreeMap::from([
            (backer.clone(), ordinals(&[2, 3, 4])),
            (producers[2].clone(), ordinals(&[2])),
            (producers[3].clone(), ordinals(&[3])),
            (producers[4].clone(), ordinals(&[4])),
        ])
    };

    let first = wants_for(manager.on_block_processed(&blocks[1]), &id);
    let first_backer = only_backer(&first);
    assert_eq!(first, expected(&first_backer));

    // Just short of the timeout every request is still outstanding.
    manager.clock.advance(request_timeout - Duration::milliseconds(1));
    assert_eq!(manager.on_block_processed(&blocks[2]), vec![]);

    // At the timeout they count as unanswered: the tracker moves to the other backer,
    // the unbound producers are asked again.
    manager.clock.advance(Duration::milliseconds(1));
    let third = wants_for(manager.on_block_processed(&blocks[3]), &id);
    let second_backer = only_backer(&third);
    assert_ne!(second_backer, first_backer);
    assert_eq!(third, expected(&second_backer));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_answer_clears_its_senders_requests_binds_it_and_lands_in_the_right_tracker() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let producers = producers();
    manager.push_and_assert_collecting(
        &producers[0],
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[0]),
    );
    manager.certify_up_to(1);
    let requests = wants_for(manager.on_block_processed(&blocks[1]), &id);
    assert_eq!(
        requests,
        BTreeMap::from([
            (producers[0].clone(), ordinals(&[1, 2, 3, 4])),
            (producers[1].clone(), ordinals(&[1])),
            (producers[2].clone(), ordinals(&[2])),
            (producers[3].clone(), ordinals(&[3])),
            (producers[4].clone(), ordinals(&[4])),
        ])
    );
    assert!(manager.pulling_from(&id).contains(&producers[2]));

    // An own-ordinal answer binds its sender and feeds the tracker its part verifies
    // against; the backer answering, even with a part already held, clears the
    // tracker's request.
    manager.push_and_assert_collecting(
        &producers[2],
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[2]),
    );
    manager.push_and_assert_collecting(
        &producers[0],
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[0]),
    );

    assert!(!manager.pulling_from(&id).contains(&producers[2]));
    assert_eq!(manager.bound_commitment(&id, &producers[2]), Some(&commitment));
    assert!(!manager.pulling_from(&id).contains(&producers[0]));
    assert_eq!(manager.tracker(&id, &commitment).missing_ordinals(), vec![1, 3, 4]);
    // Once the timeout elapsed, the next block asks one of the two backers for the
    // rest, and again only the producers still unbound for their own ordinal.
    manager.clock.advance(PullConfig::default().request_timeout);
    let requests = wants_for(manager.on_block_processed(&blocks[2]), &id);
    let [backer]: [AccountId; 1] = [&producers[0], &producers[2]]
        .into_iter()
        .filter(|producer| requests.contains_key(*producer))
        .cloned()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap_or_else(|asked| panic!("not exactly one backer asked: {asked:?}"));
    assert_eq!(
        requests,
        BTreeMap::from([
            (backer, ordinals(&[1, 3, 4])),
            (producers[1].clone(), ordinals(&[1])),
            (producers[3].clone(), ordinals(&[3])),
            (producers[4].clone(), ordinals(&[4])),
        ])
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_unverifiable_answer_leaves_the_request_outstanding() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let producers = producers();
    manager.push_and_assert_collecting(
        &producers[0],
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[0]),
    );
    manager.certify_up_to(1);
    let requests = wants_for(manager.on_block_processed(&blocks[1]), &id);
    assert_eq!(
        requests,
        BTreeMap::from([
            (producers[0].clone(), ordinals(&[1, 2, 3, 4])),
            (producers[1].clone(), ordinals(&[1])),
            (producers[2].clone(), ordinals(&[2])),
            (producers[3].clone(), ordinals(&[3])),
            (producers[4].clone(), ordinals(&[4])),
        ])
    );

    // The backer and an unbound producer both answer with a part whose proof fails.
    let mut broken = parts_with_ordinals(&parts, &[1]);
    broken[0].part[0] ^= 1;
    let missing_before = manager.tracker(&id, &commitment).missing_ordinals();
    for producer in &producers[..2] {
        let result = manager.manager.receive_from(producer, &id, &commitment, broken.clone());
        assert_matches!(result, Err(SenderFault::InvalidMerkleProof));
    }

    // Nothing landed, and neither request counts as answered, so within the timeout
    // nothing is re-sent.
    assert_eq!(manager.tracker(&id, &commitment).missing_ordinals(), missing_before);
    assert!(manager.pulling_from(&id).contains(&producers[0]));
    assert!(manager.pulling_from(&id).contains(&producers[1]));
    assert!(manager.bound_commitment(&id, &producers[1]).is_none());
    assert_eq!(manager.on_block_processed(&blocks[2]), vec![]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_pool_is_requested_from_member_by_member_however_often_another_commitment_of_the_item_requests()
{
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let encoder = encoder();
    let (honest, honest_parts) = encode_to_wire(&encoder, &receipt_data(0, 1));
    let (fabricated, fabricated_parts) = encode_to_wire(&encoder, &other_receipt_data(0, 1));
    let producers = producers();
    let pool = [producers[0].clone(), producers[1].clone()];
    for (ordinal, member) in pool.iter().enumerate() {
        manager.push_and_assert_collecting(
            member,
            &id,
            &honest,
            parts_with_ordinals(&honest_parts, &[ordinal as u64]),
        );
    }
    manager.push_and_assert_collecting(
        &producers[2],
        &id,
        &fabricated,
        parts_with_ordinals(&fabricated_parts, &[2]),
    );
    manager.certify_up_to(1);

    // Nobody answers: each round both trackers send again, and the honest pool's two members
    // take turns.
    let round_1 = wants_for(manager.on_block_processed(&blocks[1]), &id);
    manager.clock.advance(PullConfig::default().request_timeout);
    let round_2 = wants_for(manager.on_block_processed(&blocks[2]), &id);

    assert!(round_1.contains_key(&producers[2]) && round_2.contains_key(&producers[2]));
    let asked = |round: &BTreeMap<AccountId, BTreeSet<u64>>| -> Vec<&AccountId> {
        pool.iter().filter(|member| round.contains_key(*member)).collect()
    };
    // Each round asks exactly one pool member, and the second round asks the other one.
    assert_matches!((asked(&round_1).as_slice(), asked(&round_2).as_slice()), ([a], [b]) if a != b);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_pool_requested_at_once_for_own_ordinals_is_then_requested_from_member_by_member() {
    let (chain, blocks) = chain_with_blocks(4);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    manager.certify_up_to(1);
    let producers = producers();
    let requests = wants_for(manager.on_block_processed(&blocks[1]), &id);
    for (ordinal, producer) in producers.iter().enumerate() {
        assert_eq!(requests[producer], ordinals(&[ordinal as u64]));
    }

    // Both members answer requests sent at the same instant, so they tie on when last requested.
    manager.clock.advance(Duration::milliseconds(1));
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let pool = [producers[0].clone(), producers[1].clone()];
    for (ordinal, member) in pool.iter().enumerate() {
        manager.push_and_assert_collecting(
            member,
            &id,
            &commitment,
            parts_with_ordinals(&parts, &[ordinal as u64]),
        );
    }

    let round_1 = wants_for(manager.on_block_processed(&blocks[2]), &id);
    manager.clock.advance(PullConfig::default().request_timeout);
    let round_2 = wants_for(manager.on_block_processed(&blocks[3]), &id);

    let asked = |round: &BTreeMap<AccountId, BTreeSet<u64>>| -> Vec<&AccountId> {
        pool.iter().filter(|member| round.contains_key(*member)).collect()
    };
    // Each round asks exactly one pool member, and the second round asks the other one.
    assert_matches!((asked(&round_1).as_slice(), asked(&round_2).as_slice()), ([a], [b]) if a != b);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_source_unanswered_on_a_pool_of_one_is_asked_again_never_excluded() {
    let (chain, blocks) = chain_with_blocks(4);
    let mut manager = TestManager::new(&chain);
    let id = manager.track_needed_proof(&blocks[0]);
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let honest = producers()[0].clone();
    manager.push_and_assert_collecting(
        &honest,
        &id,
        &commitment,
        parts_with_ordinals(&parts, &[0]),
    );
    manager.certify_up_to(1);

    // Three requests in a row, each unanswered for the timeout, then the answer decodes
    // the commitment.
    for block in &blocks[1..] {
        let requests = wants_for(manager.on_block_processed(block), &id);
        assert_eq!(requests[&honest], ordinals(&[1, 2, 3, 4]));
        manager.clock.advance(PullConfig::default().request_timeout);
    }
    let result = manager
        .manager
        .receive_from(&honest, &id, &commitment, parts_with_ordinals(&parts, &[1, 2, 3, 4]))
        .unwrap();
    assert_matches!(result, PartsOutcome::Decoded(_));
}

/// Six heights, an item from each of two shards at each, nothing pushed: every producer gets a
/// request for its own ordinal of its shard's items at the lowest pulled heights only.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn only_the_lowest_pullable_heights_are_pulled() {
    let (chain, blocks) = chain_with_shards_and_blocks(3, 7);
    let pulled_heights = 4;
    assert!(pulled_heights < 6, "heights must be left over above the pulled ones");
    let config = PullConfig {
        pulled_heights_of_pushed_items: NonZeroUsize::new(pulled_heights).unwrap(),
        ..PullConfig::default()
    };
    let mut manager = TestManager::with_pull_config(&chain, 2, config);
    for block in &blocks[..6] {
        manager.track_block(&block);
    }
    manager.certify_up_to(6);

    let requests = by_producer(manager.on_block_processed(&blocks[6]));

    assert_eq!(requests.len(), 2 * TOTAL_PARTS);
    for from_shard in [0, 1] {
        let expected_ids: BTreeSet<DataId> =
            blocks[..pulled_heights].iter().map(|block| receipt_id(block, from_shard, 2)).collect();
        for (ordinal, producer) in shard_producers(from_shard).iter().enumerate() {
            let wants = &requests[producer];
            assert_eq!(wants.keys().cloned().collect::<BTreeSet<_>>(), expected_ids);
            for requested in wants.values() {
                assert_eq!(requested, &ordinals(&[ordinal as u64]));
            }
        }
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_height_holds_back_higher_heights_until_every_shards_item_at_it_is_finished() {
    let (chain, blocks) = chain_with_shards_and_blocks(3, 8);
    let pulled_heights = 4;
    assert!(pulled_heights < 6, "heights must be left over above the pulled ones");
    let config = PullConfig {
        pulled_heights_of_pushed_items: NonZeroUsize::new(pulled_heights).unwrap(),
        ..PullConfig::default()
    };
    let mut manager = TestManager::with_pull_config(&chain, 2, config);
    let others = shard_producers(1);
    for block in &blocks[..6] {
        manager.track_block(&block);
    }
    manager.certify_up_to(6);
    manager.on_block_processed(&blocks[6]);

    // Shard 1's two lowest items finish; shard 0's producers stay silent.
    for block in &blocks[..2] {
        manager.deliver(&others[0], &receipt_id(block, 1, 2), &receipt_data(1, 2));
        save_proof(&chain, block, &receipt_data(1, 2));
    }

    // The clock stands still: shard 0's items keep the two lowest heights in the window, so
    // shard 1's next heights wait.
    assert_eq!(manager.on_block_processed(&blocks[7]), vec![]);
    for block in &blocks[pulled_heights..6] {
        assert!(manager.pulling_from(&receipt_id(block, 1, 2)).is_empty());
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_unfinished_height_keeps_the_next_one_waiting_and_is_requested_again_once_stale() {
    let (chain, blocks) = chain_with_blocks(5);
    let config = PullConfig {
        pulled_heights_of_pushed_items: NonZeroUsize::new(1).unwrap(),
        ..PullConfig::default()
    };
    let request_timeout = config.request_timeout;
    let mut manager = TestManager::with_pull_config(&chain, 1, config);
    let ids = pullable_items(&mut manager, &blocks[..2]);

    // Height 3: only the lowest item is pulled.
    assert_eq!(wants_for(manager.on_block_processed(&blocks[2]), &ids[0]), own_ordinal_pulls());
    // Height 4, within the timeout: its requests are outstanding, and the higher item waits.
    assert_eq!(manager.on_block_processed(&blocks[3]), vec![]);
    assert!(manager.pulling_from(&ids[1]).is_empty());
    // Height 5, the timeout elapsed: the lowest item is requested again, the higher one still
    // waits.
    manager.clock.advance(request_timeout);
    assert_eq!(wants_for(manager.on_block_processed(&blocks[4]), &ids[0]), own_ordinal_pulls());
    assert!(manager.pulling_from(&ids[1]).is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn removing_the_lowest_item_clears_its_requests_and_lets_the_next_height_be_pulled() {
    let (chain, blocks) = chain_with_blocks(4);
    let config = PullConfig {
        pulled_heights_of_pushed_items: NonZeroUsize::new(1).unwrap(),
        ..PullConfig::default()
    };
    let mut manager = TestManager::with_pull_config(&chain, 1, config);
    let ids = pullable_items(&mut manager, &blocks[..2]);
    manager.on_block_processed(&blocks[2]);
    assert!(manager.pulling_from(&ids[1]).is_empty());

    manager.deliver(&producers()[0], &ids[0], &receipt_data(0, 1));
    save_proof(&chain, &blocks[0], &receipt_data(0, 1));

    // The clock stands still: only the removal can have let the next height in.
    let requests = wants_for(manager.on_block_processed(&blocks[3]), &ids[1]);
    assert_eq!(requests, own_ordinal_pulls());
    assert!(manager.pulling_from(&ids[0]).is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn expiring_the_lowest_item_lets_the_next_height_be_pulled() {
    let (chain, blocks) = chain_with_blocks(4);
    let config = PullConfig {
        pulled_heights_of_pushed_items: NonZeroUsize::new(1).unwrap(),
        ..PullConfig::default()
    };
    let mut manager = TestManager::with_pull_config(&chain, 1, config);
    let ids = pullable_items(&mut manager, &blocks[..2]);
    manager.on_block_processed(&blocks[2]);
    assert!(manager.pulling_from(&ids[1]).is_empty());

    manager.set_final_execution_head(&blocks[1]);

    // The clock stands still: only the expiry can have let the next height in.
    let requests = wants_for(manager.on_block_processed(&blocks[3]), &ids[1]);
    assert_eq!(requests, own_ordinal_pulls());
    assert!(manager.pulling_from(&ids[0]).is_empty());
}

/// Five items at consecutive heights, nothing pushed, four later blocks processed at one
/// instant: the first trigger pulls the lowest heights and the rest send nothing.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_burst_of_processed_blocks_re_sends_nothing_while_requests_are_outstanding() {
    let (chain, blocks) = chain_with_blocks(9);
    let pulled_heights = 4;
    assert!(pulled_heights < 5, "the burst must leave heights waiting");
    let config = PullConfig {
        pulled_heights_of_pushed_items: NonZeroUsize::new(pulled_heights).unwrap(),
        ..PullConfig::default()
    };
    let mut manager = TestManager::with_pull_config(&chain, 1, config);
    for block in &blocks[..5] {
        manager.track_block(&block);
    }
    manager.certify_up_to(5);

    let first = by_producer(manager.on_block_processed(&blocks[5]));
    let expected: WantsByProducer = producers()
        .into_iter()
        .enumerate()
        .map(|(ordinal, producer)| {
            let wants = blocks[..pulled_heights]
                .iter()
                .map(|block| (receipt_id(block, 0, 1), ordinals(&[ordinal as u64])))
                .collect();
            (producer, wants)
        })
        .collect();
    assert_eq!(first, expected);
    for block in &blocks[6..] {
        assert_eq!(
            manager.on_block_processed(block),
            vec![],
            "re-sent at {}",
            block.header().height()
        );
    }
}

/// Each producer pulled from for its own ordinal of every one of `ids`.
fn own_ordinal_pulls_of(producers: &[AccountId], ids: &[DataId]) -> WantsByProducer {
    producers
        .iter()
        .enumerate()
        .map(|(ordinal, producer)| {
            let wants = ids.iter().map(|id| (id.clone(), ordinals(&[ordinal as u64]))).collect();
            (producer.clone(), wants)
        })
        .collect()
}

/// The node applies shard 2 and is catching up shard 1. Shard 1's proofs at the four lowest heights
/// are pulled only, the pushed proofs at the height above them are pulled all the same.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_catch_up_shards_backlog_does_not_delay_the_requests_for_pushed_items() {
    let (chain, blocks) = chain_with_shards_and_blocks(3, 6);
    let mut manager = TestManager::applying(&chain, 2);
    manager.track_block(&blocks[4]);
    let backlog: Vec<SpiceChunkId> =
        blocks[..4].iter().map(|block| manager.certified_chunk(block, 0)).collect();
    manager.need(1, &backlog);
    manager.certify_up_to(blocks[4].header().height());

    // The clock stands still: the backlog's requests are outstanding.
    let requests = by_producer(manager.on_block_processed(&blocks[5]));

    let mut expected = own_ordinal_pulls_of(&shard_producers(0), &[receipt_id(&blocks[4], 0, 2)]);
    expected.extend(own_ordinal_pulls_of(&shard_producers(1), &[receipt_id(&blocks[4], 1, 2)]));
    assert_eq!(requests, expected);
}

/// Shard 0 misses proofs at three heights, shard 1 at two heights above them: shard 1's are pulled
/// at once, while shard 0's highest waits for its lower two.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn two_catch_up_shards_at_different_heights_are_pulled_together() {
    let (chain, blocks) = chain_with_shards_and_blocks(3, 5);
    let mut manager = TestManager::pull_only(&chain, 2);
    let lower: Vec<SpiceChunkId> =
        blocks[..3].iter().map(|block| manager.certified_chunk(block, 2)).collect();
    let higher: Vec<SpiceChunkId> =
        blocks[3..].iter().map(|block| manager.certified_chunk(block, 2)).collect();
    manager.need(0, &lower);

    // The clock stands still: shard 0's lowest requests are outstanding.
    let requests = by_producer(manager.need(1, &higher));

    let higher_ids: Vec<DataId> = blocks[3..].iter().map(|block| receipt_id(block, 2, 1)).collect();
    assert_eq!(requests, own_ordinal_pulls_of(&shard_producers(2), &higher_ids));
    for block in &blocks[..2] {
        assert!(!manager.pulling_from(&receipt_id(block, 2, 0)).is_empty());
    }
    assert!(manager.pulling_from(&receipt_id(&blocks[2], 2, 0)).is_empty());
}

/// Shard 0's producers are asked for a pushed and a pull-only proof at one trigger.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn the_requests_for_pushed_items_precede_and_never_share_a_request_with_pull_only_ones() {
    let (chain, blocks) = chain_with_shards_and_blocks(3, 2);
    let mut manager = TestManager::applying(&chain, 2);
    manager.track_block(&blocks[1]);
    manager.certify_up_to(blocks[1].header().height());
    let pull_only_source = manager.certified_chunk(&blocks[0], 0);
    let pull_only_id = RequestedId::Coded(coded(&receipt_id(&blocks[0], 0, 1)).clone());

    let requests = manager.need(1, &[pull_only_source]);

    let first_pull_only = requests
        .iter()
        .position(|request| request.wants.contains_key(&pull_only_id))
        .expect("the pull-only item is requested");
    assert!(first_pull_only > 0, "no request for a pushed item comes first");
    for request in &requests[..first_pull_only] {
        assert!(!request.wants.contains_key(&pull_only_id));
    }
    for request in &requests[first_pull_only..] {
        assert_eq!(request.wants.keys().collect::<Vec<_>>(), vec![&pull_only_id]);
    }
    assert_eq!(requests.len() - first_pull_only, TOTAL_PARTS);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_answer_clears_its_senders_request_so_the_next_trigger_requests_from_it_again() {
    let (chain, blocks) = chain_with_blocks(4);
    let mut manager = TestManager::new(&chain);
    let ids = pullable_items(&mut manager, &blocks[..2]);
    let producers = producers();
    manager.on_block_processed(&blocks[2]);
    assert_eq!(manager.pulling_from(&ids[0]), producers.iter().cloned().collect());

    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    manager.push_and_assert_collecting(
        &producers[0],
        &ids[0],
        &commitment,
        parts_with_ordinals(&parts, &[0]),
    );

    // The clock stands still: only the answer can have cleared the request.
    let requests = by_producer(manager.on_block_processed(&blocks[3]));
    assert_eq!(
        requests,
        WantsByProducer::from([(
            producers[0].clone(),
            BTreeMap::from([(ids[0].clone(), ordinals(&[1, 2, 3, 4]))]),
        )])
    );
}

/// The chunk executor misses one proof per height, as it applies the blocks of a catch-up shard one
/// after another; no block is processed meanwhile.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_saved_pull_only_item_frees_its_window_slot_for_the_next_need() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::pull_only(&chain, 1);
    let producers = producers();
    for block in &blocks[..2] {
        let source = manager.certified_chunk(block, 0);
        manager.need(1, &[source]);
        manager.deliver(&producers[0], &receipt_id(block, 0, 1), &receipt_data(0, 1));
        save_proof(&chain, block, &receipt_data(0, 1));
    }

    let source = manager.certified_chunk(&blocks[2], 0);
    let id = receipt_id(&blocks[2], 0, 1);
    assert_eq!(wants_for(manager.need(1, &[source]), &id), own_ordinal_pulls());
}
