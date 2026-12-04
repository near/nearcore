use super::witnesses::validator_manager;
use super::*;
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::SpiceDataBody;
use near_primitives::stateless_validation::contract_distribution::{
    CodeBytes, CodeHash, SpiceChunkContractAccesses,
};

const CODE: &[u8] = b"contract code";

fn code_hash() -> CodeHash {
    CodeHash(hash(CODE))
}

fn code_id() -> DataId {
    DataId::ContractCode(code_hash())
}

/// The chunk of `shard` in `block`.
fn chunk(block: &Block, shard: u64) -> SpiceChunkId {
    SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(shard) }
}

/// The code `sender` sends about `chunk`, signed by its test signer.
fn blob_from(sender: &AccountId, chunk: &SpiceChunkId, bytes: &[u8]) -> SpicePartialData {
    let id = SpiceDataIdentifier::ContractCode {
        block_hash: chunk.block_hash,
        shard_id: chunk.shard_id,
        code_hash: code_hash(),
    };
    let body = SpiceDataBody::Blob { bytes: bytes.into() };
    SpicePartialData::new(id, body, &create_test_signer(sender.as_str()))
}

/// The contract accesses `sender` signs for `chunk`, listing the code.
fn accesses_from(sender: &AccountId, chunk: &SpiceChunkId) -> SpiceChunkContractAccesses {
    let signer = create_test_signer(sender.as_str());
    SpiceChunkContractAccesses::new(chunk.clone(), HashSet::from([code_hash()]), &signer)
}

impl TestManager {
    fn send_accesses(&mut self, accesses: SpiceChunkContractAccesses) -> Vec<PullRequest> {
        self.manager.on_contract_accesses(accesses, self.clock.now())
    }

    /// The pulls of `holders`' contract accesses for `chunk`, then of the chunk's need for the
    /// code.
    fn need_code(&mut self, chunk: &SpiceChunkId, holders: &[&AccountId]) -> Vec<PullRequest> {
        let mut requests = Vec::new();
        for holder in holders {
            requests.extend(self.send_accesses(accesses_from(holder, chunk)));
        }
        let change = CodeNeedChange::Needed { hashes: HashSet::from([code_hash()]) };
        requests.extend(self.manager.on_contract_code_needs(
            chunk.clone(),
            change,
            self.clock.now(),
        ));
        requests
    }
}

impl TestManager {
    /// The code pulls of `rounds` re-sent needs of `chunk`, each after a request timeout.
    fn code_pulls_after_timeouts(
        &mut self,
        chunk: &SpiceChunkId,
        rounds: usize,
    ) -> Vec<(AccountId, SpiceChunkId)> {
        let mut pulls = Vec::new();
        for _ in 0..rounds {
            self.clock.advance(PullConfig::default().request_timeout);
            pulls.extend(code_pulls(self.need_code(chunk, &[])));
        }
        pulls
    }
}

/// The code requests, as `producer -> claimed chunk`.
fn code_pulls(requests: Vec<PullRequest>) -> BTreeMap<AccountId, SpiceChunkId> {
    requests
        .into_iter()
        .filter_map(|request| {
            let PullRequest { producer, wants } = request;
            wants.into_iter().find_map(|(id, ordinals)| match id {
                RequestedId::ContractCode { code_hash: hash, chunk } => {
                    assert_eq!(hash, code_hash());
                    assert_eq!(ordinals, BTreeSet::from([0]));
                    Some((producer.clone(), chunk))
                }
                _ => None,
            })
        })
        .collect()
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_need_with_a_holder_pulls_from_it_in_the_need_call() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);

    let pulls = code_pulls(manager.need_code(&needing, &[&holder]));

    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_is_pulled_only_from_holders() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);

    let pulls = manager.code_pulls_after_timeouts(&needing, 3);

    assert_eq!(pulls, vec![(holder, needing); 3]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_silent_holder_is_passed_over_for_a_later_holder_once_its_request_times_out() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (silent, later) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&silent]);
    assert!(manager.send_accesses(accesses_from(&later, &needing)).is_empty());

    let pulls = manager.code_pulls_after_timeouts(&needing, 1);

    assert_eq!(pulls, vec![(later, needing)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_need_with_no_holder_pulls_nothing_until_an_accesses_message_adds_one() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);

    assert!(manager.need_code(&needing, &[]).is_empty());
    assert!(manager.is_tracking(&code_id()));

    let holder = shard_producer(0, 2);
    let pulls = code_pulls(manager.send_accesses(accesses_from(&holder, &needing)));
    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_for_a_block_not_known_yet_make_a_holder_once_the_chunks_need_arrives() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let last = blocks.last().unwrap();
    let unknown = build_block_at(&chain, last, last.header().height() + 1);
    let needing = chunk(&unknown, 0);
    let holder = shard_producer(0, 1);

    assert!(manager.send_accesses(accesses_from(&holder, &needing)).is_empty());
    process_block_sync(
        &mut chain,
        unknown.into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    let pulls = code_pulls(manager.need_code(&needing, &[]));

    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_signed_with_a_key_other_than_the_producers_make_no_holder() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let producer = shard_producer(0, 1);
    let forged = SpiceChunkContractAccesses::new(
        needing.clone(),
        HashSet::from([code_hash()]),
        &other_key_signer(&producer),
    );

    assert!(manager.send_accesses(forged).is_empty());
    assert!(manager.need_code(&needing, &[]).is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_hashing_to_its_id_is_delivered_and_a_later_copy_is_not_wanted() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);

    let result = manager.manager.on_parts_received(blob_from(&holder, &needing, CODE));

    assert_matches!(
        result,
        Ok(PartsOutcome::Decoded(Decoded::ContractCode(hash, CodeBytes(bytes))))
            if hash == code_hash() && &*bytes == CODE
    );
    let late = manager.manager.on_parts_received(blob_from(&holder, &needing, CODE));
    assert_matches!(late, Ok(PartsOutcome::NotWanted));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn bytes_not_hashing_to_the_id_are_bad_code_bytes_and_the_next_pull_skips_their_sender() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (liar, honest) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&liar]);
    let _ = manager.need_code(&needing, &[&honest]);

    let result = manager.manager.on_parts_received(blob_from(&liar, &needing, b"other bytes"));

    assert_matches!(result, Err(SenderFault::BadCodeBytes));
    let item = manager.code_item(&code_id());
    assert_eq!(item.bad_senders(), &HashSet::from([liar.clone()]));
    for _ in 0..3 {
        manager.clock.advance(PullConfig::default().request_timeout);
        let pulls = code_pulls(manager.need_code(&needing, &[]));
        assert!(!pulls.contains_key(&liar), "{pulls:?}");
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_oversized_blob_naming_a_holder_is_not_wanted_and_blames_no_one() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);
    let id = SpiceDataIdentifier::ContractCode {
        block_hash: needing.block_hash,
        shard_id: needing.shard_id,
        code_hash: code_hash(),
    };
    let oversized = vec![0; contract_code::MAX_LENGTH as usize + 1];
    let forged = SpicePartialData::new(
        id,
        SpiceDataBody::Blob { bytes: oversized.into() },
        &other_key_signer(&holder),
    );

    assert_matches!(manager.manager.on_parts_received(forged), Ok(PartsOutcome::NotWanted));
    assert!(manager.code_item(&code_id()).bad_senders().is_empty());
    let delivered = manager.manager.on_parts_received(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_with_a_bad_signature_blames_no_one_and_the_holders_code_is_still_delivered() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);
    let id = SpiceDataIdentifier::ContractCode {
        block_hash: needing.block_hash,
        shard_id: needing.shard_id,
        code_hash: code_hash(),
    };
    let body = SpiceDataBody::Blob { bytes: b"other bytes".as_slice().into() };
    let forged = SpicePartialData::new(id, body, &other_key_signer(&holder));

    assert_matches!(manager.manager.on_parts_received(forged), Err(SenderFault::InvalidSignature));
    assert!(manager.code_item(&code_id()).bad_senders().is_empty());
    let delivered = manager.manager.on_parts_received(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_under_a_coded_id_or_parts_under_a_code_id_is_a_kind_mismatch() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);
    let wire_id = SpiceDataIdentifier::ContractCode {
        block_hash: needing.block_hash,
        shard_id: needing.shard_id,
        code_hash: code_hash(),
    };
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let coded = SpicePartialData::new(
        wire_id,
        SpiceDataBody::Coded { commitment, parts: parts[..1].to_vec() },
        &create_test_signer(holder.as_str()),
    );

    assert_matches!(manager.manager.on_parts_received(coded), Err(SenderFault::KindMismatch));
    assert!(manager.code_item(&code_id()).bad_senders().is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_from_a_sender_not_producing_the_named_chunk_is_not_wanted() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&shard_producer(0, 1)]);

    let result =
        manager.manager.on_parts_received(blob_from(&shard_producer(1, 1), &needing, CODE));

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
    assert!(manager.is_tracking(&code_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_naming_a_shard_outside_the_epoch_layout_is_not_wanted_and_blames_no_one() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&needing, &[&holder]);
    let outside_layout = chunk(&blocks[0], 42);

    let result = manager.manager.on_parts_received(blob_from(&holder, &outside_layout, CODE));

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
    assert!(manager.code_item(&code_id()).bad_senders().is_empty());
    let delivered = manager.manager.on_parts_received(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_needed_by_a_higher_chunk_outlives_the_lower_chunks_expiry() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let _ = manager.need_code(&lower, &[&shard_producer(0, 1)]);
    let _ = manager.need_code(&higher, &[&shard_producer(1, 1)]);
    // The lower chunk's need, re-sent on a later block.
    let _ = manager.need_code(&lower, &[]);

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });
    assert!(manager.is_tracking(&code_id()));

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[2].header().height(),
    });
    assert!(!manager.is_tracking(&code_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_holder_keeps_its_executed_chunk_when_the_anchor_moves_up() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&holder]);
    let _ = manager.need_code(&higher, &[]);

    let pulls = manager.code_pulls_after_timeouts(&higher, 2);

    assert_eq!(pulls, vec![(holder.clone(), lower.clone()), (holder, lower)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_holder_moves_to_a_higher_chunk_once_it_sends_accesses_for_it() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&holder]);
    let _ = manager.need_code(&higher, &[]);

    assert!(manager.send_accesses(accesses_from(&holder, &higher)).is_empty());
    let pulls = manager.code_pulls_after_timeouts(&higher, 1);

    assert_eq!(pulls, vec![(holder, higher)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_holder_known_at_a_higher_chunk_is_not_moved_down_by_a_lower_one() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&higher, &[&holder]);
    let _ = manager.need_code(&lower, &[&holder]);

    let pulls = manager.code_pulls_after_timeouts(&lower, 1);

    assert_eq!(pulls, vec![(holder, higher)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_holder_whose_chunk_falls_below_the_lowest_needed_height_is_no_longer_asked() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[2], 0));
    let (lower_holder, higher_holder) = (shard_producer(0, 1), shard_producer(0, 2));
    let _ = manager.need_code(&lower, &[&lower_holder]);
    let _ = manager.need_code(&higher, &[&higher_holder]);

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });
    let pulls = manager.code_pulls_after_timeouts(&higher, 3);

    assert_eq!(pulls, vec![(higher_holder, higher); 3]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_pull_to_a_holder_on_another_shard_than_the_anchor_claims_the_holders_chunk() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let lower_holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&lower_holder]);
    manager.clock.advance(PullConfig::default().request_timeout);

    // The anchor moves to shard 1, whose producers do not include the shard 0 holder.
    let pulls = code_pulls(manager.need_code(&higher, &[]));

    assert_eq!(pulls, BTreeMap::from([(lower_holder.clone(), lower.clone())]));
    let answer = manager.manager.on_parts_received(blob_from(&lower_holder, &lower, CODE));
    assert_matches!(answer, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_expires_with_the_witness_kinds_lowest_needed_height() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&shard_producer(0, 1)]);

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });

    manager.assert_forgotten(&code_id());
    assert!(manager.need_code(&needing, &[&shard_producer(0, 1)]).is_empty());
    assert!(!manager.is_tracking(&code_id()), "a need below the lowest needed height is refused");
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_fork_chunks_need_does_not_recreate_its_pruned_item() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let fork = process_block_at(&mut chain, &blocks[0], blocks[1].header().height() + 1);
    let canonical = process_block_at(&mut chain, &blocks[1], blocks[1].header().height() + 2);
    let mut manager = TestManager::new(&chain);
    let fork_chunk = chunk(&fork, 0);
    let _ = manager.need_code(&fork_chunk, &[&shard_producer(0, 1)]);
    assert!(manager.is_tracking(&code_id()));

    manager.set_final_head(&canonical);
    manager.manager.on_final_head(canonical.header().height());
    manager.assert_forgotten(&code_id());

    assert!(manager.need_code(&fork_chunk, &[&shard_producer(0, 1)]).is_empty());
    assert!(!manager.is_tracking(&code_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_need_refused_for_a_fork_leaves_a_waiting_chunk_to_recreate_the_item_with_its_holders() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let fork = process_block_at(&mut chain, &blocks[0], blocks[1].header().height() + 1);
    let canonical = process_block_at(&mut chain, &blocks[1], blocks[1].header().height() + 2);
    let mut manager = TestManager::new(&chain);
    let waiting = chunk(&blocks[0], 0);
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&waiting, &[&holder]);
    let _ = manager.need_code(&chunk(&fork, 0), &[]);
    manager.set_final_head(&canonical);
    manager.manager.on_final_head(canonical.header().height());
    assert!(!manager.is_tracking(&code_id()), "the item followed its anchor onto the fork");

    // The validator re-sends the waiting chunk's need on the next block; the manager kept the
    // chunk's holders.
    let pulls = code_pulls(manager.need_code(&waiting, &[]));

    assert_eq!(pulls, BTreeMap::from([(holder, waiting)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_from_a_producer_not_known_as_a_holder_is_delivered() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (holder, other) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);

    let result = manager.manager.on_parts_received(blob_from(&other, &needing, CODE));

    assert_matches!(result, Ok(PartsOutcome::Decoded(Decoded::ContractCode(hash, _))) if hash == code_hash());
    manager.assert_forgotten(&code_id());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn releasing_the_anchor_chunk_removes_its_code_and_the_waiting_chunks_next_need_recreates_it() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&holder]);
    let _ = manager.need_code(&higher, &[]);

    let release = CodeNeedChange::NoLongerNeeded;
    let _ = manager.manager.on_contract_code_needs(higher, release, manager.clock.now());
    manager.assert_forgotten(&code_id());

    let pulls = code_pulls(manager.need_code(&lower, &[]));
    assert_eq!(pulls, BTreeMap::from([(holder, lower)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn releasing_a_chunk_that_is_not_the_anchor_keeps_the_code_item() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let _ = manager.need_code(&lower, &[]);
    let _ = manager.need_code(&higher, &[]);

    let release = CodeNeedChange::NoLongerNeeded;
    let _ = manager.manager.on_contract_code_needs(lower, release, manager.clock.now());
    assert!(manager.is_tracking(&code_id()));

    let holder = shard_producer(0, 1);
    let pulls = code_pulls(manager.send_accesses(accesses_from(&holder, &higher)));
    assert_eq!(pulls, BTreeMap::from([(holder, higher)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn every_needed_hash_is_requested_and_no_request_exceeds_the_code_entry_limit() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let hashes: HashSet<CodeHash> = (0..6u8).map(|index| CodeHash(hash(&[index]))).collect();
    let signer = create_test_signer(shard_producer(0, 1).as_str());
    let accesses = SpiceChunkContractAccesses::new(needing.clone(), hashes.clone(), &signer);
    assert!(manager.send_accesses(accesses).is_empty());
    let change = CodeNeedChange::Needed { hashes: hashes.clone() };

    let requests = manager.manager.on_contract_code_needs(needing, change, manager.clock.now());

    assert!(requests.iter().all(|request| request.wants.len() <= MAX_REQUESTED_CODES));
    let requested: HashSet<CodeHash> = requests
        .into_iter()
        .flat_map(|request| request.wants.into_keys())
        .map(|id| match id.data_id() {
            DataId::ContractCode(code_hash) => code_hash,
            other => panic!("not a code id: {other:?}"),
        })
        .collect();
    assert_eq!(requested, hashes);
}

/// A witness for `block`'s chunk of shard 0 that decodes but is not the honest one.
fn fake_witness_data(block: &Block) -> SpiceData {
    SpiceData::StateWitness(Box::new(SpiceChunkStateWitness::new(
        chunk(block, 0),
        PartialState::TrieValues(Vec::new()),
        HashMap::new(),
        hash(b"fake"),
        Vec::new(),
        BTreeSet::new(),
        None,
    )))
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_is_pulled_from_the_producers_of_every_decoded_witness_commitment() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = validator_manager(&chain, &blocks[0]);
    let id = witness_id(&blocks[0], 0);
    let needing = chunk(&blocks[0], 0);
    manager.on_block_processed(&blocks[0]);
    manager.deliver(&producers()[0], &id, &fake_witness_data(&blocks[0]));
    manager.deliver(&producers()[1], &id, &witness_data(&blocks[0], 0));

    let mut asked: HashSet<AccountId> =
        code_pulls(manager.need_code(&needing, &[])).into_keys().collect();
    asked.extend(manager.code_pulls_after_timeouts(&needing, 1).into_iter().map(|(p, _)| p));

    assert_eq!(asked, HashSet::from([producers()[0].clone(), producers()[1].clone()]));
}
