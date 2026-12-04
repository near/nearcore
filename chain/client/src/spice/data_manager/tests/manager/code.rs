use super::*;
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::SpiceDataBody;
use near_primitives::stateless_validation::contract_distribution::{CodeBytes, CodeHash};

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

impl TestManager {
    fn need_code(&mut self, chunk: &SpiceChunkId, holders: &[&AccountId]) -> Vec<PullRequest> {
        let change = CodeNeedChange::Needed {
            hashes: HashSet::from([code_hash()]),
            holders: holders.iter().map(|holder| (*holder).clone()).collect(),
        };
        self.manager.on_contract_code_needs(chunk.clone(), change, self.clock.now())
    }
}

/// The code requests, as `producer -> claimed chunk`.
fn code_pulls(requests: Vec<PullRequest>) -> BTreeMap<AccountId, SpiceChunkId> {
    requests
        .into_iter()
        .filter_map(|request| {
            let (producer, wants) = request.into_wire();
            wants.into_iter().find_map(|(id, ordinals)| match id {
                SpiceDataIdentifier::ContractCode { block_hash, shard_id, code_hash: hash } => {
                    assert_eq!(hash, code_hash());
                    assert_eq!(ordinals, BTreeSet::from([0]));
                    Some((producer.clone(), SpiceChunkId { block_hash, shard_id }))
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

    assert_eq!(pulls, BTreeMap::from([(holder.clone(), needing)]));
    assert_eq!(manager.pulling_from(&code_id()), HashSet::from([holder]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_need_with_no_holder_pulls_nothing_until_a_need_adds_one() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);

    assert!(manager.need_code(&needing, &[]).is_empty());
    assert!(manager.is_tracking(&code_id()));

    let holder = shard_producer(0, 2);
    let pulls = code_pulls(manager.need_code(&needing, &[&holder]));
    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_resent_need_pulls_nothing_within_the_timeout_and_the_next_holder_after_it() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let holders = [shard_producer(0, 1), shard_producer(0, 2)];
    let first = code_pulls(manager.need_code(&needing, &[&holders[0], &holders[1]]));
    let asked: Vec<AccountId> = first.into_keys().collect();
    assert_eq!(asked.len(), 1, "one request at a time");

    assert!(manager.need_code(&needing, &[&holders[0], &holders[1]]).is_empty());

    manager.clock.advance(PullConfig::default().request_timeout);
    let second: Vec<AccountId> =
        code_pulls(manager.need_code(&needing, &[&holders[0], &holders[1]])).into_keys().collect();
    assert_eq!(second.len(), 1);
    assert_ne!(second, asked, "the holder never asked goes first");
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_need_returns_no_receipt_proof_pulls_even_when_they_are_due() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let source = manager.certified_chunk(&blocks[0], 0);
    let proof = DataId::ReceiptProof(ReceiptProofId { source, to_shard: ShardId::new(1) });
    assert!(!wants_for(manager.need(1, &[proof_source(&proof)]), &proof).is_empty());
    manager.clock.advance(PullConfig::default().request_timeout);

    let requests = manager.need_code(&chunk(&blocks[0], 0), &[&shard_producer(0, 1)]);

    assert!(requests.iter().all(|request| request.wants.keys().all(|id| id == &code_id())));
    assert!(!requests.is_empty());
}

fn proof_source(id: &DataId) -> SpiceChunkId {
    id.producing_chunk().unwrap().clone()
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_hashing_to_its_id_is_delivered_and_its_item_removed() {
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
    manager.assert_forgotten(&code_id());
    // A later copy finds no item.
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
    let item = manager.item(&code_id()).blob().unwrap();
    assert_eq!(item.bad_senders(), &HashSet::from([liar.clone()]));
    assert_eq!(item.anchor, needing);
    for _ in 0..3 {
        manager.clock.advance(PullConfig::default().request_timeout);
        let pulls = code_pulls(manager.need_code(&needing, &[]));
        assert!(!pulls.contains_key(&liar), "{pulls:?}");
    }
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
    assert!(manager.item(&code_id()).blob().unwrap().bad_senders().is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_from_a_sender_not_producing_the_named_chunk_is_not_a_producer() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&shard_producer(0, 1)]);

    let result =
        manager.manager.on_parts_received(blob_from(&shard_producer(1, 1), &needing, CODE));

    assert_matches!(result, Err(SenderFault::NotAProducer));
    assert!(manager.is_tracking(&code_id()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn no_longer_needed_removes_only_the_code_anchored_at_the_chunk() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let _ = manager.need_code(&lower, &[&shard_producer(0, 1)]);
    let _ = manager.need_code(&higher, &[]);

    let _ = manager.manager.on_contract_code_needs(
        lower,
        CodeNeedChange::NoLongerNeeded,
        manager.clock.now(),
    );
    assert!(manager.is_tracking(&code_id()), "the item is anchored at the higher chunk");

    let _ = manager.manager.on_contract_code_needs(
        higher,
        CodeNeedChange::NoLongerNeeded,
        manager.clock.now(),
    );
    manager.assert_forgotten(&code_id());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn the_anchor_moves_only_up_and_holders_keep_their_chunk() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let lower_holder = shard_producer(0, 1);
    let higher_holder = shard_producer(1, 1);
    let _ = manager.need_code(&lower, &[&lower_holder]);
    let _ = manager.need_code(&higher, &[&higher_holder]);
    let _ = manager.need_code(&lower, &[]);

    let item = manager.item(&code_id());
    assert_eq!(item.height, blocks[1].header().height());
    let blob = item.blob().unwrap();
    assert_eq!(blob.anchor, higher);
    assert_eq!(
        blob.holders,
        HashMap::from([(lower_holder, lower), (higher_holder, higher.clone())])
    );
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

    // The validator re-sends the waiting chunk's need, with its holders, on the next block.
    let pulls = code_pulls(manager.need_code(&waiting, &[&holder]));

    assert_eq!(pulls, BTreeMap::from([(holder, waiting)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn six_code_items_for_one_holder_are_packed_into_requests_of_four_and_two() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let change = CodeNeedChange::Needed {
        hashes: (0..6u8).map(|index| CodeHash(hash(&[index]))).collect(),
        holders: HashSet::from([shard_producer(0, 1)]),
    };

    let requests =
        manager.manager.on_contract_code_needs(chunk(&blocks[0], 0), change, manager.clock.now());

    let sizes: Vec<usize> = requests.iter().map(|request| request.wants.len()).sorted().collect();
    assert_eq!(sizes, vec![2, MAX_REQUESTED_CODES]);
}
