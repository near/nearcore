use super::witnesses::validator_manager;
use super::*;
use crate::spice::data_manager::orphans::{
    MIN_PARKED_ACCESSES_CHARGE, PARKED_BLOCK_MAX_AGE, sender_budget,
};
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::{SpiceCodeId, SpiceDataContent};
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, SpiceChunkContractAccesses,
};

const CODE: &[u8] = b"contract code";

fn code_hash() -> CodeHash {
    CodeHash(hash(CODE))
}

/// The item for the code `chunk` misses.
fn code_id(chunk: &SpiceChunkId) -> DataId {
    DataId::ContractCode { chunk: chunk.clone(), code_hash: code_hash() }
}

/// The chunk of `shard` in `block`.
fn chunk(block: &Block, shard: u64) -> SpiceChunkId {
    SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(shard) }
}

/// The chunk of shard 0 in a block that never arrives.
fn never_arriving_chunk(index: u64) -> SpiceChunkId {
    SpiceChunkId { block_hash: hash(&index.to_le_bytes()), shard_id: ShardId::new(0) }
}

/// `bytes` sent as the code about `chunk`.
fn code_content(chunk: &SpiceChunkId, bytes: &[u8]) -> SpiceDataContent {
    let id = SpiceCodeId {
        block_hash: chunk.block_hash,
        shard_id: chunk.shard_id,
        code_hash: code_hash(),
    };
    SpiceDataContent::ContractCode { id, bytes: bytes.into() }
}

/// The code `sender` sends about `chunk`, signed by its test signer.
fn blob_from(sender: &AccountId, chunk: &SpiceChunkId, bytes: &[u8]) -> SpicePartialData {
    SpicePartialData::new(code_content(chunk, bytes), &create_test_signer(sender.as_str()))
}

/// The contract accesses `sender` signs for `chunk`, listing the code.
fn accesses_from(sender: &AccountId, chunk: &SpiceChunkId) -> SpiceChunkContractAccesses {
    let signer = create_test_signer(sender.as_str());
    SpiceChunkContractAccesses::new(chunk.clone(), HashSet::from([code_hash()]), &signer)
}

/// A block after the last of `blocks`, not processed yet.
fn next_block(chain: &Chain, blocks: &[Arc<Block>]) -> Arc<Block> {
    let last = blocks.last().unwrap();
    build_block_at(chain, last, last.header().height() + 1)
}

fn process(chain: &mut Chain, block: &Arc<Block>) {
    process_block_sync(
        chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
}

impl TestManager {
    /// `accesses` checked by the wire module of this node.
    fn verify_accesses(
        &self,
        accesses: SpiceChunkContractAccesses,
    ) -> Result<Authenticated<ContractAccesses>, WireError> {
        wire(&self.manager.chain_store, &self.manager.epoch_manager)
            .verify_contract_accesses(accesses)
    }

    /// What the manager makes of `accesses`, and the pull requests it issues on them.
    fn send_accesses(
        &mut self,
        accesses: SpiceChunkContractAccesses,
    ) -> Result<(ContractAccessesOutcome, Vec<PullRequest>), SenderFault> {
        let accesses = self.verify_accesses(accesses).expect("the test accesses are signed");
        let output = self.manager.on_contract_accesses(accesses, self.clock.now())?;
        Ok((output.outcome, output.pull_requests))
    }

    /// The pull requests issued on `accesses` from a producer of a known block's chunk.
    fn send_holder_accesses(&mut self, accesses: SpiceChunkContractAccesses) -> Vec<PullRequest> {
        let (outcome, pull_requests) =
            self.send_accesses(accesses).expect("the test accesses come from a producer");
        assert_matches!(outcome, ContractAccessesOutcome::FromProducer(_));
        pull_requests
    }

    /// Hands `data`, whose bytes do not hash to its id, to the manager.
    fn receive_mismatched_blob(&mut self, data: SpicePartialData) {
        assert_matches!(self.manager.receive(data), Err(SenderFault::CodeHashMismatch));
    }

    /// Hands `blocks` to the manager as processed.
    fn mark_processed(&mut self, blocks: &[Arc<Block>]) {
        for block in blocks {
            let _ = self.manager.on_block_processed(block.hash(), self.clock.now());
        }
    }

    /// The accesses released for the chunks of `block`, processed now.
    fn producer_accesses_on_processed(&mut self, block: &Block) -> Vec<AccountId> {
        let output = self.manager.on_block_processed(block.hash(), self.clock.now());
        output
            .handed_over
            .producer_accesses
            .iter()
            .map(|accesses| accesses.sender().clone())
            .collect()
    }

    /// The pulls of `holders`' contract accesses for `chunk`, then of the chunk's need for the
    /// code.
    fn need_code(&mut self, chunk: &SpiceChunkId, holders: &[&AccountId]) -> Vec<PullRequest> {
        let mut requests = Vec::new();
        for holder in holders {
            let (_, pull_requests) = self
                .send_accesses(accesses_from(holder, chunk))
                .expect("the test accesses come from a producer");
            requests.extend(pull_requests);
        }
        let change = CodeNeedChange::Missing { hashes: HashSet::from([code_hash()]) };
        requests.extend(self.manager.on_contract_code_needs(
            chunk.clone(),
            change,
            self.clock.now(),
        ));
        requests
    }
}

impl TestManager {
    /// Whether any chunk's item for the code is tracked.
    fn tracks_code(&self) -> bool {
        self.manager.items.ids_in(..).any(|(_, id)| {
            matches!(id, DataId::ContractCode { code_hash: hash, .. } if hash == code_hash())
        })
    }

    /// Asserts no item and no pull is left for the code.
    fn assert_code_forgotten(&self) {
        assert!(!self.tracks_code());
        assert!(!self.manager.pulls.holds_code_state(&code_hash()));
    }

    /// The pulls on the validator's confirmation that it stored the code, after which each chunk
    /// in `needs` misses exactly its hashes.
    fn confirm_code_stored(&mut self, needs: &[(&SpiceChunkId, &[CodeHash])]) -> Vec<PullRequest> {
        let needs = needs
            .iter()
            .map(|(chunk, hashes)| ((*chunk).clone(), hashes.iter().cloned().collect()))
            .collect();
        self.manager.on_contract_code_stored(code_hash(), needs, self.clock.now())
    }

    /// The code pulls of `rounds` repeated needs of `chunk`, each after a request timeout.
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

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_from_a_producer_of_a_known_blocks_chunk_are_passed_on() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let producer = shard_producer(0, 1);

    let outcome = manager.send_accesses(accesses_from(&producer, &chunk(&blocks[0], 0)));

    assert_matches!(
        outcome,
        Ok((ContractAccessesOutcome::FromProducer(accesses), _)) if *accesses.sender() == producer
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_from_a_validator_not_producing_a_known_blocks_chunk_are_its_fault() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let other_shards_producer = shard_producer(1, 0);

    let outcome =
        manager.send_accesses(accesses_from(&other_shards_producer, &chunk(&blocks[0], 0)));

    assert_matches!(outcome, Err(SenderFault::NotAProducer));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_for_a_block_not_known_yet_are_released_once_per_sender_when_it_is_processed() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let unknown = next_block(&chain, &blocks);
    let producer = shard_producer(0, 1);

    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::Parked, _))
    );
    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::NotWanted, _))
    );
    process(&mut chain, &unknown);

    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![producer]);
}

/// Accesses for an unknown block are parked from the producers of the header head's epochs, and
/// handed over only from the producers of their block's epoch. The other senders are at fault.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parked_accesses_from_a_sender_not_producing_the_chunk_are_its_fault_when_the_block_arrives() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let sender = shard_producer(1, 0);
    move_header_head_to_epoch_where_producing_shard_0(&chain, &sender);
    let unknown = next_block(&chain, &blocks);
    assert_matches!(
        manager.send_accesses(accesses_from(&sender, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::Parked, _))
    );
    process(&mut chain, &unknown);

    let output = manager.manager.on_block_processed(unknown.hash(), manager.clock.now());

    assert!(output.handed_over.producer_accesses.is_empty());
    assert_matches!(
        output.handed_over.sender_faults.as_slice(),
        [ParkedSenderFault {
            message: ParkedMessage::ContractAccesses(parked_chunk),
            sender: faulty,
            fault: SenderFault::NotAProducer,
        }] if *faulty == sender && *parked_chunk == chunk(&unknown, 0)
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_for_an_unknown_block_are_parked_from_producers_of_the_header_heads_epochs() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let sender = shard_producer(1, 0);
    let unknown = next_block(&chain, &blocks);
    let send = |manager: &mut TestManager| {
        manager.send_accesses(accesses_from(&sender, &chunk(&unknown, 0)))
    };
    assert_matches!(send(&mut manager), Ok((ContractAccessesOutcome::NotWanted, _)));

    move_header_head_to_epoch_where_producing_shard_0(&chain, &sender);

    assert_matches!(send(&mut manager), Ok((ContractAccessesOutcome::Parked, _)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_for_an_unknown_block_from_a_sender_producing_the_shard_in_neither_header_head_epoch_are_not_wanted()
 {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let other_shards_producer = shard_producer(1, 0);
    let unknown = next_block(&chain, &blocks);

    let outcome = manager.send_accesses(accesses_from(&other_shards_producer, &chunk(&unknown, 0)));

    assert_matches!(outcome, Ok((ContractAccessesOutcome::NotWanted, _)));
    process(&mut chain, &unknown);
    let output = manager.manager.on_block_processed(unknown.hash(), manager.clock.now());
    assert!(output.handed_over.producer_accesses.is_empty());
    assert!(output.handed_over.sender_faults.is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn one_sender_parking_accesses_for_many_blocks_does_not_displace_another_senders_accesses() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let producer = shard_producer(0, 1);
    let flooder = shard_producer(0, 2);
    let unknown = next_block(&chain, &blocks);
    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::Parked, _))
    );
    for index in 0..64 {
        assert_matches!(
            manager.send_accesses(accesses_from(&flooder, &never_arriving_chunk(index))),
            Ok((ContractAccessesOutcome::Parked, _))
        );
    }
    process(&mut chain, &unknown);

    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![producer]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_sender_over_its_budget_has_new_accesses_not_wanted_and_earlier_ones_released_when_the_block_is_processed()
 {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let producer = shard_producer(0, 1);
    let unknown = next_block(&chain, &blocks);
    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::Parked, _))
    );
    // Parts for shard 0 that leave less room than one more accesses message.
    let (commitment, parts) = encode_to_wire(&encoder(), &receipt_data(0, 1));
    let mut filler = parts[0].clone();
    filler.part =
        vec![0; (sender_budget(TOTAL_PARTS) - 2 * MIN_PARKED_ACCESSES_CHARGE + 1) as usize]
            .into_boxed_slice();
    filler.merkle_proof = vec![];
    let unknown_item =
        DataId::receipt_proof(hash(b"unknown block"), ShardId::new(0), ShardId::new(1));
    let result = manager.manager.receive_from(&producer, &unknown_item, &commitment, vec![filler]);
    assert_matches!(result, Ok(PartsOutcome::Collecting));

    let outcome = manager.send_accesses(accesses_from(&producer, &never_arriving_chunk(0)));

    assert_matches!(outcome, Ok((ContractAccessesOutcome::NotWanted, _)));
    process(&mut chain, &unknown);
    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![producer]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_need_for_a_chunk_whose_block_header_is_not_stored_tracks_nothing() {
    let (chain, _blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let chunk = never_arriving_chunk(0);
    let change = CodeNeedChange::Missing { hashes: HashSet::from([code_hash()]) };

    let requests =
        manager.manager.on_contract_code_needs(chunk.clone(), change, manager.clock.now());

    assert!(requests.is_empty());
    assert!(!manager.is_tracking(&code_id(&chunk)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn parked_accesses_are_dropped_once_the_final_head_advances_by_the_age_limit() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let producer = shard_producer(0, 1);
    let unknown = next_block(&chain, &blocks);
    manager.set_final_head(&blocks[0]);
    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::Parked, _))
    );
    process(&mut chain, &unknown);
    let mut aged = Tip::from_header(blocks[1].header());
    aged.height = blocks[0].header().height() + PARKED_BLOCK_MAX_AGE;
    let mut store_update = manager.store.store_update();
    store_update.chain_store_update().set_final_head(&aged);
    store_update.commit();
    manager.on_block_processed(&blocks[1]);

    assert!(manager.producer_accesses_on_processed(&unknown).is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_producers_repeated_accesses_for_a_chunk_are_not_passed_on_again_but_another_producers_are() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let first = shard_producer(0, 1);
    let second = shard_producer(0, 2);
    let target = chunk(&blocks[0], 0);

    let first_outcome = manager.send_accesses(accesses_from(&first, &target));
    let repeated_outcome = manager.send_accesses(accesses_from(&first, &target));
    let second_outcome = manager.send_accesses(accesses_from(&second, &target));

    assert_matches!(first_outcome, Ok((ContractAccessesOutcome::FromProducer(_), _)));
    assert_matches!(repeated_outcome, Ok((ContractAccessesOutcome::NotWanted, _)));
    assert_matches!(
        second_outcome,
        Ok((ContractAccessesOutcome::FromProducer(accesses), _)) if *accesses.sender() == second
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_holders_repeated_accesses_issue_no_pulls_even_after_a_request_timeout() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let first = code_pulls(manager.need_code(&needing, &[&holder]));
    assert_eq!(first, BTreeMap::from([(holder.clone(), needing.clone())]));

    manager.clock.advance(PullConfig::default().request_timeout);
    let repeated = manager.send_accesses(accesses_from(&holder, &needing));

    assert_matches!(repeated, Ok((ContractAccessesOutcome::NotWanted, requests)) if requests.is_empty());
}

/// The code hashes `requests` ask for, in order.
fn requested_code(requests: Vec<PullRequest>) -> Vec<CodeHash> {
    requests
        .into_iter()
        .flat_map(|request| {
            assert!(request.wants.is_empty(), "not a code request: {request:?}");
            request.codes
        })
        .map(|id| id.code_hash)
        .collect()
}

/// The code requests, as `producer -> claimed chunk`.
fn code_pulls(requests: Vec<PullRequest>) -> BTreeMap<AccountId, SpiceChunkId> {
    requests
        .into_iter()
        .filter_map(|request| {
            let PullRequest { producer, wants: _, codes } = request;
            codes.into_iter().next().map(|id| {
                assert_eq!(id.code_hash, code_hash());
                (producer.clone(), id.chunk)
            })
        })
        .collect()
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_below_the_witness_lowest_needed_height_are_not_wanted_after_their_chunk_is_pruned() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let first = shard_producer(0, 1);
    let second = shard_producer(0, 2);
    let (below, kept) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    for target in [&below, &kept] {
        assert_matches!(
            manager.send_accesses(accesses_from(&first, target)),
            Ok((ContractAccessesOutcome::FromProducer(_), _))
        );
    }

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });

    assert_matches!(
        manager.send_accesses(accesses_from(&first, &below)),
        Ok((ContractAccessesOutcome::NotWanted, _))
    );
    assert_matches!(
        manager.send_accesses(accesses_from(&second, &below)),
        Ok((ContractAccessesOutcome::NotWanted, _))
    );
    assert_matches!(
        manager.send_accesses(accesses_from(&second, &kept)),
        Ok((ContractAccessesOutcome::FromProducer(_), _))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_released_from_parking_are_not_passed_on_again_when_their_sender_resends_them() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let unknown = next_block(&chain, &blocks);
    let producer = shard_producer(0, 1);
    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok((ContractAccessesOutcome::Parked, _))
    );
    process(&mut chain, &unknown);
    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![producer.clone()]);

    let outcome = manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0)));

    assert_matches!(outcome, Ok((ContractAccessesOutcome::NotWanted, _)));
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
    assert!(manager.send_holder_accesses(accesses_from(&later, &needing)).is_empty());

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
    assert!(manager.is_tracking(&code_id(&needing)));

    let holder = shard_producer(0, 2);
    let pulls = code_pulls(manager.send_holder_accesses(accesses_from(&holder, &needing)));
    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_for_a_block_not_known_yet_are_released_and_make_a_holder_once_it_is_processed() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let unknown = next_block(&chain, &blocks);
    let needing = chunk(&unknown, 0);
    let holder = shard_producer(0, 1);
    assert_matches!(
        manager.send_accesses(accesses_from(&holder, &needing)),
        Ok((ContractAccessesOutcome::Parked, pull_requests)) if pull_requests.is_empty()
    );
    process(&mut chain, &unknown);

    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![holder.clone()]);
    let pulls = code_pulls(manager.need_code(&needing, &[]));
    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_for_an_unknown_block_from_a_producer_only_of_the_header_heads_next_epoch_are_parked() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let sender = shard_producer(1, 0);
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
    let unknown = next_block(&chain, &blocks);

    let outcome = manager.send_accesses(accesses_from(&sender, &chunk(&unknown, 0)));

    assert_matches!(outcome, Ok((ContractAccessesOutcome::Parked, _)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_signed_with_a_key_other_than_the_producers_are_rejected_and_make_no_holder() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let producer = shard_producer(0, 1);
    let forged = SpiceChunkContractAccesses::new(
        needing.clone(),
        HashSet::from([code_hash()]),
        &other_key_signer(&producer),
    );

    assert_matches!(
        manager.verify_accesses(forged),
        Err(WireError::Rejected(Rejected::InvalidSignature))
    );
    assert!(manager.need_code(&needing, &[]).is_empty());
}

/// A delivery confirmation replaces the needs of each chunk it lists, and its pulls are returned.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_delivery_confirmation_replaces_the_needs_of_the_chunks_it_lists() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);
    let delivered = CodeHash(hash(b"delivered"));

    let none_missing = vec![(needing.clone(), HashSet::new())];
    let pulls = manager.manager.on_contract_code_stored(
        delivered.clone(),
        none_missing,
        manager.clock.now(),
    );
    assert_matches!(pulls.as_slice(), []);
    assert!(!manager.is_tracking(&code_id(&needing)));

    manager.clock.advance(PullConfig::default().request_timeout);
    let code_missing = vec![(needing.clone(), HashSet::from([code_hash()]))];
    let pulls =
        manager.manager.on_contract_code_stored(delivered, code_missing, manager.clock.now());

    assert_eq!(code_pulls(pulls), BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_hashing_to_its_id_is_delivered_and_a_late_answer_for_it_is_already_settled() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);

    let result = manager.manager.receive(blob_from(&holder, &needing, CODE));

    assert_matches!(
        result,
        Ok(PartsOutcome::Decoded(Decoded::ContractCode(code)))
            if code.code_hash() == &code_hash() && &*code.clone().into_bytes() == CODE
    );
    let late = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(late, Ok(PartsOutcome::AlreadySettled));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_answer_after_the_delivery_is_confirmed_is_not_wanted() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);
    let delivered = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));

    assert!(manager.confirm_code_stored(&[(&needing, &[])]).is_empty());

    manager.assert_code_forgotten();
    let late = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(late, Ok(PartsOutcome::NotWanted));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_bytes_not_hashing_to_their_id_are_a_sender_fault_even_for_untracked_code() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let liar = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);

    let result = manager.manager.receive(blob_from(&liar, &needing, b"other bytes"));

    assert!(!manager.tracks_code());
    assert_matches!(result, Err(SenderFault::CodeHashMismatch));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_sender_of_bytes_not_hashing_to_the_id_is_not_asked_again_for_that_code() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    manager.mark_processed(&blocks);
    let (liar, honest) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&liar, &honest]);

    manager.receive_mismatched_blob(blob_from(&liar, &needing, b"other bytes"));
    let pulls = manager.code_pulls_after_timeouts(&needing, 3);

    assert_eq!(pulls, vec![(honest, needing); 3]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_sender_of_bad_code_bytes_is_not_asked_again_after_the_code_item_is_recreated() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    manager.mark_processed(&blocks);
    let (first, second) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let (liar, honest) = (shard_producer(0, 1), shard_producer(0, 2));
    let _ = manager.need_code(&first, &[&liar]);
    manager.receive_mismatched_blob(blob_from(&liar, &first, b"other bytes"));
    let release = CodeNeedChange::NoLongerNeeded;
    let _ = manager.manager.on_contract_code_needs(first, release, manager.clock.now());
    assert!(!manager.tracks_code());

    let _ = manager.need_code(&second, &[&liar, &honest]);
    let pulls = manager.code_pulls_after_timeouts(&second, 3);

    assert_eq!(pulls, vec![(honest, second); 3]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_bad_code_sender_is_asked_again_once_certification_passes_the_highest_processed_height_at_its_fault()
 {
    let (mut chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    manager.mark_processed(&blocks);
    let lower = chunk(&blocks[0], 0);
    let liar = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&liar]);
    manager.receive_mismatched_blob(blob_from(&liar, &lower, b"other bytes"));
    let later = next_block(&chain, &blocks);
    process(&mut chain, &later);

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: later.header().height(),
    });
    let pulls = code_pulls(manager.need_code(&chunk(&later, 0), &[&liar]));

    assert_eq!(pulls, BTreeMap::from([(liar, chunk(&later, 0))]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_bad_code_sender_stays_excluded_at_every_chunk_known_when_it_sent_bad_bytes() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    manager.mark_processed(&blocks);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[2], 0));
    let (liar, honest) = (shard_producer(0, 1), shard_producer(0, 2));
    let _ = manager.need_code(&lower, &[&liar]);
    manager.receive_mismatched_blob(blob_from(&liar, &lower, b"other bytes"));

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });
    let mut pulls: Vec<_> =
        code_pulls(manager.need_code(&higher, &[&liar, &honest])).into_iter().collect();
    pulls.extend(manager.code_pulls_after_timeouts(&higher, 2));

    assert_eq!(pulls, vec![(honest, higher); 3]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_bad_code_answer_frees_the_code_for_another_source_at_once() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    manager.mark_processed(&blocks);
    let (liar, honest) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.send_holder_accesses(accesses_from(&liar, &needing));
    let first = code_pulls(manager.need_code(&needing, &[]));
    assert_eq!(first, BTreeMap::from([(liar.clone(), needing.clone())]));
    let _ = manager.send_holder_accesses(accesses_from(&honest, &needing));

    manager.receive_mismatched_blob(blob_from(&liar, &needing, b"other bytes"));
    let next = code_pulls(manager.need_code(&needing, &[]));

    assert_eq!(next, BTreeMap::from([(honest, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_bad_code_sender_not_asked_is_recorded_while_the_code_is_pulled() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    manager.mark_processed(&blocks);
    let (liar, honest) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&honest]);

    manager.receive_mismatched_blob(blob_from(&liar, &needing, b"other bytes"));
    assert!(manager.send_holder_accesses(accesses_from(&liar, &needing)).is_empty());
    let pulls = manager.code_pulls_after_timeouts(&needing, 3);

    assert_eq!(pulls, vec![(honest, needing); 3]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_bad_code_sender_of_untracked_code_is_not_recorded() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let liar = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);

    manager.receive_mismatched_blob(blob_from(&liar, &needing, b"other bytes"));
    let pulls = code_pulls(manager.need_code(&needing, &[&liar]));

    assert_eq!(pulls, BTreeMap::from([(liar, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_oversized_blob_is_rejected_before_its_signature_and_blames_no_one() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);
    let oversized = vec![0; MAX_CONTRACT_SIZE as usize + 1];
    let forged =
        SpicePartialData::new(code_content(&needing, &oversized), &other_key_signer(&holder));

    assert_matches!(
        manager.manager.verify(forged),
        Err(WireError::Rejected(Rejected::SizeOutOfBounds))
    );
    let delivered = manager.manager.receive(blob_from(&holder, &needing, CODE));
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
    let forged =
        SpicePartialData::new(code_content(&needing, b"other bytes"), &other_key_signer(&holder));

    assert_matches!(
        manager.manager.verify(forged),
        Err(WireError::Rejected(Rejected::InvalidSignature))
    );
    let delivered = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_from_an_asked_sender_naming_a_chunk_it_does_not_produce_is_blamed() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&needing, &[&holder]);

    let result = manager.manager.receive(blob_from(&holder, &chunk(&blocks[0], 1), CODE));

    assert_matches!(result, Err(SenderFault::NotAProducer));
    assert!(manager.is_tracking(&code_id(&needing)));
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

    let result = manager.manager.receive(blob_from(&holder, &outside_layout, CODE));

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
    let delivered = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn expiring_a_chunk_drops_only_its_code_item() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let _ = manager.need_code(&lower, &[&shard_producer(0, 1)]);
    let _ = manager.need_code(&higher, &[&shard_producer(1, 1)]);

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });
    manager.assert_forgotten(&code_id(&lower));
    assert!(manager.is_tracking(&code_id(&higher)));

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[2].header().height(),
    });
    manager.assert_code_forgotten();
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn items_of_one_code_in_the_window_share_one_pool_and_one_request() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&higher, &[&holder]);
    let _ = manager.need_code(&lower, &[]);

    let pulls = manager.code_pulls_after_timeouts(&lower, 2);

    assert_eq!(pulls, vec![(holder.clone(), higher.clone()), (holder, higher)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_missed_by_two_chunks_is_requested_once() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let (lower_holder, higher_holder) = (shard_producer(0, 1), shard_producer(1, 1));

    let mut requests = manager.need_code(&lower, &[&lower_holder]);
    requests.extend(manager.need_code(&higher, &[&higher_holder]));

    assert_eq!(code_pulls(requests).len(), 1);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_source_is_asked_at_its_highest_chunk_missing_the_code() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&holder]);
    let _ = manager.need_code(&higher, &[]);

    assert!(manager.send_holder_accesses(accesses_from(&holder, &higher)).is_empty());
    let pulls = manager.code_pulls_after_timeouts(&higher, 1);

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
fn a_blob_naming_a_chunk_below_the_witness_lowest_needed_height_is_not_wanted_while_its_code_stays_tracked()
 {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[2], 0));
    let (lower_holder, higher_holder) = (shard_producer(0, 1), shard_producer(0, 2));
    let _ = manager.need_code(&lower, &[&lower_holder]);
    let _ = manager.need_code(&higher, &[&higher_holder]);
    let pulls = manager.code_pulls_after_timeouts(&higher, 1);
    assert_eq!(pulls, vec![(higher_holder.clone(), higher.clone())]);
    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });

    let stale = manager.manager.receive(blob_from(&lower_holder, &lower, CODE));

    assert_matches!(stale, Ok(PartsOutcome::NotWanted));
    assert!(manager.is_tracking(&code_id(&higher)));
    let delivered = manager.manager.receive(blob_from(&higher_holder, &higher, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_pull_to_a_holder_of_another_chunk_missing_the_code_names_the_holders_chunk() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let higher_holder = shard_producer(1, 1);
    let _ = manager.need_code(&higher, &[&higher_holder]);
    manager.clock.advance(PullConfig::default().request_timeout);

    // Shard 0's producers do not include the shard 1 holder.
    let pulls = code_pulls(manager.need_code(&lower, &[]));

    assert_eq!(pulls, BTreeMap::from([(higher_holder.clone(), higher.clone())]));
    let answer = manager.manager.receive(blob_from(&higher_holder, &higher, CODE));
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

    manager.assert_forgotten(&code_id(&needing));
    manager.assert_code_forgotten();
    assert!(manager.need_code(&needing, &[&shard_producer(0, 1)]).is_empty());
    assert!(!manager.tracks_code(), "a need below the lowest needed height is refused");
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_pull_records_are_pruned_below_the_lowest_uncertified_height() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[2], 0));
    let other = CodeHash(hash(b"other code"));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&holder]);
    let signer = create_test_signer(holder.as_str());
    let hashes = HashSet::from([other.clone()]);
    let accesses = SpiceChunkContractAccesses::new(higher.clone(), hashes.clone(), &signer);
    let _ = manager.send_holder_accesses(accesses);
    let change = CodeNeedChange::Missing { hashes };
    let _ = manager.manager.on_contract_code_needs(higher, change, manager.clock.now());
    assert!(manager.manager.pulls.holds_code_state(&other));

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });

    assert!(!manager.manager.pulls.holds_code_state(&code_hash()));
    assert!(manager.manager.pulls.holds_code_state(&other));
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
    assert!(manager.is_tracking(&code_id(&fork_chunk)));

    manager.set_final_head(&canonical);
    manager.manager.on_final_head(canonical.header().height());
    manager.assert_forgotten(&code_id(&fork_chunk));

    assert!(manager.need_code(&fork_chunk, &[&shard_producer(0, 1)]).is_empty());
    assert!(!manager.tracks_code());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn fork_pruning_removes_only_the_fork_chunks_code_items() {
    let (mut chain, blocks) = chain_with_blocks(2);
    let fork = process_block_at(&mut chain, &blocks[0], blocks[1].header().height() + 1);
    let canonical = process_block_at(&mut chain, &blocks[1], blocks[1].header().height() + 2);
    let mut manager = TestManager::new(&chain);
    let (fork_chunk, waiting) = (chunk(&fork, 0), chunk(&canonical, 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&fork_chunk, &[]);
    let _ = manager.need_code(&waiting, &[&holder]);

    manager.set_final_head(&canonical);
    manager.manager.on_final_head(canonical.header().height());

    manager.assert_forgotten(&code_id(&fork_chunk));
    assert!(manager.is_tracking(&code_id(&waiting)));
    let pulls = manager.code_pulls_after_timeouts(&waiting, 1);
    assert_eq!(pulls, vec![(holder, waiting)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_answer_from_an_account_not_asked_is_not_wanted() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (holder, other) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&holder]);

    let result = manager.manager.receive(blob_from(&other, &needing, CODE));

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
    assert!(manager.is_tracking(&code_id(&needing)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_late_answer_from_an_account_asked_earlier_is_taken() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let (silent, later) = (shard_producer(0, 1), shard_producer(0, 2));
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&silent]);
    assert!(manager.send_holder_accesses(accesses_from(&later, &needing)).is_empty());
    assert_eq!(manager.code_pulls_after_timeouts(&needing, 1), vec![(later, needing.clone())]);

    let result = manager.manager.receive(blob_from(&silent, &needing, CODE));

    assert_matches!(result, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn releasing_one_chunk_keeps_the_pull_history_of_its_code() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[]);
    let first = code_pulls(manager.need_code(&higher, &[&holder]));
    assert_eq!(first, BTreeMap::from([(holder.clone(), higher.clone())]));

    let release = CodeNeedChange::NoLongerNeeded;
    let pulls = manager.manager.on_contract_code_needs(lower.clone(), release, manager.clock.now());

    assert!(pulls.is_empty(), "the request sent before the release is still outstanding");
    manager.assert_forgotten(&code_id(&lower));
    assert!(manager.is_tracking(&code_id(&higher)));
    let answer = manager.manager.receive(blob_from(&holder, &higher, CODE));
    assert_matches!(answer, Ok(PartsOutcome::Decoded(_)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn holders_of_a_chunk_no_longer_missing_the_code_are_not_asked_for_it() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 1));
    let (lower_holder, higher_holder) = (shard_producer(0, 1), shard_producer(1, 1));
    let first = code_pulls(manager.need_code(&lower, &[&lower_holder]));
    assert_eq!(first, BTreeMap::from([(lower_holder, lower.clone())]));
    let _ = manager.need_code(&higher, &[&higher_holder]);

    let change = CodeNeedChange::Missing { hashes: HashSet::new() };
    let _ = manager.manager.on_contract_code_needs(lower, change, manager.clock.now());
    let pulls = manager.code_pulls_after_timeouts(&higher, 2);

    assert_eq!(pulls, vec![(higher_holder, higher); 2]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn releasing_a_chunk_drops_only_its_code_item() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let _ = manager.need_code(&lower, &[]);
    let _ = manager.need_code(&higher, &[]);

    let release = CodeNeedChange::NoLongerNeeded;
    let _ = manager.manager.on_contract_code_needs(higher.clone(), release, manager.clock.now());
    manager.assert_forgotten(&code_id(&higher));

    let holder = shard_producer(0, 1);
    let pulls = code_pulls(manager.send_holder_accesses(accesses_from(&holder, &lower)));
    assert_eq!(pulls, BTreeMap::from([(holder, lower)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_need_leaving_out_a_hash_drops_the_chunks_item_for_it() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let _ = manager.need_code(&needing, &[&shard_producer(0, 1)]);

    let change = CodeNeedChange::Missing { hashes: HashSet::new() };
    let _ = manager.manager.on_contract_code_needs(needing.clone(), change, manager.clock.now());

    manager.assert_forgotten(&code_id(&needing));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_need_leaving_out_a_hash_keeps_another_chunks_item_for_it() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let _ = manager.need_code(&lower, &[]);
    let _ = manager.need_code(&higher, &[]);

    let change = CodeNeedChange::Missing { hashes: HashSet::new() };
    let _ = manager.manager.on_contract_code_needs(lower.clone(), change, manager.clock.now());

    manager.assert_forgotten(&code_id(&lower));
    assert!(manager.is_tracking(&code_id(&higher)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_empty_need_keeps_the_chunks_holders_for_a_later_need() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let holder = shard_producer(0, 1);
    assert!(manager.send_holder_accesses(accesses_from(&holder, &needing)).is_empty());
    let change = CodeNeedChange::Missing { hashes: HashSet::new() };
    let _ = manager.manager.on_contract_code_needs(needing.clone(), change, manager.clock.now());

    let pulls = code_pulls(manager.need_code(&needing, &[]));

    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_need_for_a_code_before_its_confirmation_is_overridden_by_it() {
    let (chain, blocks) = chain_with_blocks(3);
    let mut manager = TestManager::new(&chain);
    let (lower, higher, later) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0), chunk(&blocks[2], 0));
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&lower, &[&holder]);
    let _ = manager.need_code(&higher, &[]);
    let delivered = manager.manager.receive(blob_from(&holder, &lower, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
    // A need the validator sent before it saw the delivery.
    assert!(manager.need_code(&later, &[&holder]).is_empty());

    let pulls = manager.confirm_code_stored(&[(&lower, &[]), (&higher, &[]), (&later, &[])]);

    assert!(pulls.is_empty());
    manager.assert_code_forgotten();
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_delivered_code_is_not_pulled_before_the_validator_confirms_it() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&needing, &[&holder]);
    let delivered = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));

    let pulls = manager.code_pulls_after_timeouts(&needing, 3);

    assert_eq!(pulls, vec![]);
    assert!(manager.is_tracking(&code_id(&needing)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_need_for_a_code_after_its_confirmation_starts_a_fresh_pull() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let needing = chunk(&blocks[0], 0);
    let holder = shard_producer(0, 1);
    let _ = manager.need_code(&needing, &[&holder]);
    let delivered = manager.manager.receive(blob_from(&holder, &needing, CODE));
    assert_matches!(delivered, Ok(PartsOutcome::Decoded(_)));
    assert!(manager.confirm_code_stored(&[(&needing, &[])]).is_empty());

    let pulls = code_pulls(manager.need_code(&needing, &[]));

    assert_eq!(pulls, BTreeMap::from([(holder, needing)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_a_low_chunk_misses_is_pulled_while_four_higher_heights_hold_other_code() {
    let (chain, blocks) = chain_with_blocks(6);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let signer = create_test_signer(holder.as_str());
    let (low, high) = (chunk(&blocks[0], 0), chunk(&blocks[5], 0));
    let _ = manager.need_code(&high, &[]);
    for (index, block) in blocks[1..5].iter().enumerate() {
        let other = HashSet::from([CodeHash(hash(&[index as u8]))]);
        let accesses = SpiceChunkContractAccesses::new(chunk(block, 0), other.clone(), &signer);
        assert!(manager.send_holder_accesses(accesses).is_empty());
        let change = CodeNeedChange::Missing { hashes: other };
        let _ =
            manager.manager.on_contract_code_needs(chunk(block, 0), change, manager.clock.now());
    }

    let requests = manager.need_code(&low, &[&holder]);

    assert_eq!(requested_code(requests), vec![code_hash()]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn the_code_window_counts_heights_like_other_kinds() {
    let (chain, blocks) = chain_with_blocks(5);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    for block in &blocks[..4] {
        let _ = manager.need_code(&chunk(block, 0), &[&holder]);
    }
    let other = CodeHash(hash(b"other code"));

    let requested = code_requested_on_need(&mut manager, &chunk(&blocks[4], 0), &holder, &other);

    assert_eq!(requested, vec![]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_codes_pool_excludes_holders_of_its_chunks_above_the_window() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = manager_pulling_one_code_height(&chain);
    let (low, high) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let (low_holder, high_holder) = (shard_producer(0, 1), shard_producer(0, 2));
    let mut pulls: Vec<_> =
        code_pulls(manager.need_code(&low, &[&low_holder])).into_iter().collect();
    let _ = manager.need_code(&high, &[&high_holder]);

    pulls.extend(manager.code_pulls_after_timeouts(&low, 2));

    assert_eq!(pulls, vec![(low_holder, low); 3]);
}

/// A manager pulling contract code at the one lowest height holding any with a source.
fn manager_pulling_one_code_height(chain: &Chain) -> TestManager {
    let config = PullConfig {
        pulled_heights_of_code_items: NonZeroUsize::new(1).unwrap(),
        ..PullConfig::default()
    };
    TestManager::with_pull_config(chain, 1, config)
}

/// The code `holder` is asked for on the need of `needing` for `other`, a code hash `holder`
/// holds.
fn code_requested_on_need(
    manager: &mut TestManager,
    needing: &SpiceChunkId,
    holder: &AccountId,
    other: &CodeHash,
) -> Vec<CodeHash> {
    let signer = create_test_signer(holder.as_str());
    let hashes = HashSet::from([other.clone()]);
    let accesses = SpiceChunkContractAccesses::new(needing.clone(), hashes.clone(), &signer);
    let _ = manager.send_holder_accesses(accesses);
    let change = CodeNeedChange::Missing { hashes };
    manager
        .manager
        .on_contract_code_needs(needing.clone(), change, manager.clock.now())
        .into_iter()
        .flat_map(|request| request.codes)
        .map(|id| id.code_hash)
        .collect()
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_whose_every_holder_sent_bad_bytes_does_not_hold_a_pulled_height() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = manager_pulling_one_code_height(&chain);
    manager.mark_processed(&blocks);
    let (low, high) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let (liar, holder) = (shard_producer(0, 1), shard_producer(0, 2));
    let _ = manager.need_code(&low, &[&liar]);
    manager.receive_mismatched_blob(blob_from(&liar, &low, b"other bytes"));

    let other = CodeHash(hash(b"other code"));
    let requested = code_requested_on_need(&mut manager, &high, &holder, &other);

    assert!(manager.is_tracking(&code_id(&low)));
    assert_eq!(requested, vec![other]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_item_without_a_source_does_not_hold_a_pulled_height() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = manager_pulling_one_code_height(&chain);
    let (low, high) = (chunk(&blocks[0], 0), chunk(&blocks[1], 0));
    let holder = shard_producer(0, 2);
    let _ = manager.need_code(&low, &[]);

    let other = CodeHash(hash(b"other code"));
    let requested = code_requested_on_need(&mut manager, &high, &holder, &other);

    assert!(manager.is_tracking(&code_id(&low)));
    assert_eq!(requested, vec![other]);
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
    assert!(manager.send_holder_accesses(accesses).is_empty());
    let change = CodeNeedChange::Missing { hashes: hashes.clone() };

    let requests = manager.manager.on_contract_code_needs(needing, change, manager.clock.now());

    assert!(requests.iter().all(|request| request.codes.len() <= MAX_REQUESTED_CODES));
    let requested: HashSet<CodeHash> =
        requests.into_iter().flat_map(|request| request.codes).map(|id| id.code_hash).collect();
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

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_producer_bound_to_a_garbage_witness_commitment_is_not_asked_for_code() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = validator_manager(&chain, &blocks[0]);
    let id = witness_id(&blocks[0], 0);
    let needing = chunk(&blocks[0], 0);
    manager.on_block_processed(&blocks[0]);
    let (garbage, parts) = encode_garbage_to_wire(30);
    let result = manager.manager.receive_from(
        &producers()[2],
        &id,
        &garbage,
        parts_with_ordinals(&parts, &[0, 1, 2]),
    );
    assert_matches!(result, Err(SenderFault::GarbageCommitment(_)));
    manager.deliver(&producers()[0], &id, &witness_data(&blocks[0], 0));
    assert_matches!(
        manager.coded_item(&id).commitments().unwrap()[&garbage],
        CommitmentState::Garbage
    );
    assert_eq!(manager.bound_commitment(&id, &producers()[2]), Some(&garbage));

    let mut pulls: Vec<_> = code_pulls(manager.need_code(&needing, &[])).into_iter().collect();
    pulls.extend(manager.code_pulls_after_timeouts(&needing, 3));

    assert_eq!(pulls, vec![(producers()[0].clone(), needing); 4]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_is_pulled_from_witness_producers_that_decode_after_the_need() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = validator_manager(&chain, &blocks[0]);
    let id = witness_id(&blocks[0], 0);
    let needing = chunk(&blocks[0], 0);
    manager.on_block_processed(&blocks[0]);
    assert!(manager.need_code(&needing, &[]).is_empty());

    manager.deliver(&producers()[1], &id, &witness_data(&blocks[0], 0));
    let pulls = manager.code_pulls_after_timeouts(&needing, 1);

    assert_eq!(pulls, vec![(producers()[1].clone(), needing)]);
}
