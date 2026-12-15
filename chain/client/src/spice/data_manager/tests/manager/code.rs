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

    /// What the manager makes of `accesses`.
    fn send_accesses(
        &mut self,
        accesses: SpiceChunkContractAccesses,
    ) -> Result<ContractAccessesOutcome, SenderFault> {
        let accesses = self.verify_accesses(accesses).expect("the test accesses are signed");
        self.manager.on_contract_accesses(accesses)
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
        Ok(ContractAccessesOutcome::FromProducer(accesses)) if *accesses.sender() == producer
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
        Ok(ContractAccessesOutcome::Parked)
    );
    assert_matches!(
        manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0))),
        Ok(ContractAccessesOutcome::NotWanted)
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
        Ok(ContractAccessesOutcome::Parked)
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
    assert_matches!(send(&mut manager), Ok(ContractAccessesOutcome::NotWanted));

    move_header_head_to_epoch_where_producing_shard_0(&chain, &sender);

    assert_matches!(send(&mut manager), Ok(ContractAccessesOutcome::Parked));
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

    assert_matches!(outcome, Ok(ContractAccessesOutcome::NotWanted));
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
        Ok(ContractAccessesOutcome::Parked)
    );
    for index in 0..64 {
        assert_matches!(
            manager.send_accesses(accesses_from(&flooder, &never_arriving_chunk(index))),
            Ok(ContractAccessesOutcome::Parked)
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
        Ok(ContractAccessesOutcome::Parked)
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

    assert_matches!(outcome, Ok(ContractAccessesOutcome::NotWanted));
    process(&mut chain, &unknown);
    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![producer]);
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
        Ok(ContractAccessesOutcome::Parked)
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

    assert_matches!(first_outcome, Ok(ContractAccessesOutcome::FromProducer(_)));
    assert_matches!(repeated_outcome, Ok(ContractAccessesOutcome::NotWanted));
    assert_matches!(
        second_outcome,
        Ok(ContractAccessesOutcome::FromProducer(accesses)) if *accesses.sender() == second
    );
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
            Ok(ContractAccessesOutcome::FromProducer(_))
        );
    }

    manager.manager.on_lowest_needed(LowestNeededHeights {
        receipt_proofs: 0,
        witnesses: blocks[1].header().height(),
    });

    assert_matches!(
        manager.send_accesses(accesses_from(&first, &below)),
        Ok(ContractAccessesOutcome::NotWanted)
    );
    assert_matches!(
        manager.send_accesses(accesses_from(&second, &below)),
        Ok(ContractAccessesOutcome::NotWanted)
    );
    assert_matches!(
        manager.send_accesses(accesses_from(&second, &kept)),
        Ok(ContractAccessesOutcome::FromProducer(_))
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
        Ok(ContractAccessesOutcome::Parked)
    );
    process(&mut chain, &unknown);
    assert_eq!(manager.producer_accesses_on_processed(&unknown), vec![producer.clone()]);

    let outcome = manager.send_accesses(accesses_from(&producer, &chunk(&unknown, 0)));

    assert_matches!(outcome, Ok(ContractAccessesOutcome::NotWanted));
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

    assert_matches!(outcome, Ok(ContractAccessesOutcome::Parked));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_bytes_not_hashing_to_their_id_are_a_code_hash_mismatch_of_their_signer() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let liar = shard_producer(0, 1);

    let result = manager.manager.receive(blob_from(&liar, &chunk(&blocks[0], 0), b"other bytes"));

    assert_matches!(result, Err(SenderFault::CodeHashMismatch));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_oversized_blob_is_rejected_before_its_signature() {
    let (chain, blocks) = chain_with_blocks(2);
    let manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let oversized = vec![0; MAX_CONTRACT_SIZE as usize + 1];
    let forged = SpicePartialData::new(
        code_content(&chunk(&blocks[0], 0), &oversized),
        &other_key_signer(&holder),
    );

    assert_matches!(
        manager.manager.verify(forged),
        Err(WireError::Rejected(Rejected::SizeOutOfBounds))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_blob_with_a_bad_signature_is_rejected_and_blames_no_one() {
    let (chain, blocks) = chain_with_blocks(2);
    let manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);
    let forged = SpicePartialData::new(
        code_content(&chunk(&blocks[0], 0), b"other bytes"),
        &other_key_signer(&holder),
    );

    assert_matches!(
        manager.manager.verify(forged),
        Err(WireError::Rejected(Rejected::InvalidSignature))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn contract_code_no_one_asked_for_is_not_wanted() {
    let (chain, blocks) = chain_with_blocks(2);
    let mut manager = TestManager::new(&chain);
    let holder = shard_producer(0, 1);

    let result = manager.manager.receive(blob_from(&holder, &chunk(&blocks[0], 0), CODE));

    assert_matches!(result, Ok(PartsOutcome::NotWanted));
}
