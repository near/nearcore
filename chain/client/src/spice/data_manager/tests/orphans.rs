use super::*;
use crate::spice::data_manager::orphans::{
    OrphanPool, PARKED_BLOCK_MAX_AGE, PARKED_MESSAGE_CHARGE, ParkOutcome, ParkedParts,
    sender_budget,
};
use crate::spice::data_manager::sender::AuthenticatedSender;
use bytesize::ByteSize;
use near_primitives::reed_solomon::reed_solomon_num_data_parts;

/// A sender's budget in these tests; the pool takes it per message.
const BUDGET: u64 = ByteSize::mib(16).0;

/// The item parked for the block `block_hash(block)`.
fn item_at(block: u64) -> CodedId {
    CodedId::ReceiptProof(ReceiptProofId::new(block_hash(block), ShardId::new(0), ShardId::new(1)))
}

/// A message for `item_at(block)` from `sender` with one part of `part_bytes` bytes and no proof.
fn parked(block: u64, sender: &AccountId, part_bytes: u64) -> ParkedParts {
    parked_with_proof(block, sender, part_bytes, 0)
}

/// A message for `item_at(block)` from `sender` with one part of `part_bytes` bytes and a proof of
/// `proof_items` items.
fn parked_with_proof(
    block: u64,
    sender: &AccountId,
    part_bytes: u64,
    proof_items: usize,
) -> ParkedParts {
    parked_parts(block, sender, &[0], part_bytes, proof_items)
}

/// A message for `item_at(block)` from `sender` with a part of `part_bytes` bytes and a proof of
/// `proof_items` items for each of `ordinals`, under one commitment.
fn parked_parts(
    block: u64,
    sender: &AccountId,
    ordinals: &[u64],
    part_bytes: u64,
    proof_items: usize,
) -> ParkedParts {
    parked_parts_for(&item_at(block), sender, ordinals, part_bytes, proof_items)
}

/// A message for `id` from `sender` with a part of `part_bytes` bytes and a proof of
/// `proof_items` items for each of `ordinals`, under one commitment.
fn parked_parts_for(
    id: &CodedId,
    sender: &AccountId,
    ordinals: &[u64],
    part_bytes: u64,
    proof_items: usize,
) -> ParkedParts {
    let signer = create_test_signer(sender.as_str());
    let proof_item = MerklePathItem { hash: CryptoHash::default(), direction: Direction::Left };
    let parts = ordinals
        .iter()
        .map(|&part_ord| SpiceDataPart {
            part_ord,
            part: vec![0; part_bytes as usize].into_boxed_slice(),
            merkle_proof: vec![proof_item.clone(); proof_items],
        })
        .collect();
    let commitment = SpiceDataCommitment {
        hash: CryptoHash::default(),
        root: CryptoHash::default(),
        encoded_length: 0,
    };
    let data = signed_by(&signer, &id.clone().into(), &commitment, parts);
    let (sender, verified) = AuthenticatedSender::verify(data, &[signer.public_key()]).unwrap();
    let verified = verified.into_coded().unwrap();
    ParkedParts::new(sender, verified.commitment, verified.parts)
}

fn block_hash(index: u64) -> CryptoHash {
    hash(&index.to_le_bytes())
}

/// A message for `item_at(block)` from `sender` that takes its whole cap.
fn full_cap(block: u64, sender: &AccountId) -> ParkedParts {
    parked(block, sender, BUDGET)
}

#[test]
fn small_messages_are_limited_in_count_per_sender() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let max_messages = BUDGET / PARKED_MESSAGE_CHARGE;
    for index in 0..max_messages {
        assert_eq!(
            pool.park(item_at(index), parked(index, &sender, 1), BUDGET, 0),
            ParkOutcome::Parked
        );
    }

    let result = pool.park(item_at(max_messages), parked(max_messages, &sender, 1), BUDGET, 0);

    assert_eq!(result, ParkOutcome::SenderOverCap);
    assert_eq!(
        pool.park(item_at(max_messages), parked(max_messages, &producer(1), 1), BUDGET, 0),
        ParkOutcome::Parked
    );
}

#[test]
fn a_message_over_the_fixed_charge_is_charged_its_bytes_alone() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let bytes = BUDGET - PARKED_MESSAGE_CHARGE;
    assert_eq!(pool.park(item_at(0), parked(0, &sender, bytes), BUDGET, 0), ParkOutcome::Parked);

    let result = pool.park(item_at(1), parked(1, &sender, 1), BUDGET, 0);

    assert_eq!(result, ParkOutcome::Parked);
    assert_eq!(pool.park(item_at(2), parked(2, &sender, 1), BUDGET, 0), ParkOutcome::SenderOverCap);
}

#[test]
fn a_merkle_proof_counts_toward_the_senders_cap() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let proof_items = MAX_MERKLE_PROOF_ITEMS;
    let part_bytes = BUDGET - (proof_items * size_of::<MerklePathItem>()) as u64;

    let result = pool.park(
        item_at(0),
        parked_with_proof(0, &sender, part_bytes + 1, proof_items),
        BUDGET,
        0,
    );
    assert_eq!(result, ParkOutcome::SenderOverCap);

    let result =
        pool.park(item_at(0), parked_with_proof(0, &sender, part_bytes, proof_items), BUDGET, 0);
    assert_eq!(result, ParkOutcome::Parked);
}

#[test]
fn a_sender_can_park_a_full_cap_again_once_its_block_is_taken() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    assert_eq!(pool.park(item_at(0), full_cap(0, &sender), BUDGET, 0), ParkOutcome::Parked);
    assert_eq!(pool.park(item_at(1), parked(1, &sender, 1), BUDGET, 0), ParkOutcome::SenderOverCap);

    assert_eq!(pool.take(&item_at(0)).len(), 1);

    assert_eq!(pool.park(item_at(1), full_cap(1, &sender), BUDGET, 0), ParkOutcome::Parked);
}

#[test]
fn a_sender_can_park_a_full_cap_again_once_its_block_ages_out() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    assert_eq!(pool.park(item_at(0), full_cap(0, &sender), BUDGET, 0), ParkOutcome::Parked);
    assert_eq!(pool.park(item_at(1), parked(1, &sender, 1), BUDGET, 0), ParkOutcome::SenderOverCap);

    pool.drop_aged(PARKED_BLOCK_MAX_AGE);

    assert_eq!(
        pool.park(item_at(1), full_cap(1, &sender), BUDGET, PARKED_BLOCK_MAX_AGE),
        ParkOutcome::Parked
    );
    assert!(pool.take(&item_at(0)).is_empty());
}

#[test]
fn taking_one_item_of_a_block_keeps_the_others_parked_and_charged_until_they_age_out() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let other =
        CodedId::ReceiptProof(ReceiptProofId::new(block_hash(0), ShardId::new(0), ShardId::new(2)));
    assert_eq!(pool.park(item_at(0), parked(0, &sender, 1), BUDGET, 0), ParkOutcome::Parked);
    let other_parts = parked_parts_for(&other, &sender, &[0], 1, 0);
    assert_eq!(pool.park(other.clone(), other_parts, BUDGET, 0), ParkOutcome::Parked);

    assert_eq!(pool.take(&item_at(0)).len(), 1);

    assert_eq!(pool.parked_ids(&block_hash(0)), vec![other]);
    let result = pool.park(item_at(1), full_cap(1, &sender), BUDGET, 0);
    assert_eq!(result, ParkOutcome::SenderOverCap);

    pool.drop_aged(PARKED_BLOCK_MAX_AGE);

    assert_eq!(pool.parked_ids(&block_hash(0)), vec![]);
    let result = pool.park(item_at(1), full_cap(1, &sender), BUDGET, PARKED_BLOCK_MAX_AGE);
    assert_eq!(result, ParkOutcome::Parked);
}

#[test]
fn one_sender_parking_for_many_blocks_does_not_displace_another_sender() {
    let mut pool = OrphanPool::default();
    let honest = producer(0);
    let flooder = producer(1);
    assert_eq!(pool.park(item_at(0), parked(0, &honest, 1), BUDGET, 0), ParkOutcome::Parked);
    let max_messages = BUDGET / PARKED_MESSAGE_CHARGE;
    assert!(max_messages > 10, "the flood should outnumber the blocks the old pool kept");
    for index in 1..=max_messages {
        assert_eq!(
            pool.park(item_at(index), parked(index, &flooder, 1), BUDGET, 0),
            ParkOutcome::Parked
        );
    }

    assert_eq!(pool.take(&item_at(0)).len(), 1);
}

#[test]
fn a_parked_block_is_kept_one_height_before_the_age_limit_and_dropped_at_it() {
    let mut pool = OrphanPool::default();
    let parked_at = 10;
    for index in 0..2 {
        assert_eq!(
            pool.park(item_at(index), parked(index, &producer(0), 1), BUDGET, parked_at),
            ParkOutcome::Parked
        );
    }

    pool.drop_aged(parked_at + PARKED_BLOCK_MAX_AGE - 1);
    assert_eq!(pool.take(&item_at(0)).len(), 1);

    pool.drop_aged(parked_at + PARKED_BLOCK_MAX_AGE);
    assert!(pool.take(&item_at(1)).is_empty());
}

/// The age counts from the block's first message: later messages do not extend it.
#[test]
fn a_parked_block_ages_from_its_first_message() {
    let mut pool = OrphanPool::default();
    assert_eq!(pool.park(item_at(0), parked(0, &producer(0), 1), BUDGET, 0), ParkOutcome::Parked);
    let later = PARKED_BLOCK_MAX_AGE - 1;
    assert_eq!(
        pool.park(item_at(0), parked(0, &producer(1), 1), BUDGET, later),
        ParkOutcome::Parked
    );

    pool.drop_aged(PARKED_BLOCK_MAX_AGE);

    assert!(pool.take(&item_at(0)).is_empty());
}

#[test]
fn a_producer_of_a_two_producer_item_parks_two_parts_of_the_largest_witness() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let budget = sender_budget(2);
    let data_parts = reed_solomon_num_data_parts(2, DATA_PARTS_RATIO);
    let largest_part =
        reed_solomon_part_length(witness::MAX_ENCODED_LENGTH as usize, data_parts) as u64;
    for index in 0..2 {
        let parked = parked_with_proof(index, &sender, largest_part, MAX_MERKLE_PROOF_ITEMS);
        assert_eq!(pool.park(item_at(index), parked, budget, 0), ParkOutcome::Parked);
    }

    let result = pool.park(item_at(2), parked(2, &sender, 0), budget, 0);

    assert_eq!(result, ParkOutcome::SenderOverCap);
}

#[test]
fn a_replayed_message_is_not_charged_and_leaves_room_for_the_next_push() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let half = BUDGET / 2;
    assert_eq!(pool.park(item_at(0), parked(0, &sender, half), BUDGET, 0), ParkOutcome::Parked);
    for _ in 0..10 {
        let result = pool.park(item_at(0), parked(0, &sender, half), BUDGET, 0);
        assert_eq!(result, ParkOutcome::AlreadyParked);
    }

    let result = pool.park(item_at(1), parked(1, &sender, half), BUDGET, 0);

    assert_eq!(result, ParkOutcome::Parked);
    assert_eq!(pool.take(&item_at(0)).len(), 1);
}

#[test]
fn messages_under_one_commitment_park_only_the_ordinals_not_yet_parked() {
    let mut pool = OrphanPool::default();
    let sender = producer(0);
    let push = parked_parts(0, &sender, &[0], 1, 0);
    assert_eq!(pool.park(item_at(0), push, BUDGET, 0), ParkOutcome::Parked);
    let pull_answer = parked_parts(0, &sender, &[1, 2], 1, 0);
    assert_eq!(pool.park(item_at(0), pull_answer, BUDGET, 0), ParkOutcome::Parked);
    let replayed_part = parked_parts(0, &sender, &[1], 1, 0);
    assert_eq!(pool.park(item_at(0), replayed_part, BUDGET, 0), ParkOutcome::AlreadyParked);

    let result = pool.park(item_at(0), parked_parts(0, &sender, &[2, 3], 1, 0), BUDGET, 0);

    assert_eq!(result, ParkOutcome::Parked);
    let ordinals: Vec<Vec<u64>> = pool
        .take(&item_at(0))
        .iter()
        .map(|parked| parked.parts().iter().map(|part| part.part_ord).collect())
        .collect();
    assert_eq!(ordinals, vec![vec![0], vec![1, 2], vec![3]]);
}
