use super::*;
use crate::spice::data_manager::certification::FinalHead;
use crate::spice::data_manager::request::PartsInRange;
use crate::spice::data_manager::serve_cap::{
    CODE_RECORD_FINAL_HEIGHTS, CapCheck, ServedBytes, ServedCode,
};
use near_primitives::stateless_validation::contract_distribution::CodeHash;

const HEIGHT: BlockHeight = 10;
const PART_LENGTH: u64 = 100;
const PRODUCERS: u64 = 4;
/// Every part twice.
const CAP: u64 = 2 * PRODUCERS * PART_LENGTH;

fn id() -> CodedId {
    CodedId::ReceiptProof(ReceiptProofId {
        source: SpiceChunkId { block_hash: CryptoHash::default(), shard_id: ShardId::new(0) },
        to_shard: ShardId::new(1),
    })
}

/// Charges a request if it is within the cap, as the server does after serving it. Returns
/// the cost of a request over the cap.
fn serve_at(
    served: &mut ServedBytes,
    height: BlockHeight,
    account: &AccountId,
    parts: u64,
    lowest_kept: BlockHeight,
) -> Option<u64> {
    let ordinals = NonEmptyOrdinals::new((0..parts).collect()).unwrap();
    let requested = PartsInRange::coded(&ordinals, PRODUCERS).unwrap();
    match served.check(height, &id(), account, requested, lowest_kept) {
        CapCheck::Within(grant) => {
            served.charge(grant, PART_LENGTH);
            None
        }
        CapCheck::Over { cost } => Some(cost),
    }
}

fn serve(
    served: &mut ServedBytes,
    account: &AccountId,
    parts: u64,
    lowest_kept: BlockHeight,
) -> Option<u64> {
    serve_at(served, HEIGHT, account, parts, lowest_kept)
}

#[test]
fn a_requester_is_charged_up_to_exactly_the_cap() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve(&mut served, &validator, PRODUCERS, 0);
    serve(&mut served, &validator, PRODUCERS, 0);

    assert_eq!(served.served(HEIGHT, &id(), &validator), Some(CAP));
}

#[test]
fn one_part_over_the_cap_is_over_and_charges_nothing() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve(&mut served, &validator, PRODUCERS, 0);
    serve(&mut served, &validator, PRODUCERS - 1, 0);

    assert_eq!(serve(&mut served, &validator, 2, 0), Some(2 * PART_LENGTH));
    assert_eq!(served.served(HEIGHT, &id(), &validator), Some(CAP - PART_LENGTH));
}

#[test]
fn the_cap_comes_from_the_producer_set_not_the_first_request() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    assert_eq!(serve(&mut served, &validator, 1, 0), None);
    assert_eq!(serve(&mut served, &validator, PRODUCERS, 0), None);
    assert_eq!(serve(&mut served, &validator, PRODUCERS - 1, 0), None);

    assert_eq!(served.served(HEIGHT, &id(), &validator), Some(CAP));
    assert_eq!(serve(&mut served, &validator, 1, 0), Some(PART_LENGTH));
}

#[test]
fn two_accounts_on_one_item_are_charged_independently() {
    let mut served = ServedBytes::default();
    let (first, second) = (account("first.near"), account("second.near"));
    serve(&mut served, &first, PRODUCERS, 0);
    serve(&mut served, &first, PRODUCERS, 0);

    serve(&mut served, &second, PRODUCERS, 0);
    assert_eq!(served.served(HEIGHT, &id(), &first), Some(CAP));
    assert_eq!(served.served(HEIGHT, &id(), &second), Some(PRODUCERS * PART_LENGTH));
}

#[test]
fn records_below_the_lowest_kept_height_are_dropped_and_one_at_it_is_kept() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    let below = HEIGHT - 1;
    serve_at(&mut served, below, &validator, 1, 0);
    serve(&mut served, &validator, 1, 0);

    serve(&mut served, &account("other.near"), 1, HEIGHT);
    assert_eq!(served.served(below, &id(), &validator), None);
    assert_eq!(served.served(HEIGHT, &id(), &validator), Some(PART_LENGTH));
    assert_eq!(served.len(), 2);
}

const CODE_LENGTH: u64 = 1000;

fn final_head_at(final_height: BlockHeight) -> FinalHead {
    FinalHead {
        hash: CryptoHash::default(),
        final_height,
        lowest_uncertified: 0,
        epoch_id: EpochId::default(),
        next_epoch_id: EpochId::default(),
    }
}

/// Serves a copy of a code to `account` at `final_height` if it is within the cap, as the server
/// does on `Priority`. Returns the length of a copy over the cap.
fn serve_code_at(
    served: &mut ServedCode,
    account: &AccountId,
    final_height: BlockHeight,
) -> Option<u64> {
    let code_hash = CodeHash(CryptoHash::default());
    match served.check(&code_hash, account, &final_head_at(final_height)) {
        CapCheck::Within(grant) => {
            served.charge(grant, CODE_LENGTH);
            None
        }
        CapCheck::Over { cost } => Some(cost),
    }
}

#[test]
fn a_code_record_counts_for_its_window_from_its_first_copy() {
    let mut served = ServedCode::default();
    let validator = account("validator.near");
    serve_code_at(&mut served, &validator, HEIGHT);
    serve_code_at(&mut served, &validator, HEIGHT);

    let last_counting = HEIGHT + CODE_RECORD_FINAL_HEIGHTS - 1;
    assert_eq!(serve_code_at(&mut served, &validator, last_counting), Some(CODE_LENGTH));
    assert_eq!(serve_code_at(&mut served, &validator, last_counting + 1), None);
}

#[test]
fn a_code_record_first_copied_near_the_largest_final_height_counts_for_its_whole_window() {
    let mut served = ServedCode::default();
    let validator = account("validator.near");
    let first = BlockHeight::MAX - 1;
    serve_code_at(&mut served, &validator, first);
    serve_code_at(&mut served, &validator, first);

    assert_eq!(serve_code_at(&mut served, &validator, BlockHeight::MAX), Some(CODE_LENGTH));
}
