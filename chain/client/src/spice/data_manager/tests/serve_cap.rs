use super::*;
use crate::spice::data_manager::serve_cap::{CapClass, ServedBytes};

const HEIGHT: BlockHeight = 10;
const PART_LENGTH: u64 = 100;
const PRODUCERS: u64 = 4;
/// Every part twice.
const CAP: u64 = 2 * PRODUCERS * PART_LENGTH;

fn id() -> DataId {
    DataId::receipt_proof(CryptoHash::default(), ShardId::new(0), ShardId::new(1))
}

/// Classes a request and charges it if it fits, as the server does after serving it. Returns
/// the cost of a request over the cap.
fn serve_at(
    served: &mut ServedBytes,
    height: BlockHeight,
    account: &AccountId,
    parts: u64,
    tail: BlockHeight,
) -> Option<u64> {
    let requested = requested_item(&id(), (0..parts).collect()).parts_in_range(PRODUCERS).unwrap();
    match served.class(height, &id(), account, requested) {
        CapClass::Within(pending) => {
            served.charge(pending, PART_LENGTH, tail);
            None
        }
        CapClass::Over { cost } => Some(cost),
    }
}

fn serve(
    served: &mut ServedBytes,
    account: &AccountId,
    parts: u64,
    tail: BlockHeight,
) -> Option<u64> {
    serve_at(served, HEIGHT, account, parts, tail)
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
fn records_below_the_tail_are_dropped_and_one_at_the_tail_is_kept() {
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
