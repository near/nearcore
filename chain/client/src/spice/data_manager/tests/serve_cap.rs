use super::*;
use crate::spice::data_manager::serve_cap::ServedBytes;

const HEIGHT: BlockHeight = 10;
const PART_LENGTH: u64 = 100;
const PRODUCERS: u64 = 4;
/// Every part twice.
const CAP: u64 = 2 * PRODUCERS * PART_LENGTH;

fn id() -> DataId {
    DataId::receipt_proof(CryptoHash::default(), ShardId::new(0), ShardId::new(1))
}

/// Charges a request for `id` at `height` if it is not over the cap, as the server does after
/// serving it. Returns the cost of a request over the cap.
fn serve_item_at(
    served: &mut ServedBytes,
    id: &DataId,
    height: BlockHeight,
    account: &AccountId,
    parts: u64,
    lowest_kept: BlockHeight,
) -> Option<u64> {
    let requested = requested_item(id, (0..parts).collect()).parts_in_range(PRODUCERS).unwrap();
    let served_id = served_id(id);
    let over_cap = served.over_cap(&served_id, account, requested, lowest_kept);
    if over_cap.is_none() {
        served.charge(height, &served_id, account, requested, PART_LENGTH, lowest_kept);
    }
    over_cap
}

fn serve(
    served: &mut ServedBytes,
    account: &AccountId,
    parts: u64,
    lowest_kept: BlockHeight,
) -> Option<u64> {
    serve_item_at(served, &id(), HEIGHT, account, parts, lowest_kept)
}

#[test]
fn a_requester_is_charged_up_to_exactly_the_cap() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve(&mut served, &validator, PRODUCERS, 0);
    serve(&mut served, &validator, PRODUCERS, 0);

    assert_eq!(served.served(&served_id(&id()), &validator), Some(CAP));
}

#[test]
fn one_part_over_the_cap_is_over_and_charges_nothing() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve(&mut served, &validator, PRODUCERS, 0);
    serve(&mut served, &validator, PRODUCERS - 1, 0);

    assert_eq!(serve(&mut served, &validator, 2, 0), Some(2 * PART_LENGTH));
    assert_eq!(served.served(&served_id(&id()), &validator), Some(CAP - PART_LENGTH));
}

#[test]
fn the_cap_comes_from_the_producer_set_not_the_first_request() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    assert_eq!(serve(&mut served, &validator, 1, 0), None);
    assert_eq!(serve(&mut served, &validator, PRODUCERS, 0), None);
    assert_eq!(serve(&mut served, &validator, PRODUCERS - 1, 0), None);

    assert_eq!(served.served(&served_id(&id()), &validator), Some(CAP));
    assert_eq!(serve(&mut served, &validator, 1, 0), Some(PART_LENGTH));
}

#[test]
fn two_accounts_on_one_item_are_charged_independently() {
    let mut served = ServedBytes::default();
    let (first, second) = (account("first.near"), account("second.near"));
    serve(&mut served, &first, PRODUCERS, 0);
    serve(&mut served, &first, PRODUCERS, 0);

    serve(&mut served, &second, PRODUCERS, 0);
    assert_eq!(served.served(&served_id(&id()), &first), Some(CAP));
    assert_eq!(served.served(&served_id(&id()), &second), Some(PRODUCERS * PART_LENGTH));
}

#[test]
fn records_below_the_lowest_kept_height_are_dropped_and_one_at_it_is_kept() {
    let mut served = ServedBytes::default();
    let (low, high) = (account("low.near"), account("high.near"));
    serve_item_at(&mut served, &id(), HEIGHT - 1, &low, 1, 0);
    serve(&mut served, &high, 1, 0);

    serve(&mut served, &account("other.near"), 1, HEIGHT);
    assert_eq!(served.served(&served_id(&id()), &low), None);
    assert_eq!(served.served(&served_id(&id()), &high), Some(PART_LENGTH));
    assert_eq!(served.len(), 2);
}

#[test]
fn charges_for_one_item_at_several_heights_share_one_cap() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve_item_at(&mut served, &id(), HEIGHT, &validator, PRODUCERS, 0);
    serve_item_at(&mut served, &id(), HEIGHT + 1, &validator, PRODUCERS, 0);

    let third = serve_item_at(&mut served, &id(), HEIGHT + 2, &validator, 1, 0);
    assert_eq!(third, Some(PART_LENGTH));
    assert_eq!(served.served(&served_id(&id()), &validator), Some(CAP));
}

#[test]
fn a_record_is_kept_until_the_lowest_kept_height_passes_its_highest_charged_height() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve_item_at(&mut served, &id(), HEIGHT, &validator, PRODUCERS, 0);
    serve_item_at(&mut served, &id(), HEIGHT + 2, &validator, PRODUCERS, 0);

    let other = account("other.near");
    serve_item_at(&mut served, &id(), HEIGHT + 2, &other, 1, HEIGHT + 2);
    assert_eq!(served.served(&served_id(&id()), &validator), Some(CAP));
    let next = serve_item_at(&mut served, &id(), HEIGHT + 2, &validator, 1, HEIGHT + 2);
    assert_eq!(next, Some(PART_LENGTH));

    serve_item_at(&mut served, &id(), HEIGHT + 3, &other, 1, HEIGHT + 3);
    assert_eq!(served.served(&served_id(&id()), &validator), None);
}

#[test]
fn a_record_below_the_lowest_kept_height_counts_for_nothing_before_it_is_pruned() {
    let mut served = ServedBytes::default();
    let validator = account("validator.near");
    serve(&mut served, &validator, PRODUCERS, 0);
    serve(&mut served, &validator, PRODUCERS, 0);
    let requested =
        requested_item(&id(), (0..PRODUCERS).collect()).parts_in_range(PRODUCERS).unwrap();

    assert_eq!(served.over_cap(&served_id(&id()), &validator, requested, HEIGHT), Some(CAP / 2));
    assert_eq!(served.over_cap(&served_id(&id()), &validator, requested, HEIGHT + 1), None);
    assert_eq!(served.served(&served_id(&id()), &validator), Some(CAP));
}
