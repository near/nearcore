use super::*;
use crate::spice::data_distributor_wire::CheckedDataRequest;
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{SpiceCodeId, SpiceCodedDataIdentifier};
use near_store::{DBCol, HEAD_KEY};

fn test_checker(chain: &Chain) -> WireVerifier {
    wire(&chain.chain_store.store().chain_store(), &chain.epoch_manager)
}

/// A request for `ordinals` of each of `count` distinct receipt proofs.
fn wants(count: u64, ordinals: &[u64]) -> BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>> {
    (0..count)
        .map(|shard| {
            let id = CodedId::receipt_proof(
                SpiceChunkId { block_hash: CryptoHash::default(), shard_id: ShardId::new(shard) },
                ShardId::new(0),
            );
            (coded_wire_id(&id), self::ordinals(ordinals))
        })
        .collect()
}

/// `wants` and `codes`, signed by the second producer for the first, as the first producer checks
/// them at genesis.
fn check(
    wants: BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>,
    codes: BTreeSet<SpiceCodeId>,
) -> Result<CheckedDataRequest, WireError> {
    let (chain, _blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let signer = create_test_signer(producers()[1].as_str());
    let request = SpiceDataRequest::new(wants, codes, me, &signer);
    test_checker(&chain).check_request(me, request)
}

#[test]
fn a_request_at_the_limits_is_accepted_with_every_item() {
    // One ordinal per item, and the rest of the parts limit on the first item.
    let mut wants = wants(MAX_REQUESTED_DATA_IDS as u64, &[0]);
    let first_item_parts = (MAX_REQUESTED_PARTS - (MAX_REQUESTED_DATA_IDS - 1)) as u64;
    *wants.values_mut().next().unwrap() = (0..first_item_parts).collect();

    let (_requester, items) = check(wants, BTreeSet::new()).unwrap().into_parts();

    assert_eq!(items.len(), MAX_REQUESTED_DATA_IDS);
    let parts = items.iter().map(|item| match item {
        RequestedItem::Coded { ordinals, .. } => ordinals.as_set().len(),
        RequestedItem::ContractCode(_) => 0,
    });
    assert_eq!(parts.sum::<usize>(), MAX_REQUESTED_PARTS);
}

#[test]
fn a_request_without_items_is_refused() {
    let request = check(BTreeMap::new(), BTreeSet::new());

    assert_matches!(request, Err(WireError::Rejected(Rejected::NoEntries)));
}

#[test]
fn a_request_with_more_items_than_the_limit_is_refused() {
    let request = check(wants(MAX_REQUESTED_DATA_IDS as u64 + 1, &[0]), BTreeSet::new());

    assert_matches!(request, Err(WireError::Rejected(Rejected::TooManyEntries)));
}

#[test]
fn a_request_with_an_item_without_ordinals_is_refused() {
    let mut wants = wants(2, &[0]);
    wants.values_mut().next().unwrap().clear();

    let request = check(wants, BTreeSet::new());

    assert_matches!(request, Err(WireError::Rejected(Rejected::EntryWithoutOrdinals)));
}

#[test]
fn a_request_with_more_ordinals_than_the_limit_is_refused() {
    let item_ordinals: Vec<u64> = (0..MAX_REQUESTED_PARTS as u64 / 2 + 1).collect();

    let request = check(wants(2, &item_ordinals), BTreeSet::new());

    assert_matches!(request, Err(WireError::Rejected(Rejected::TooManyOrdinals)));
}

#[test]
fn a_request_over_the_limits_is_rejected_for_its_limits_before_its_signature_is_checked() {
    let (chain, _blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let wants = wants(MAX_REQUESTED_DATA_IDS as u64 + 1, &[0]);
    let request =
        SpiceDataRequest::new(wants, BTreeSet::new(), me, &other_key_signer(&producers()[1]));

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::TooManyEntries)));
}

/// A request for `ordinals` of each of `count` distinct witnesses.
fn witness_wants(
    count: u64,
    ordinals: &[u64],
) -> BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>> {
    (0..count)
        .map(|shard| {
            let id = CodedId::Witness(SpiceChunkId {
                block_hash: CryptoHash::default(),
                shard_id: ShardId::new(shard),
            });
            (coded_wire_id(&id), self::ordinals(ordinals))
        })
        .collect()
}

#[test]
fn a_request_at_the_witness_limit_is_accepted_with_every_item() {
    let mut wants = witness_wants(MAX_REQUESTED_WITNESSES as u64, &[0]);
    wants.extend(self::wants(MAX_REQUESTED_DATA_IDS as u64 - MAX_REQUESTED_WITNESSES as u64, &[0]));

    let (_requester, items) = check(wants, BTreeSet::new()).unwrap().into_parts();

    assert_eq!(items.len(), MAX_REQUESTED_DATA_IDS);
}

#[test]
fn a_request_with_more_witnesses_than_the_limit_is_refused() {
    let request = check(witness_wants(MAX_REQUESTED_WITNESSES as u64 + 1, &[0]), BTreeSet::new());

    assert_matches!(request, Err(WireError::Rejected(Rejected::TooManyWitnesses)));
}

/// Moves the stored processed head into `epoch_id`, followed by `next_epoch_id`.
fn move_head_to_epochs(chain: &Chain, epoch_id: EpochId, next_epoch_id: EpochId) {
    let mut head = Tip::clone(&chain.head().unwrap());
    head.epoch_id = epoch_id;
    head.next_epoch_id = next_epoch_id;
    let mut store_update = chain.chain_store.store().store_update();
    store_update.set_ser(DBCol::BlockMisc, HEAD_KEY, &head);
    store_update.commit();
}

/// A request for part 0 of the first block's receipt proof, signed by `signer` for `producer`.
fn proof_request(
    blocks: &[Arc<Block>],
    producer: &AccountId,
    signer: &ValidatorSigner,
) -> SpiceDataRequest {
    let id = receipt_id(&blocks[0], 0, 1);
    let wants = [(coded_wire_id(&id), ordinals(&[0]))].into();
    SpiceDataRequest::new(wants, BTreeSet::new(), producer, signer)
}

#[test]
fn a_request_signed_by_a_validator_of_the_head_epoch_carries_its_requester() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let request = proof_request(&blocks, me, &create_test_signer(requester.as_str()));

    let checked = test_checker(&chain).check_request(me, request).unwrap();

    let (checked_requester, items) = checked.into_parts();
    assert_eq!(checked_requester, Requester::Verified(requester.clone()));
    assert_eq!(items.len(), 1);
}

#[test]
fn a_request_from_a_validator_of_the_next_epoch_only_is_accepted() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let without_requester = EpochId(hash(b"without the requester"));
    store_epoch(&chain, &without_requester, |info| {
        info.validator_to_index.remove(requester);
    });
    let with_requester = EpochId(hash(b"with the requester"));
    store_epoch(&chain, &with_requester, |_| {});
    move_head_to_epochs(&chain, without_requester, with_requester);
    let request = proof_request(&blocks, me, &create_test_signer(requester.as_str()));

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Verified(requester.clone()));
}

#[test]
fn a_request_from_a_validator_of_the_head_epoch_only_is_accepted() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let with_requester = EpochId(hash(b"with the requester"));
    store_epoch(&chain, &with_requester, |_| {});
    let without_requester = EpochId(hash(b"without the requester"));
    store_epoch(&chain, &without_requester, |info| {
        info.validator_to_index.remove(requester);
    });
    move_head_to_epochs(&chain, with_requester, without_requester);
    let request = proof_request(&blocks, me, &create_test_signer(requester.as_str()));

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Verified(requester.clone()));
}

#[test]
fn a_request_signed_with_another_key_is_rejected_and_blames_no_requester() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let request = proof_request(&blocks, me, &other_key_signer(&producers()[1]));

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::InvalidSignature)));
}

/// The requester joined in the head's epoch, after the requested block's epoch, so only the
/// head's epochs hold a key that protects its name.
#[test]
fn a_forged_request_for_a_block_from_before_the_requester_joined_is_rejected() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let newcomer = account("newcomer.near");
    let joined = EpochId(hash(b"joined"));
    store_epoch(&chain, &joined, |info| {
        let stake = info.validators[0].stake();
        info.validator_to_index.insert(newcomer.clone(), info.validators.len() as u64);
        info.validators.push(ValidatorStake::new(
            newcomer.clone(),
            create_test_signer(newcomer.as_str()).public_key(),
            stake,
        ));
    });
    move_head_to_epochs(&chain, joined, joined);
    let request = proof_request(&blocks, me, &other_key_signer(&newcomer));

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::InvalidSignature)));
}

#[test]
fn a_rotated_in_key_is_accepted_for_a_block_from_before_the_rotation() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let rotated_in = other_key_signer(requester);
    let rotated = EpochId(hash(b"rotated"));
    store_epoch_with_key(&chain, &rotated, &rotated_in);
    move_head_to_epochs(&chain, rotated, rotated);
    let request = proof_request(&blocks, me, &rotated_in);

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Verified(requester.clone()));
}

#[test]
fn a_request_signed_for_another_producer_is_rejected() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let other_producer = &producers()[2];
    let request =
        proof_request(&blocks, other_producer, &create_test_signer(producers()[1].as_str()));

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::InvalidSignature)));
}

/// Moves the head into epochs without `requester`, as after it left the validator set.
fn move_head_past(chain: &Chain, requester: &AccountId) {
    let without_requester = EpochId(hash(b"without the requester"));
    store_epoch(chain, &without_requester, |info| {
        info.validator_to_index.remove(requester);
    });
    move_head_to_epochs(chain, without_requester, without_requester);
}

#[test]
fn a_code_request_from_a_validator_that_left_the_set_is_verified_with_its_chunks_epoch_keys() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    move_head_past(&chain, requester);
    let code = SpiceCodeId {
        block_hash: *blocks[0].hash(),
        shard_id: ShardId::new(0),
        code_hash: CryptoHash::hash_bytes(b"code").into(),
    };
    let signer = create_test_signer(requester.as_str());
    let request = SpiceDataRequest::new(BTreeMap::new(), BTreeSet::from([code]), me, &signer);

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Verified(requester.clone()));
}

#[test]
fn a_coded_request_from_a_validator_that_left_the_set_is_verified_with_its_blocks_epoch_keys() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    move_head_past(&chain, requester);
    let request = proof_request(&blocks, me, &create_test_signer(requester.as_str()));

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Verified(requester.clone()));
}

#[test]
fn a_coded_request_claiming_only_blocks_not_stored_from_a_validator_that_left_the_set_stays_unverified()
 {
    let (chain, _blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    move_head_past(&chain, requester);
    let request = SpiceDataRequest::new(
        wants(1, &[0]),
        BTreeSet::new(),
        me,
        &create_test_signer(requester.as_str()),
    );

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Unverified(requester.clone()));
}

#[test]
fn a_coded_request_naming_this_node_after_it_left_the_set_and_signed_with_another_key_is_rejected()
{
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    move_head_past(&chain, me);
    let request = proof_request(&blocks, me, &other_key_signer(me));

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::InvalidSignature)));
}

#[test]
fn a_coded_request_signed_with_a_rotated_out_key_is_rejected() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let rotated = EpochId(hash(b"rotated"));
    store_epoch_with_key(&chain, &rotated, &other_key_signer(requester));
    move_head_to_epochs(&chain, rotated, rotated);
    let rotated_out = create_test_signer(requester.as_str());
    let request = proof_request(&blocks, me, &rotated_out);

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::InvalidSignature)));
}

#[test]
fn a_code_request_claiming_a_stored_block_whose_epoch_is_not_stored_is_rejected_as_unknown_epoch() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let epoch_not_stored = EpochId(hash(b"epoch not stored"));
    let block_signer = Arc::new(create_test_signer(me.as_str()));
    let block = TestBlockBuilder::from_prev_block(Clock::real(), &blocks[0], block_signer)
        .epoch_id(epoch_not_stored)
        .next_epoch_id(epoch_not_stored)
        .build();
    let mut store_update = chain.chain_store.store().chain_store().store_update();
    store_update.set_block_header_only(block.header());
    store_update.commit();
    move_head_past(&chain, requester);
    let code = SpiceCodeId {
        block_hash: *block.hash(),
        shard_id: ShardId::new(0),
        code_hash: CryptoHash::hash_bytes(b"code").into(),
    };
    let signer = create_test_signer(requester.as_str());
    let request = SpiceDataRequest::new(BTreeMap::new(), BTreeSet::from([code]), me, &signer);

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::UnknownEpoch)));
}

#[test]
fn a_code_request_claiming_only_blocks_not_stored_from_a_validator_that_left_the_set_stays_unverified()
 {
    let (chain, _blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    move_head_past(&chain, requester);
    let code = SpiceCodeId {
        block_hash: hash(b"block not stored"),
        shard_id: ShardId::new(0),
        code_hash: CryptoHash::hash_bytes(b"code").into(),
    };
    let signer = create_test_signer(requester.as_str());
    let request = SpiceDataRequest::new(BTreeMap::new(), BTreeSet::from([code]), me, &signer);

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Unverified(requester.clone()));
}

#[test]
fn a_code_request_signed_with_a_rotated_out_key_is_rejected() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let requester = &producers()[1];
    let rotated = EpochId(hash(b"rotated"));
    store_epoch_with_key(&chain, &rotated, &other_key_signer(requester));
    move_head_to_epochs(&chain, rotated, rotated);
    let code = SpiceCodeId {
        block_hash: *blocks[0].hash(),
        shard_id: ShardId::new(0),
        code_hash: CryptoHash::hash_bytes(b"code").into(),
    };
    let rotated_out = create_test_signer(requester.as_str());
    let request = SpiceDataRequest::new(BTreeMap::new(), BTreeSet::from([code]), me, &rotated_out);

    let checked = test_checker(&chain).check_request(me, request);

    assert_matches!(checked, Err(WireError::Rejected(Rejected::InvalidSignature)));
}

#[test]
fn a_request_from_a_non_validator_is_accepted_unverified() {
    let (chain, blocks) = chain_with_blocks(1);
    let me = &producers()[0];
    let outsider = account("outsider.near");
    let request = proof_request(&blocks, me, &create_test_signer(outsider.as_str()));

    let checked = test_checker(&chain).check_request(me, request);

    let (checked_requester, _items) = checked.unwrap().into_parts();
    assert_eq!(checked_requester, Requester::Unverified(outsider));
}

/// `count` distinct contract code entries.
fn codes(count: u8) -> BTreeSet<SpiceCodeId> {
    (0..count)
        .map(|index| SpiceCodeId {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(0),
            code_hash: CryptoHash::hash_bytes(&[index]).into(),
        })
        .collect()
}

#[test]
fn a_coded_entry_is_accepted_as_the_coded_id_the_puller_asked_for() {
    let chunk =
        SpiceChunkId { block_hash: CryptoHash::hash_bytes(b"block"), shard_id: ShardId::new(1) };
    let receipt_proof = CodedId::receipt_proof(chunk.clone(), ShardId::new(2));
    for id in [receipt_proof, CodedId::Witness(chunk)] {
        let wants = [(SpiceCodedDataIdentifier::from(&id), ordinals(&[0]))].into();

        let (_requester, items) = check(wants, BTreeSet::new()).unwrap().into_parts();

        assert_matches!(&items[..], [RequestedItem::Coded { id: got, .. }] if *got == id);
    }
}

#[test]
fn a_code_entry_is_accepted_as_the_code_of_its_hash_at_its_chunk() {
    let codes = codes(1);
    let code = codes.first().unwrap().clone();

    let (_requester, items) = check(BTreeMap::new(), codes).unwrap().into_parts();

    assert_matches!(
        &items[..],
        [RequestedItem::ContractCode(id)]
            if id.chunk == SpiceChunkId { block_hash: code.block_hash, shard_id: code.shard_id }
                && id.code_hash == code.code_hash
    );
}

#[test]
fn a_request_with_more_code_entries_than_the_limit_is_refused() {
    let request = check(BTreeMap::new(), codes(MAX_REQUESTED_CODES as u8 + 1));

    assert_matches!(request, Err(WireError::Rejected(Rejected::TooManyCodes)));
}

#[test]
fn a_request_with_only_code_entries_is_accepted_with_every_item() {
    let (_requester, items) =
        check(BTreeMap::new(), codes(MAX_REQUESTED_CODES as u8)).unwrap().into_parts();

    assert_eq!(items.len(), MAX_REQUESTED_CODES);
    assert!(items.iter().all(|item| matches!(item, RequestedItem::ContractCode(_))));
}

#[test]
fn a_request_at_the_code_and_witness_limits_is_accepted_with_every_item() {
    let mut wants = witness_wants(MAX_REQUESTED_WITNESSES as u64, &[0]);
    wants.extend(self::wants(MAX_REQUESTED_DATA_IDS as u64 - MAX_REQUESTED_WITNESSES as u64, &[0]));

    let (_requester, items) = check(wants, codes(MAX_REQUESTED_CODES as u8)).unwrap().into_parts();

    assert_eq!(items.len(), MAX_REQUESTED_DATA_IDS + MAX_REQUESTED_CODES);
}
