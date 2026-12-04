use super::*;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_parameters::RuntimeConfigStore;
use near_primitives::hash::hash;
use near_primitives::spice::partial_data::SpiceDataBody;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::utils::get_contract_accesses_key;
use near_primitives::version::PROTOCOL_VERSION;
use near_store::DBCol;
use near_store::adapter::trie_store::TrieStoreAdapter;
use std::num::NonZero;

const CODE: &[u8] = b"contract code";

fn code_hash(code: &[u8]) -> CodeHash {
    CodeHash(hash(code))
}

fn validator() -> AccountId {
    account("validator.near")
}

/// The chunk of shard 0 in `block`.
fn chunk_of(block: &Block) -> SpiceChunkId {
    SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(0) }
}

/// Stores `accessed` as the contract accesses of `chunk` and each of `in_trie` in its shard's trie.
fn store_code(chain: &Chain, chunk: &SpiceChunkId, accessed: &[&[u8]], in_trie: &[&[u8]]) {
    let store = chain.chain_store.store();
    let accesses: Vec<CodeHash> = accessed.iter().map(|code| code_hash(code)).collect();
    let mut update = store.store_update();
    update.set(
        DBCol::contract_accesses(),
        &get_contract_accesses_key(&chunk.block_hash, chunk.shard_id),
        &borsh::to_vec(&accesses).unwrap(),
    );
    update.commit();
    let epoch_id = chain.epoch_manager.get_epoch_id(&chunk.block_hash).unwrap();
    let shard_uid =
        shard_id_to_uid(chain.epoch_manager.as_ref(), chunk.shard_id, &epoch_id).unwrap();
    let mut trie_update = TrieStoreAdapter::new(store).store_update();
    for code in in_trie {
        trie_update.increment_refcount_by(shard_uid, &hash(code), code, NonZero::new(1).unwrap());
    }
    trie_update.commit();
}

/// The item of a request for `ordinals` of the code of `code_hash`, claiming `chunk`.
fn code_item(chunk: &SpiceChunkId, code_hash: CodeHash, ordinals: BTreeSet<u64>) -> RequestedItem {
    let id = SpiceDataIdentifier::ContractCode {
        block_hash: chunk.block_hash,
        shard_id: chunk.shard_id,
        code_hash,
    };
    let (_requester, mut items) =
        CheckedDataRequest::new([(id, ordinals)].into(), Requester::Verified(validator()))
            .expect("the request is within the limits")
            .into_parts();
    items.remove(0)
}

fn serve_code(
    server: &mut SpiceDataServer,
    requester: &Requester,
    chunk: &SpiceChunkId,
    code: &[u8],
) -> Result<ServeOutcome, ServeError> {
    let item = code_item(chunk, code_hash(code), ordinals(&[0]));
    server.requested_parts(&producers()[0], requester, &item)
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_verified_requester_gets_accessed_code_twice_and_then_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    let id = DataId::ContractCode(code_hash(CODE));
    let height = blocks[0].header().height();

    for served in 1..=2 {
        assert_matches!(
            serve_code(&mut server, &requester, &chunk, CODE),
            Ok(ServeOutcome::Served(SpiceDataBody::Blob { bytes })) if &*bytes == CODE
        );
        let charged = server.served_bytes().served(height, &id, &validator());
        assert_eq!(charged, Some(served * CODE.len() as u64), "the cap is the code twice");
    }
    assert_matches!(serve_code(&mut server, &requester, &chunk, CODE), Ok(ServeOutcome::Refused));
    assert_eq!(server.over_cap_requested_bytes(), CODE.len() as u64);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_over_cap_code_request_reads_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);
    let requester = Requester::Verified(validator());
    for _ in 0..2 {
        assert_matches!(
            serve_code(&mut server, &requester, &chunk, CODE),
            Ok(ServeOutcome::Served(_))
        );
    }
    // With the accesses gone a read would answer `NotStored`, so `Refused` shows none was made.
    let mut update = chain.chain_store.store().store_update();
    update.delete(
        DBCol::contract_accesses(),
        &get_contract_accesses_key(&chunk.block_hash, chunk.shard_id),
    );
    update.commit();

    assert_matches!(serve_code(&mut server, &requester, &chunk, CODE), Ok(ServeOutcome::Refused));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_unverified_requester_gets_no_code() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);

    let served = serve_code(&mut server, &Requester::Unverified(validator()), &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::Refused));
    assert_eq!(server.served_bytes().len(), 0);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_missing_from_the_claimed_chunks_accesses_is_not_stored_and_charges_nothing() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    let other: &[u8] = b"other code";
    store_code(&chain, &chunk, &[other], &[CODE, other]);
    let mut server = test_server(&chain);

    let served = serve_code(&mut server, &Requester::Verified(validator()), &chunk, CODE);

    assert_matches!(served, Ok(ServeOutcome::NotStored));
    assert_eq!(server.served_bytes().len(), 0);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_entry_asking_for_an_ordinal_other_than_zero_is_a_fault() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);

    for asked in [ordinals(&[1]), ordinals(&[0, 1])] {
        let item = code_item(&chunk, code_hash(CODE), asked);
        let served =
            server.requested_parts(&producers()[0], &Requester::Verified(validator()), &item);
        assert_matches!(served, Err(ServeError::Requester(RequesterFault::BlobOrdinalNotZero)));
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_code_request_to_a_node_not_producing_the_claimed_chunk_is_a_fault() {
    let (chain, blocks) = chain_with_blocks(1);
    let chunk = chunk_of(&blocks[0]);
    store_code(&chain, &chunk, &[CODE], &[CODE]);
    let mut server = test_server(&chain);
    let item = code_item(&chunk, code_hash(CODE), ordinals(&[0]));

    let served =
        server.requested_parts(&shard_producer(1, 0), &Requester::Verified(validator()), &item);

    assert_matches!(served, Err(ServeError::Requester(RequesterFault::NotAProducer)));
}

#[test]
fn the_code_length_cap_is_the_runtime_contract_size_limit() {
    let config = RuntimeConfigStore::new().get_config(PROTOCOL_VERSION).clone();
    assert_eq!(
        policy::contract_code::MAX_LENGTH,
        config.wasm_config.limit_config.max_contract_size
    );
}
