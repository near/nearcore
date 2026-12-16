use super::item::{CodedItem, CodedTracker, CommitmentState, PartInsertResult};
use super::request::Requester;
use super::serve_budget::BudgetConfig;
use super::*;
use crate::spice::chunk_executor_actor::{save_receipt_proof, save_witness_and_contract_accesses};
use crate::spice::data_distributor_wire::{Authenticated, Rejected, WireError, WireVerifier};
use crate::spice::tests::coded_wire_id;
use assert_matches::assert_matches;
use near_async::time::{Clock, FakeClock, Instant};
use near_chain::test_utils::{get_chain_with_genesis, process_block_sync};
use near_chain::{BlockProcessingArtifact, Chain, Provenance};
use near_chain_configs::test_genesis::{TestGenesisBuilder, ValidatorsSpec};
use near_chain_configs::{MutableConfigValue, TrackedShardsConfig};
use near_crypto::KeyType;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_primitives::block::Tip;
use near_primitives::epoch_info::{EpochInfo, EpochInfoV5};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::merkle::{Direction, MerklePathItem, merklize};
use near_primitives::reed_solomon::{ReedSolomonEncoder, reed_solomon_part_length};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::{ReceiptProof, ShardProof};
use near_primitives::spice::partial_data::{
    SpiceDataCommitment, SpiceDataContent, SpicePartialData,
};
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::state::PartialState;
use near_primitives::test_utils::{TestBlockBuilder, create_test_signer};
use near_primitives::types::EpochId;
use near_primitives::types::SpiceChunkId;
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{AccountId, ShardId};
use near_primitives::validator_signer::{InMemoryValidatorSigner, ValidatorSigner};
use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};
use near_store::{ShardUId, Store};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;

mod by_height;
mod heights;
mod item;
mod manager;
mod orphans;
mod request;
mod serve;
mod serve_budget;
mod serve_cap;
mod serve_code;

/// Data parts of the encoder every test here uses: `max((5 * DATA_PARTS_RATIO) as usize, 1)`.
const DATA_PARTS: usize = 3;
const TOTAL_PARTS: usize = 5;

fn account(name: &str) -> AccountId {
    name.parse().unwrap()
}

fn encoder() -> Arc<ReedSolomonEncoder> {
    let encoder = Arc::new(ReedSolomonEncoder::new(TOTAL_PARTS, DATA_PARTS_RATIO));
    assert_eq!(encoder.data_parts(), DATA_PARTS);
    encoder
}

/// The id every item test collects under: receipts of shard 0 bound for shard 1.
fn item_id() -> CodedId {
    CodedId::ReceiptProof(ReceiptProofId::new(
        CryptoHash::default(),
        ShardId::new(0),
        ShardId::new(1),
    ))
}

fn receipt_data(from_shard: u64, to_shard: u64) -> SpiceData {
    receipt_data_with_proof(from_shard, to_shard, Vec::new())
}

/// A second, distinct receipt proof for the same shards: only the merkle path differs.
fn other_receipt_data(from_shard: u64, to_shard: u64) -> SpiceData {
    let path = vec![MerklePathItem { hash: CryptoHash::default(), direction: Direction::Left }];
    receipt_data_with_proof(from_shard, to_shard, path)
}

fn receipt_data_with_proof(
    from_shard: u64,
    to_shard: u64,
    proof: Vec<MerklePathItem>,
) -> SpiceData {
    SpiceData::ReceiptProof(ReceiptProof(
        Vec::new(),
        ShardProof {
            from_shard_id: ShardId::new(from_shard),
            to_shard_id: ShardId::new(to_shard),
            proof,
        },
    ))
}

/// `data` as decoded for `id` under its own commitment.
fn decoded_data(id: &CodedId, data: SpiceData) -> Decoded {
    id.verify_data(data).expect("the data is the data the id names")
}

/// Merklizes `parts` into a commitment and verifies each part against it.
fn commit_parts(
    parts: Vec<Box<[u8]>>,
    encoded_length: u64,
    data_hash: CryptoHash,
) -> (SpiceDataCommitment, Vec<VerifiedCodedPart>) {
    let total_parts = parts.len();
    let (root, proofs) = merklize(&parts);
    let commitment = SpiceDataCommitment { hash: data_hash, root, encoded_length };
    let verified = parts
        .into_iter()
        .zip(&proofs)
        .enumerate()
        .map(|(ordinal, (part, proof))| {
            VerifiedCodedPart::verify(&commitment, total_parts, ordinal as u64, part, proof)
                .unwrap()
        })
        .collect();
    (commitment, verified)
}

fn encode(
    encoder: &Arc<ReedSolomonEncoder>,
    data: &SpiceData,
) -> (SpiceDataCommitment, Vec<VerifiedCodedPart>) {
    let (parts, encoded_length) = encoder.encode(data);
    let parts: Vec<Box<[u8]>> = parts.into_iter().map(Option::unwrap).collect();
    commit_parts(parts, encoded_length as u64, hash(&borsh::to_vec(data).unwrap()))
}

/// Well-formed parts under a commitment whose bytes decode to nothing.
fn encode_garbage(encoded_length: usize) -> (SpiceDataCommitment, Vec<VerifiedCodedPart>) {
    let part_length = reed_solomon_part_length(encoded_length, DATA_PARTS);
    let parts = (0..TOTAL_PARTS).map(|_| vec![0xff; part_length].into_boxed_slice()).collect();
    commit_parts(parts, encoded_length as u64, CryptoHash::default())
}

/// Commitments of `item` still collecting parts.
fn tracked_commitments(item: &CodedItem) -> HashSet<&SpiceDataCommitment> {
    item.commitments()
        .into_iter()
        .flatten()
        .filter(|(_, state)| matches!(state, CommitmentState::Tracking(_)))
        .map(|(commitment, _)| commitment)
        .collect()
}

/// The account of the item tests' producer `index`.
fn producer(index: usize) -> AccountId {
    account(&format!("producer-{index}.near"))
}

/// An item whose producers are `producer(0)` to `producer(count - 1)`.
fn item_with_producers(count: usize) -> CodedItem {
    let producers = (0..count).map(producer).collect();
    CodedItem::new(AtHeight::assumed(item_id(), 1), producers)
}

/// Inserts the first `DATA_PARTS` of `parts`, one from each of `senders`, and returns the
/// result of the last insert.
fn insert_data_parts(
    item: &mut CodedItem,
    encoder: &Arc<ReedSolomonEncoder>,
    parts: Vec<VerifiedCodedPart>,
    senders: Range<usize>,
) -> PartInsertResult {
    assert_eq!(senders.len(), DATA_PARTS);
    let mut last = None;
    for (index, (part, sender)) in parts.into_iter().zip(senders).enumerate() {
        let result = item.insert_part(encoder, sender, part);
        if index + 1 < DATA_PARTS {
            assert_matches!(result, PartInsertResult::Accepted);
        }
        last = Some(result);
    }
    last.expect("at least one part")
}

/// Decodes `parts` into the item and returns the data.
fn decode(
    item: &mut CodedItem,
    encoder: &Arc<ReedSolomonEncoder>,
    parts: Vec<VerifiedCodedPart>,
    senders: Range<usize>,
) -> Decoded {
    match insert_data_parts(item, encoder, parts, senders) {
        PartInsertResult::Decoded(data) => data,
        other => panic!("commitment did not decode: {other:?}"),
    }
}

/// A two-shard chain with `num_blocks` processed empty blocks; `blocks[i]` is at
/// height `i + 1`.
fn chain_with_blocks(num_blocks: usize) -> (Chain, Vec<Arc<Block>>) {
    chain_with_shards_and_blocks(2, num_blocks)
}

/// A chain with `num_shards` shards and `num_blocks` processed empty blocks; `blocks[i]` is
/// at height `i + 1`. Each shard's chunk producers are `shard_producers(shard)`.
fn chain_with_shards_and_blocks(num_shards: u64, num_blocks: usize) -> (Chain, Vec<Arc<Block>>) {
    build_chain(num_shards, num_blocks, 10, &[])
}

/// Accounts that validate chunks and produce nothing, in `chain_with_fallback_validators`.
fn fallback_validators() -> Vec<AccountId> {
    (0..20).map(|index| format!("test-validator-{index}").parse().unwrap()).collect()
}

/// As `chain_with_blocks`, with `fallback_validators()` too, so some validators are outside a
/// chunk's designated set, and one epoch long enough for every block: nothing is certified, so
/// the chain cannot cross an epoch boundary.
fn chain_with_fallback_validators(num_blocks: usize) -> (Chain, Vec<Arc<Block>>) {
    let validators: Vec<String> =
        fallback_validators().iter().map(|account| account.to_string()).collect();
    let validators: Vec<&str> = validators.iter().map(String::as_str).collect();
    build_chain(2, num_blocks, 100, &validators)
}

fn build_chain(
    num_shards: u64,
    num_blocks: usize,
    epoch_length: BlockHeight,
    chunk_validators_only: &[&str],
) -> (Chain, Vec<Arc<Block>>) {
    // The epoch manager assigns the validators to shards round-robin, last shard first.
    let validators: Vec<String> = (0..TOTAL_PARTS)
        .flat_map(|index| {
            (0..num_shards).rev().map(move |shard| shard_producer(shard, index).to_string())
        })
        .collect();
    let validators: Vec<&str> = validators.iter().map(String::as_str).collect();
    let genesis = TestGenesisBuilder::new()
        .genesis_height(0)
        .shard_layout(ShardLayout::multi_shard(num_shards, 0))
        .epoch_length(epoch_length)
        .validators_spec(ValidatorsSpec::desired_roles(&validators, chunk_validators_only))
        .build();
    let mut chain = get_chain_with_genesis(Clock::real(), genesis);
    let epoch_id = *chain.genesis_block().header().epoch_id();
    for shard in 0..num_shards {
        let chunk_producers = chain
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(&epoch_id, ShardId::new(shard))
            .unwrap();
        assert_eq!(chunk_producers, shard_producers(shard), "shard {shard}");
    }
    let genesis_hash = chain.chain_store.head().unwrap().last_block_hash;
    let mut prev = chain.chain_store.get_block(&genesis_hash).unwrap();
    let mut blocks = Vec::new();
    for _ in 0..num_blocks {
        let block = process_block_at(&mut chain, &prev, prev.header().height() + 1);
        blocks.push(block.clone());
        prev = block;
    }
    (chain, blocks)
}

/// Builds and processes a block on top of `prev` at `height`; the chain keeps it
/// whether or not it becomes the head.
fn process_block_at(chain: &mut Chain, prev: &Block, height: BlockHeight) -> Arc<Block> {
    let block = build_block_at(chain, prev, height);
    process_block_sync(
        chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    block
}

/// A block on top of `prev` at `height`, signed by its block producer, with the epoch ids the epoch
/// manager expects. Not processed.
fn build_block_at(chain: &Chain, prev: &Block, height: BlockHeight) -> Arc<Block> {
    let epoch_id = chain.epoch_manager.get_epoch_id_from_prev_block(prev.hash()).unwrap();
    let next_epoch_id = chain.epoch_manager.get_next_epoch_id_from_prev_block(prev.hash()).unwrap();
    let producer = chain.epoch_manager.get_block_producer_info(&epoch_id, height).unwrap();
    let signer = Arc::new(create_test_signer(producer.account_id().as_str()));
    TestBlockBuilder::from_prev_block(Clock::real(), prev, signer)
        .height(height)
        .epoch_id(epoch_id)
        .next_epoch_id(next_epoch_id)
        .build()
}

/// The test chains' chunk producer `index` of `shard`.
fn shard_producer(shard: u64, index: usize) -> AccountId {
    account(&format!("shard{shard}-producer{index}.near"))
}

/// The test chains' chunk producers of `shard`, one per part.
fn shard_producers(shard: u64) -> Vec<AccountId> {
    (0..TOTAL_PARTS).map(|index| shard_producer(shard, index)).collect()
}

/// The producers of every item from shard 0.
fn producers() -> Vec<AccountId> {
    shard_producers(0)
}

/// A message of `parts` for `id` signed by `signer`.
fn signed_by(
    signer: &ValidatorSigner,
    id: &CodedId,
    commitment: &SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
) -> SpicePartialData {
    let content = SpiceDataContent::Coded { id: id.into(), commitment: commitment.clone(), parts };
    SpicePartialData::new(content, signer)
}

/// A signer for `account` with a key other than its test signer's.
fn other_key_signer(account: &AccountId) -> ValidatorSigner {
    InMemoryValidatorSigner::from_seed(account.clone(), KeyType::ED25519, "other key")
}

fn ordinals(ordinals: &[u64]) -> BTreeSet<u64> {
    ordinals.iter().copied().collect()
}

fn receipt_id(block: &Block, from_shard: u64, to_shard: u64) -> CodedId {
    CodedId::receipt_proof(*block.hash(), ShardId::new(from_shard), ShardId::new(to_shard))
}

/// Encodes `data` into wire parts under its commitment.
fn encode_to_wire(
    encoder: &Arc<ReedSolomonEncoder>,
    data: &SpiceData,
) -> (SpiceDataCommitment, Vec<SpiceDataPart>) {
    let (parts, encoded_length) = encoder.encode(data);
    let parts: Vec<Box<[u8]>> = parts.into_iter().map(Option::unwrap).collect();
    wire_parts(parts, encoded_length as u64, hash(&borsh::to_vec(data).unwrap()))
}

fn wire_parts(
    parts: Vec<Box<[u8]>>,
    encoded_length: u64,
    data_hash: CryptoHash,
) -> (SpiceDataCommitment, Vec<SpiceDataPart>) {
    let (root, proofs) = merklize(&parts);
    let commitment = SpiceDataCommitment { hash: data_hash, root, encoded_length };
    let parts = parts
        .into_iter()
        .zip(proofs)
        .enumerate()
        .map(|(ordinal, (part, merkle_proof))| SpiceDataPart {
            part_ord: ordinal as u64,
            part,
            merkle_proof,
        })
        .collect();
    (commitment, parts)
}

/// The wire parts with the given ordinals.
fn parts_with_ordinals(parts: &[SpiceDataPart], ordinals: &[u64]) -> Vec<SpiceDataPart> {
    parts.iter().filter(|part| ordinals.contains(&part.part_ord)).cloned().collect()
}

fn save_proof(chain: &Chain, block: &Block, data: &SpiceData) {
    let SpiceData::ReceiptProof(proof) = data else { panic!("not a receipt proof") };
    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(&mut store_update, block.hash(), proof);
    store_update.commit();
}

/// A witness for `shard` of `block` with no contents.
fn witness_data(block: &Block, shard: u64) -> SpiceData {
    witness_data_for(SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(shard) })
}

/// A witness for `chunk_id` with no contents.
fn witness_data_for(chunk_id: SpiceChunkId) -> SpiceData {
    SpiceData::StateWitness(Box::new(SpiceChunkStateWitness::new(
        chunk_id,
        PartialState::TrieValues(Vec::new()),
        HashMap::new(),
        CryptoHash::default(),
        Vec::new(),
        BTreeSet::new(),
        None,
    )))
}

fn save_witness(chain: &Chain, block: &Block, data: &SpiceData) {
    let SpiceData::StateWitness(witness) = data else { panic!("not a witness") };
    let shard_id = witness.chunk_id().shard_id;
    save_witness_and_contract_accesses(
        &chain.chain_store.store().chain_store(),
        block.hash(),
        shard_id,
        witness,
        &HashSet::new(),
    );
}

fn witness_id(block: &Block, shard: u64) -> CodedId {
    CodedId::Witness(SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(shard) })
}

/// Writes `block` to the store as the final execution head.
fn set_final_execution_head(store: &Store, block: &Block) {
    let mut store_update = store.store_update();
    store_update
        .chain_store_update()
        .set_spice_final_execution_head(&Tip::from_header(block.header()));
    store_update.commit();
}

/// A server on `chain`.
/// The instant serving tests run at, where the background budget's refill does not matter.
fn test_now() -> Instant {
    FakeClock::default().now()
}

fn test_server(chain: &Chain) -> SpiceDataServer {
    test_server_with(chain, ServeConfig::default())
}

fn test_server_with(chain: &Chain, config: ServeConfig) -> SpiceDataServer {
    SpiceDataServer::new(
        chain.chain_store.store().chain_store(),
        chain.epoch_manager.clone(),
        ServePolicies::new(chain.chain_store.store().chain_store(), chain.epoch_manager.clone()),
        config,
    )
}

/// A server whose background budgets each hold `burst_bytes` and refill at `bytes_per_second`.
fn server_with_background_budget(
    chain: &Chain,
    bytes_per_second: u64,
    burst_bytes: u64,
) -> SpiceDataServer {
    let budget = BudgetConfig { bytes_per_second, burst_bytes };
    test_server_with(chain, ServeConfig { unverified: budget.clone(), demoted: budget })
}

/// The item of a request for `ordinals` of `id`.
fn requested_item(id: &CodedId, ordinals: BTreeSet<u64>) -> RequestedItem {
    RequestedItem::Coded { id: id.clone(), ordinals: NonEmptyOrdinals::new(ordinals).unwrap() }
}

/// The wire module of a node on `chain_store` and `epoch_manager`.
fn wire(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &Arc<dyn EpochManagerAdapter>,
) -> WireVerifier {
    WireVerifier::new(chain_store.clone(), epoch_manager.clone())
}

impl SpiceDataManager {
    /// `data` checked by the wire module of this node.
    fn verify(&self, data: SpicePartialData) -> Result<Authenticated<ReceivedData>, WireError> {
        wire(&self.chain_store, &self.epoch_manager).verify_partial_data(data)
    }

    /// Hands `data` to the manager through the wire module, as the actor does.
    fn receive(&mut self, data: SpicePartialData) -> Result<PartsOutcome, SenderFault> {
        let data = self.verify(data).expect("the test message passes the wire checks");
        self.on_parts_received(data)
    }
}

/// A shard tracker for a node that applies `shard`.
fn applying_shard_tracker(chain: &Chain, shard: u64) -> ShardTracker {
    let shard_layout = chain.epoch_manager.get_shard_layout(&EpochId::default()).unwrap();
    let tracked = ShardUId::from_shard_id_and_layout(ShardId::new(shard), &shard_layout);
    ShardTracker::new(
        TrackedShardsConfig::Shards(vec![tracked]),
        chain.epoch_manager.clone(),
        MutableConfigValue::new(None, "validator_signer"),
    )
}

/// Writes `epoch_id` to the store as a copy of the genesis epoch, edited by `edit`.
fn store_epoch(chain: &Chain, epoch_id: &EpochId, edit: impl FnOnce(&mut EpochInfoV5)) {
    let genesis_epoch_id = *chain.genesis_block().header().epoch_id();
    let mut epoch_info = (*chain.epoch_manager.get_epoch_info(&genesis_epoch_id).unwrap()).clone();
    let EpochInfo::V5(info) = &mut epoch_info else { panic!("test chains use EpochInfoV5") };
    edit(info);
    let mut store_update = chain.chain_store.store().store_update();
    store_update.epoch_store_update().set_epoch_info(epoch_id, &epoch_info);
    store_update.commit();
}

/// Writes `epoch_id` to the store as a copy of the genesis epoch in which the validator of
/// `signer` holds its key.
fn store_epoch_with_key(chain: &Chain, epoch_id: &EpochId, signer: &ValidatorSigner) {
    store_epoch(chain, epoch_id, |info| {
        let index = info.validator_to_index[signer.validator_id()] as usize;
        let validator = &info.validators[index];
        info.validators[index] = ValidatorStake::new(
            validator.account_id().clone(),
            signer.public_key(),
            validator.stake(),
        );
    });
}
