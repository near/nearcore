use super::{derive_epoch_sync_hash, update_sync_hashes};
use crate::test_utils::{get_chain_with_genesis, setup};
use crate::{Chain, ChainStore, Error};
use assert_matches::assert_matches;
use near_async::time::{Clock, FakeClock};
use near_chain_configs::test_genesis::TestGenesisBuilder;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block::Tip;
use near_primitives::block_header::BlockHeader;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::PartialMerkleTree;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::TestBlockBuilder;
use near_primitives::types::EpochId;
use near_primitives::utils::index_to_bytes;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature, ProtocolVersion};
use near_store::adapter::StoreAdapter as _;
use near_store::{DBCol, FINAL_HEAD_KEY, HEADER_HEAD_KEY};
use std::sync::Arc;

const NUM_SHARDS: usize = 2;
const EPOCH_ID_1: EpochId = EpochId(CryptoHash([1; 32]));
const EPOCH_ID_2: EpochId = EpochId(CryptoHash([2; 32]));

struct HeaderChain {
    chain: Chain,
    chain_store: ChainStore,
    headers: Vec<Arc<BlockHeader>>,
}

impl HeaderChain {
    fn new(protocol_version: ProtocolVersion) -> Self {
        let genesis = TestGenesisBuilder::new()
            .genesis_time_from_clock(&Clock::real())
            .protocol_version(protocol_version)
            .shard_layout(ShardLayout::multi_shard(NUM_SHARDS as u64, 1))
            .build();
        let chain = get_chain_with_genesis(Clock::real(), genesis);
        let chain_store = chain.chain_store().clone();
        let genesis_header = chain_store.get_block_header(chain.genesis().hash()).unwrap();
        Self { chain, chain_store, headers: vec![genesis_header] }
    }

    fn non_spice() -> Self {
        let chain = Self::new(PROTOCOL_VERSION.min(ProtocolFeature::Spice.protocol_version() - 1));
        assert!(!chain.headers[0].is_spice());
        chain
    }

    #[cfg(feature = "protocol_feature_spice")]
    fn spice() -> Self {
        let chain = Self::new(ProtocolFeature::Spice.protocol_version());
        assert!(chain.headers[0].is_spice());
        chain
    }

    fn push(&mut self, epoch_id: EpochId, chunk_mask: [bool; NUM_SHARDS]) -> CryptoHash {
        let prev = self.headers.last().unwrap().clone();
        let mut header = BlockHeader::clone(&prev);
        header.set_prev_hash(*prev.hash());
        header.set_height(prev.height() + 1);
        header.set_prev_height(prev.height());
        header.set_epoch_id(epoch_id);
        header.set_chunk_mask(chunk_mask.to_vec());
        // Finality two blocks behind, as doomslug reaches it with every block produced.
        let last_final = &self.headers[self.headers.len().saturating_sub(2)];
        header.set_last_final_block(*last_final.hash());
        header.init();
        let block_hash = *header.hash();
        let mut store_update = self.chain_store.store().store_update();
        store_update.insert_ser(DBCol::BlockHeader, block_hash.as_ref(), &header);
        store_update.set_ser(DBCol::NextBlockHashes, prev.hash().as_ref(), &block_hash);
        store_update.set_ser(DBCol::BlockHeight, &index_to_bytes(header.height()), &block_hash);
        store_update.commit();
        // What header processing records for the sync hash.
        let mut store_update = self.chain_store.store().store_update();
        update_sync_hashes(&self.chain_store, &mut store_update, &header);
        store_update.commit();
        self.headers.push(Arc::new(header));
        block_hash
    }

    /// Appends `count` headers in `epoch` with a chunk in every shard.
    fn push_full(&mut self, epoch_id: EpochId, count: usize) -> Vec<CryptoHash> {
        (0..count).map(|_| self.push(epoch_id, [true; NUM_SHARDS])).collect()
    }

    /// The sync hash header processing recorded for `epoch`.
    fn recorded_sync_hash(&self, epoch_id: &EpochId) -> Option<CryptoHash> {
        self.chain_store.get_current_epoch_sync_hash(epoch_id)
    }

    fn set_final_head(&self, block_hash: &CryptoHash) {
        let header = self.chain_store.get_block_header(block_hash).unwrap();
        let mut store_update = self.chain_store.store().store_update();
        store_update.set_ser(DBCol::BlockMisc, FINAL_HEAD_KEY, &Tip::from_header(&header));
        store_update.commit();
    }

    /// Makes the last pushed header the header head.
    fn set_header_head(&self) {
        let header = self.headers.last().unwrap();
        let mut store_update = self.chain_store.store().store_update();
        store_update.set_ser(DBCol::BlockMisc, HEADER_HEAD_KEY, &Tip::from_header(header));
        store_update.commit();
    }
}

#[test]
fn test_derive_epoch_sync_hash_after_two_new_chunks_in_every_shard() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::non_spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();
    let new_epoch = chain.push_full(EPOCH_ID_2, EPOCH_LENGTH);
    chain.set_final_head(new_epoch.last().unwrap());

    assert_eq!(
        derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(),
        Some(new_epoch[3])
    );
}

#[test]
fn test_derive_epoch_sync_hash_missing_chunk_delays_it() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::non_spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();
    // The epoch's first block, which counts none, then one without shard 1's chunk.
    chain.push(EPOCH_ID_2, [true, true]);
    chain.push(EPOCH_ID_2, [true, false]);
    let rest = chain.push_full(EPOCH_ID_2, EPOCH_LENGTH - 2);
    chain.set_final_head(&rest[3]);

    // Shard 1 reaches its second new chunk only at `rest[1]`.
    assert_eq!(derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(), Some(rest[2]));
}

#[test]
fn test_derive_epoch_sync_hash_none_above_final_head() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::non_spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();
    let new_epoch = chain.push_full(EPOCH_ID_2, EPOCH_LENGTH);

    // `new_epoch[2]` reaches the threshold, but the block after it is not final yet.
    chain.set_final_head(&new_epoch[2]);
    assert_eq!(derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(), None);

    // now block after it is final.
    chain.set_final_head(&new_epoch[3]);
    assert_eq!(
        derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(),
        Some(new_epoch[3])
    );
}

#[test]
fn test_update_sync_hashes_records_once_final() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::non_spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();

    let new_epoch = chain.push_full(EPOCH_ID_2, 5);
    // `new_epoch[3]` is the sync block, but the last final block is still `new_epoch[2]`.
    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_2), None);
    chain.push_full(EPOCH_ID_2, 1);
    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_2), Some(new_epoch[3]));
    chain.set_final_head(&new_epoch[3]);
    assert_eq!(
        derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(),
        chain.recorded_sync_hash(&EPOCH_ID_2)
    );
}

#[cfg(feature = "protocol_feature_spice")]
#[test]
fn test_derive_epoch_sync_hash_spice_is_epoch_first_block() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();
    let first = chain.push(EPOCH_ID_2, [true, false]);
    chain.push(EPOCH_ID_2, [false, true]);
    chain.push(EPOCH_ID_2, [true, false]);
    chain.set_final_head(&first);

    assert_eq!(derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(), Some(first));
}

#[cfg(feature = "protocol_feature_spice")]
#[test]
fn test_derive_epoch_sync_hash_spice_none_before_first_block_is_final() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();
    chain.push_full(EPOCH_ID_2, 3);
    chain.set_final_head(&old_epoch_end);

    assert_eq!(derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(), None);
}

#[cfg(feature = "protocol_feature_spice")]
#[test]
fn test_update_sync_hashes_spice_records_first_block_once_final() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::spice();
    let old_epoch_end = *chain.push_full(EPOCH_ID_1, EPOCH_LENGTH).last().unwrap();
    let first = chain.push(EPOCH_ID_2, [true, false]);
    chain.push(EPOCH_ID_2, [false, true]);

    // The last final block is still in the first epoch.
    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_2), None);
    chain.push(EPOCH_ID_2, [true, false]);
    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_2), Some(first));
    chain.set_final_head(&first);
    assert_eq!(derive_epoch_sync_hash(&chain.chain_store, &old_epoch_end).unwrap(), Some(first));
}

#[cfg(feature = "protocol_feature_spice")]
#[test]
fn test_update_sync_hashes_spice_epoch_after_genesis() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::spice();
    let epoch = chain.push_full(EPOCH_ID_1, EPOCH_LENGTH);

    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_1), Some(epoch[0]));
}

#[cfg(feature = "protocol_feature_spice")]
#[test]
fn test_update_sync_hashes_spice_skips_missing_epoch_first_header() {
    const EPOCH_LENGTH: usize = 10;

    let mut chain = HeaderChain::spice();
    chain.push_full(EPOCH_ID_1, EPOCH_LENGTH);
    // Finality has not reached the new epoch yet, so nothing is recorded.
    let first = chain.push(EPOCH_ID_2, [true, true]);
    chain.push(EPOCH_ID_2, [true, true]);
    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_2), None);

    // The store loses the epoch's first header.
    let mut store_update = chain.chain_store.store().store_update();
    store_update.delete(DBCol::BlockHeader, first.as_ref());
    store_update.commit();

    // The last final block is `first`, which is missing, so nothing is recorded.
    chain.push(EPOCH_ID_2, [true, true]);
    // The last final block is the second header of the epoch. The walk back from it to the
    // epoch's first block reaches the missing header, so nothing is recorded.
    chain.push(EPOCH_ID_2, [true, true]);
    assert_eq!(chain.recorded_sync_hash(&EPOCH_ID_2), None);
}

#[test]
fn test_is_final_descendant_of_sync_block() {
    const EPOCH_LENGTH: usize = 10;
    let mut chain = HeaderChain::non_spice();
    let epoch = chain.push_full(EPOCH_ID_2, EPOCH_LENGTH);
    chain.set_header_head();
    let sync_hash = epoch[0];

    let header = chain.chain_store.get_block_header(&epoch[1]).unwrap();

    assert!(
        chain
            .chain
            .state_sync_adapter
            .is_final_descendant_of_sync_block(&header, &sync_hash)
            .unwrap()
    );
}

#[test]
fn test_is_final_descendant_of_sync_block_not_final() {
    const EPOCH_LENGTH: usize = 10;
    let mut chain = HeaderChain::non_spice();
    let epoch = chain.push_full(EPOCH_ID_2, EPOCH_LENGTH);
    chain.set_header_head();
    let sync_hash = epoch[0];

    let non_final_hash = chain.push(EPOCH_ID_1, [true, true]);
    let non_final_header = chain.chain_store.get_block_header(&non_final_hash).unwrap();

    assert!(
        !chain
            .chain
            .state_sync_adapter
            .is_final_descendant_of_sync_block(&non_final_header, &sync_hash)
            .unwrap()
    );
}

#[test]
fn test_is_final_descendant_of_sync_block_on_fork() {
    const EPOCH_LENGTH: usize = 10;
    let mut chain = HeaderChain::non_spice();
    let epoch = chain.push_full(EPOCH_ID_2, EPOCH_LENGTH);
    chain.set_header_head();
    let sync_hash = epoch[0];

    // A sibling of a final block: same height, but not the block the chain holds there.
    let mut fork_header =
        BlockHeader::clone(&chain.chain_store.get_block_header(&epoch[1]).unwrap());
    fork_header.set_chunk_mask(vec![false; NUM_SHARDS]);
    fork_header.init();

    assert!(
        !chain
            .chain
            .state_sync_adapter
            .is_final_descendant_of_sync_block(&fork_header, &sync_hash)
            .unwrap()
    );
}

#[test]
fn receive_state_sync_block_skips_duplicate_extra_block_refcount() {
    let clock = FakeClock::default();
    let (mut chain, epoch_manager, _, signer) = setup(clock.clock());
    let genesis = chain.get_block(&chain.genesis().hash().clone()).unwrap();
    let mut block_merkle_tree = PartialMerkleTree::clone(
        &chain.chain_store().get_block_merkle_tree(genesis.hash()).unwrap(),
    );
    let mut blocks = vec![genesis];
    for _ in 0..4 {
        let prev = blocks.last().unwrap();
        let mut builder = TestBlockBuilder::from_prev_block(clock.clock(), prev, signer.clone())
            .block_merkle_tree(&mut block_merkle_tree);
        if prev.header().is_genesis() {
            builder = builder.epoch_sync_data_hash(
                epoch_manager.compute_epoch_sync_data_hash(prev.hash()).unwrap(),
            );
        }
        let block = builder.build();
        chain.sync_block_headers(vec![block.header().clone().into()]).unwrap();
        blocks.push(block);
    }

    let extra_block = &blocks[2];
    let prev_block = &blocks[3];
    let sync_hash = *blocks[4].hash();

    // Extra blocks require `prev_block` in store so `get_extra_sync_block_hashes` can find them.
    chain.receive_state_sync_block(&sync_hash, Arc::clone(prev_block)).unwrap();
    chain.receive_state_sync_block(&sync_hash, Arc::clone(extra_block)).unwrap();
    assert_eq!(chain.chain_store().get_block_refcount(extra_block.hash()), 1);

    // Repeated delivery of an extra block must not bump its refcount again.
    chain.receive_state_sync_block(&sync_hash, Arc::clone(extra_block)).unwrap();
    assert_eq!(chain.chain_store().get_block_refcount(extra_block.hash()), 1);
}

#[test]
fn receive_state_sync_block_returns_extra_block_lookup_error() {
    let clock = FakeClock::default();
    let (mut chain, epoch_manager, _, signer) = setup(clock.clock());
    let genesis = chain.get_block(&chain.genesis().hash().clone()).unwrap();
    let mut block_merkle_tree = PartialMerkleTree::clone(
        &chain.chain_store().get_block_merkle_tree(genesis.hash()).unwrap(),
    );
    let mut blocks = vec![genesis];
    for _ in 0..4 {
        let prev = blocks.last().unwrap();
        let mut builder = TestBlockBuilder::from_prev_block(clock.clock(), prev, signer.clone())
            .block_merkle_tree(&mut block_merkle_tree);
        if prev.header().is_genesis() {
            builder = builder.epoch_sync_data_hash(
                epoch_manager.compute_epoch_sync_data_hash(prev.hash()).unwrap(),
            );
        }
        let block = builder.build();
        chain.sync_block_headers(vec![block.header().clone().into()]).unwrap();
        blocks.push(block);
    }

    let prev_block = &blocks[3];
    let sync_hash = *blocks[4].hash();
    chain.receive_state_sync_block(&sync_hash, Arc::clone(prev_block)).unwrap();

    // Without the header of the block before the sync prev block, the extra block
    // hashes can't be worked out, and the error reaches the caller.
    let mut store_update = chain.chain_store().store().store_update();
    store_update.delete(DBCol::BlockHeader, blocks[2].hash().as_bytes());
    store_update.commit();

    let err = chain.receive_state_sync_block(&sync_hash, Arc::clone(&blocks[1])).unwrap_err();
    assert_matches!(err, Error::DBNotFoundErr(_));
}
