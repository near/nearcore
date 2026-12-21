//! The chunks a chunk validator may still endorse.

use super::{PartialChunkData, SpiceChunkStateWitnessMessage};
use crate::spice::canonical_block_hash;
use lru::LruCache;
use near_chain::Error;
use near_primitives::hash::CryptoHash;
use near_primitives::types::{BlockHeight, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::ops::{Bound, RangeBounds};

/// The chunks this node may still endorse: each chunk's witness candidates and code, and the
/// witnesses waiting for their parent block's execution results, each with the chunk's block
/// height.
pub(super) struct PendingChunks {
    chain_store: ChainStoreAdapter,
    /// Per-chunk candidates and code, with the chunk's block height. An entry evicted to make room
    /// no longer needs code.
    chunks: LruCache<SpiceChunkId, (BlockHeight, PartialChunkData)>,
    /// Witnesses not ready for validation: the execution results their block builds on are not
    /// stored yet.
    waiting: HashMap<CryptoHash, WaitingWitnesses>,
    /// The final head's height as of the last fork drop that succeeded; `None` before the first.
    final_height: Option<BlockHeight>,
}

/// One block's waiting witnesses, and the block's height.
pub(super) struct WaitingWitnesses {
    height: BlockHeight,
    pub(super) witnesses: Vec<SpiceChunkStateWitnessMessage>,
}

/// Whether a chunk was taken in. A chunk whose block is off the canonical chain at or below the
/// final head is not.
#[must_use]
#[derive(Debug)]
pub(super) enum Admission<T> {
    Admitted(T),
    FinalFork,
}

impl PendingChunks {
    pub(super) fn new(chain_store: ChainStoreAdapter, capacity: NonZeroUsize) -> Self {
        Self {
            chain_store,
            chunks: LruCache::new(capacity),
            waiting: HashMap::new(),
            final_height: None,
        }
    }

    pub(super) fn peek(&self, chunk: &SpiceChunkId) -> Option<&PartialChunkData> {
        self.chunks.peek(chunk).map(|(_, data)| data)
    }

    /// The chunk's block height and its entry.
    pub(super) fn get_mut(
        &mut self,
        chunk: &SpiceChunkId,
    ) -> Option<(BlockHeight, &mut PartialChunkData)> {
        self.chunks.get_mut(chunk).map(|(height, data)| (*height, data))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&SpiceChunkId, &PartialChunkData)> {
        self.chunks.iter().map(|(chunk, (_, data))| (chunk, data))
    }

    pub(super) fn iter_mut(
        &mut self,
    ) -> impl Iterator<Item = (&SpiceChunkId, &mut PartialChunkData)> {
        self.chunks.iter_mut().map(|(chunk, (_, data))| (chunk, data))
    }

    /// The entry of `chunk`, whose block is at `height`, opened if absent, and the chunk whose
    /// entry the open evicted.
    pub(super) fn entry(
        &mut self,
        chunk: &SpiceChunkId,
        height: BlockHeight,
    ) -> Result<Admission<(&mut PartialChunkData, Option<SpiceChunkId>)>, Error> {
        let mut evicted = None;
        if !self.chunks.contains(chunk) {
            if self.is_final_fork(chunk, height)? {
                return Ok(Admission::FinalFork);
            }
            let pushed = self.chunks.push(chunk.clone(), (height, PartialChunkData::new()));
            evicted = pushed.map(|(evicted_chunk, _)| evicted_chunk);
        }
        let (held_height, data) = self.chunks.get_mut(chunk).expect("inserted above");
        debug_assert_eq!(*held_height, height, "a chunk's block has one height");
        Ok(Admission::Admitted((data, evicted)))
    }

    /// Keeps `witness`, whose block is at `height`, until the execution results of its block's
    /// parent are stored.
    pub(super) fn wait_for_parent_results(
        &mut self,
        height: BlockHeight,
        witness: SpiceChunkStateWitnessMessage,
    ) -> Result<Admission<()>, Error> {
        let chunk = witness.witness.chunk_id().clone();
        if self.is_final_fork(&chunk, height)? {
            return Ok(Admission::FinalFork);
        }
        let waiting = self
            .waiting
            .entry(chunk.block_hash)
            .or_insert_with(|| WaitingWitnesses { height, witnesses: Vec::new() });
        debug_assert_eq!(waiting.height, height, "a block has one height");
        waiting.witnesses.push(witness);
        Ok(Admission::Admitted(()))
    }

    /// Takes the witnesses waiting for `block_hash`, with their block's height.
    pub(super) fn take_waiting(&mut self, block_hash: &CryptoHash) -> Option<WaitingWitnesses> {
        self.waiting.remove(block_hash)
    }

    /// Keeps the witnesses of `waiting` until the execution results of their block's parent are
    /// stored, at the height they were taken with, unless their block is off the canonical chain
    /// at or below the final head.
    pub(super) fn requeue(&mut self, waiting: WaitingWitnesses) -> Result<Admission<()>, Error> {
        let Some(first) = waiting.witnesses.first() else {
            return Ok(Admission::Admitted(()));
        };
        let chunk = first.witness.chunk_id().clone();
        debug_assert!(
            waiting
                .witnesses
                .iter()
                .all(|witness| witness.witness.chunk_id().block_hash == chunk.block_hash),
            "the witnesses of one block"
        );
        if self.is_final_fork(&chunk, waiting.height)? {
            return Ok(Admission::FinalFork);
        }
        let held = self
            .waiting
            .entry(chunk.block_hash)
            .or_insert_with(|| WaitingWitnesses { height: waiting.height, witnesses: Vec::new() });
        debug_assert_eq!(held.height, waiting.height, "a block has one height");
        held.witnesses.extend(waiting.witnesses);
        Ok(Admission::Admitted(()))
    }

    /// Drops everything held for `chunk`. Returns whether it had an entry, which then no longer
    /// needs code.
    pub(super) fn remove(&mut self, chunk: &SpiceChunkId) -> bool {
        let entry = self.chunks.pop(chunk);
        if let Entry::Occupied(mut waiting) = self.waiting.entry(chunk.block_hash) {
            waiting.get_mut().witnesses.retain(|witness| witness.witness.chunk_id() != chunk);
            if waiting.get().witnesses.is_empty() {
                waiting.remove();
            }
        }
        entry.is_some()
    }

    /// Drops the chunks of blocks off the canonical chain at the heights the final head passed
    /// since the last successful drop. Returns the chunks whose entry it dropped, which no longer
    /// need code.
    pub(super) fn drop_final_forks(&mut self) -> Result<Vec<SpiceChunkId>, Error> {
        let final_height = self.chain_store.final_head()?.height;
        let from = match self.final_height {
            Some(previous) if previous >= final_height => return Ok(Vec::new()),
            Some(previous) => Bound::Excluded(previous),
            None => Bound::Unbounded,
        };
        let chain_store = &self.chain_store;
        let off_canonical = self
            .off_canonical((from, Bound::Included(final_height)), |height| {
                canonical_block_hash(chain_store, height)
            })?;
        self.final_height = Some(final_height);
        Ok(off_canonical.into_iter().filter(|chunk| self.remove(chunk)).collect())
    }

    /// The chunks held.
    #[cfg(any(test, feature = "test_features"))]
    pub(super) fn chunks(&self) -> Vec<SpiceChunkId> {
        let held: BTreeSet<_> = self.held().collect();
        held.into_iter().map(|(_, chunk)| chunk.clone()).collect()
    }

    /// Whether the block of `chunk`, at `height`, is off the canonical chain at or below the final
    /// head.
    fn is_final_fork(&self, chunk: &SpiceChunkId, height: BlockHeight) -> Result<bool, Error> {
        if height > self.chain_store.final_head()?.height {
            return Ok(false);
        }
        Ok(canonical_block_hash(&self.chain_store, height)? != Some(chunk.block_hash))
    }

    /// The chunks at `heights` whose block is not the one `canonical` names at its height.
    fn off_canonical(
        &self,
        heights: impl RangeBounds<BlockHeight>,
        mut canonical: impl FnMut(BlockHeight) -> Result<Option<CryptoHash>, Error>,
    ) -> Result<Vec<SpiceChunkId>, Error> {
        let mut by_height: BTreeMap<BlockHeight, BTreeSet<&SpiceChunkId>> = BTreeMap::new();
        for (height, chunk) in self.held().filter(|(height, _)| heights.contains(height)) {
            by_height.entry(height).or_default().insert(chunk);
        }
        let mut off_canonical = Vec::new();
        for (height, chunks) in by_height {
            let canonical = canonical(height)?;
            off_canonical.extend(
                chunks.into_iter().filter(|chunk| Some(chunk.block_hash) != canonical).cloned(),
            );
        }
        Ok(off_canonical)
    }

    /// Every chunk held, with its block height.
    fn held(&self) -> impl Iterator<Item = (BlockHeight, &SpiceChunkId)> {
        let entries = self.chunks.iter().map(|(chunk, (height, _))| (*height, chunk));
        let waiting = self.waiting.values().flat_map(|waiting| {
            waiting.witnesses.iter().map(|witness| (waiting.height, witness.witness.chunk_id()))
        });
        entries.chain(waiting)
    }
}

#[cfg(test)]
mod tests {
    use super::{Admission, PendingChunks};
    use crate::spice::chunk_validator_actor::SpiceChunkStateWitnessMessage;
    use assert_matches::assert_matches;
    use near_primitives::block::Tip;
    use near_primitives::hash::{CryptoHash, hash};
    use near_primitives::spice::state_witness::SpiceChunkStateWitness;
    use near_primitives::state::PartialState;
    use near_primitives::types::{BlockHeight, EpochId, ShardId, SpiceChunkId};
    use near_store::Store;
    use near_store::adapter::StoreAdapter as _;
    use near_store::test_utils::create_test_store;
    use std::collections::{BTreeSet, HashMap};
    use std::num::NonZeroUsize;

    fn chunk(block: &[u8]) -> SpiceChunkId {
        SpiceChunkId { block_hash: hash(block), shard_id: ShardId::new(0) }
    }

    fn witness(chunk: &SpiceChunkId) -> SpiceChunkStateWitnessMessage {
        let witness = SpiceChunkStateWitness::new(
            chunk.clone(),
            PartialState::TrieValues(vec![]),
            HashMap::new(),
            CryptoHash::default(),
            vec![],
            BTreeSet::new(),
            None,
        );
        SpiceChunkStateWitnessMessage { witness }
    }

    /// Pending chunks over a store whose final head is at height 0, below every chunk.
    fn pending(capacity: usize) -> PendingChunks {
        pending_on(&create_test_store(), capacity)
    }

    fn pending_on(store: &Store, capacity: usize) -> PendingChunks {
        set_final_height(store, 0);
        PendingChunks::new(store.chain_store(), NonZeroUsize::new(capacity).unwrap())
    }

    fn set_final_height(store: &Store, height: BlockHeight) {
        let tip = Tip {
            height,
            last_block_hash: CryptoHash::default(),
            prev_block_hash: CryptoHash::default(),
            epoch_id: EpochId::default(),
            next_epoch_id: EpochId::default(),
        };
        let mut update = store.chain_store().store_update();
        update.set_final_head(&tip);
        update.commit();
    }

    /// Records `chunk`'s block as the canonical block at `height`.
    fn set_canonical(store: &Store, chunk: &SpiceChunkId, height: BlockHeight) {
        let mut update = store.chain_store().store_update();
        update.set_block_height(&chunk.block_hash, height);
        update.commit();
    }

    fn open(pending: &mut PendingChunks, chunk: &SpiceChunkId, height: BlockHeight) {
        let _ = evicted_by_open(pending, chunk, height);
    }

    fn wait(pending: &mut PendingChunks, chunk: &SpiceChunkId, height: BlockHeight) {
        assert_matches!(
            pending.wait_for_parent_results(height, witness(chunk)).unwrap(),
            Admission::Admitted(())
        );
    }

    /// Takes the witnesses waiting for `chunk`'s block and counts them.
    fn waiting_count(pending: &mut PendingChunks, chunk: &SpiceChunkId) -> usize {
        pending.take_waiting(&chunk.block_hash).map_or(0, |waiting| waiting.witnesses.len())
    }

    fn evicted_by_open(
        pending: &mut PendingChunks,
        chunk: &SpiceChunkId,
        height: BlockHeight,
    ) -> Option<SpiceChunkId> {
        match pending.entry(chunk, height).unwrap() {
            Admission::Admitted((_, evicted)) => evicted,
            Admission::FinalFork => panic!("{chunk:?} is not on a fork"),
        }
    }

    /// Every chunk held at `heights`, as no block there is canonical.
    fn held_at(
        pending: &PendingChunks,
        heights: impl std::ops::RangeBounds<BlockHeight>,
    ) -> Vec<SpiceChunkId> {
        pending.off_canonical(heights, |_| Ok(None)).unwrap()
    }

    #[test]
    fn an_open_that_evicts_returns_the_evicted_chunk_and_no_longer_holds_it() {
        let mut pending = pending(1);
        let (old, new) = (chunk(b"old"), chunk(b"new"));
        assert_eq!(evicted_by_open(&mut pending, &old, 5), None);

        assert_eq!(evicted_by_open(&mut pending, &new, 6), Some(old));

        assert_eq!(pending.chunks().len(), 1);
        assert_eq!(held_at(&pending, ..), vec![new]);
    }

    #[test]
    fn an_evicted_chunk_with_a_waiting_witness_stays_held() {
        let mut pending = pending(1);
        let (old, new) = (chunk(b"old"), chunk(b"new"));
        wait(&mut pending, &old, 5);
        open(&mut pending, &old, 5);

        assert_eq!(evicted_by_open(&mut pending, &new, 6), Some(old.clone()));

        assert_eq!(pending.chunks().len(), 2);
        assert_eq!(held_at(&pending, ..=5), vec![old.clone()]);
        assert!(!pending.remove(&old));
        assert_eq!(pending.chunks().len(), 1);
    }

    #[test]
    fn a_chunk_held_only_as_a_waiting_witness_is_no_longer_held_once_taken() {
        let mut pending = pending(2);
        let waiting = chunk(b"waiting");
        wait(&mut pending, &waiting, 5);
        assert_eq!(pending.chunks().len(), 1);

        assert_eq!(waiting_count(&mut pending, &waiting), 1);

        assert_eq!(pending.chunks().len(), 0);
    }

    #[test]
    fn a_witness_moved_from_waiting_to_an_entry_stays_held() {
        let mut pending = pending(2);
        let moved = chunk(b"moved");
        wait(&mut pending, &moved, 5);
        open(&mut pending, &moved, 5);

        assert_eq!(waiting_count(&mut pending, &moved), 1);

        assert_eq!(held_at(&pending, ..), vec![moved]);
    }

    #[test]
    fn a_waiting_chunk_with_an_entry_stays_held_while_another_witness_of_its_block_is_taken() {
        let mut pending = pending(2);
        let held = chunk(b"block");
        let other = SpiceChunkId { shard_id: ShardId::new(1), ..held.clone() };
        wait(&mut pending, &held, 5);
        wait(&mut pending, &other, 5);
        open(&mut pending, &held, 5);

        assert_eq!(waiting_count(&mut pending, &held), 2);

        assert_eq!(held_at(&pending, ..), vec![held]);
    }

    #[test]
    fn remove_reports_whether_an_entry_was_held_and_no_longer_holds_the_chunk() {
        let mut pending = pending(4);
        let (absent, waiting, entry, both) =
            (chunk(b"absent"), chunk(b"waiting"), chunk(b"entry"), chunk(b"both"));
        wait(&mut pending, &waiting, 5);
        open(&mut pending, &entry, 6);
        wait(&mut pending, &both, 7);
        open(&mut pending, &both, 7);

        assert!(!pending.remove(&absent));
        assert!(!pending.remove(&waiting));
        assert!(pending.remove(&entry));
        assert!(pending.remove(&both));

        assert_eq!(pending.chunks().len(), 0);
        assert!(pending.take_waiting(&both.block_hash).is_none());
        assert!(pending.peek(&both).is_none());
    }

    #[test]
    fn off_canonical_returns_only_fork_chunks_at_the_given_heights() {
        let mut pending = pending(4);
        let (below, canonical, fork, above) =
            (chunk(b"below"), chunk(b"canonical"), chunk(b"fork"), chunk(b"above"));
        open(&mut pending, &below, 4);
        open(&mut pending, &canonical, 5);
        wait(&mut pending, &fork, 5);
        open(&mut pending, &above, 6);

        let off_canonical = pending
            .off_canonical(5..=5, |height| {
                assert_eq!(height, 5);
                Ok(Some(canonical.block_hash))
            })
            .unwrap();

        assert_eq!(off_canonical, vec![fork]);
    }

    #[test]
    fn an_entry_for_a_fork_chunk_at_or_below_the_final_head_is_refused() {
        let store = create_test_store();
        let mut pending = pending_on(&store, 4);
        let (canonical, fork, above) = (chunk(b"canonical"), chunk(b"fork"), chunk(b"above"));
        set_canonical(&store, &canonical, 5);
        set_final_height(&store, 5);

        // `PartialChunkData` has no `Debug`, so `assert_matches!` cannot print the entry.
        assert!(matches!(pending.entry(&fork, 5).unwrap(), Admission::FinalFork));
        open(&mut pending, &canonical, 5);
        open(&mut pending, &above, 6);

        assert_eq!(BTreeSet::from_iter(pending.chunks()), BTreeSet::from([canonical, above]));
    }

    #[test]
    fn a_waiting_witness_for_a_fork_chunk_at_or_below_the_final_head_is_refused() {
        let store = create_test_store();
        let mut pending = pending_on(&store, 4);
        let (canonical, fork, above) = (chunk(b"canonical"), chunk(b"fork"), chunk(b"above"));
        set_canonical(&store, &canonical, 5);
        set_final_height(&store, 5);

        assert_matches!(
            pending.wait_for_parent_results(5, witness(&fork)).unwrap(),
            Admission::FinalFork
        );
        wait(&mut pending, &canonical, 5);
        wait(&mut pending, &above, 6);

        assert_eq!(BTreeSet::from_iter(pending.chunks()), BTreeSet::from([canonical, above]));
        assert!(pending.take_waiting(&fork.block_hash).is_none());
    }

    #[test]
    fn drop_final_forks_drops_fork_chunks_at_newly_final_heights_and_keeps_canonical_ones() {
        let store = create_test_store();
        let mut pending = pending_on(&store, 4);
        let (canonical, fork, waiting_fork, above) =
            (chunk(b"canonical"), chunk(b"fork"), chunk(b"waiting fork"), chunk(b"above"));
        open(&mut pending, &canonical, 5);
        open(&mut pending, &fork, 5);
        wait(&mut pending, &waiting_fork, 5);
        open(&mut pending, &above, 6);
        set_canonical(&store, &canonical, 5);
        set_final_height(&store, 5);

        assert_eq!(pending.drop_final_forks().unwrap(), vec![fork]);

        assert_eq!(
            BTreeSet::from_iter(pending.chunks()),
            BTreeSet::from([canonical.clone(), above.clone()])
        );
        assert!(pending.take_waiting(&waiting_fork.block_hash).is_none());

        // A later drop reads only the heights newly final since: height 5 is not read again.
        set_canonical(&store, &chunk(b"another"), 5);
        set_final_height(&store, 6);
        assert_eq!(pending.drop_final_forks().unwrap(), vec![above]);
        assert_eq!(pending.chunks(), vec![canonical]);
    }

    #[test]
    fn a_requeued_witness_keeps_the_height_it_was_taken_with() {
        let store = create_test_store();
        let mut pending = pending_on(&store, 4);
        let (canonical, fork) = (chunk(b"canonical"), chunk(b"fork"));
        wait(&mut pending, &canonical, 7);
        wait(&mut pending, &fork, 7);
        for chunk in [&canonical, &fork] {
            let waiting = pending.take_waiting(&chunk.block_hash).unwrap();
            assert_matches!(pending.requeue(waiting).unwrap(), Admission::Admitted(()));
        }
        set_canonical(&store, &canonical, 7);
        set_final_height(&store, 7);

        // Requeued at a height above 7, the fork would stay; below it, the canonical one would go.
        assert_eq!(pending.drop_final_forks().unwrap(), vec![]);
        assert_eq!(pending.chunks(), vec![canonical]);
    }
}
