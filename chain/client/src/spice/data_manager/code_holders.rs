use near_primitives::hash::CryptoHash;
use near_primitives::types::{AccountId, BlockHeight, SpiceChunkId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::RangeBounds;

/// The verified senders of each chunk's contract accesses: each executed the chunk, so it holds the
/// code the chunk accessed.
#[derive(Default)]
pub(super) struct CodeHolders {
    /// Chunks whose block is known, by the block's height.
    known: BTreeMap<BlockHeight, HashMap<SpiceChunkId, HashSet<AccountId>>>,
    /// Chunks below this height were pruned and are not recorded again.
    lowest_kept: BlockHeight,
}

impl CodeHolders {
    /// Records `holder` of the chunk at `height`. Returns `true` if it is newly recorded; `false`
    /// for a known holder or below the pruned heights.
    pub(super) fn insert(
        &mut self,
        height: BlockHeight,
        chunk: &SpiceChunkId,
        holder: AccountId,
    ) -> bool {
        if self.is_pruned(height) {
            return false;
        }
        self.known.entry(height).or_default().entry(chunk.clone()).or_default().insert(holder)
    }

    /// The holders of the chunk at `height`.
    pub(super) fn of(
        &self,
        height: BlockHeight,
        chunk: &SpiceChunkId,
    ) -> impl Iterator<Item = &AccountId> {
        self.known.get(&height).and_then(|at_height| at_height.get(chunk)).into_iter().flatten()
    }

    /// Whether chunks at `height` were pruned.
    pub(super) fn is_pruned(&self, height: BlockHeight) -> bool {
        height < self.lowest_kept
    }

    /// Forgets the holders of the chunk at `height`.
    pub(super) fn remove(&mut self, height: BlockHeight, chunk: &SpiceChunkId) {
        let Some(at_height) = self.known.get_mut(&height) else {
            return;
        };
        at_height.remove(chunk);
        if at_height.is_empty() {
            self.known.remove(&height);
        }
    }

    /// Forgets the holders of the chunks at `height` not in `canonical`, the canonical block
    /// there, if any.
    pub(super) fn remove_off_canonical(
        &mut self,
        height: BlockHeight,
        canonical: Option<CryptoHash>,
    ) {
        let Some(at_height) = self.known.get_mut(&height) else {
            return;
        };
        at_height.retain(|chunk, _| Some(chunk.block_hash) == canonical);
        if at_height.is_empty() {
            self.known.remove(&height);
        }
    }

    pub(super) fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = BlockHeight> + '_ {
        self.known.range(heights).map(|(height, _)| *height)
    }

    /// Forgets the chunks below `height` and keeps them from being recorded again.
    pub(super) fn prune_below(&mut self, height: BlockHeight) {
        self.lowest_kept = self.lowest_kept.max(height);
        self.known = self.known.split_off(&self.lowest_kept);
    }
}
