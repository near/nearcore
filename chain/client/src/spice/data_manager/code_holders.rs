use super::AtHeight;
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
}

impl CodeHolders {
    /// Records `holder` of `chunk`. Returns `true` if it is newly recorded.
    pub(super) fn insert(&mut self, chunk: &AtHeight<SpiceChunkId>, holder: AccountId) -> bool {
        let at_height = self.known.entry(chunk.height()).or_default();
        at_height.entry(chunk.id().clone()).or_default().insert(holder)
    }

    /// The holders of `chunk`.
    pub(super) fn of(&self, chunk: &AtHeight<SpiceChunkId>) -> impl Iterator<Item = &AccountId> {
        let at_height = self.known.get(&chunk.height());
        at_height.and_then(|at_height| at_height.get(chunk.id())).into_iter().flatten()
    }

    /// Forgets the holders of `chunk`.
    pub(super) fn remove(&mut self, chunk: &AtHeight<SpiceChunkId>) {
        let Some(at_height) = self.known.get_mut(&chunk.height()) else {
            return;
        };
        at_height.remove(chunk.id());
        if at_height.is_empty() {
            self.known.remove(&chunk.height());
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

    /// Forgets the chunks below `height`.
    pub(super) fn prune_below(&mut self, height: BlockHeight) {
        self.known = self.known.split_off(&height);
    }
}
