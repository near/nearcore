use near_primitives::types::{AccountId, BlockHeight, SpiceChunkId};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Per chunk whose block is known: the producers that sent its contract accesses.
#[derive(Default)]
pub(super) struct CodeChunks {
    /// Chunks whose block is known, by the block's height.
    known: BTreeMap<BlockHeight, HashMap<SpiceChunkId, CodeChunk>>,
    /// Chunks below this height were pruned and are not recorded again.
    lowest_kept: BlockHeight,
}

/// Who sent one chunk's contract accesses.
#[derive(Default)]
pub(super) struct CodeChunk {
    /// The verified senders of the chunk's contract accesses: each executed the chunk.
    pub(super) holders: HashSet<AccountId>,
}

impl CodeChunks {
    /// The chunk at `height`, recorded if new; `None` below the pruned heights.
    pub(super) fn get_or_default(
        &mut self,
        height: BlockHeight,
        chunk: &SpiceChunkId,
    ) -> Option<&mut CodeChunk> {
        if height < self.lowest_kept {
            return None;
        }
        Some(self.known.entry(height).or_default().entry(chunk.clone()).or_default())
    }

    /// Forgets the chunks below `height` and keeps them from being recorded again.
    pub(super) fn prune_below(&mut self, height: BlockHeight) {
        self.lowest_kept = self.lowest_kept.max(height);
        self.known = self.known.split_off(&self.lowest_kept);
    }
}
