use super::by_height::ByHeight;
use near_primitives::types::{AccountId, BlockHeight, SpiceChunkId};
use std::collections::HashSet;

/// Per chunk whose block is known: the producers that sent its contract accesses.
#[derive(Default)]
pub(super) struct CodeChunks {
    /// Chunks whose block is known, by the block's height.
    known: ByHeight<SpiceChunkId, CodeChunk>,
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
        Some(self.known.get_or_insert_with(height, chunk.clone(), CodeChunk::default))
    }

    /// Forgets the chunks below `height` and keeps them from being recorded again.
    pub(super) fn prune_below(&mut self, height: BlockHeight) {
        self.lowest_kept = self.lowest_kept.max(height);
        self.known.prune_below(self.lowest_kept);
    }
}
