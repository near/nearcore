use super::AtHeight;
use super::by_height::ByHeight;
use super::heights::ChainHeights;
use near_primitives::hash::CryptoHash;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, SpiceChunkId};
use std::collections::{HashMap, HashSet};
use std::ops::RangeBounds;

/// The contract code each chunk whose block is known misses, and the accounts holding it.
#[derive(Default)]
pub(super) struct ChunkCodes {
    /// Each chunk's code, by its block's height. Present while the chunk misses code or has a
    /// holder.
    chunk_codes: ByHeight<AtHeight<SpiceChunkId>, ChunkCode>,
}

/// The contract code one chunk misses and the accounts known to hold it.
#[derive(Default)]
pub(super) struct ChunkCode {
    /// The code the chunk's validator lacks.
    pub(super) missing: HashSet<CodeHash>,
    /// The verified senders of the chunk's contract accesses: each executed the chunk, so it holds
    /// the code the chunk accessed.
    pub(super) holders: HashSet<AccountId>,
}

impl ChunkCodes {
    /// Records that `chunk` misses exactly `hashes`. Nothing for a chunk below the witness kind's lowest needed height.
    pub(super) fn set_missing(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        hashes: HashSet<CodeHash>,
    ) {
        if !hashes.is_empty() {
            if let Some(code) = self.entry(heights, chunk) {
                code.missing = hashes;
            }
            return;
        }
        let Some(code) = self.chunk_codes.get_mut(chunk.height(), chunk) else {
            return;
        };
        code.missing.clear();
        if code.holders.is_empty() {
            self.remove(chunk);
        }
    }

    /// Records `holder` of `chunk`. Returns `true` if it is newly recorded; `false` for a known
    /// holder or a chunk below the witness kind's lowest needed height.
    pub(super) fn insert_holder(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        holder: AccountId,
    ) -> bool {
        self.entry(heights, chunk).is_some_and(|code| code.holders.insert(holder))
    }

    /// Forgets `chunk`: the code it misses and its holders.
    pub(super) fn remove(&mut self, chunk: &AtHeight<SpiceChunkId>) {
        self.chunk_codes.remove(chunk.height(), chunk);
    }

    /// Forgets the chunks at `height` not in `canonical`, the canonical block there, if any.
    pub(super) fn remove_off_canonical(
        &mut self,
        height: BlockHeight,
        canonical: Option<CryptoHash>,
    ) {
        self.chunk_codes.retain_at(height, |chunk, _| Some(chunk.id().block_hash) == canonical);
    }

    /// Forgets the chunks below `height`.
    pub(super) fn prune_below(&mut self, height: BlockHeight) {
        self.chunk_codes.prune_below(height);
    }

    /// The chunks at each height, lowest first.
    pub(super) fn by_height(
        &self,
    ) -> impl Iterator<Item = (BlockHeight, &HashMap<AtHeight<SpiceChunkId>, ChunkCode>)> {
        self.chunk_codes.by_height()
    }

    pub(super) fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = BlockHeight> + '_ {
        self.chunk_codes.heights_in(heights)
    }

    /// Each chunk at `heights` with each code it misses.
    #[cfg(test)]
    pub(super) fn missing_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = (&AtHeight<SpiceChunkId>, &CodeHash)> {
        self.chunk_codes.range(heights).flat_map(|(_, chunk, code)| {
            code.missing.iter().map(move |code_hash| (chunk, code_hash))
        })
    }

    /// The record of `chunk`, created if new; `None` below the witness kind's lowest needed height.
    fn entry(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
    ) -> Option<&mut ChunkCode> {
        if heights.code_expired(chunk) {
            return None;
        }
        Some(self.chunk_codes.get_or_insert_with(chunk.height(), chunk.clone(), ChunkCode::default))
    }
}
