use super::AtHeight;
use super::by_height::ByHeight;
use super::heights::ChainHeights;
use near_primitives::hash::CryptoHash;
use near_primitives::spice::partial_data::SpiceDataCommitment;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, SpiceChunkId};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::RangeBounds;
use std::sync::Arc;

/// The contract code each chunk whose block is known misses, and the code each execution of it
/// accessed.
#[derive(Default)]
pub(super) struct ChunkCodes {
    /// Each chunk's code, by its block's height. Present while the chunk misses code, has a
    /// holder or has a decoded witness.
    chunk_codes: ByHeight<AtHeight<SpiceChunkId>, ChunkCode>,
}

/// The contract code one chunk misses, and the code each known execution of it accessed.
#[derive(Default)]
pub(super) struct ChunkCode {
    /// The code the chunk's validator lacks; a delivered code leaves every chunk.
    pub(super) missing: HashSet<CodeHash>,
    /// Each verified sender of the chunk's contract accesses, with the code its list names: it
    /// executed the chunk and holds that code.
    pub(super) holders: HashMap<AccountId, Arc<BTreeSet<CodeHash>>>,
    /// The contract accesses of each witness commitment of the chunk that decoded: its producers
    /// executed the chunk and hold that code.
    pub(super) witness_accesses: HashMap<SpiceDataCommitment, Arc<BTreeSet<CodeHash>>>,
}

impl ChunkCode {
    fn is_empty(&self) -> bool {
        self.missing.is_empty() && self.holders.is_empty() && self.witness_accesses.is_empty()
    }

    /// `hashes`, sharing an equal list already recorded for the chunk.
    fn shared(&self, hashes: &BTreeSet<CodeHash>) -> Arc<BTreeSet<CodeHash>> {
        self.holders
            .values()
            .chain(self.witness_accesses.values())
            .find(|listed| listed.as_ref() == hashes)
            .cloned()
            .unwrap_or_else(|| Arc::new(hashes.clone()))
    }
}

impl ChunkCodes {
    /// Records that `chunk` misses `hashes` too. Nothing for a chunk below the witness kind's
    /// lowest needed height.
    pub(super) fn add_missing(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        hashes: HashSet<CodeHash>,
    ) {
        if hashes.is_empty() {
            return;
        }
        if let Some(code) = self.entry(heights, chunk) {
            code.missing.extend(hashes);
        }
    }

    /// Records that no chunk misses `code_hash` any more.
    pub(super) fn remove_missing(&mut self, code_hash: &CodeHash) {
        self.chunk_codes.retain(|_, code| {
            code.missing.remove(code_hash);
            !code.is_empty()
        });
    }

    /// Records `holder` of `chunk`, whose contract accesses list `hashes`. Returns `true` if it is
    /// newly recorded; `false` for a known holder, whose first list stays, or a chunk below the
    /// witness kind's lowest needed height.
    pub(super) fn insert_holder(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        holder: AccountId,
        hashes: &BTreeSet<CodeHash>,
    ) -> bool {
        let Some(code) = self.entry(heights, chunk) else {
            return false;
        };
        if code.holders.contains_key(&holder) {
            return false;
        }
        let hashes = code.shared(hashes);
        code.holders.insert(holder, hashes);
        true
    }

    /// Records that the witness of `chunk` decoded under `commitment` with contract accesses
    /// `hashes`. Nothing for a chunk below the witness kind's lowest needed height.
    pub(super) fn insert_witness_accesses(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        commitment: SpiceDataCommitment,
        hashes: &BTreeSet<CodeHash>,
    ) {
        let Some(code) = self.entry(heights, chunk) else {
            return;
        };
        let hashes = code.shared(hashes);
        code.witness_accesses.entry(commitment).or_insert(hashes);
    }

    /// Forgets `chunk`: the code it misses and the code its executions accessed.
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
