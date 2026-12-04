use near_primitives::hash::CryptoHash;
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, SpiceChunkContractAccesses,
};
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeBounds;

/// Blocks not yet known whose chunks have holder claims waiting, shared by all senders.
// TODO(spice-data-distribution): bound parked claims per producer.
const MAX_BLOCKS_WITH_PARKED_CLAIMS: usize = 10;

/// Per chunk needing contract code: the code it needs and the producers known to hold it.
pub(super) struct CodeChunks {
    /// Chunks whose block is known, by the block's height.
    known: BTreeMap<BlockHeight, HashMap<SpiceChunkId, CodeChunk>>,
    /// Contract accesses for chunks of blocks not known yet, by block and then by shard and the
    /// chunk producer that signed them against the final head's epochs. Checked against the
    /// chunk's own epoch once its block is known.
    parked: lru::LruCache<CryptoHash, HashMap<(ShardId, AccountId), SpiceChunkContractAccesses>>,
}

/// What one chunk needs and who holds it.
#[derive(Default)]
pub(super) struct CodeChunk {
    /// The code the chunk misses.
    pub(super) needed: HashSet<CodeHash>,
    /// The verified senders of the chunk's contract accesses: each executed the chunk.
    pub(super) holders: HashSet<AccountId>,
}

impl Default for CodeChunks {
    fn default() -> Self {
        Self {
            known: BTreeMap::new(),
            parked: lru::LruCache::new(NonZeroUsize::new(MAX_BLOCKS_WITH_PARKED_CLAIMS).unwrap()),
        }
    }
}

impl CodeChunks {
    pub(super) fn get_or_default(
        &mut self,
        height: BlockHeight,
        chunk: &SpiceChunkId,
    ) -> &mut CodeChunk {
        self.known.entry(height).or_default().entry(chunk.clone()).or_default()
    }

    pub(super) fn remove(
        &mut self,
        height: BlockHeight,
        chunk: &SpiceChunkId,
    ) -> Option<CodeChunk> {
        let at_height = self.known.get_mut(&height)?;
        let removed = at_height.remove(chunk);
        if at_height.is_empty() {
            self.known.remove(&height);
        }
        removed
    }

    /// Keeps `accesses`, signed by `sender`, until its block is known.
    pub(super) fn park(&mut self, sender: AccountId, accesses: SpiceChunkContractAccesses) {
        let chunk = accesses.chunk_id();
        self.parked
            .get_or_insert_mut(chunk.block_hash, HashMap::new)
            .entry((chunk.shard_id, sender))
            .or_insert(accesses);
    }

    /// The parked contract accesses of `chunk`, no longer kept.
    pub(super) fn take_parked(&mut self, chunk: &SpiceChunkId) -> Vec<SpiceChunkContractAccesses> {
        let Some(by_sender) = self.parked.get_mut(&chunk.block_hash) else {
            return Vec::new();
        };
        let keys: Vec<_> =
            by_sender.keys().filter(|(shard_id, _)| *shard_id == chunk.shard_id).cloned().collect();
        let taken = keys.iter().filter_map(|key| by_sender.remove(key)).collect();
        if by_sender.is_empty() {
            self.parked.pop(&chunk.block_hash);
        }
        taken
    }

    /// Forgets the chunks at `heights`.
    pub(super) fn prune(&mut self, heights: impl RangeBounds<BlockHeight>) {
        let pruned: Vec<BlockHeight> =
            self.known.range(heights).map(|(height, _)| *height).collect();
        for height in pruned {
            self.known.remove(&height);
        }
    }
}
