#[cfg(test)]
use super::ContractCodeId;
use super::by_height::ByHeight;
use super::chunk_codes::{ChunkCode, ChunkCodes};
use super::heights::ChainHeights;
use super::item::CodedItem;
use super::{AtHeight, CodedId, ReceiptProofId};
use map::ItemMap;
use near_primitives::hash::CryptoHash;
use near_primitives::spice::partial_data::SpiceDataCommitment;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeBounds;

mod map {
    use super::super::CodedId;
    use super::super::by_height::ByHeight;
    use super::super::item::CodedItem;
    use near_primitives::hash::CryptoHash;
    use near_primitives::types::BlockHeight;
    use std::collections::HashMap;
    use std::num::NonZeroUsize;
    use std::ops::RangeBounds;

    /// Tracked coded items, keyed by their own id and indexed by their block's height. An item is
    /// pulled only once opened to pulling.
    #[derive(Default)]
    pub(super) struct ItemMap {
        items: HashMap<CodedId, CodedItem>,
        /// The ids of every item, by height.
        by_height: ByHeight<CodedId>,
        /// The ids of the items that may be pulled, by height.
        pullable: ByHeight<CodedId>,
    }

    impl ItemMap {
        /// Tracks `item` under its own id, not open to pulling.
        pub(super) fn insert(&mut self, item: CodedItem) {
            let id = item.id.clone();
            self.by_height.insert(item.height, id.clone(), ());
            self.items.insert(id, item);
        }

        pub(super) fn remove(&mut self, id: &CodedId) -> Option<CodedItem> {
            let item = self.items.remove(id)?;
            self.by_height.remove(item.height, id);
            self.pullable.remove(item.height, id);
            Some(item)
        }

        pub(super) fn get(&self, id: &CodedId) -> Option<&CodedItem> {
            self.items.get(id)
        }

        pub(super) fn get_mut(&mut self, id: &CodedId) -> Option<&mut CodedItem> {
            self.items.get_mut(id)
        }

        pub(super) fn contains(&self, id: &CodedId) -> bool {
            self.items.contains_key(id)
        }

        pub(super) fn is_empty(&self) -> bool {
            self.items.is_empty()
        }

        pub(super) fn ids_in(
            &self,
            heights: impl RangeBounds<BlockHeight>,
        ) -> impl Iterator<Item = &CodedId> {
            self.by_height.range(heights).map(|(_, id, ())| id)
        }

        /// The ids of the items at `height` whose block is not `canonical`, the canonical block
        /// there, if any.
        pub(super) fn ids_off_canonical(
            &self,
            height: BlockHeight,
            canonical: Option<CryptoHash>,
        ) -> impl Iterator<Item = &CodedId> {
            self.by_height
                .at(height)
                .map(|(id, ())| id)
                .filter(move |id| Some(*id.block_hash()) != canonical)
        }

        pub(super) fn heights_in(
            &self,
            heights: impl RangeBounds<BlockHeight>,
        ) -> impl Iterator<Item = BlockHeight> + '_ {
            self.by_height.heights_in(heights)
        }

        pub(super) fn mark_pullable(&mut self, id: &CodedId) {
            if let Some(item) = self.items.get(id) {
                self.pullable.insert(item.height, id.clone(), ());
            }
        }

        pub(super) fn stop_pulling(&mut self, id: &CodedId) {
            if let Some(item) = self.items.get(id) {
                self.pullable.remove(item.height, id);
            }
        }

        /// The pullable items at the `heights` lowest heights holding any.
        pub(super) fn lowest_pullable(
            &self,
            heights: NonZeroUsize,
        ) -> impl Iterator<Item = &CodedItem> {
            self.pullable
                .by_height()
                .take(heights.get())
                .flat_map(|(_, ids)| ids.keys())
                .map(|id| &self.items[id])
        }

        #[cfg(test)]
        pub(super) fn heights_and_ids_in(
            &self,
            heights: impl RangeBounds<BlockHeight>,
        ) -> impl Iterator<Item = (BlockHeight, &CodedId)> {
            self.by_height.range(heights).map(|(height, id, ())| (height, id))
        }

        #[cfg(test)]
        pub(super) fn is_pullable(&self, id: &CodedId) -> bool {
            self.items.get(id).is_some_and(|item| self.pullable.contains(item.height, id))
        }
    }
}

/// Permission to track a pushed item: its id was untracked and not below its kind's lowest needed
/// height when admitted.
pub(super) struct PushAdmission {
    id: AtHeight<CodedId>,
}

impl PushAdmission {
    pub(super) fn id(&self) -> &CodedId {
        self.id.id()
    }
}

/// Every tracked item, and the contract code each chunk misses. A coded id is in one map, decided
/// when it is first tracked: pushed items by whether they are pushed to this node, pull-only
/// receipt proofs by their destination shard. It never moves.
#[derive(Default)]
pub(super) struct Items {
    /// Items pushed to this node. They expire below their kind's lowest needed height.
    push: ItemMap,
    /// Receipt proofs only pulled, by destination shard. Their consumer, the chunk executor,
    /// declares and releases them.
    // TODO(spice-data-distribution): consider a fallback for a shard whose release never arrives.
    pull_only: HashMap<ShardId, ItemMap>,
    /// The done receipt proofs of every map, by height.
    done_receipt_proofs: ByHeight<ReceiptProofId>,
    /// The contract code each chunk misses, only pulled, and pullable while missed, with the
    /// chunk's code sources. The chunk validator declares and releases the missing code. Pruned
    /// below the witness kind's lowest needed height.
    code: ChunkCodes,
}

impl Items {
    /// The pull-only map a receipt proof `id` would be in; `None` for a witness, which is always
    /// pushed.
    fn pull_only_map(&self, id: &CodedId) -> Option<&ItemMap> {
        let CodedId::ReceiptProof(proof) = id else {
            return None;
        };
        self.pull_only.get(&proof.to_shard)
    }

    fn map_of(&self, id: &CodedId) -> Option<&ItemMap> {
        if self.push.contains(id) {
            return Some(&self.push);
        }
        self.pull_only_map(id).filter(|map| map.contains(id))
    }

    fn map_of_mut(&mut self, id: &CodedId) -> Option<&mut ItemMap> {
        if self.push.contains(id) {
            return Some(&mut self.push);
        }
        let CodedId::ReceiptProof(proof) = id else {
            return None;
        };
        self.pull_only.get_mut(&proof.to_shard).filter(|map| map.contains(id))
    }

    pub(super) fn coded(&self, id: &CodedId) -> Option<&CodedItem> {
        self.map_of(id)?.get(id)
    }

    pub(super) fn coded_mut(&mut self, id: &CodedId) -> Option<&mut CodedItem> {
        self.map_of_mut(id)?.get_mut(id)
    }

    pub(super) fn contains(&self, id: &CodedId) -> bool {
        self.map_of(id).is_some()
    }

    /// Admits the pushed item `id` unless it is tracked or below its kind's lowest needed height.
    pub(super) fn admit_push(
        &self,
        heights: &ChainHeights,
        id: AtHeight<CodedId>,
    ) -> Option<PushAdmission> {
        if heights.expired(&id) || self.contains(id.id()) {
            return None;
        }
        Some(PushAdmission { id })
    }

    /// Tracks the pushed item `admission` admitted, produced by `producers`.
    pub(super) fn insert_push(&mut self, admission: PushAdmission, producers: Vec<AccountId>) {
        debug_assert!(!self.contains(admission.id()), "an item is tracked once");
        self.push.insert(CodedItem::new(admission.id, producers));
    }

    /// Tracks the untracked receipt proof `proof`, produced by `producers`, which is only pulled.
    pub(super) fn insert_pull_only(
        &mut self,
        proof: AtHeight<ReceiptProofId>,
        producers: Vec<AccountId>,
    ) {
        let to_shard = proof.id().to_shard;
        let id: AtHeight<CodedId> = proof.into();
        debug_assert!(!self.contains(id.id()), "an item is tracked once");
        let item = CodedItem::new(id, producers);
        self.pull_only.entry(to_shard).or_default().insert(item);
    }

    /// Stops tracking the coded item `id`. Returns whether it was tracked.
    pub(super) fn remove(&mut self, id: &CodedId) -> bool {
        let item = match self.push.remove(id) {
            Some(item) => item,
            None => {
                let CodedId::ReceiptProof(proof) = id else {
                    return false;
                };
                let Some(map) = self.pull_only.get_mut(&proof.to_shard) else {
                    return false;
                };
                let item = map.remove(id);
                if map.is_empty() {
                    self.pull_only.remove(&proof.to_shard);
                }
                let Some(item) = item else {
                    return false;
                };
                item
            }
        };
        if let CodedId::ReceiptProof(proof) = id {
            self.done_receipt_proofs.remove(item.height, proof);
        }
        true
    }

    /// Records that `chunk` misses the contract code `hashes` too. Nothing for a chunk below the
    /// witness kind's lowest needed height.
    pub(super) fn add_code_need(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        hashes: HashSet<CodeHash>,
    ) {
        self.code.add_missing(heights, chunk, hashes);
    }

    /// Records that the contract code `code_hash` was delivered: no chunk misses it any more.
    pub(super) fn settle_code(&mut self, code_hash: &CodeHash) {
        self.code.remove_missing(code_hash);
    }

    /// Records `holder`, a verified sender of contract accesses for `chunk` listing `hashes`.
    /// Returns `true` if it is newly recorded; `false` for a known holder or a chunk below the
    /// witness kind's lowest needed height.
    pub(super) fn add_code_holder(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        holder: AccountId,
        hashes: &BTreeSet<CodeHash>,
    ) -> bool {
        self.code.insert_holder(heights, chunk, holder, hashes)
    }

    /// Records that the witness of `chunk` decoded under `commitment` with contract accesses
    /// `hashes`. Nothing for a chunk below the witness kind's lowest needed height.
    pub(super) fn add_witness_accesses(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        commitment: SpiceDataCommitment,
        hashes: &BTreeSet<CodeHash>,
    ) {
        self.code.insert_witness_accesses(heights, chunk, commitment, hashes);
    }

    /// Forgets `chunk`: the code it misses and its code sources.
    pub(super) fn release_code(&mut self, chunk: &AtHeight<SpiceChunkId>) {
        self.code.remove(chunk);
    }

    /// Forgets the missing code and code sources of the chunks below `height`.
    pub(super) fn prune_code_below(&mut self, height: BlockHeight) {
        self.code.prune_below(height);
    }

    /// The coded items at `height` whose block is off `canonical`, the canonical block there, if
    /// any.
    pub(super) fn coded_off_canonical(
        &self,
        height: BlockHeight,
        canonical: Option<CryptoHash>,
    ) -> Vec<CodedId> {
        self.push
            .ids_off_canonical(height, canonical)
            .chain(self.pull_only.values().flat_map(|map| map.ids_off_canonical(height, canonical)))
            .cloned()
            .collect()
    }

    /// Forgets the missing code and code sources of the chunks at `height` that are off
    /// `canonical`, the canonical block there, if any.
    pub(super) fn prune_code_off_canonical(
        &mut self,
        height: BlockHeight,
        canonical: Option<CryptoHash>,
    ) {
        self.code.remove_off_canonical(height, canonical);
    }

    /// Makes the tracked item `id` open to pulling; does nothing for an untracked one.
    pub(super) fn mark_pullable(&mut self, id: &CodedId) {
        if let Some(map) = self.map_of_mut(id) {
            map.mark_pullable(id);
        }
    }

    pub(super) fn stop_pulling(&mut self, id: &CodedId) {
        if let Some(map) = self.map_of_mut(id) {
            map.stop_pulling(id);
        }
    }

    /// Marks the tracked item `id` done and drops the parts it holds; does nothing for an untracked
    /// one.
    pub(super) fn mark_done(&mut self, id: &CodedId) {
        let Some(item) = self.coded_mut(id) else {
            return;
        };
        item.mark_done();
        let height = item.height;
        if let CodedId::ReceiptProof(proof) = id {
            self.done_receipt_proofs.insert(height, proof.clone(), ());
        }
    }

    pub(super) fn is_marked_done(&self, id: &CodedId) -> bool {
        self.coded(id).is_some_and(CodedItem::is_done)
    }

    /// The done receipt proofs at `heights`.
    pub(super) fn done_receipt_proofs_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = &ReceiptProofId> {
        self.done_receipt_proofs.range(heights).map(|(_, id, ())| id)
    }

    /// The pullable pushed items at the `heights` lowest heights holding any.
    pub(super) fn lowest_pullable_pushed(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &CodedItem> {
        self.push.lowest_pullable(heights)
    }

    /// The pullable receipt proofs at the `heights` lowest heights holding any, for each
    /// destination shard.
    pub(super) fn lowest_pullable_receipt_proofs(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &CodedItem> {
        self.pull_only.values().flat_map(move |map| map.lowest_pullable(heights))
    }

    /// The chunks missing contract code, lowest height first, one group per height. Each missing
    /// code comes with its sources at the chunk: the holders and decoded witness producers of the
    /// chunk whose own contract accesses list the code.
    pub(super) fn missing_code_by_height(
        &self,
    ) -> impl Iterator<Item = impl Iterator<Item = MissingCode<'_>>> {
        self.code.by_height().map(move |(_, chunks)| {
            chunks.iter().flat_map(move |(chunk, chunk_code)| {
                chunk_code.missing.iter().map(move |code_hash| MissingCode {
                    chunk,
                    code_hash,
                    sources: self.code_sources_of(chunk, chunk_code, code_hash),
                })
            })
        })
    }

    /// The accounts known to have executed `chunk` accessing `code_hash`: the holders in its
    /// `code` record whose list names it, and, while its witness is not done, the producers bound
    /// to a decoded commitment of the witness whose accesses name it.
    fn code_sources_of<'a>(
        &'a self,
        chunk: &AtHeight<SpiceChunkId>,
        code: &'a ChunkCode,
        code_hash: &CodeHash,
    ) -> Vec<&'a AccountId> {
        let holders = code
            .holders
            .iter()
            .filter(|(_, listed)| listed.contains(code_hash))
            .map(|(holder, _)| holder);
        let witness =
            self.coded(&CodedId::Witness(chunk.id().clone())).filter(|witness| !witness.is_done());
        let witness_producers = witness.into_iter().flat_map(|witness| {
            code.witness_accesses
                .iter()
                .filter(|(_, listed)| listed.contains(code_hash))
                .map(|(commitment, _)| witness.contributors(commitment))
        });
        let sources: HashSet<&AccountId> = holders.chain(witness_producers.flatten()).collect();
        sources.into_iter().collect()
    }

    /// The pushed items at `heights`.
    pub(super) fn push_ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = &CodedId> {
        self.push.ids_in(heights)
    }

    /// The heights in `heights` at which any map holds an item or a chunk misses code or has
    /// code sources.
    pub(super) fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> BTreeSet<BlockHeight> {
        self.push
            .heights_in(heights.clone())
            .chain(self.pull_only.values().flat_map(|map| map.heights_in(heights.clone())))
            .chain(self.code.heights_in(heights.clone()))
            .collect()
    }

    /// The pull-only receipt proofs into `to_shard` at `heights`.
    pub(super) fn pull_only_ids_in(
        &self,
        to_shard: ShardId,
        heights: impl RangeBounds<BlockHeight>,
    ) -> Vec<CodedId> {
        self.pull_only
            .get(&to_shard)
            .map_or_else(Vec::new, |map| map.ids_in(heights).cloned().collect())
    }

    /// The ids of the items of every map at `heights`, with their heights.
    #[cfg(test)]
    pub(super) fn ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> impl Iterator<Item = (BlockHeight, &CodedId)> {
        self.push.heights_and_ids_in(heights.clone()).chain(
            self.pull_only.values().flat_map(move |map| map.heights_and_ids_in(heights.clone())),
        )
    }

    /// Each code a chunk misses, named by that chunk.
    #[cfg(test)]
    pub(super) fn code_needs(&self) -> impl Iterator<Item = ContractCodeId> + '_ {
        self.code.missing_in(..).map(|(chunk, code_hash)| ContractCodeId {
            chunk: chunk.id().clone(),
            code_hash: code_hash.clone(),
        })
    }

    #[cfg(test)]
    pub(super) fn is_pullable(&self, id: &CodedId) -> bool {
        self.map_of(id).is_some_and(|map| map.is_pullable(id))
    }

    #[cfg(test)]
    pub(super) fn is_pull_only(&self, id: &CodedId) -> bool {
        self.pull_only_map(id).is_some_and(|map| map.contains(id))
    }
}

/// A chunk missing a contract code, with the accounts whose own execution of the chunk accessed
/// the code.
pub(super) struct MissingCode<'a> {
    pub(super) chunk: &'a AtHeight<SpiceChunkId>,
    pub(super) code_hash: &'a CodeHash,
    pub(super) sources: Vec<&'a AccountId>,
}
