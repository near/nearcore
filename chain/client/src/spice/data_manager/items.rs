use super::code_chunks::CodeChunks;
use super::item::{CodeItem, CodedItem, ExecutedChunk, FetchItem};
use super::{CodedId, DataId, remove_indexed};
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, SpiceChunkContractAccesses,
};
use near_primitives::types::AccountId;
use near_primitives::types::{BlockHeight, ShardId, SpiceChunkId};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeBounds;

/// Tracked items, indexed by their block's height.
#[derive(Default)]
struct ItemMap {
    items: HashMap<DataId, FetchItem>,
    by_height: BTreeMap<BlockHeight, HashSet<DataId>>,
    /// The ids of the items that may be pulled, by height.
    pullable: BTreeMap<BlockHeight, HashSet<DataId>>,
    /// The ids of the done items, by height.
    done: BTreeMap<BlockHeight, HashSet<DataId>>,
}

impl ItemMap {
    /// Tracks `item` under its own id.
    fn insert(&mut self, item: FetchItem) {
        let id = item.id();
        self.by_height.entry(item.height()).or_default().insert(id.clone());
        self.items.insert(id, item);
    }

    fn remove(&mut self, id: &DataId) -> Option<FetchItem> {
        let item = self.items.remove(id)?;
        remove_indexed(&mut self.by_height, item.height(), id);
        remove_indexed(&mut self.pullable, item.height(), id);
        remove_indexed(&mut self.done, item.height(), id);
        Some(item)
    }

    fn mark_pullable(&mut self, id: &DataId) {
        if let Some(item) = self.items.get(id) {
            self.pullable.entry(item.height()).or_default().insert(id.clone());
        }
    }

    fn stop_pulling(&mut self, id: &DataId) {
        if let Some(item) = self.items.get(id) {
            remove_indexed(&mut self.pullable, item.height(), id);
        }
    }

    fn mark_done(&mut self, id: &DataId) {
        if let Some(item) = self.items.get_mut(id) {
            item.mark_done();
            self.done.entry(item.height()).or_default().insert(id.clone());
        }
    }

    /// Re-indexes the item `id`, whose height changed from `old_height`, keeping it pullable if it
    /// was.
    fn reindex(&mut self, id: &DataId, old_height: BlockHeight) {
        let Some(item) = self.items.get(id) else {
            return;
        };
        let height = item.height();
        remove_indexed(&mut self.by_height, old_height, id);
        self.by_height.entry(height).or_default().insert(id.clone());
        if self.pullable.get(&old_height).is_some_and(|ids| ids.contains(id)) {
            remove_indexed(&mut self.pullable, old_height, id);
            self.pullable.entry(height).or_default().insert(id.clone());
        }
        debug_assert!(!item.is_done(), "only an item still fetched moves");
    }

    fn is_marked_done(&self, id: &DataId) -> bool {
        let Some(item) = self.items.get(id) else {
            return false;
        };
        let indexed = self.done.get(&item.height()).is_some_and(|ids| ids.contains(id));
        debug_assert_eq!(indexed, item.is_done(), "the done index matches the item's state");
        indexed
    }

    fn done_ids_in(&self, heights: impl RangeBounds<BlockHeight>) -> impl Iterator<Item = &DataId> {
        self.done.range(heights).flat_map(|(_, ids)| ids)
    }

    /// The pullable ids at the `heights` lowest heights holding any.
    fn lowest_pullable(&self, heights: NonZeroUsize) -> impl Iterator<Item = &DataId> {
        self.pullable.values().take(heights.get()).flatten()
    }

    fn ids_in(&self, heights: impl RangeBounds<BlockHeight>) -> impl Iterator<Item = &DataId> {
        self.by_height.range(heights).flat_map(|(_, ids)| ids)
    }

    fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = BlockHeight> + '_ {
        self.by_height.range(heights).map(|(height, _)| *height)
    }

    fn heights_and_ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = (BlockHeight, &DataId)> {
        self.by_height.range(heights).flat_map(|(height, ids)| ids.iter().map(|id| (*height, id)))
    }
}

/// The consumer that declares and releases a pull-only item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum PullOnlyLane {
    /// Receipt proofs into the shard, released by the chunk executor.
    ReceiptsInto(ShardId),
    /// Contract code, released by the chunk validator.
    ContractCode,
}

/// Every tracked item. An id is in one map, decided when it is first tracked: pushed items by
/// whether they are pushed to this node, pull-only items by their lane. It never moves.
#[derive(Default)]
pub(super) struct Items {
    /// Items pushed to this node. They expire below their kind's lowest needed height.
    push: ItemMap,
    /// Items only pulled, by lane. Their consumer declares and releases them.
    // TODO(spice-data-distribution): consider a fallback for a shard whose release never arrives.
    pull_only: HashMap<PullOnlyLane, ItemMap>,
    /// The contract code each chunk needs and who holds it. Pruned with the contract code lane.
    code_chunks: CodeChunks,
}

impl Items {
    fn map_of(&self, id: &DataId) -> Option<&ItemMap> {
        if self.push.items.contains_key(id) {
            return Some(&self.push);
        }
        self.pull_only.get(&lane(id)?).filter(|map| map.items.contains_key(id))
    }

    fn map_of_mut(&mut self, id: &DataId) -> Option<&mut ItemMap> {
        if self.push.items.contains_key(id) {
            return Some(&mut self.push);
        }
        self.pull_only.get_mut(&lane(id)?).filter(|map| map.items.contains_key(id))
    }

    pub(super) fn get(&self, id: &DataId) -> Option<&FetchItem> {
        self.map_of(id)?.items.get(id)
    }

    pub(super) fn coded(&self, id: &CodedId) -> Option<&CodedItem> {
        match self.get(&DataId::Coded(id.clone()))? {
            FetchItem::Coded(item) => Some(item),
            FetchItem::Code(_) => unreachable!("an item is keyed by its own id"),
        }
    }

    pub(super) fn coded_mut(&mut self, id: &CodedId) -> Option<&mut CodedItem> {
        let id = DataId::Coded(id.clone());
        match self.map_of_mut(&id)?.items.get_mut(&id)? {
            FetchItem::Coded(item) => Some(item),
            FetchItem::Code(_) => unreachable!("an item is keyed by its own id"),
        }
    }

    pub(super) fn code(&self, code_hash: &CodeHash) -> Option<&CodeItem> {
        match self.get(&DataId::ContractCode(code_hash.clone()))? {
            FetchItem::Code(item) => Some(item),
            FetchItem::Coded(_) => unreachable!("an item is keyed by its own id"),
        }
    }

    pub(super) fn code_mut(&mut self, code_hash: &CodeHash) -> Option<&mut CodeItem> {
        self.code_lane_mut()?.items.get_mut(&DataId::ContractCode(code_hash.clone())).map(as_code)
    }

    fn code_lane_mut(&mut self) -> Option<&mut ItemMap> {
        self.pull_only.get_mut(&PullOnlyLane::ContractCode)
    }

    pub(super) fn contains(&self, id: &DataId) -> bool {
        self.map_of(id).is_some()
    }

    /// Tracks the untracked `item`, pushed to this node.
    pub(super) fn insert_push(&mut self, item: FetchItem) {
        debug_assert!(!self.contains(&item.id()), "an item is tracked once");
        self.push.insert(item);
    }

    /// Tracks the untracked receipt proof or contract code `item`, which is only pulled.
    pub(super) fn insert_pull_only(&mut self, item: FetchItem) {
        let id = item.id();
        debug_assert!(!self.contains(&id), "an item is tracked once");
        let lane = lane(&id).expect("only receipt proofs and contract code are pulled only");
        self.pull_only.entry(lane).or_default().insert(item);
    }

    pub(super) fn remove(&mut self, id: &DataId) -> Option<FetchItem> {
        if let Some(item) = self.push.remove(id) {
            return Some(item);
        }
        let lane = lane(id)?;
        let map = self.pull_only.get_mut(&lane)?;
        let item = map.remove(id);
        if map.items.is_empty() {
            self.pull_only.remove(&lane);
        }
        item
    }

    /// Records that `needing` needs the contract code `hashes`, held by the chunk's verified
    /// holders and by `witness_producers`, all known to have executed it. An untracked item is
    /// tracked as pullable, anchored at `needing`. A tracked one moves its anchor to `needing`
    /// when `needing` is higher.
    pub(super) fn track_code_need(
        &mut self,
        needing: &ExecutedChunk,
        hashes: HashSet<CodeHash>,
        witness_producers: &[AccountId],
    ) {
        let code_chunk = self.code_chunks.get_or_default(needing.height, &needing.chunk);
        code_chunk.needed.extend(hashes.iter().cloned());
        let holders: Vec<AccountId> =
            code_chunk.holders.iter().chain(witness_producers).cloned().collect();
        let map = self.pull_only.entry(PullOnlyLane::ContractCode).or_default();
        for code_hash in hashes {
            let id = DataId::ContractCode(code_hash.clone());
            let Some(item) = map.items.get_mut(&id).map(as_code) else {
                let mut item = CodeItem::new(code_hash, needing.height, needing.chunk.clone());
                item.add_holders(&holders, needing);
                map.insert(FetchItem::Code(item));
                map.mark_pullable(&id);
                continue;
            };
            item.add_holders(&holders, needing);
            let old_height = item.height;
            if old_height < needing.height {
                item.move_anchor_up(needing);
                map.reindex(&id, old_height);
            }
        }
    }

    /// Records `holder`, a verified sender of contract accesses for `chunk` at `height`, and adds
    /// it to every code item the chunk needs.
    pub(super) fn add_code_holder(
        &mut self,
        chunk: &SpiceChunkId,
        height: BlockHeight,
        holder: AccountId,
    ) {
        let code_chunk = self.code_chunks.get_or_default(height, chunk);
        code_chunk.holders.insert(holder.clone());
        let Some(map) = self.pull_only.get_mut(&PullOnlyLane::ContractCode) else {
            return;
        };
        let executed = ExecutedChunk { height, chunk: chunk.clone() };
        for code_hash in &code_chunk.needed {
            let id = DataId::ContractCode(code_hash.clone());
            if let Some(item) = map.items.get_mut(&id).map(as_code) {
                item.add_holders([&holder], &executed);
            }
        }
    }

    /// Forgets `chunk` at `height`, and returns the code items anchored at it.
    pub(super) fn release_code(
        &mut self,
        chunk: &SpiceChunkId,
        height: BlockHeight,
    ) -> Vec<DataId> {
        let Some(code_chunk) = self.code_chunks.remove(height, chunk) else {
            return Vec::new();
        };
        code_chunk
            .needed
            .into_iter()
            .filter(|code_hash| self.code(code_hash).is_some_and(|item| &item.anchor == chunk))
            .map(DataId::ContractCode)
            .collect()
    }

    /// Keeps `accesses`, signed by `sender`, until its block is known.
    pub(super) fn park_code_claim(
        &mut self,
        sender: AccountId,
        accesses: SpiceChunkContractAccesses,
    ) {
        self.code_chunks.park(sender, accesses);
    }

    /// The contract accesses parked for `chunk`, no longer kept.
    pub(super) fn take_parked_code_claims(
        &mut self,
        chunk: &SpiceChunkId,
    ) -> Vec<SpiceChunkContractAccesses> {
        self.code_chunks.take_parked(chunk)
    }

    /// Forgets the chunks needing code below `height`, and the holders of every code item whose
    /// known chunk is below it.
    pub(super) fn prune_code_below(&mut self, height: BlockHeight) {
        self.code_chunks.prune(..height);
        let Some(map) = self.code_lane_mut() else {
            return;
        };
        for item in map.items.values_mut().map(as_code) {
            item.forget_holders_below(height);
        }
    }

    /// Makes the tracked item `id` open to pulling; does nothing for an untracked one.
    pub(super) fn mark_pullable(&mut self, id: &DataId) {
        if let Some(map) = self.map_of_mut(id) {
            map.mark_pullable(id);
        }
    }

    pub(super) fn stop_pulling(&mut self, id: &DataId) {
        if let Some(map) = self.map_of_mut(id) {
            map.stop_pulling(id);
        }
    }

    /// Marks the tracked item `id` done and drops the parts it holds; does nothing for an untracked
    /// one.
    pub(super) fn mark_done(&mut self, id: &DataId) {
        if let Some(map) = self.map_of_mut(id) {
            map.mark_done(id);
        }
    }

    pub(super) fn is_marked_done(&self, id: &DataId) -> bool {
        self.map_of(id).is_some_and(|map| map.is_marked_done(id))
    }

    /// The done items of every map at `heights`.
    pub(super) fn done_ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> impl Iterator<Item = &DataId> {
        self.push
            .done_ids_in(heights.clone())
            .chain(self.pull_only.values().flat_map(move |map| map.done_ids_in(heights.clone())))
    }

    /// The pullable pushed items at the `heights` lowest heights holding any.
    pub(super) fn lowest_pullable_pushed(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &DataId> {
        self.push.lowest_pullable(heights)
    }

    /// The pullable receipt proofs at the `heights` lowest heights holding any, for each
    /// destination shard.
    pub(super) fn lowest_pullable_receipt_proofs(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &DataId> {
        self.pull_only
            .iter()
            .filter(|(lane, _)| matches!(lane, PullOnlyLane::ReceiptsInto(_)))
            .flat_map(move |(_, map)| map.lowest_pullable(heights))
    }

    /// The pullable contract code items at the `heights` lowest heights holding any.
    pub(super) fn lowest_pullable_code(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &DataId> {
        self.pull_only
            .get(&PullOnlyLane::ContractCode)
            .into_iter()
            .flat_map(move |map| map.lowest_pullable(heights))
    }

    /// The pushed items at `heights`.
    pub(super) fn push_ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = &DataId> {
        self.push.ids_in(heights)
    }

    /// The heights in `heights` at which any map holds an item.
    pub(super) fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> BTreeSet<BlockHeight> {
        self.push
            .heights_in(heights.clone())
            .chain(self.pull_only.values().flat_map(move |map| map.heights_in(heights.clone())))
            .collect()
    }

    /// The items of every map at `heights`, with their heights.
    pub(super) fn ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> impl Iterator<Item = (BlockHeight, &DataId)> {
        self.push.heights_and_ids_in(heights.clone()).chain(
            self.pull_only.values().flat_map(move |map| map.heights_and_ids_in(heights.clone())),
        )
    }

    /// The pull-only items of `lane` at `heights`.
    pub(super) fn pull_only_ids_in(
        &self,
        lane: PullOnlyLane,
        heights: impl RangeBounds<BlockHeight>,
    ) -> Vec<DataId> {
        self.pull_only
            .get(&lane)
            .map_or_else(Vec::new, |map| map.ids_in(heights).cloned().collect())
    }

    #[cfg(test)]
    pub(super) fn is_pullable(&self, id: &DataId) -> bool {
        self.map_of(id).is_some_and(|map| map.pullable.values().any(|ids| ids.contains(id)))
    }

    #[cfg(test)]
    pub(super) fn is_pull_only(&self, id: &DataId) -> bool {
        self.contains(id) && !self.push.items.contains_key(id)
    }
}

/// The code item in the contract code lane, where every item is a code item: a pull-only item's
/// lane is read from its own id.
fn as_code(item: &mut FetchItem) -> &mut CodeItem {
    match item {
        FetchItem::Code(item) => item,
        FetchItem::Coded(_) => unreachable!("the contract code lane holds only code items"),
    }
}

/// The pull-only lane of `id`; `None` for a witness, which is always pushed.
fn lane(id: &DataId) -> Option<PullOnlyLane> {
    match id {
        DataId::Coded(CodedId::ReceiptProof(id)) => Some(PullOnlyLane::ReceiptsInto(id.to_shard)),
        DataId::ContractCode(_) => Some(PullOnlyLane::ContractCode),
        DataId::Coded(CodedId::Witness(_)) => None,
    }
}
