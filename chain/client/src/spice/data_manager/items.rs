use super::item::FetchItem;
use super::{DataId, remove_indexed};
use near_primitives::types::AccountId;
use near_primitives::types::{BlockHeight, EpochId, ShardId, SpiceChunkId};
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
    fn insert(&mut self, id: DataId, item: FetchItem) {
        self.by_height.entry(item.height).or_default().insert(id.clone());
        self.items.insert(id, item);
    }

    fn remove(&mut self, id: &DataId) -> Option<FetchItem> {
        let item = self.items.remove(id)?;
        remove_indexed(&mut self.by_height, item.height, id);
        remove_indexed(&mut self.pullable, item.height, id);
        remove_indexed(&mut self.done, item.height, id);
        Some(item)
    }

    fn mark_pullable(&mut self, id: &DataId) {
        if let Some(item) = self.items.get(id) {
            self.pullable.entry(item.height).or_default().insert(id.clone());
        }
    }

    fn stop_pulling(&mut self, id: &DataId) {
        if let Some(item) = self.items.get(id) {
            remove_indexed(&mut self.pullable, item.height, id);
        }
    }

    fn mark_done(&mut self, id: &DataId) {
        if let Some(item) = self.items.get_mut(id) {
            item.mark_done();
            self.done.entry(item.height).or_default().insert(id.clone());
        }
    }

    /// Moves the item `id` to `height`, keeping it pullable if it was.
    fn move_to(&mut self, id: &DataId, height: BlockHeight) {
        let Some(item) = self.items.get_mut(id) else {
            return;
        };
        let old_height = item.height;
        item.height = height;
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
        let indexed = self.done.get(&item.height).is_some_and(|ids| ids.contains(id));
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

    pub(super) fn get_mut(&mut self, id: &DataId) -> Option<&mut FetchItem> {
        self.map_of_mut(id)?.items.get_mut(id)
    }

    pub(super) fn contains(&self, id: &DataId) -> bool {
        self.map_of(id).is_some()
    }

    /// Tracks the untracked `id`, pushed to this node.
    pub(super) fn insert_push(&mut self, id: DataId, item: FetchItem) {
        debug_assert!(!self.contains(&id), "an item is tracked once");
        self.push.insert(id, item);
    }

    /// Tracks the untracked receipt proof or contract code `id`, which is only pulled.
    pub(super) fn insert_pull_only(&mut self, id: DataId, item: FetchItem) {
        debug_assert!(!self.contains(&id), "an item is tracked once");
        let lane = lane(&id).expect("only receipt proofs and contract code are pulled only");
        self.pull_only.entry(lane).or_default().insert(id, item);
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

    /// Re-aims the contract code item `id` at `anchor`, whose block is at `height` in
    /// `epoch_id`, above its current one: moves its height and pullable entries to `height` and
    /// resets its epochs. A holder that also produces the anchor's shard, given as
    /// `anchor_producers`, gets the anchor as its chunk; no holder's chunk is above the anchor.
    /// Does nothing for an untracked id.
    pub(super) fn reanchor(
        &mut self,
        id: &DataId,
        anchor: SpiceChunkId,
        height: BlockHeight,
        epoch_id: EpochId,
        next_epoch_id: EpochId,
        anchor_producers: &[AccountId],
    ) {
        let Some(map) = self.pull_only.get_mut(&PullOnlyLane::ContractCode) else {
            return;
        };
        let Some(item) = map.items.get_mut(id) else {
            return;
        };
        debug_assert!(item.height < height, "the anchor moves only up");
        item.epoch_id = epoch_id;
        item.next_epoch_id = next_epoch_id;
        let blob = item.blob_mut().expect("contract code is a blob");
        for (holder, chunk) in &mut blob.holders {
            if anchor_producers.contains(holder) {
                *chunk = anchor.clone();
            }
        }
        blob.anchor = anchor;
        map.move_to(id, height);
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

/// The pull-only lane of `id`; `None` for a witness, which is always pushed.
fn lane(id: &DataId) -> Option<PullOnlyLane> {
    match id {
        DataId::ReceiptProof(id) => Some(PullOnlyLane::ReceiptsInto(id.to_shard)),
        DataId::ContractCode(_) => Some(PullOnlyLane::ContractCode),
        DataId::Witness(_) => None,
    }
}
