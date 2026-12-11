use super::code_chunks::CodeChunks;
use super::heights::ChainHeights;
use super::item::CodedItem;
use super::{AtHeight, CodedId, DataId, ReceiptProofId, remove_indexed};
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeBounds;

/// Tracked items, indexed by their block's height.
#[derive(Default)]
struct ItemMap {
    items: HashMap<DataId, CodedItem>,
    by_height: BTreeMap<BlockHeight, HashSet<DataId>>,
    /// The ids of the items that may be pulled, by height.
    pullable: BTreeMap<BlockHeight, HashSet<DataId>>,
}

impl ItemMap {
    /// Tracks `item` under its own id.
    fn insert(&mut self, item: CodedItem) {
        let id = DataId::Coded(item.id.clone());
        self.by_height.entry(item.height).or_default().insert(id.clone());
        self.items.insert(id, item);
    }

    fn remove(&mut self, id: &DataId) -> Option<CodedItem> {
        let item = self.items.remove(id)?;
        remove_indexed(&mut self.by_height, item.height, id);
        remove_indexed(&mut self.pullable, item.height, id);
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

/// Every tracked item. An id is in one map, decided when it is first tracked by whether it is
/// pushed to this node, and never moves.
#[derive(Default)]
pub(super) struct Items {
    /// Items pushed to this node. They expire below their kind's lowest needed height.
    push: ItemMap,
    /// Items only pulled, by destination shard. The chunk executor declares and releases them.
    // TODO(spice-data-distribution): consider a fallback for a shard whose release never arrives.
    pull_only: HashMap<ShardId, ItemMap>,
    /// The done receipt proofs of every map, by height.
    done_receipt_proofs: BTreeMap<BlockHeight, HashSet<ReceiptProofId>>,
    /// The senders of each chunk's contract accesses. Pruned below the witness kind's lowest
    /// needed height.
    code_chunks: CodeChunks,
}

impl Items {
    /// Records `holder`, a verified sender of contract accesses for `chunk` at `height`. Returns
    /// `true` if it is newly recorded.
    pub(super) fn add_code_holder(
        &mut self,
        chunk: &SpiceChunkId,
        height: BlockHeight,
        holder: AccountId,
    ) -> bool {
        self.code_chunks
            .get_or_default(height, chunk)
            .is_some_and(|chunk| chunk.holders.insert(holder))
    }

    /// Forgets the senders of contract accesses for chunks below `height`.
    pub(super) fn prune_code_below(&mut self, height: BlockHeight) {
        self.code_chunks.prune_below(height);
    }

    fn map_of(&self, id: &DataId) -> Option<&ItemMap> {
        if self.push.items.contains_key(id) {
            return Some(&self.push);
        }
        self.pull_only.get(&to_shard(id)?).filter(|map| map.items.contains_key(id))
    }

    fn map_of_mut(&mut self, id: &DataId) -> Option<&mut ItemMap> {
        if self.push.items.contains_key(id) {
            return Some(&mut self.push);
        }
        self.pull_only.get_mut(&to_shard(id)?).filter(|map| map.items.contains_key(id))
    }

    pub(super) fn get(&self, id: &DataId) -> Option<&CodedItem> {
        self.map_of(id)?.items.get(id)
    }

    pub(super) fn coded(&self, id: &CodedId) -> Option<&CodedItem> {
        self.get(&DataId::Coded(id.clone()))
    }

    pub(super) fn coded_mut(&mut self, id: &CodedId) -> Option<&mut CodedItem> {
        let id = DataId::Coded(id.clone());
        self.map_of_mut(&id)?.items.get_mut(&id)
    }

    pub(super) fn contains(&self, id: &DataId) -> bool {
        self.map_of(id).is_some()
    }

    /// Admits the pushed item `id` unless it is tracked or below its kind's lowest needed height.
    pub(super) fn admit_push(
        &self,
        heights: &ChainHeights,
        id: AtHeight<CodedId>,
    ) -> Option<PushAdmission> {
        if heights.expired(&id) || self.contains(&DataId::Coded(id.id().clone())) {
            return None;
        }
        Some(PushAdmission { id })
    }

    /// Tracks the pushed item `admission` admitted, produced by `producers`.
    pub(super) fn insert_push(&mut self, admission: PushAdmission, producers: Vec<AccountId>) {
        debug_assert!(
            !self.contains(&DataId::Coded(admission.id().clone())),
            "an item is tracked once"
        );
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
        debug_assert!(!self.contains(&DataId::Coded(id.id().clone())), "an item is tracked once");
        let item = CodedItem::new(id, producers);
        self.pull_only.entry(to_shard).or_default().insert(item);
    }

    pub(super) fn remove(&mut self, id: &DataId) -> Option<CodedItem> {
        let item = match self.push.remove(id) {
            Some(item) => item,
            None => {
                let to_shard = to_shard(id)?;
                let map = self.pull_only.get_mut(&to_shard)?;
                let item = map.remove(id);
                if map.items.is_empty() {
                    self.pull_only.remove(&to_shard);
                }
                item?
            }
        };
        if let DataId::Coded(CodedId::ReceiptProof(proof)) = id {
            remove_indexed(&mut self.done_receipt_proofs, item.height, proof);
        }
        Some(item)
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
        let DataId::Coded(id) = id;
        let Some(item) = self.coded_mut(id) else {
            return;
        };
        item.mark_done();
        let height = item.height;
        if let CodedId::ReceiptProof(proof) = id {
            self.done_receipt_proofs.entry(height).or_default().insert(proof.clone());
        }
    }

    pub(super) fn is_done(&self, id: &DataId) -> bool {
        self.get(id).is_some_and(CodedItem::is_done)
    }

    /// The done receipt proofs at `heights`.
    pub(super) fn done_receipt_proofs_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = &ReceiptProofId> {
        self.done_receipt_proofs.range(heights).flat_map(|(_, ids)| ids)
    }

    /// The pullable pushed items at the `heights` lowest heights holding any.
    pub(super) fn lowest_pullable_pushed(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &DataId> {
        self.push.lowest_pullable(heights)
    }

    /// The pullable pull-only items at the `heights` lowest heights holding any, for each
    /// destination shard.
    pub(super) fn lowest_pullable_pull_only(
        &self,
        heights: NonZeroUsize,
    ) -> impl Iterator<Item = &DataId> {
        self.pull_only.values().flat_map(move |map| map.lowest_pullable(heights))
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

    /// The pulled-only items into `to_shard` at `heights`.
    pub(super) fn pull_only_ids_in(
        &self,
        to_shard: ShardId,
        heights: impl RangeBounds<BlockHeight>,
    ) -> Vec<DataId> {
        self.pull_only
            .get(&to_shard)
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

/// The destination shard of a receipt proof; `None` for other kinds.
fn to_shard(id: &DataId) -> Option<ShardId> {
    match id {
        DataId::Coded(CodedId::ReceiptProof(id)) => Some(id.to_shard),
        DataId::Coded(CodedId::Witness(_)) => None,
    }
}
