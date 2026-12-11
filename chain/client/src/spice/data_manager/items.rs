use super::code_holders::CodeHolders;
use super::item::{CodeItem, CodedItem, FetchItem};
use super::{CodedId, DataId, remove_indexed};
use near_primitives::hash::CryptoHash;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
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
    /// The verified holders of each chunk's contract code.
    code_holders: CodeHolders,
    /// Senders of bytes not hashing to a code hash, each with the height certification passes
    /// before it is a source of that code again, however often the code's items are recreated.
    bad_code_senders: HashMap<CodeHash, HashMap<AccountId, BlockHeight>>,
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

    /// Records that `chunk`, whose block is at `height`, misses exactly the contract code `hashes`:
    /// tracks a pullable item for each code it newly misses and drops the items of the code it no
    /// longer misses. Nothing for a chunk below the pruned heights.
    pub(super) fn track_code_need(
        &mut self,
        chunk: &SpiceChunkId,
        height: BlockHeight,
        hashes: HashSet<CodeHash>,
    ) {
        if self.code_holders.is_pruned(height) {
            return;
        }
        let mut newly_missing = hashes;
        for id in self.code_ids_of(chunk, height) {
            let DataId::ContractCode { code_hash, .. } = &id else {
                unreachable!("the contract code lane holds only code ids");
            };
            if !newly_missing.remove(code_hash) {
                self.remove(&id);
            }
        }
        if newly_missing.is_empty() {
            return;
        }
        let map = self.pull_only.entry(PullOnlyLane::ContractCode).or_default();
        for code_hash in newly_missing {
            let item = FetchItem::Code(CodeItem::new(chunk.clone(), height, code_hash));
            let id = item.id();
            map.insert(item);
            map.mark_pullable(&id);
        }
    }

    /// The code items of `chunk`, whose block is at `height`.
    fn code_ids_of(&self, chunk: &SpiceChunkId, height: BlockHeight) -> Vec<DataId> {
        let Some(map) = self.pull_only.get(&PullOnlyLane::ContractCode) else {
            return Vec::new();
        };
        map.ids_in(height..=height)
            .filter(|id| matches!(id, DataId::ContractCode { chunk: of, .. } if of == chunk))
            .cloned()
            .collect()
    }

    /// Records `holder`, a verified sender of contract accesses for `chunk` at `height`. Returns
    /// `true` if it is newly recorded.
    pub(super) fn add_code_holder(
        &mut self,
        chunk: &SpiceChunkId,
        height: BlockHeight,
        holder: AccountId,
    ) -> bool {
        self.code_holders.insert(height, chunk, holder)
    }

    /// Keeps `sender`, which sent bytes not hashing to `code_hash`, out of that code's sources
    /// until certification passes `until`.
    pub(super) fn exclude_code_sender(
        &mut self,
        code_hash: &CodeHash,
        sender: AccountId,
        until: BlockHeight,
    ) {
        let senders = self.bad_code_senders.entry(code_hash.clone()).or_default();
        let excluded_until = senders.entry(sender).or_insert(until);
        *excluded_until = (*excluded_until).max(until);
    }

    /// Forgets `chunk` at `height`: its code items and its holders.
    pub(super) fn release_code(&mut self, chunk: &SpiceChunkId, height: BlockHeight) {
        for id in self.code_ids_of(chunk, height) {
            self.remove(&id);
        }
        self.code_holders.remove(height, chunk);
    }

    /// Forgets the code items and holders of the chunks below `height`, and the bad code senders
    /// excluded until a height below it.
    pub(super) fn prune_code_below(&mut self, height: BlockHeight) {
        self.code_holders.prune_below(height);
        self.bad_code_senders.retain(|_, senders| {
            senders.retain(|_, until| *until >= height);
            !senders.is_empty()
        });
        let pruned: Vec<DataId> = self
            .pull_only
            .get(&PullOnlyLane::ContractCode)
            .map_or_else(Vec::new, |map| map.ids_in(..height).cloned().collect());
        for id in pruned {
            self.remove(&id);
        }
    }

    /// Forgets the holders of the chunks at `height` that are off `canonical`, the canonical block
    /// there, if any.
    pub(super) fn prune_code_holders_off_canonical(
        &mut self,
        height: BlockHeight,
        canonical: Option<CryptoHash>,
    ) {
        self.code_holders.remove_off_canonical(height, canonical);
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

    /// The contract code to pull, lowest first, each with its sources. Walks the `heights` lowest
    /// heights holding a code item that has a source and whose code is not `delivered`. A code's
    /// sources are the holders and decoded witness producers of each chunk in those heights
    /// missing it, less its bad senders, each account once at its highest such chunk.
    pub(super) fn code_pools(
        &self,
        heights: NonZeroUsize,
        delivered: impl Fn(&CodeHash) -> bool,
    ) -> Vec<CodePool<'_>> {
        let Some(map) = self.pull_only.get(&PullOnlyLane::ContractCode) else {
            return Vec::new();
        };
        let mut chunk_sources: HashMap<&SpiceChunkId, Vec<&AccountId>> = HashMap::new();
        let mut codes: HashMap<&CodeHash, CodeWalk<'_>> = HashMap::new();
        let mut counted = 0;
        for (height, ids) in &map.pullable {
            if counted == heights.get() {
                break;
            }
            let mut has_source = false;
            for id in ids {
                let DataId::ContractCode { chunk, code_hash } = id else {
                    unreachable!("the contract code lane holds only code ids");
                };
                let code = codes.entry(code_hash).or_insert_with(|| CodeWalk {
                    delivered: delivered(code_hash),
                    bad_senders: self.bad_code_senders.get(code_hash),
                    lowest: *height,
                    chunks: Vec::new(),
                });
                if code.delivered {
                    continue;
                }
                let sources = chunk_sources
                    .entry(chunk)
                    .or_insert_with(|| self.code_sources_of(chunk, *height));
                if sources.iter().any(|account| !code.is_bad(account)) {
                    has_source = true;
                    code.chunks.push((chunk, *height));
                }
            }
            counted += usize::from(has_source);
        }
        let mut pools: Vec<CodePool<'_>> = codes
            .into_iter()
            .filter(|(_, code)| !code.chunks.is_empty())
            .map(|(code_hash, code)| {
                let mut highest: HashMap<&AccountId, (&SpiceChunkId, BlockHeight)> = HashMap::new();
                for &(chunk, height) in &code.chunks {
                    for account in
                        chunk_sources[chunk].iter().filter(|account| !code.is_bad(account))
                    {
                        let source = highest.entry(account).or_insert((chunk, height));
                        if height > source.1 {
                            *source = (chunk, height);
                        }
                    }
                }
                let sources = highest
                    .into_iter()
                    .map(|(account, (chunk, height))| Source { account, chunk, height })
                    .collect();
                CodePool { code_hash, lowest: code.lowest, sources }
            })
            .collect();
        pools.sort_by(|a, b| (a.lowest, a.code_hash).cmp(&(b.lowest, b.code_hash)));
        pools
    }

    /// The accounts known to have executed `chunk`, at `height`: the verified holders of its code
    /// and the producers bound to any commitment that decoded its witness.
    fn code_sources_of(&self, chunk: &SpiceChunkId, height: BlockHeight) -> Vec<&AccountId> {
        let witness_producers = self
            .coded(&CodedId::Witness(chunk.clone()))
            .map(CodedItem::decoded_contributors)
            .unwrap_or_default();
        let sources: HashSet<&AccountId> =
            self.code_holders.of(height, chunk).chain(witness_producers).collect();
        sources.into_iter().collect()
    }

    /// The pushed items at `heights`.
    pub(super) fn push_ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = &DataId> {
        self.push.ids_in(heights)
    }

    /// The heights in `heights` at which any map holds an item or a chunk has code holders.
    pub(super) fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> BTreeSet<BlockHeight> {
        self.push
            .heights_in(heights.clone())
            .chain(self.pull_only.values().flat_map(|map| map.heights_in(heights.clone())))
            .chain(self.code_holders.heights_in(heights.clone()))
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
        DataId::Coded(CodedId::ReceiptProof(id)) => Some(PullOnlyLane::ReceiptsInto(id.to_shard)),
        DataId::ContractCode { .. } => Some(PullOnlyLane::ContractCode),
        DataId::Coded(CodedId::Witness(_)) => None,
    }
}

/// One contract code to pull and where from.
pub(super) struct CodePool<'a> {
    pub(super) code_hash: &'a CodeHash,
    /// Height of the lowest chunk in the walked heights missing the code.
    pub(super) lowest: BlockHeight,
    /// Each source once, at its highest chunk missing the code.
    pub(super) sources: Vec<Source<'a>>,
}

/// An account known to have executed `chunk`, a chunk missing the code, so it can serve the code
/// for that chunk.
pub(super) struct Source<'a> {
    pub(super) account: &'a AccountId,
    pub(super) chunk: &'a SpiceChunkId,
    /// Height of the chunk's block.
    pub(super) height: BlockHeight,
}

/// What a walk over the code items learned about one code.
struct CodeWalk<'a> {
    delivered: bool,
    bad_senders: Option<&'a HashMap<AccountId, BlockHeight>>,
    /// Height of the first chunk walked that misses the code.
    lowest: BlockHeight,
    /// The walked chunks missing the code that have a source of it, with their heights.
    chunks: Vec<(&'a SpiceChunkId, BlockHeight)>,
}

impl CodeWalk<'_> {
    fn is_bad(&self, account: &AccountId) -> bool {
        self.bad_senders.is_some_and(|senders| senders.contains_key(account))
    }
}
