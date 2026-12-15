#[cfg(test)]
use super::DataId;
use super::code_holders::CodeHolders;
use super::heights::ChainHeights;
use super::item::{CodeItem, CodedItem};
use super::{AtHeight, CodedId, ReceiptProofId, remove_indexed};
use map::{ItemMap, PullableMap, TrackedItem};
use near_primitives::hash::CryptoHash;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeBounds;

mod map {
    use super::super::remove_indexed;
    use near_primitives::hash::CryptoHash;
    use near_primitives::types::BlockHeight;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::hash::Hash;
    use std::num::NonZeroUsize;
    use std::ops::{Deref, RangeBounds};

    /// An item an `ItemMap` holds, keyed by its own id.
    pub(super) trait TrackedItem {
        type Id: Clone + Eq + Hash;

        fn id(&self) -> Self::Id;

        /// Height of the item's block.
        fn height(&self) -> BlockHeight;

        /// Hash of the item's block.
        fn block_hash(&self) -> &CryptoHash;
    }

    /// Tracked items of one kind, indexed by their block's height.
    pub(super) struct ItemMap<I: TrackedItem> {
        items: HashMap<I::Id, I>,
        by_height: BTreeMap<BlockHeight, HashSet<I::Id>>,
    }

    impl<I: TrackedItem> Default for ItemMap<I> {
        fn default() -> Self {
            Self { items: HashMap::new(), by_height: BTreeMap::new() }
        }
    }

    impl<I: TrackedItem> ItemMap<I> {
        /// Tracks `item` under its own id.
        pub(super) fn insert(&mut self, item: I) {
            let id = item.id();
            self.by_height.entry(item.height()).or_default().insert(id.clone());
            self.items.insert(id, item);
        }

        pub(super) fn remove(&mut self, id: &I::Id) -> Option<I> {
            let item = self.items.remove(id)?;
            remove_indexed(&mut self.by_height, item.height(), id);
            Some(item)
        }

        pub(super) fn get(&self, id: &I::Id) -> Option<&I> {
            self.items.get(id)
        }

        pub(super) fn contains(&self, id: &I::Id) -> bool {
            self.items.contains_key(id)
        }

        pub(super) fn is_empty(&self) -> bool {
            self.items.is_empty()
        }

        /// The ids at each height, lowest first.
        pub(super) fn by_height(&self) -> impl Iterator<Item = (BlockHeight, &HashSet<I::Id>)> {
            self.by_height.iter().map(|(height, ids)| (*height, ids))
        }

        pub(super) fn ids_in(
            &self,
            heights: impl RangeBounds<BlockHeight>,
        ) -> impl Iterator<Item = &I::Id> {
            self.by_height.range(heights).flat_map(|(_, ids)| ids)
        }

        /// The ids of the items at `height` whose block is not `canonical`, the canonical block
        /// there, if any.
        pub(super) fn ids_off_canonical(
            &self,
            height: BlockHeight,
            canonical: Option<CryptoHash>,
        ) -> impl Iterator<Item = &I::Id> {
            self.by_height
                .get(&height)
                .into_iter()
                .flatten()
                .filter(move |id| Some(*self.items[*id].block_hash()) != canonical)
        }

        pub(super) fn heights_in(
            &self,
            heights: impl RangeBounds<BlockHeight>,
        ) -> impl Iterator<Item = BlockHeight> + '_ {
            self.by_height.range(heights).map(|(height, _)| *height)
        }

        #[cfg(test)]
        pub(super) fn heights_and_ids_in(
            &self,
            heights: impl RangeBounds<BlockHeight>,
        ) -> impl Iterator<Item = (BlockHeight, &I::Id)> {
            self.by_height
                .range(heights)
                .flat_map(|(height, ids)| ids.iter().map(|id| (*height, id)))
        }
    }

    /// Tracked items of one kind that are pulled only once opened, with the open ones indexed by
    /// height.
    pub(super) struct PullableMap<I: TrackedItem> {
        map: ItemMap<I>,
        /// The ids of the items that may be pulled, by height.
        pullable: BTreeMap<BlockHeight, HashSet<I::Id>>,
    }

    impl<I: TrackedItem> Default for PullableMap<I> {
        fn default() -> Self {
            Self { map: ItemMap::default(), pullable: BTreeMap::new() }
        }
    }

    impl<I: TrackedItem> Deref for PullableMap<I> {
        type Target = ItemMap<I>;

        fn deref(&self) -> &ItemMap<I> {
            &self.map
        }
    }

    impl<I: TrackedItem> PullableMap<I> {
        /// Tracks `item` under its own id, not open to pulling.
        pub(super) fn insert(&mut self, item: I) {
            self.map.insert(item);
        }

        pub(super) fn remove(&mut self, id: &I::Id) -> Option<I> {
            let item = self.map.remove(id)?;
            remove_indexed(&mut self.pullable, item.height(), id);
            Some(item)
        }

        pub(super) fn get_mut(&mut self, id: &I::Id) -> Option<&mut I> {
            self.map.items.get_mut(id)
        }

        pub(super) fn mark_pullable(&mut self, id: &I::Id) {
            if let Some(item) = self.map.get(id) {
                self.pullable.entry(item.height()).or_default().insert(id.clone());
            }
        }

        pub(super) fn stop_pulling(&mut self, id: &I::Id) {
            if let Some(item) = self.map.get(id) {
                remove_indexed(&mut self.pullable, item.height(), id);
            }
        }

        /// The pullable items at the `heights` lowest heights holding any.
        pub(super) fn lowest_pullable(&self, heights: NonZeroUsize) -> impl Iterator<Item = &I> {
            self.pullable.values().take(heights.get()).flatten().map(|id| &self.map.items[id])
        }

        #[cfg(test)]
        pub(super) fn is_pullable(&self, id: &I::Id) -> bool {
            self.pullable.values().any(|ids| ids.contains(id))
        }
    }
}

impl TrackedItem for CodedItem {
    type Id = CodedId;

    fn id(&self) -> CodedId {
        self.id.clone()
    }

    fn height(&self) -> BlockHeight {
        self.height
    }

    fn block_hash(&self) -> &CryptoHash {
        &self.id.producing_chunk().block_hash
    }
}

impl TrackedItem for CodeItem {
    type Id = CodeItem;

    fn id(&self) -> CodeItem {
        self.clone()
    }

    fn height(&self) -> BlockHeight {
        self.chunk.height()
    }

    fn block_hash(&self) -> &CryptoHash {
        &self.chunk.id().block_hash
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

/// Every tracked item. A coded id is in one map, decided when it is first tracked: pushed items by
/// whether they are pushed to this node, pull-only receipt proofs by their destination shard. It
/// never moves.
#[derive(Default)]
pub(super) struct Items {
    /// Items pushed to this node. They expire below their kind's lowest needed height.
    push: PullableMap<CodedItem>,
    /// Receipt proofs only pulled, by destination shard. Their consumer, the chunk executor,
    /// declares and releases them.
    // TODO(spice-data-distribution): consider a fallback for a shard whose release never arrives.
    pull_only: HashMap<ShardId, PullableMap<CodedItem>>,
    /// The done receipt proofs of every map, by height.
    done_receipt_proofs: BTreeMap<BlockHeight, HashSet<ReceiptProofId>>,
    /// The contract code each chunk misses, only pulled, and pullable while tracked. Its consumer,
    /// the chunk validator, declares and releases it.
    code: ItemMap<CodeItem>,
    /// The verified holders of each chunk's contract code. Pruned below the witness kind's lowest
    /// needed height.
    code_holders: CodeHolders,
    /// Senders of bytes not hashing to a code hash, each with the height certification passes
    /// before it is a source of that code again, however often the code's items are recreated.
    bad_code_senders: HashMap<CodeHash, HashMap<AccountId, BlockHeight>>,
}

impl Items {
    /// The pull-only map a receipt proof `id` would be in; `None` for a witness, which is always
    /// pushed.
    fn pull_only_map(&self, id: &CodedId) -> Option<&PullableMap<CodedItem>> {
        let CodedId::ReceiptProof(proof) = id else {
            return None;
        };
        self.pull_only.get(&proof.to_shard)
    }

    fn map_of(&self, id: &CodedId) -> Option<&PullableMap<CodedItem>> {
        if self.push.contains(id) {
            return Some(&self.push);
        }
        self.pull_only_map(id).filter(|map| map.contains(id))
    }

    fn map_of_mut(&mut self, id: &CodedId) -> Option<&mut PullableMap<CodedItem>> {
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
            remove_indexed(&mut self.done_receipt_proofs, item.height, proof);
        }
        true
    }

    /// Records that `chunk` misses exactly the contract code `hashes`: tracks an item for each code
    /// it newly misses and drops the items of the code it no longer misses. Nothing for a chunk
    /// below the witness kind's lowest needed height.
    pub(super) fn track_code_need(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        hashes: HashSet<CodeHash>,
    ) {
        if heights.code_expired(chunk) {
            return;
        }
        let mut newly_missing = hashes;
        for item in self.code_items_of(chunk) {
            if !newly_missing.remove(&item.code_hash) {
                self.code.remove(&item);
            }
        }
        for code_hash in newly_missing {
            self.code.insert(CodeItem { chunk: chunk.clone(), code_hash });
        }
    }

    /// The code items of `chunk`.
    fn code_items_of(&self, chunk: &AtHeight<SpiceChunkId>) -> Vec<CodeItem> {
        let at_height = chunk.height()..=chunk.height();
        self.code.ids_in(at_height).filter(|item| item.chunk == *chunk).cloned().collect()
    }

    /// Records `holder`, a verified sender of contract accesses for `chunk`. Returns `true` if it
    /// is newly recorded; `false` for a known holder or a chunk below the witness kind's lowest
    /// needed height.
    pub(super) fn add_code_holder(
        &mut self,
        heights: &ChainHeights,
        chunk: &AtHeight<SpiceChunkId>,
        holder: AccountId,
    ) -> bool {
        if heights.code_expired(chunk) {
            return false;
        }
        self.code_holders.insert(chunk, holder)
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

    /// Forgets `chunk`: its code items and its holders.
    pub(super) fn release_code(&mut self, chunk: &AtHeight<SpiceChunkId>) {
        for item in self.code_items_of(chunk) {
            self.code.remove(&item);
        }
        self.code_holders.remove(chunk);
    }

    /// Forgets the code items and holders of the chunks below `height`, and the bad code senders
    /// excluded until a height below it.
    pub(super) fn prune_code_below(&mut self, height: BlockHeight) {
        self.code_holders.prune_below(height);
        self.bad_code_senders.retain(|_, senders| {
            senders.retain(|_, until| *until >= height);
            !senders.is_empty()
        });
        let pruned: Vec<CodeItem> = self.code.ids_in(..height).cloned().collect();
        for item in pruned {
            self.code.remove(&item);
        }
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

    /// Forgets the code items and holders of the chunks at `height` that are off `canonical`, the
    /// canonical block there, if any.
    pub(super) fn prune_code_off_canonical(
        &mut self,
        height: BlockHeight,
        canonical: Option<CryptoHash>,
    ) {
        let pruned: Vec<CodeItem> =
            self.code.ids_off_canonical(height, canonical).cloned().collect();
        for item in pruned {
            self.code.remove(&item);
        }
        self.code_holders.remove_off_canonical(height, canonical);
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
            self.done_receipt_proofs.entry(height).or_default().insert(proof.clone());
        }
    }

    pub(super) fn is_done(&self, id: &CodedId) -> bool {
        self.coded(id).is_some_and(CodedItem::is_done)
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

    /// The contract code to pull, lowest first, each with its sources. Walks the `heights` lowest
    /// heights holding a code item that has a source and whose code is not `delivered`. A code's
    /// sources are the holders and decoded witness producers of each chunk in those heights
    /// missing it, less its bad senders, each account once at its highest such chunk.
    pub(super) fn code_pools(
        &self,
        heights: NonZeroUsize,
        delivered: impl Fn(&CodeHash) -> bool,
    ) -> Vec<CodePool<'_>> {
        let mut chunk_sources: HashMap<&AtHeight<SpiceChunkId>, Vec<&AccountId>> = HashMap::new();
        let mut codes: HashMap<&CodeHash, CodeWalk<'_>> = HashMap::new();
        let mut counted = 0;
        for (height, ids) in self.code.by_height() {
            if counted == heights.get() {
                break;
            }
            let mut has_source = false;
            for CodeItem { chunk, code_hash } in ids {
                let code = codes.entry(code_hash).or_insert_with(|| CodeWalk {
                    delivered: delivered(code_hash),
                    bad_senders: self.bad_code_senders.get(code_hash),
                    lowest: height,
                    chunks: Vec::new(),
                });
                if code.delivered {
                    continue;
                }
                let sources =
                    chunk_sources.entry(chunk).or_insert_with(|| self.code_sources_of(chunk));
                if sources.iter().any(|account| !code.is_bad(account)) {
                    has_source = true;
                    code.chunks.push(chunk);
                }
            }
            counted += usize::from(has_source);
        }
        let mut pools: Vec<CodePool<'_>> = codes
            .into_iter()
            .filter(|(_, code)| !code.chunks.is_empty())
            .map(|(code_hash, code)| {
                let mut highest: HashMap<&AccountId, &AtHeight<SpiceChunkId>> = HashMap::new();
                for &chunk in &code.chunks {
                    for account in
                        chunk_sources[chunk].iter().filter(|account| !code.is_bad(account))
                    {
                        let source = highest.entry(account).or_insert(chunk);
                        if chunk.height() > source.height() {
                            *source = chunk;
                        }
                    }
                }
                let sources =
                    highest.into_iter().map(|(account, chunk)| Source { account, chunk }).collect();
                CodePool { code_hash, lowest: code.lowest, sources }
            })
            .collect();
        pools.sort_by(|a, b| (a.lowest, a.code_hash).cmp(&(b.lowest, b.code_hash)));
        pools
    }

    /// The accounts known to have executed `chunk`: the verified holders of its code and the
    /// producers bound to any commitment that decoded its witness.
    fn code_sources_of(&self, chunk: &AtHeight<SpiceChunkId>) -> Vec<&AccountId> {
        let witness_producers = self
            .coded(&CodedId::Witness(chunk.id().clone()))
            .map(CodedItem::decoded_contributors)
            .unwrap_or_default();
        let sources: HashSet<&AccountId> =
            self.code_holders.of(chunk).chain(witness_producers).collect();
        sources.into_iter().collect()
    }

    /// The pushed items at `heights`.
    pub(super) fn push_ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = &CodedId> {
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
            .chain(self.code.heights_in(heights.clone()))
            .chain(self.code_holders.heights_in(heights.clone()))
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

    /// Whether an item for `id` exists, in any state.
    #[cfg(test)]
    pub(super) fn tracks(&self, id: &DataId) -> bool {
        match id {
            DataId::Coded(id) => self.contains(id),
            DataId::ContractCode { chunk, code_hash } => self
                .code
                .ids_in(..)
                .any(|item| item.chunk.id() == chunk && item.code_hash == *code_hash),
        }
    }

    /// The ids of the items of every map at `heights`, with their heights.
    #[cfg(test)]
    pub(super) fn ids_in(
        &self,
        heights: impl RangeBounds<BlockHeight> + Clone,
    ) -> impl Iterator<Item = (BlockHeight, DataId)> {
        let coded = self
            .push
            .heights_and_ids_in(heights.clone())
            .chain(self.pull_only.values().flat_map({
                let heights = heights.clone();
                move |map| map.heights_and_ids_in(heights.clone())
            }))
            .map(|(height, id)| (height, DataId::Coded(id.clone())));
        let code = self.code.heights_and_ids_in(heights).map(|(height, item)| {
            let id = DataId::ContractCode {
                chunk: item.chunk.id().clone(),
                code_hash: item.code_hash.clone(),
            };
            (height, id)
        });
        coded.chain(code)
    }

    #[cfg(test)]
    pub(super) fn is_pullable(&self, id: &DataId) -> bool {
        match id {
            DataId::Coded(id) => self.map_of(id).is_some_and(|map| map.is_pullable(id)),
            DataId::ContractCode { .. } => self.tracks(id),
        }
    }

    #[cfg(test)]
    pub(super) fn is_pull_only(&self, id: &DataId) -> bool {
        match id {
            DataId::Coded(id) => self.pull_only_map(id).is_some_and(|map| map.contains(id)),
            DataId::ContractCode { .. } => self.tracks(id),
        }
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
    pub(super) chunk: &'a AtHeight<SpiceChunkId>,
}

/// What a walk over the code items learned about one code.
struct CodeWalk<'a> {
    delivered: bool,
    bad_senders: Option<&'a HashMap<AccountId, BlockHeight>>,
    /// Height of the first chunk walked that misses the code.
    lowest: BlockHeight,
    /// The walked chunks missing the code that have a source of it.
    chunks: Vec<&'a AtHeight<SpiceChunkId>>,
}

impl CodeWalk<'_> {
    fn is_bad(&self, account: &AccountId) -> bool {
        self.bad_senders.is_some_and(|senders| senders.contains_key(account))
    }
}
