use near_primitives::types::BlockHeight;
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::mem;
use std::ops::RangeBounds;

/// Values keyed by a height and a key. A height is held only while it holds an entry.
#[derive(Debug)]
pub(super) struct ByHeight<K, V = ()> {
    heights: BTreeMap<BlockHeight, HashMap<K, V>>,
}

impl<K, V> Default for ByHeight<K, V> {
    fn default() -> Self {
        Self { heights: BTreeMap::new() }
    }
}

impl<K: Eq + Hash, V> ByHeight<K, V> {
    /// Puts `value` under `key` at `height`. Returns the value it replaces.
    pub(super) fn insert(&mut self, height: BlockHeight, key: K, value: V) -> Option<V> {
        self.heights.entry(height).or_default().insert(key, value)
    }

    /// The value under `key` at `height`, put there by `default` if there is none.
    pub(super) fn get_or_insert_with(
        &mut self,
        height: BlockHeight,
        key: K,
        default: impl FnOnce() -> V,
    ) -> &mut V {
        self.heights.entry(height).or_default().entry(key).or_insert_with(default)
    }

    pub(super) fn get(&self, height: BlockHeight, key: &K) -> Option<&V> {
        self.heights.get(&height)?.get(key)
    }

    #[cfg(test)]
    pub(super) fn contains(&self, height: BlockHeight, key: &K) -> bool {
        self.get(height, key).is_some()
    }

    pub(super) fn remove(&mut self, height: BlockHeight, key: &K) -> Option<V> {
        let at_height = self.heights.get_mut(&height)?;
        let value = at_height.remove(key);
        if at_height.is_empty() {
            self.heights.remove(&height);
        }
        value
    }

    /// Keeps at `height` only the entries `keep` accepts.
    pub(super) fn retain_at(&mut self, height: BlockHeight, keep: impl FnMut(&K, &mut V) -> bool) {
        let Some(at_height) = self.heights.get_mut(&height) else {
            return;
        };
        at_height.retain(keep);
        if at_height.is_empty() {
            self.heights.remove(&height);
        }
    }

    /// Keeps only the entries `keep` accepts.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&K, &mut V) -> bool) {
        self.heights.retain(|_, at_height| {
            at_height.retain(&mut keep);
            !at_height.is_empty()
        });
    }

    /// Removes the entries below `height`.
    pub(super) fn prune_below(&mut self, height: BlockHeight) {
        self.heights = self.heights.split_off(&height);
    }

    /// Removes the entries below `height` and returns them.
    pub(super) fn take_below(
        &mut self,
        height: BlockHeight,
    ) -> impl Iterator<Item = (K, V)> + use<K, V> {
        let kept = self.heights.split_off(&height);
        mem::replace(&mut self.heights, kept).into_values().flatten()
    }

    /// The heights in `heights` holding an entry, lowest first.
    pub(super) fn heights_in(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = BlockHeight> + '_ {
        self.heights.range(heights).map(|(height, _)| *height)
    }

    /// The entries at `heights`, lowest height first.
    pub(super) fn range(
        &self,
        heights: impl RangeBounds<BlockHeight>,
    ) -> impl Iterator<Item = (BlockHeight, &K, &V)> {
        self.heights
            .range(heights)
            .flat_map(|(height, entries)| entries.iter().map(|(key, value)| (*height, key, value)))
    }

    /// The entries at `height`.
    pub(super) fn at(&self, height: BlockHeight) -> impl Iterator<Item = (&K, &V)> {
        self.heights.get(&height).into_iter().flatten()
    }

    /// The entries of each height holding any, lowest first.
    pub(super) fn by_height(&self) -> impl Iterator<Item = (BlockHeight, &HashMap<K, V>)> {
        self.heights.iter().map(|(height, entries)| (*height, entries))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.heights.values().map(HashMap::len).sum()
    }
}
