//! Logic for splitting state defined by `Trie` into parts.
//!
//! Needed when a node wants to download state from scratch. Single shard state size
//! is on the order of GBs, and state part size is expected to be on the order of MBs.
//!
//! State partition is defined using DFS traversal of trie. All parts are disjoint and
//! contiguous in this order. Left boundary of i-th part is determined by computing
//! prefix sums of memory usages of nodes.
//! A bit more precisely - memory usage threshold for i-th part is approximately
//! `total_size / num_parts * part_idx`. The boundary itself is a first node which
//! corresponds to some key-value pair and prefix memory usage for it is greater
//! than a threshold.
//!
//! We include paths from root to both boundaries in state parts, because they are
//! necessary for receiver to prove existence of all nodes knowing just a state root.
//! Moreover, we include all left siblings for each path, because they are
//! necessary to prove its position in the list of prefix sums.

use super::ops::iter::TrieTraversalItem;
use super::trie_storage_update::{TrieStorageNode, TrieStorageNodeWithSize};
use super::{AccessOptions, NUM_CHILDREN, TrieRefcountDeltaMap};
use crate::flat::{FlatStateChanges, FlatStateIterator};
use crate::trie::nibble_slice::NibbleSlice;
use crate::trie::trie_storage::TrieMemoryPartialStorage;
use crate::trie::{ApplyStatePartResult, RawTrieNodeWithSize};
use crate::{PartialStorage, StorageError, Trie, TrieChanges, metrics};
use borsh::BorshDeserialize;
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::state::{FlatStateValue, PartialState, TrieValue, ValueRef};
use near_primitives::state_part::{StatePart, StatePartContents, StatePartId, StatePartKeyValues};
use near_primitives::state_record::is_contract_code_key;
use near_primitives::types::{ShardId, StateRoot};
use near_primitives_core::code::ContractCode;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

mod key_values;

/// Why a state part cannot be read, or does not prove its contents against the state root.
#[derive(thiserror::Error, Debug)]
pub enum StatePartError {
    #[error("state part deserialization error: {0}")]
    Deserialization(#[from] std::io::Error),
    #[error("state part storage error: {0}")]
    Storage(#[from] StorageError),
    #[error("invalid state part: {0}")]
    Invalid(&'static str),
}

/// What a state part is made of, read from storage.
struct StatePartItems {
    /// Trie nodes on the paths to the part boundaries and their left siblings.
    boundary_nodes: Vec<TrieValue>,
    /// Key-value pairs of the part in increasing key order.
    items: Vec<(Vec<u8>, TrieValue)>,
    /// Hashes of the values that flat storage keeps by reference, read from State.
    value_ref_hashes: Vec<CryptoHash>,
}

impl Trie {
    /// Descends into node corresponding to `boundary_idx`-th boundary node if state
    /// is divided into `num_parts` parts.
    /// Visits all the left siblings of nodes on the way to the boundary node.
    /// Guarantees that the node corresponds to some KV pair or returns `StorageError`,
    /// except corner cases:
    /// - for `boundary_idx = 0`, boundary is `Some(empty_key)`;
    /// - for `boundary_idx = num_parts`, boundary is `None`.
    /// This guarantees that parts cover all nodes in trie.
    /// Returning `None` corresponds to the right boundary of the trie.
    ///
    /// Note that it is used for both boundary generation and verifying. To verify
    /// a boundary, it is enough to check that method doesn't return `StorageError`
    /// and visits all provided nodes.
    fn find_state_part_boundary(
        &self,
        boundary_idx: u64,
        num_parts: u64,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if boundary_idx > num_parts {
            return Err(StorageError::StorageInternalError);
        }
        if boundary_idx == 0 {
            return Ok(Some(vec![]));
        }
        if boundary_idx == num_parts {
            return Ok(None);
        }
        let root_node = self.retrieve_storage_node(&self.root)?;
        let total_size = root_node.memory_usage;
        let size_start =
            total_size / num_parts * boundary_idx + boundary_idx.min(total_size % num_parts);
        if root_node.memory_usage <= size_start {
            return Ok(None);
        }
        let nibbles = self.find_node_in_dfs_order(&root_node, size_start)?;
        Ok(Some(NibbleSlice::nibbles_to_bytes(&nibbles)))
    }

    /// Generates state parts using the trie storage (i.e. State) and not using
    /// flat storage (i.e. FlatState).
    #[cfg(test)]
    fn get_trie_nodes_for_part_without_flat_storage(
        &self,
        part_id: StatePartId,
    ) -> Result<PartialState, StorageError> {
        let with_recording = self.recording_reads_new_recorder();
        with_recording.visit_nodes_for_state_part(part_id)?;
        let recorded = with_recording.recorded_storage().unwrap();
        Ok(recorded.nodes)
    }

    /// Helper to create iterator over flat storage entries corresponding to
    /// its head, shard for which trie was created and the range of keys
    fn iter_flat_state_entries<'a>(
        &'a self,
        path_begin: Option<Vec<u8>>,
        path_end: Option<Vec<u8>>,
    ) -> Result<FlatStateIterator<'a>, StorageError> {
        let flat_storage_chunk_view = match &self.flat_storage_chunk_view {
            None => {
                return Err(StorageError::StorageInconsistentState(
                    "Flat storage chunk view not found".to_string(),
                ));
            }
            Some(chunk_view) => chunk_view,
        };

        // If left key in nibbles is already the right trie boundary, return empty iterator.
        if path_begin.is_none() {
            return Ok(Box::new(std::iter::empty()));
        }

        Ok(flat_storage_chunk_view.iter_range(path_begin.as_deref(), path_end.as_deref()))
    }

    /// Determines the boundaries of a state part by accessing the Trie (i.e. State column).
    /// Returns the keys of the boundaries and also a set of Trie nodes needed to validate the state parts.
    fn get_state_part_boundaries(
        &self,
        part_id: StatePartId,
    ) -> Result<(PartialState, Option<Vec<u8>>, Option<Vec<u8>>), StorageError> {
        let shard_id = self.metrics_shard_id();
        let _span = tracing::debug_span!(
            target: "state-parts",
            "get_state_part_boundaries",
            %shard_id,
            part_idx = part_id.index,
            num_parts = part_id.total)
        .entered();
        let _timer = metrics::GET_STATE_PART_BOUNDARIES_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();

        let StatePartId { index: part_idx, total } = part_id;

        // 1. Extract nodes corresponding to state part boundaries.
        let recording_trie = self.recording_reads_new_recorder();
        let boundaries_read_timer = metrics::GET_STATE_PART_BOUNDARIES_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        let path_begin = recording_trie.find_state_part_boundary(part_id.index, part_id.total)?;
        let path_end = recording_trie.find_state_part_boundary(part_id.index + 1, part_id.total)?;
        let boundaries_read_duration = boundaries_read_timer.stop_and_record();
        let recorded_trie = recording_trie.recorded_storage().unwrap();

        tracing::debug!(
            target: "state-parts",
            part_idx,
            total,
            ?boundaries_read_duration,
            "found state part boundaries",
        );
        Ok((recorded_trie.nodes, path_begin, path_end))
    }

    /// Shard id for metric labels. `ShardId::max()` if the trie has no flat storage chunk view.
    fn metrics_shard_id(&self) -> ShardId {
        self.flat_storage_chunk_view
            .as_ref()
            .map_or_else(ShardId::max, |chunk_view| chunk_view.shard_uid().shard_id())
    }

    /// Reads what a state part is made of: the trie nodes on the part boundaries, from State, and
    /// the key-value pairs of the part in increasing key order, from flat storage. Values that
    /// flat storage keeps by reference come from State.
    ///
    /// * part_id - id of the state part, mainly for metrics.
    /// * state_trie - provides access to State for random lookups of values by hash.
    fn get_state_part_items_with_flat_storage(
        &self,
        part_id: StatePartId,
        state_trie: &Trie,
    ) -> Result<StatePartItems, StorageError> {
        let shard_id = self.metrics_shard_id();
        let (path_boundary_nodes, path_begin, path_end) =
            state_trie.get_state_part_boundaries(part_id)?;
        let PartialState::TrieValues(boundary_nodes) = path_boundary_nodes;

        // 1. Extract all key-value pairs in state part from flat storage.
        let values_read_timer = metrics::GET_STATE_PART_READ_FS_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        let flat_state_entries: Vec<_> =
            self.iter_flat_state_entries(path_begin, path_end)?.collect();
        let values_read_duration = values_read_timer.stop_and_record();

        // 2. Lookup Referenced values in State. Note that FlatStorage snapshots don't have State.
        let lookup_values_timer = metrics::GET_STATE_PART_LOOKUP_REF_VALUES_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        let mut value_ref_hashes = vec![];
        let mut values_inlined: u64 = 0;
        let mut items = Vec::with_capacity(flat_state_entries.len());
        for (key, value) in flat_state_entries {
            let value: TrieValue = match value {
                FlatStateValue::Ref(value_ref) => {
                    value_ref_hashes.push(value_ref.hash);
                    state_trie.retrieve_value(&value_ref.hash, AccessOptions::DEFAULT)?.into()
                }
                FlatStateValue::Inlined(value) => {
                    values_inlined += 1;
                    value.into()
                }
            };
            items.push((key, value));
        }
        let lookup_values_duration = lookup_values_timer.stop_and_record();

        tracing::debug!(
            target: "state-parts",
            ?part_id,
            values_ref = value_ref_hashes.len(),
            %values_inlined,
            boundary_nodes = boundary_nodes.len(),
            ?values_read_duration,
            ?lookup_values_duration,
            "read state part items",
        );
        metrics::GET_STATE_PART_WITH_FS_VALUES_INLINED
            .with_label_values(&[&shard_id.to_string()])
            .inc_by(values_inlined);
        metrics::GET_STATE_PART_WITH_FS_VALUES_REF
            .with_label_values(&[&shard_id.to_string()])
            .inc_by(value_ref_hashes.len() as u64);

        Ok(StatePartItems { boundary_nodes, items, value_ref_hashes })
    }

    /// Creates the contents of a key-value state part (`StatePart::V2`) using the flat storage
    /// for the key-value pairs. See `get_state_part_items_with_flat_storage`.
    pub fn get_state_part_key_values_with_flat_storage(
        &self,
        part_id: StatePartId,
        state_trie: &Trie,
    ) -> Result<StatePartKeyValues, StorageError> {
        let _span = tracing::debug_span!(
            target: "state-parts",
            "get_state_part_key_values_with_flat_storage",
            part_idx = part_id.index,
            num_parts = part_id.total)
        .entered();
        let StatePartItems { boundary_nodes, items, .. } =
            self.get_state_part_items_with_flat_storage(part_id, state_trie)?;
        Ok(StatePartKeyValues::new(boundary_nodes, items))
    }

    /// Creates state part using only the flat storage (i.e. FlatState).
    ///
    /// * part_id - id of the state part, mainly for metrics.
    /// * state_trie - provides access to State for random lookups of values by hash.
    pub fn get_trie_nodes_for_part_with_flat_storage(
        &self,
        part_id: StatePartId,
        state_trie: &Trie,
    ) -> Result<PartialState, StorageError> {
        let _span = tracing::debug_span!(
            target: "state-parts",
            "get_trie_nodes_for_part_with_flat_storage",
            part_idx = part_id.index,
            num_parts = part_id.total)
        .entered();
        let shard_id = self.metrics_shard_id();
        let _timer = metrics::GET_STATE_PART_NODES_WITH_FS_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        let StatePartItems { boundary_nodes, items, value_ref_hashes } =
            self.get_state_part_items_with_flat_storage(part_id, state_trie)?;
        let mut disk_read_hashes: HashSet<CryptoHash> =
            boundary_nodes.iter().map(|node| hash(node)).collect();
        disk_read_hashes.extend(value_ref_hashes);

        // 3. Create trie out of all key-value pairs.
        let local_trie_creation_timer = metrics::GET_STATE_PART_CREATE_TRIE_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        let value_refs: Vec<FlatStateValue> =
            items.iter().map(|(_, value)| FlatStateValue::Ref(ValueRef::new(value))).collect();
        let mut local_state_part_nodes = Self::build_trie_nodes(
            items.iter().zip(&value_refs).map(|((key, _), value_ref)| (key.as_slice(), value_ref)),
        )?;
        local_state_part_nodes.extend(
            value_refs
                .iter()
                .zip(items)
                .map(|(value_ref, (_, value))| (value_ref.to_value_ref().hash, value)),
        );
        let local_trie_creation_duration = local_trie_creation_timer.stop_and_record();

        // 4. Unite all nodes in memory, traverse trie based on them, return set of visited nodes.
        let final_part_creation_timer = metrics::GET_STATE_PART_COMBINE_ELAPSED
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();
        let final_state_part_nodes = Self::select_state_part_nodes(
            &self.root,
            part_id,
            boundary_nodes,
            local_state_part_nodes,
        )?;
        let PartialState::TrieValues(trie_values) = &final_state_part_nodes;
        let final_part_creation_duration = final_part_creation_timer.stop_and_record();

        // Compute how many nodes were recreated from memory.
        let state_part_num_nodes = trie_values.len();
        let in_memory_created_nodes =
            trie_values.iter().filter(|entry| !disk_read_hashes.contains(&hash(*entry))).count();
        tracing::debug!(
            target: "state-parts",
            ?part_id,
            %in_memory_created_nodes,
            %state_part_num_nodes,
            ?local_trie_creation_duration,
            ?final_part_creation_duration,
            "created state part",
        );

        metrics::GET_STATE_PART_WITH_FS_NODES_FROM_DISK
            .with_label_values(&[&shard_id.to_string()])
            .inc_by(disk_read_hashes.len() as u64);
        metrics::GET_STATE_PART_WITH_FS_NODES_IN_MEMORY
            .with_label_values(&[&shard_id.to_string()])
            .inc_by(in_memory_created_nodes as u64);
        metrics::GET_STATE_PART_WITH_FS_NODES
            .with_label_values(&[&shard_id.to_string()])
            .inc_by(state_part_num_nodes as u64);

        Ok(final_state_part_nodes)
    }

    /// Returns the trie nodes, by hash, of a trie that holds only the given keys with the given
    /// values. Keys must increase. Builds the trie bottom-up in one pass over the keys and
    /// serializes and hashes each node once, when all its children are done.
    fn build_trie_nodes<'a>(
        items: impl Iterator<Item = (&'a [u8], &'a FlatStateValue)> + Clone,
    ) -> Result<Vec<(CryptoHash, TrieValue)>, StorageError> {
        let mut hasher = key_values::TrieNodeHasher::new(true);
        key_values::build_trie(&mut hasher, items, 0)?;
        Ok(hasher.nodes.into_iter().map(|(hash, node)| (hash, node.into())).collect())
    }

    /// Returns the nodes of state part `part_id` under `state_root`: the trie nodes and values a
    /// traversal of the part visits. They must be among `boundary_nodes` and `trie_nodes`, else
    /// returns an error. Nodes that the traversal does not visit are dropped.
    ///
    /// `trie_nodes` come from a trie of only the part's key-value pairs. Its subtrees that lie
    /// fully inside the part are the same as in the full trie. The traversal reaches them through
    /// the boundary nodes, which hold the hashes of the subtrees outside the part.
    fn select_state_part_nodes(
        state_root: &StateRoot,
        part_id: StatePartId,
        boundary_nodes: Vec<TrieValue>,
        trie_nodes: Vec<(CryptoHash, TrieValue)>,
    ) -> Result<PartialState, StorageError> {
        let mut all_nodes: HashMap<CryptoHash, Arc<[u8]>> =
            boundary_nodes.into_iter().map(|node| (hash(&node), node)).collect();
        all_nodes.extend(trie_nodes);
        let partial_storage = Arc::new(TrieMemoryPartialStorage::<true>::new(all_nodes));
        let trie = Trie::new(Arc::clone(&partial_storage) as _, *state_root, None);
        trie.visit_nodes_for_state_part(part_id)?;
        drop(trie);
        let partial_storage = Arc::into_inner(partial_storage).unwrap();
        Ok(partial_storage.partial_state())
    }

    /// Rebuilds the trie nodes of a key-value state part (`StatePart::V2`). Returns the same
    /// trie nodes and values that `StatePart::V1` has for the part, or an error if the part does
    /// not prove its key-value pairs against `state_root`. So this also validates the part.
    pub fn partial_state_from_key_values(
        state_root: &StateRoot,
        part_id: StatePartId,
        key_values: StatePartKeyValues,
    ) -> Result<PartialState, StatePartError> {
        let (boundary_nodes, keys, values) = key_values.into_parts()?;
        // Each value is hashed once, also when several keys have it.
        let value_refs: Vec<FlatStateValue> =
            values.iter().map(|value| FlatStateValue::Ref(ValueRef::new(value))).collect();
        let mut trie_nodes = Self::build_trie_nodes(
            keys.iter().map(|(key, value_index)| (key.as_slice(), &value_refs[*value_index])),
        )?;
        trie_nodes.extend(
            value_refs
                .iter()
                .zip(values)
                .map(|(value_ref, value)| (value_ref.to_value_ref().hash, value)),
        );
        Ok(Self::select_state_part_nodes(state_root, part_id, boundary_nodes, trie_nodes)?)
    }

    /// Returns the trie nodes and values of a state part of any version. Rebuilds the trie nodes
    /// of a key-value part, see `partial_state_from_key_values`.
    pub fn state_part_to_partial_state(
        state_root: &StateRoot,
        part_id: StatePartId,
        part: &StatePart,
    ) -> Result<PartialState, StatePartError> {
        match part.to_contents()? {
            StatePartContents::TrieNodes(partial_state) => Ok(partial_state),
            StatePartContents::KeyValues(key_values) => {
                Self::partial_state_from_key_values(state_root, part_id, key_values)
            }
        }
    }

    /// Validates a state part of any version for the given state root.
    pub fn validate_state_part_of_any_version(
        state_root: &StateRoot,
        part_id: StatePartId,
        part: &StatePart,
    ) -> Result<(), StatePartError> {
        match part.to_contents()? {
            StatePartContents::TrieNodes(partial_state) => {
                Ok(Self::validate_state_part(state_root, part_id, partial_state)?)
            }
            StatePartContents::KeyValues(key_values) => {
                key_values::check_key_values(state_root, part_id, key_values, false)?;
                Ok(())
            }
        }
    }

    /// Returns what applying a state part of any version writes, or an error if the part does
    /// not match `state_root`. Both versions of the same part write the same.
    pub fn apply_state_part_of_any_version(
        state_root: &StateRoot,
        part_id: StatePartId,
        part: &StatePart,
    ) -> Result<ApplyStatePartResult, StatePartError> {
        match part.to_contents()? {
            StatePartContents::TrieNodes(partial_state) => {
                Ok(Self::apply_state_part_impl(state_root, part_id, partial_state)?)
            }
            StatePartContents::KeyValues(key_values) => {
                let checked = key_values::check_key_values(state_root, part_id, key_values, true)?;
                Ok(key_values::apply_key_values(state_root, checked))
            }
        }
    }

    /// Assume we lay out all trie nodes in dfs order visiting children after the parent.
    /// We take all node sizes (memory_usage_direct()) and take all nodes intersecting with
    /// [size_start, size_end) interval, also all nodes necessary to prove it and some
    /// additional nodes defined by the current implementation (TODO #1603 strict spec).
    ///
    /// Creating a StatePart takes all these nodes, validating a StatePart checks that it has the
    /// right set of nodes.
    fn visit_nodes_for_state_part(&self, part_id: StatePartId) -> Result<(), StorageError> {
        let path_begin = self.find_state_part_boundary(part_id.index, part_id.total)?;
        let path_end = self.find_state_part_boundary(part_id.index + 1, part_id.total)?;

        let mut iterator = self.disk_iter();
        let nodes_list =
            iterator.visit_nodes_interval(path_begin.as_deref(), path_end.as_deref())?;
        tracing::debug!(target: "state-parts", num_nodes = nodes_list.len());

        Ok(())
    }

    /// Helper method for `find_node_in_dfs_order`.
    /// Tells a child in which we should go to find a node in dfs order corresponding
    /// to `memory_threshold`.
    /// Accumulates `memory_skipped` as memory used by all skipped nodes.
    /// Returns false if we already found desired node and should stop the process.
    fn find_child_in_dfs_order(
        &self,
        memory_threshold: u64,
        node: &mut TrieStorageNodeWithSize,
        memory_skipped: &mut u64,
        key_nibbles: &mut Vec<u8>,
    ) -> Result<bool, StorageError> {
        *memory_skipped += node.node.memory_usage_direct();

        match &node.node {
            TrieStorageNode::Empty => Ok(false),
            TrieStorageNode::Leaf { extension, .. } => {
                let (slice, _) = NibbleSlice::from_encoded(extension);
                key_nibbles.extend(slice.iter());

                // Leaf must contain value, so we found the boundary.
                Ok(false)
            }
            TrieStorageNode::Branch { children, value } => {
                if *memory_skipped > memory_threshold && value.is_some() {
                    // If we skipped enough memory and found some value, we found the boundary.
                    return Ok(false);
                }

                for index in 0..NUM_CHILDREN {
                    if let Some(child) = &children[index] {
                        let child = self.retrieve_storage_node(child)?;
                        if *memory_skipped + child.memory_usage > memory_threshold {
                            key_nibbles.push(index as u8);
                            *node = child;
                            return Ok(true);
                        }
                        *memory_skipped += child.memory_usage;
                    }
                }

                // This line should be unreachable if we descended into current node.
                // TODO (#8997): test this case properly by simulating trie data corruption.
                Err(StorageError::StorageInconsistentState(format!(
                    "Skipped all children of node {node:?} while searching for memory \
                    threshold {memory_threshold} and skipped {memory_skipped}"
                )))
            }
            TrieStorageNode::Extension { extension, child } => {
                let child = self.retrieve_storage_node(child)?;
                let (slice, _) = NibbleSlice::from_encoded(extension);
                key_nibbles.extend(slice.iter());
                *node = child;
                Ok(true)
            }
        }
    }

    /// Finds first node corresponding to some key-value pair, for which prefix memory usage
    /// is greater than a given threshold.
    /// Returns trie key in nibbles corresponding to this node.
    fn find_node_in_dfs_order(
        &self,
        root_node: &TrieStorageNodeWithSize,
        memory_threshold: u64,
    ) -> Result<Vec<u8>, StorageError> {
        let mut key_nibbles: Vec<u8> = Vec::new();
        let mut node = root_node.clone();
        let mut memory_skipped = 0u64;
        while self.find_child_in_dfs_order(
            memory_threshold,
            &mut node,
            &mut memory_skipped,
            &mut key_nibbles,
        )? {}
        Ok(key_nibbles)
    }

    /// Validates state part for given state root.
    /// Returns error if state part is invalid and Ok otherwise.
    pub fn validate_state_part(
        state_root: &StateRoot,
        part_id: StatePartId,
        partial_state: PartialState,
    ) -> Result<(), StorageError> {
        let PartialState::TrieValues(nodes) = &partial_state;
        let num_nodes = nodes.len();
        let (trie, storage) = Trie::from_recorded_storage_with_storage::<true>(
            PartialStorage { nodes: partial_state },
            *state_root,
        );
        trie.visit_nodes_for_state_part(part_id)?;
        drop(trie);
        let storage = Arc::into_inner(storage).unwrap();
        if storage.visited_nodes.len() != num_nodes {
            // As all nodes belonging to state part were visited, there is some
            // unexpected data in downloaded state part.
            return Err(StorageError::UnexpectedTrieValue);
        }
        Ok(())
    }

    fn apply_state_part_impl(
        state_root: &StateRoot,
        part_id: StatePartId,
        part: PartialState,
    ) -> Result<ApplyStatePartResult, StorageError> {
        if state_root == &Trie::EMPTY_ROOT {
            return Ok(ApplyStatePartResult {
                trie_changes: TrieChanges::empty(Trie::EMPTY_ROOT),
                flat_state_delta: Default::default(),
                contract_codes: vec![],
            });
        }
        let trie = Trie::from_recorded_storage(PartialStorage { nodes: part }, *state_root);
        let path_begin = trie.find_state_part_boundary(part_id.index, part_id.total)?;
        let path_end = trie.find_state_part_boundary(part_id.index + 1, part_id.total)?;
        let mut iterator = trie.disk_iter();
        let trie_traversal_items =
            iterator.visit_nodes_interval(path_begin.as_deref(), path_end.as_deref())?;
        let mut refcount_changes = TrieRefcountDeltaMap::new();
        let mut flat_state_delta = FlatStateChanges::default();
        let mut contract_codes = Vec::new();
        for TrieTraversalItem { hash, key } in trie_traversal_items {
            let value = trie.retrieve_value(&hash, AccessOptions::DEFAULT)?;
            refcount_changes.add(hash, value.to_vec(), 1);
            if let Some(trie_key) = key {
                let flat_state_value = FlatStateValue::on_disk(&value);
                flat_state_delta.insert(trie_key.clone(), Some(flat_state_value));
                if is_contract_code_key(&trie_key) {
                    contract_codes.push(ContractCode::new(value.to_vec(), None));
                }
            }
        }
        let (insertions, deletions) = refcount_changes.into_changes();
        Ok(ApplyStatePartResult {
            trie_changes: TrieChanges {
                old_root: Trie::EMPTY_ROOT,
                new_root: *state_root,
                insertions,
                deletions,
                memtrie_changes: None,
                children_memtrie_changes: Default::default(),
            },
            flat_state_delta,
            contract_codes,
        })
    }

    /// Applies state part and returns the storage changes for the state part and all contract codes extracted from it.
    /// Writing all storage changes gives the complete trie.
    pub fn apply_state_part(
        state_root: &StateRoot,
        part_id: StatePartId,
        part: PartialState,
    ) -> ApplyStatePartResult {
        Self::apply_state_part_impl(state_root, part_id, part)
            .expect("apply_state_part is guaranteed to succeed when each part is valid")
    }

    pub fn get_memory_usage_from_serialized(bytes: &[u8]) -> Result<u64, StorageError> {
        RawTrieNodeWithSize::try_from_slice(bytes).map(|raw_node| raw_node.memory_usage).map_err(
            |err| StorageError::StorageInconsistentState(format!("Failed to decode node: {err}")),
        )
    }

    fn retrieve_storage_node(
        &self,
        hash: &CryptoHash,
    ) -> Result<TrieStorageNodeWithSize, StorageError> {
        let node = self.retrieve_raw_node(hash, true, AccessOptions::DEFAULT)?;
        Ok(match node.map(|node| node.1) {
            Some(node) => TrieStorageNodeWithSize::from_raw_trie_node_with_size(node),
            None => Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MissingTrieValue;
    use crate::MissingTrieValueContext;
    use crate::ShardTries;
    use crate::adapter::StoreUpdateAdapter;
    use crate::test_utils::{
        TestTriesBuilder, gen_changes, gen_larger_changes, simplify_changes, test_populate_trie,
    };
    use crate::trie::ops::iter::CrumbStatus;
    use crate::trie::trie_tests::merge_trie_changes;
    use crate::trie::{TrieRefcountAddition, ValueHandle};
    use assert_matches::assert_matches;
    use near_primitives::hash::{CryptoHash, hash};
    use near_primitives::shard_layout::ShardUId;
    use near_primitives::state_part::StatePartKeyEntry;
    use near_primitives::trie_key::TrieKey;
    use rand::prelude::ThreadRng;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng};
    use std::collections::{HashMap, HashSet};
    use std::fmt::Debug;
    use std::hash::Hash;
    use std::sync::Arc;

    /// Checks that sampling state boundaries always gives valid state keys
    /// even if trie contains intermediate nodes.
    #[test]
    fn boundary_is_state_key() {
        // Trie should contain at least two intermediate branches for strings
        // "a" and "b".
        let trie_changes = vec![
            (b"after".to_vec(), Some(vec![1])),
            (b"alley".to_vec(), Some(vec![2])),
            (b"berry".to_vec(), Some(vec![3])),
            (b"brave".to_vec(), Some(vec![4])),
        ];

        // Number of state parts. Must be larger than number of state items to ensure
        // that boundaries are nontrivial.
        let num_parts = 10u64;

        let tries = TestTriesBuilder::new().build();
        let state_root =
            test_populate_trie(&tries, &Trie::EMPTY_ROOT, ShardUId::single_shard(), trie_changes);
        let trie = tries.get_trie_for_shard(ShardUId::single_shard(), state_root);

        let key_boundary = trie.find_state_part_boundary(0, num_parts).unwrap();
        assert!(key_boundary.unwrap().is_empty());

        // Check that all boundaries correspond to some state key by calling `Trie::get`.
        // Note that some state parts can be trivial, which is not a concern.
        for boundary_idx in 1..num_parts {
            let key_boundary =
                trie.find_state_part_boundary(boundary_idx, num_parts).unwrap().unwrap();
            assert_matches!(trie.get(&key_boundary, AccessOptions::DEFAULT), Ok(Some(_)));
        }

        let key_boundary = trie.find_state_part_boundary(num_parts, num_parts).unwrap();
        assert_eq!(key_boundary, None);
    }

    /// Checks that on degenerate case when trie is a single path, state
    /// parts are still distributed evenly.
    #[test]
    fn single_path_trie() {
        // Values should be big enough to ensure that node and key overhead are
        // not significant.
        let value_len = 1000usize;
        // Corner case when trie is a single path from empty string to "aaaa".
        let trie_changes = vec![
            (b"a".to_vec(), Some(vec![1; value_len])),
            (b"aa".to_vec(), Some(vec![2; value_len])),
            (b"aaa".to_vec(), Some(vec![3; value_len])),
            (b"aaaa".to_vec(), Some(vec![4; value_len])),
        ];
        // We reshard into `num_keys + 1` parts for convenience of testing,
        // because right boundaries are exclusive. This way first part is
        // empty and other parts contain exactly one key.
        let num_parts = trie_changes.len() + 1;

        let tries = TestTriesBuilder::new().build();
        let state_root = test_populate_trie(
            &tries,
            &Trie::EMPTY_ROOT,
            ShardUId::single_shard(),
            trie_changes.clone(),
        );
        let trie = tries.get_trie_for_shard(ShardUId::single_shard(), state_root);

        for boundary_idx in 1..num_parts {
            let key_boundary = trie
                .find_state_part_boundary(boundary_idx as u64, num_parts as u64)
                .unwrap()
                .unwrap();
            assert_eq!(key_boundary, trie_changes[boundary_idx - 1].0);
        }
    }

    impl Trie {
        /// Combines all parts and returns TrieChanges that can be applied to storage.
        ///
        /// # Input
        /// parts[i] has trie nodes for part i
        ///
        /// # Errors
        /// StorageError if data is inconsistent. Should never happen if each part was validated.
        pub fn combine_state_parts_naive(
            state_root: &StateRoot,
            parts: &[PartialState],
        ) -> Result<TrieChanges, StorageError> {
            let nodes = PartialState::TrieValues(
                parts
                    .iter()
                    .flat_map(|PartialState::TrieValues(nodes)| nodes.iter())
                    .cloned()
                    .collect(),
            );
            let trie = Trie::from_recorded_storage(PartialStorage { nodes }, *state_root);
            let mut insertions = <HashMap<CryptoHash, (Vec<u8>, u32)>>::new();
            trie.traverse_all_nodes(|hash| {
                if let Some((_bytes, rc)) = insertions.get_mut(hash) {
                    *rc += 1;
                } else {
                    let bytes = trie.retrieve_value(hash, AccessOptions::DEFAULT).unwrap();
                    insertions.insert(*hash, (bytes.to_vec(), 1));
                }
                Ok(())
            })?;
            let mut insertions = insertions
                .into_iter()
                .map(|(k, (v, rc))| TrieRefcountAddition {
                    trie_node_or_value_hash: k,
                    trie_node_or_value: v,
                    rc: std::num::NonZeroU32::new(rc).unwrap(),
                })
                .collect::<Vec<_>>();
            insertions.sort();
            Ok(TrieChanges {
                old_root: Default::default(),
                new_root: *state_root,
                insertions,
                deletions: vec![],
                memtrie_changes: None,
                children_memtrie_changes: Default::default(),
            })
        }

        /// on_enter is applied for nodes as well as values
        fn traverse_all_nodes<F: FnMut(&CryptoHash) -> Result<(), StorageError>>(
            &self,
            mut on_enter: F,
        ) -> Result<(), StorageError> {
            if self.root == Trie::EMPTY_ROOT {
                return Ok(());
            }
            let mut stack: Vec<(CryptoHash, TrieStorageNodeWithSize, CrumbStatus)> = Vec::new();
            let root_node = self.retrieve_storage_node(&self.root)?;
            stack.push((self.root, root_node, CrumbStatus::Entering));
            while let Some((hash, node, position)) = stack.pop() {
                if let CrumbStatus::Entering = position {
                    on_enter(&hash)?;
                }
                let mut on_enter_value = |value: &ValueHandle| {
                    if let ValueHandle::HashAndSize(value) = value {
                        on_enter(&value.hash)
                    } else {
                        unreachable!("only possible while mutating")
                    }
                };
                match &node.node {
                    TrieStorageNode::Empty => {
                        continue;
                    }
                    TrieStorageNode::Leaf { value, .. } => {
                        on_enter_value(value)?;
                        continue;
                    }
                    TrieStorageNode::Branch { children, value } => match position {
                        CrumbStatus::Entering => {
                            if let Some(value) = value {
                                on_enter_value(value)?;
                            }
                            stack.push((hash, node, CrumbStatus::AtChild(0)));
                            continue;
                        }
                        CrumbStatus::AtChild(mut i) => loop {
                            if (i as usize) >= NUM_CHILDREN {
                                stack.push((hash, node, CrumbStatus::Exiting));
                                break;
                            }
                            if let Some(child_hash) = children[i as usize] {
                                let child = self.retrieve_storage_node(&child_hash)?;
                                stack.push((child_hash, node, CrumbStatus::AtChild(i + 1)));
                                stack.push((child_hash, child, CrumbStatus::Entering));
                                break;
                            }
                            i += 1;
                        },
                        CrumbStatus::Exiting => {
                            continue;
                        }
                        CrumbStatus::At => {
                            continue;
                        }
                    },
                    TrieStorageNode::Extension { child, .. } => {
                        if let CrumbStatus::Entering = position {
                            let child_hash = *child;
                            let child = self.retrieve_storage_node(&child_hash)?;
                            stack.push((child_hash, node, CrumbStatus::Exiting));
                            stack.push((child_hash, child, CrumbStatus::Entering));
                        }
                    }
                }
            }
            Ok(())
        }
    }

    #[test]
    fn test_combine_empty_trie_parts() {
        let state_root = Trie::EMPTY_ROOT;
        let _ = Trie::combine_state_parts_naive(&state_root, &[]).unwrap();
        let _ = Trie::validate_state_part(
            &state_root,
            StatePartId::new(0, 1),
            PartialState::TrieValues(vec![]),
        )
        .unwrap();
        let _ = Trie::apply_state_part(
            &state_root,
            StatePartId::new(0, 1),
            PartialState::TrieValues(vec![]),
        );
    }

    fn construct_trie_for_big_parts_1(
        rng: &mut ThreadRng,
        max_key_length: u64,
        big_value_length: u64,
    ) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        // Test #1: a long path where every node on the path has a large value
        let mut trie_changes = Vec::new();
        for i in 0..max_key_length {
            // ([255,255,..,255], big_value)
            let key = (0..(i + 1)).map(|_| 255u8).collect::<Vec<_>>();
            let value = (0..big_value_length).map(|_| rng.r#gen::<u8>()).collect::<Vec<_>>();
            trie_changes.push((key, Some(value)));
        }
        trie_changes
    }

    fn construct_trie_for_big_parts_2(
        rng: &mut ThreadRng,
        max_key_length: u64,
        big_value_length: u64,
    ) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        // Test #2: a long path where every node on the path has a large value, is a branch
        // and each of its children is a branch.
        let mut trie_changes =
            construct_trie_for_big_parts_1(rng, max_key_length, big_value_length);
        let small_value_length = 20;
        for i in 0..max_key_length {
            for x in 0u8..15u8 {
                for y in 0u8..15u8 {
                    {
                        // ([255,255,..,255]xy, small_value)
                        // this means every 000..000 node is a branch and all of its children are branches
                        let mut key = (0..(i + 1)).map(|_| 255u8).collect::<Vec<_>>();
                        key.push(x * 16 + y);
                        let value =
                            (0..small_value_length).map(|_| rng.r#gen::<u8>()).collect::<Vec<_>>();
                        trie_changes.push((key, Some(value)));
                    }
                    {
                        let mut key = (0..i).map(|_| 255u8).collect::<Vec<_>>();
                        key.push(16 * 15 + x);
                        key.push(y * 16);
                        let value =
                            (0..small_value_length).map(|_| rng.r#gen::<u8>()).collect::<Vec<_>>();
                        trie_changes.push((key, Some(value)));
                    }
                    {
                        let mut key = (0..i).map(|_| 255u8).collect::<Vec<_>>();
                        key.push(16 * x + 15);
                        key.push(y);
                        let value =
                            (0..small_value_length).map(|_| rng.r#gen::<u8>()).collect::<Vec<_>>();
                        trie_changes.push((key, Some(value)));
                    }
                }
            }
        }
        trie_changes
    }

    /// Helper function checking that for given trie generator size of each
    /// part is approximately bounded by `total_size / num_parts` with overhead
    /// for proof and trie items irregularity.
    /// TODO (#8997): run it on largest keys (2KB) and values (4MB) allowed in mainnet.
    fn run_test_parts_not_huge<F>(gen_trie_changes: F, big_value_length: u64)
    where
        F: FnOnce(&mut ThreadRng, u64, u64) -> Vec<(Vec<u8>, Option<Vec<u8>>)>,
    {
        let mut rng = rand::thread_rng();
        let max_key_length = 50u64;
        let max_key_length_in_nibbles = max_key_length * 2;
        let max_node_children = NUM_CHILDREN as u64;
        let max_node_serialized_size = 32 * max_node_children + 100; // Full branch node overhead.
        let max_proof_overhead =
            max_key_length_in_nibbles * max_node_children * max_node_serialized_size;
        let max_part_overhead =
            big_value_length.max(max_key_length_in_nibbles * max_node_serialized_size * 2);
        let trie_changes = gen_trie_changes(&mut rng, max_key_length, big_value_length);
        let tries = TestTriesBuilder::new().build();
        let state_root =
            test_populate_trie(&tries, &Trie::EMPTY_ROOT, ShardUId::single_shard(), trie_changes);
        let trie = tries.get_trie_for_shard(ShardUId::single_shard(), state_root);
        let memory_size = trie.retrieve_root_node().unwrap().memory_usage;
        for num_parts in [2, 3, 5, 10, 50].iter().cloned() {
            let part_size_limit = (memory_size + num_parts - 1) / num_parts;

            for part_idx in 0..num_parts {
                // Compute proof with size and check that it doesn't exceed theoretical boundary for
                // the path with full set of left siblings of maximal possible size.
                let trie_recording = trie.recording_reads_new_recorder();
                let left_key_boundary =
                    trie_recording.find_state_part_boundary(part_idx, num_parts).unwrap().unwrap();
                if part_idx != 0 {
                    assert_matches!(
                        trie.get(&left_key_boundary, AccessOptions::DEFAULT),
                        Ok(Some(_))
                    );
                }
                let PartialState::TrieValues(proof_nodes) =
                    trie_recording.recorded_storage().unwrap().nodes;
                let proof_size = proof_nodes.iter().map(|node| node.len()).sum::<usize>() as u64;
                assert!(
                    proof_size <= max_proof_overhead,
                    "For part {}/{} left boundary proof size {} exceeds limit {}",
                    part_idx,
                    num_parts,
                    proof_size,
                    max_proof_overhead
                );

                let PartialState::TrieValues(part_nodes) = trie
                    .get_trie_nodes_for_part_without_flat_storage(StatePartId::new(
                        part_idx, num_parts,
                    ))
                    .unwrap();
                // TODO (#8997): it's a bit weird that raw lengths are compared to
                // config values. Consider better defined assertion.
                let total_size = part_nodes.iter().map(|node| node.len()).sum::<usize>() as u64;
                assert!(
                    total_size <= part_size_limit + proof_size + max_part_overhead,
                    "Part {}/{} is too big. Size: {}, size limit: {}",
                    part_idx,
                    num_parts,
                    total_size,
                    part_size_limit + proof_size + max_part_overhead,
                );
            }
        }
    }

    #[test]
    fn test_parts_not_huge_1() {
        run_test_parts_not_huge(construct_trie_for_big_parts_1, 100_000);
    }

    /// TODO (#8997): consider:
    /// * adding more testcases for big and small key/value lengths, other trie structures;
    /// * speeding this test up.
    #[test]
    fn test_parts_not_huge_2() {
        run_test_parts_not_huge(construct_trie_for_big_parts_2, 100_000);
    }

    #[test]
    fn test_combine_state_parts() {
        let mut rng = rand::thread_rng();
        for _ in 0..2000 {
            let tries = TestTriesBuilder::new().build();
            let trie_changes = gen_changes(&mut rng, 20);
            let state_root = test_populate_trie(
                &tries,
                &Trie::EMPTY_ROOT,
                ShardUId::single_shard(),
                trie_changes,
            );
            let trie = tries.get_trie_for_shard(ShardUId::single_shard(), state_root);
            let root_memory_usage = trie.retrieve_root_node().unwrap().memory_usage;
            {
                // Test that combining all parts gets all nodes
                let num_parts = rng.gen_range(2..10);
                let parts = (0..num_parts)
                    .map(|part_idx| {
                        trie.get_trie_nodes_for_part_without_flat_storage(StatePartId::new(
                            part_idx, num_parts,
                        ))
                        .unwrap()
                    })
                    .collect::<Vec<_>>();

                let trie_changes = check_combine_state_parts(trie.get_root(), num_parts, &parts);

                let mut nodes = <HashMap<CryptoHash, Arc<[u8]>>>::new();
                let sizes_vec = parts
                    .iter()
                    .map(|PartialState::TrieValues(nodes)| {
                        nodes.iter().map(|node| node.len()).sum::<usize>()
                    })
                    .collect::<Vec<_>>();

                for part in parts {
                    let PartialState::TrieValues(part_nodes) = part;
                    for node in part_nodes {
                        nodes.insert(hash(&node), node);
                    }
                }
                let all_nodes = nodes.into_iter().map(|(_hash, node)| node).collect::<Vec<_>>();
                assert_eq!(all_nodes.len(), trie_changes.insertions.len());
                let size_of_all = all_nodes.iter().map(|node| node.len()).sum::<usize>();
                let num_nodes = all_nodes.len();
                assert_eq!(
                    Trie::validate_state_part(
                        trie.get_root(),
                        StatePartId::new(0, 1),
                        PartialState::TrieValues(all_nodes),
                    ),
                    Ok(())
                );

                let sum_of_sizes = sizes_vec.iter().sum::<usize>();
                // Manually check that sizes are reasonable
                println!("------------------------------");
                println!("Number of nodes: {:?}", num_nodes);
                println!("Sizes of parts: {:?}", sizes_vec);
                println!(
                    "All nodes size: {:?}, sum_of_sizes: {:?}, memory_usage: {:?}",
                    size_of_all, sum_of_sizes, root_memory_usage
                );
                // borsh serialize should be about this size
                assert!(size_of_all + 8 * num_nodes <= root_memory_usage as usize);
            }
        }
    }

    fn format_simple_trie_refcount_diff<T: Hash + Debug + Eq>(left: &[T], right: &[T]) -> String {
        let left_set: HashSet<_> = HashSet::from_iter(left.iter());
        let right_set: HashSet<_> = HashSet::from_iter(right.iter());
        format!(
            "left: {:?} right: {:?}",
            left_set.difference(&right_set),
            right_set.difference(&left_set)
        )
    }

    fn format_simple_trie_changes_diff(left: &TrieChanges, right: &TrieChanges) -> String {
        format!(
            "insertions diff: {}, deletions diff: {}",
            format_simple_trie_refcount_diff(&left.insertions, &right.insertions),
            format_simple_trie_refcount_diff(&left.deletions, &right.deletions)
        )
    }

    /// Helper function checking that two ways of combining state parts are identical:
    /// 1) Create partial storage over all nodes in state parts and traverse all
    /// nodes in the storage;
    /// 2) Traverse each part separately and merge all trie changes.
    fn check_combine_state_parts(
        state_root: &CryptoHash,
        num_parts: u64,
        parts: &[PartialState],
    ) -> TrieChanges {
        let trie_changes = Trie::combine_state_parts_naive(state_root, parts).unwrap();

        let trie_changes_new = {
            let changes = (0..num_parts)
                .map(|part_idx| {
                    Trie::apply_state_part(
                        state_root,
                        StatePartId::new(part_idx, num_parts),
                        parts[part_idx as usize].clone(),
                    )
                    .trie_changes
                })
                .collect::<Vec<_>>();

            merge_trie_changes(changes)
        };
        assert_eq!(
            trie_changes,
            trie_changes_new,
            "{}",
            format_simple_trie_changes_diff(&trie_changes, &trie_changes_new)
        );
        trie_changes
    }

    /// Checks that state part with unexpected data or not enough data doesn't
    /// pass validation.
    /// Doesn't use FlatStorage.
    #[test]
    fn invalid_state_parts() {
        let tries = TestTriesBuilder::new().build();
        let shard_uid = ShardUId::single_shard();
        let part_id = StatePartId::new(1, 2);
        let trie = tries.get_trie_for_shard(shard_uid, Trie::EMPTY_ROOT);

        let state_items = [
            (b"a".to_vec(), vec![1]),
            (b"aa".to_vec(), vec![2]),
            (b"ab".to_vec(), vec![3]),
            (b"b".to_vec(), vec![4]),
            (b"ba".to_vec(), vec![5]),
        ];

        let changes_for_trie = state_items.iter().cloned().map(|(k, v)| (k, Some(v)));
        let trie_changes = trie.update(changes_for_trie, AccessOptions::DEFAULT).unwrap();
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();

        let trie = tries.get_view_trie_for_shard(shard_uid, root);
        let PartialState::TrieValues(trie_values) = trie
            .get_trie_nodes_for_part_without_flat_storage(part_id)
            .expect("State part generation using Trie must work");
        let num_trie_values = trie_values.len();
        assert!(num_trie_values >= 2);

        // Check that shuffled state part also passes validation.
        let mut rng = rand::thread_rng();
        for _ in 0..5 {
            let mut trie_values_shuffled = trie_values.clone();
            trie_values_shuffled.shuffle(&mut rng);
            let state_part = PartialState::TrieValues(trie_values_shuffled);
            assert_eq!(Trie::validate_state_part(&root, part_id, state_part), Ok(()));
        }

        // Remove middle element from state part, check that validation fails.
        let mut trie_values_missing = trie_values.clone();
        trie_values_missing.remove(num_trie_values / 2);
        let wrong_state_part = PartialState::TrieValues(trie_values_missing);

        assert_matches!(
            Trie::validate_state_part(&root, part_id, wrong_state_part),
            Err(StorageError::MissingTrieValue(MissingTrieValue {
                context: MissingTrieValueContext::TrieMemoryPartialStorage,
                hash: _
            }))
        );

        // Add extra value to the state part, check that validation fails.
        let mut trie_values_extra = trie_values.clone();
        trie_values_extra.push(vec![11].into());
        let wrong_state_part = PartialState::TrieValues(trie_values_extra);
        assert_eq!(
            Trie::validate_state_part(&root, part_id, wrong_state_part),
            Err(StorageError::UnexpectedTrieValue)
        );

        // Duplicate a value in the state part, check that validation fails, because
        // values in state part must be deduplicated.
        let mut trie_values_extra_same = trie_values;
        trie_values_extra_same
            .push(trie_values_extra_same[trie_values_extra_same.len() / 2].clone());
        let wrong_state_part = PartialState::TrieValues(trie_values_extra_same);
        assert_eq!(
            Trie::validate_state_part(&root, part_id, wrong_state_part),
            Err(StorageError::UnexpectedTrieValue)
        );
    }

    /// Check on random samples that state parts can be validated independently
    /// from the entire trie.
    #[test]
    fn test_get_trie_nodes_for_part() {
        let mut rng = rand::thread_rng();
        for _ in 0..20 {
            let tries = TestTriesBuilder::new().build();
            let trie_changes = gen_changes(&mut rng, 10);

            let state_root = test_populate_trie(
                &tries,
                &Trie::EMPTY_ROOT,
                ShardUId::single_shard(),
                trie_changes,
            );
            let trie = tries.get_trie_for_shard(ShardUId::single_shard(), state_root);

            for _ in 0..10 {
                // Test that creating and validating are consistent
                let num_parts: u64 = rng.gen_range(1..10);
                let part_idx = rng.gen_range(0..num_parts);
                let trie_nodes = trie
                    .get_trie_nodes_for_part_without_flat_storage(StatePartId::new(
                        part_idx, num_parts,
                    ))
                    .unwrap();
                assert_eq!(
                    Trie::validate_state_part(
                        trie.get_root(),
                        StatePartId::new(part_idx, num_parts),
                        trie_nodes,
                    ),
                    Ok(())
                );
            }
        }
    }

    /// Checks that applying a key-value state part writes the same as applying the trie node
    /// state part for the same part.
    fn assert_same_apply_result(actual: &ApplyStatePartResult, expected: &ApplyStatePartResult) {
        assert_eq!(actual.trie_changes, expected.trie_changes);
        assert_eq!(actual.flat_state_delta, expected.flat_state_delta);
        let code_hashes = |result: &ApplyStatePartResult| -> Vec<CryptoHash> {
            result.contract_codes.iter().map(|code| *code.hash()).collect()
        };
        assert_eq!(code_hashes(actual), code_hashes(expected));
    }

    /// Creates the key-value contents of every state part of a trie with flat storage, and
    /// checks that each part rebuilds the trie nodes of a `StatePart::V1` for the same part,
    /// and applies the same way.
    #[test]
    fn key_value_parts_rebuild_trie_node_parts() {
        let mut rng = rand::thread_rng();
        let shard_uid = ShardUId::single_shard();
        let block_hash = CryptoHash::default();
        for _ in 0..20 {
            let tries = TestTriesBuilder::new().with_flat_storage(true).build();
            let mut changes = gen_larger_changes(&mut rng, 50);
            for (index, (_, value)) in changes.iter_mut().enumerate() {
                match index % 7 {
                    // Flat storage keeps big values by reference.
                    0 => *value = Some(vec![7; 5000]),
                    // Many keys have this value.
                    1 => *value = Some(vec![1, 2, 3]),
                    _ => {}
                }
            }
            // Applying a part returns the contract codes in it.
            for account_id in ["alice.near", "bob.near"] {
                let key = TrieKey::ContractCode { account_id: account_id.parse().unwrap() };
                changes.push((key.to_vec(), Some(account_id.as_bytes().repeat(100))));
            }
            let state_root =
                test_populate_trie(&tries, &Trie::EMPTY_ROOT, shard_uid, changes.clone());
            let flat_changes = simplify_changes(&changes)
                .into_iter()
                .map(|(key, value)| (key, value.map(|value| FlatStateValue::on_disk(&value))));
            let mut store_update = tries.store_update();
            FlatStateChanges::from(flat_changes)
                .apply_to_flat_state(&mut store_update.flat_store_update(), shard_uid);
            store_update.commit();

            let trie_without_flat = tries.get_view_trie_for_shard(shard_uid, state_root);
            let flat_trie =
                tries.get_trie_with_block_hash_for_shard(shard_uid, state_root, &block_hash, true);
            let num_parts = rng.gen_range(1..10);
            for part_idx in 0..num_parts {
                let part_id = StatePartId::new(part_idx, num_parts);
                let trie_nodes = trie_without_flat
                    .get_trie_nodes_for_part_without_flat_storage(part_id)
                    .unwrap();
                let key_values = flat_trie
                    .get_state_part_key_values_with_flat_storage(part_id, &trie_without_flat)
                    .unwrap();
                let part = StatePart::from_key_values(&key_values, 1);
                let part = StatePart::from_bytes(part.to_bytes()).unwrap();
                assert_eq!(
                    Trie::state_part_to_partial_state(&state_root, part_id, &part).unwrap(),
                    trie_nodes
                );
                Trie::validate_state_part_of_any_version(&state_root, part_id, &part).unwrap();
                let expected_apply =
                    Trie::apply_state_part(&state_root, part_id, trie_nodes.clone());
                assert_same_apply_result(
                    &Trie::apply_state_part_of_any_version(&state_root, part_id, &part).unwrap(),
                    &expected_apply,
                );
                check_tampered_key_values(
                    &mut rng,
                    &state_root,
                    part_id,
                    key_values,
                    &trie_nodes,
                    &expected_apply,
                );
            }
        }
    }

    /// Changes a key-value state part the way a malicious peer could. The changed part must be
    /// rejected, or must rebuild the same trie nodes and apply the same way as the original part.
    /// Validation and apply accept a changed part only if rebuilding the trie nodes does too.
    fn check_tampered_key_values(
        rng: &mut ThreadRng,
        state_root: &StateRoot,
        part_id: StatePartId,
        key_values: StatePartKeyValues,
        expected: &PartialState,
        expected_apply: &ApplyStatePartResult,
    ) {
        let (boundary_nodes, items) = key_values.into_items().unwrap();
        // Changing or dropping a key whose value no other key has removes that value, which the
        // receiver needs, so the part must be rejected. If another key has the value, and the
        // key's trie node is a boundary node, the receiver ignores the change and still gets
        // the right nodes.
        let mut must_fail = vec![];
        let unique_value_indices: Vec<usize> = (0..items.len())
            .filter(|&index| {
                items.iter().filter(|(_, value)| *value == items[index].1).count() == 1
            })
            .collect();
        if let Some(&index) = unique_value_indices.choose(rng) {
            let mut changed_value = items.clone();
            let mut value = changed_value[index].1.to_vec();
            value.push(0);
            changed_value[index].1 = value.into();
            must_fail.push(changed_value);
            let mut dropped_key = items.clone();
            dropped_key.remove(index);
            must_fail.push(dropped_key);
        }
        for items in must_fail {
            let part = StatePart::from_key_values(
                &StatePartKeyValues::new(boundary_nodes.clone(), items),
                1,
            );
            assert!(Trie::state_part_to_partial_state(state_root, part_id, &part).is_err());
            assert!(Trie::validate_state_part_of_any_version(state_root, part_id, &part).is_err());
            assert!(Trie::apply_state_part_of_any_version(state_root, part_id, &part).is_err());
        }

        // A dropped boundary node can also be a node that the receiver rebuilds, and an added
        // key can be outside the part.
        let mut may_pass = vec![];
        if !items.is_empty() {
            let index = rng.gen_range(0..items.len());
            let mut changed_value = items.clone();
            changed_value[index].1 = Arc::from(&b"changed"[..]);
            may_pass.push((boundary_nodes.clone(), changed_value));
            let mut dropped_key = items.clone();
            dropped_key.remove(index);
            may_pass.push((boundary_nodes.clone(), dropped_key));
        }
        if !boundary_nodes.is_empty() {
            let mut nodes = boundary_nodes.clone();
            nodes.remove(rng.gen_range(0..nodes.len()));
            may_pass.push((nodes, items.clone()));
        }
        let new_key: Vec<u8> = (0..rng.gen_range(1..5)).map(|_| rng.r#gen()).collect();
        if let Err(position) = items.binary_search_by(|(key, _)| key.cmp(&new_key)) {
            let mut added_key = items.clone();
            added_key.insert(position, (new_key, Arc::from(&b"new"[..])));
            may_pass.push((boundary_nodes, added_key));
        }
        for (nodes, items) in may_pass {
            let part = StatePart::from_key_values(&StatePartKeyValues::new(nodes, items), 1);
            let rebuilt = Trie::state_part_to_partial_state(state_root, part_id, &part);
            if let Ok(partial_state) = &rebuilt {
                assert_eq!(partial_state, expected);
            }
            let validated = Trie::validate_state_part_of_any_version(state_root, part_id, &part);
            let applied = Trie::apply_state_part_of_any_version(state_root, part_id, &part);
            assert_eq!(validated.is_ok(), applied.is_ok());
            if let Ok(applied) = applied {
                assert!(rebuilt.is_ok());
                assert_same_apply_result(&applied, expected_apply);
            }
        }
    }

    /// Key-value pairs of tries with the shapes that part boundaries and the checks of
    /// key-value parts handle differently.
    fn structured_tries() -> Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)> {
        let value = |index: u8| format!("value {index}").into_bytes();
        let long_shared_prefix = (0..20)
            .map(|index| {
                let mut key = vec![0xab; 1500];
                key.push(index);
                (key, value(index))
            })
            .collect();
        // Keys that differ only in the last nibble, or only in the nibble before it.
        let last_nibbles = (0..16)
            .flat_map(|index| {
                [(vec![5, 0x10 | index], value(index)), (vec![6, index << 4], value(index))]
            })
            .collect();
        // Values that flat storage keeps by reference, values that many keys have, empty values.
        let values = (0..30)
            .map(|index| {
                let value = match index % 3 {
                    0 => vec![7; 5000],
                    1 => vec![1, 2, 3],
                    _ => vec![],
                };
                (vec![index, index], value)
            })
            .collect();
        let contract_code = ["a.near", "alice.near", "b.near", "bob.near", "c.near"]
            .into_iter()
            .map(|account_id| {
                let key = TrieKey::ContractCode { account_id: account_id.parse().unwrap() };
                (key.to_vec(), account_id.as_bytes().repeat(50))
            })
            .collect();
        // All keys of up to three bytes from four bytes, so branches are full and have values.
        let alphabet = [0x00, 0x0f, 0xf0, 0xff];
        let mut dense = vec![vec![]];
        let mut dense_keys = vec![];
        for _ in 0..3 {
            dense = dense
                .iter()
                .flat_map(|key: &Vec<u8>| {
                    alphabet.iter().map(move |byte| [&key[..], &[*byte]].concat())
                })
                .collect();
            dense_keys.extend(dense.clone());
        }
        dense_keys.sort();
        let dense = dense_keys.into_iter().map(|key| (key, value(7))).collect();
        vec![
            ("single key", vec![(vec![0x10], value(0))]),
            ("single long key", vec![(vec![0xab; 2000], value(0))]),
            // Each key is a prefix of the next one.
            ("prefix chain", (1..=12).map(|len| ((1..=len).collect(), value(len))).collect()),
            ("long shared prefix", long_shared_prefix),
            ("last nibbles", last_nibbles),
            ("values", values),
            ("contract code", contract_code),
            ("dense", dense),
        ]
    }

    /// Returns tries with flat storage that hold the given key-value pairs, and their root.
    fn trie_with_flat_storage(items: &[(Vec<u8>, Vec<u8>)]) -> (ShardTries, StateRoot) {
        let tries = TestTriesBuilder::new().with_flat_storage(true).build();
        let shard_uid = ShardUId::single_shard();
        let changes: Vec<_> =
            items.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect();
        let state_root = test_populate_trie(&tries, &Trie::EMPTY_ROOT, shard_uid, changes.clone());
        let flat_changes = changes
            .into_iter()
            .map(|(key, value)| (key, value.map(|value| FlatStateValue::on_disk(&value))));
        let mut store_update = tries.store_update();
        FlatStateChanges::from(flat_changes)
            .apply_to_flat_state(&mut store_update.flat_store_update(), shard_uid);
        store_update.commit();
        (tries, state_root)
    }

    /// A state part made by an honest node, in both formats.
    struct HonestPart {
        part_id: StatePartId,
        key_values: StatePartKeyValues,
        trie_nodes: PartialState,
        apply_result: ApplyStatePartResult,
    }

    fn honest_part(tries: &ShardTries, state_root: &StateRoot, part_id: StatePartId) -> HonestPart {
        let shard_uid = ShardUId::single_shard();
        let trie = tries.get_view_trie_for_shard(shard_uid, *state_root);
        let flat_trie = tries.get_trie_with_block_hash_for_shard(
            shard_uid,
            *state_root,
            &CryptoHash::default(),
            true,
        );
        let trie_nodes = trie.get_trie_nodes_for_part_without_flat_storage(part_id).unwrap();
        let key_values =
            flat_trie.get_state_part_key_values_with_flat_storage(part_id, &trie).unwrap();
        let apply_result = Trie::apply_state_part(state_root, part_id, trie_nodes.clone());
        HonestPart { part_id, key_values, trie_nodes, apply_result }
    }

    /// Ways a malicious peer can change a key-value state part, each with whether the receiver
    /// must reject the changed part. `outside_keys` are keys of the trie outside the part.
    fn tampered_key_values(
        honest: &HonestPart,
        outside_keys: &[Vec<u8>],
    ) -> Vec<(String, StatePartKeyValues, bool)> {
        let (nodes, items) = honest.key_values.clone().into_items().unwrap();
        let mut tampered = vec![];
        let mut must_fail =
            |name: String, nodes: &[TrieValue], items: Vec<(Vec<u8>, TrieValue)>| {
                tampered.push((name, StatePartKeyValues::new(nodes.to_vec(), items), true));
            };
        // About 20 positions of each kind, so that big parts stay fast.
        let step = (items.len() / 20).max(1);
        for index in (0..items.len()).step_by(step) {
            let mut changed = items.clone();
            changed.remove(index);
            must_fail(format!("dropped key {index}"), &nodes, changed);
            let value = &items[index].1;
            let longer_value = [&value[..], &[0]].concat();
            for (name, new_value) in
                [("longer", longer_value), ("empty", vec![]), ("other", b"other".to_vec())]
            {
                if new_value[..] != value[..] {
                    let mut changed = items.clone();
                    changed[index].1 = new_value.into();
                    must_fail(format!("{name} value of key {index}"), &nodes, changed);
                }
            }
            // No key lies between a key and the key with a zero byte appended.
            let key = &items[index].0;
            let added_keys = [
                ("added key after", [&key[..], &[0]].concat()),
                ("added prefix of", key[..key.len().saturating_sub(1)].to_vec()),
            ];
            for (name, added_key) in added_keys {
                if let Some(changed) = with_key(&items, added_key, value.clone()) {
                    must_fail(format!("{name} key {index}"), &nodes, changed);
                }
            }
        }
        for key in outside_keys {
            let value = TrieValue::from(&b"outside"[..]);
            if let Some(changed) = with_key(&items, key.clone(), value) {
                must_fail(format!("added key {key:?} outside the part"), &nodes, changed);
            }
        }
        let step = (nodes.len() / 20).max(1);
        for index in (0..nodes.len()).step_by(step) {
            let mut changed = nodes.clone();
            changed.remove(index);
            must_fail(format!("dropped boundary node {index}"), &changed, items.clone());
            let mut changed = nodes.clone();
            changed.push(nodes[index].clone());
            must_fail(format!("repeated boundary node {index}"), &changed, items.clone());
        }
        let PartialState::TrieValues(part_nodes) = &honest.trie_nodes;
        if let Some(node) = part_nodes.iter().find(|node| !nodes.contains(node)) {
            let mut changed = nodes.clone();
            changed.push(node.clone());
            must_fail("added node of the part".to_string(), &changed, items.clone());
        }
        let junk = [&nodes[..], &[TrieValue::from(&b"junk"[..])]].concat();
        must_fail("added junk node".to_string(), &junk, items.clone());
        if !nodes.is_empty() || !items.is_empty() {
            must_fail("empty part".to_string(), &[], vec![]);
        }

        let mut unused_value = honest.key_values.clone();
        unused_value.values.push(TrieValue::from(&b"unused"[..]));
        tampered.push(("unused value".to_string(), unused_value, true));
        if !honest.key_values.keys.is_empty() {
            // A copy of a value writes the same, but leaves the original unused if no other key
            // has it.
            let mut copied_value = honest.key_values.clone();
            let index = copied_value.keys[0].value_index as usize;
            copied_value.values.push(copied_value.values[index].clone());
            copied_value.keys[0].value_index = (copied_value.values.len() - 1) as u32;
            tampered.push(("copied value".to_string(), copied_value, false));
            // A key that equals the previous key.
            let mut repeated_key = honest.key_values.clone();
            let entry = &repeated_key.keys[0];
            let key_len = entry.shared_prefix_len as usize + entry.suffix.len();
            let shared_prefix_len = key_len.min(u16::MAX.into());
            let (_, first_key) =
                items.first().map(|(key, _)| key.split_at(shared_prefix_len)).unwrap();
            let repeated = StatePartKeyEntry {
                shared_prefix_len: shared_prefix_len as u16,
                suffix: first_key.to_vec(),
                value_index: entry.value_index,
            };
            repeated_key.keys.insert(1, repeated);
            tampered.push(("repeated key".to_string(), repeated_key, true));
        }
        tampered
    }

    /// Returns `items` with `key` added in order, or `None` if `items` has the key.
    fn with_key(
        items: &[(Vec<u8>, TrieValue)],
        key: Vec<u8>,
        value: TrieValue,
    ) -> Option<Vec<(Vec<u8>, TrieValue)>> {
        let index = items.binary_search_by(|(item_key, _)| item_key.cmp(&key)).err()?;
        let mut items = items.to_vec();
        items.insert(index, (key, value));
        Some(items)
    }

    /// Checks that the receiver rejects `key_values` for part `part_id` of `state_root`, or
    /// writes the same as for `expected`, the honest part `part_id`.
    fn check_key_values_part(
        name: &str,
        state_root: &StateRoot,
        part_id: StatePartId,
        key_values: &StatePartKeyValues,
        must_fail: bool,
        expected: &HonestPart,
    ) {
        let part = StatePart::from_key_values(key_values, 1);
        let validated = Trie::validate_state_part_of_any_version(state_root, part_id, &part);
        let applied = Trie::apply_state_part_of_any_version(state_root, part_id, &part);
        assert_eq!(validated.is_ok(), applied.is_ok(), "{name}");
        assert!(!must_fail || validated.is_err(), "{name}: the part is valid");
        if let Ok(applied) = applied {
            let expected = &expected.apply_result;
            assert_eq!(applied.trie_changes, expected.trie_changes, "{name}");
            assert_eq!(applied.flat_state_delta, expected.flat_state_delta, "{name}");
            let code_hashes = |result: &ApplyStatePartResult| -> Vec<CryptoHash> {
                result.contract_codes.iter().map(|code| *code.hash()).collect()
            };
            assert_eq!(code_hashes(&applied), code_hashes(expected), "{name}");
        }
        // Rebuilding the trie nodes drops nodes and keys that the part does not need, so it
        // accepts more changes, but must return the trie nodes of the part.
        if let Ok(trie_nodes) = Trie::state_part_to_partial_state(state_root, part_id, &part) {
            assert_eq!(trie_nodes, expected.trie_nodes, "{name}");
        }
    }

    /// Changes each key-value part of tries of many shapes, split into up to more parts than
    /// keys, in the ways a malicious peer could. The receiver must reject the changed part, or
    /// write the same as for the original part.
    #[test]
    fn tampered_key_value_parts_of_structured_tries() {
        let wrong_root = hash(b"wrong root");
        for (trie_name, items) in structured_tries() {
            let (tries, state_root) = trie_with_flat_storage(&items);
            let num_keys = items.len() as u64;
            let mut all_num_parts = vec![1, 2, 3, 5, 8, num_keys / 2 + 1, num_keys + 2];
            all_num_parts.sort();
            all_num_parts.dedup();
            for num_parts in all_num_parts {
                let parts: Vec<HonestPart> = (0..num_parts)
                    .map(|index| {
                        honest_part(&tries, &state_root, StatePartId::new(index, num_parts))
                    })
                    .collect();
                for honest in &parts {
                    let part_id = honest.part_id;
                    let index = part_id.index;
                    let name = format!("{trie_name}, part {index} of {num_parts}");
                    check_key_values_part(
                        &name,
                        &state_root,
                        part_id,
                        &honest.key_values,
                        false,
                        honest,
                    );
                    Trie::validate_state_part_of_any_version(
                        &state_root,
                        part_id,
                        &StatePart::from_key_values(&honest.key_values, 1),
                    )
                    .unwrap();
                    // The last key before the part and the first key after it.
                    let (_, keys) = honest.key_values.clone().into_items().unwrap();
                    let keys: Vec<Vec<u8>> = keys.into_iter().map(|(key, _)| key).collect();
                    let outside_keys: Vec<Vec<u8>> = [
                        items
                            .iter()
                            .map(|(key, _)| key)
                            .filter(|key| keys.first().is_none_or(|first| *key < first))
                            .max(),
                        items
                            .iter()
                            .map(|(key, _)| key)
                            .filter(|key| keys.last().is_none_or(|last| *key > last))
                            .min(),
                    ]
                    .into_iter()
                    .flatten()
                    .filter(|key| !keys.contains(key))
                    .cloned()
                    .collect();
                    for (variant, key_values, must_fail) in
                        tampered_key_values(honest, &outside_keys)
                    {
                        let name = format!("{name}, {variant}");
                        check_key_values_part(
                            &name,
                            &state_root,
                            part_id,
                            &key_values,
                            must_fail,
                            honest,
                        );
                    }
                    // The part for other part ids. Parts past the last key can be the same.
                    for other in &parts {
                        let must_fail = other.key_values != honest.key_values;
                        let name = format!("{name} as part {} of {num_parts}", other.part_id.index);
                        check_key_values_part(
                            &name,
                            &state_root,
                            other.part_id,
                            &honest.key_values,
                            must_fail,
                            other,
                        );
                    }
                    let more_parts = StatePartId::new(part_id.index, num_parts + 1);
                    let other = honest_part(&tries, &state_root, more_parts);
                    let must_fail = other.key_values != honest.key_values;
                    let name = format!("{name} as part {index} of {}", num_parts + 1);
                    check_key_values_part(
                        &name,
                        &state_root,
                        more_parts,
                        &honest.key_values,
                        must_fail,
                        &other,
                    );
                    let part = StatePart::from_key_values(&honest.key_values, 1);
                    assert!(
                        Trie::validate_state_part_of_any_version(&wrong_root, part_id, &part)
                            .is_err(),
                        "{name} for a wrong root"
                    );
                }
            }
        }
    }

    /// Changes random bytes of the encoded contents of honest key-value parts. Whatever still
    /// decodes must not make the receiver panic, and must be rejected or write the same as the
    /// original part.
    #[test]
    fn mutated_key_value_parts() {
        let mut rng = StdRng::seed_from_u64(0);
        let mut num_decoded = 0;
        for (trie_name, items) in structured_tries() {
            let (tries, state_root) = trie_with_flat_storage(&items);
            for num_parts in [1, 3] {
                for index in 0..num_parts {
                    let honest =
                        honest_part(&tries, &state_root, StatePartId::new(index, num_parts));
                    let encoded = borsh::to_vec(&honest.key_values).unwrap();
                    for attempt in 0..200 {
                        let mut bytes = encoded.clone();
                        for _ in 0..rng.gen_range(1..=3) {
                            let position = rng.gen_range(0..bytes.len());
                            bytes[position] = match rng.gen_range(0..3) {
                                0 => rng.r#gen(),
                                1 => bytes[position].wrapping_add(1),
                                _ => 0,
                            };
                        }
                        let Ok(key_values) = borsh::from_slice::<StatePartKeyValues>(&bytes) else {
                            continue;
                        };
                        num_decoded += 1;
                        let name =
                            format!("{trie_name}, part {index} of {num_parts}, attempt {attempt}");
                        let part_id = honest.part_id;
                        check_key_values_part(
                            &name,
                            &state_root,
                            part_id,
                            &key_values,
                            false,
                            &honest,
                        );
                    }
                }
            }
        }
        assert!(num_decoded > 1000);
    }

    /// The single state part of an empty trie has no keys and no boundary nodes.
    #[test]
    fn key_value_part_of_empty_trie() {
        let tries = TestTriesBuilder::new().with_flat_storage(true).build();
        let shard_uid = ShardUId::single_shard();
        let trie = tries.get_view_trie_for_shard(shard_uid, Trie::EMPTY_ROOT);
        let flat_trie = tries.get_trie_with_block_hash_for_shard(
            shard_uid,
            Trie::EMPTY_ROOT,
            &CryptoHash::default(),
            true,
        );
        let part_id = StatePartId::new(0, 1);
        let key_values =
            flat_trie.get_state_part_key_values_with_flat_storage(part_id, &trie).unwrap();
        assert_eq!(key_values, StatePartKeyValues::new(vec![], vec![]));
        let part = StatePart::from_key_values(&key_values, 1);
        assert_eq!(
            Trie::state_part_to_partial_state(&Trie::EMPTY_ROOT, part_id, &part).unwrap(),
            PartialState::default()
        );
    }

    /// Checks sanity of generating state part using flat storage.
    #[test]
    fn get_trie_nodes_for_part_with_flat_storage() {
        let value_len = 1000usize;

        let tries = TestTriesBuilder::new().with_flat_storage(true).build();
        let shard_uid = ShardUId::single_shard();
        let block_hash = CryptoHash::default();
        let part_id = StatePartId::new(1, 3);
        let trie = tries.get_trie_for_shard(shard_uid, Trie::EMPTY_ROOT);

        // Trie with three big independent children.
        let state_items = vec![
            (b"a".to_vec(), vec![1; value_len]),
            (b"aa".to_vec(), vec![2; value_len]),
            (b"ab".to_vec(), vec![3; value_len]),
            (b"b".to_vec(), vec![4; value_len]),
            (b"ba".to_vec(), vec![5; value_len]),
            (b"bb".to_vec(), vec![6; value_len]),
            (b"c".to_vec(), vec![7; value_len]),
            (b"ca".to_vec(), vec![8; value_len]),
            (b"cb".to_vec(), vec![9; value_len]),
        ];
        let changes_for_trie = state_items.iter().cloned().map(|(k, v)| (k, Some(v)));
        let trie_changes = trie.update(changes_for_trie, AccessOptions::DEFAULT).unwrap();
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();

        // Get correct state part using trie without flat storage.
        let trie_without_flat = tries.get_view_trie_for_shard(shard_uid, root);
        let state_part = trie_without_flat
            .get_trie_nodes_for_part_without_flat_storage(part_id)
            .expect("State part generation using Trie must work");
        assert_eq!(Trie::validate_state_part(&root, part_id, state_part.clone()), Ok(()));
        assert!(state_part.len() > 0);

        let view_chunk_trie =
            tries.get_trie_with_block_hash_for_shard(shard_uid, root, &block_hash, true);

        assert_matches!(
            view_chunk_trie.get_trie_nodes_for_part_with_flat_storage(part_id, &trie_without_flat,),
            Err(StorageError::MissingTrieValue(MissingTrieValue {
                context: MissingTrieValueContext::TrieMemoryPartialStorage,
                hash: _
            }))
        );

        // Fill flat storage and check that state part creation succeeds.
        let changes_for_delta =
            state_items.into_iter().map(|(k, v)| (k, Some(FlatStateValue::inlined(&v))));
        let delta = FlatStateChanges::from(changes_for_delta);
        let mut store_update = tries.store_update();
        delta.apply_to_flat_state(&mut store_update.flat_store_update(), shard_uid);
        store_update.commit();

        let view_chunk_trie =
            tries.get_trie_with_block_hash_for_shard(shard_uid, root, &block_hash, true);
        let state_part_with_flat = view_chunk_trie
            .get_trie_nodes_for_part_with_flat_storage(StatePartId::new(1, 3), &trie_without_flat);
        assert_eq!(state_part_with_flat, Ok(state_part.clone()));

        // Remove some key from state part from trie storage.
        // Check that trie-only state part generation fails but trie & flat
        // storage generation succeeds, as it doesn't access intermediate nodes.
        let mut store_update = tries.store_update();
        let store_value = vec![5; value_len];
        let value_hash = hash(&store_value);
        store_update.decrement_refcount(shard_uid, &value_hash);
        store_update.commit();

        assert_eq!(
            trie_without_flat.get_trie_nodes_for_part_without_flat_storage(part_id),
            Err(StorageError::MissingTrieValue(MissingTrieValue {
                context: MissingTrieValueContext::TrieStorage,
                hash: value_hash
            })),
        );

        assert_eq!(
            view_chunk_trie.get_trie_nodes_for_part_with_flat_storage(part_id, &trie_without_flat,),
            Ok(state_part)
        );

        // Remove some key from state part from flat storage.
        // Check that state part creation succeeds but generated state part
        // is invalid.
        let mut store_update = tries.store_update();
        let delta = FlatStateChanges::from(vec![(b"ba".to_vec(), None)]);
        delta.apply_to_flat_state(&mut store_update.flat_store_update(), shard_uid);
        store_update.commit();

        assert_matches!(
            view_chunk_trie.get_trie_nodes_for_part_with_flat_storage(part_id, &trie_without_flat,),
            Err(StorageError::MissingTrieValue(MissingTrieValue {
                context: MissingTrieValueContext::TrieMemoryPartialStorage,
                hash: _
            }))
        );
    }
}
