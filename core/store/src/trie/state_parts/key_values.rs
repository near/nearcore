//! Checks a key-value state part (`StatePart::V2`) against the state root, and computes what
//! applying it writes, in one pass over its keys.
//!
//! A subtree of the full trie that lies fully inside the part holds only keys of the part, so
//! the trie of the part's key-value pairs has the same subtree. The two tries differ only on the
//! paths to the part boundaries, and the part carries those trie nodes (its boundary nodes). The
//! check:
//! 1. Finds the part boundaries from the boundary nodes, the same way the sender found them.
//! 2. Walks the boundary nodes from the state root in key order. For a child that lies fully
//!    inside the part, it builds the subtree from the child's run of keys and compares the
//!    subtree hash with the child hash in the parent. A value of a boundary node inside the part
//!    must be the next key, with the same value hash.
//! 3. Checks that every key of the part was used.
//!
//! `TrieConstructor` builds each subtree bottom-up from sorted keys. It completes a node when it
//! has all children of the node, and `TrieNodeHasher` then serializes and hashes the node. So
//! each trie node and each distinct value is hashed once, and there is no lookup of nodes by
//! hash except for the boundary nodes.

use super::StatePartError;
use crate::flat::FlatStateChanges;
use crate::trie::mem::construction::{ConstructedNode, TrieConstructionSink, TrieConstructor};
use crate::trie::nibble_slice::NibbleSlice;
use crate::trie::trie_storage::TrieMemoryPartialStorage;
use crate::trie::{
    ApplyStatePartResult, Children, RawTrieNode, RawTrieNodeWithSize, TRIE_COSTS,
    TrieRefcountDeltaMap,
};
use crate::{StorageError, Trie, TrieChanges};
use borsh::{BorshDeserialize, BorshSerialize};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::state::{FlatStateValue, TrieValue, ValueRef};
use near_primitives::state_part::{StatePartId, StatePartKeyValues};
use near_primitives::state_record::is_contract_code_key;
use near_primitives::types::StateRoot;
use near_primitives_core::code::ContractCode;
use std::collections::HashMap;
use std::sync::Arc;

/// Serializes and hashes the nodes of a trie as `TrieConstructor` completes them. Keeps the
/// serialized nodes by hash if `keep_nodes`.
pub(super) struct TrieNodeHasher {
    keep_nodes: bool,
    /// Holds each node while it is serialized and hashed.
    buffer: Vec<u8>,
    pub(super) nodes: Vec<(CryptoHash, Vec<u8>)>,
}

impl TrieNodeHasher {
    pub(super) fn new(keep_nodes: bool) -> Self {
        Self { keep_nodes, buffer: vec![], nodes: vec![] }
    }
}

/// A trie node that `TrieNodeHasher` serialized and hashed.
#[derive(Clone, Copy)]
pub(super) struct HashedTrieNode {
    hash: CryptoHash,
    memory_usage: u64,
}

impl TrieConstructionSink for TrieNodeHasher {
    type NodeId = HashedTrieNode;

    fn make_node(&mut self, node: ConstructedNode<'_, HashedTrieNode>) -> HashedTrieNode {
        // A value costs the same in a leaf and in a branch: its bytes and one more node.
        let value_memory_usage = |value: &FlatStateValue| {
            value.value_len() as u64 * TRIE_COSTS.byte_of_value + TRIE_COSTS.node_cost
        };
        let (node, memory_usage) = match node {
            ConstructedNode::Leaf { extension, value } => (
                RawTrieNode::Leaf(extension.to_vec(), value.to_value_ref()),
                TRIE_COSTS.node_cost
                    + extension.len() as u64 * TRIE_COSTS.byte_of_key
                    + value_memory_usage(value),
            ),
            ConstructedNode::Extension { extension, child } => (
                RawTrieNode::Extension(extension.to_vec(), child.hash),
                TRIE_COSTS.node_cost
                    + extension.len() as u64 * TRIE_COSTS.byte_of_key
                    + child.memory_usage,
            ),
            ConstructedNode::Branch { children, value } => {
                let mut memory_usage = TRIE_COSTS.node_cost + value.map_or(0, value_memory_usage);
                let mut child_hashes = Children::default();
                for (index, child) in children.iter().enumerate() {
                    if let Some(child) = child {
                        child_hashes.0[index] = Some(child.hash);
                        memory_usage += child.memory_usage;
                    }
                }
                let node = match value {
                    Some(value) => RawTrieNode::BranchWithValue(value.to_value_ref(), child_hashes),
                    None => RawTrieNode::BranchNoValue(child_hashes),
                };
                (node, memory_usage)
            }
        };
        self.buffer.clear();
        RawTrieNodeWithSize { node, memory_usage }
            .serialize(&mut self.buffer)
            .expect("serializing to a vector does not fail");
        let hash = hash(&self.buffer);
        if self.keep_nodes {
            self.nodes.push((hash, self.buffer.clone()));
        }
        HashedTrieNode { hash, memory_usage }
    }
}

/// Builds the trie of the given keys with the given values, where keys start `skip_nibbles`
/// nibbles into each key. Keys must increase. Adds the trie nodes to `hasher` and returns the
/// root, or `None` if there are no keys.
pub(super) fn build_trie<'a>(
    hasher: &mut TrieNodeHasher,
    items: impl Iterator<Item = (&'a [u8], &'a FlatStateValue)> + Clone,
    skip_nibbles: usize,
) -> Result<Option<HashedTrieNode>, StorageError> {
    let max_key_len = items.clone().map(|(key, _)| key.len()).max().unwrap_or(0);
    let mut constructor = TrieConstructor::with_max_key_len(hasher, max_key_len);
    let mut previous_key: Option<&[u8]> = None;
    for (key, value) in items {
        // `TrieConstructor` panics on keys out of order.
        if previous_key.is_some_and(|previous_key| key <= previous_key) {
            return Err(StorageError::StorageInconsistentState(
                "state part keys are not in increasing order".to_string(),
            ));
        }
        previous_key = Some(key);
        constructor.add_leaf(NibbleSlice::new(key).mid(skip_nibbles), value.clone());
    }
    Ok(constructor.finalize())
}

/// A key-value state part that matches the state root, with what applying it writes.
pub(super) struct CheckedKeyValues {
    /// Trie nodes of the part by hash: the nodes at a path `p` with `begin <= p < end`, which
    /// is what applying a trie node state part writes. Empty if the check did not keep them.
    nodes: Vec<(CryptoHash, Vec<u8>)>,
    /// Keys in increasing order, with the index of each key's value.
    keys: Vec<(Vec<u8>, usize)>,
    values: Vec<TrieValue>,
    /// References to `values`, with the same indices.
    value_refs: Vec<ValueRef>,
}

/// Returns the key-value pairs of the part, with the trie nodes the part covers if `keep_nodes`,
/// or an error if the part does not match `state_root`.
pub(super) fn check_key_values(
    state_root: &StateRoot,
    part_id: StatePartId,
    key_values: StatePartKeyValues,
    keep_nodes: bool,
) -> Result<CheckedKeyValues, StatePartError> {
    let (boundary_nodes, keys, values) = key_values.into_parts()?;
    // Like a trie node part, a valid part has nothing that applying it does not use.
    let mut value_has_key = vec![false; values.len()];
    for (_, value_index) in &keys {
        value_has_key[*value_index] = true;
    }
    if value_has_key.contains(&false) {
        return Err(StatePartError::Invalid("the part has a value that no key has"));
    }
    let value_refs: Vec<ValueRef> = values.iter().map(|value| ValueRef::new(value)).collect();
    let mut checked = CheckedKeyValues { nodes: vec![], keys, values, value_refs };
    if state_root == &Trie::EMPTY_ROOT {
        if !checked.keys.is_empty() || !boundary_nodes.is_empty() {
            return Err(StatePartError::Invalid("the trie is empty, but the part is not"));
        }
        return Ok(checked);
    }
    let num_boundary_nodes = boundary_nodes.len();
    let boundary_nodes: HashMap<CryptoHash, TrieValue> =
        boundary_nodes.into_iter().map(|node| (hash(&node), node)).collect();
    let boundary_storage = Arc::new(TrieMemoryPartialStorage::<true>::new(boundary_nodes.clone()));
    let boundary_trie = Trie::new(Arc::clone(&boundary_storage) as _, *state_root, None);
    let begin = boundary_trie.find_state_part_boundary(part_id.index, part_id.total)?;
    let end = boundary_trie.find_state_part_boundary(part_id.index + 1, part_id.total)?;
    // The boundary nodes are the nodes that finding the boundaries reads. The check below reads
    // only nodes on the paths to the boundaries, which finding them reads too.
    if boundary_storage.visited_nodes.len() != num_boundary_nodes {
        return Err(StatePartError::Invalid("the part has boundary nodes that it does not need"));
    }
    let Some(begin) = begin else {
        // The part starts past the last key of the trie, so it is empty.
        if !checked.keys.is_empty() {
            return Err(StatePartError::Invalid("the part is empty, but has keys"));
        }
        return Ok(checked);
    };
    let value_refs: Vec<FlatStateValue> =
        checked.value_refs.iter().map(|value_ref| FlatStateValue::Ref(*value_ref)).collect();
    let mut checker = KeyValueChecker {
        keep_nodes,
        boundary_nodes: &boundary_nodes,
        begin: NibbleSlice::new(&begin).iter().collect(),
        end: end.map(|end| NibbleSlice::new(&end).iter().collect()),
        keys: &checked.keys,
        value_refs: &value_refs,
        next_key: 0,
        path: vec![],
        nodes: vec![],
    };
    checker.check_node(*state_root)?;
    if checker.next_key != checked.keys.len() {
        return Err(StatePartError::Invalid("the part has keys that are not in the trie"));
    }
    checked.nodes = checker.nodes;
    Ok(checked)
}

/// Returns what applying a checked key-value state part writes. This is the same as what
/// applying the trie node state part for the same part writes.
pub(super) fn apply_key_values(
    state_root: &StateRoot,
    checked: CheckedKeyValues,
) -> ApplyStatePartResult {
    let CheckedKeyValues { nodes, keys, values, value_refs } = checked;
    let mut refcount_changes = TrieRefcountDeltaMap::with_capacity(nodes.len() + values.len());
    for (node_hash, node) in nodes {
        refcount_changes.add(node_hash, node, 1);
    }
    // Each value once, with a reference for each key that has it.
    let mut value_refcounts = vec![0; values.len()];
    for (_, value_index) in &keys {
        value_refcounts[*value_index] += 1;
    }
    for ((value, value_ref), refcount) in values.iter().zip(&value_refs).zip(value_refcounts) {
        refcount_changes.add(value_ref.hash, value.to_vec(), refcount);
    }
    let mut flat_state_delta = FlatStateChanges(HashMap::with_capacity(keys.len()));
    let mut contract_codes = vec![];
    for (key, value_index) in keys {
        let value = &values[value_index];
        let value_ref = value_refs[value_index];
        let flat_state_value = if FlatStateValue::should_inline(value.len()) {
            FlatStateValue::Inlined(value.to_vec())
        } else {
            FlatStateValue::Ref(value_ref)
        };
        if is_contract_code_key(&key) {
            // The code hash is the value hash.
            contract_codes.push(ContractCode::new(value.to_vec(), Some(value_ref.hash)));
        }
        flat_state_delta.insert(key, Some(flat_state_value));
    }
    let (insertions, deletions) = refcount_changes.into_changes();
    ApplyStatePartResult {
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
    }
}

/// Where a trie node lies relative to the part `[begin, end)`.
enum Position {
    /// None of the keys under the node are in the part.
    Outside,
    /// All keys under the node are in the part.
    Inside,
    /// The node is on the path to a part boundary.
    Boundary,
}

/// Walks the boundary nodes of a key-value state part, see `check_key_values`.
struct KeyValueChecker<'a> {
    keep_nodes: bool,
    boundary_nodes: &'a HashMap<CryptoHash, TrieValue>,
    /// Part boundaries, in nibbles. `end` is `None` for the last part.
    begin: Vec<u8>,
    end: Option<Vec<u8>>,
    keys: &'a [(Vec<u8>, usize)],
    value_refs: &'a [FlatStateValue],
    /// Index of the first key not yet matched to the trie.
    next_key: usize,
    /// Path of the current node, in nibbles.
    path: Vec<u8>,
    /// Trie nodes of the part, see `CheckedKeyValues::nodes`.
    nodes: Vec<(CryptoHash, Vec<u8>)>,
}

impl KeyValueChecker<'_> {
    fn is_before_end(&self, path: &[u8]) -> bool {
        self.end.as_ref().is_none_or(|end| path < end.as_slice())
    }

    /// Whether the key or node at `path` is in the part: `begin <= path < end`.
    fn is_in_part(&self, path: &[u8]) -> bool {
        self.begin.as_slice() <= path && self.is_before_end(path)
    }

    /// The keys under the current node are the keys that start with `path`, from `path` on.
    fn position(&self) -> Position {
        let path = self.path.as_slice();
        if path < self.begin.as_slice() && !self.begin.starts_with(path) {
            return Position::Outside;
        }
        if !self.is_before_end(path) {
            return Position::Outside;
        }
        if self.begin.as_slice() <= path
            && self.end.as_ref().is_none_or(|end| !end.starts_with(path))
        {
            return Position::Inside;
        }
        Position::Boundary
    }

    fn check_node(&mut self, node_hash: CryptoHash) -> Result<(), StatePartError> {
        match self.position() {
            Position::Outside => Ok(()),
            Position::Inside => self.check_subtree(node_hash),
            Position::Boundary => self.check_boundary_node(node_hash),
        }
    }

    /// Builds the subtree of the current node from the keys under it, and compares its hash.
    fn check_subtree(&mut self, node_hash: CryptoHash) -> Result<(), StatePartError> {
        let value_refs = self.value_refs;
        let first_key = self.next_key;
        let num_keys = self.keys[first_key..]
            .iter()
            .take_while(|(key, _)| has_nibble_prefix(key, &self.path))
            .count();
        self.next_key += num_keys;
        let keys = &self.keys[first_key..self.next_key];
        let mut hasher = TrieNodeHasher::new(self.keep_nodes);
        let items =
            keys.iter().map(|(key, value_index)| (key.as_slice(), &value_refs[*value_index]));
        let root = build_trie(&mut hasher, items, self.path.len())?;
        if root.map(|root| root.hash) != Some(node_hash) {
            return Err(StatePartError::Invalid("a subtree of the part does not match the trie"));
        }
        self.nodes.extend(hasher.nodes);
        Ok(())
    }

    fn check_boundary_node(&mut self, node_hash: CryptoHash) -> Result<(), StatePartError> {
        let node_bytes = self
            .boundary_nodes
            .get(&node_hash)
            .ok_or(StatePartError::Invalid("the part misses a boundary node"))?;
        let node = RawTrieNodeWithSize::try_from_slice(node_bytes)?.node;
        if self.keep_nodes && self.is_in_part(&self.path) {
            self.nodes.push((node_hash, node_bytes.to_vec()));
        }
        let path_len = self.path.len();
        match node {
            RawTrieNode::Leaf(extension, value_ref) => {
                self.path.extend(NibbleSlice::from_encoded(&extension).0.iter());
                if self.is_in_part(&self.path) {
                    self.check_value(value_ref)?;
                }
            }
            RawTrieNode::Extension(extension, child) => {
                self.path.extend(NibbleSlice::from_encoded(&extension).0.iter());
                self.check_node(child)?;
            }
            RawTrieNode::BranchNoValue(children) => self.check_children(children)?,
            RawTrieNode::BranchWithValue(value_ref, children) => {
                if self.is_in_part(&self.path) {
                    self.check_value(value_ref)?;
                }
                self.check_children(children)?;
            }
        }
        self.path.truncate(path_len);
        Ok(())
    }

    fn check_children(&mut self, children: Children) -> Result<(), StatePartError> {
        for (index, child) in children.iter() {
            self.path.push(index);
            self.check_node(*child)?;
            self.path.pop();
        }
        Ok(())
    }

    /// The trie has a value with `value_ref` at the current path. It must be the next key.
    fn check_value(&mut self, value_ref: ValueRef) -> Result<(), StatePartError> {
        let (key, value_index) = self
            .keys
            .get(self.next_key)
            .ok_or(StatePartError::Invalid("the part misses a key of the trie"))?;
        if key.len() * 2 != self.path.len()
            || !has_nibble_prefix(key, &self.path)
            || self.value_refs[*value_index].to_value_ref() != value_ref
        {
            return Err(StatePartError::Invalid("a key of the part does not match the trie"));
        }
        self.next_key += 1;
        Ok(())
    }
}

/// Whether `key` starts with the nibbles in `prefix`.
fn has_nibble_prefix(key: &[u8], prefix: &[u8]) -> bool {
    let full_bytes = prefix.len() / 2;
    if key.len() * 2 < prefix.len() {
        return false;
    }
    let bytes_match = prefix
        .chunks_exact(2)
        .zip(key)
        .all(|(nibbles, byte)| ((nibbles[0] << 4) | nibbles[1]) == *byte);
    bytes_match
        && (prefix.len().is_multiple_of(2) || key[full_bytes] >> 4 == prefix[prefix.len() - 1])
}
