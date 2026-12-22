use super::arena::single_thread::STArena;
use super::memtries::MemTries;
use super::node::MemTrieNodeId;
use crate::adapter::StoreAdapter;
use crate::flat::{
    BlockInfo, FlatStateChanges, FlatStateDeltaMetadata, FlatStorageReshardingStatus,
    FlatStorageStatus,
};
use crate::trie::AccessOptions;
use crate::trie::mem::arena::Arena;
use crate::trie::mem::construction::TrieConstructor;
use crate::trie::mem::memtrie_update::TrackingMode;
use crate::trie::mem::parallel_loader::load_memtrie_in_parallel;
use crate::trie::ops::insert_delete::GenericTrieUpdateInsertDelete;
use crate::{DBCol, NibbleSlice, Store};
use near_primitives::errors::StorageError;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::{ShardUId, get_block_shard_uid};
use near_primitives::state::FlatStateValue;
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::types::{BlockHeight, StateRoot};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;

/// Loads a trie from the FlatState column. The returned `MemTries` contains
/// exactly one trie root.
///
/// `parallelize` can be used to speed up reading from db. However, it should
/// only be used when no other work is being done, such as during initial
/// startup. It also incurs a higher peak memory usage.
fn load_trie_from_flat_state(
    store: &Store,
    shard_uid: ShardUId,
    state_root: StateRoot,
    block_height: BlockHeight,
    parallelize: bool,
) -> Result<MemTries, StorageError> {
    if state_root == StateRoot::default() {
        return Ok(MemTries::new(shard_uid));
    }

    let load_start = Instant::now();
    let (arena, root_id) = if parallelize {
        const NUM_PARALLEL_SUBTREES_DESIRED: usize = 256;
        load_memtrie_in_parallel(
            store.trie_store(),
            shard_uid,
            state_root,
            NUM_PARALLEL_SUBTREES_DESIRED,
            shard_uid.to_string(),
        )?
    } else {
        load_memtrie_single_thread(store, shard_uid)
    };

    tracing::info!(target: "memtrie", shard_uid=%shard_uid, duration = ?load_start.elapsed(), "done loading trie from flat state");
    let root = root_id.as_ptr(arena.memory());
    assert_eq!(
        root.view().node_hash(),
        state_root,
        "In-memory trie for shard {} has incorrect state root",
        shard_uid
    );
    Ok(MemTries::new_from_arena_and_root(shard_uid, block_height, arena, root_id))
}

fn construct_memtrie_from_flat_state(
    store: &Store,
    shard_uid: ShardUId,
) -> (STArena, Option<MemTrieNodeId>) {
    tracing::info!(target: "memtrie", shard_uid=%shard_uid, "loading trie from flat state");
    let mut arena = STArena::new(shard_uid.to_string());
    let root_id = {
        let mut recon = TrieConstructor::new(&mut arena);
        let mut num_keys_loaded = 0;
        for (key, value) in store.flat_store().iter(shard_uid) {
            recon.add_leaf(NibbleSlice::new(&key), value);
            num_keys_loaded += 1;
            if num_keys_loaded % 1000000 == 0 {
                tracing::debug!(
                    target: "memtrie",
                    %shard_uid,
                    %num_keys_loaded,
                    current_key = hex::encode(&key),
                    "loaded keys"
                );
            }
        }
        recon.finalize()
    };
    (arena, root_id)
}

fn load_memtrie_single_thread(store: &Store, shard_uid: ShardUId) -> (STArena, MemTrieNodeId) {
    let (arena, root_id) = construct_memtrie_from_flat_state(store, shard_uid);
    let root_id = root_id.expect("state root cannot be empty");
    (arena, root_id)
}

fn load_trie_from_flat_state_without_chunk_extra(
    store: &Store,
    shard_uid: ShardUId,
    block_height: BlockHeight,
) -> (MemTries, StateRoot) {
    let load_start = Instant::now();
    let (arena, root_id) = construct_memtrie_from_flat_state(store, shard_uid);
    let Some(root_id) = root_id else {
        return (MemTries::new(shard_uid), StateRoot::default());
    };
    let state_root = root_id.as_ptr(arena.memory()).view().node_hash();
    tracing::info!(target: "memtrie", shard_uid=%shard_uid, duration = ?load_start.elapsed(), "done loading trie from flat state without chunk extra");
    (MemTries::new_from_arena_and_root(shard_uid, block_height, arena, root_id), state_root)
}

fn maybe_get_state_root(
    store: &Store,
    block_hash: CryptoHash,
    shard_uid: ShardUId,
) -> Option<StateRoot> {
    store
        .get_ser::<ChunkExtra>(DBCol::ChunkExtra, &get_block_shard_uid(&block_hash, &shard_uid))
        .map(|chunk_extra| *chunk_extra.state_root())
}

fn get_state_root(
    store: &Store,
    block_hash: CryptoHash,
    shard_uid: ShardUId,
) -> Result<StateRoot, StorageError> {
    maybe_get_state_root(store, block_hash, shard_uid).ok_or_else(|| {
        StorageError::StorageInconsistentState(format!(
            "No ChunkExtra for block {} in shard {}",
            block_hash, shard_uid
        ))
    })
}

fn verify_and_build_memtrie(
    shard_uid: ShardUId,
    target_block_hash: CryptoHash,
    target_state_root: StateRoot,
    target_block_height: BlockHeight,
    arena: STArena,
    root_id: Option<MemTrieNodeId>,
    load_start: Instant,
    log_msg: &str,
) -> Result<MemTries, StorageError> {
    let root_id = root_id.ok_or_else(|| {
        StorageError::StorageInconsistentState(format!(
            "Reconstructed empty trie for shard {} at block {} (expected root {})",
            shard_uid, target_block_hash, target_state_root
        ))
    })?;
    tracing::info!(target: "memtrie", shard_uid=%shard_uid, duration = ?load_start.elapsed(), "{log_msg}");
    let got_root = root_id.as_ptr(arena.memory()).view().node_hash();
    if got_root != target_state_root {
        return Err(StorageError::StorageInconsistentState(format!(
            "In-memory trie for shard {} at block {} has root {}, expected {}",
            shard_uid, target_block_hash, got_root, target_state_root
        )));
    }
    Ok(MemTries::new_from_arena_and_root(shard_uid, target_block_height, arena, root_id))
}

fn load_trie_from_flat_state_checked(
    store: &Store,
    shard_uid: ShardUId,
    target_block_hash: CryptoHash,
    target_state_root: StateRoot,
    target_block_height: BlockHeight,
) -> Result<MemTries, StorageError> {
    let load_start = Instant::now();
    let (arena, root_id) = construct_memtrie_from_flat_state(store, shard_uid);
    verify_and_build_memtrie(
        shard_uid,
        target_block_hash,
        target_state_root,
        target_block_height,
        arena,
        root_id,
        load_start,
        "done loading trie from flat state at block",
    )
}

/// Loads a single-root `MemTries` for `shard_uid` at `target_block_hash` using
/// only `DBCol::FlatState`, `DBCol::FlatStateDeltaMetadata`, and
/// `DBCol::FlatStateChanges` along the chain `flat_head -> target_block_hash`.
///
/// Unlike [`load_trie_from_flat_state_and_delta`], this never reads
/// `DBCol::ChunkExtra` or `DBCol::Block`, so it can still rebuild parent
/// memtries after a long resharding split outlives the GC history window.
pub fn load_trie_from_flat_state_at_block(
    store: &Store,
    shard_uid: ShardUId,
    target_block_hash: CryptoHash,
    target_state_root: StateRoot,
    target_block_height: BlockHeight,
) -> Result<MemTries, StorageError> {
    if target_state_root == StateRoot::default() {
        return Ok(MemTries::new(shard_uid));
    }

    let flat_store = store.flat_store();
    let flat_head = match flat_store.get_flat_storage_status(shard_uid) {
        FlatStorageStatus::Ready(status) => status.flat_head,
        FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(status)) => {
            status.flat_head
        }
        other => {
            return Err(StorageError::MemTrieLoadingError(format!(
                "Cannot load memtries when flat storage is not ready for shard {}, actual status: {:?}",
                shard_uid, other
            )));
        }
    };

    if target_block_hash == flat_head.hash {
        return load_trie_from_flat_state_checked(
            store,
            shard_uid,
            target_block_hash,
            target_state_root,
            target_block_height,
        );
    }

    let deltas_by_hash: HashMap<CryptoHash, FlatStateDeltaMetadata> = flat_store
        .get_all_deltas_metadata(shard_uid)
        .into_iter()
        .map(|meta| (meta.block.hash, meta))
        .collect();

    let mut path = Vec::new();
    let mut curr = target_block_hash;
    let mut last_height: Option<BlockHeight> = None;
    while curr != flat_head.hash {
        let Some(meta) = deltas_by_hash.get(&curr) else {
            return Err(StorageError::StorageInconsistentState(format!(
                "Missing flat state delta metadata for block {} in shard {} while walking back to flat head {}",
                curr, shard_uid, flat_head.hash
            )));
        };
        if last_height.is_some_and(|h| meta.block.height >= h) {
            return Err(StorageError::StorageInconsistentState(format!(
                "Flat state delta chain for block {} in shard {} has non-decreasing height at block {} (height {})",
                target_block_hash, shard_uid, curr, meta.block.height
            )));
        }
        if meta.block.height <= flat_head.height {
            return Err(StorageError::StorageInconsistentState(format!(
                "Flat state delta chain for block {} in shard {} passed flat head {} (height {}) without matching hash",
                target_block_hash, shard_uid, flat_head.hash, flat_head.height
            )));
        }
        last_height = Some(meta.block.height);
        path.push(meta);
        curr = meta.block.prev_hash;
    }
    path.reverse();

    let mut merged_deltas: BTreeMap<Vec<u8>, Option<FlatStateValue>> = BTreeMap::new();
    for meta in path {
        if !meta.has_changes() {
            continue;
        }
        let Some(changes) = flat_store.get_delta(shard_uid, meta.block.hash) else {
            return Err(StorageError::StorageInconsistentState(format!(
                "Missing flat state delta for block {} in shard {}",
                meta.block.hash, shard_uid
            )));
        };
        merged_deltas.extend(changes.0);
    }

    if merged_deltas.is_empty() {
        return load_trie_from_flat_state_checked(
            store,
            shard_uid,
            target_block_hash,
            target_state_root,
            target_block_height,
        );
    }

    let load_start = Instant::now();
    let mut arena = STArena::new(shard_uid.to_string());
    let root_id = {
        let mut recon = TrieConstructor::new(&mut arena);
        let mut base_iter = flat_store.iter(shard_uid).peekable();
        let mut delta_iter = merged_deltas.into_iter().peekable();
        loop {
            match (base_iter.peek(), delta_iter.peek()) {
                (Some((bk, _)), Some((dk, _))) => match bk.cmp(dk) {
                    Ordering::Less => {
                        let (key, value) = base_iter.next().unwrap();
                        recon.add_leaf(NibbleSlice::new(&key), value);
                    }
                    Ordering::Equal => {
                        base_iter.next();
                        let (key, value) = delta_iter.next().unwrap();
                        if let Some(value) = value {
                            recon.add_leaf(NibbleSlice::new(&key), value);
                        }
                    }
                    Ordering::Greater => {
                        let (key, value) = delta_iter.next().unwrap();
                        if let Some(value) = value {
                            recon.add_leaf(NibbleSlice::new(&key), value);
                        }
                    }
                },
                (Some(_), None) => {
                    let (key, value) = base_iter.next().unwrap();
                    recon.add_leaf(NibbleSlice::new(&key), value);
                }
                (None, Some(_)) => {
                    let (key, value) = delta_iter.next().unwrap();
                    if let Some(value) = value {
                        recon.add_leaf(NibbleSlice::new(&key), value);
                    }
                }
                (None, None) => break,
            }
        }
        recon.finalize()
    };

    verify_and_build_memtrie(
        shard_uid,
        target_block_hash,
        target_state_root,
        target_block_height,
        arena,
        root_id,
        load_start,
        "done loading trie from flat state and deltas at block",
    )
}

/// Constructs in-memory tries for the given shard, so that they represent the
/// same information as the flat storage, including the final state and the
/// deltas. The returned tries would contain a root for each block that the
/// flat storage currently has, i.e. one for the final block, and one for each
/// block that flat storage has a delta for, possibly in more than one fork.
/// `state_root` parameter is required if `ChunkExtra` is not available, e.g. on catchup.
///
/// Returns the loaded memtries, the height up to which deltas have been applied,
/// and the number of deltas applied during loading (i.e. those that accumulated
/// above the flat head while the base trie was being loaded).
pub fn load_trie_from_flat_state_and_delta(
    store: &Store,
    shard_uid: ShardUId,
    state_root: Option<StateRoot>,
    parallelize: bool,
) -> Result<(MemTries, BlockHeight, usize), StorageError> {
    tracing::debug!(target: "memtrie", %shard_uid, "loading base trie from flat state");
    let flat_store = store.flat_store();
    let (flat_head, is_catching_up) = match flat_store.get_flat_storage_status(shard_uid) {
        FlatStorageStatus::Ready(status) => (status.flat_head, false),
        FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(status)) => {
            tracing::warn!(
                "loading memtrie from parent flat storage which is marked as pending resharding"
            );
            (status.flat_head, false)
        }
        FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(flat_head)) => {
            tracing::warn!(
                %shard_uid,
                ?flat_head,
                "loading memtrie from flat storage that is catching up after resharding"
            );
            (flat_head, true)
        }
        other => {
            return Err(StorageError::MemTrieLoadingError(format!(
                "Cannot load memtries when flat storage is not ready for shard {}, actual status: {:?}",
                shard_uid, other
            )));
        }
    };

    let (mut memtries, base_state_root) = if is_catching_up {
        match state_root.or_else(|| maybe_get_state_root(store, flat_head.hash, shard_uid)) {
            Some(state_root) => (
                load_trie_from_flat_state(
                    &store,
                    shard_uid,
                    state_root,
                    flat_head.height,
                    parallelize,
                )?,
                state_root,
            ),
            None => {
                load_trie_from_flat_state_without_chunk_extra(&store, shard_uid, flat_head.height)
            }
        }
    } else {
        let state_root = match state_root {
            Some(state_root) => state_root,
            None => get_state_root(store, flat_head.hash, shard_uid)?,
        };
        (
            load_trie_from_flat_state(
                &store,
                shard_uid,
                state_root,
                flat_head.height,
                parallelize,
            )?,
            state_root,
        )
    };

    let (max_height, num_deltas) = if is_catching_up {
        // Non-canonical fork deltas branching from at or before `flat_head` are not removed until
        // catch-up finishes, and GC may already have deleted old `ChunkExtra` rows during a long
        // catch-up; derive state roots from `flat_head` and skip unreachable fork deltas.
        apply_catching_up_deltas_to_memtries(
            store,
            shard_uid,
            &mut memtries,
            flat_head,
            base_state_root,
        )?
    } else {
        apply_deltas_to_memtries(store, shard_uid, &mut memtries, flat_head.height)?
    };

    tracing::debug!(target: "memtrie", %shard_uid, "done loading memtries for shard");
    Ok((memtries, max_height, num_deltas))
}

/// Applies all flat state deltas to the given memtries that are not already
/// present. This is used both during initial loading and for catch-up after
/// background memtrie loading.
///
/// `base_height` is the height up to which deltas have already been applied.
/// Deltas at or below this height are skipped. Returns the height of the
/// highest delta that was applied (or `base_height` if no deltas were applied)
/// and the number of deltas applied.
pub fn apply_deltas_to_memtries(
    store: &Store,
    shard_uid: ShardUId,
    memtries: &mut MemTries,
    base_height: BlockHeight,
) -> Result<(BlockHeight, usize), StorageError> {
    apply_deltas_to_memtries_impl(store, shard_uid, memtries, base_height, false)
}

/// Variant of [`apply_deltas_to_memtries`] that skips deltas whose `prev_hash`
/// state root is not present in `memtries` (e.g. non-canonical fork blocks whose
/// ancestor branched before a resharding split block).
pub fn apply_reachable_deltas_to_memtries(
    store: &Store,
    shard_uid: ShardUId,
    memtries: &mut MemTries,
    base_height: BlockHeight,
) -> Result<(BlockHeight, usize), StorageError> {
    apply_deltas_to_memtries_impl(store, shard_uid, memtries, base_height, true)
}

fn apply_delta_changes_to_memtries(
    memtries: &mut MemTries,
    old_state_root: StateRoot,
    height: BlockHeight,
    changes: FlatStateChanges,
) -> Result<StateRoot, StorageError> {
    let mut trie_update = memtries.update(old_state_root, TrackingMode::None)?;
    for (key, value) in changes.0 {
        match value {
            Some(value) => {
                trie_update.insert_memtrie_only(&key, value)?;
            }
            None => trie_update.generic_delete(0, &key, AccessOptions::DEFAULT)?,
        };
    }

    let memtrie_changes = trie_update.to_memtrie_changes_only();
    Ok(memtries.apply_memtrie_changes(height, &memtrie_changes))
}

fn apply_catching_up_deltas_to_memtries(
    store: &Store,
    shard_uid: ShardUId,
    memtries: &mut MemTries,
    flat_head: BlockInfo,
    base_state_root: StateRoot,
) -> Result<(BlockHeight, usize), StorageError> {
    let flat_store = store.flat_store();
    tracing::debug!(target: "memtrie", %shard_uid, base_height = %flat_head.height, "loading catching-up flat state deltas");
    let sorted_deltas: BTreeSet<_> = flat_store
        .get_all_deltas_metadata(shard_uid)
        .into_iter()
        .filter(|delta| delta.block.height > flat_head.height)
        .map(|delta| {
            (delta.block.height, delta.block.hash, delta.block.prev_hash, delta.has_changes())
        })
        .collect();

    tracing::debug!(target: "memtrie", %shard_uid, num_deltas = sorted_deltas.len(), "catching-up deltas to inspect");
    let mut roots_by_block = HashMap::from([(flat_head.hash, base_state_root)]);
    let mut num_deltas = 0;
    let mut max_height = flat_head.height;
    for (height, hash, prev_hash, has_changes) in sorted_deltas {
        let old_state_root = match roots_by_block.get(&prev_hash).copied() {
            Some(root) => root,
            None => match maybe_get_state_root(store, prev_hash, shard_uid) {
                Some(root) if root == StateRoot::default() || memtries.get_root(&root).is_ok() => {
                    root
                }
                _ => {
                    tracing::debug!(
                        target: "memtrie",
                        %shard_uid,
                        %height,
                        ?hash,
                        ?prev_hash,
                        "skipping delta from fork whose base state root is not in memtries"
                    );
                    continue;
                }
            },
        };

        if !has_changes {
            roots_by_block.insert(hash, old_state_root);
            continue;
        }
        let Some(changes) = flat_store.get_delta(shard_uid, hash) else { continue };

        let new_root_after_apply =
            apply_delta_changes_to_memtries(memtries, old_state_root, height, changes)?;
        if let Some(expected_root) = maybe_get_state_root(store, hash, shard_uid) {
            assert_eq!(new_root_after_apply, expected_root);
        }
        roots_by_block.insert(hash, new_root_after_apply);
        num_deltas += 1;
        max_height = height;
        tracing::debug!(target: "memtrie", %shard_uid, %height, "applied memtrie changes for height");
    }

    Ok((max_height, num_deltas))
}

fn apply_deltas_to_memtries_impl(
    store: &Store,
    shard_uid: ShardUId,
    memtries: &mut MemTries,
    base_height: BlockHeight,
    skip_missing_base_root: bool,
) -> Result<(BlockHeight, usize), StorageError> {
    let flat_store = store.flat_store();

    tracing::debug!(target: "memtrie", %shard_uid, %base_height, "loading flat state deltas");
    // We load the deltas in order of height, so that we always have the previous state root
    // already loaded. Deltas without changes are skipped, as are deltas at or below the base
    // height (already incorporated into the base state).
    let sorted_deltas: BTreeSet<_> = flat_store
        .get_all_deltas_metadata(shard_uid)
        .into_iter()
        .filter(|delta| delta.has_changes() && delta.block.height > base_height)
        .map(|delta| (delta.block.height, delta.block.hash, delta.block.prev_hash))
        .collect();

    tracing::debug!(target: "memtrie", %shard_uid, num_deltas = sorted_deltas.len(), "deltas to apply");
    let mut num_deltas = 0;
    let mut max_height = base_height;
    for (height, hash, prev_hash) in sorted_deltas {
        let Some(changes) = flat_store.get_delta(shard_uid, hash) else { continue };

        let new_state_root = get_state_root(store, hash, shard_uid)?;
        let old_state_root = get_state_root(store, prev_hash, shard_uid)?;

        if skip_missing_base_root
            && old_state_root != StateRoot::default()
            && memtries.get_root(&old_state_root).is_err()
        {
            tracing::debug!(
                target: "memtrie",
                %shard_uid,
                %height,
                ?hash,
                ?old_state_root,
                "skipping delta from fork whose base state root is not in memtries"
            );
            continue;
        }

        let new_root_after_apply =
            apply_delta_changes_to_memtries(memtries, old_state_root, height, changes)?;
        assert_eq!(new_root_after_apply, new_state_root);
        num_deltas += 1;
        max_height = height;
        tracing::debug!(target: "memtrie", %shard_uid, %height, "applied memtrie changes for height");
    }

    Ok((max_height, num_deltas))
}

#[cfg(test)]
mod tests {
    use super::load_trie_from_flat_state_and_delta;
    use crate::adapter::{StoreAdapter, StoreUpdateAdapter};
    use crate::flat::test_utils::MockChain;
    use crate::flat::{BlockInfo, FlatStorageReadyStatus, FlatStorageStatus};
    use crate::test_utils::{
        TestTriesBuilder, create_test_store, simplify_changes, test_populate_flat_storage,
        test_populate_trie,
    };
    use crate::trie::mem::loading::{
        load_trie_from_flat_state, load_trie_from_flat_state_at_block,
    };
    use crate::trie::mem::lookup::memtrie_lookup;
    use crate::trie::mem::memtrie_update::TrackingMode;
    use crate::trie::mem::nibbles_utils::{all_two_nibble_nibbles, multi_hex_to_nibbles};
    use crate::trie::update::TrieUpdateResult;
    use crate::trie::{AccessOptions, AccessTracker};
    use crate::{DBCol, KeyLookupMode, NibbleSlice, ShardTries, Store, Trie, TrieUpdate};
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::{ShardUId, get_block_shard_uid};
    use near_primitives::state::FlatStateValue;
    use near_primitives::trie_key::TrieKey;
    use near_primitives::types::chunk_extra::ChunkExtra;
    use near_primitives::types::{StateChangeCause, StateRoot};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::thread::Builder;

    fn check_maybe_parallelize(keys: Vec<Vec<u8>>, parallelize: bool) {
        let (shard_tries, shard_layout) = TestTriesBuilder::new().with_flat_storage(true).build2();
        let shard_uid = shard_layout.shard_uids().next().unwrap();

        let changes = keys.iter().map(|key| (key.to_vec(), Some(key.to_vec()))).collect::<Vec<_>>();
        let changes = simplify_changes(&changes);
        test_populate_flat_storage(
            &shard_tries,
            shard_uid,
            &CryptoHash::default(),
            &CryptoHash::default(),
            &changes,
        );
        let state_root = test_populate_trie(&shard_tries, &Trie::EMPTY_ROOT, shard_uid, changes);

        eprintln!("Trie and flat storage populated");
        let in_memory_trie = load_trie_from_flat_state(
            &shard_tries.store().store(),
            shard_uid,
            state_root,
            123,
            parallelize,
        )
        .unwrap();
        eprintln!("In memory trie loaded");

        if keys.is_empty() {
            assert_eq!(in_memory_trie.num_roots(), 0);
            return;
        }

        let trie_update = TrieUpdate::new(shard_tries.get_trie_with_block_hash_for_shard(
            shard_uid,
            state_root,
            &CryptoHash::default(),
            false,
        ));

        #[derive(Debug, Default)]
        struct Tracker(std::cell::Cell<u64>);
        impl AccessTracker for Tracker {
            fn track_mem_lookup(&self, _: &CryptoHash) -> Option<std::sync::Arc<[u8]>> {
                None
            }

            fn track_disk_lookup(&self, _: CryptoHash, _: std::sync::Arc<[u8]>) {
                self.0.set(self.0.get() + 1);
            }
        }
        let trie = trie_update.trie();
        let root = in_memory_trie.get_root(&state_root).unwrap();
        let opts = AccessOptions::DEFAULT;
        // Check access to each key to make sure the in-memory trie is consistent with
        // real trie. Check non-existent keys too.
        for key in keys.iter().chain([b"not in trie".to_vec()].iter()) {
            let mut nodes_accessed = Vec::new();
            let actual_value_ref = memtrie_lookup(root, key, Some(&mut nodes_accessed))
                .map(|v| v.to_optimized_value_ref());
            let expected_value_ref =
                trie.get_optimized_ref(key, KeyLookupMode::MemOrFlatOrTrie, opts).unwrap();
            assert_eq!(actual_value_ref, expected_value_ref, "{:?}", NibbleSlice::new(key));

            // Do another access with the trie to see how many nodes we're supposed to
            // have accessed.
            let trk = Tracker::default();
            let track_opts = AccessOptions { trie_access_tracker: &trk, ..AccessOptions::DEFAULT };
            let temp_trie = shard_tries.get_trie_for_shard(shard_uid, state_root);
            temp_trie.get_optimized_ref(key, KeyLookupMode::MemOrTrie, track_opts).unwrap();
            assert_eq!(
                trk.0.get(),
                nodes_accessed.len() as u64,
                "Number of accessed nodes does not equal number of trie nodes along the way"
            );

            // Check that the accessed nodes are consistent with those from disk.
            for node_view in nodes_accessed {
                let node_hash = node_view.node_hash();
                let serialized_node =
                    borsh::to_vec(&node_view.to_raw_trie_node_with_size()).unwrap();
                let expected_serialized_node =
                    trie.internal_retrieve_trie_node(&node_hash, false, opts).unwrap();
                assert_eq!(&*expected_serialized_node, &serialized_node);
            }
        }
    }

    fn check_random(max_key_len: usize, max_keys_count: usize, test_count: usize) {
        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..test_count {
            let key_cnt = rng.gen_range(1..=max_keys_count);
            let mut keys = Vec::new();
            for _ in 0..key_cnt {
                let mut key = Vec::new();
                let key_len = rng.gen_range(0..=max_key_len);
                for _ in 0..key_len {
                    let byte: u8 = rng.r#gen();
                    key.push(byte);
                }
                keys.push(key);
            }
            check(keys);
        }
    }

    fn check(keys: Vec<Vec<u8>>) {
        check_maybe_parallelize(keys.clone(), false);
        check_maybe_parallelize(keys, true);
    }

    #[test]
    fn test_memtrie_empty() {
        check(vec![]);
    }

    #[test]
    fn test_memtrie_root_is_leaf() {
        check(multi_hex_to_nibbles("_"));
        check(multi_hex_to_nibbles("00"));
        check(multi_hex_to_nibbles("01"));
        check(multi_hex_to_nibbles("ff"));
        check(multi_hex_to_nibbles("0123456789abcdef"));
    }

    #[test]
    fn test_memtrie_root_is_extension() {
        check(multi_hex_to_nibbles("1234 13 14"));
        check(multi_hex_to_nibbles("12345678 1234abcd"));
    }

    #[test]
    fn test_memtrie_root_is_branch() {
        check(multi_hex_to_nibbles("11 22"));
        check(multi_hex_to_nibbles("12345678 22345678 32345678"));
        check(multi_hex_to_nibbles("11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff"));
    }

    #[test]
    fn test_memtrie_root_is_branch_with_value() {
        check(multi_hex_to_nibbles("_ 11"));
    }

    #[test]
    fn test_memtrie_prefix_patterns() {
        check(multi_hex_to_nibbles("10 21 2210 2221 222210 222221 22222210 22222221"));
        check(multi_hex_to_nibbles("11111112 11111120 111112 111120 1112 1120 12 20"));
        check(multi_hex_to_nibbles("11 1111 111111 11111111 1111111111 111111111111"));
        check(multi_hex_to_nibbles("_ 11 1111 111111 11111111 1111111111 111111111111"));
    }

    #[test]
    fn test_full_16ary_trees() {
        check(all_two_nibble_nibbles())
    }

    #[test]
    fn test_memtrie_rand_small() {
        check_random(3, 20, 10);
    }

    #[test]
    fn test_memtrie_rand_many_keys() {
        check_random(5, 1000, 10);
    }

    #[test]
    fn test_memtrie_rand_long_keys() {
        check_random(20, 100, 10);
    }

    #[test]
    fn test_memtrie_rand_long_long_keys() {
        check_random(1000, 1000, 1);
    }

    #[test]
    fn slow_test_memtrie_rand_large_data() {
        check_random(32, 100000, 1);
    }

    #[test]
    fn test_memtrie_load_with_delta() {
        let test_key = TrieKey::ContractData {
            account_id: "test_account".parse().unwrap(),
            key: b"test_key".to_vec(),
        };
        let test_val0 = b"test_val0".to_vec();
        let test_val1 = b"test_val1".to_vec();
        let test_val2 = b"test_val2".to_vec();
        let test_val3 = b"test_val3".to_vec();
        let test_val4 = b"test_val4".to_vec();

        // A chain with two forks.
        // 0 |-> 1 -> 3
        //   --> 2 -> 4
        let chain = MockChain::chain_with_two_forks(5);
        let store = create_test_store();
        let shard_tries = TestTriesBuilder::new().with_store(store.clone()).build();
        let shard_uid = ShardUId { version: 1, shard_id: 1 };

        // Populate the initial flat storage state at block 0.
        let mut store_update = shard_tries.store().flat_store().store_update();
        store_update.set_flat_storage_status(
            shard_uid,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: chain.get_block(0) }),
        );
        store_update.set(shard_uid, test_key.to_vec(), Some(FlatStateValue::inlined(&test_val0)));
        store_update.commit();

        // Populate the initial trie at block 0 too.
        let state_root_0 = test_populate_trie(
            &shard_tries,
            &Trie::EMPTY_ROOT,
            shard_uid,
            vec![(test_key.to_vec(), Some(test_val0.clone()))],
        );
        write_chunk_extra(&store, chain.get_block(0).hash, shard_uid, state_root_0);

        // Apply four changes to the trie, and for each, a flat storage delta.
        let state_root_1 = apply_trie_changes(
            &shard_tries,
            shard_uid,
            state_root_0,
            chain.get_block(1),
            vec![(test_key.clone(), test_val1.clone())],
        );
        write_chunk_extra(&store, chain.get_block(1).hash, shard_uid, state_root_1);

        let state_root_2 = apply_trie_changes(
            &shard_tries,
            shard_uid,
            state_root_0,
            chain.get_block(2),
            vec![(test_key.clone(), test_val2.clone())],
        );
        write_chunk_extra(&store, chain.get_block(2).hash, shard_uid, state_root_2);

        let state_root_3 = apply_trie_changes(
            &shard_tries,
            shard_uid,
            state_root_1,
            chain.get_block(3),
            vec![(test_key.clone(), test_val3.clone())],
        );
        write_chunk_extra(&store, chain.get_block(3).hash, shard_uid, state_root_3);

        let state_root_4 = apply_trie_changes(
            &shard_tries,
            shard_uid,
            state_root_2,
            chain.get_block(4),
            vec![(test_key.clone(), test_val4.clone())],
        );
        write_chunk_extra(&store, chain.get_block(4).hash, shard_uid, state_root_4);

        // Load into memory. It should load the base flat state (block 0), plus all
        // four deltas. We'll check against the state roots at each block; they should
        // all exist in the loaded memtrie.
        let (memtries, max_height, num_deltas) =
            load_trie_from_flat_state_and_delta(&store, shard_uid, None, true).unwrap();
        assert_eq!(max_height, 4);
        assert_eq!(num_deltas, 4);

        assert_eq!(
            memtrie_lookup(memtries.get_root(&state_root_0).unwrap(), &test_key.to_vec(), None)
                .map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(&test_val0))
        );
        assert_eq!(
            memtrie_lookup(memtries.get_root(&state_root_1).unwrap(), &test_key.to_vec(), None)
                .map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(&test_val1))
        );
        assert_eq!(
            memtrie_lookup(memtries.get_root(&state_root_2).unwrap(), &test_key.to_vec(), None)
                .map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(&test_val2))
        );
        assert_eq!(
            memtrie_lookup(memtries.get_root(&state_root_3).unwrap(), &test_key.to_vec(), None)
                .map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(&test_val3))
        );
        assert_eq!(
            memtrie_lookup(memtries.get_root(&state_root_4).unwrap(), &test_key.to_vec(), None)
                .map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(&test_val4))
        );
    }

    /// Makes the given changes to both the trie and flat storage.
    fn apply_trie_changes(
        tries: &ShardTries,
        shard_uid: ShardUId,
        old_state_root: StateRoot,
        block: BlockInfo,
        changes: Vec<(TrieKey, Vec<u8>)>,
    ) -> StateRoot {
        let mut trie_update = tries.new_trie_update(shard_uid, old_state_root);
        for (key, value) in changes {
            trie_update.set(key, value);
        }
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        let TrieUpdateResult { trie_changes, state_changes, .. } = trie_update.finalize().unwrap();
        let mut store_update = tries.store_update();
        tries.apply_insertions(&trie_changes, shard_uid, &mut store_update);
        store_update.store_update().merge(
            tries
                .get_flat_storage_manager()
                .save_flat_state_changes(
                    block.hash,
                    block.prev_hash,
                    block.height,
                    shard_uid,
                    &state_changes,
                )
                .unwrap()
                .into(),
        );
        store_update.commit();

        trie_changes.new_root
    }

    /// The longest key there is: a `ContractData` column byte, a 64 byte account, the
    /// separator and a 2048 byte storage key. 2114 bytes is 4228 nibbles of depth.
    const MAX_TRIE_KEY_LEN: usize = 1 + 64 + 1 + 2048;

    /// One sibling per nibble of an all-zero key, each diverging exactly there, which
    /// puts the key under a chain of `2 * key_len` branch nodes.
    fn long_path_changes(key_len: usize) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let deep_key = vec![0u8; key_len];
        let mut keys = vec![deep_key.clone()];
        for nibble in 0..2 * key_len {
            let mut sibling = deep_key[..nibble / 2].to_vec();
            sibling.push(if nibble.is_multiple_of(2) { 0x10 } else { 0x01 });
            keys.push(sibling);
        }
        keys.into_iter().map(|key| (key, Some(b"v".to_vec()))).collect()
    }

    /// The parallel loader plans from State and loads subtrees from FlatState, so the
    /// path has to go into both.
    fn populate_long_path(shard_tries: &ShardTries, shard_uid: ShardUId) -> StateRoot {
        let changes = long_path_changes(MAX_TRIE_KEY_LEN);
        test_populate_flat_storage(
            shard_tries,
            shard_uid,
            &CryptoHash::default(),
            &CryptoHash::default(),
            &changes,
        );
        // Under `cfg(test)` `Trie::update` runs a recursive `memory_usage_verify` that
        // would itself blow the stack here. Recording reads skips it; a node never runs it.
        let trie = shard_tries
            .get_trie_for_shard(shard_uid, Trie::EMPTY_ROOT)
            .recording_reads_new_recorder();
        let trie_changes = trie.update(changes.into_iter(), AccessOptions::DEFAULT).unwrap();
        let mut store_update = shard_tries.store_update();
        let state_root = shard_tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        state_root
    }

    /// Loads and frees a trie whose path is as deep as a key can make it, on the stacks the
    /// code gets in production: a default 2 MiB thread for the single-threaded loader and
    /// `delete_root`, 8 MiB rayon workers for the parallel loader.
    #[test]
    fn test_memtrie_load_longest_path() {
        let (shard_tries, shard_layout) = TestTriesBuilder::new().with_flat_storage(true).build2();
        let shard_uid = shard_layout.shard_uids().next().unwrap();
        let state_root = populate_long_path(&shard_tries, shard_uid);

        let tries = shard_tries.clone();
        Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                let mut memtries = load_trie_from_flat_state(
                    &tries.store().store(),
                    shard_uid,
                    state_root,
                    123,
                    false,
                )
                .unwrap();
                memtries.delete_root(&state_root);
            })
            .unwrap()
            .join()
            .unwrap();

        // neard gives the global rayon pool 8 MiB stacks.
        let pool = rayon::ThreadPoolBuilder::new().stack_size(8 << 20).build().unwrap();
        pool.install(|| {
            load_trie_from_flat_state(
                &shard_tries.store().store(),
                shard_uid,
                state_root,
                123,
                true,
            )
            .unwrap();
        });
    }

    /// Updates the deepest key, which rewrites every node on the longest path, on the default
    /// 2 MiB stack that chunk application threads get. Finalizing an update recurses once per
    /// rewritten node.
    #[test]
    fn test_memtrie_update_longest_path() {
        let (shard_tries, shard_layout) = TestTriesBuilder::new().with_flat_storage(true).build2();
        let shard_uid = shard_layout.shard_uids().next().unwrap();
        let state_root = populate_long_path(&shard_tries, shard_uid);

        Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                let mut memtries = load_trie_from_flat_state(
                    &shard_tries.store().store(),
                    shard_uid,
                    state_root,
                    123,
                    false,
                )
                .unwrap();
                let mut update = memtries.update(state_root, TrackingMode::Refcounts).unwrap();
                update.insert(&vec![0u8; MAX_TRIE_KEY_LEN], b"w".to_vec()).unwrap();
                let trie_changes = update.to_trie_changes();
                let memtrie_changes = trie_changes.memtrie_changes.as_ref().unwrap();
                // One branch per nibble of the key, plus its leaf.
                assert_eq!(memtrie_changes.node_ids_with_hashes.len(), 2 * MAX_TRIE_KEY_LEN + 1);
                let new_root = memtries.apply_memtrie_changes(124, memtrie_changes);
                assert_eq!(new_root, trie_changes.new_root);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn test_load_trie_from_flat_state_at_block_without_chunk_extra() {
        let key_a =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"a".to_vec() };
        let key_b =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"b".to_vec() };
        let key_c =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"c".to_vec() };
        let key_d =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"d".to_vec() };

        // 0 |-> 1 -> 3
        //   --> 2 -> 4
        let chain = MockChain::chain_with_two_forks(5);
        let store = create_test_store();
        let shard_tries = TestTriesBuilder::new().with_store(store.clone()).build();
        let shard_uid = ShardUId { version: 1, shard_id: 1 };

        // Populate flat state at block 0 without writing any ChunkExtra rows.
        let mut store_update = shard_tries.store().flat_store().store_update();
        store_update.set_flat_storage_status(
            shard_uid,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: chain.get_block(0) }),
        );
        store_update.set(shard_uid, key_a.to_vec(), Some(FlatStateValue::inlined(b"a0")));
        store_update.set(shard_uid, key_b.to_vec(), Some(FlatStateValue::inlined(b"b0")));
        store_update.commit();

        let state_root_0 = test_populate_trie(
            &shard_tries,
            &Trie::EMPTY_ROOT,
            shard_uid,
            vec![(key_a.to_vec(), Some(b"a0".to_vec())), (key_b.to_vec(), Some(b"b0".to_vec()))],
        );

        let apply_opt = |old_root: StateRoot,
                         block: BlockInfo,
                         changes: Vec<(TrieKey, Option<Vec<u8>>)>|
         -> StateRoot {
            let mut trie_update = shard_tries.new_trie_update(shard_uid, old_root);
            for (k, v) in changes {
                match v {
                    Some(v) => trie_update.set(k, v),
                    None => trie_update.remove(k),
                }
            }
            trie_update
                .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
            let TrieUpdateResult { trie_changes, state_changes, .. } =
                trie_update.finalize().unwrap();
            let mut su = shard_tries.store_update();
            shard_tries.apply_insertions(&trie_changes, shard_uid, &mut su);
            su.store_update().merge(
                shard_tries
                    .get_flat_storage_manager()
                    .save_flat_state_changes(
                        block.hash,
                        block.prev_hash,
                        block.height,
                        shard_uid,
                        &state_changes,
                    )
                    .unwrap()
                    .into(),
            );
            su.commit();
            trie_changes.new_root
        };

        // Block 1 (canonical branch): update a, delete b, insert c.
        let state_root_1 = apply_opt(
            state_root_0,
            chain.get_block(1),
            vec![
                (key_a.clone(), Some(b"a1".to_vec())),
                (key_b.clone(), None),
                (key_c.clone(), Some(b"c1".to_vec())),
            ],
        );
        // Block 2 (competing fork): must be ignored when reconstructing block 3.
        let _state_root_2 = apply_opt(
            state_root_0,
            chain.get_block(2),
            vec![(key_a.clone(), Some(b"a_fork".to_vec()))],
        );
        // Block 3 (canonical branch on top of block 1): update a, insert d.
        let state_root_3 = apply_opt(
            state_root_1,
            chain.get_block(3),
            vec![(key_a.clone(), Some(b"a3".to_vec())), (key_d.clone(), Some(b"d3".to_vec()))],
        );

        let memtries_0 = load_trie_from_flat_state_at_block(
            &store,
            shard_uid,
            chain.get_block(0).hash,
            state_root_0,
            0,
        )
        .unwrap();
        let root_0 = memtries_0.get_root(&state_root_0).unwrap();
        assert_eq!(
            memtrie_lookup(root_0, &key_a.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"a0"))
        );
        assert_eq!(
            memtrie_lookup(root_0, &key_b.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"b0"))
        );

        let memtries_3 = load_trie_from_flat_state_at_block(
            &store,
            shard_uid,
            chain.get_block(3).hash,
            state_root_3,
            3,
        )
        .unwrap();
        let root_3 = memtries_3.get_root(&state_root_3).unwrap();
        assert_eq!(
            memtrie_lookup(root_3, &key_a.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"a3"))
        );
        assert!(memtrie_lookup(root_3, &key_b.to_vec(), None).is_none());
        assert_eq!(
            memtrie_lookup(root_3, &key_c.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"c1"))
        );
        assert_eq!(
            memtrie_lookup(root_3, &key_d.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"d3"))
        );
    }

    #[test]
    fn test_load_trie_from_flat_state_at_block_errors_on_mismatch_and_cycle() {
        use crate::flat::{FlatStateChanges, FlatStateDelta, FlatStateDeltaMetadata};
        use near_primitives::errors::StorageError;

        let store = create_test_store();
        let shard_uid = ShardUId { version: 1, shard_id: 1 };
        let chain = MockChain::linear_chain(3);
        let key_a =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"a".to_vec() };

        let mut store_update = store.flat_store().store_update();
        store_update.set_flat_storage_status(
            shard_uid,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: chain.get_block(0) }),
        );
        store_update.set(shard_uid, key_a.to_vec(), Some(FlatStateValue::inlined(b"a0")));
        store_update.commit();

        // Root mismatch on the flat_head fast path returns Err instead of panicking.
        let wrong_root = CryptoHash::hash_bytes(b"wrong");
        let res = load_trie_from_flat_state_at_block(
            &store,
            shard_uid,
            chain.get_block(0).hash,
            wrong_root,
            0,
        );
        let err = res.err().expect("expected error");
        assert!(
            matches!(err, StorageError::StorageInconsistentState(_)),
            "unexpected error: {err:?}"
        );

        // Cycle in FlatStateDeltaMetadata above flat_head returns Err instead of looping forever.
        let h1 = CryptoHash::hash_bytes(b"cycle1");
        let h2 = CryptoHash::hash_bytes(b"cycle2");
        let mut store_update = store.flat_store().store_update();
        store_update.set_delta(
            shard_uid,
            &FlatStateDelta {
                metadata: FlatStateDeltaMetadata {
                    block: BlockInfo { hash: h1, height: 10, prev_hash: h2 },
                    prev_block_with_changes: None,
                },
                changes: FlatStateChanges::default(),
            },
        );
        store_update.set_delta(
            shard_uid,
            &FlatStateDelta {
                metadata: FlatStateDeltaMetadata {
                    block: BlockInfo { hash: h2, height: 10, prev_hash: h1 },
                    prev_block_with_changes: None,
                },
                changes: FlatStateChanges::default(),
            },
        );
        store_update.commit();

        let res = load_trie_from_flat_state_at_block(&store, shard_uid, h1, wrong_root, 10);
        let err = res.err().expect("expected error");
        assert!(
            matches!(err, StorageError::StorageInconsistentState(ref msg) if msg.contains("non-decreasing height")),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn test_load_trie_from_flat_state_and_delta_catching_up_without_chunk_extra() {
        use crate::flat::{FlatStateDelta, FlatStateDeltaMetadata, FlatStorageReshardingStatus};

        let key_a =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"a".to_vec() };
        let key_b =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"b".to_vec() };
        let key_c =
            TrieKey::ContractData { account_id: "alice".parse().unwrap(), key: b"c".to_vec() };

        // 0 -> 1 -> 2 (no changes) -> 3; plus unreachable fork 9 -> 4.
        let chain = MockChain::linear_chain(5);
        let store = create_test_store();
        let shard_tries = TestTriesBuilder::new().with_store(store.clone()).build();
        let shard_uid = ShardUId { version: 3, shard_id: 1 };

        // Populate flat state at block 0 in CatchingUp status without any ChunkExtra rows.
        let mut store_update = shard_tries.store().flat_store().store_update();
        store_update.set_flat_storage_status(
            shard_uid,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(
                chain.get_block(0),
            )),
        );
        store_update.set(shard_uid, key_a.to_vec(), Some(FlatStateValue::inlined(b"a0")));
        store_update.set(shard_uid, key_b.to_vec(), Some(FlatStateValue::inlined(b"b0")));
        store_update.commit();

        let state_root_0 = test_populate_trie(
            &shard_tries,
            &Trie::EMPTY_ROOT,
            shard_uid,
            vec![(key_a.to_vec(), Some(b"a0".to_vec())), (key_b.to_vec(), Some(b"b0".to_vec()))],
        );

        let apply_delta = |old_root: StateRoot,
                           block: BlockInfo,
                           changes: Vec<(TrieKey, Option<Vec<u8>>)>|
         -> StateRoot {
            let mut trie_update = shard_tries.new_trie_update(shard_uid, old_root);
            for (k, v) in changes {
                match v {
                    Some(v) => trie_update.set(k, v),
                    None => trie_update.remove(k),
                }
            }
            trie_update
                .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
            let TrieUpdateResult { trie_changes, state_changes, .. } =
                trie_update.finalize().unwrap();
            let mut su = shard_tries.store_update();
            shard_tries.apply_insertions(&trie_changes, shard_uid, &mut su);
            let mut flat_su = shard_tries.store().flat_store().store_update();
            flat_su.set_delta(
                shard_uid,
                &FlatStateDelta {
                    metadata: FlatStateDeltaMetadata { block, prev_block_with_changes: None },
                    changes: crate::flat::FlatStateChanges::from_state_changes(&state_changes),
                },
            );
            su.store_update().merge(flat_su.into());
            su.commit();
            trie_changes.new_root
        };

        let state_root_1 = apply_delta(
            state_root_0,
            chain.get_block(1),
            vec![(key_a.clone(), Some(b"a1".to_vec())), (key_b.clone(), None)],
        );

        // Block 2 has no flat state changes, propagating block 1's state root to block 3.
        let mut flat_su = store.flat_store().store_update();
        flat_su.set_delta(
            shard_uid,
            &FlatStateDelta {
                metadata: FlatStateDeltaMetadata {
                    block: chain.get_block(2),
                    prev_block_with_changes: Some(crate::flat::delta::BlockWithChangesInfo {
                        hash: chain.get_block(1).hash,
                        height: 1,
                    }),
                },
                changes: crate::flat::FlatStateChanges::default(),
            },
        );
        // Unreachable fork branching from a missing pre-flat-head ancestor must be skipped.
        flat_su.set_delta(
            shard_uid,
            &FlatStateDelta {
                metadata: FlatStateDeltaMetadata {
                    block: BlockInfo {
                        hash: CryptoHash::hash_bytes(&[99]),
                        height: 4,
                        prev_hash: CryptoHash::hash_bytes(&[98]),
                    },
                    prev_block_with_changes: None,
                },
                changes: crate::flat::FlatStateChanges::from([(
                    key_c.to_vec(),
                    Some(FlatStateValue::inlined(b"unreachable")),
                )]),
            },
        );
        flat_su.commit();

        let state_root_3 = apply_delta(
            state_root_1,
            chain.get_block(3),
            vec![(key_c.clone(), Some(b"c3".to_vec()))],
        );

        let (memtries, max_height, num_deltas) =
            load_trie_from_flat_state_and_delta(&store, shard_uid, None, true).unwrap();
        assert_eq!(max_height, 3);
        assert_eq!(num_deltas, 2);

        let root_0 = memtries.get_root(&state_root_0).unwrap();
        assert_eq!(
            memtrie_lookup(root_0, &key_a.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"a0"))
        );
        let root_3 = memtries.get_root(&state_root_3).unwrap();
        assert_eq!(
            memtrie_lookup(root_3, &key_a.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"a1"))
        );
        assert!(memtrie_lookup(root_3, &key_b.to_vec(), None).is_none());
        assert_eq!(
            memtrie_lookup(root_3, &key_c.to_vec(), None).map(|v| v.to_flat_value()),
            Some(FlatStateValue::inlined(b"c3"))
        );
    }

    /// Writes the state root into chunk extra for the given block and shard,
    /// because the loading code needs it to look up the state roots.
    fn write_chunk_extra(
        store: &Store,
        block_hash: CryptoHash,
        shard_uid: ShardUId,
        state_root: StateRoot,
    ) {
        let chunk_extra = ChunkExtra::new_with_only_state_root(&state_root);
        let mut store_update = store.store_update();
        store_update.set_ser(
            DBCol::ChunkExtra,
            &get_block_shard_uid(&block_hash, &shard_uid),
            &chunk_extra,
        );
        store_update.commit();
    }
}
