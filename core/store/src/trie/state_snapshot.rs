use super::Trie;
use super::TrieCachingStorage;
use crate::ShardTries;
use crate::adapter::trie_store::TrieStoreAdapter;
use crate::flat::{FlatStorageManager, FlatStorageStatus};
use crate::{DBCol, Store, metrics};
use near_primitives::block::Block;
use near_primitives::errors::StorageError;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardUId;
use near_primitives::state::PartialState;
use near_primitives::state_part::StatePartId;
use near_primitives::types::ShardIndex;
use near_primitives::types::StateRoot;
use parking_lot::Mutex;
use std::error::Error;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(feature = "rocksdb")]
mod disk;

#[derive(Debug, PartialEq, Eq)]
pub enum SnapshotError {
    // The requested hash and the snapshot hash don't match.
    IncorrectSnapshotRequested(CryptoHash, CryptoHash),
    // Snapshot doesn't exist at all.
    SnapshotNotFound(CryptoHash),
    // Lock for snapshot acquired by another process.
    // Most likely the StateSnapshotActor is creating a snapshot or doing compaction.
    LockWouldBlock,
    // Error while reading from the snapshot.
    Storage(StorageError),
    // Any other unexpected error
    Other(String),
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SnapshotError::IncorrectSnapshotRequested(requested, available) => write!(
                f,
                "Wrong snapshot hash. Requested: {:?}, Available: {:?}",
                requested, available
            ),
            SnapshotError::SnapshotNotFound(hash) => {
                write!(f, "No state snapshot available. Requested: {:?}", hash)
            }
            SnapshotError::LockWouldBlock => {
                write!(f, "Accessing state snapshot would block. Retry in a few seconds.")
            }
            SnapshotError::Storage(err) => write!(f, "{}", err),
            SnapshotError::Other(err_msg) => write!(f, "{}", err_msg),
        }
    }
}

impl Error for SnapshotError {}

impl From<SnapshotError> for StorageError {
    fn from(err: SnapshotError) -> Self {
        match err {
            SnapshotError::Storage(err) => err,
            err => StorageError::StorageInconsistentState(err.to_string()),
        }
    }
}

/// Snapshot of the state at the epoch boundary.
pub struct StateSnapshot {
    /// The block the snapshot was taken at. Without spice the snapshot holds the state
    /// including the changes of the block *after* this one; under spice it holds the state
    /// this block's own chunks left behind.
    snapshot_hash: CryptoHash,
    /// Read-only store.
    store: TrieStoreAdapter,
    /// Access to flat storage in that store.
    flat_storage_manager: FlatStorageManager,
    /// Shards which were successfully included in the snapshot.
    included_shard_uids: Vec<ShardUId>,
}

impl StateSnapshot {
    /// Creates an object and also creates flat storage for the given shards.
    pub fn new(
        store: TrieStoreAdapter,
        snapshot_hash: CryptoHash,
        flat_storage_manager: FlatStorageManager,
        shard_indexes_and_uids: &[(ShardIndex, ShardUId)],
        block: Option<&Block>,
    ) -> Self {
        tracing::debug!(target: "state_snapshot", ?shard_indexes_and_uids, ?snapshot_hash, "new state snapshot");
        let mut included_shard_uids = vec![];
        for &(shard_index, shard_uid) in shard_indexes_and_uids {
            if let Err(err) = flat_storage_manager.mark_ready_and_create_flat_storage(shard_uid) {
                tracing::warn!(target: "state_snapshot", ?err, ?shard_uid, "failed to create a flat storage for snapshot shard");
                continue;
            }
            if let Some(block) = block {
                let flat_storage =
                    flat_storage_manager.get_flat_storage_for_shard(shard_uid).unwrap();
                let current_flat_head = flat_storage.get_head_hash();
                tracing::debug!(target: "state_snapshot", ?shard_uid, ?current_flat_head, block_hash = ?block.header().hash(), block_height = block.header().height(), "moving flat storage head of the snapshot");
                let _timer = metrics::MOVE_STATE_SNAPSHOT_FLAT_HEAD_ELAPSED
                    .with_label_values(&[&shard_uid.shard_id.to_string()])
                    .start_timer();
                // Spice serves the state after the sync block's chunks, so the head is that block.
                // Otherwise the snapshot needs to sit at a height that lets it replay the shard's
                // last chunk.
                let desired_flat_head = if block.is_spice_block() {
                    Some(*block.hash())
                } else {
                    block.chunks().get(shard_index).map(|chunk| *chunk.prev_block_hash())
                };
                if let Some(desired_flat_head) = desired_flat_head {
                    match flat_storage.update_flat_head(&desired_flat_head) {
                        Ok(_) => {
                            tracing::debug!(target: "state_snapshot", ?shard_uid, ?current_flat_head, ?desired_flat_head, "successfully moved flat storage head of the snapshot");
                            included_shard_uids.push(shard_uid);
                        }
                        Err(err) => {
                            tracing::error!(target: "state_snapshot", ?shard_uid, ?err, ?current_flat_head, ?desired_flat_head, "failed to move flat storage head of the snapshot");
                        }
                    }
                } else {
                    tracing::error!(target: "state_snapshot", ?shard_uid, current_flat_head = ?flat_storage.get_head_hash(), ?snapshot_hash, "failed to move flat storage head of the snapshot, no chunk");
                }
            }
        }
        Self { snapshot_hash, store, flat_storage_manager, included_shard_uids }
    }

    pub fn get_included_shard_uids(&self) -> Vec<ShardUId> {
        self.included_shard_uids.clone()
    }

    /// Returns status of a shard of a flat storage in the state snapshot.
    pub fn get_flat_storage_status(&self, shard_uid: ShardUId) -> FlatStorageStatus {
        self.flat_storage_manager.get_flat_storage_status(shard_uid)
    }
}

/// Holds the state snapshot of a test node, whose stores are in memory. All clones share one
/// snapshot, which is empty until the node takes one. The test framework keeps a clone and gives
/// it to the node when it restarts, and the node reopens its snapshot from it.
#[derive(Clone, Default)]
pub struct InMemoryStateSnapshotHandle(Arc<Mutex<Option<Store>>>);

impl InMemoryStateSnapshotHandle {
    #[cfg(feature = "rocksdb")]
    fn get(&self) -> Option<Store> {
        self.0.lock().clone()
    }

    fn set(&self, store: Option<Store>) {
        *self.0.lock() = store;
    }
}

impl std::fmt::Debug for InMemoryStateSnapshotHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryStateSnapshotHandle")
            .field("is_set", &self.0.lock().is_some())
            .finish()
    }
}

/// Information needed to make a state snapshot.
#[derive(Debug)]
pub enum StateSnapshotConfig {
    Disabled,
    Enabled {
        state_snapshots_dir: PathBuf,
        /// Only epoch heights that are multiples of this value produce a snapshot.
        snapshot_every_n_epochs: u64,
    },
    /// For test nodes: keeps the snapshot in `handle`, not on disk.
    InMemory {
        handle: InMemoryStateSnapshotHandle,
        /// Only epoch heights that are multiples of this value produce a snapshot.
        snapshot_every_n_epochs: u64,
    },
}

impl StateSnapshotConfig {
    const STATE_SNAPSHOT_DIR: &str = "state_snapshot";

    pub fn enabled(hot_store_path: impl AsRef<Path>) -> Self {
        Self::enabled_with_cadence(hot_store_path, 1)
    }

    pub fn enabled_with_cadence(
        hot_store_path: impl AsRef<Path>,
        snapshot_every_n_epochs: u64,
    ) -> Self {
        // Assumptions:
        // * RocksDB checkpoints are taken instantly and for free, because the filesystem supports hard links.
        // * The best place for checkpoints is within the `hot_store_path`, because that directory is often a separate disk.
        Self::Enabled {
            state_snapshots_dir: hot_store_path.as_ref().join(Self::STATE_SNAPSHOT_DIR),
            snapshot_every_n_epochs,
        }
    }

    pub fn in_memory(handle: InMemoryStateSnapshotHandle, snapshot_every_n_epochs: u64) -> Self {
        Self::InMemory { handle, snapshot_every_n_epochs }
    }

    /// The directory of the snapshots on disk. `None` if they are disabled or kept in memory.
    pub fn state_snapshots_dir(&self) -> Option<&Path> {
        match self {
            StateSnapshotConfig::Disabled | StateSnapshotConfig::InMemory { .. } => None,
            StateSnapshotConfig::Enabled { state_snapshots_dir, .. } => Some(state_snapshots_dir),
        }
    }

    /// Configured snapshot cadence in epochs. Defaults to `1`.
    pub fn snapshot_cadence(&self) -> u64 {
        if let StateSnapshotConfig::Enabled { snapshot_every_n_epochs, .. }
        | StateSnapshotConfig::InMemory { snapshot_every_n_epochs, .. } = self
        {
            return *snapshot_every_n_epochs;
        }
        1
    }
}

pub const STATE_SNAPSHOT_COLUMNS: &[DBCol] = &[
    // Keep DbVersion and BlockMisc, otherwise you'll not be able to open the state snapshot as a Store.
    DBCol::DbVersion,
    DBCol::BlockMisc,
    // Flat storage columns.
    DBCol::FlatState,
    DBCol::FlatStateChanges,
    DBCol::FlatStateDeltaMetadata,
    DBCol::FlatStorageStatus,
];

impl ShardTries {
    pub fn get_trie_nodes_for_part_from_snapshot(
        &self,
        shard_uid: ShardUId,
        state_root: &StateRoot,
        block_hash: &CryptoHash,
        part_id: StatePartId,
        state_trie: Trie,
    ) -> Result<PartialState, SnapshotError> {
        let guard = self.state_snapshot().try_read().ok_or(SnapshotError::LockWouldBlock)?;
        let data = guard.as_ref().ok_or(SnapshotError::SnapshotNotFound(*block_hash))?;
        if &data.snapshot_hash != block_hash {
            return Err(SnapshotError::IncorrectSnapshotRequested(*block_hash, data.snapshot_hash));
        };
        let cache = self
            .get_trie_cache_for(shard_uid, true)
            .expect("trie cache should be enabled for view calls");
        let storage =
            Arc::new(TrieCachingStorage::new(data.store.clone(), cache, shard_uid, true, None));
        let flat_storage_chunk_view = data.flat_storage_manager.chunk_view(shard_uid, *block_hash);

        let snapshot_trie = Trie::new(storage, *state_root, flat_storage_chunk_view);
        snapshot_trie
            .get_trie_nodes_for_part_with_flat_storage(part_id, &state_trie)
            .map_err(SnapshotError::Storage)
    }

    /// The block the current snapshot sits at and the shards it covers, if one exists. Also
    /// `None` while the snapshot lock is held, as it is while a snapshot is being created.
    ///
    /// Read back rather than remembered, so a node that restarts between taking a snapshot and
    /// announcing it can still work out what it holds.
    pub fn state_snapshot_hash_and_shards(&self) -> Option<(CryptoHash, Vec<ShardUId>)> {
        let guard = self.state_snapshot().try_read()?;
        let snapshot = guard.as_ref()?;
        Some((snapshot.snapshot_hash, snapshot.get_included_shard_uids()))
    }

    /// Deletes all snapshots and unset the STATE_SNAPSHOT_KEY.
    pub fn delete_state_snapshot(&self) {
        let _span =
            tracing::info_span!(target: "state_snapshot", "delete_state_snapshot").entered();
        let _timer = metrics::DELETE_STATE_SNAPSHOT_ELAPSED.start_timer();

        // Checking if state snapshots are enabled is already done on actor level, hence the warning
        let state_snapshots_dir = match self.state_snapshot_config() {
            StateSnapshotConfig::Disabled => {
                tracing::warn!(target: "state_snapshot", "state snapshots are disabled");
                return;
            }
            StateSnapshotConfig::Enabled { state_snapshots_dir, .. } => Some(state_snapshots_dir),
            StateSnapshotConfig::InMemory { handle, .. } => {
                handle.set(None);
                None
            }
        };

        // get snapshot_hash after acquiring write lock
        let mut state_snapshot_lock = self.state_snapshot().write();
        if state_snapshot_lock.is_some() {
            // Drop Store before deleting the underlying data.
            *state_snapshot_lock = None;
        }

        // This will delete all existing snapshots from file system. Will retry 3 times
        if let Some(state_snapshots_dir) = state_snapshots_dir {
            for _ in 0..3 {
                match self.delete_all_state_snapshots(state_snapshots_dir) {
                    Ok(_) => break,
                    Err(err) => {
                        tracing::error!(target: "state_snapshot", ?err, "failed to delete the old state snapshot from file system or from rocksdb")
                    }
                }
            }
        }

        let mut store_update = self.store_update();
        store_update.set_state_snapshot_hash(None);
        store_update.commit();

        metrics::HAS_STATE_SNAPSHOT.set(0);
    }

    /// Deletes all existing state snapshots in the parent directory
    fn delete_all_state_snapshots(&self, state_snapshots_dir: &Path) -> Result<(), io::Error> {
        let _span =
            tracing::info_span!(target: "state_snapshot", "delete_all_state_snapshots").entered();
        if state_snapshots_dir.exists() {
            std::fs::remove_dir_all(state_snapshots_dir)?
        }
        Ok(())
    }

    pub fn get_state_snapshot_base_dir(
        snapshot_hash: &CryptoHash,
        state_snapshots_dir: &Path,
    ) -> PathBuf {
        state_snapshots_dir.join(format!("{snapshot_hash}"))
    }
}
