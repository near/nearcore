use crate::metrics::{ReshardingStatus, set_resharding_status};
use crate::resharding::event_type::{ReshardingEventType, ReshardingSplitShardParams};
use crate::types::RuntimeAdapter;
use borsh::{BorshDeserialize, BorshSerialize};
use itertools::Itertools;
use near_chain_configs::{MutableConfigValue, ReshardingConfig, ReshardingHandle};
use near_chain_primitives::Error;
use near_o11y::metrics::IntGauge;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardUId;
use near_primitives::types::{AccountId, BlockHeight};
use near_store::adapter::trie_store::{TrieStoreUpdateAdapter, get_shard_uid_mapping};
use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};
use near_store::db::TRIE_STATE_RESHARDING_STATUS_KEY;
use near_store::flat::{FlatStorageReshardingStatus, FlatStorageStatus};
use near_store::metrics::resharding::trie_state_metrics;
use near_store::trie::mem::loading::{
    load_trie_from_flat_state_and_delta, load_trie_from_flat_state_at_block,
};
use near_store::trie::mem::memtries::MemTries;
use near_store::trie::ops::resharding::RetainMode;
use near_store::{DBCol, StorageError};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::Bound;
use std::sync::Arc;

#[derive(BorshSerialize, BorshDeserialize, Debug)]
/// Represents the status of one child shard during trie state resharding.
struct TrieStateReshardingChildStatus {
    shard_uid: ShardUId,
    /// The post-state root of the child shard after the resharding block.
    state_root: CryptoHash,
    /// The key to start the next batch from.
    next_key: Option<Vec<u8>>,
    #[borsh(skip)]
    metrics: Option<TrieStateResharderMetrics>,
}

impl PartialEq for TrieStateReshardingChildStatus {
    fn eq(&self, other: &Self) -> bool {
        // ignores metrics for equality check
        self.shard_uid == other.shard_uid
            && self.state_root == other.state_root
            && self.next_key == other.next_key
    }
}
impl Eq for TrieStateReshardingChildStatus {}

impl TrieStateReshardingChildStatus {
    fn new(shard_uid: ShardUId, state_root: CryptoHash) -> Self {
        Self { shard_uid, state_root, next_key: None, metrics: None }
    }
}

#[derive(BorshSerialize, BorshDeserialize, Debug, PartialEq, Eq)]
/// Represents the status of an ongoing trie state resharding.
/// It is used to resume the resharding process after a crash or restart.
struct TrieStateReshardingStatus {
    parent_shard_uid: ShardUId,
    left: Option<TrieStateReshardingChildStatus>,
    right: Option<TrieStateReshardingChildStatus>,
    boundary_account: AccountId,
    resharding_block_height: BlockHeight,
    parent_state_root: CryptoHash,
}

impl TrieStateReshardingStatus {
    fn new(
        parent_shard_uid: ShardUId,
        left: Option<TrieStateReshardingChildStatus>,
        right: Option<TrieStateReshardingChildStatus>,
        boundary_account: AccountId,
        resharding_block_height: BlockHeight,
        parent_state_root: CryptoHash,
    ) -> Self {
        Self {
            parent_shard_uid,
            left,
            right,
            boundary_account,
            resharding_block_height,
            parent_state_root,
        }
    }

    fn with_metrics(mut self) -> Self {
        for child in [&mut self.left, &mut self.right] {
            child.as_mut().map(|child| {
                child.metrics = Some(TrieStateResharderMetrics::new(&child.shard_uid));
            });
        }
        self
    }

    fn done(&self) -> bool {
        self.left.is_none() && self.right.is_none()
    }
}

/// TrieStateResharder is responsible for handling state resharding operations.
pub struct TrieStateResharder {
    runtime: Arc<dyn RuntimeAdapter>,
    /// Controls cancellation of background processing.
    handle: ReshardingHandle,
    /// Configuration for resharding.
    resharding_config: MutableConfigValue<ReshardingConfig>,
    /// TEST ONLY. Stops resharding after a configured batch count in a phase.
    #[cfg(feature = "test_features")]
    test_interrupt: super::types::ReshardingTestInterrupt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeAllowed {
    Yes,
    No,
}

impl TrieStateResharder {
    pub fn new(
        runtime: Arc<dyn RuntimeAdapter>,
        handle: ReshardingHandle,
        resharding_config: MutableConfigValue<ReshardingConfig>,
        resume_allowed: ResumeAllowed,
    ) -> Self {
        let resharder = Self {
            runtime,
            handle,
            resharding_config,
            #[cfg(feature = "test_features")]
            test_interrupt: Default::default(),
        };
        if resume_allowed == ResumeAllowed::No {
            // Load the status to check if resharding is in progress
            if let Some(status) = resharder.load_status() {
                panic!(
                    "TrieStateReshardingStatus already exists for shard {}, must run resume_resharding to continue interrupted resharding operation before starting node.",
                    status.parent_shard_uid
                )
            }
        }
        resharder
    }

    #[cfg(feature = "test_features")]
    pub(crate) fn set_test_interrupt(&mut self, interrupt: super::types::ReshardingTestInterrupt) {
        self.test_interrupt = interrupt;
    }

    // Processes one batch of a trie state resharding and updates the status,
    // also persisting the status to the store.
    fn process_batch_and_update_status(
        &self,
        status: &mut TrieStateReshardingStatus,
        expect_memtries: bool,
        child_memtries: &HashMap<ShardUId, Arc<RwLock<MemTries>>>,
    ) -> Result<(), Error> {
        let batch_delay = self.resharding_config.get().batch_delay.unsigned_abs();

        let child_ref = if status.left.is_some() { &mut status.left } else { &mut status.right };
        let Some(child) = child_ref else {
            // No more children to process.
            return Ok(());
        };

        // Sleep between batches in order to throttle resharding and leave some resource for the
        // regular node operation.
        std::thread::sleep(batch_delay);
        let _span = tracing::debug_span!(
            target: "resharding",
            "TrieStateResharder::process_batch_and_update_status",
            parent_shard_uid = ?status.parent_shard_uid,
            child_shard_uid = ?child.shard_uid,
        );

        let mut store_update = self.runtime.store().store_update();
        let next_key = self.next_batch(
            child.shard_uid,
            child.state_root,
            child.next_key.clone(),
            &mut store_update.trie_store_update(),
            expect_memtries,
            child_memtries,
        )?;

        if let Some(metrics) = &child.metrics {
            metrics.inc_processed_batches();
        }
        if let Some(next_key) = next_key {
            child.next_key = Some(next_key);
        } else {
            // No more keys to process for this child shard.
            store_update.trie_store_update().delete_shard_uid_mapping(child.shard_uid);
            *child_ref = None;
        };

        // Persist status across batches (including `left: None, right: None` on the final
        // batch) so that cleanup_parent_flat_storage can atomically remove parent flat
        // storage and delete TRIE_STATE_RESHARDING_STATUS_KEY together.
        store_update.set(
            DBCol::Misc,
            TRIE_STATE_RESHARDING_STATUS_KEY,
            &borsh::to_vec(status).unwrap(),
        );
        store_update.commit();
        Ok(())
    }

    fn next_batch(
        &self,
        child_shard_uid: ShardUId,
        state_root: CryptoHash,
        seek_key: Option<Vec<u8>>,
        store_update: &mut TrieStoreUpdateAdapter,
        expect_memtries: bool,
        child_memtries: &HashMap<ShardUId, Arc<RwLock<MemTries>>>,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let tries = self.runtime.get_tries();
        let trie = if let Some(memtries) = child_memtries.get(&child_shard_uid) {
            tries.get_trie_for_shard_with_memtries(child_shard_uid, state_root, memtries.clone())
        } else {
            tries.get_trie_for_shard(child_shard_uid, state_root)
        }
        .recording_reads_new_recorder();

        // Assert that the child shard has memtries loaded during resharding
        debug_assert!(
            state_root == CryptoHash::default() || trie.has_memtries() || !expect_memtries,
            "Child shard {:?} should have memtries loaded during trie state resharding",
            child_shard_uid
        );

        let next_key = {
            // If the child shard does not have memtries, we cannot proceed with resharding.
            let locked = trie.lock_for_iter();
            let mut iter = locked.iter();
            if let Some(seek_key) = seek_key {
                // If seek_key is provided, this will prepare the iterator to continue from where
                // it left off. Note this will not record any trie nodes to the recorder.
                iter.seek(Bound::Excluded(seek_key))?;
            }

            // During iteration, the trie nodes will be recorded to the recorder, so we
            // don't need to care about the value explicitly. If we reach the batch
            // size, we stop iterating, and remember the key to continue from in the
            // next batch.
            let batch_size = self.resharding_config.get().batch_size.as_u64() as usize;
            let mut next_key: Option<Vec<u8>> = None;
            for item in iter {
                let (key, _val) = item?; // Handle StorageError
                let stats = trie.recorder_stats().expect("trie recorder stats should be available");
                if stats.total_size >= batch_size {
                    next_key = Some(key);
                    break;
                }
            }
            next_key
        };

        // Take the recorded trie changes and apply them to the State column of the child shard.
        let trie_changes =
            trie.recorded_trie_changes(state_root).expect("trie changes should be available");
        tries.apply_all(&trie_changes, child_shard_uid, store_update);
        Ok(next_key)
    }

    fn load_status(&self) -> Option<TrieStateReshardingStatus> {
        Self::load_status_from_store(&self.runtime.store())
    }

    fn load_status_from_store(store: &near_store::Store) -> Option<TrieStateReshardingStatus> {
        store.get_ser::<TrieStateReshardingStatus>(DBCol::Misc, TRIE_STATE_RESHARDING_STATUS_KEY)
    }

    pub fn load_pending_parent_shard_uid(store: &near_store::Store) -> Option<ShardUId> {
        Self::load_status_from_store(store).map(|status| status.parent_shard_uid)
    }

    pub(crate) fn pending_parent_and_height(&self) -> Option<(ShardUId, BlockHeight)> {
        self.load_status().map(|status| (status.parent_shard_uid, status.resharding_block_height))
    }

    pub(crate) fn pending_parent_height_and_done(&self) -> Option<(ShardUId, BlockHeight, bool)> {
        self.load_status()
            .map(|status| (status.parent_shard_uid, status.resharding_block_height, status.done()))
    }

    /// TEST ONLY. Returns `(left_next_key, right_next_key)` from persisted
    /// `TRIE_STATE_RESHARDING_STATUS_KEY`, if present.
    #[cfg(feature = "test_features")]
    pub fn test_get_resharding_progress(
        store: &near_store::Store,
    ) -> Option<(Option<Vec<u8>>, Option<Vec<u8>>)> {
        store
            .get_ser::<TrieStateReshardingStatus>(DBCol::Misc, TRIE_STATE_RESHARDING_STATUS_KEY)
            .map(|status| {
                (status.left.and_then(|c| c.next_key), status.right.and_then(|c| c.next_key))
            })
    }

    /// Initializes the trie state resharding status for a new resharding operation.
    /// This is done by the resharding actor at the beginning of a resharding operation, before starting
    /// flat storage resharding.
    /// This is needed so that any future calls to resume_resharding will split the parent shard
    pub fn initialize_trie_state_resharding_status(
        &self,
        event: &ReshardingSplitShardParams,
    ) -> Result<(), Error> {
        if let Some(status) = self.load_status() {
            panic!(
                "TrieStateReshardingStatus already exists for shard {}, cannot start a new resharding operation. Run resume_resharding to continue.",
                status.parent_shard_uid
            );
        }

        // Get state root from the chunk extra of the child shard.
        let block_hash = event.resharding_block.hash;
        let store = self.runtime.store().chunk_store();
        let left_state_root =
            *store.get_chunk_extra(&block_hash, &event.left_child_shard)?.state_root();
        let right_state_root =
            *store.get_chunk_extra(&block_hash, &event.right_child_shard)?.state_root();

        // We need the parent state root for memtrie recreation.
        let parent_state_root =
            *store.get_chunk_extra(&block_hash, &event.parent_shard)?.state_root();

        tracing::debug!(
            target: "resharding",
            ?left_state_root,
            ?right_state_root,
            ?parent_state_root,
            left_child_shard = ?event.left_child_shard,
            right_child_shard = ?event.right_child_shard,
            parent_shard = ?event.parent_shard,
            "trie state resharding: child and parent state roots"
        );

        // If the child shard_uid mapping doesn't exist, it means we are not tracking the child shard.
        let store = self.runtime.store();
        let left_child =
            if get_shard_uid_mapping(store, event.left_child_shard) != event.left_child_shard {
                Some(TrieStateReshardingChildStatus::new(event.left_child_shard, left_state_root))
            } else {
                None
            };
        let right_child =
            if get_shard_uid_mapping(store, event.right_child_shard) != event.right_child_shard {
                Some(TrieStateReshardingChildStatus::new(event.right_child_shard, right_state_root))
            } else {
                None
            };

        let status = TrieStateReshardingStatus::new(
            event.parent_shard,
            left_child,
            right_child,
            event.boundary_account.clone(),
            event.resharding_block.height,
            parent_state_root,
        );

        let mut store_update = self.runtime.store().store_update();
        store_update.set(
            DBCol::Misc,
            TRIE_STATE_RESHARDING_STATUS_KEY,
            &borsh::to_vec(&status).unwrap(),
        );
        store_update.commit();

        Ok(())
    }

    /// Start a resharding operation by iterating the memtries of each child shard,
    /// writing the result to the `State` column of the respective shard.
    pub fn start_resharding_blocking(
        &self,
        event: &ReshardingSplitShardParams,
    ) -> Result<(), Error> {
        let Some(status) = self.load_status() else {
            panic!(
                "TrieStateReshardingStatus not found. Have we called initialize_trie_state_resharding_status?"
            );
        };

        tracing::info!(target: "resharding", ?status, ?event, "start_resharding_blocking");

        let (_pins, child_memtries) = self.prepare_child_memtries(&status)?;
        set_resharding_status(&event.parent_shard, ReshardingStatus::ReshardingTrieState);
        let mut status = status.with_metrics();
        self.resharding_blocking_impl(&mut status, &child_memtries)
    }

    /// Resume an interrupted resharding operation.
    pub fn resume(&self, parent_shard_uid: ShardUId) -> Result<(), Error> {
        let Some(status) = self.load_status() else {
            tracing::info!(target: "resharding", "resharding status not found, nothing to resume");
            return Ok(());
        };

        if status.parent_shard_uid != parent_shard_uid {
            return Err(Error::ReshardingError(format!(
                "Resharding status shard UID {} does not match the provided shard UID {}.",
                status.parent_shard_uid, parent_shard_uid
            )));
        }

        // Refuse to run trie state resharding (and subsequently delete parent flat storage)
        // if any pending child has not finished flat storage resharding yet.
        let flat_store = self.runtime.store().flat_store();
        for child in [&status.left, &status.right].into_iter().flatten() {
            let child_status = flat_store.get_flat_storage_status(child.shard_uid);
            if !matches!(child_status, FlatStorageStatus::Ready(_)) {
                return Err(Error::ReshardingError(format!(
                    "Cannot resume trie state resharding for parent shard {parent_shard_uid}: child shard {} flat storage is not Ready ({child_status:?}).",
                    child.shard_uid
                )));
            }
        }

        // Pin existing child memtrie roots covering `child.state_root` to prevent GC
        // from freeing them mid-resharding, or build isolated local memtries when absent/GC'd.
        let (_pins, child_memtries) = self.prepare_child_memtries(&status)?;

        set_resharding_status(&parent_shard_uid, ReshardingStatus::ReshardingTrieState);
        let mut status = status.with_metrics();
        self.resharding_blocking_impl(&mut status, &child_memtries)
    }

    /// Ensures each pending child in `status` has a usable memtrie containing `child.state_root`
    /// for the duration of trie state resharding.
    ///
    /// If `ShardTries` has the child memtrie loaded and its root can be pinned atomically, stores
    /// that pinned `Arc<RwLock<MemTries>>` and returns its RAII pin so neither `delete_until_height`
    /// nor `retain_memtries` can pull it away mid-resharding. Otherwise constructs isolated local
    /// memtries without mutating shared `ShardTries` or `DBCol::State`.
    fn prepare_child_memtries(
        &self,
        status: &TrieStateReshardingStatus,
    ) -> Result<
        (
            Vec<near_store::trie::mem::memtries::MaybePinnedMemtrieRoot>,
            HashMap<ShardUId, Arc<RwLock<MemTries>>>,
        ),
        Error,
    > {
        let tries = self.runtime.get_tries();
        let pending_children = [
            status.left.as_ref().map(|child| (child, RetainMode::Left)),
            status.right.as_ref().map(|child| (child, RetainMode::Right)),
        ]
        .into_iter()
        .flatten()
        .collect_vec();

        let mut pins = Vec::new();
        let mut child_memtries = HashMap::new();
        let mut children_needing_local_memtrie = Vec::new();
        for (child, retain_mode) in pending_children {
            if child.state_root == CryptoHash::default() {
                continue;
            }
            if let Some((memtries, pin)) =
                tries.pin_loaded_memtrie_root(child.shard_uid, child.state_root)
            {
                pins.push(pin);
                child_memtries.insert(child.shard_uid, memtries);
            } else {
                children_needing_local_memtrie.push((child.shard_uid, retain_mode));
            }
        }

        if !children_needing_local_memtrie.is_empty() {
            child_memtries
                .extend(self.build_local_child_memtries(status, children_needing_local_memtrie)?);
        }
        Ok((pins, child_memtries))
    }

    fn build_local_child_memtries(
        &self,
        status: &TrieStateReshardingStatus,
        children: Vec<(ShardUId, RetainMode)>,
    ) -> Result<HashMap<ShardUId, Arc<RwLock<MemTries>>>, Error> {
        let tries = self.runtime.get_tries();
        let store = self.runtime.store();
        let parent_shard_uid = status.parent_shard_uid;
        let target_block_hash = match store.flat_store().get_flat_storage_status(parent_shard_uid) {
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                split_params,
            )) => split_params
                .resharding_blocks
                .iter()
                .find(|block| block.height == status.resharding_block_height)
                .map(|block| block.hash),
            _ => None,
        };
        // Never parallelize here because ReshardingActor may run concurrently with chunk processing.
        let parent_memtries = if let Some(target_block_hash) = target_block_hash {
            // Reconstruct directly from DBCol::FlatState and flat deltas up to the resharding
            // block so resuming past the GC window does not depend on pruned DBCol::ChunkExtra
            // or DBCol::Block rows (whether flat_head equals or lags behind the split block).
            load_trie_from_flat_state_at_block(
                &store,
                parent_shard_uid,
                target_block_hash,
                status.parent_state_root,
                status.resharding_block_height,
            )?
        } else {
            load_trie_from_flat_state_and_delta(&store, parent_shard_uid, None, false)?.0
        };
        let parent_memtries = Arc::new(RwLock::new(parent_memtries));

        for &(_child_shard_uid, retain_mode) in &children {
            let parent_trie = tries.get_trie_for_shard_with_memtries(
                parent_shard_uid,
                status.parent_state_root,
                parent_memtries.clone(),
            );
            let trie_changes =
                parent_trie.retain_split_shard(&status.boundary_account, retain_mode)?;
            if let Some(memtrie_changes) = &trie_changes.memtrie_changes {
                parent_memtries
                    .write()
                    .apply_memtrie_changes(status.resharding_block_height, memtrie_changes);
            }
        }

        let frozen = Arc::into_inner(parent_memtries)
            .expect("local parent memtries must have a single owner")
            .into_inner()
            .freeze();

        let mut override_memtries = HashMap::new();
        for (child_shard_uid, _) in children {
            let child_memtries = MemTries::from_frozen_memtries(child_shard_uid, frozen.clone());
            override_memtries.insert(child_shard_uid, Arc::new(RwLock::new(child_memtries)));
        }
        Ok(override_memtries)
    }

    fn resharding_blocking_impl(
        &self,
        status: &mut TrieStateReshardingStatus,
        child_memtries: &HashMap<ShardUId, Arc<RwLock<MemTries>>>,
    ) -> Result<(), Error> {
        while !status.done() && !self.handle.0.is_cancelled() {
            self.process_batch_and_update_status(status, true, child_memtries)?;
            #[cfg(feature = "test_features")]
            if !status.done() {
                self.test_interrupt.on_batch_completed(
                    super::types::ReshardingTestInterruptPhase::TrieStateSplit,
                    &self.handle,
                );
            }
        }

        // If resharding completed successfully, atomically clean up parent flat storage
        // and remove the trie state resharding status key.
        if status.done() {
            self.cleanup_parent_flat_storage(status.parent_shard_uid);
        }

        Ok(())
    }

    /// Atomically cleans up parent flat storage and deletes `TRIE_STATE_RESHARDING_STATUS_KEY`
    /// after trie state resharding completes.
    pub(crate) fn cleanup_parent_flat_storage(&self, parent_shard_uid: ShardUId) {
        tracing::info!(
            target: "resharding",
            ?parent_shard_uid,
            "trie state resharding complete, cleaning up parent flat storage"
        );

        let store = self.runtime.store();
        let mut store_update = store.store_update();
        {
            let mut flat_store_update = store_update.flat_store_update();
            if !self
                .runtime
                .get_flat_storage_manager()
                .remove_flat_storage_for_shard(parent_shard_uid, &mut flat_store_update)
            {
                flat_store_update.remove_flat_storage(parent_shard_uid);
            }
        }
        store_update.delete(DBCol::Misc, TRIE_STATE_RESHARDING_STATUS_KEY);
        ReshardingEventType::remove_scheduled_split_events_for_parent(
            &store,
            &mut store_update,
            parent_shard_uid,
        );
        store_update.commit();
    }
}

impl Debug for TrieStateResharder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrieStateResharder").field("handle", &self.handle).finish()
    }
}

/// Metrics for tracking store column update during resharding.
#[derive(Debug)]
struct TrieStateResharderMetrics {
    processed_batches: IntGauge,
}

impl TrieStateResharderMetrics {
    pub fn new(shard_uid: &ShardUId) -> Self {
        let processed_batches = trie_state_metrics::STATE_COL_RESHARDING_PROCESSED_BATCHES
            .with_label_values(&[&shard_uid.to_string()]);
        Self { processed_batches }
    }

    pub fn inc_processed_batches(&self) {
        self.processed_batches.inc();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::NightshadeRuntime;
    use crate::types::ChainConfig;
    use bytesize::ByteSize;
    use itertools::Itertools;
    use near_async::time::Clock;
    use near_chain_configs::Genesis;
    use near_epoch_manager::EpochManager;
    use near_primitives::shard_layout::{ShardLayout, get_block_shard_uid};
    use near_primitives::state::FlatStateValue;
    use near_primitives::trie_key::TrieKey;
    use near_primitives::types::chunk_extra::ChunkExtra;
    use near_store::Trie;
    use near_store::flat::FlatStorageReadyStatus;
    use near_store::test_utils::{
        TestTriesBuilder, create_test_store, simplify_changes, test_populate_trie,
    };
    use near_store::trie::ops::resharding::RetainMode;

    type KeyValues = Vec<(Vec<u8>, Option<Vec<u8>>)>;
    struct TestSetup {
        runtime: Arc<dyn RuntimeAdapter>,
        initial: KeyValues,
        parent_shard: ShardUId,
        left_shard: ShardUId,
        right_shard: ShardUId,
        parent_root: CryptoHash,
        left_root: CryptoHash,
        right_root: CryptoHash,
        boundary_account: AccountId,
        resharding_block_height: BlockHeight,
    }

    impl TestSetup {
        fn as_status(&self) -> TrieStateReshardingStatus {
            TrieStateReshardingStatus::new(
                self.parent_shard,
                Some(TrieStateReshardingChildStatus::new(self.left_shard, self.left_root)),
                Some(TrieStateReshardingChildStatus::new(self.right_shard, self.right_root)),
                self.boundary_account.clone(),
                self.resharding_block_height,
                self.parent_root,
            )
        }
    }

    /// Sets up a test environment for trie state resharding.
    ///
    /// # Parameters
    ///
    /// * `create_memtries`:
    ///   - `true`: Creates and keeps all memtries (parent + children) in memory.
    ///     This simulates the normal case where memtries are available during resharding.
    ///   - `false`: Skips creation of children memtries, unloads the parent memtrie and
    ///     sets up flat storage instead. This simulates resharding interruption and recovery
    ///     where memtries need to be loaded from flat storage during resume().
    fn setup_test(create_memtries: bool) -> TestSetup {
        let shard_layout = ShardLayout::single_shard();
        let genesis = Genesis::from_accounts(
            Clock::real(),
            vec!["aa".parse().unwrap()],
            1,
            shard_layout.clone(),
        );
        let tempdir = tempfile::tempdir().unwrap();
        let store = create_test_store();

        // This enables the flat storage and in-memory tries for testing.
        // It sets FlatStorageReadyStatus and creates an empty ChunkExtra.
        let _tries = TestTriesBuilder::new()
            .with_shard_layout(shard_layout.clone())
            .with_store(store.clone())
            .with_flat_storage(true)
            .with_in_memory_tries(true)
            .build();

        let epoch_manager = EpochManager::new_arc_handle(store.clone(), &genesis.config, None);
        let runtime =
            NightshadeRuntime::test(tempdir.path(), store, &genesis.config, epoch_manager);

        let parent_shard = ShardUId::single_shard();
        let tries = runtime.get_tries();
        tries.load_memtrie(&parent_shard, None, false).unwrap();

        let make_account_key = |i: usize| {
            let account_str = format!("account-{:02}", i);
            TrieKey::Account { account_id: account_str.parse().unwrap() }
        };

        // Using `TrieKey::Account` to create the trie keys. This is so in
        // resharding, the keys can be split by `AccountId`. Deliberately
        // contains duplicate values to test reference counting
        let initial =
            (0..1000).map(|i| (make_account_key(i).to_vec(), Some(vec![i as u8]))).collect_vec();
        let initial = simplify_changes(&initial); // Sorts & deduplicates the changes

        let parent_root =
            test_populate_trie(&tries, &Trie::EMPTY_ROOT, parent_shard, initial.clone());

        // Create tries to represent the post-state root at the end of the resharding block.
        // Each child shard will have its post-state. Here the test uses the midpoint of the
        // initial keys to split the parent trie to two roughly equally sized children.
        let boundary_account =
            make_account_key(initial.len() / 2 as usize).get_account_id().unwrap();
        let new_layout = ShardLayout::derive_shard_layout(&shard_layout, boundary_account.clone());
        let children = new_layout.get_children_shards_uids(parent_shard.shard_id()).unwrap();
        assert_eq!(2, children.len());

        let block_height = 1;
        let parent_trie = tries.get_trie_for_shard(parent_shard, parent_root);
        let (left_shard, right_shard) = (children[0], children[1]);

        let mut store_update = runtime.store().trie_store().store_update();
        let [left_root, right_root] = [RetainMode::Left, RetainMode::Right].map(|retain_mode| {
            let trie_changes =
                parent_trie.retain_split_shard(&boundary_account, retain_mode).unwrap();
            tries.apply_insertions(&trie_changes, parent_shard, &mut store_update);
            if create_memtries {
                tries.apply_memtrie_changes(&trie_changes, parent_shard, block_height);
            }
            trie_changes.new_root
        });
        // Add a mapping from the child shards to the parent shard. This is not
        // needed as TrieStateResharder will iterate the memtrie, not consult
        // disk. Adding here just to test they will be removed.
        store_update.set_shard_uid_mapping(left_shard, parent_shard);
        store_update.set_shard_uid_mapping(right_shard, parent_shard);
        store_update.commit();

        if create_memtries {
            tries.freeze_parent_memtrie(parent_shard, children).unwrap();
        } else {
            // If not creating memtries, we need to set up flat storage properly
            // so that the parent memtrie can be loaded later during resume.

            // First, create flat storage for the parent shard.
            runtime.get_flat_storage_manager().create_flat_storage_for_shard(parent_shard).unwrap();

            // Second, populate flat storage with the trie data.
            let flat_store = runtime.store().flat_store();
            let mut store_update = flat_store.store_update();
            let parent_trie = tries.get_trie_for_shard(parent_shard, parent_root);
            let iter = parent_trie.lock_for_iter();
            for item in iter.iter() {
                let (key, value) = item.unwrap();
                store_update.set(parent_shard, key, Some(FlatStateValue::Inlined(value)));
            }

            // Third, set up flat storage status to Ready with the parent state root.
            store_update.set_flat_storage_status(
                parent_shard,
                FlatStorageStatus::Ready(FlatStorageReadyStatus {
                    flat_head: near_store::flat::BlockInfo {
                        hash: parent_root,
                        height: block_height,
                        prev_hash: CryptoHash::default(),
                    },
                }),
            );
            store_update.commit();

            // Fourth, create ChunkExtra for the flat storage head so load_memtrie can find the state root.
            let mut chain_store_update = runtime.store().store_update();
            let chunk_extra = ChunkExtra::new_with_only_state_root(&parent_root);
            let block_shard_uid = get_block_shard_uid(&parent_root, &parent_shard);
            chain_store_update.set_ser(
                near_store::DBCol::ChunkExtra,
                &block_shard_uid,
                &chunk_extra,
            );
            chain_store_update.commit();

            // Now unload the parent memtrie, so the test can verify
            // it will get loaded correctly during resume.
            tries.unload_memtrie(&parent_shard);
        }

        TestSetup {
            runtime,
            initial,
            parent_shard,
            left_shard,
            right_shard,
            parent_root,
            left_root,
            right_root,
            boundary_account,
            resharding_block_height: block_height,
        }
    }

    #[test]
    fn test_trie_state_resharder() {
        let test = setup_test(true);

        let config = ChainConfig::test().resharding_config;
        let resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            config,
            ResumeAllowed::No,
        );

        let mut update_status = test.as_status();
        resharder.resharding_blocking_impl(&mut update_status, &HashMap::new()).unwrap();
        // The resharding status should be None after completion.
        assert!(resharder.load_status().is_none());
        check_child_tries_contain_all_keys(&test);
        // StateShardUIdMapping should be removed after resharding.
        assert_eq!(0, test.runtime.store().iter(DBCol::StateShardUIdMapping).count());
    }

    #[test]
    fn test_pin_loaded_memtrie_root_on_frozen_child_memtrie() {
        let test = setup_test(true);
        let tries = test.runtime.get_tries();

        // Both child memtries are hybrid frozen memtries created by `freeze_parent_memtrie`.
        // Verify `pin_loaded_memtrie_root` succeeds directly so normal uninterrupted
        // resharding pins them without falling back to `build_local_child_memtries`.
        let left_pin = tries.pin_loaded_memtrie_root(test.left_shard, test.left_root);
        let right_pin = tries.pin_loaded_memtrie_root(test.right_shard, test.right_root);
        assert!(left_pin.is_some(), "left frozen child memtrie root must be pinnable");
        assert!(right_pin.is_some(), "right frozen child memtrie root must be pinnable");
    }

    #[test]
    fn test_trie_state_resharder_resume_terminal_status_cleanup() {
        use near_store::flat::{BlockInfo, FlatStorageReshardingStatus, ParentSplitParameters};

        let test = setup_test(false);
        let store = test.runtime.store();
        let new_layout = ShardLayout::derive_shard_layout(
            &ShardLayout::single_shard(),
            test.boundary_account.clone(),
        );
        let resharding_block = BlockInfo {
            hash: test.parent_root,
            height: test.resharding_block_height,
            prev_hash: CryptoHash::default(),
        };

        // Simulate crash after final batch committed `left: None, right: None` and removed child
        // UID mappings, before `cleanup_parent_flat_storage` deleted parent flat storage / keys.
        let mut store_update = store.store_update();
        store_update.flat_store_update().set_flat_storage_status(
            test.parent_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                ParentSplitParameters {
                    left_child_shard: test.left_shard,
                    right_child_shard: test.right_shard,
                    shard_layout: new_layout,
                    resharding_blocks: vec![resharding_block],
                    flat_head: resharding_block,
                },
            )),
        );
        store_update.trie_store_update().delete_shard_uid_mapping(test.left_shard);
        store_update.trie_store_update().delete_shard_uid_mapping(test.right_shard);
        let scheduled_event = ReshardingSplitShardParams {
            parent_shard: test.parent_shard,
            left_child_shard: test.left_shard,
            right_child_shard: test.right_shard,
            boundary_account: test.boundary_account.clone(),
            resharding_block,
        };
        ReshardingEventType::save_scheduled_split_event(&mut store_update, &scheduled_event);
        let terminal_status = TrieStateReshardingStatus::new(
            test.parent_shard,
            None,
            None,
            test.boundary_account,
            test.resharding_block_height,
            test.parent_root,
        );
        store_update.set(
            DBCol::Misc,
            TRIE_STATE_RESHARDING_STATUS_KEY,
            &borsh::to_vec(&terminal_status).unwrap(),
        );
        store_update.commit();

        let resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            ChainConfig::test().resharding_config,
            ResumeAllowed::Yes,
        );
        resharder.resume(test.parent_shard).expect("resume from terminal status must succeed");

        assert!(resharder.load_status().is_none());
        assert!(
            ReshardingEventType::load_scheduled_split_events_for_parent(&store, test.parent_shard)
                .is_empty()
        );
        assert_eq!(
            store.flat_store().get_flat_storage_status(test.parent_shard),
            FlatStorageStatus::Empty
        );
        assert!(test.runtime.get_tries().get_memtries(test.parent_shard).is_none());
    }

    fn test_trie_state_resharder_interrupt_and_resume_impl(missing_memtries: bool) {
        let test = setup_test(!missing_memtries);

        let config = ChainConfig::test().resharding_config;
        let resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            config,
            ResumeAllowed::No,
        );

        // Set the batch size to 1, this should stop iteration after the first key.
        resharder
            .resharding_config
            .update(ReshardingConfig { batch_size: ByteSize(1), ..ReshardingConfig::test() });
        let mut update_status = test.as_status();

        if missing_memtries {
            // Verify all memtries don't exist.
            let tries = test.runtime.get_tries();
            assert!(
                tries.get_memtries(test.parent_shard).is_none(),
                "Parent memtrie should not exist"
            );
            assert!(
                tries.get_memtries(test.left_shard).is_none(),
                "Left child memtrie should not exist"
            );
            assert!(
                tries.get_memtries(test.right_shard).is_none(),
                "Right child memtrie should not exist"
            );
        }

        resharder
            .process_batch_and_update_status(&mut update_status, !missing_memtries, &HashMap::new())
            .unwrap();

        let got_status =
            resharder.load_status().expect("status should not be empty after processing one batch");
        assert_eq!(update_status, got_status);
        // The persisted status should indicate continuing from the expected next key,
        // which is the first key in the left child.
        assert_eq!(
            &test.initial.first().unwrap().0,
            update_status.left.as_ref().unwrap().next_key.as_ref().unwrap()
        );
        // StateShardUIdMapping should still be present after processing one batch.
        assert_eq!(2, test.runtime.store().iter(DBCol::StateShardUIdMapping).count());

        // Test cancelling the resharding operation.
        resharder.handle.0.stop();
        resharder.resharding_blocking_impl(&mut update_status, &HashMap::new()).unwrap();
        // The resharding status should not have changed after cancellation.
        assert_eq!(got_status, update_status);

        // Simulate flat storage resharding having completed for both children before trie resume.
        let flat_store = test.runtime.store().flat_store();
        let mut flat_update = flat_store.store_update();
        for child in [test.left_shard, test.right_shard] {
            flat_update.set_flat_storage_status(
                child,
                FlatStorageStatus::Ready(FlatStorageReadyStatus {
                    flat_head: near_store::flat::BlockInfo {
                        hash: test.parent_root,
                        height: test.resharding_block_height,
                        prev_hash: CryptoHash::default(),
                    },
                }),
            );
        }
        flat_update.commit();

        // Test resuming the resharding operation.
        let config = ChainConfig::test().resharding_config;
        let resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            config,
            ResumeAllowed::Yes,
        );
        resharder.resume(test.parent_shard).expect("resume should succeed");

        if missing_memtries {
            // Isolated local memtries were used so shared ShardTries remains untouched.
            let tries = test.runtime.get_tries();
            assert!(
                tries.get_memtries(test.parent_shard).is_none(),
                "Shared parent memtrie should remain absent"
            );
            assert!(
                tries.get_memtries(test.left_shard).is_none(),
                "Shared left child memtrie should remain absent"
            );
            assert!(
                tries.get_memtries(test.right_shard).is_none(),
                "Shared right child memtrie should remain absent"
            );
        }

        // The resharding status should be None after completion.
        assert!(resharder.load_status().is_none());
        check_child_tries_contain_all_keys(&test);
        // StateShardUIdMapping should be removed after resharding.
        assert_eq!(0, test.runtime.store().iter(DBCol::StateShardUIdMapping).count());
    }

    #[test]
    fn test_trie_state_resharder_interrupt_and_resume() {
        test_trie_state_resharder_interrupt_and_resume_impl(false);
    }

    #[test]
    fn test_trie_state_resharder_with_missing_memtries() {
        test_trie_state_resharder_interrupt_and_resume_impl(true);
    }

    #[test]
    fn test_trie_state_resharder_resume_rejects_unready_children() {
        let test = setup_test(false);
        let store = test.runtime.store();
        let status = test.as_status();
        let mut store_update = store.store_update();
        store_update.set(
            DBCol::Misc,
            TRIE_STATE_RESHARDING_STATUS_KEY,
            &borsh::to_vec(&status).unwrap(),
        );
        store_update.commit();

        let resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            ChainConfig::test().resharding_config,
            ResumeAllowed::Yes,
        );

        let err = resharder.resume(test.parent_shard).unwrap_err();
        assert!(
            matches!(err, Error::ReshardingError(ref msg) if msg.contains(&test.left_shard.to_string()) && msg.contains("not Ready")),
            "unexpected error: {err:?}"
        );
        assert_eq!(resharder.load_status().as_ref(), Some(&status));
        assert!(matches!(
            store.flat_store().get_flat_storage_status(test.parent_shard),
            FlatStorageStatus::Ready(_)
        ));
        assert_eq!(2, store.iter(DBCol::StateShardUIdMapping).count());

        // Mark only the left child Ready; resume must still reject because right is Empty.
        let mut flat_update = store.flat_store().store_update();
        flat_update.set_flat_storage_status(
            test.left_shard,
            FlatStorageStatus::Ready(FlatStorageReadyStatus {
                flat_head: near_store::flat::BlockInfo {
                    hash: test.parent_root,
                    height: test.resharding_block_height,
                    prev_hash: CryptoHash::default(),
                },
            }),
        );
        flat_update.commit();

        let err = resharder.resume(test.parent_shard).unwrap_err();
        assert!(
            matches!(err, Error::ReshardingError(ref msg) if msg.contains(&test.right_shard.to_string()) && msg.contains("not Ready")),
            "unexpected error: {err:?}"
        );
        assert_eq!(resharder.load_status().as_ref(), Some(&status));
        assert!(matches!(
            store.flat_store().get_flat_storage_status(test.parent_shard),
            FlatStorageStatus::Ready(_)
        ));
        assert_eq!(2, store.iter(DBCol::StateShardUIdMapping).count());
    }

    #[test]
    #[should_panic(expected = "TrieStateReshardingStatus already exists")]
    fn test_trie_state_resharder_panic_on_implicit_resume() {
        let test = setup_test(true);

        let config = ChainConfig::test().resharding_config;
        let resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            config,
            ResumeAllowed::No,
        );

        // Set the batch size to 1, this should stop iteration after the first key.
        resharder
            .resharding_config
            .update(ReshardingConfig { batch_size: ByteSize(1), ..ReshardingConfig::test() });
        let mut update_status = test.as_status();
        resharder
            .process_batch_and_update_status(&mut update_status, true, &HashMap::new())
            .unwrap();

        // Implicitly resuming the resharding operation should panic,
        // as the status is not None and we are not allowed to resume.
        let config = ChainConfig::test().resharding_config;
        let _resharder = TrieStateResharder::new(
            test.runtime.clone(),
            ReshardingHandle::new(),
            config,
            ResumeAllowed::No,
        );
    }

    fn check_child_tries_contain_all_keys(test: &TestSetup) {
        let tries = test.runtime.get_tries();
        // Using view_trie to bypass the memtrie and read from disk.
        let left_trie = tries.get_view_trie_for_shard(test.left_shard, test.left_root);
        let left_kvs = left_trie.lock_for_iter().iter().map(Result::unwrap).collect_vec();
        let right_trie = tries.get_view_trie_for_shard(test.right_shard, test.right_root);
        let right_kvs = right_trie.lock_for_iter().iter().map(Result::unwrap).collect_vec();
        assert!(!left_trie.has_memtries() && !right_trie.has_memtries());

        // Iterate the child shards and check we can access the key/values.
        // Note `test.initial` was already sorted and deduplicated, and iteration
        // over the child tries should yield the key/values in sorted order.
        let expected_keys = &test.initial;
        expected_keys.iter().zip_eq(left_kvs.iter().chain(right_kvs.iter())).for_each(
            |(expected, got)| {
                assert_eq!(expected.0, got.0);
                assert_eq!(expected.1.as_ref().unwrap(), &got.1);
            },
        );
    }
}
