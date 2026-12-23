//! Logic for resharding flat storage in parallel to chain processing.
//!
//! See [FlatStorageResharder] for more details about how the resharding takes place.

use crate::metrics::{ReshardingStatus, set_resharding_status};
use crate::resharding::event_type::ReshardingSplitShardParams;
use crate::types::RuntimeAdapter;
use itertools::Itertools;
use near_chain_configs::{MutableConfigValue, ReshardingConfig, ReshardingHandle};
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block::Tip;
use near_primitives::hash::CryptoHash;
use near_primitives::state::FlatStateValue;
use near_primitives::trie_key::col::{self};
use near_primitives::trie_key::trie_key_parsers::{
    parse_account_id_from_access_key_key, parse_account_id_from_account_key,
    parse_account_id_from_contract_code_key, parse_account_id_from_contract_data_key,
    parse_account_id_from_received_data_key, parse_account_id_from_trie_key_with_separator,
};
use near_primitives::types::{AccountId, BlockHeight};
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::flat_store::{FlatStoreAdapter, FlatStoreUpdateAdapter};
use near_store::flat::{
    BlockInfo, FlatHeadHold, FlatStateChanges, FlatStorageReadyStatus,
    FlatStorageReshardingShardCatchUpMetrics, FlatStorageReshardingShardSplitMetrics,
    FlatStorageReshardingStatus, FlatStorageStatus, ParentSplitParameters,
};
use near_store::{ShardUId, StorageError};
use std::collections::{HashMap, VecDeque};
use std::fmt::{Debug, Formatter};
use std::iter;
use std::sync::Arc;

/// `FlatStorageResharder` takes care of updating flat storage when a resharding event happens.
///
/// On an high level, the events supported are:
/// - #### Shard splitting
///     Parent shard must be split into two children. This operation does not explicitly freeze the
///     shard, but instead relies on the fact that no new chunk will be processed for it. Children
///     shards are created empty and the key-values of the parent will be copied into them, in a
///     background task.
///
///     After the copy is finished, the children shards will have their state at the height of the
///     last block of the old shard layout. It'll be necessary to perform catchup before their flat
///     storages can be put in Ready state. The parent shard storage is not needed anymore and
///     can be removed.
///
/// The resharder has also the following properties:
/// - Background processing: the bulk of resharding is done in separate tasks, see
///   [FlatStorageResharder::split_shard_task_blocking] and [FlatStorageResharder::shard_catchup_task_interleaved].
/// - Interruptible: a reshard operation can be cancelled through a
///   [ReshardingHandle].
///     - In the case of event `Split` the state of flat storage will go back to what it was
///       previously.
///     - Children shard catchup can be cancelled and will resume from the point where it left.
#[derive(Clone)]
pub struct FlatStorageResharder {
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    runtime: Arc<dyn RuntimeAdapter>,
    /// Controls cancellation of background processing.
    handle: ReshardingHandle,
    /// Configuration for resharding.
    resharding_config: MutableConfigValue<ReshardingConfig>,
    /// TEST ONLY. Stops resharding after a configured batch count in a phase.
    #[cfg(feature = "test_features")]
    test_interrupt: super::types::ReshardingTestInterrupt,
}

impl FlatStorageResharder {
    pub fn new(
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        runtime: Arc<dyn RuntimeAdapter>,
        controller: ReshardingHandle,
        resharding_config: MutableConfigValue<ReshardingConfig>,
    ) -> Self {
        Self {
            epoch_manager,
            runtime,
            handle: controller,
            resharding_config,
            #[cfg(feature = "test_features")]
            test_interrupt: Default::default(),
        }
    }

    #[cfg(feature = "test_features")]
    pub(crate) fn set_test_interrupt(&mut self, interrupt: super::types::ReshardingTestInterrupt) {
        self.test_interrupt = interrupt;
    }

    /// TEST ONLY. Sets child shard flat storage statuses to `CreatingChild` without
    /// starting the heavy resharding work. This is used when `adv_task_delay_by_blocks`
    /// artificially delays resharding: it ensures the `StateSnapshotActor` can detect
    /// pending resharding via `should_wait_for_resharding_split` even before the actual
    /// resharding begins.
    #[cfg(feature = "test_features")]
    pub fn set_child_shard_statuses_to_creating(
        &self,
        left_child_shard: ShardUId,
        right_child_shard: ShardUId,
    ) {
        let flat_store = self.runtime.store().flat_store();
        let mut store_update = flat_store.store_update();
        store_update.set_flat_storage_status(
            left_child_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild),
        );
        store_update.set_flat_storage_status(
            right_child_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild),
        );
        store_update.commit();
    }

    /// Main function to start resharding. This function is a long running cancellable task.
    /// This is called from the resharding actor and is blocking till the resharding of flat storage
    /// is completed.
    pub fn start_resharding_blocking(
        &self,
        event: &ReshardingSplitShardParams,
    ) -> Result<(), Error> {
        let status = self.runtime.store().flat_store().get_flat_storage_status(event.parent_shard);
        let FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head }) = status else {
            tracing::error!(target: "resharding", ?status, ?event, "flat storage shard split task: parent shard is not ready");
            panic!("impossible to recover from a flat storage split shard failure!");
        };

        // Get the new shard layout right after resharding.
        let next_epoch_id = self.epoch_manager.get_next_epoch_id(&event.resharding_block.hash)?;
        let shard_layout = self.epoch_manager.get_shard_layout(&next_epoch_id)?;

        let split_params = ParentSplitParameters {
            left_child_shard: event.left_child_shard,
            right_child_shard: event.right_child_shard,
            shard_layout,
            resharding_blocks: vec![event.resharding_block],
            flat_head,
        };
        self.start_resharding_blocking_impl(event.parent_shard, split_params);

        Ok(())
    }

    fn start_resharding_blocking_impl(
        &self,
        parent_shard: ShardUId,
        split_params: ParentSplitParameters,
    ) {
        let left_child_shard = split_params.left_child_shard;
        let right_child_shard = split_params.right_child_shard;
        set_resharding_status(&parent_shard, ReshardingStatus::SplittingFlatStorage);
        match self.split_shard_task_blocking(parent_shard, split_params) {
            // All good.
            FlatStorageReshardingTaskResult::Successful { .. } => {}
            // The task has been cancelled. Nothing else to do.
            FlatStorageReshardingTaskResult::Cancelled => {
                set_resharding_status(&parent_shard, ReshardingStatus::Cancelled);
                return;
            }
            FlatStorageReshardingTaskResult::Failed => {
                set_resharding_status(&parent_shard, ReshardingStatus::Failed);
                tracing::error!(target: "resharding", "impossible to recover from a flat storage shard split failure");
                panic!("impossible to recover from a flat storage split shard failure!")
            }
        }

        // Process both children in an interleaved manner
        self.run_catchup_task(parent_shard, &[left_child_shard, right_child_shard]);
    }

    fn run_catchup_task(&self, parent_shard: ShardUId, shards: &[ShardUId]) {
        set_resharding_status(&parent_shard, ReshardingStatus::CatchingUp);
        match self.shard_catchup_task_interleaved(shards) {
            FlatStorageReshardingTaskResult::Failed => {
                set_resharding_status(&parent_shard, ReshardingStatus::Failed);
                panic!("impossible to recover from a flat storage shard catchup failure!")
            }
            FlatStorageReshardingTaskResult::Successful { .. } => {}
            FlatStorageReshardingTaskResult::Cancelled => {
                set_resharding_status(&parent_shard, ReshardingStatus::Cancelled);
            }
        }
    }

    /// Resumes a resharding event that was interrupted.
    ///
    /// Flat-storage resharding will resume upon a node crash.
    ///
    /// # Args:
    /// * `shard_uid`: UId of the shard
    pub fn resume(&self, shard_uid: ShardUId) {
        let status = self.runtime.get_flat_storage_manager().get_flat_storage_status(shard_uid);
        let resharding_status = match status {
            FlatStorageStatus::Disabled
            | FlatStorageStatus::Empty
            | FlatStorageStatus::Creation(_)
            | FlatStorageStatus::Ready(_) => {
                tracing::info!(target: "resharding", ?shard_uid, ?status, "did not resume resharding");
                return;
            }
            // We only need to resume resharding if the status is `Resharding`.
            FlatStorageStatus::Resharding(status) => status,
        };

        match resharding_status {
            FlatStorageReshardingStatus::CreatingChild => {
                // Nothing to do here because the parent will take care of resuming work.
            }
            FlatStorageReshardingStatus::SplittingParent(status) => {
                let parent_shard_uid = shard_uid;
                let flat_storage_manager = self.runtime.get_flat_storage_manager();
                let child_statuses = [status.left_child_shard, status.right_child_shard]
                    .map(|child| (child, flat_storage_manager.get_flat_storage_status(child)));
                let is_ready = |s: &FlatStorageStatus| matches!(s, FlatStorageStatus::Ready(_));
                let is_catching_up = |s: &FlatStorageStatus| {
                    matches!(
                        s,
                        FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(_))
                    )
                };

                // Check if children's flat storages are already in Ready status to skip flat
                // storage resharding and go directly to Trie resharding.
                if child_statuses.iter().all(|(_, s)| is_ready(s)) {
                    tracing::info!(target: "resharding", ?parent_shard_uid, ?status, "all children shards are ready, skipping resharding");
                    return;
                }

                // If the flat storage split already finished and committed `CatchingUp` for both
                // children, resume catch-up for the unfinished children without wiping them or
                // re-running the split (deltas up to each child's current flat head were already removed).
                if child_statuses.iter().all(|(_, s)| is_ready(s) || is_catching_up(s)) {
                    let catching_up_shards: Vec<_> = child_statuses
                        .into_iter()
                        .filter_map(|(child, s)| is_catching_up(&s).then_some(child))
                        .collect();
                    tracing::info!(
                        target: "resharding",
                        ?parent_shard_uid,
                        ?catching_up_shards,
                        "resuming flat storage shard catchup from SplittingParent"
                    );
                    self.run_catchup_task(parent_shard_uid, &catching_up_shards);
                    return;
                }

                assert!(
                    !child_statuses.iter().any(|(_, s)| is_ready(s) || is_catching_up(s)),
                    "cannot wipe children and restart flat storage split when a child shard is already Ready or CatchingUp: {child_statuses:?}"
                );
                tracing::info!(target: "resharding", ?parent_shard_uid, ?status, "resuming flat storage shard split");
                // Children are not both past split, so clean partial split values and restart.
                self.clean_children_shards(&status);
                self.start_resharding_blocking_impl(parent_shard_uid, status);
            }
            FlatStorageReshardingStatus::CatchingUp(_) => {
                tracing::info!(target: "resharding", ?shard_uid, ?resharding_status, "resuming flat storage shard catchup");
                // No `near_resharding_status` updates here: `shard_uid` is a child shard while
                // the metric is keyed by parent, and this path only runs in the offline
                // `resume-resharding` tool, which is not scraped.
                match self.shard_catchup_task_interleaved(&[shard_uid]) {
                    // All good.
                    FlatStorageReshardingTaskResult::Successful { .. } => {}
                    FlatStorageReshardingTaskResult::Failed => {
                        panic!("impossible to recover from a flat storage shard catchup failure!")
                    }
                    // The task has been cancelled. Nothing else to do.
                    FlatStorageReshardingTaskResult::Cancelled => {}
                }
            }
        }
    }

    /// The preprocessing step sets the appropriate flat storage status for the parent and children shards.
    /// Returns a guard that holds the parent's flat head frozen for the
    /// duration of resharding. The caller must keep it alive until the
    /// resharding completes or is cancelled.
    fn split_shard_task_preprocessing(
        &self,
        parent_shard: ShardUId,
        split_params: &ParentSplitParameters,
        metrics: &FlatStorageReshardingShardSplitMetrics,
    ) -> FlatHeadHold {
        // Change parent and children shards flat storage status.
        let mut store_update = self.runtime.store().flat_store().store_update();
        store_update.set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                split_params.clone(),
            )),
        );
        // Do not update parent flat head, to avoid overriding the resharding status.
        // In any case, at the end of resharding the parent shard will completely disappear.
        let hold = self
            .runtime
            .get_flat_storage_manager()
            .get_flat_storage_for_shard(parent_shard)
            .expect("flat storage of the parent shard must exist!")
            .hold_flat_head();
        store_update.set_flat_storage_status(
            split_params.left_child_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild),
        );
        store_update.set_flat_storage_status(
            split_params.right_child_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild),
        );
        store_update.commit();

        metrics.update_shards_status(&self.runtime.get_flat_storage_manager());
        hold
    }

    /// Cleans up children shards flat storage's content (status and deltas are excluded).
    #[tracing::instrument(
        level = "info",
        target = "resharding",
        "FlatStorageResharder::clean_children_shards",
        skip_all,
        fields(left_child_shard = ?status.left_child_shard, right_child_shard = ?status.right_child_shard)
    )]
    fn clean_children_shards(&self, status: &ParentSplitParameters) {
        let ParentSplitParameters { left_child_shard, right_child_shard, .. } = status;
        tracing::info!(target: "resharding", ?left_child_shard, ?right_child_shard, "cleaning up children shards flat storage's content");
        let mut store_update = self.runtime.store().flat_store().store_update();
        for child in [left_child_shard, right_child_shard] {
            store_update.remove_all_values(*child);
        }
        store_update.commit();
    }

    /// Task to perform the actual split of a flat storage shard. This may be a long operation
    /// time-wise.
    ///
    /// Conceptually it simply copies each key-value pair from the parent shard to the correct
    /// child. This task may get cancelled.
    fn split_shard_task_blocking(
        &self,
        parent_shard: ShardUId,
        split_params: ParentSplitParameters,
    ) -> FlatStorageReshardingTaskResult {
        tracing::info!(target: "resharding", "flat storage shard split task execution");

        let metrics = FlatStorageReshardingShardSplitMetrics::new(
            parent_shard,
            split_params.left_child_shard,
            split_params.right_child_shard,
        );

        let _flat_head_hold =
            self.split_shard_task_preprocessing(parent_shard, &split_params, &metrics);

        let task_status =
            self.split_shard_task_blocking_impl(parent_shard, &split_params, &metrics);
        self.split_shard_task_postprocessing(parent_shard, split_params, &metrics, task_status);
        // _flat_head_hold is dropped here, releasing the parent's flat head hold.
        tracing::info!(target: "resharding", ?task_status, "flat storage shard split task finished");
        task_status
    }

    /// Performs the bulk of [split_shard_task_blocking]. This method splits the flat storage of the parent shard.
    ///
    /// Returns `true` if the routine completed successfully.
    fn split_shard_task_blocking_impl(
        &self,
        parent_shard: ShardUId,
        split_params: &ParentSplitParameters,
        metrics: &FlatStorageReshardingShardSplitMetrics,
    ) -> FlatStorageReshardingTaskResult {
        // Exit early if the task has already been cancelled.
        if self.handle.0.is_cancelled() {
            return FlatStorageReshardingTaskResult::Cancelled;
        }

        // Determines after how many bytes worth of key-values the process stops to commit changes
        // and to check cancellation.
        let batch_size = self.resharding_config.get().batch_size.as_u64() as usize;
        metrics.set_split_shard_batch_size(batch_size);
        // Delay between every batch.
        let batch_delay = self.resharding_config.get().batch_delay.unsigned_abs();

        tracing::info!(target: "resharding", ?parent_shard, ?split_params, ?batch_delay, ?batch_size, "flat storage shard split task: starting key-values copy");

        // Prepare the store object for commits and the iterator over parent's flat storage.
        let resharding_block = split_params.resharding_blocks.iter().exactly_one().unwrap();
        let flat_store = self.runtime.store().flat_store();
        let mut iter = match self.flat_storage_iterator(
            &flat_store,
            &parent_shard,
            &resharding_block.hash,
        ) {
            Ok(iter) => iter,
            Err(err) => {
                tracing::error!(target: "resharding", ?parent_shard, block_hash=?resharding_block.hash, ?err, "failed to build flat storage iterator");
                return FlatStorageReshardingTaskResult::Failed;
            }
        };

        let mut num_batches_done: usize = 0;
        metrics.set_split_shard_processed_bytes(0);
        let mut iter_exhausted = false;

        loop {
            let _span = tracing::debug_span!(
                target: "resharding",
                "split_shard_task_impl/batch",
                batch_id = ?num_batches_done)
            .entered();
            let mut store_update = flat_store.store_update();
            let mut processed_size = 0;

            // Process a `batch_size` worth of key value pairs.
            while processed_size < batch_size && !iter_exhausted {
                match iter.next() {
                    // Stop iterating and commit the batch.
                    Some(FlatStorageAndDeltaIterItem::CommitPoint) => break,
                    Some(FlatStorageAndDeltaIterItem::Entry((key, value))) => {
                        processed_size += key.len() + value.as_ref().map_or(0, |v| v.size());
                        if let Err(err) = shard_split_handle_key_value(
                            key,
                            value,
                            &mut store_update,
                            &split_params,
                        ) {
                            tracing::error!(target: "resharding", ?err, "failed to handle flat storage key");
                            return FlatStorageReshardingTaskResult::Failed;
                        }
                    }
                    None => {
                        iter_exhausted = true;
                    }
                }
            }

            // Make a pause to commit and check if the routine should stop.
            store_update.commit();

            num_batches_done += 1;
            metrics.set_split_shard_processed_batches(num_batches_done);
            metrics.inc_split_shard_processed_bytes_by(processed_size);

            // If `iter`` is exhausted we can exit after the store commit.
            if iter_exhausted {
                return FlatStorageReshardingTaskResult::Successful { num_batches_done };
            }
            #[cfg(feature = "test_features")]
            self.test_interrupt.on_batch_completed(
                super::types::ReshardingTestInterruptPhase::FlatStorageSplit,
                &self.handle,
            );
            if self.handle.0.is_cancelled() {
                return FlatStorageReshardingTaskResult::Cancelled;
            }

            // Sleep between batches in order to throttle resharding and leave some resource for the
            // regular node operation.
            std::thread::sleep(batch_delay);
        }
    }

    /// Performs post-processing of shard splitting after all key-values have been moved from parent to
    /// children. `success` indicates whether or not the previous phase was successful.
    #[tracing::instrument(
        level = "info",
        target = "resharding",
        "FlatStorageResharder::split_shard_task_postprocessing",
        skip_all
    )]
    fn split_shard_task_postprocessing(
        &self,
        parent_shard: ShardUId,
        split_params: ParentSplitParameters,
        metrics: &FlatStorageReshardingShardSplitMetrics,
        task_status: FlatStorageReshardingTaskResult,
    ) {
        tracing::info!(target: "resharding", ?parent_shard, ?task_status, ?split_params, "flat storage shard split task: post-processing");

        let ParentSplitParameters {
            left_child_shard,
            right_child_shard,
            flat_head,
            resharding_blocks,
            ..
        } = split_params;
        let resharding_block = resharding_blocks.into_iter().exactly_one().unwrap();

        let flat_store = self.runtime.store().flat_store();
        let mut store_update = flat_store.store_update();
        match task_status {
            FlatStorageReshardingTaskResult::Successful { .. } => {
                // Split shard completed successfully.

                // NOTE: Parent flat storage cleanup has been moved to trie state resharder
                // to ensure proper ordering.
                //
                // This change ensures that:
                // 1. Flat storage resharding completes first
                // 2. Trie state resharding can safely access/create child memtries
                // 3. Parent flat storage is cleaned up only after all operations complete

                // Children must perform catchup.
                for child_shard in [left_child_shard, right_child_shard] {
                    store_update.set_flat_storage_status(
                        child_shard,
                        FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(
                            resharding_block,
                        )),
                    );
                }
            }
            FlatStorageReshardingTaskResult::Failed => {
                // Reset parent.
                store_update.set_flat_storage_status(
                    parent_shard,
                    FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head }),
                );
                // Remove children shards entirely.
                for child_shard in [left_child_shard, right_child_shard] {
                    store_update.remove_flat_storage(child_shard);
                }
                // The flat head hold is released by the caller dropping
                // the FlatHeadHold guard returned from preprocessing.
            }
            FlatStorageReshardingTaskResult::Cancelled => {
                // Remove children shards leftovers, but keep intact their current status and deltas
                // plus the current status of the parent, so resharding can resume later.
                for child_shard in [left_child_shard, right_child_shard] {
                    store_update.remove_all_values(child_shard);
                }
            }
        }
        store_update.commit();
        metrics.update_shards_status(&self.runtime.get_flat_storage_manager());
    }

    /// Returns an iterator over a shard's flat storage at the given block hash. This
    /// iterator contains both flat storage values and deltas.
    fn flat_storage_iterator<'a>(
        &self,
        flat_store: &'a FlatStoreAdapter,
        shard_uid: &ShardUId,
        block_hash: &CryptoHash,
    ) -> Result<Box<FlatStorageAndDeltaIter<'a>>, Error> {
        let mut iter: Box<FlatStorageAndDeltaIter<'a>> = Box::new(
            flat_store
                .iter(*shard_uid)
                // Get the flat storage iter and wrap the value in Optional::Some to
                // match the delta iterator so that they can be chained.
                .map(|(key, value)| FlatStorageAndDeltaIterItem::Entry((key, Some(value)))),
        );

        // Get all the blocks from flat head to the wanted block hash.
        let flat_storage = self
            .runtime
            .get_flat_storage_manager()
            .get_flat_storage_for_shard(*shard_uid)
            .expect("the flat storage undergoing resharding must exist!");
        // Must reverse the result because we want ascending block heights.
        let mut blocks_to_head = flat_storage.get_blocks_to_head(block_hash).map_err(|err| {
            StorageError::StorageInconsistentState(format!(
                "failed to find path from block {block_hash} to flat storage head ({err})"
            ))
        })?;
        blocks_to_head.reverse();
        tracing::debug!(
            target = "resharding",
            flat_store_blocks_to_head_len = blocks_to_head.len(),
        );

        // Get all the delta iterators and wrap the items in Result to match the flat
        // storage iter so that they can be chained.
        for block in blocks_to_head {
            let Some(deltas) = flat_store.get_delta(*shard_uid, block) else {
                continue;
            };
            // Chain the iterators effectively adding a block worth of deltas.
            // Before doing so insert a commit point to separate changes to the same key in different transactions.
            iter = Box::new(iter.chain(iter::once(FlatStorageAndDeltaIterItem::CommitPoint)));
            let deltas_iter = deltas.0.into_iter();
            let deltas_iter = deltas_iter.map(|item| FlatStorageAndDeltaIterItem::Entry(item));
            iter = Box::new(iter.chain(deltas_iter));
        }

        Ok(iter)
    }

    /// Performs catchup for multiple shards in an interleaved manner.
    ///
    /// This function processes multiple shards simultaneously by rotating between them in a
    /// round-robin fashion, allowing all shards to make progress concurrently. This is done
    /// to avoid running into deadlocks with the state snapshot actor logic.
    fn shard_catchup_task_interleaved(
        &self,
        shard_uids: &[ShardUId],
    ) -> FlatStorageReshardingTaskResult {
        if shard_uids.is_empty() {
            return FlatStorageReshardingTaskResult::Successful { num_batches_done: 0 };
        }

        tracing::info!(target: "resharding", ?shard_uids, "flat storage interleaved shard catchup task started");
        // Delay between every batch.
        let batch_delay = self.resharding_config.get().batch_delay.unsigned_abs();

        // Create state trackers to track catchup progress of all shards.
        let mut shard_states =
            shard_uids.iter().map(|&shard_uid| ShardCatchupState::new(shard_uid)).collect_vec();

        // Create metrics for each shard
        let metrics = shard_uids
            .iter()
            .map(|&shard_uid| FlatStorageReshardingShardCatchUpMetrics::new(&shard_uid))
            .collect_vec();

        // We want to process all shards in round-robin and for this we use a queue.
        let mut shard_queue: VecDeque<usize> = (0..shard_states.len()).collect();
        let mut total_batches = 0;

        loop {
            if self.handle.0.is_cancelled() {
                return FlatStorageReshardingTaskResult::Cancelled;
            }

            // If all shards are done the task is finished.
            if shard_queue.is_empty() {
                break;
            }

            // Get the next shard to process.
            let current_idx = shard_queue.pop_front().unwrap();

            match self
                .process_shard_catchup_batch(&mut shard_states[current_idx], &metrics[current_idx])
            {
                Ok(ShardCatchupBatchResult::BatchCompleted) => {
                    total_batches += 1;
                    #[cfg(feature = "test_features")]
                    self.test_interrupt.on_batch_completed(
                        super::types::ReshardingTestInterruptPhase::FlatStorageCatchUp,
                        &self.handle,
                    );
                    // Re-add to back of queue for next round.
                    shard_queue.push_back(current_idx);
                }
                Ok(ShardCatchupBatchResult::ShardCompleted) => {
                    total_batches += 1;
                    tracing::info!(target: "resharding", shard_uid = ?shard_states[current_idx].shard_uid, "shard catchup completed");
                }
                Err(err) => {
                    tracing::error!(target: "resharding", shard_uid = ?shard_states[current_idx].shard_uid, ?err, "shard catchup batch failed");
                    return FlatStorageReshardingTaskResult::Failed;
                }
            }

            std::thread::sleep(batch_delay);
        }

        tracing::info!(target: "resharding", ?shard_uids, total_batches, "interleaved shard catchup completed");
        FlatStorageReshardingTaskResult::Successful { num_batches_done: total_batches }
    }

    /// Process a single batch for a shard during interleaved catchup.
    fn process_shard_catchup_batch(
        &self,
        state: &mut ShardCatchupState,
        metrics: &FlatStorageReshardingShardCatchUpMetrics,
    ) -> Result<ShardCatchupBatchResult, Error> {
        match state.phase {
            ShardCatchupPhase::ApplyingDeltas => {
                if let Some(flat_head) = self.process_delta_batch(state, metrics)? {
                    state.flat_head = Some(flat_head);
                    state.phase = ShardCatchupPhase::Finalizing;
                }
                state.num_batches_done += 1;
                Ok(ShardCatchupBatchResult::BatchCompleted)
            }
            ShardCatchupPhase::Finalizing => {
                let flat_head = state.flat_head.as_ref().unwrap();
                self.shard_catchup_finalize_storage(state.shard_uid, flat_head, metrics)?;
                state.phase = ShardCatchupPhase::Completed;
                Ok(ShardCatchupBatchResult::ShardCompleted)
            }
            ShardCatchupPhase::Completed => Ok(ShardCatchupBatchResult::ShardCompleted),
        }
    }

    /// Processes a single batch of flat storage deltas for a shard during interleaved catchup.
    ///
    /// This function processes up to `catch_up_blocks` worth of deltas in a single batch,
    /// updating the shard's flat head and applying state changes to storage.
    ///
    /// Returns `Some(BlockInfo)` if all deltas have been processed (shard caught up to chain head),
    /// or `None` if more deltas remain to be processed.
    fn process_delta_batch(
        &self,
        state: &mut ShardCatchupState,
        metrics: &FlatStorageReshardingShardCatchUpMetrics,
    ) -> Result<Option<BlockInfo>, Error> {
        let catch_up_blocks = self.resharding_config.get().catch_up_blocks;
        let shard_uid = state.shard_uid;

        tracing::info!(target: "resharding", ?shard_uid, ?catch_up_blocks, "flat storage shard catchup: delta application");

        let status = self.runtime.store().flat_store().get_flat_storage_status(shard_uid);

        let FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(mut flat_head)) =
            status
        else {
            return Err(Error::Other(format!(
                "unexpected resharding catchup flat storage status for {}: {:?}",
                shard_uid, status
            )));
        };

        let chain_store = self.runtime.store().chain_store();
        let chain_final_head = chain_store.final_head()?;

        // If we reached the desired new flat head, we're done with deltas.
        if is_flat_head_on_par_with_chain(&flat_head.hash, &chain_final_head) {
            return Ok(Some(flat_head));
        }

        let mut merged_changes = FlatStateChanges::default();
        let store = self.runtime.store().flat_store();
        let mut store_update = store.store_update();

        // Merge deltas from the next blocks until we reach the batch limit.
        for _ in 0..catch_up_blocks {
            let _span = tracing::debug_span!(
                target: "resharding",
                "shard_catchup_apply_deltas/batch",
                ?shard_uid,
                ?flat_head,
                batch_id = ?state.num_batches_done)
            .entered();

            debug_assert!(
                flat_head.height <= chain_final_head.height,
                "flat head: {:?}",
                flat_head,
            );

            if is_flat_head_on_par_with_chain(&flat_head.hash, &chain_final_head) {
                break;
            }
            if self.coordinate_snapshot(flat_head.height) {
                tracing::debug!(target: "resharding", ?shard_uid, "shard catchup on pause because of snapshot coordination");
                break;
            }

            flat_head = Self::next_catchup_block(
                shard_uid,
                &flat_head,
                &chain_final_head,
                &chain_store,
                &store,
                &mut state.fallback_path,
            )?;

            if let Some(changes) = store.get_delta(shard_uid, flat_head.hash) {
                merged_changes.merge(changes);
                store_update.remove_delta(shard_uid, flat_head.hash);
            }
        }

        // Commit all changes to store.
        merged_changes.apply_to_flat_state(&mut store_update, shard_uid);
        store_update.set_flat_storage_status(
            shard_uid,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(flat_head)),
        );
        store_update.commit();

        // Update metrics with current head height progress.
        metrics.set_head_height(flat_head.height);

        // Check if we've reached the chain head after this batch.
        if is_flat_head_on_par_with_chain(&flat_head.hash, &chain_final_head) {
            Ok(Some(flat_head))
        } else {
            Ok(None)
        }
    }

    fn next_catchup_block(
        shard_uid: ShardUId,
        flat_head: &BlockInfo,
        chain_final_head: &Tip,
        chain_store: &ChainStoreAdapter,
        flat_store: &FlatStoreAdapter,
        fallback_path: &mut VecDeque<BlockInfo>,
    ) -> Result<BlockInfo, Error> {
        if let Ok(next_hash) = chain_store.get_next_block_hash(&flat_head.hash) {
            if let Ok(next_header) = chain_store.get_block_header(&next_hash) {
                fallback_path.clear();
                return Ok(BlockInfo {
                    hash: *next_header.hash(),
                    height: next_header.height(),
                    prev_hash: *next_header.prev_hash(),
                });
            }
        }

        if fallback_path.front().is_some_and(|block| block.prev_hash == flat_head.hash) {
            return Ok(fallback_path.pop_front().unwrap());
        }

        *fallback_path = Self::build_catchup_path_from_deltas(
            shard_uid,
            flat_head,
            chain_final_head.last_block_hash,
            chain_store,
            flat_store,
        )?;
        fallback_path.pop_front().ok_or_else(|| {
            Error::Other(format!(
                "empty catchup path from flat head {} to final head {} for shard {}",
                flat_head.hash, chain_final_head.last_block_hash, shard_uid
            ))
        })
    }

    fn build_catchup_path_from_deltas(
        shard_uid: ShardUId,
        flat_head: &BlockInfo,
        target_hash: CryptoHash,
        chain_store: &ChainStoreAdapter,
        flat_store: &FlatStoreAdapter,
    ) -> Result<VecDeque<BlockInfo>, Error> {
        let deltas_by_hash: HashMap<CryptoHash, BlockInfo> = flat_store
            .get_all_deltas_metadata(shard_uid)
            .into_iter()
            .filter(|meta| meta.block.height > flat_head.height)
            .map(|meta| (meta.block.hash, meta.block))
            .collect();

        let mut reversed_path = Vec::new();
        let mut curr = target_hash;
        let mut last_height: Option<BlockHeight> = None;
        while curr != flat_head.hash {
            let info = deltas_by_hash.get(&curr).copied().or_else(|| {
                chain_store.get_block_header(&curr).ok().map(|header| BlockInfo {
                    hash: *header.hash(),
                    height: header.height(),
                    prev_hash: *header.prev_hash(),
                })
            });
            let Some(info) = info else {
                return Err(Error::DBNotFoundErr(format!(
                    "missing block header and flat delta metadata for block {} in shard {} while catching up from {}",
                    curr, shard_uid, flat_head.hash
                )));
            };
            if last_height.is_some_and(|h| info.height >= h) {
                return Err(Error::Other(format!(
                    "non-decreasing block height at {} ({}) while catching up shard {}",
                    curr, info.height, shard_uid
                )));
            }
            if info.height <= flat_head.height {
                return Err(Error::Other(format!(
                    "catchup path from {} to {} passed flat head height {} without matching hash",
                    target_hash, flat_head.hash, flat_head.height
                )));
            }
            last_height = Some(info.height);
            reversed_path.push(info);
            curr = info.prev_hash;
        }
        reversed_path.reverse();
        Ok(reversed_path.into())
    }

    /// checks whether there's a snapshot in progress. Returns true if we've already applied all deltas up
    /// to the desired snapshot height, and should no longer continue to give the state snapshot
    /// code a chance to finish first.
    fn coordinate_snapshot(&self, height: BlockHeight) -> bool {
        let manager = self.runtime.get_flat_storage_manager();
        let Some(min_chunk_prev_height) = manager.snapshot_height_wanted() else {
            return false;
        };
        height >= min_chunk_prev_height
    }

    /// Creates a flat storage entry for a shard that completed catchup. Also clears leftover data.
    #[tracing::instrument(
        level = "info",
        target = "resharding",
        "FlatStorageResharder::shard_catchup_finalize_storage",
        skip_all,
        fields(?shard_uid)
    )]
    fn shard_catchup_finalize_storage(
        &self,
        shard_uid: ShardUId,
        flat_head: &BlockInfo,
        metrics: &FlatStorageReshardingShardCatchUpMetrics,
    ) -> Result<(), Error> {
        // GC deltas from forks which could have appeared on chain during catchup.
        let store = self.runtime.store().flat_store();
        let mut store_update = store.store_update();
        // Deltas must exist because we applied them previously.
        let deltas_metadata = store.get_all_deltas_metadata(shard_uid);
        let mut deltas_gc_count = 0;
        for delta_metadata in deltas_metadata {
            if delta_metadata.block.height <= flat_head.height {
                store_update.remove_delta(shard_uid, delta_metadata.block.hash);
                deltas_gc_count += 1;
            }
        }
        // Set the flat storage status to `Ready`.
        let flat_storage_status =
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: *flat_head });
        store_update.set_flat_storage_status(shard_uid, flat_storage_status.clone());
        store_update.commit();
        metrics.set_status(&flat_storage_status);
        tracing::info!(target: "resharding", ?shard_uid, %deltas_gc_count, "garbage collected flat storage deltas");
        self.runtime.get_flat_storage_manager().create_flat_storage_for_shard(shard_uid)?;
        tracing::info!(target: "resharding", ?shard_uid, ?flat_head, "flat storage creation done");
        Ok(())
    }
}

/// Enum used to wrap the `Item` of iterators over flat storage contents or flat storage deltas. Its
/// purpose is to insert a marker to force store commits during iteration over all entries. This is
/// necessary because otherwise deltas might set again the value of a flat storage entry inside the
/// same transaction.
enum FlatStorageAndDeltaIterItem {
    Entry((Vec<u8>, Option<FlatStateValue>)),
    CommitPoint,
}

type FlatStorageAndDeltaIter<'a> = dyn Iterator<Item = FlatStorageAndDeltaIterItem> + 'a;

impl Debug for FlatStorageResharder {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlatStorageResharder").field("controller", &self.handle).finish()
    }
}

/// Handles the inheritance of a key-value pair from parent shard to children shards.
fn shard_split_handle_key_value(
    key: Vec<u8>,
    value: Option<FlatStateValue>,
    store_update: &mut FlatStoreUpdateAdapter,
    split_params: &ParentSplitParameters,
) -> Result<(), Error> {
    if key.is_empty() {
        panic!("flat storage key is empty!")
    }
    let key_column_prefix = key[0];

    match key_column_prefix {
        col::ACCOUNT => copy_kv_to_child(
            &split_params,
            key,
            value,
            store_update,
            parse_account_id_from_account_key,
        )?,
        col::CONTRACT_DATA => copy_kv_to_child(
            &split_params,
            key,
            value,
            store_update,
            parse_account_id_from_contract_data_key,
        )?,
        col::CONTRACT_CODE => copy_kv_to_child(
            &split_params,
            key,
            value,
            store_update,
            parse_account_id_from_contract_code_key,
        )?,
        col::ACCESS_KEY => copy_kv_to_child(
            &split_params,
            key,
            value,
            store_update,
            parse_account_id_from_access_key_key,
        )?,
        col::RECEIVED_DATA => copy_kv_to_child(
            &split_params,
            key,
            value,
            store_update,
            parse_account_id_from_received_data_key,
        )?,
        col::POSTPONED_RECEIPT_ID
        | col::PENDING_DATA_COUNT
        | col::POSTPONED_RECEIPT
        | col::PROMISE_YIELD_RECEIPT
        | col::PROMISE_YIELD_STATUS
        | col::YIELD_ID_TO_DATA_ID
        | col::DATA_ID_TO_YIELD_ID => {
            copy_kv_to_child(&split_params, key, value, store_update, |raw_key: &[u8]| {
                parse_account_id_from_trie_key_with_separator(
                    key_column_prefix,
                    raw_key,
                    &format!("col at index {}", key_column_prefix),
                )
            })?
        }
        col::DELAYED_RECEIPT_OR_INDICES
        | col::PROMISE_YIELD_INDICES
        | col::PROMISE_YIELD_TIMEOUT
        | col::BANDWIDTH_SCHEDULER_STATE
        | col::GLOBAL_CONTRACT_CODE
        | col::GLOBAL_CONTRACT_NONCE
        | col::CONTRACT_COMPILATION_STATUS => {
            copy_kv_to_all_children(&split_params, key, value, store_update)
        }
        col::BUFFERED_RECEIPT_INDICES
        | col::BUFFERED_RECEIPT
        | col::BUFFERED_RECEIPT_GROUPS_QUEUE_DATA
        | col::BUFFERED_RECEIPT_GROUPS_QUEUE_ITEM => {
            copy_kv_to_left_child(&split_params, key, value, store_update)
        }
        _ => unreachable!("key: {:?} should not appear in flat store!", key),
    }
    Ok(())
}

/// Copies a key-value pair to the correct child shard by matching the account-id to the provided shard layout.
fn copy_kv_to_child(
    split_params: &ParentSplitParameters,
    key: Vec<u8>,
    value: Option<FlatStateValue>,
    store_update: &mut FlatStoreUpdateAdapter,
    account_id_parser: impl FnOnce(&[u8]) -> Result<AccountId, std::io::Error>,
) -> Result<(), Error> {
    let ParentSplitParameters { left_child_shard, right_child_shard, shard_layout, .. } =
        &split_params;
    // Derive the shard uid for this account in the new shard layout.
    let account_id = account_id_parser(&key)?;
    let new_shard_uid = shard_layout.account_id_to_shard_uid(&account_id);

    // Sanity check we are truly writing to one of the expected children shards.
    assert!(new_shard_uid == *left_child_shard || new_shard_uid == *right_child_shard);

    // Add the new flat store entry.
    store_update.set(new_shard_uid, key, value);
    Ok(())
}

/// Copies a key-value pair to both children.
fn copy_kv_to_all_children(
    split_params: &ParentSplitParameters,
    key: Vec<u8>,
    value: Option<FlatStateValue>,
    store_update: &mut FlatStoreUpdateAdapter,
) {
    store_update.set(split_params.left_child_shard, key.clone(), value.clone());
    store_update.set(split_params.right_child_shard, key, value);
}

/// Copies a key-value pair to the child on the left of the account boundary (also called 'first child').
fn copy_kv_to_left_child(
    split_params: &ParentSplitParameters,
    key: Vec<u8>,
    value: Option<FlatStateValue>,
    store_update: &mut FlatStoreUpdateAdapter,
) {
    store_update.set(split_params.left_child_shard, key, value);
}

/// Returns `true` if a flat head at `flat_head_block_hash` has reached the necessary height to be
/// considered in sync with the chain.
///
///  Observations:
/// - as a result of delta application during parent split, if the resharding is extremely fast the
///   flat head might be already on the last final block.
/// - the new flat head candidate is the previous block hash of the final head as stated in
///   `Chain::get_new_flat_storage_head`.
/// - this method assumes the flat head is never beyond the final chain.
fn is_flat_head_on_par_with_chain(
    flat_head_block_hash: &CryptoHash,
    chain_final_head: &Tip,
) -> bool {
    *flat_head_block_hash == chain_final_head.prev_block_hash
        || *flat_head_block_hash == chain_final_head.last_block_hash
}

/// Result of a scheduled flat storage resharding task.
#[derive(Clone, Debug, Copy, Eq, PartialEq)]
enum FlatStorageReshardingTaskResult {
    Successful { num_batches_done: usize },
    Failed,
    Cancelled,
}

/// State tracker for a single shard during interleaved catchup processing.
struct ShardCatchupState {
    shard_uid: ShardUId,
    phase: ShardCatchupPhase,
    flat_head: Option<BlockInfo>,
    fallback_path: VecDeque<BlockInfo>,
    num_batches_done: usize,
}

impl ShardCatchupState {
    fn new(shard_uid: ShardUId) -> Self {
        Self {
            shard_uid,
            phase: ShardCatchupPhase::ApplyingDeltas,
            flat_head: None,
            fallback_path: VecDeque::new(),
            num_batches_done: 0,
        }
    }
}

/// The current phase of shard catchup processing.
enum ShardCatchupPhase {
    ApplyingDeltas,
    Finalizing,
    Completed,
}

/// Result of processing a single batch for a shard.
enum ShardCatchupBatchResult {
    BatchCompleted,
    ShardCompleted,
}

#[cfg(test)]
mod tests {
    use super::FlatStorageResharder;
    use crate::resharding::flat_storage_resharder::FlatStorageReshardingTaskResult;
    use crate::runtime::NightshadeRuntime;
    use crate::types::{ChainConfig, RuntimeAdapter};
    use crate::{Chain, ChainGenesis, DoomslugThresholdMode};
    use assert_matches::assert_matches;
    use borsh::to_vec;
    use near_async::messaging::{IntoMultiSender, noop};
    use near_async::time::Clock;
    use near_chain_configs::{Genesis, MutableConfigValue, ReshardingHandle, TrackedShardsConfig};
    use near_epoch_manager::EpochManager;
    use near_epoch_manager::shard_tracker::ShardTracker;
    use near_o11y::testonly::init_test_logger;
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::ShardLayout;
    use near_primitives::state::FlatStateValue;
    use near_primitives::trie_key::TrieKey;
    use near_primitives::types::{AccountId, ContractCompilationStatus, ShardId, VmGeneration};
    use near_store::ShardUId;
    use near_store::adapter::StoreAdapter;
    use near_store::adapter::flat_store::FlatStoreAdapter;
    use near_store::flat::{
        BlockInfo, FlatStorageReadyStatus, FlatStorageReshardingStatus, FlatStorageStatus,
        ParentSplitParameters,
    };
    use near_store::genesis::initialize_genesis_state;
    use near_store::test_utils::create_test_store;
    use std::collections::BTreeMap;

    /// Simple shard layout with two shards.
    fn simple_shard_layout() -> ShardLayout {
        let s0 = ShardId::new(0);
        let s1 = ShardId::new(1);
        let shards_split_map = BTreeMap::from([(s0, vec![s0]), (s1, vec![s1])]);
        ShardLayout::v2(vec!["ff".parse().unwrap()], vec![s0, s1], Some(shards_split_map))
    }

    /// Derived from [simple_shard_layout] by splitting the second shard.
    fn shard_layout_after_split() -> ShardLayout {
        ShardLayout::derive_shard_layout(&simple_shard_layout(), "pp".parse().unwrap())
    }

    fn setup_test() -> (FlatStorageResharder, ParentSplitParameters) {
        let shard_layout = simple_shard_layout();
        let genesis = Genesis::from_accounts(
            Clock::real(),
            vec!["aa".parse().unwrap(), "mm".parse().unwrap(), "vv".parse().unwrap()],
            1,
            shard_layout.clone(),
        );
        let tempdir = tempfile::tempdir().unwrap();
        let store = create_test_store();
        initialize_genesis_state(store.clone(), &genesis, Some(tempdir.path()));
        let epoch_manager = EpochManager::new_arc_handle(store.clone(), &genesis.config, None);
        let validator_signer = MutableConfigValue::new(None, "validator_signer");
        let shard_tracker = ShardTracker::new(
            TrackedShardsConfig::AllShards,
            epoch_manager.clone(),
            validator_signer.clone(),
        );
        let runtime =
            NightshadeRuntime::test(tempdir.path(), store, &genesis.config, epoch_manager.clone());
        let chain_genesis = ChainGenesis::new(&genesis.config);
        let chain = Chain::new(
            Clock::real(),
            epoch_manager.clone(),
            shard_tracker,
            runtime.clone(),
            &chain_genesis,
            DoomslugThresholdMode::NoApprovals,
            ChainConfig::test(),
            None,
            Default::default(),
            Default::default(),
            validator_signer,
            noop().into_multi_sender(),
            None,
        )
        .unwrap();
        for shard_uid in shard_layout.shard_uids() {
            runtime.get_flat_storage_manager().create_flat_storage_for_shard(shard_uid).unwrap();
        }

        let flat_storage_resharder = FlatStorageResharder::new(
            epoch_manager,
            runtime,
            ReshardingHandle::new(),
            ChainConfig::test().resharding_config,
        );

        let flat_head = BlockInfo::genesis(*chain.genesis.hash(), chain.genesis.header().height());
        let resharding_blocks = vec![flat_head];
        let split_params = ParentSplitParameters {
            left_child_shard: ShardUId { version: 3, shard_id: 2 },
            right_child_shard: ShardUId { version: 3, shard_id: 3 },
            flat_head,
            resharding_blocks,
            shard_layout: shard_layout_after_split(),
        };

        (flat_storage_resharder, split_params)
    }

    /// Checks if the split shard task is working as expected.
    /// Verify that the task returns a successful status and that the flat storage status is
    /// set appropriately after `split_shard_task_preprocessing`, `split_shard_task_impl` and
    /// `split_shard_task_postprocessing` are executed.
    #[test]
    fn test_flat_storage_split_shard_task() {
        init_test_logger();
        let (flat_storage_resharder, split_params) = setup_test();
        let parent_shard = ShardUId { version: 3, shard_id: 1 };

        // Set up initial flat storage status
        let store = flat_storage_resharder.runtime.store().flat_store();
        let mut store_update = store.store_update();
        store_update.set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: split_params.flat_head }),
        );
        store_update.commit();

        // Check task execution
        let task_result =
            flat_storage_resharder.split_shard_task_blocking(parent_shard, split_params.clone());
        assert_matches!(task_result, FlatStorageReshardingTaskResult::Successful { .. });

        // Verify storage statuses after task completion
        let store = flat_storage_resharder.runtime.store().flat_store();
        assert_matches!(
            store.get_flat_storage_status(split_params.left_child_shard),
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(_))
        );
        assert_matches!(
            store.get_flat_storage_status(split_params.right_child_shard),
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(_))
        );
    }

    #[test]
    fn test_resume_resharding_from_dirty_state() {
        init_test_logger();
        let (flat_storage_resharder, split_params) = setup_test();
        let parent_shard = ShardUId { version: 3, shard_id: 1 };

        // Create dirty state in children shards and put parent in splitting status
        let store = flat_storage_resharder.runtime.store().flat_store();
        let mut store_update = store.store_update();

        // Set parent status to splitting
        store_update.set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                split_params.clone(),
            )),
        );

        // Add "dirty" test data across multiple keys in both child shards that should be cleaned during resume
        let test_keys = vec![
            (b"test_key1".to_vec(), b"test_value1".to_vec()),
            (b"test_key2".to_vec(), b"test_value2".to_vec()),
            (b"test_key3".to_vec(), b"test_value3".to_vec()),
        ];

        // Write dirty data to both child shards
        for (key, value) in &test_keys {
            for child_shard in [split_params.left_child_shard, split_params.right_child_shard] {
                store_update.set(
                    child_shard,
                    key.clone(),
                    Some(FlatStateValue::Inlined(value.clone())),
                );
            }
        }
        store_update.commit();

        // Resume resharding
        flat_storage_resharder.resume(parent_shard);

        // Verify all dirty values are cleaned up from both children
        let store = flat_storage_resharder.runtime.store().flat_store();
        for (key, _) in &test_keys {
            for child_shard in [split_params.left_child_shard, split_params.right_child_shard] {
                assert!(store.get(child_shard, key).is_none());
            }
        }
    }

    #[test]
    fn test_cancel_split_shard() {
        init_test_logger();
        let (flat_storage_resharder, split_params) = setup_test();
        let parent_shard = ShardUId { version: 3, shard_id: 1 };

        // Set up initial flat storage status
        let store = flat_storage_resharder.runtime.store().flat_store();
        let mut store_update = store.store_update();
        store_update.set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: split_params.flat_head }),
        );
        store_update.commit();

        // Cancel the task before executing it
        flat_storage_resharder.handle.0.stop();

        // Execute task - should be cancelled
        let task_result =
            flat_storage_resharder.split_shard_task_blocking(parent_shard, split_params.clone());
        assert_matches!(task_result, FlatStorageReshardingTaskResult::Cancelled);

        // Check that the resharding task was effectively cancelled.
        // Resharding as a whole is not cancelled: the node will resume automatically on restart.
        let flat_store = flat_storage_resharder.runtime.store().flat_store();
        assert_matches!(
            flat_store.get_flat_storage_status(parent_shard),
            FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
        );
        for child_shard in [split_params.left_child_shard, split_params.right_child_shard] {
            assert_eq!(
                flat_store.get_flat_storage_status(child_shard),
                FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
            );
            assert_eq!(flat_store.iter(child_shard).count(), 0);
        }
    }

    #[test]
    fn test_cancel_shard_catchup() {
        init_test_logger();
        let (flat_storage_resharder, split_params) = setup_test();
        let parent_shard = ShardUId { version: 3, shard_id: 1 };

        // Set up initial flat storage status for catching up
        let store = flat_storage_resharder.runtime.store().flat_store();
        let mut store_update = store.store_update();
        store_update.set_flat_storage_status(
            parent_shard,
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: split_params.flat_head }),
        );

        store_update.commit();

        // Set up initial state for shard catchup from split task
        let split_task_result =
            flat_storage_resharder.split_shard_task_blocking(parent_shard, split_params.clone());
        assert_matches!(split_task_result, FlatStorageReshardingTaskResult::Successful { .. });

        // Cancel the task before execution
        flat_storage_resharder.handle.0.stop();

        // Execute task - should be cancelled
        let task_result = flat_storage_resharder.shard_catchup_task_interleaved(&[parent_shard]);
        assert_matches!(task_result, FlatStorageReshardingTaskResult::Cancelled);

        // Verify both left and right child shards are still in CatchingUp state to allow resume
        for child_shard in [split_params.left_child_shard, split_params.right_child_shard] {
            assert_matches!(
                store.get_flat_storage_status(child_shard),
                FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(_))
            );
        }
    }

    // This function is used to insert account related keys into the flat storage
    // This function returns a validate_fn that checks if the keys are correctly assigned to the children shards
    fn insert_account_id_keys<'a>(
        flat_store: &'a FlatStoreAdapter,
        parent_shard: ShardUId,
    ) -> Box<dyn FnOnce(ShardUId, ShardUId) + 'a> {
        let mut store_update = flat_store.store_update();
        let test_value = Some(FlatStateValue::Inlined(vec![0]));

        // Helper closure to create all test keys for a given account. Returns the created keys.
        let mut inject = |account: AccountId| -> Vec<Vec<u8>> {
            let mut keys = vec![];

            // Inject contract data.
            let key = TrieKey::ContractData { account_id: account.clone(), key: vec![] }.to_vec();
            store_update.set(parent_shard, key.clone(), test_value.clone());
            keys.push(key);

            // Inject contract code.
            let key = TrieKey::ContractCode { account_id: account.clone() }.to_vec();
            store_update.set(parent_shard, key.clone(), test_value.clone());
            keys.push(key);

            // Inject received_data.
            let key = TrieKey::ReceivedData {
                receiver_id: account.clone(),
                data_id: CryptoHash::default(),
            }
            .to_vec();
            store_update.set(parent_shard, key.clone(), test_value.clone());
            keys.push(key);

            // Inject postponed receipt.
            let key = TrieKey::PostponedReceiptId {
                receiver_id: account.clone(),
                data_id: CryptoHash::default(),
            }
            .to_vec();
            store_update.set(parent_shard, key.clone(), test_value.clone());
            keys.push(key);
            let key = TrieKey::PendingDataCount {
                receiver_id: account.clone(),
                receipt_id: CryptoHash::default(),
            }
            .to_vec();
            store_update.set(parent_shard, key.clone(), test_value.clone());
            keys.push(key);
            let key = TrieKey::PostponedReceipt {
                receiver_id: account,
                receipt_id: CryptoHash::default(),
            }
            .to_vec();
            store_update.set(parent_shard, key.clone(), test_value.clone());
            keys.push(key);

            keys
        };

        let account_mm_keys = inject("mm".parse().unwrap());
        let account_vv_keys = inject("vv".parse().unwrap());

        store_update.commit();

        Box::new(move |left_child_shard: ShardUId, right_child_shard: ShardUId| {
            // Check each child has the correct keys assigned to itself.
            for key in &account_mm_keys {
                assert_eq!(flat_store.get(left_child_shard, key), test_value.clone());
                assert_eq!(flat_store.get(right_child_shard, key), None);
            }
            for key in &account_vv_keys {
                assert_eq!(flat_store.get(left_child_shard, key), None);
                assert_eq!(flat_store.get(right_child_shard, key), test_value.clone());
            }
        })
    }

    // This function is used to insert delayed receipts into the flat storage
    // This function returns a validate_fn that checks if the keys are correctly assigned to the children shards
    fn insert_delayed_receipts<'a>(
        flat_store: &'a FlatStoreAdapter,
        parent_shard: ShardUId,
    ) -> Box<dyn FnOnce(ShardUId, ShardUId) + 'a> {
        let mut store_update = flat_store.store_update();

        // Inject a delayed receipt into the parent flat storage.
        let delayed_receipt_indices_key = TrieKey::DelayedReceiptIndices.to_vec();
        let delayed_receipt_indices_value = Some(FlatStateValue::Inlined(vec![0]));
        store_update.set(
            parent_shard,
            delayed_receipt_indices_key.clone(),
            delayed_receipt_indices_value.clone(),
        );

        let delayed_receipt_key = TrieKey::DelayedReceipt { index: 0 }.to_vec();
        let delayed_receipt_value = Some(FlatStateValue::Inlined(vec![1]));
        store_update.set(parent_shard, delayed_receipt_key.clone(), delayed_receipt_value.clone());

        store_update.commit();

        Box::new(move |left_child_shard: ShardUId, right_child_shard: ShardUId| {
            // Check that flat storages of both children contain the delayed receipt.
            for child_shard in [left_child_shard, right_child_shard] {
                assert_eq!(
                    flat_store.get(child_shard, &delayed_receipt_indices_key),
                    delayed_receipt_indices_value.clone()
                );
                assert_eq!(
                    flat_store.get(child_shard, &delayed_receipt_key),
                    delayed_receipt_value.clone()
                );
            }
        })
    }

    // This function is used to insert account related keys into the flat storage
    // This function returns a validate_fn that checks if the keys are correctly assigned to the children shards
    fn insert_promise_yield<'a>(
        flat_store: &'a FlatStoreAdapter,
        parent_shard: ShardUId,
    ) -> Box<dyn FnOnce(ShardUId, ShardUId) + 'a> {
        let mut store_update = flat_store.store_update();

        // Inject two promise yield receipts into the parent flat storage.
        let promise_yield_indices_key = TrieKey::PromiseYieldIndices.to_vec();
        let promise_yield_indices_value = Some(FlatStateValue::Inlined(vec![0]));
        store_update.set(
            parent_shard,
            promise_yield_indices_key.clone(),
            promise_yield_indices_value.clone(),
        );

        let promise_yield_timeout_key = TrieKey::PromiseYieldTimeout { index: 0 }.to_vec();
        let promise_yield_timeout_value = Some(FlatStateValue::Inlined(vec![1]));
        store_update.set(
            parent_shard,
            promise_yield_timeout_key.clone(),
            promise_yield_timeout_value.clone(),
        );

        let promise_yield_receipt_mm_key = TrieKey::PromiseYieldReceipt {
            receiver_id: "mm".parse().unwrap(),
            data_id: CryptoHash::default(),
        }
        .to_vec();
        let promise_yield_receipt_vv_key = TrieKey::PromiseYieldReceipt {
            receiver_id: "vv".parse().unwrap(),
            data_id: CryptoHash::default(),
        }
        .to_vec();
        let promise_yield_receipt_value = Some(FlatStateValue::Inlined(vec![2]));
        store_update.set(
            parent_shard,
            promise_yield_receipt_mm_key.clone(),
            promise_yield_receipt_value.clone(),
        );
        store_update.set(
            parent_shard,
            promise_yield_receipt_vv_key.clone(),
            promise_yield_receipt_value.clone(),
        );

        store_update.commit();

        Box::new(move |left_child_shard: ShardUId, right_child_shard: ShardUId| {
            // Check that flat storages of both children contain the promise yield timeout and indices.
            for child_shard in [left_child_shard, right_child_shard] {
                assert_eq!(
                    flat_store.get(child_shard, &promise_yield_indices_key),
                    promise_yield_indices_value.clone()
                );
                assert_eq!(
                    flat_store.get(child_shard, &promise_yield_timeout_key),
                    promise_yield_timeout_value.clone()
                );
            }
            // Receipts work differently: these should be split depending on the account.
            assert_eq!(
                flat_store.get(left_child_shard, &promise_yield_receipt_mm_key),
                promise_yield_receipt_value.clone()
            );
            assert_eq!(flat_store.get(left_child_shard, &promise_yield_receipt_vv_key), None);
            assert_eq!(flat_store.get(right_child_shard, &promise_yield_receipt_mm_key), None);
            assert_eq!(
                flat_store.get(right_child_shard, &promise_yield_receipt_vv_key),
                promise_yield_receipt_value
            );
        })
    }

    // This function is used to insert buffered receipts into the flat storage
    // This function returns a validate_fn that checks if the keys are correctly assigned to the children shards
    fn insert_buffered_receipts<'a>(
        flat_store: &'a FlatStoreAdapter,
        parent_shard: ShardUId,
    ) -> Box<dyn FnOnce(ShardUId, ShardUId) + 'a> {
        let mut store_update = flat_store.store_update();

        // Inject a buffered receipt into the parent flat storage.
        let buffered_receipt_indices_key = TrieKey::BufferedReceiptIndices.to_vec();
        let buffered_receipt_indices_value = Some(FlatStateValue::Inlined(vec![0]));
        store_update.set(
            parent_shard,
            buffered_receipt_indices_key.clone(),
            buffered_receipt_indices_value.clone(),
        );

        let receiving_shard = ShardId::new(0);
        let buffered_receipt_key = TrieKey::BufferedReceipt { receiving_shard, index: 0 }.to_vec();
        let buffered_receipt_value = Some(FlatStateValue::Inlined(vec![1]));
        store_update.set(
            parent_shard,
            buffered_receipt_key.clone(),
            buffered_receipt_value.clone(),
        );

        store_update.commit();

        Box::new(move |left_child_shard: ShardUId, right_child_shard: ShardUId| {
            // Check that only the first child contain the buffered receipt.
            assert_eq!(
                flat_store.get(left_child_shard, &buffered_receipt_indices_key),
                buffered_receipt_indices_value
            );
            assert_eq!(flat_store.get(right_child_shard, &buffered_receipt_indices_key), None);
            assert_eq!(
                flat_store.get(left_child_shard, &buffered_receipt_key),
                buffered_receipt_value
            );
            assert_eq!(flat_store.get(right_child_shard, &buffered_receipt_key), None);
        })
    }

    /// Checks end to end flow of flat storage resharding.
    /// Includes testing correct splitting of delayed receipts, promise yield receipts,
    /// buffered receipts.
    /// Verifies that the expected key-value pairs are copied to the correct child shards.
    #[test]
    fn test_flat_storage_resharding() {
        init_test_logger();
        let (flat_storage_resharder, split_params) = setup_test();
        let parent_shard = ShardUId { version: 3, shard_id: 1 };

        let store = flat_storage_resharder.runtime.store().flat_store();
        let validate_fns = vec![
            insert_account_id_keys(&store, parent_shard),
            insert_delayed_receipts(&store, parent_shard),
            insert_promise_yield(&store, parent_shard),
            insert_buffered_receipts(&store, parent_shard),
        ];
        let status_key =
            TrieKey::ContractCompilationStatus { code_hash: CryptoHash::default() }.to_vec();
        let status_value = Some(FlatStateValue::Inlined(
            to_vec(&ContractCompilationStatus::Cached { vm_generation: VmGeneration(158) })
                .unwrap(),
        ));
        let mut update = store.store_update();
        update.set(parent_shard, status_key.clone(), status_value.clone());
        update.commit();

        // Do the resharding.
        flat_storage_resharder.start_resharding_blocking_impl(parent_shard, split_params.clone());

        // Verify parent shard is still in resharding state (not deleted yet).
        // Parent flat storage cleanup happens in trie_state_resharder, not here.
        assert_matches!(
            store.get_flat_storage_status(parent_shard),
            FlatStorageStatus::Resharding(_)
        );

        // Both children shards should be in Ready state
        for child_shard in [split_params.left_child_shard, split_params.right_child_shard] {
            assert_matches!(
                store.get_flat_storage_status(child_shard),
                FlatStorageStatus::Ready(_)
            );
            assert_eq!(store.get(child_shard, &status_key), status_value);
        }

        for validate_fn in validate_fns {
            // Validate the key-value pairs in the child shards.
            validate_fn(split_params.left_child_shard, split_params.right_child_shard);
        }
    }

    #[test]
    fn test_catchup_resumes_past_gc_without_next_block_hashes() {
        use near_primitives::types::EpochId;
        use near_store::DBCol;
        use near_store::adapter::StoreUpdateAdapter;
        use near_store::db::FINAL_HEAD_KEY;
        use near_store::flat::{FlatStateChanges, FlatStateDelta, FlatStateDeltaMetadata};

        init_test_logger();
        let (flat_storage_resharder, split_params) = setup_test();
        let parent_shard = ShardUId { version: 3, shard_id: 1 };
        let left_child = split_params.left_child_shard;
        let right_child = split_params.right_child_shard;

        let b0 = split_params.flat_head;
        let b1 = BlockInfo {
            hash: CryptoHash::hash_bytes(b"b1"),
            height: b0.height + 1,
            prev_hash: b0.hash,
        };
        let b2 = BlockInfo {
            hash: CryptoHash::hash_bytes(b"b2"),
            height: b0.height + 2,
            prev_hash: b1.hash,
        };
        let b3 = BlockInfo {
            hash: CryptoHash::hash_bytes(b"b3"),
            height: b0.height + 3,
            prev_hash: b2.hash,
        };
        let b_fork = BlockInfo {
            hash: CryptoHash::hash_bytes(b"fork"),
            height: b0.height + 2,
            prev_hash: CryptoHash::hash_bytes(b"missing_ancestor"),
        };

        let store = flat_storage_resharder.runtime.store();
        let mut store_update = store.store_update();
        store_update.set_ser(
            DBCol::BlockMisc,
            FINAL_HEAD_KEY,
            &near_primitives::block::Tip {
                height: b3.height,
                last_block_hash: b3.hash,
                prev_block_hash: b2.hash,
                epoch_id: EpochId::default(),
                next_epoch_id: EpochId::default(),
            },
        );
        {
            let mut flat_su = store_update.flat_store_update();
            flat_su.set_flat_storage_status(
                parent_shard,
                FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
                    split_params,
                )),
            );
            flat_su.set_flat_storage_status(
                left_child,
                FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(b0)),
            );
            flat_su.set_flat_storage_status(
                right_child,
                FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: b2 }),
            );
            for (block, key, val) in [
                (b1, b"k1".as_slice(), b"v1".as_slice()),
                (b2, b"k2".as_slice(), b"v2".as_slice()),
                (b3, b"k3".as_slice(), b"v3".as_slice()),
                (b_fork, b"k_fork".as_slice(), b"v_fork".as_slice()),
            ] {
                flat_su.set_delta(
                    left_child,
                    &FlatStateDelta {
                        metadata: FlatStateDeltaMetadata { block, prev_block_with_changes: None },
                        changes: FlatStateChanges::from([(
                            key.to_vec(),
                            Some(FlatStateValue::inlined(val)),
                        )]),
                    },
                );
            }
        }
        store_update.commit();

        flat_storage_resharder.resume(parent_shard);

        let flat_store = store.flat_store();
        assert_eq!(
            flat_store.get_flat_storage_status(left_child),
            FlatStorageStatus::Ready(FlatStorageReadyStatus { flat_head: b2 })
        );
        assert_eq!(flat_store.get(left_child, b"k1"), Some(FlatStateValue::inlined(b"v1")));
        assert_eq!(flat_store.get(left_child, b"k2"), Some(FlatStateValue::inlined(b"v2")));
        assert_eq!(flat_store.get(left_child, b"k3"), None);
        assert_eq!(flat_store.get(left_child, b"k_fork"), None);
    }
}
