use super::event_type::{ReshardingEventType, ReshardingSplitShardParams};
use super::flat_storage_resharder::FlatStorageResharder;
use super::trie_state_resharder::TrieStateResharder;
use super::types::ScheduleResharding;
#[cfg(feature = "test_features")]
use super::types::{ReshardingTestInterrupt, ReshardingTestInterruptPhase};
use crate::metrics::{
    RESHARDING_START_TIMESTAMP, RESHARDING_TOTAL_DURATION, ReshardingStatus,
    clear_resharding_status, set_resharding_status,
};
use crate::resharding::trie_state_resharder::ResumeAllowed;
use crate::types::RuntimeAdapter;
use near_async::futures::{DelayedActionRunner, DelayedActionRunnerExt};
use near_async::messaging::{self, HandlerWithContext};
use near_chain_configs::{MutableConfigValue, ReshardingConfig, ReshardingHandle};
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::shard_layout::ShardUId;
use near_primitives::types::BlockHeight;
#[cfg(feature = "test_features")]
use near_primitives::types::BlockHeightDelta;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::trie_store::get_shard_uid_mapping;
use near_store::flat::{FlatStorageReshardingStatus, FlatStorageStatus};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use time::Duration;

/// Dedicated actor for resharding V3.
pub struct ReshardingActor {
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    runtime_adapter: Arc<dyn RuntimeAdapter>,
    chain_store: ChainStoreAdapter,
    /// HashMap storing all scheduled resharding events. Typically there will be only
    /// one event per parent shard, but we keep it as a HashMap to allow for
    /// handling forks in the chain.
    /// We start resharding when one of the resharding block becomes final.
    resharding_events: HashMap<ShardUId, Vec<ReshardingSplitShardParams>>,
    /// Tracks parent shards currently running or finished in resharding so it isn't started twice.
    resharding_started: HashSet<ShardUId>,
    /// Tracks parent shards that already have an active `schedule_resharding` polling loop.
    scheduling_parents: HashSet<ShardUId>,
    /// Defer handling `ScheduleResharding` polling/starts until `resume_on_startup` finishes.
    startup_resume_done: bool,
    /// Takes care of performing resharding on the flat storage.
    flat_storage_resharder: FlatStorageResharder,
    /// Takes care of performing resharding on the trie state.
    trie_state_resharder: TrieStateResharder,
    /// Used to detect whether an in-progress resharding was cancelled, so the
    /// terminal `Done` status is not written over a cancellation.
    resharding_handle: ReshardingHandle,
    /// TEST ONLY. Shared trigger to cancel resharding after N batches in a phase.
    #[cfg(feature = "test_features")]
    test_interrupt: ReshardingTestInterrupt,
    /// TEST ONLY. If non zero, the start of scheduled tasks (such as split parent)
    /// will be postponed by the specified number of blocks.
    #[cfg(feature = "test_features")]
    pub adv_task_delay_by_blocks: BlockHeightDelta,
    /// TEST ONLY. Tracks parent shards whose child shard flat storage statuses have been
    /// pre-set to `CreatingChild` during the artificial delay. This ensures the
    /// StateSnapshotActor can detect pending resharding before it actually starts.
    #[cfg(feature = "test_features")]
    child_shard_status_prepared: HashSet<ShardUId>,
}

enum ReshardingSchedulingStatus {
    StartResharding(ReshardingSplitShardParams),
    WaitForFinalBlock,
    /// All scheduled candidates were superseded (e.g. via state sync) or pruned past finality.
    Obsolete,
    /// Resharding block is final but start is artificially delayed for testing.
    /// Contains the child shard UIDs needed to pre-set flat storage statuses.
    #[cfg(feature = "test_features")]
    WaitForDelay {
        left_child_shard: ShardUId,
        right_child_shard: ShardUId,
    },
    AlreadyStarted,
}

impl messaging::Actor for ReshardingActor {
    fn start_actor(&mut self, ctx: &mut dyn DelayedActionRunner<Self>) {
        ctx.run_later("ReshardingActor StartupResume", Duration::ZERO, move |act, ctx| {
            act.resume_on_startup(ctx);
        });
    }
}

impl HandlerWithContext<ScheduleResharding> for ReshardingActor {
    fn handle(&mut self, msg: ScheduleResharding, ctx: &mut dyn DelayedActionRunner<Self>) {
        self.handle_schedule_resharding(msg.split_shard_event, ctx);
    }
}

impl ReshardingActor {
    pub fn new(
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        runtime_adapter: Arc<dyn RuntimeAdapter>,
        resharding_handle: ReshardingHandle,
        resharding_config: MutableConfigValue<ReshardingConfig>,
    ) -> Self {
        let chain_store = runtime_adapter.store().chain_store();
        let flat_storage_resharder = FlatStorageResharder::new(
            epoch_manager.clone(),
            runtime_adapter.clone(),
            resharding_handle.clone(),
            resharding_config.clone(),
        );
        let trie_state_resharder = TrieStateResharder::new(
            runtime_adapter.clone(),
            resharding_handle.clone(),
            resharding_config,
            ResumeAllowed::Yes,
        );
        #[cfg(feature = "test_features")]
        let test_interrupt = ReshardingTestInterrupt::default();
        #[cfg(feature = "test_features")]
        let (mut flat_storage_resharder, mut trie_state_resharder) =
            (flat_storage_resharder, trie_state_resharder);
        #[cfg(feature = "test_features")]
        {
            flat_storage_resharder.set_test_interrupt(test_interrupt.clone());
            trie_state_resharder.set_test_interrupt(test_interrupt.clone());
        }
        Self {
            epoch_manager,
            runtime_adapter,
            chain_store,
            resharding_events: HashMap::new(),
            resharding_started: HashSet::new(),
            scheduling_parents: HashSet::new(),
            startup_resume_done: false,
            flat_storage_resharder,
            trie_state_resharder,
            resharding_handle,
            #[cfg(feature = "test_features")]
            test_interrupt,
            #[cfg(feature = "test_features")]
            adv_task_delay_by_blocks: 0,
            #[cfg(feature = "test_features")]
            child_shard_status_prepared: HashSet::new(),
        }
    }

    #[cfg(feature = "test_features")]
    pub fn adv_stop_after_batches(
        &self,
        phase: ReshardingTestInterruptPhase,
        after_batches: usize,
    ) {
        self.test_interrupt.set(phase, after_batches);
    }

    fn should_abort_startup_resume(&self) -> bool {
        if self.resharding_handle.0.is_cancelled() {
            return true;
        }
        if let Some((pending_parent, pending_height)) =
            self.trie_state_resharder.pending_parent_and_height()
        {
            tracing::error!(
                target: "resharding",
                ?pending_parent,
                pending_height,
                "trie state resharding status remains pending after startup resume failure; pausing future resharding schedules"
            );
            return true;
        }
        false
    }

    /// Checks on startup if a resharding operation was interrupted or scheduled before restart
    /// and either resumes it or re-schedules it.
    fn resume_on_startup(&mut self, ctx: &mut dyn DelayedActionRunner<Self>) {
        if let Some((parent_shard_uid, resharding_height, trie_done)) =
            self.trie_state_resharder.pending_parent_height_and_done()
        {
            self.resume_interrupted_resharding_blocking(
                parent_shard_uid,
                Some(resharding_height),
                trie_done,
            );
            if self.should_abort_startup_resume() {
                return;
            }
        }

        let (legacy_actions, events_by_parent) = {
            let store = self.runtime_adapter.store();
            let Ok(tip) = self.chain_store.head() else {
                self.startup_resume_done = true;
                return;
            };
            let flat_store = store.flat_store();

            let legacy_actions: Vec<_> = ReshardingEventType::find_legacy_splitting_parents(
                self.epoch_manager.as_ref(),
                &store,
                &tip,
            )
            .into_iter()
            .filter_map(|(parent_uid, maybe_event)| {
                let all_children_finished = matches!(
                    flat_store.get_flat_storage_status(parent_uid),
                    FlatStorageStatus::Resharding(
                        FlatStorageReshardingStatus::SplittingParent(ref split_params)
                    ) if [split_params.left_child_shard, split_params.right_child_shard]
                        .iter()
                        .all(|child| {
                            matches!(
                                flat_store.get_flat_storage_status(*child),
                                FlatStorageStatus::Ready(_)
                            ) && get_shard_uid_mapping(&store, *child) == *child
                        })
                );
                if all_children_finished {
                    Some((parent_uid, None))
                } else {
                    maybe_event.map(|event| (parent_uid, Some(event)))
                }
            })
            .collect();

            let mut events_by_parent: BTreeMap<ShardUId, Vec<ReshardingSplitShardParams>> =
                BTreeMap::new();
            let mut has_stale_events = false;
            for event in ReshardingEventType::load_scheduled_split_events(&store) {
                if ReshardingEventType::is_scheduled_event_obsolete(
                    &store,
                    &self.chain_store,
                    &event,
                ) {
                    has_stale_events = true;
                } else {
                    events_by_parent.entry(event.parent_shard).or_default().push(event);
                }
            }
            if has_stale_events {
                let mut store_update = store.store_update();
                let pruned = ReshardingEventType::prune_stale_scheduled_split_events(
                    &store,
                    &self.chain_store,
                    &mut store_update,
                );
                if pruned > 0 {
                    tracing::info!(
                        target: "resharding",
                        pruned,
                        "pruned stale scheduled resharding events on startup"
                    );
                    store_update.commit();
                }
            }
            (legacy_actions, events_by_parent)
        };

        let mut legacy_parents = HashSet::new();
        for (parent_uid, maybe_event) in legacy_actions {
            if self.should_abort_startup_resume() {
                return;
            }
            if self.resharding_started.contains(&parent_uid) {
                continue;
            }
            legacy_parents.insert(parent_uid);
            if let Some(event) = maybe_event {
                self.resume_legacy_splitting_parent(&event);
            } else {
                tracing::warn!(
                    target: "resharding",
                    ?parent_uid,
                    "cleaning up orphaned SplittingParent after completed child resharding"
                );
                self.trie_state_resharder.cleanup_parent_flat_storage(parent_uid);
                self.resharding_started.insert(parent_uid);
            }
        }

        if self.should_abort_startup_resume() {
            return;
        }

        for (parent_shard, candidates) in events_by_parent {
            if self.resharding_started.contains(&parent_shard)
                || legacy_parents.contains(&parent_shard)
            {
                continue;
            }
            tracing::info!(
                target: "resharding",
                ?parent_shard,
                num_candidates = candidates.len(),
                "rescheduling pending resharding found on startup"
            );
            for split_shard_event in candidates {
                self.push_scheduled_event(split_shard_event);
            }
        }

        self.startup_resume_done = true;

        let pending_parents: Vec<ShardUId> = self
            .resharding_events
            .keys()
            .copied()
            .filter(|parent| {
                !self.resharding_started.contains(parent) && !legacy_parents.contains(parent)
            })
            .collect();
        for parent_shard in pending_parents {
            if self.should_abort_startup_resume() {
                return;
            }
            set_resharding_status(&parent_shard, ReshardingStatus::Scheduled);
            self.ensure_schedule_resharding(parent_shard, ctx);
        }
    }

    fn resume_legacy_splitting_parent(&mut self, event: &ReshardingSplitShardParams) {
        tracing::warn!(
            target: "resharding",
            ?event,
            "parent shard already in SplittingParent without trie resharding status; resuming"
        );
        if let Err(err) = self.trie_state_resharder.initialize_trie_state_resharding_status(event) {
            tracing::error!(
                target: "resharding",
                ?err,
                "failed to initialize trie state resharding status on resume"
            );
            self.resharding_started.insert(event.parent_shard);
            set_resharding_status(&event.parent_shard, ReshardingStatus::Failed);
            return;
        }
        self.resume_interrupted_resharding_blocking(
            event.parent_shard,
            Some(event.resharding_block.height),
            false,
        );
    }

    fn resume_interrupted_resharding_blocking(
        &mut self,
        parent_shard_uid: ShardUId,
        expected_height: Option<BlockHeight>,
        trie_done: bool,
    ) {
        let store = self.runtime_adapter.store();
        let flat_status = store.flat_store().get_flat_storage_status(parent_shard_uid);
        let pending_start_event = if matches!(flat_status, FlatStorageStatus::Ready(_)) {
            if trie_done {
                tracing::error!(
                    target: "resharding",
                    ?parent_shard_uid,
                    ?expected_height,
                    "inconsistent resharding state: trie state resharding status is already done while parent flat storage is still Ready"
                );
                self.resharding_started.insert(parent_shard_uid);
                set_resharding_status(&parent_shard_uid, ReshardingStatus::Failed);
                return;
            }
            // Crashed after initializing TrieStateReshardingStatus before FlatStorageResharder
            // transitioned parent status to SplittingParent.
            let Ok(tip) = self.chain_store.head() else {
                tracing::error!(target: "resharding", "missing chain head when resuming resharding");
                self.resharding_started.insert(parent_shard_uid);
                set_resharding_status(&parent_shard_uid, ReshardingStatus::Failed);
                return;
            };
            let Some(event) = ReshardingEventType::find_active_split_event_for_parent(
                self.epoch_manager.as_ref(),
                &self.chain_store,
                &store,
                &tip,
                parent_shard_uid,
                expected_height,
            ) else {
                tracing::error!(
                    target: "resharding",
                    ?parent_shard_uid,
                    ?expected_height,
                    "missing split event when resuming flat storage resharding"
                );
                self.resharding_started.insert(parent_shard_uid);
                set_resharding_status(&parent_shard_uid, ReshardingStatus::Failed);
                return;
            };
            Some(event)
        } else {
            None
        };

        self.run_resharding_phases(
            parent_shard_uid,
            move |actor| {
                if let Some(event) = &pending_start_event {
                    actor.flat_storage_resharder.start_resharding_blocking(event)?;
                } else {
                    actor.flat_storage_resharder.resume(parent_shard_uid);
                }
                Ok(())
            },
            move |actor| actor.trie_state_resharder.resume(parent_shard_uid),
        );
    }

    fn run_resharding_phases(
        &mut self,
        parent_shard_uid: ShardUId,
        flat_step: impl FnOnce(&Self) -> Result<(), near_chain_primitives::Error>,
        trie_step: impl FnOnce(&Self) -> Result<(), near_chain_primitives::Error>,
    ) {
        if !self.resharding_started.insert(parent_shard_uid) {
            return;
        }

        let start_time = Instant::now();
        let unix_timestamp =
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        RESHARDING_START_TIMESTAMP
            .with_label_values(&[&parent_shard_uid.to_string()])
            .set(unix_timestamp as i64);

        if let Err(err) = flat_step(self) {
            tracing::error!(target: "resharding", ?err, "flat storage resharding failed");
            set_resharding_status(&parent_shard_uid, ReshardingStatus::Failed);
            return;
        }

        // The resharders return `Ok` on cancellation (e.g. on shutdown). Record the cancellation
        // and stop here rather than proceeding to the next stage / reporting `Done`.
        if self.resharding_handle.0.is_cancelled() {
            set_resharding_status(&parent_shard_uid, ReshardingStatus::Cancelled);
            return;
        }

        tracing::info!(target: "resharding", ?parent_shard_uid, "trie state resharder starting");
        if let Err(err) = trie_step(self) {
            tracing::error!(target: "resharding", ?err, "trie state resharding failed");
            set_resharding_status(&parent_shard_uid, ReshardingStatus::Failed);
            return;
        }

        if self.resharding_handle.0.is_cancelled() {
            set_resharding_status(&parent_shard_uid, ReshardingStatus::Cancelled);
            return;
        }
        set_resharding_status(&parent_shard_uid, ReshardingStatus::Done);
        RESHARDING_TOTAL_DURATION
            .with_label_values(&[&parent_shard_uid.to_string()])
            .set(start_time.elapsed().as_secs() as i64);
    }

    fn push_scheduled_event(&mut self, split_shard_event: ReshardingSplitShardParams) {
        let chain_store = &self.chain_store;
        let events = self.resharding_events.entry(split_shard_event.parent_shard).or_default();
        events.retain(|event| !ReshardingEventType::is_finalized_out(chain_store, event));

        if !events.is_empty() {
            // Validate the event parameters. We should never have two events with
            // different parameters for the same parent shard.
            assert_eq!(events[0].left_child_shard, split_shard_event.left_child_shard);
            assert_eq!(events[0].right_child_shard, split_shard_event.right_child_shard);
            assert_eq!(events[0].boundary_account, split_shard_event.boundary_account);
        }

        if !events.contains(&split_shard_event) {
            events.push(split_shard_event);
        }
    }

    fn handle_schedule_resharding(
        &mut self,
        split_shard_event: ReshardingSplitShardParams,
        ctx: &mut dyn DelayedActionRunner<Self>,
    ) {
        tracing::info!(target: "resharding", ?split_shard_event, "handle_schedule_resharding");

        let parent_shard = split_shard_event.parent_shard;
        if self.resharding_started.contains(&parent_shard) {
            // The event is already in progress, no need to reschedule.
            tracing::info!(target: "resharding", "resharding already in progress");
            return;
        }

        self.push_scheduled_event(split_shard_event);
        set_resharding_status(&parent_shard, ReshardingStatus::Scheduled);

        if !self.startup_resume_done {
            return;
        }

        // Schedule the resharding task and wait for the resharding block to become final.
        self.ensure_schedule_resharding(parent_shard, ctx);
    }

    fn ensure_schedule_resharding(
        &mut self,
        parent_shard_uid: ShardUId,
        ctx: &mut dyn DelayedActionRunner<Self>,
    ) {
        if self.resharding_started.contains(&parent_shard_uid)
            || !self.scheduling_parents.insert(parent_shard_uid)
        {
            return;
        }
        self.schedule_resharding(parent_shard_uid, ctx);
    }

    // Wait for the resharding block to become final and then start resharding.
    fn schedule_resharding(
        &mut self,
        parent_shard_uid: ShardUId,
        ctx: &mut dyn DelayedActionRunner<Self>,
    ) {
        match self.get_resharding_scheduling_status(parent_shard_uid) {
            ReshardingSchedulingStatus::StartResharding(event) => {
                self.scheduling_parents.remove(&parent_shard_uid);
                self.start_resharding_blocking(parent_shard_uid, event)
            }
            ReshardingSchedulingStatus::WaitForFinalBlock => {
                // The task must be retried later.
                ctx.run_later(
                    "ReshardingActor ScheduleResharding",
                    Duration::milliseconds(1000),
                    move |act, ctx| {
                        act.schedule_resharding(parent_shard_uid, ctx);
                    },
                );
            }
            ReshardingSchedulingStatus::Obsolete => {
                tracing::warn!(
                    target: "resharding",
                    ?parent_shard_uid,
                    "removing obsolete scheduled resharding events"
                );
                self.scheduling_parents.remove(&parent_shard_uid);
                self.resharding_events.remove(&parent_shard_uid);
                clear_resharding_status(&parent_shard_uid);
                let store = self.runtime_adapter.store();
                let mut store_update = store.store_update();
                ReshardingEventType::prune_scheduled_split_events_for_parent(
                    &store,
                    &self.chain_store,
                    &mut store_update,
                    parent_shard_uid,
                );
                store_update.commit();
            }
            #[cfg(feature = "test_features")]
            ReshardingSchedulingStatus::WaitForDelay { left_child_shard, right_child_shard } => {
                // Pre-set child shard flat storage statuses so that
                // `should_wait_for_resharding_split` in the `StateSnapshotActor`
                // detects pending resharding and waits before creating a snapshot.
                if !self.child_shard_status_prepared.contains(&parent_shard_uid) {
                    self.flat_storage_resharder
                        .set_child_shard_statuses_to_creating(left_child_shard, right_child_shard);
                    self.child_shard_status_prepared.insert(parent_shard_uid);
                    tracing::info!(
                        target: "resharding",
                        ?parent_shard_uid,
                        "pre-set child shard statuses to CreatingChild during artificial delay"
                    );
                }
                // The task must be retried later.
                ctx.run_later(
                    "ReshardingActor ScheduleResharding",
                    Duration::milliseconds(1000),
                    move |act, ctx| {
                        act.schedule_resharding(parent_shard_uid, ctx);
                    },
                );
            }
            // The event is already started, no need to reschedule.
            ReshardingSchedulingStatus::AlreadyStarted => {
                self.scheduling_parents.remove(&parent_shard_uid);
            }
        }
    }

    // function to check if any one of the resharding block candidates is final
    // and part of the canonical chain.
    fn get_resharding_scheduling_status(
        &self,
        parent_shard_uid: ShardUId,
    ) -> ReshardingSchedulingStatus {
        tracing::info!(target: "resharding", ?parent_shard_uid, "get_resharding_scheduling_status");

        if self.resharding_started.contains(&parent_shard_uid) {
            // The event is already in progress, no need to reschedule.
            tracing::info!(target: "resharding", "resharding already in progress");
            return ReshardingSchedulingStatus::AlreadyStarted;
        }

        let Some(events) = self.resharding_events.get(&parent_shard_uid) else {
            return ReshardingSchedulingStatus::Obsolete;
        };

        let store = self.runtime_adapter.store();
        let tail = self.chain_store.tail();
        let chain_final_height = self.chain_store.final_head().unwrap().height;
        let mut any_non_obsolete = false;

        for event in events {
            tracing::info!(
                %chain_final_height,
                resharding_block = ?event.resharding_block,
                "get_resharding_scheduling_status: head height and resharding_block"
            );

            if !ReshardingEventType::is_split_active(&store, event)
                || ReshardingEventType::has_ready_child_with_ready_parent(&store, event)
                || event.resharding_block.height < tail
            {
                continue;
            }

            // To check whether we can start resharding, we need to check if the resharding block is final.
            // We check if the resharding block is behind the final block and is part of the canonical chain.
            if event.resharding_block.height > chain_final_height {
                any_non_obsolete = true;
                continue;
            }

            // Get canonical block hash for the resharding block height.
            let Ok(resharding_hash) =
                self.chain_store.get_block_hash_by_height(event.resharding_block.height)
            else {
                continue;
            };

            if resharding_hash != event.resharding_block.hash {
                // The resharding block is not part of the canonical chain.
                continue;
            }

            // Check if resharding should be artificially delayed.
            // This behavior is configured through `adv_task_delay_by_blocks`
            #[cfg(feature = "test_features")]
            if event.resharding_block.height + self.adv_task_delay_by_blocks > chain_final_height {
                tracing::info!(target: "resharding", "resharding has been artificially postponed");
                return ReshardingSchedulingStatus::WaitForDelay {
                    left_child_shard: event.left_child_shard,
                    right_child_shard: event.right_child_shard,
                };
            }

            return ReshardingSchedulingStatus::StartResharding(event.clone());
        }

        if any_non_obsolete {
            ReshardingSchedulingStatus::WaitForFinalBlock
        } else {
            ReshardingSchedulingStatus::Obsolete
        }
    }

    fn start_resharding_blocking(
        &mut self,
        parent_shard_uid: ShardUId,
        resharding_event: ReshardingSplitShardParams,
    ) {
        let flat_event = resharding_event.clone();
        self.run_resharding_phases(
            parent_shard_uid,
            move |actor| {
                actor.trie_state_resharder.initialize_trie_state_resharding_status(&flat_event)?;
                actor.flat_storage_resharder.start_resharding_blocking(&flat_event)
            },
            move |actor| actor.trie_state_resharder.start_resharding_blocking(&resharding_event),
        );
    }
}
