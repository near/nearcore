use super::event_type::ReshardingSplitShardParams;
use near_async::messaging::Sender;

/// Request to schedule a resharding task. The resharding actor will wait till the resharding
/// block is finalized before starting resharding.
#[derive(Clone, Debug)]
pub struct ScheduleResharding {
    pub split_shard_event: ReshardingSplitShardParams,
}

/// A multi-sender for the FlatStorageResharder post processing API.
///
/// This is meant to be used to send messages to handle the post processing tasks needed for
/// resharding the flat storage. An example is splitting a shard.
#[derive(Clone, near_async::MultiSend, near_async::MultiSenderFrom)]
pub struct ReshardingSender {
    pub schedule_resharding_sender: Sender<ScheduleResharding>,
}

/// TEST ONLY. Identifies which phase of resharding should be interrupted after N batches.
#[cfg(feature = "test_features")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReshardingTestInterruptPhase {
    /// Stop during `FlatStorageResharder::split_shard_task_blocking_impl`.
    FlatStorageSplit,
    /// Stop during `FlatStorageResharder::shard_catchup_task_interleaved`.
    FlatStorageCatchUp,
    /// Stop during `TrieStateResharder::resharding_blocking_impl`.
    TrieStateSplit,
}

/// TEST ONLY. Shared handle that stops resharding via `ReshardingHandle` after a configured
/// number of completed batches in a given phase.
#[cfg(feature = "test_features")]
#[derive(Clone, Debug, Default)]
pub struct ReshardingTestInterrupt(
    pub std::sync::Arc<parking_lot::Mutex<Option<(ReshardingTestInterruptPhase, usize)>>>,
);

#[cfg(feature = "test_features")]
impl ReshardingTestInterrupt {
    pub fn set(&self, phase: ReshardingTestInterruptPhase, after_batches: usize) {
        assert!(after_batches > 0, "after_batches must be positive");
        *self.0.lock() = Some((phase, after_batches));
    }

    /// Decrements the remaining batch counter for `phase` and stops `handle` when it hits zero.
    pub fn on_batch_completed(
        &self,
        phase: ReshardingTestInterruptPhase,
        handle: &near_chain_configs::ReshardingHandle,
    ) {
        let mut guard = self.0.lock();
        let Some((target_phase, remaining)) = *guard else {
            return;
        };
        if target_phase != phase {
            return;
        }
        if remaining <= 1 {
            *guard = None;
            if !handle.0.is_cancelled() {
                handle.0.stop();
            }
        } else {
            *guard = Some((target_phase, remaining - 1));
        }
    }
}
