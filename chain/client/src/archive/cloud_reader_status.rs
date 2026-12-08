use crate::{SyncStatus, metrics};
use futures::future::{Either, select};
use near_async::time::{Clock, Duration, Instant};
use near_chain::metrics as chain_metrics;
use near_chain_configs::ClientConfig;
use near_primitives::block::Tip;
use near_primitives::types::BlockHeight;
use near_store::Store;
use near_store::adapter::StoreAdapter;
use near_store::archive::cloud_storage::{CloudRetrievalError, CloudStorage, compute_next_batch};
use std::pin::pin;
use std::sync::Arc;
use sysinfo::{Pid, ProcessExt, System, SystemExt, get_current_pid};

/// How often a reader that cannot read the bucket's block head warns about it.
const BUCKET_WARNING_PERIOD: Duration = Duration::minutes(1);

/// Why the reporter has no bucket block head.
#[derive(Debug)]
enum BucketHeadError {
    /// The writer creates the head with its first batch, so a bucket missing it is the
    /// wrong bucket or one that went away, and the reader pulls nothing.
    NoHead,
    ReadFailed(
        #[allow(dead_code)] // Read through the derived Debug in the warning.
        CloudRetrievalError,
    ),
    /// The read took longer than a reporting period.
    TimedOut,
}

/// Reports a cloud archive reader's progress through the metrics and the periodic `stats`
/// log line a node reports, so the dashboards and alerts built for nodes cover readers too.
///
/// It reads the reader's position from the store rather than from the follow loop, so it
/// keeps reporting a growing lag while a pull hangs, and it also reports for a store that
/// only serves. Its own bucket read is bounded by the reporting period, so a stalled bucket
/// does not stop the reports either.
pub struct CloudReaderStatusReporter {
    clock: Clock,
    store: Store,
    /// The bucket the reader follows. `None` when nothing follows it, so the store's data
    /// only ages.
    cloud_storage: Option<Arc<CloudStorage>>,
    period: Duration,
    sys: System,
    pid: Option<Pid>,
    /// The head height at the previous report, for the pull rate.
    prev_report: Option<(Instant, BlockHeight)>,
    /// When the reporter last warned that it cannot read the bucket's block head. `None`
    /// while the head is readable.
    last_bucket_warning: Option<Instant>,
}

impl CloudReaderStatusReporter {
    pub fn new(
        clock: Clock,
        store: Store,
        cloud_storage: Option<Arc<CloudStorage>>,
        client_config: &ClientConfig,
    ) -> Self {
        metrics::export_version(&client_config.chain_id, &client_config.version);
        Self {
            clock,
            store,
            cloud_storage,
            period: client_config.log_summary_period,
            sys: System::new(),
            pid: get_current_pid().ok(),
            prev_report: None,
            last_bucket_warning: None,
        }
    }

    /// Reports every `log_summary_period`, until the task running it is dropped.
    pub async fn run(mut self) {
        loop {
            self.report().await;
            self.clock.sleep(self.period).await;
        }
    }

    async fn report(&mut self) {
        let (cpu_usage, memory_usage) = self.process_usage();
        metrics::CPU_USAGE.set(cpu_usage as i64);
        metrics::MEMORY_USAGE.set(memory_usage as i64);

        let Ok(head) = self.store.chain_store().head() else {
            tracing::info!(target: "stats", cpu_usage, memory_usage, "cloud archive reader has no head");
            return;
        };
        let lag_seconds = self.head_lag_seconds(&head);
        if let Some(lag_seconds) = lag_seconds {
            chain_metrics::HEAD_LAG_SECONDS.set(lag_seconds);
            chain_metrics::HEAD_LAG_SECONDS_HIST.observe(lag_seconds);
        }
        chain_metrics::BLOCK_HEIGHT_HEAD.set(head.height as i64);
        // Only `follow` moves the final head up to the head, and a store a stopped node
        // left behind can hold blocks above its final head.
        if let Ok(final_head) = self.store.chain_store().final_head() {
            metrics::FINAL_BLOCK_HEIGHT.set(final_head.height as i64);
        }

        // The reader's own position can sit above the head, on a height no block was
        // produced at, and it is where the next pull starts.
        let reader_height = self
            .store
            .cloud_archival_store()
            .reader_head()
            .map_or(head.height, |reader_head| reader_head.height);
        let cloud_height = self.cloud_block_head().await;
        let sync_status = self.sync_status(reader_height, cloud_height);
        if let Some(sync_status) = &sync_status {
            metrics::SYNC_STATUS.set(sync_status.repr() as i64);
        }

        let now = self.clock.now();
        let heights_per_sec = self.prev_report.and_then(|(prev_time, prev_height)| {
            let elapsed = (now - prev_time).as_secs_f64();
            (elapsed > 0.0).then(|| head.height.saturating_sub(prev_height) as f64 / elapsed)
        });
        self.prev_report = Some((now, head.height));

        tracing::info!(
            target: "stats",
            sync_status = sync_status.as_ref().map(SyncStatus::as_variant_name),
            head_height = head.height,
            reader_height,
            cloud_height,
            behind = cloud_height.map(|cloud_height| cloud_height.saturating_sub(reader_height)),
            lag_seconds = lag_seconds.map(|lag_seconds| lag_seconds.round() as u64),
            heights_per_sec = heights_per_sec.map(|rate| (rate * 10.0).round() / 10.0),
            cpu_usage,
            memory_usage,
            "cloud archive reader"
        );
    }

    /// Seconds from the head block's timestamp to now, the age of the newest answer the
    /// reader gives.
    fn head_lag_seconds(&self, head: &Tip) -> Option<f64> {
        let header = self.store.chain_store().get_block_header(&head.last_block_hash).ok()?;
        let lag = self.clock.now_utc() - header.timestamp();
        Some(lag.as_seconds_f64().max(0.0))
    }

    /// The archive's block head, or `None` when nothing follows the bucket or the head
    /// cannot be read within a reporting period.
    async fn cloud_block_head(&mut self) -> Option<BlockHeight> {
        let cloud_storage = self.cloud_storage.clone()?;
        let read = cloud_storage.get_cloud_block_head();
        match bounded_head_read(&self.clock, self.period, read).await {
            Ok(height) => {
                if self.last_bucket_warning.take().is_some() {
                    tracing::info!(target: "cloud_archival", height, "the bucket's block head is readable again");
                }
                Some(height)
            }
            Err(error) => {
                let now = self.clock.now();
                if should_warn(&mut self.last_bucket_warning, now) {
                    tracing::warn!(target: "cloud_archival", ?error, "cannot read the bucket's block head");
                }
                None
            }
        }
    }

    /// The reader's sync status, `None` when following but the bucket's head is unknown.
    fn sync_status(
        &self,
        reader_height: BlockHeight,
        cloud_height: Option<BlockHeight>,
    ) -> Option<SyncStatus> {
        let Some(cloud_storage) = &self.cloud_storage else {
            return Some(SyncStatus::NoSync);
        };
        Some(following_sync_status(reader_height, cloud_height?, cloud_storage.batch_size()))
    }

    /// The process's CPU use in percent and its resident memory in bytes.
    fn process_usage(&mut self) -> (f32, u64) {
        let Some(pid) = self.pid.filter(|pid| self.sys.refresh_process(*pid)) else {
            return (0.0, 0);
        };
        let Some(process) = self.sys.process(pid) else {
            return (0.0, 0);
        };
        // `memory` is in KiB in this version of sysinfo.
        (process.cpu_usage(), process.memory() * 1024)
    }
}

/// Waits for `read` for at most `timeout`.
async fn bounded_head_read(
    clock: &Clock,
    timeout: Duration,
    read: impl Future<Output = Result<Option<BlockHeight>, CloudRetrievalError>>,
) -> Result<BlockHeight, BucketHeadError> {
    match select(pin!(read), pin!(clock.sleep(timeout))).await {
        Either::Left((Ok(Some(height)), _)) => Ok(height),
        Either::Left((Ok(None), _)) => Err(BucketHeadError::NoHead),
        Either::Left((Err(error), _)) => Err(BucketHeadError::ReadFailed(error)),
        Either::Right(((), _)) => Err(BucketHeadError::TimedOut),
    }
}

/// Whether a warning is due at `now`, recording it in `last_warning` when it is.
fn should_warn(last_warning: &mut Option<Instant>, now: Instant) -> bool {
    if last_warning.is_some_and(|last| now - last < BUCKET_WARNING_PERIOD) {
        return false;
    }
    *last_warning = Some(now);
    true
}

/// `NoSync` while the reader is at most one window behind the bucket, which is where a
/// reader keeping up spends its time: waiting for, or taking, the window being written.
fn following_sync_status(
    reader_height: BlockHeight,
    cloud_height: BlockHeight,
    batch_size: u32,
) -> SyncStatus {
    let next_window_end = compute_next_batch(reader_height, batch_size).end();
    if cloud_height <= next_window_end {
        return SyncStatus::NoSync;
    }
    SyncStatus::BlockSync {
        start_height: reader_height,
        current_height: reader_height,
        highest_height: cloud_height,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BUCKET_WARNING_PERIOD, BucketHeadError, bounded_head_read, following_sync_status,
        should_warn,
    };
    use crate::SyncStatus;
    use futures::FutureExt;
    use near_async::time::{Duration, FakeClock};
    use std::pin::pin;

    fn is_syncing(reader_height: u64, cloud_height: u64) -> bool {
        matches!(
            following_sync_status(reader_height, cloud_height, 32),
            SyncStatus::BlockSync { .. }
        )
    }

    #[test]
    fn test_following_sync_status() {
        // At the bucket's head, or behind it.
        assert!(!is_syncing(63, 63));
        assert!(!is_syncing(63, 50));
        // One window behind, the one the writer is writing or the reader is taking.
        assert!(!is_syncing(63, 95));
        assert!(is_syncing(63, 96));
        assert!(is_syncing(63, 127));
        // A reader head inside a window, as after a bootstrap that ends mid-batch: the
        // next window runs to the end of the current one.
        assert!(!is_syncing(70, 95));
        assert!(is_syncing(70, 96));
    }

    #[test]
    fn test_bounded_head_read() {
        let fake_clock = FakeClock::default();
        let clock = fake_clock.clock();
        let timeout = Duration::seconds(10);

        let read = bounded_head_read(&clock, timeout, async { Ok(Some(5)) });
        assert!(matches!(read.now_or_never(), Some(Ok(5))));
        let read = bounded_head_read(&clock, timeout, async { Ok(None) });
        assert!(matches!(read.now_or_never(), Some(Err(BucketHeadError::NoHead))));

        // A read that never answers gives way once the timeout passes, and not before.
        let mut read = pin!(bounded_head_read(&clock, timeout, futures::future::pending()));
        assert!(read.as_mut().now_or_never().is_none());
        fake_clock.advance(timeout - Duration::milliseconds(1));
        assert!(read.as_mut().now_or_never().is_none());
        fake_clock.advance(Duration::milliseconds(1));
        assert!(matches!(read.as_mut().now_or_never(), Some(Err(BucketHeadError::TimedOut))));
    }

    #[test]
    fn test_should_warn() {
        let fake_clock = FakeClock::default();
        let clock = fake_clock.clock();
        let mut last_warning = None;
        assert!(should_warn(&mut last_warning, clock.now()));
        fake_clock.advance(BUCKET_WARNING_PERIOD - Duration::seconds(1));
        assert!(!should_warn(&mut last_warning, clock.now()));
        fake_clock.advance(Duration::seconds(1));
        assert!(should_warn(&mut last_warning, clock.now()));
        assert!(!should_warn(&mut last_warning, clock.now()));
    }
}
