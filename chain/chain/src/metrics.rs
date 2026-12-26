use itertools::Itertools;
use near_o11y::metrics::{
    Gauge, Histogram, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    exponential_buckets, try_create_gauge, try_create_histogram, try_create_histogram_vec,
    try_create_histogram_with_buckets, try_create_int_counter, try_create_int_counter_vec,
    try_create_int_gauge, try_create_int_gauge_vec,
};
use near_primitives::shard_layout::ShardUId;
use std::sync::LazyLock;

/// Exponential buckets for both negative and positive values.
fn two_sided_exponential_buckets(start: f64, factor: f64, count: usize) -> Vec<f64> {
    let positive_buckets = exponential_buckets(start, factor, count).unwrap();
    let negative_buckets = positive_buckets.clone().into_iter().map(|x| -x).rev().collect_vec();
    let mut buckets = negative_buckets;
    buckets.push(0.0);
    buckets.extend(positive_buckets);
    buckets
}

pub static BLOCK_PROCESSING_ATTEMPTS_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_block_processing_attempts_total",
        "Total number of block processing attempts. The most common reason for aborting block processing is missing chunks",
    )
    .unwrap()
});
pub static BLOCK_PROCESSED_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter("near_block_processed_total", "Total number of blocks processed")
        .unwrap()
});
pub static BLOCK_PROCESSING_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_block_processing_time",
        "Time taken to process blocks successfully, from when a block is ready to be processed till when the processing is finished. Measures only the time taken by the successful attempts of block processing",
        exponential_buckets(0.001, 1.6, 20).unwrap()
    ).unwrap()
});
pub static OPTIMISTIC_BLOCK_PROCESSING_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_optimistic_block_processing_time",
        "Time taken to process optimistic blocks successfully, from when a block is ready to be processed till when the processing is finished. Measures only the time taken by the successful attempts of block processing",
        exponential_buckets(0.001, 1.6, 20).unwrap()
    ).unwrap()
});
pub static BLOCK_PREPROCESSING_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram("near_block_preprocessing_time", "Time taken to preprocess blocks, only include the time when the preprocessing is successful")
        .unwrap()
});
pub static BLOCK_POSTPROCESSING_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram("near_block_postprocessing_time", "Time taken to postprocess blocks")
        .unwrap()
});
pub static BLOCK_HEIGHT_HEAD: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge("near_block_height_head", "Height of the current head of the blockchain")
        .unwrap()
});
/// Wall clock now minus the block producer's timestamp of the latest processed block.
/// Updated on every head change (after block and chunks are fully applied).
pub static HEAD_LAG_SECONDS: LazyLock<Gauge> = LazyLock::new(|| {
    try_create_gauge(
        "near_head_lag_seconds",
        "Seconds between wall clock and the latest block timestamp",
    )
    .unwrap()
});
/// Same value as HEAD_LAG_SECONDS but as a histogram.
pub static HEAD_LAG_SECONDS_HIST: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_head_lag_seconds_hist",
        "Distribution of seconds between wall clock and the latest block timestamp",
        vec![0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0],
    )
    .unwrap()
});
pub static BLOCK_ORDINAL_HEAD: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge("near_block_ordinal_head", "Ordinal of the current head of the blockchain")
        .unwrap()
});
pub static BLOCK_HEIGHT_SPICE_EXECUTION_HEAD: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_block_height_spice_execution_head",
        "Height of the latest executed block of the blockchain",
    )
    .unwrap()
});
pub static BLOCK_SPICE_UNCERTIFIED_CHUNKS: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_block_spice_uncertified_chunks",
        "Number of chunks awaiting certification",
    )
    .unwrap()
});
pub static SPICE_CERTIFICATION_LAG: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_spice_certification_lag",
        "Height distance from the chain head to the oldest block with uncertified chunks, 0 when \
         nothing older awaits certification",
    )
    .unwrap()
});
pub static SPICE_PRE_ACTIVATION_MESSAGES_DROPPED: LazyLock<IntCounterVec> = LazyLock::new(|| {
    try_create_int_counter_vec(
        "near_spice_pre_activation_messages_dropped_total",
        "Number of spice messages dropped because spice is not active for them, either \
         because the block they reference is not a spice block or because that block \
         could not be resolved, by message kind",
        &["kind"],
    )
    .unwrap()
});
pub static SPICE_PRE_ACTIVATION_REQUEST_ENTRIES_DROPPED: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        try_create_int_counter_vec(
            "near_spice_pre_activation_request_entries_dropped_total",
            "Number of entries of batched spice messages dropped because spice is not active \
             for the block they reference, by message kind. The rest of the message is still \
             processed, so these are entries rather than messages",
            &["kind"],
        )
        .unwrap()
    });
pub static VALIDATOR_AMOUNT_STAKED: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_validators_stake_total",
        "The total stake of all active validators during the last block",
    )
    .unwrap()
});
pub static VALIDATOR_ACTIVE_TOTAL: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_validator_active_total",
        "The total number of chunk producers active after last block (DEPRECATED: use near_validator_chunk_producers_total instead)",
    )
    .unwrap()
});
pub static VALIDATOR_CHUNK_PRODUCERS_TOTAL: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_validator_chunk_producers_total",
        "The total number of chunk producers active after last block",
    )
    .unwrap()
});
pub static VALIDATOR_BLOCK_PRODUCERS_TOTAL: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_validator_block_producers_total",
        "The total number of block producers active after last block",
    )
    .unwrap()
});
pub static VALIDATOR_CHUNK_VALIDATORS_TOTAL: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_validator_chunk_validators_total",
        "The total number of chunk validators active after last block",
    )
    .unwrap()
});
pub static NUM_ORPHANS: LazyLock<IntGauge> =
    LazyLock::new(|| try_create_int_gauge("near_num_orphans", "Number of orphan blocks.").unwrap());
pub static NUM_OPTIMISTIC_ORPHANS: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge("near_num_optimistic_orphans", "Number of optimistic orphan blocks.")
        .unwrap()
});
pub static NUM_PENDING_BLOCKS: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_num_pending_blocks",
        "Number of blocks pending execution due to optimistic blocks in processing.",
    )
    .unwrap()
});
pub static BLOCK_PENDING_EXECUTION_DELAY: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_block_pending_execution_delay",
        "Time taken for a block to wait in pending execution pool",
        exponential_buckets(0.001, 1.6, 20).unwrap(),
    )
    .unwrap()
});
pub static HEADER_HEAD_HEIGHT: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge("near_header_head_height", "Height of the header head").unwrap()
});
pub static BOOT_TIME_SECONDS: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_boot_time_seconds",
        "Unix timestamp in seconds of the moment the client was started",
    )
    .unwrap()
});
pub static TAIL_HEIGHT: LazyLock<IntGauge> =
    LazyLock::new(|| try_create_int_gauge("near_tail_height", "Height of tail").unwrap());
pub static CHUNK_TAIL_HEIGHT: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge("near_chunk_tail_height", "Height of chunk tail").unwrap()
});
pub static FORK_TAIL_HEIGHT: LazyLock<IntGauge> =
    LazyLock::new(|| try_create_int_gauge("near_fork_tail_height", "Height of fork tail").unwrap());
pub static GC_STOP_HEIGHT: LazyLock<IntGauge> =
    LazyLock::new(|| try_create_int_gauge("near_gc_stop_height", "Target height of gc").unwrap());
pub static CHUNK_RECEIVED_DELAY: LazyLock<HistogramVec> = LazyLock::new(|| {
    try_create_histogram_vec(
        "near_chunk_receive_delay_seconds",
        "Delay between requesting and receiving a chunk.",
        &["shard_id"],
        Some(exponential_buckets(0.001, 1.6, 20).unwrap()),
    )
    .unwrap()
});
pub static BLOCK_ORPHANED_DELAY: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram("near_block_orphaned_delay", "How long blocks stay in the orphan pool")
        .unwrap()
});
pub static OPTIMISTIC_BLOCK_READINESS_GAP: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_optimistic_block_readiness_gap",
        "Gap between the optimistic block readiness and receiving full block",
        two_sided_exponential_buckets(0.001, 1.6, 20),
    )
    .unwrap()
});
pub static OPTIMISTIC_BLOCK_PROCESSED_GAP: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_optimistic_block_processed_gap",
        "Gap between the end of optimistic block processing and receiving full block",
        two_sided_exponential_buckets(0.001, 1.6, 20),
    )
    .unwrap()
});
pub static BLOCK_MISSING_CHUNKS_DELAY: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_block_missing_chunks_delay",
        "How long blocks stay in the missing chunks pool",
        exponential_buckets(0.001, 1.6, 20).unwrap(),
    )
    .unwrap()
});
pub static BLOCK_APPROVAL_DELAY: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_block_approval_delay",
        "How long block with chunks is waiting for approval",
        exponential_buckets(0.001, 1.6, 20).unwrap(),
    )
    .unwrap()
});
pub static STATE_PART_ELAPSED: LazyLock<HistogramVec> = LazyLock::new(|| {
    try_create_histogram_vec(
        "near_state_part_elapsed_sec",
        "Time needed to create a state part",
        &["shard_id"],
        Some(exponential_buckets(0.001, 1.6, 20).unwrap()),
    )
    .unwrap()
});
pub static STATE_PART_CACHE_HIT: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_state_part_cache_hit",
        "Total number of state parts served from db cache",
    )
    .unwrap()
});
pub static STATE_PART_CACHE_MISS: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_state_part_cache_miss",
        "Total number of state parts built on-demand",
    )
    .unwrap()
});
pub static NUM_INVALID_BLOCKS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    try_create_int_gauge_vec("near_num_invalid_blocks", "Number of invalid blocks", &["error"])
        .unwrap()
});
pub static NUM_INVALID_OPTIMISTIC_BLOCKS: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_num_invalid_optimistic_blocks",
        "Number of invalid optimistic blocks",
    )
    .unwrap()
});
pub static NUM_DROPPED_OPTIMISTIC_BLOCKS_BECAUSE_OF_PROCESSED_HEIGHT: LazyLock<IntCounter> =
    LazyLock::new(|| {
        try_create_int_counter(
            "near_num_dropped_optimistic_blocks_because_of_processed_height",
            "Number of optimistic blocks dropped because the height was already processed with a full block",
        )
        .unwrap()
    });
pub static NUM_FAILED_OPTIMISTIC_BLOCKS: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_num_failed_optimistic_blocks",
        "Number of optimistic blocks which failed to be processed",
    )
    .unwrap()
});
pub static NUM_FAILED_OPTIMISTIC_BLOCK_APPLIES: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_num_failed_optimistic_block_applies",
        "Number of per-shard optimistic apply tasks that returned an error",
    )
    .unwrap()
});
pub(crate) static SCHEDULED_CATCHUP_BLOCK: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_catchup_scheduled_block_height",
        "Tracks the progress of blocks catching up",
    )
    .unwrap()
});
pub(crate) static LARGEST_TARGET_HEIGHT: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_largest_target_height",
        "The largest height for which we sent an approval (or skip)",
    )
    .unwrap()
});
pub(crate) static LARGEST_THRESHOLD_HEIGHT: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_largest_threshold_height",
        "The largest height where we got enough approvals",
    )
    .unwrap()
});
pub(crate) static LARGEST_APPROVAL_HEIGHT: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_largest_approval_height",
        "The largest height for which we've got at least one approval",
    )
    .unwrap()
});
pub(crate) static LARGEST_FINAL_HEIGHT: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_largest_final_height",
        "Largest height for which we saw a block containing 1/2 endorsements in it",
    )
    .unwrap()
});

pub(crate) static SHARD_LAYOUT_VERSION: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_shard_layout_version",
        "The version of the shard layout of the current head.",
    )
    .unwrap()
});

pub(crate) static SHARD_LAYOUT_NUM_SHARDS: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_shard_layout_num_shards",
        "The number of shards in the shard layout of the current head.",
    )
    .unwrap()
});

pub(crate) static DYNAMIC_RESHARDING_VALIDATION_FAILURES: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        try_create_int_counter_vec(
            "near_dynamic_resharding_validation_failures_total",
            "Number of validation failures of dynamic resharding fields in received headers: \
             'chunk_header' - proposed_split mismatch, 'block_header' - shard_split mismatch. \
             A non-zero value indicates a malicious peer or, worse, non-determinism in the \
             trie split computation.",
            &["kind"],
        )
        .unwrap()
    });

pub(crate) static BLOCKS_DELAY_TRACKER_ENTRIES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    try_create_int_gauge_vec(
        "near_blocks_delay_tracker_entries",
        "Number of entries the blocks delay tracker holds, by map.",
        &["map"],
    )
    .unwrap()
});

pub(crate) static BLOCKS_DELAY_TRACKER_REFUSED_BLOCKS: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        try_create_int_counter_vec(
            "near_blocks_delay_tracker_refused_blocks_total",
            "Number of blocks the delay tracker did not record, by reason.",
            &["reason"],
        )
        .unwrap()
    });

pub(crate) static BLOCKS_DELAY_TRACKER_MISSING_ENTRIES: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        try_create_int_counter_vec(
            "near_blocks_delay_tracker_missing_entries_total",
            "Number of marks for a block the delay tracker does not hold, by mark.",
            &["mark"],
        )
        .unwrap()
    });

/// Values of the `near_resharding_status` gauge.
#[derive(Clone, Copy)]
pub(crate) enum ReshardingStatus {
    /// Resharding was cancelled before completing (e.g. node shutdown or the
    /// children shards are no longer tracked).
    Cancelled = -2,
    /// Resharding failed (at any stage).
    Failed = -1,
    /// Resharding event received, waiting for the resharding block to become final.
    Scheduled = 1,
    /// Splitting the parent shard's flat storage.
    SplittingFlatStorage = 2,
    /// Children shards' flat storage catch-up.
    CatchingUp = 3,
    /// Resharding the trie state (State column).
    ReshardingTrieState = 4,
    /// Resharding successfully completed.
    Done = 5,
}

pub(crate) static RESHARDING_STATUS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    try_create_int_gauge_vec(
        "near_resharding_status",
        "Overall status of a resharding event for the parent shard: -2 - cancelled, \
         -1 - failed, 1 - scheduled, 2 - splitting flat storage, \
         3 - flat storage catch-up, 4 - resharding trie state, 5 - done. \
         No series is exported while no resharding has been scheduled for the shard.",
        &["shard_uid"],
    )
    .unwrap()
});

pub(crate) fn set_resharding_status(parent_shard_uid: &ShardUId, status: ReshardingStatus) {
    RESHARDING_STATUS.with_label_values(&[&parent_shard_uid.to_string()]).set(status as i64);
}

pub(crate) fn clear_resharding_status(parent_shard_uid: &ShardUId) {
    let _ = RESHARDING_STATUS.remove_label_values(&[&parent_shard_uid.to_string()]);
}

pub(crate) static RESHARDING_START_TIMESTAMP: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    try_create_int_gauge_vec(
        "near_resharding_start_timestamp_seconds",
        "Unix timestamp of when the resharding of the parent shard started executing",
        &["shard_uid"],
    )
    .unwrap()
});

pub(crate) static RESHARDING_TOTAL_DURATION: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    try_create_int_gauge_vec(
        "near_resharding_total_duration_seconds",
        "Total wall time of the resharding of the parent shard, from execution start \
         to trie state resharding completion",
        &["shard_uid"],
    )
    .unwrap()
});

pub(crate) static RESHARDING_MEMTRIE_SPLIT_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_resharding_memtrie_split_duration_seconds",
        "Time taken by the synchronous memtrie split at the resharding boundary block; \
         this work is on the block-processing critical path",
        exponential_buckets(0.01, 2.0, 15).unwrap(),
    )
    .unwrap()
});

pub(crate) static APPLY_ALL_CHUNKS_TIME: LazyLock<HistogramVec> = LazyLock::new(|| {
    try_create_histogram_vec(
        "near_apply_all_chunks_time",
        "Time taken to apply all chunks in a block",
        &["block_type"],
        Some(exponential_buckets(0.001, 1.6, 20).unwrap()),
    )
    .unwrap()
});

pub(crate) static APPLY_CHUNK_RESULTS_CACHE_HITS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    try_create_int_counter_vec(
        "near_apply_chunk_results_cache_hits",
        "Total number of apply chunk result cache hits",
        &["shard_id"],
    )
    .unwrap()
});

pub(crate) static APPLY_CHUNK_RESULTS_CACHE_MISSES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    try_create_int_counter_vec(
        "near_apply_chunk_results_cache_misses",
        "Total number of apply chunk result cache misses",
        &["shard_id"],
    )
    .unwrap()
});

pub(crate) static STATE_TRANSITION_DATA_GC_TOTAL_ENTRIES: LazyLock<IntGauge> =
    LazyLock::new(|| {
        try_create_int_gauge(
            "near_state_transition_data_gc_total_entries",
            "Number of entries in state transaction data store column",
        )
        .unwrap()
    });

pub(crate) static STATE_TRANSITION_DATA_GC_CLEARED_ENTRIES: LazyLock<IntCounter> =
    LazyLock::new(|| {
        try_create_int_counter(
            "near_state_transition_data_gc_cleared_entries",
            "Time taken to do garbage collection of state transaction data",
        )
        .unwrap()
    });

pub(crate) static STATE_TRANSITION_DATA_GC_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_state_transition_data_gc_time",
        "Time taken to do garbage collection of state transaction data",
        // This is relatively not important metrics we are adding only just in case for ease
        // of debugging, so we only use small amounts of buckets to reduce it's impact on total
        // size of all metrics.
        // Generally since gc runs each second we want state transition data gc to take less than
        // that.
        vec![0.100, 0.5, 1.0, 5.0],
    )
    .unwrap()
});

pub(crate) static WITNESSES_GC_TOTAL_ENTRIES: LazyLock<IntGauge> = LazyLock::new(|| {
    try_create_int_gauge(
        "near_witnesses_gc_total_entries",
        "Number of entries in witnesses store column",
    )
    .unwrap()
});

pub(crate) static WITNESSES_GC_CLEARED_ENTRIES: LazyLock<IntCounter> = LazyLock::new(|| {
    try_create_int_counter(
        "near_witnesses_gc_cleared_entries",
        "Number of witness entries cleared by garbage collection",
    )
    .unwrap()
});

pub(crate) static WITNESSES_GC_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_witnesses_gc_time",
        "Time taken to do garbage collection of witnesses data",
        vec![0.100, 0.5, 1.0, 5.0],
    )
    .unwrap()
});

pub(crate) static CHAIN_VALIDITY_PERIOD_CHECK_DELAY: LazyLock<Histogram> = LazyLock::new(|| {
    try_create_histogram_with_buckets(
        "near_chain_validity_period_check_delay",
        "how far back in the past is the validity period we're checking (not 100% precise!)",
        vec![5.0, 10.0, 20.0, 40.0, 60.0, 120.0, 180.0],
    )
    .unwrap()
});

pub static ANCHORED_CHUNK_PRODUCER_LOOKUP_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    try_create_int_counter_vec(
        "near_anchored_chunk_producer_lookup_total",
        "Anchored chunk-producer lookups during V2 validation, for chunk headers, state \
         witnesses and contract-distribution messages. `message_type` is `chunk`, `witness`, \
         `contract_accesses`, or `contract_deploys`. `result` is `hit` (producer returned), \
         `miss_anchor_block` \
         (grandparent anchor not yet processed, node is two or more blocks behind, message \
         dropped), `miss_db_entry` (anchor known but DBCol::ChunkProducers entry absent, also \
         dropped; a persistent non-zero rate signals a writer bug), or `error` (other \
         EpochError).",
        &["shard_id", "message_type", "result"],
    )
    .unwrap()
});

#[cfg(test)]
mod tests {
    use super::{
        RESHARDING_STATUS, ReshardingStatus, clear_resharding_status, set_resharding_status,
    };
    use near_store::ShardUId;

    #[test]
    fn clear_resharding_status_removes_scheduled_series() {
        let shard_uid = ShardUId { version: 3, shard_id: 9999 };
        set_resharding_status(&shard_uid, ReshardingStatus::Scheduled);
        assert_eq!(
            RESHARDING_STATUS.with_label_values(&[&shard_uid.to_string()]).get(),
            ReshardingStatus::Scheduled as i64
        );

        clear_resharding_status(&shard_uid);
        assert_eq!(RESHARDING_STATUS.with_label_values(&[&shard_uid.to_string()]).get(), 0);
    }
}
