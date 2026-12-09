//! Chain Client Configuration
use crate::MutableConfigValue;
use bytesize::ByteSize;
#[cfg(feature = "schemars")]
use near_parameters::view::Rational32SchemarsProvider;
use near_primitives::shard_layout::ShardUId;
use near_primitives::types::{
    AccountId, BlockHeight, BlockHeightDelta, Gas, NumBlocks, NumSeats, ShardId,
};
use near_primitives::version::Version;
use near_time::Duration;
#[cfg(feature = "schemars")]
use near_time::{DurationAsStdSchemaProvider, DurationSchemarsProvider};
use num_rational::Rational32;
use std::cmp::max;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

#[derive(Debug, Copy, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum LogSummaryStyle {
    #[serde(rename = "plain")]
    Plain,
    #[serde(rename = "colored")]
    Colored,
}

/// How far above the head a block can be and still be of interest. The client applies this
/// bound when deciding whether to accept an incoming block while syncing, and the blocks delay
/// tracker applies it when deciding whether to record one.
pub const BLOCK_HORIZON: BlockHeightDelta = 500;

/// Minimum number of epochs for which we keep store data
pub const MIN_GC_NUM_EPOCHS_TO_KEEP: u64 = 3;

/// Default number of epochs for which we keep store data
pub const DEFAULT_GC_NUM_EPOCHS_TO_KEEP: u64 = 5;

/// We haven't observed meaningful gains from higher compression levels. Even `-5` produced a result close to
/// levels 1–3. Therefore we keep 1 as the default.
pub const DEFAULT_STATE_PARTS_COMPRESSION_LEVEL: i32 = 1;

/// Describes the expected behavior of the node regarding shard tracking.
/// If the node is an active validator, it will also track the shards it is responsible for as a validator.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum TrackedShardsConfig {
    /// Tracks no shards (light client).
    NoShards,
    /// Tracks arbitrary shards.
    Shards(Vec<ShardUId>),
    /// Tracks all shards.
    AllShards,
    /// Tracks shards that are assigned to given validator account.
    ShadowValidator(AccountId),
    /// Rotate between these sets of tracked shards.
    /// Used to simulate the behavior of chunk only producers without staking tokens.
    Schedule(Vec<Vec<ShardId>>),
    /// Tracks shards that contain one of the given account.
    Accounts(Vec<AccountId>),
}

impl TrackedShardsConfig {
    pub fn new_empty() -> Self {
        TrackedShardsConfig::NoShards
    }

    pub fn tracks_all_shards(&self) -> bool {
        matches!(self, TrackedShardsConfig::AllShards)
    }

    pub fn tracks_non_empty_subset_of_shards(&self) -> bool {
        match self {
            TrackedShardsConfig::AllShards => true,
            TrackedShardsConfig::Shards(shards) => !shards.is_empty(),
            TrackedShardsConfig::NoShards
            // The variants below do not guarantee that at least one shard will be continuously tracked.
            | TrackedShardsConfig::Accounts(_)
            | TrackedShardsConfig::Schedule(_)
            | TrackedShardsConfig::ShadowValidator(_) => false,
        }
    }

    pub fn tracks_any_account(&self) -> bool {
        if let TrackedShardsConfig::Accounts(accounts) = &self {
            return !accounts.is_empty();
        }
        false
    }

    pub fn is_rpc(&self) -> bool {
        match self {
            TrackedShardsConfig::NoShards | TrackedShardsConfig::ShadowValidator(_) => false,
            _ => true,
        }
    }

    /// For backward compatibility, we support `tracked_shards`, `tracked_shard_schedule`,
    /// `tracked_shadow_validator`, and `tracked_accounts` as separate configuration fields,
    /// in that order of priority.
    pub fn from_deprecated_config_values(
        tracked_shards: &Option<Vec<ShardId>>,
        tracked_shard_schedule: &Option<Vec<Vec<ShardId>>>,
        tracked_shadow_validator: &Option<AccountId>,
        tracked_accounts: &Option<Vec<AccountId>>,
    ) -> Self {
        if let Some(tracked_shards) = tracked_shards {
            // Historically, a non-empty `tracked_shards` list indicated tracking all shards, regardless of its contents.
            // For more details, see https://github.com/near/nearcore/pull/4668.
            if !tracked_shards.is_empty() {
                return TrackedShardsConfig::AllShards;
            }
        }
        if let Some(tracked_shard_schedule) = tracked_shard_schedule {
            if !tracked_shard_schedule.is_empty() {
                return TrackedShardsConfig::Schedule(tracked_shard_schedule.clone());
            }
        }
        if let Some(validator_id) = tracked_shadow_validator {
            return TrackedShardsConfig::ShadowValidator(validator_id.clone());
        }
        if let Some(accounts) = tracked_accounts {
            return TrackedShardsConfig::Accounts(accounts.clone());
        }
        TrackedShardsConfig::NoShards
    }
}

/// Configuration for garbage collection.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct GCConfig {
    /// Maximum number of blocks to garbage collect at every garbage collection
    /// call.
    pub gc_blocks_limit: NumBlocks,

    /// Maximum number of height to go through at each garbage collection step
    /// when cleaning forks during garbage collection.
    pub gc_fork_clean_step: u64,

    /// Number of epochs for which we keep store data.
    pub gc_num_epochs_to_keep: u64,

    /// How often gc should be run
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    pub gc_step_period: Duration,
}

impl Default for GCConfig {
    // Garbage Collection should be faster than the block production. As a rule
    // o thumb it should be set to be two times faster, plus a small margin. At
    // the current min block time of 600ms that means 2 blocks per 500ms.
    fn default() -> Self {
        Self {
            gc_blocks_limit: 2,
            gc_fork_clean_step: 100,
            gc_num_epochs_to_keep: DEFAULT_GC_NUM_EPOCHS_TO_KEEP,
            gc_step_period: Duration::milliseconds(500),
        }
    }
}

impl GCConfig {
    pub fn gc_num_epochs_to_keep(&self) -> u64 {
        max(MIN_GC_NUM_EPOCHS_TO_KEEP, self.gc_num_epochs_to_keep)
    }
}

/// Supported external storage backends and their minimal config.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum ExternalStorageLocation {
    S3 {
        /// Location on S3.
        bucket: String,
        /// Data may only be available in certain locations.
        region: String,
    },
    /// Local filesystem root for storing data.
    Filesystem { root_dir: PathBuf },
    /// Google Cloud Storage bucket name.
    GCS { bucket: String },
}

fn default_state_parts_compression_level() -> i32 {
    DEFAULT_STATE_PARTS_COMPRESSION_LEVEL
}

pub fn default_archival_writer_polling_interval() -> Duration {
    Duration::seconds(5)
}

/// The reader is allowed to lag the chain, and it polls only while it has nothing to
/// pull.
pub fn default_archival_reader_polling_interval() -> Duration {
    Duration::seconds(5)
}

pub fn default_archival_writer_catch_up_throttle() -> Duration {
    // GCS allows about one mutation per second on a single object, and the writer
    // rewrites the cloud heads once per batch.
    // TODO(cloud_archival): consider a faster catch-up, rewriting the heads less
    // often, or waiting per head object against its own last write.
    Duration::milliseconds(1100)
}

pub fn default_snapshot_every_n_epochs() -> u64 {
    10
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CloudArchivalReaderConfig {
    /// Interval at which the reader checks the bucket for data past its own head.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    #[serde(default = "default_archival_reader_polling_interval")]
    pub polling_interval: Duration,
}

impl Default for CloudArchivalReaderConfig {
    fn default() -> Self {
        Self { polling_interval: default_archival_reader_polling_interval() }
    }
}

/// Configuration for a cloud-based archival writer. If this config is present, the writer is enabled and
/// writes chunk-related data based on the tracked shards. This config also controls additional archival
/// behavior such as block data and polling interval.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CloudArchivalWriterConfig {
    /// Determines whether block-related data should be written to cloud storage.
    #[serde(default)]
    pub archive_block_data: bool,

    /// Interval at which the system checks for new blocks or chunks to archive.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    #[serde(default = "default_archival_writer_polling_interval")]
    pub polling_interval: Duration,

    /// Delay between consecutive batches while the writer is catching up, pacing
    /// how fast it uploads to the storage backend.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    #[serde(default = "default_archival_writer_catch_up_throttle")]
    pub catch_up_throttle: Duration,

    /// Cadence of state snapshots, in epochs. Higher values reduce bucket cost at
    /// the expense of potentially longer delta replay during reader bootstrap.
    #[serde(default = "default_snapshot_every_n_epochs")]
    pub snapshot_every_n_epochs: u64,
}

impl Default for CloudArchivalWriterConfig {
    fn default() -> Self {
        Self {
            archive_block_data: false,
            polling_interval: default_archival_writer_polling_interval(),
            catch_up_throttle: default_archival_writer_catch_up_throttle(),
            snapshot_every_n_epochs: default_snapshot_every_n_epochs(),
        }
    }
}

/// A handle that allows the main process to interrupt other.
#[derive(Clone, Debug)]
pub struct InterruptHandle {
    keep_going: Arc<AtomicBool>,
}

impl InterruptHandle {
    pub fn new() -> Self {
        Self { keep_going: Arc::new(AtomicBool::new(true)) }
    }

    pub fn is_cancelled(&self) -> bool {
        !self.get()
    }

    pub fn stop(&self) -> () {
        debug_assert!(!self.is_cancelled());
        self.set(false);
    }

    pub fn resume(&self) -> () {
        debug_assert!(self.is_cancelled());
        self.set(true);
    }

    fn get(&self) -> bool {
        self.keep_going.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn set(&self, keep_going: bool) -> () {
        self.keep_going.store(keep_going, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Configures how to dump state to external storage.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DumpConfig {
    /// Specifies where to write the obtained state parts.
    pub location: ExternalStorageLocation,
    /// Use in case a node that dumps state to the external storage
    /// gets in trouble.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart_dump_for_shards: Option<Vec<ShardId>>,
    /// How often to check if a new epoch has started.
    /// Feel free to set to `None`, defaults are sensible.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(default)]
    #[serde(with = "near_time::serde_opt_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<DurationAsStdSchemaProvider>"))]
    pub iteration_delay: Option<Duration>,
    /// Location of a json file with credentials allowing access to the bucket.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credentials_file: Option<PathBuf>,
}

/// Configures how to fetch state parts during state sync.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Default)]
pub enum SyncConfig {
    /// Syncs state from the peers without reading anything from external storage.
    #[default]
    Peers,
}

impl SyncConfig {
    /// Checks whether the object equals its default value.
    fn is_default(&self) -> bool {
        matches!(self, Self::Peers)
    }
}

#[derive(serde::Serialize, serde::Deserialize, Copy, Clone, Debug, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncConcurrency {
    /// Maximum number of "apply parts" tasks that can be performed in parallel.
    /// This is a very disk-heavy task and therefore we set this to a low limit,
    /// or else the rocksdb contention makes the whole server freeze up.
    pub apply: u8,
    /// Maximum number of "apply parts" tasks that can be performed in parallel
    /// during catchup. We set this to a very low value to avoid overloading the
    /// node while it is still performing normal tasks.
    pub apply_during_catchup: u8,
    /// Maximum number of outstanding requests for decentralized state sync.
    pub peer_downloads: u8,
    /// The maximum parallelism to use per shard. This is mostly for fairness, because
    /// the actual rate limiting is done by the TaskTrackers, but this is useful for
    /// balancing the shards a little.
    pub per_shard: u8,
}

impl Default for SyncConcurrency {
    fn default() -> Self {
        const NUM_CONCURRENT_REQUESTS_FOR_PEERS: u8 = 10;
        const NUM_CONCURRENT_REQUESTS_FOR_COMPUTATION: u8 = 4;
        const NUM_CONCURRENT_REQUESTS_FOR_COMPUTATION_DURING_CATCHUP: u8 = 1;
        const MAX_PARALLELISM_PER_SHARD_FOR_FAIRNESS: u8 = 6;
        Self {
            apply: NUM_CONCURRENT_REQUESTS_FOR_COMPUTATION,
            apply_during_catchup: NUM_CONCURRENT_REQUESTS_FOR_COMPUTATION_DURING_CATCHUP,
            peer_downloads: NUM_CONCURRENT_REQUESTS_FOR_PEERS,
            per_shard: MAX_PARALLELISM_PER_SHARD_FOR_FAIRNESS,
        }
    }
}

impl SyncConcurrency {
    fn is_default(&self) -> bool {
        PartialEq::eq(&Self::default(), self)
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateSyncConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    /// `none` value disables state dump to external storage.
    pub dump: Option<DumpConfig>,
    #[serde(skip_serializing_if = "SyncConfig::is_default", default = "SyncConfig::default")]
    pub sync: SyncConfig,
    #[serde(
        skip_serializing_if = "SyncConcurrency::is_default",
        default = "SyncConcurrency::default"
    )]
    pub concurrency: SyncConcurrency,
    /// Zstd compression level for state parts.
    #[serde(default = "default_state_parts_compression_level")]
    pub parts_compression_lvl: i32,
    /// A syncing node restarts from epoch sync when a verified height is more than
    /// `epoch_length + stale_sync_hash_threshold` blocks above its sync hash.
    /// During state sync the node can verify blocks only up to the end of the
    /// epoch after its sync hash's epoch, so networks with short epochs must set
    /// a lower value. Mainnet and testnet do not need to change it.
    #[serde(default = "default_stale_sync_hash_threshold")]
    pub stale_sync_hash_threshold: BlockHeightDelta,
}

impl Default for StateSyncConfig {
    fn default() -> Self {
        Self {
            dump: None,
            sync: SyncConfig::default(),
            concurrency: SyncConcurrency::default(),
            // The value the derived `Default` gave; nodes without a `state_sync` section use it.
            parts_compression_lvl: 0,
            stale_sync_hash_threshold: default_stale_sync_hash_threshold(),
        }
    }
}

/// Must be large enough to account for epoch stretching due to missing blocks
/// and finality delays. Epoch boundaries require `last_finalized_height + 3
/// >= estimated_next_epoch_start`, so with sparse block production, epochs
/// can extend beyond epoch_length. A 100-block threshold is safe because a
/// false positive would require 100+ blocks without finality, a catastrophic
/// consensus failure, not normal missing blocks.
fn default_stale_sync_hash_threshold() -> BlockHeightDelta {
    100
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EpochSyncConfig {
    /// Number of epochs behind the network head beyond which the node will use
    /// epoch sync instead of header sync. At the consumption site, this is
    /// multiplied by epoch_length to get the horizon in blocks.
    #[serde(default = "default_epoch_sync_horizon_num_epochs")]
    pub epoch_sync_horizon_num_epochs: u64,
    /// Timeout for epoch sync requests. The node will continue retrying indefinitely even
    /// if this timeout is exceeded.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    pub timeout_for_epoch_sync: Duration,
}

fn default_epoch_sync_horizon_num_epochs() -> u64 {
    2
}

impl Default for EpochSyncConfig {
    fn default() -> Self {
        Self {
            // Default to epoch sync if we're more than 2 epochs behind.
            // Note that in case we are not doing epoch sync, we would need to be within
            // the GC period (typically 5 epochs) to be able to do header sync.
            epoch_sync_horizon_num_epochs: default_epoch_sync_horizon_num_epochs(),
            timeout_for_epoch_sync: Duration::seconds(60),
        }
    }
}

// A handle that allows the main process to interrupt resharding if needed.
// This typically happens when the main process is interrupted.
#[derive(Clone, Debug)]
pub struct ReshardingHandle(pub InterruptHandle);

impl ReshardingHandle {
    pub fn new() -> Self {
        Self(InterruptHandle::new())
    }
}

/// Configuration for resharding.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct ReshardingConfig {
    /// The soft limit on the size of a single batch. The batch size can be
    /// decreased if resharding is consuming too many resources and interfering
    /// with regular node operation.
    #[cfg_attr(feature = "schemars", schemars(with = "ByteSizeSchemarsProvider"))]
    pub batch_size: ByteSize,

    /// The delay between writing batches to the db. The batch delay can be
    /// increased if resharding is consuming too many resources and interfering
    /// with regular node operation.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    pub batch_delay: Duration,

    /// The delay between attempts to start resharding while waiting for the
    /// state snapshot to become available.
    /// UNUSED in ReshardingV3.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    pub retry_delay: Duration,

    /// The delay between the resharding request is received and when the actor
    /// actually starts working on it. This delay should only be used in tests.
    /// UNUSED in ReshardingV3.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    pub initial_delay: Duration,

    /// The maximum time that the actor will wait for the snapshot to be ready,
    /// before starting resharding. Do not wait indefinitely since we want to
    /// report error early enough for the node maintainer to have time to recover.
    /// UNUSED in ReshardingV3.
    #[serde(with = "near_time::serde_duration_as_std")]
    #[cfg_attr(feature = "schemars", schemars(with = "DurationAsStdSchemaProvider"))]
    pub max_poll_time: Duration,

    /// The number of blocks applied in a single batch during shard catch up.
    /// This value can be decreased if resharding is consuming too many
    /// resources and interfering with regular node operation.
    pub catch_up_blocks: BlockHeightDelta,
}

impl Default for ReshardingConfig {
    fn default() -> Self {
        // Conservative default for a slower resharding that puts as little
        // extra load on the node as possible.
        Self {
            batch_size: ByteSize::kb(500),
            batch_delay: Duration::milliseconds(5),
            retry_delay: Duration::seconds(10),
            initial_delay: Duration::seconds(0),
            // The snapshot typically is available within a minute from the
            // epoch start. Set the default higher in case we need to wait for
            // state sync.
            max_poll_time: Duration::seconds(2 * 60 * 60), // 2 hours
            catch_up_blocks: 20,
        }
    }
}

impl ReshardingConfig {
    pub fn test() -> Self {
        Self { batch_delay: Duration::ZERO, ..ReshardingConfig::default() }
    }
}

pub fn default_header_sync_initial_timeout() -> Duration {
    Duration::seconds(10)
}

pub fn default_header_sync_progress_timeout() -> Duration {
    Duration::seconds(2)
}

pub fn default_header_sync_stall_ban_timeout() -> Duration {
    Duration::seconds(120)
}

pub fn default_block_request_timeout() -> Duration {
    Duration::seconds(60)
}

pub fn default_state_sync_p2p_timeout() -> Duration {
    Duration::seconds(10)
}

pub fn default_state_sync_retry_backoff() -> Duration {
    Duration::seconds(1)
}

pub fn default_chunk_wait_mult() -> Rational32 {
    Rational32::new(1, 3)
}

pub fn default_header_sync_expected_height_per_second() -> u64 {
    10
}

pub fn default_sync_check_period() -> Duration {
    Duration::seconds(10)
}

pub fn default_sync_max_block_requests() -> usize {
    10
}

pub fn default_sync_step_period() -> Duration {
    Duration::milliseconds(10)
}

pub fn default_sync_height_threshold() -> u64 {
    1
}

pub fn default_epoch_sync() -> Option<EpochSyncConfig> {
    Some(EpochSyncConfig::default())
}

pub fn default_view_client_threads() -> usize {
    4
}

pub fn default_chunk_validation_threads() -> usize {
    4
}

pub fn default_log_summary_period() -> Duration {
    Duration::seconds(10)
}

pub fn default_state_request_throttle_period() -> Duration {
    Duration::seconds(30)
}

pub fn default_state_requests_per_throttle_period() -> usize {
    30
}

pub fn default_state_request_server_threads() -> usize {
    default_view_client_threads()
}

pub fn default_trie_viewer_state_size_limit() -> Option<u64> {
    Some(50_000)
}

// Kept in sync with `near_runtime`'s `DEFAULT_VIEW_ACCESS_KEYS_LIMIT`.
pub fn default_view_access_keys_limit() -> u32 {
    100
}

pub fn default_transaction_pool_size_limit() -> Option<u64> {
    Some(100_000_000) // 100 MB.
}

pub fn default_transaction_pool_strict_nonce_ttl_blocks() -> BlockHeightDelta {
    64
}

pub fn default_tx_routing_height_horizon() -> BlockHeightDelta {
    4
}

pub fn default_enable_multiline_logging() -> Option<bool> {
    Some(true)
}

pub fn default_produce_chunk_add_transactions_time_limit() -> Option<Duration> {
    Some(Duration::milliseconds(200))
}

/// The share of the time limit for adding transactions to a chunk that ECCs may take.
pub fn default_ecc_time_share() -> Rational32 {
    Rational32::new(1, 2)
}

/// The share of the size limit of the transaction pool that ECCs may fill. Kept in sync with
/// `near_pool`'s `DEFAULT_ECC_SIZE_SHARE`.
pub fn default_ecc_pool_size_share() -> Rational32 {
    Rational32::new(1, 10)
}

/// Returns the default size of the OrphanStateWitnessPool, ie. the maximum number of
/// state-witnesses that can be accommodated in OrphanStateWitnessPool.
pub fn default_orphan_state_witness_pool_size() -> usize {
    // With 5 shards, a capacity of 25 witnesses allows to store 5 orphan witnesses per shard.
    25
}

/// Returns the default value for maximum data-size (bytes) for a state witness to be included in
/// the OrphanStateWitnessPool.
pub fn default_orphan_state_witness_max_size() -> ByteSize {
    ByteSize::mb(40)
}

/// Returns the default value for `enable_early_prepare_transactions`.
/// Enabled on nightly as it remains disabled in production builds, and CI will run both with
/// this enabled and disabled.
pub fn default_enable_early_prepare_transactions() -> bool {
    cfg!(feature = "nightly")
}

/// Returns the default value for `chunks_cache_height_horizon`.
/// A chunk is out of rear horizon if its height + chunks_cache_height_horizon < largest_seen_height.
pub fn default_chunks_cache_height_horizon() -> BlockHeightDelta {
    2
}

/// Config for the Chunk Distribution Network feature.
/// This allows nodes to push and pull chunks from a central stream.
/// The two benefits of this approach are: (1) less request/response traffic
/// on the peer-to-peer network and (2) lower latency for RPC nodes indexing the chain.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkDistributionNetworkConfig {
    pub enabled: bool,
    pub uris: ChunkDistributionUris,
}

/// URIs for the Chunk Distribution Network feature.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkDistributionUris {
    /// URI for pulling chunks from the stream.
    pub get: String,
    /// URI for publishing chunks to the stream.
    pub set: String,
}

#[derive(Default, Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
/// Configures whether the node checks the next or the next next epoch for network version compatibility.
pub enum ProtocolVersionCheckConfig {
    Next,
    #[default]
    NextNext,
}

/// Adversarial behavior of the node. Do not enable in production.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AdversarialMode {
    /// No adversarial behavior. The `adv_*` RPC methods are rejected.
    None,
    /// The `adv_*` RPC methods are accepted.
    Rpc,
}

/// ClientConfig where some fields can be updated at runtime.
#[derive(Clone, serde::Serialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ClientConfig {
    /// Version of the binary.
    pub version: Version,
    /// Chain id for status.
    pub chain_id: String,
    /// Listening rpc port for status.
    pub rpc_addr: Option<String>,
    /// Graceful shutdown at expected block height.
    pub expected_shutdown: MutableConfigValue<Option<BlockHeight>>,
    /// Duration to check for producing / skipping block.
    pub block_production_tracking_delay: MutableConfigValue<Duration>,
    /// Minimum duration before producing block.
    pub min_block_production_delay: MutableConfigValue<Duration>,
    /// Maximum wait for approvals before producing block.
    pub max_block_production_delay: MutableConfigValue<Duration>,
    /// Maximum duration before skipping given height.
    pub max_block_wait_delay: MutableConfigValue<Duration>,
    /// Multiplier for the wait time for all chunks to be received.
    pub chunk_wait_mult: MutableConfigValue<Rational32>,
    /// Skip waiting for sync (for testing or single node testnet).
    pub skip_sync_wait: bool,
    /// How often to check that we are not out of sync.
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub sync_check_period: Duration,
    /// While syncing, how long to check for each step.
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub sync_step_period: Duration,
    /// Sync height threshold: below this difference in height don't start syncing.
    pub sync_height_threshold: BlockHeightDelta,
    /// Maximum number of block requests to send to peers to sync
    pub sync_max_block_requests: usize,
    /// How much time to wait after initial header sync
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub header_sync_initial_timeout: Duration,
    /// How much time to wait after some progress is made in header sync
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub header_sync_progress_timeout: Duration,
    /// How much time to wait before banning a peer in header sync if sync is too slow
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub header_sync_stall_ban_timeout: Duration,
    /// Expected increase of header head height per second during header sync
    pub header_sync_expected_height_per_second: u64,
    /// How long to wait for a state sync block request response
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub block_request_timeout: Duration,
    /// How long to wait for a response from p2p state sync
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub state_sync_p2p_timeout: Duration,
    /// How long to wait after a failed state sync request
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub state_sync_retry_backoff: Duration,
    /// Minimum number of peers to start syncing.
    pub min_num_peers: usize,
    /// Period between logging summary information.
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub log_summary_period: Duration,
    /// Enable coloring of the logs
    pub log_summary_style: LogSummaryStyle,
    /// Produce empty blocks, use `false` for testing.
    pub produce_empty_blocks: bool,
    /// Epoch length.
    pub epoch_length: BlockHeightDelta,
    /// Number of block producer seats
    pub num_block_producer_seats: NumSeats,
    /// Time between check to perform catchup.
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub catchup_step_period: Duration,
    /// Time between checking to re-request chunks.
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    pub chunk_request_retry_period: Duration,
    /// Time between running doomslug timer.
    pub doomslug_step_period: MutableConfigValue<Duration>,
    /// Behind this horizon header fetch kicks in.
    pub block_header_fetch_horizon: BlockHeightDelta,
    /// Garbage collection configuration.
    pub gc: GCConfig,
    pub tracked_shards_config: TrackedShardsConfig,
    /// Not clear old data, set `true` for archive nodes.
    pub archive: bool,
    /// Configuration for a cloud-based archival writer. If this config is present, the writer is enabled and
    /// writes chunk-related data based on the tracked shards.
    pub cloud_archival_writer: Option<CloudArchivalWriterConfig>,
    /// save_trie_changes should be set to true iff
    /// - archive if false - non-archival nodes need trie changes to perform garbage collection
    /// - archive is true, cold_store is configured and migration to split_storage is finished - node
    /// working in split storage mode needs trie changes in order to do garbage collection on hot.
    pub save_trie_changes: bool,
    /// Whether to persist transaction outcomes to disk or not.
    pub save_tx_outcomes: bool,
    /// Whether to persist receipt-to-tx origin mappings to disk or not.
    pub save_receipt_to_tx: bool,
    /// Max `±window` accepted on `EXPERIMENTAL_receipt_to_tx` requests.
    /// Caps caller's `window`. Applies to pre-first-scan `CenterOut`
    /// against caller's literal hint; ancestor scans use
    /// `receipt_to_tx_max_hop_distance` instead. Operators raising this
    /// should also raise `receipt_to_tx_max_hop_distance` so backward reach
    /// matches caller's wider hint scope. Requests with `window` over this
    /// rejected with `WindowTooLarge`.
    pub receipt_to_tx_max_hint_window: BlockHeightDelta,
    /// Max block-distance ancestor scan walks per hop once any scan in
    /// walk refreshed `current_height`. Subsequent column-miss scans visit
    /// `h, h-1, ..., h-max_hop_distance` from most-recent scan-refreshed
    /// anchor, regardless of column hits between. Anchor included —
    /// same-shard local receipts execute in same block as producing
    /// outcome. Raise if cold archival traffic shows ancestor misses —
    /// gap = scan-refreshed anchor to producer-outcome height of receipt
    /// with missing column row (column hits don't reset anchor). Default
    /// 20 (matches `receipt_to_tx_max_hint_window`).
    pub receipt_to_tx_max_hop_distance: BlockHeightDelta,
    /// Per-request ceiling on outcome rows the `EXPERIMENTAL_receipt_to_tx`
    /// hint-fallback scanner reads across hops + shards. Caps cold-RocksDB
    /// worst case on unauthenticated public endpoint. Default 20_000.
    /// Operators serving cold archival traffic with deep walks or sparse
    /// outcomes may raise; benchmark first (see TODO in
    /// `view_client_actor.rs`). Mid-scan exhaustion fails with
    /// `BudgetExceeded { scanned, limit }`.
    pub receipt_to_tx_max_outcomes_per_request: u64,
    /// Whether to persist state changes on disk or not.
    pub save_state_changes: bool,
    /// Whether to persist partial chunk parts for untracked shards or not.
    pub save_untracked_partial_chunks_parts: bool,
    /// Number of threads for ViewClientActor pool.
    pub view_client_threads: usize,
    /// Number of threads for ChunkValidationActor pool.
    pub chunk_validation_threads: usize,
    /// Number of seconds between state requests for view client.
    /// Throttling window for state requests (headers and parts).
    #[cfg_attr(feature = "schemars", schemars(with = "DurationSchemarsProvider"))]
    #[serde(alias = "view_client_throttle_period")]
    pub state_request_throttle_period: Duration,
    /// Maximum number of state requests admitted per throttle period, per state request server
    /// thread. All the threads share one window, which admits this value times
    /// `state_request_server_threads` requests.
    #[serde(alias = "view_client_num_state_requests_per_throttle_period")]
    pub state_requests_per_throttle_period: usize,
    /// Number of threads for StateRequestActor pool.
    pub state_request_server_threads: usize,
    /// Upper bound of the byte size of contract state that is still viewable. None is no limit
    pub trie_viewer_state_size_limit: Option<u64>,
    /// Upper bound on the number of access keys returned by a `view_access_key_list`
    /// query.
    pub view_access_keys_limit: u32,
    /// Max burnt gas per view method.  If present, overrides value stored in
    /// genesis file.  The value only affects the RPCs without influencing the
    /// protocol thus changing it per-node doesn’t affect the blockchain.
    pub max_gas_burnt_view: Option<Gas>,
    /// Re-export storage layer statistics as prometheus metrics.
    pub enable_statistics_export: bool,
    /// Number of threads to execute background migration work in client.
    pub client_background_migration_threads: usize,
    /// Options for syncing state.
    pub state_sync: StateSyncConfig,
    /// Options for epoch sync.
    pub epoch_sync: EpochSyncConfig,
    /// Limit of the size of per-shard transaction pool measured in bytes. If not set, the size
    /// will be unbounded.
    pub transaction_pool_size_limit: Option<u64>,
    /// TTL in blocks for gapped strict-nonce transactions in the pool. Transactions with a
    /// nonce gap whose block_hash is older than this many blocks are evicted during
    /// prepare_transactions.
    pub transaction_pool_strict_nonce_ttl_blocks: BlockHeightDelta,
    // Allows more detailed logging, for example a list of orphaned blocks.
    pub enable_multiline_logging: bool,
    // Configuration for resharding.
    pub resharding_config: MutableConfigValue<ReshardingConfig>,
    /// If the node is not a chunk producer within that many blocks, then route
    /// to upcoming chunk producers.
    pub tx_routing_height_horizon: BlockHeightDelta,
    /// If true, the node won't forward transactions to next the chunk producers.
    pub disable_tx_routing: bool,
    /// Limit the time of adding transactions to a chunk.
    /// A node produces a chunk by adding transactions from the transaction pool until
    /// some limit is reached. This time limit ensures that adding transactions won't take
    /// longer than the specified duration, which helps to produce the chunk quickly.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub produce_chunk_add_transactions_time_limit: MutableConfigValue<Option<Duration>>,
    /// The share of `produce_chunk_add_transactions_time_limit` that ECCs may take when a chunk is
    /// produced. Signed transactions go first, and ECCs get what they leave of the limit, but no
    /// more than this share of it. If there is no time limit, the share is of the default one.
    /// Zero keeps ECCs out of chunks.
    pub ecc_time_share: MutableConfigValue<Rational32>,
    /// The share of the size limit of the transaction pool that ECCs may fill. Zero keeps ECCs out
    /// of the pool.
    #[cfg_attr(feature = "schemars", schemars(with = "Rational32SchemarsProvider"))]
    pub ecc_pool_size_share: Rational32,
    /// Optional config for the Chunk Distribution Network feature.
    /// If set to `None` then this node does not participate in the Chunk Distribution Network.
    /// Nodes not participating will still function fine, but possibly with higher
    /// latency due to the need of requesting chunks over the peer-to-peer network.
    pub chunk_distribution_network: Option<ChunkDistributionNetworkConfig>,
    /// OrphanStateWitnessPool keeps instances of ChunkStateWitness which can't be processed
    /// because the previous block isn't available. The witnesses wait in the pool until the
    /// required block appears. This variable controls how many witnesses can be stored in the pool.
    pub orphan_state_witness_pool_size: usize,
    /// Maximum size of state witnesses in the OrphanStateWitnessPool.
    ///
    /// We keep only orphan witnesses which are smaller than this size.
    /// This limits the maximum memory usage of OrphanStateWitnessPool.
    #[cfg_attr(feature = "schemars", schemars(with = "ByteSizeSchemarsProvider"))]
    pub orphan_state_witness_max_size: ByteSize,
    /// Save observed instances of ChunkStateWitness to the database in DBCol::LatestChunkStateWitnesses.
    /// Saving the latest witnesses is useful for analysis and debugging.
    /// This option can cause extra load on the database and is not recommended for production use.
    pub save_latest_witnesses: bool,
    /// Save observed instances of invalid ChunkStateWitness to the database in DBCol::InvalidChunkStateWitnesses.
    /// Saving invalid witnesses is useful for analysis and debugging.
    /// This option can cause extra load on the database and is not recommended for production use.
    pub save_invalid_witnesses: bool,
    pub transaction_request_handler_threads: usize,
    /// Determines whether client should exit if the protocol version is not supported
    /// for the next or next next epoch.
    pub protocol_version_check: ProtocolVersionCheckConfig,
    /// If true, transactions for the next chunk will be prepared early, right after the previous chunk's
    /// post-state is ready. This can help produce chunks faster, for high-throughput chains.
    /// The current implementation increases latency on low-load chains, which will be fixed in the future.
    /// The default is disabled.
    pub enable_early_prepare_transactions: bool,
    /// Height horizon for the chunk cache. A chunk is removed from the cache
    /// if its height + chunks_cache_height_horizon < largest_seen_height.
    /// The default value is given by default_chunks_cache_height_horizon().
    pub chunks_cache_height_horizon: BlockHeightDelta,
    /// If true, SPICE nodes track uncertified transactions in a pending
    /// transaction queue to enforce P_MAX, nonce, and gas-key constraints
    /// during chunk production and RPC validation. Disabled by default; only
    /// meaningful when SPICE is active.
    #[cfg(feature = "protocol_feature_spice")]
    pub spice_pending_transaction_queue_enabled: bool,
}

impl ClientConfig {
    pub fn spice_pending_transaction_queue_enabled(&self) -> bool {
        #[cfg(feature = "protocol_feature_spice")]
        return self.spice_pending_transaction_queue_enabled;
        #[cfg(not(feature = "protocol_feature_spice"))]
        false
    }

    #[cfg(feature = "protocol_feature_spice")]
    pub fn set_spice_pending_transaction_queue_enabled(&mut self, value: bool) {
        self.spice_pending_transaction_queue_enabled = value;
    }

    #[cfg(not(feature = "protocol_feature_spice"))]
    pub fn set_spice_pending_transaction_queue_enabled(&mut self, _value: bool) {}
}

#[cfg(feature = "schemars")]
pub type ByteSizeSchemarsProvider = u64;
