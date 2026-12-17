use crate::config_validate::RECOMMENDED_GC_RATE_MULTIPLIER;
use crate::download_file::{FileDownloadError, run_download_file};
use crate::dyn_config::LOG_CONFIG_FILENAME;
use anyhow::{Context, anyhow, bail};
use bytesize::ByteSize;
use near_async::thread_pool::background_runtime_tasks;
use near_async::time::{Clock, Duration};
use near_chain::runtime::{ExternalCallCache, NightshadeRuntime, RuntimeOptions};
use near_chain_configs::test_utils::{
    TESTING_INIT_BALANCE, TESTING_INIT_STAKE, add_account_with_key, add_protocol_account,
    random_chain_id,
};
use near_chain_configs::{
    AdversarialMode, BLOCK_PRODUCER_KICKOUT_THRESHOLD, CHUNK_PRODUCER_KICKOUT_THRESHOLD,
    CHUNK_VALIDATOR_ONLY_KICKOUT_THRESHOLD, ChunkDistributionNetworkConfig, ClientConfig,
    EXPECTED_EPOCH_LENGTH, EpochSyncConfig, FAST_EPOCH_LENGTH, FISHERMEN_THRESHOLD,
    GAS_PRICE_ADJUSTMENT_RATE, GCConfig, GENESIS_CONFIG_FILENAME, Genesis, GenesisConfig,
    GenesisValidationMode, INITIAL_GAS_LIMIT, LogSummaryStyle, MAX_INFLATION_RATE,
    MIN_BLOCK_PRODUCTION_DELAY, MIN_GAS_PRICE, MutableConfigValue, MutableValidatorSigner,
    NUM_BLOCK_PRODUCER_SEATS, NUM_BLOCKS_PER_YEAR, PROTOCOL_REWARD_RATE,
    PROTOCOL_UPGRADE_STAKE_THRESHOLD, ProtocolVersionCheckConfig, ReshardingConfig,
    StateSyncConfig, TRANSACTION_VALIDITY_PERIOD, TrackedShardsConfig,
    default_block_request_timeout, default_chunk_validation_threads, default_chunk_wait_mult,
    default_chunks_cache_height_horizon, default_ecc_pool_size_share, default_ecc_time_share,
    default_enable_early_prepare_transactions, default_enable_multiline_logging,
    default_epoch_sync, default_header_sync_expected_height_per_second,
    default_header_sync_initial_timeout, default_header_sync_progress_timeout,
    default_header_sync_stall_ban_timeout, default_log_summary_period,
    default_orphan_state_witness_max_size, default_orphan_state_witness_pool_size,
    default_produce_chunk_add_transactions_time_limit, default_state_request_server_threads,
    default_state_request_throttle_period, default_state_requests_per_throttle_period,
    default_state_sync_p2p_timeout, default_state_sync_retry_backoff, default_sync_check_period,
    default_sync_height_threshold, default_sync_max_block_requests, default_sync_step_period,
    default_transaction_pool_size_limit, default_transaction_pool_strict_nonce_ttl_blocks,
    default_trie_viewer_state_size_limit, default_tx_routing_height_horizon,
    default_view_access_keys_limit, default_view_client_threads, get_initial_supply,
};
use near_config_utils::{DownloadConfigType, ValidationError, ValidationErrors};
use near_crypto::{InMemorySigner, KeyFile, KeyType, PublicKey, SecretKey, Signer, StakingKey};
use near_epoch_manager::EpochManagerHandle;
#[cfg(feature = "json_rpc")]
use near_jsonrpc::RpcConfig;
use near_network::PeerAddr;
use near_network::config::NetworkConfig;
use near_network::tcp;
use near_o11y::log_config::LogConfig;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{
    AccountId, AccountInfo, BlockHeight, BlockHeightDelta, Gas, NumBlocks, NumSeats, NumShards,
    ShardId,
};
use near_primitives::utils::from_timestamp;
use near_primitives::validator_signer::{InMemoryValidatorSigner, PqSigner, ValidatorSigner};
use near_primitives::version::PROTOCOL_VERSION;
#[cfg(feature = "rosetta_rpc")]
use near_rosetta_rpc::RosettaRpcConfig;
use near_store::archive::cloud_storage::config::{CloudArchivalConfig, CloudStorageContext};
use near_store::config::SplitStorageConfig;
use near_store::{StateSnapshotConfig, Store, TrieConfig};
use near_telemetry::TelemetryConfig;
use near_vm_runner::{ContractRuntimeCache, FilesystemContractRuntimeCache};
use num_rational::Rational32;
use std::fs;
use std::fs::File;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const BLOCK_PRODUCTION_TRACKING_DELAY: i64 = 10;

/// Mainnet and testnet validators are configured with a different value due to
/// performance values.
pub const MAINNET_MIN_BLOCK_PRODUCTION_DELAY: i64 = 0_600;
pub const TESTNET_MIN_BLOCK_PRODUCTION_DELAY: i64 = 0_600;

/// Maximum time to delay block production without approvals is ms.
pub const MAX_BLOCK_PRODUCTION_DELAY: i64 = 2_000;

/// Mainnet and testnet validators are configured with a different value due to
/// performance values.
pub const MAINNET_MAX_BLOCK_PRODUCTION_DELAY: i64 = 1_800;
pub const TESTNET_MAX_BLOCK_PRODUCTION_DELAY: i64 = 1_800;

/// Maximum time until skipping the previous block is ms.
pub const MAX_BLOCK_WAIT_DELAY: i64 = 6_000;

/// Behind this horizon header fetch kicks in.
const BLOCK_HEADER_FETCH_HORIZON: BlockHeightDelta = 50;

/// Time between check to perform catchup.
const CATCHUP_STEP_PERIOD: i64 = 100;

/// Time between checking to re-request chunks.
const CHUNK_REQUEST_RETRY_PERIOD: i64 = 400;

/// Fast mode constants for testing/developing.
pub const FAST_MIN_BLOCK_PRODUCTION_DELAY: i64 = 120;
pub const FAST_MAX_BLOCK_PRODUCTION_DELAY: i64 = 500;

pub const CONFIG_FILENAME: &str = "config.json";
pub const NODE_KEY_FILE: &str = "node_key.json";
pub const VALIDATOR_KEY_FILE: &str = "validator_key.json";
pub const VALIDATOR_PQ_KEY_FILE: &str = "validator_pq_key.json";

pub const NETWORK_TELEMETRY_URL: &str = "https://telemetry.nearone.org/nodes";

fn default_doomslug_step_period() -> Duration {
    Duration::milliseconds(10)
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct Consensus {
    /// Minimum number of peers to start syncing.
    pub min_num_peers: usize,
    /// Duration to check for producing / skipping block.
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub block_production_tracking_delay: Duration,
    /// Minimum duration before producing block.
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub min_block_production_delay: Duration,
    /// Maximum wait for approvals before producing block.
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub max_block_production_delay: Duration,
    /// Maximum duration before skipping given height.
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub max_block_wait_delay: Duration,
    /// Multiplier for the wait time for all chunks to be received.
    #[serde(default = "default_chunk_wait_mult")]
    pub chunk_wait_mult: Rational32,
    /// Produce empty blocks, use `false` for testing.
    pub produce_empty_blocks: bool,
    /// Behind this horizon header fetch kicks in.
    pub block_header_fetch_horizon: BlockHeightDelta,
    /// Time between check to perform catchup.
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub catchup_step_period: Duration,
    /// Time between checking to re-request chunks.
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub chunk_request_retry_period: Duration,
    /// How much time to wait after initial header sync
    #[serde(default = "default_header_sync_initial_timeout")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub header_sync_initial_timeout: Duration,
    /// How much time to wait after some progress is made in header sync
    #[serde(default = "default_header_sync_progress_timeout")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub header_sync_progress_timeout: Duration,
    /// How much time to wait before banning a peer in header sync if sync is too slow
    #[serde(default = "default_header_sync_stall_ban_timeout")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub header_sync_stall_ban_timeout: Duration,
    /// How much to wait for a state sync block response before re-requesting
    #[serde(default = "default_block_request_timeout")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    #[serde(alias = "state_sync_external_timeout")]
    pub block_request_timeout: Duration,
    /// How long to wait for a response from p2p state sync. Values above 15s don't help, because
    /// a connection is closed once nothing has been sent or received on it for 15s.
    #[serde(default = "default_state_sync_p2p_timeout")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub state_sync_p2p_timeout: Duration,
    #[serde(default = "default_state_sync_retry_backoff")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub state_sync_retry_backoff: Duration,
    /// Expected increase of header head weight per second during header sync
    #[serde(default = "default_header_sync_expected_height_per_second")]
    pub header_sync_expected_height_per_second: u64,
    /// How frequently we check whether we need to sync
    #[serde(default = "default_sync_check_period")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub sync_check_period: Duration,
    /// During sync the time we wait before reentering the sync loop
    #[serde(default = "default_sync_step_period")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub sync_step_period: Duration,
    /// Time between running doomslug timer.
    #[serde(default = "default_doomslug_step_period")]
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub doomslug_step_period: Duration,
    #[serde(default = "default_sync_height_threshold")]
    pub sync_height_threshold: u64,
    /// Maximum number of block requests to send to peers to sync
    #[serde(default = "default_sync_max_block_requests")]
    pub sync_max_block_requests: usize,
}

impl Default for Consensus {
    fn default() -> Self {
        Consensus {
            min_num_peers: 3,
            block_production_tracking_delay: Duration::milliseconds(
                BLOCK_PRODUCTION_TRACKING_DELAY,
            ),
            min_block_production_delay: Duration::milliseconds(MIN_BLOCK_PRODUCTION_DELAY),
            max_block_production_delay: Duration::milliseconds(MAX_BLOCK_PRODUCTION_DELAY),
            max_block_wait_delay: Duration::milliseconds(MAX_BLOCK_WAIT_DELAY),
            chunk_wait_mult: default_chunk_wait_mult(),
            produce_empty_blocks: true,
            block_header_fetch_horizon: BLOCK_HEADER_FETCH_HORIZON,
            catchup_step_period: Duration::milliseconds(CATCHUP_STEP_PERIOD),
            chunk_request_retry_period: Duration::milliseconds(CHUNK_REQUEST_RETRY_PERIOD),
            header_sync_initial_timeout: default_header_sync_initial_timeout(),
            header_sync_progress_timeout: default_header_sync_progress_timeout(),
            header_sync_stall_ban_timeout: default_header_sync_stall_ban_timeout(),
            block_request_timeout: default_block_request_timeout(),
            state_sync_p2p_timeout: default_state_sync_p2p_timeout(),
            state_sync_retry_backoff: default_state_sync_retry_backoff(),
            header_sync_expected_height_per_second: default_header_sync_expected_height_per_second(
            ),
            sync_check_period: default_sync_check_period(),
            sync_step_period: default_sync_step_period(),
            doomslug_step_period: default_doomslug_step_period(),
            sync_height_threshold: default_sync_height_threshold(),
            sync_max_block_requests: default_sync_max_block_requests(),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
#[serde(default)]
pub struct Config {
    pub genesis_file: String,
    pub genesis_records_file: Option<String>,
    pub validator_key_file: String,
    /// Optional ML-DSA-65 key of the validator, in the format of the validator key file. A
    /// missing or invalid file is not an error: the node runs without the key.
    pub validator_pq_key_file: String,
    pub node_key_file: String,
    #[cfg(feature = "json_rpc")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rpc: Option<RpcConfig>,
    #[cfg(feature = "rosetta_rpc")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rosetta_rpc: Option<RosettaRpcConfig>,
    #[cfg(feature = "tx_generator")]
    pub tx_generator: Option<near_transactions_generator::Config>,
    #[cfg(feature = "rpc_probe")]
    pub rpc_probe: Option<near_rpc_probe::Config>,
    pub telemetry: TelemetryConfig,
    pub network: near_network::config_json::Config,
    pub consensus: Consensus,

    /// New field replacing the old tracked_* fields
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tracked_shards_config: Option<TrackedShardsConfig>,

    /// Deprecated: use `tracked_shards_config: { "Accounts": [...] }` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tracked_accounts: Option<Vec<AccountId>>,

    /// Deprecated: use `tracked_shards_config: { "ShadowValidator": "..." }` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tracked_shadow_validator: Option<AccountId>,

    /// Deprecated: use `tracked_shards_config: "AllShards"` or `tracked_shards_config: "NoShards"` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tracked_shards: Option<Vec<ShardId>>,

    /// Deprecated: use `tracked_shards_config: { "Schedule": [...] }` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tracked_shard_schedule: Option<Vec<Vec<ShardId>>>,

    #[serde(skip_serializing_if = "is_false")]
    pub archive: bool,
    /// Configuration for a cloud-based archival node.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cloud_archival: Option<CloudArchivalConfig>,

    /// If save_trie_changes is not set it will get inferred from the `archive` field as follows:
    /// save_trie_changes = !archive
    /// save_trie_changes should be set to true iff
    /// - archive is false - non-archival nodes need trie changes to perform garbage collection
    /// - archive is true and cold_store is configured - node working in split storage mode
    /// needs trie changes in order to do garbage collection on hot and populate cold State column.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_trie_changes: Option<bool>,
    /// Whether to persist `ExecutionOutcomeWithProof` objects into
    /// `DBCol::TransactionResultForBlock`.  Disabling this on validator
    /// nodes reduces write amplification.  RPC nodes keep it enabled so
    /// that transaction status queries continue to work.
    /// If set to `None`, the value will be treated as true if either
    /// - `archive` is true, or
    /// - All shards are tracked (i.e. node is an RPC node).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_tx_outcomes: Option<bool>,
    /// Whether to persist `ReceiptToTxInfo` objects into `DBCol::ReceiptToTx`.
    /// Enables reverse lookups from receipt_id to originating transaction hash.
    /// If set to `None`, defaults to the same value as `save_tx_outcomes`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_receipt_to_tx: Option<bool>,
    /// Max `±window` accepted on `EXPERIMENTAL_receipt_to_tx` requests.
    /// Caps caller's `window`. Applies to pre-first-scan `CenterOut`
    /// against caller's literal hint; ancestor scans use
    /// `receipt_to_tx_max_hop_distance` instead. Requests over this
    /// rejected with `WindowTooLarge`. `None` → 20.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt_to_tx_max_hint_window: Option<BlockHeightDelta>,
    /// Max block-distance the ancestor scan walks per hop once any scan in
    /// an `EXPERIMENTAL_receipt_to_tx` walk refreshed `current_height`.
    /// Subsequent column-miss scans visit `h, h-1, ..., h-max_hop_distance`
    /// from most-recent scan-refreshed anchor, regardless of column hits
    /// between. `None` → 20.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt_to_tx_max_hop_distance: Option<BlockHeightDelta>,
    /// Per-request ceiling on outcome rows the `EXPERIMENTAL_receipt_to_tx`
    /// hint-fallback scanner reads across hops + shards. Caps cold-RocksDB
    /// worst case on unauthenticated public endpoint. `None` → 20_000.
    /// Mid-scan exhaustion fails with `BudgetExceeded`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt_to_tx_max_outcomes_per_request: Option<u64>,
    /// Whether to persist state changes on disk or not.
    /// If `None`, defaults to true (persist).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_state_changes: Option<bool>,
    /// Whether to persist partial chunk parts for untracked shards in the database.
    /// If `None`, defaults to true (persist).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_untracked_partial_chunks_parts: Option<bool>,
    /// Deprecated: no longer supported.
    pub log_summary_style: LogSummaryStyle,
    #[serde(with = "near_async::time::serde_duration_as_std")]
    pub log_summary_period: Duration,
    // Allows more detailed logging, for example a list of orphaned blocks.
    pub enable_multiline_logging: Option<bool>,
    /// Garbage collection configuration.
    #[serde(flatten)]
    pub gc: GCConfig,
    pub view_client_threads: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunk_validation_threads: Option<usize>,
    /// Throttling window for state requests (headers and parts).
    #[serde(with = "near_async::time::serde_duration_as_std")]
    #[serde(alias = "view_client_throttle_period")]
    pub state_request_throttle_period: Duration,
    /// Maximum number of state requests admitted per throttle period, per state request server
    /// thread. All the threads share one window, which admits this value times
    /// `state_request_server_threads` requests.
    #[serde(alias = "view_client_num_state_requests_per_throttle_period")]
    pub state_requests_per_throttle_period: usize,
    /// Number of threads for StateRequestActor pool.
    pub state_request_server_threads: usize,
    pub trie_viewer_state_size_limit: Option<u64>,
    /// Upper bound on the number of access keys returned by a
    /// `view_access_key_list` query.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view_access_keys_limit: Option<u32>,
    /// If set, overrides value in genesis configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_gas_burnt_view: Option<Gas>,
    /// Different parameters to configure underlying storage.
    pub store: near_store::StoreConfig,
    /// Different parameters to configure underlying cold storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cold_store: Option<near_store::StoreConfig>,
    /// Configuration for the split storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub split_storage: Option<SplitStorageConfig>,
    /// The node will stop after the head exceeds this height.
    /// The node usually stops within several seconds after reaching the target height.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_shutdown: Option<BlockHeight>,
    /// Options for syncing state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_sync: Option<StateSyncConfig>,
    /// Options for epoch sync
    pub epoch_sync: Option<EpochSyncConfig>,
    /// Limit of the size of per-shard transaction pool measured in bytes. If not set, the size
    /// will be unbounded.
    ///
    /// New transactions that bring the size of the pool over this limit will be rejected. This
    /// guarantees that the node will use bounded resources to store incoming transactions.
    /// Setting this value too low (<1MB) on the validator might lead to production of smaller
    /// chunks and underutilized the capacity of the network.
    pub transaction_pool_size_limit: Option<u64>,
    /// TTL in blocks for gapped strict-nonce transactions in the pool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transaction_pool_strict_nonce_ttl_blocks: Option<BlockHeightDelta>,
    // Configuration for resharding.
    pub resharding_config: ReshardingConfig,
    /// If the node is not a chunk producer within that many blocks, then route
    /// to upcoming chunk producers.
    pub tx_routing_height_horizon: BlockHeightDelta,
    /// If true, the node won't forward transactions to next the chunk producers.
    pub disable_tx_routing: bool,
    /// Limit the time of adding transactions to a chunk.
    ///
    /// A node produces a chunk by adding transactions from the transaction pool until
    /// some limit is reached. This time limit ensures that adding transactions won't take
    /// longer than the specified duration, which helps to produce the chunk quickly.
    #[serde(default)]
    #[serde(with = "near_async::time::serde_opt_duration_as_std")]
    pub produce_chunk_add_transactions_time_limit: Option<Duration>,
    /// The share of `produce_chunk_add_transactions_time_limit` that ECCs may take when a chunk is
    /// produced, as `[numerator, denominator]`. Signed transactions go first, and ECCs get what
    /// they leave of the limit, but no more than this share of it. 1/2 if not set. Zero keeps ECCs
    /// out of chunks. Can be changed while the node is running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ecc_time_share: Option<Rational32>,
    /// The share of `transaction_pool_size_limit` that ECCs may fill, as `[numerator,
    /// denominator]`. 1/10 if not set. Zero keeps ECCs out of the pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ecc_pool_size_share: Option<Rational32>,
    /// Optional config for the Chunk Distribution Network feature.
    ///
    /// If set to `None` then this node does not participate in the Chunk Distribution Network.
    /// Nodes not participating will still function fine, but possibly with higher
    /// latency due to the need of requesting chunks over the peer-to-peer network.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunk_distribution_network: Option<ChunkDistributionNetworkConfig>,
    /// OrphanStateWitnessPool keeps instances of ChunkStateWitness which can't be processed
    /// because the previous block isn't available. The witnesses wait in the pool until the
    /// required block appears. This variable controls how many witnesses can be stored in the pool.
    pub orphan_state_witness_pool_size: usize,
    /// Maximum size (number of bytes) of state witnesses in the OrphanStateWitnessPool.
    ///
    /// We keep only orphan witnesses which are smaller than this size.
    /// This limits the maximum memory usage of OrphanStateWitnessPool.
    /// TODO(#10259) - consider merging this limit with the non-orphan witness size limit.
    pub orphan_state_witness_max_size: ByteSize,
    /// The number of the contracts kept loaded up for execution.
    ///
    /// Each loaded contract will increase the baseline memory use of the node appreciably.
    pub max_loaded_contracts: usize,
    /// Maximum allowed total size of the on-disk compiled-contract cache entries.
    pub contract_cache_max_size: ByteSize,
    /// Save observed instances of ChunkStateWitness to the database in DBCol::LatestChunkStateWitnesses.
    /// Saving the latest witnesses is useful for analysis and debugging.
    /// This option can cause extra load on the database and is not recommended for production use.
    pub save_latest_witnesses: bool,
    /// Save observed instances of invalid ChunkStateWitness to the database in DBCol::InvalidChunkStateWitnesses.
    /// Saving invalid witnesses is useful for analysis and debugging.
    /// This option can cause extra load on the database and is not recommended for production use.
    pub save_invalid_witnesses: bool,
    pub transaction_request_handler_threads: usize,
    /// If set to NextNext, node will exit if the next next epoch's protocol version is not supported.
    /// This is the default and is a stricter check, which avoids persisting a potentially incorrect
    /// EpochInfo, which can complicate node recovery if the node misses the protocol upgrade.
    /// If set to Next, node will exit only if the next epoch's protocol version is not supported.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol_version_check_config_override: Option<ProtocolVersionCheckConfig>,

    /// Whether to use the isolated compiler-daemon subprocesses.
    ///
    /// Disabled by default.
    pub enable_compiler_daemon: bool,

    /// Location where to store a cache of compiled contracts.
    ///
    /// This cache can be manually emptied occasionally to keep storage usage down and does not
    /// need to be included into snapshots or dumps.
    ///
    /// Path is interpreted relative to `home_dir`.
    ///
    /// Use [`Self::contract_cache_path()`] to access this field.
    pub(crate) contract_cache_path: Option<PathBuf>,

    #[serde(skip_serializing_if = "Option::is_none")]
    /// If true, transactions for the next chunk will be prepared early, right after the previous chunk's
    /// post-state is ready. This can help produce chunks faster, for high-throughput chains.
    /// The current implementation increases latency on low-load chains, which will be fixed in the future.
    /// The default is disabled.
    pub enable_early_prepare_transactions: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Height horizon for the chunk cache. A chunk is removed from the cache
    /// if its height + chunks_cache_height_horizon < largest_seen_height.
    /// The default value is given by default_chunks_cache_height_horizon().
    pub chunks_cache_height_horizon: Option<BlockHeightDelta>,
    /// If true, SPICE nodes track uncertified transactions in a pending
    /// transaction queue to enforce P_MAX, nonce, and gas-key constraints
    /// during chunk production and RPC validation. Disabled by default; only
    /// meaningful when SPICE is active.
    #[cfg(feature = "protocol_feature_spice")]
    pub spice_pending_transaction_queue_enabled: bool,
    /// Adversarial behavior. Do not enable in production.
    /// Not written to config.json when it is the default.
    #[serde(skip_serializing_if = "is_default_adversarial_mode")]
    pub adversarial_mode: AdversarialMode,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn default_adversarial_mode() -> AdversarialMode {
    AdversarialMode::None
}

fn is_default_adversarial_mode(mode: &AdversarialMode) -> bool {
    *mode == default_adversarial_mode()
}
impl Default for Config {
    fn default() -> Self {
        let store = near_store::StoreConfig::default();
        Config {
            genesis_file: GENESIS_CONFIG_FILENAME.to_string(),
            genesis_records_file: None,
            validator_key_file: VALIDATOR_KEY_FILE.to_string(),
            validator_pq_key_file: VALIDATOR_PQ_KEY_FILE.to_string(),
            node_key_file: NODE_KEY_FILE.to_string(),
            #[cfg(feature = "json_rpc")]
            rpc: Some(RpcConfig::default()),
            #[cfg(feature = "rosetta_rpc")]
            rosetta_rpc: None,
            #[cfg(feature = "tx_generator")]
            tx_generator: None,
            #[cfg(feature = "rpc_probe")]
            rpc_probe: None,
            telemetry: TelemetryConfig::default(),
            network: Default::default(),
            consensus: Consensus::default(),
            tracked_shards_config: None,
            tracked_accounts: None,
            tracked_shadow_validator: None,
            tracked_shards: None,
            tracked_shard_schedule: None,
            archive: false,
            cloud_archival: None,
            save_trie_changes: None,
            save_state_changes: None,
            save_tx_outcomes: None,
            save_receipt_to_tx: None,
            receipt_to_tx_max_hint_window: None,
            receipt_to_tx_max_hop_distance: None,
            receipt_to_tx_max_outcomes_per_request: None,
            save_untracked_partial_chunks_parts: None,
            log_summary_style: LogSummaryStyle::Colored,
            log_summary_period: default_log_summary_period(),
            gc: GCConfig::default(),
            view_client_threads: default_view_client_threads(),
            chunk_validation_threads: None,
            state_request_throttle_period: default_state_request_throttle_period(),
            state_requests_per_throttle_period: default_state_requests_per_throttle_period(),
            state_request_server_threads: default_state_request_server_threads(),
            trie_viewer_state_size_limit: default_trie_viewer_state_size_limit(),
            view_access_keys_limit: None,
            max_gas_burnt_view: None,
            store,
            cold_store: None,
            split_storage: None,
            expected_shutdown: None,
            state_sync: None,
            epoch_sync: default_epoch_sync(),
            transaction_pool_size_limit: default_transaction_pool_size_limit(),
            transaction_pool_strict_nonce_ttl_blocks: None,
            enable_multiline_logging: default_enable_multiline_logging(),
            resharding_config: ReshardingConfig::default(),
            tx_routing_height_horizon: default_tx_routing_height_horizon(),
            disable_tx_routing: false,
            produce_chunk_add_transactions_time_limit:
                default_produce_chunk_add_transactions_time_limit(),
            ecc_time_share: None,
            ecc_pool_size_share: None,
            chunk_distribution_network: None,
            orphan_state_witness_pool_size: default_orphan_state_witness_pool_size(),
            orphan_state_witness_max_size: default_orphan_state_witness_max_size(),
            max_loaded_contracts: 256,
            contract_cache_max_size: ByteSize::gb(128),
            enable_compiler_daemon: false,
            contract_cache_path: None,
            save_latest_witnesses: false,
            save_invalid_witnesses: false,
            transaction_request_handler_threads: 4,
            protocol_version_check_config_override: None,
            enable_early_prepare_transactions: None,
            chunks_cache_height_horizon: None,
            #[cfg(feature = "protocol_feature_spice")]
            spice_pending_transaction_queue_enabled: false,
            adversarial_mode: default_adversarial_mode(),
        }
    }
}

impl Config {
    /// load Config from config.json without panic. Do semantic validation on field values.
    /// If config file issues occur, a ValidationError::ConfigFileError will be returned;
    /// If config semantic checks failed, a ValidationError::ConfigSemanticError will be returned
    pub fn from_file(path: &Path) -> Result<Self, ValidationError> {
        Self::from_file_skip_validation(path).and_then(|config| {
            config.validate()?;
            Ok(config)
        })
    }

    /// load Config from config.json without panic.
    /// Skips semantic validation on field values.
    /// This function should only return error for file issues.
    pub fn from_file_skip_validation(path: &Path) -> Result<Self, ValidationError> {
        let json_str =
            std::fs::read_to_string(path).map_err(|_| ValidationError::ConfigFileError {
                error_message: format!("Failed to read config from {}", path.display()),
            })?;
        let mut unrecognized_fields = Vec::new();
        let json_str_without_comments = near_config_utils::strip_comments_from_json_str(&json_str)
            .map_err(|_| ValidationError::ConfigFileError {
                error_message: format!("Failed to strip comments from {}", path.display()),
            })?;

        // Check for deprecated fields before deserialization to warn about them
        Self::check_for_deprecated_fields(&json_str_without_comments);

        let config: Config = serde_ignored::deserialize(
            &mut serde_json::Deserializer::from_str(&json_str_without_comments),
            |field| unrecognized_fields.push(field.to_string()),
        )
        .map_err(|e| ValidationError::ConfigFileError {
            error_message: format!("Failed to deserialize config from {}: {:?}", path.display(), e),
        })?;

        if !unrecognized_fields.is_empty() {
            let s = if unrecognized_fields.len() > 1 { "s" } else { "" };
            let fields = unrecognized_fields.join(", ");
            tracing::warn!(
                target: "neard",
                path = %path.display(),
                fields_count = %s,
                %fields,
                "encountered unrecognized fields"
            );
        }

        Ok(config)
    }

    /// Return each deprecated key together with the preferred replacement.
    ///
    /// Empty `Vec` ⇒ no deprecated keys detected.
    /// NOTE: Keys are `'static` so the function itself does **zero** heap allocations
    /// beyond the output `Vec`.
    pub(crate) fn deprecated_fields_in_json(json_str: &str) -> Vec<(&'static str, &'static str)> {
        // Static table keeps the mapping in one obvious place
        const MAPPING: &[(&str, &str)] = &[
            ("view_client_throttle_period", "state_request_throttle_period"),
            (
                "view_client_num_state_requests_per_throttle_period",
                "state_requests_per_throttle_period",
            ),
        ];

        let Ok(value) = serde_json::from_str::<serde_json::Value>(json_str) else {
            return Vec::new(); // malformed JSON ⇒ nothing to warn about here
        };
        let Some(obj) = value.as_object() else {
            return Vec::new(); // not an object ⇒ nothing to match
        };

        MAPPING
            .iter()
            .filter(|(old, _)| obj.contains_key(*old))
            .map(|(old, new)| (*old, *new))
            .collect()
    }

    /// Check for deprecated configuration fields and emit warnings
    fn check_for_deprecated_fields(json_str: &str) {
        for (deprecated_key, new_key) in Self::deprecated_fields_in_json(json_str) {
            tracing::warn!(
                target: "neard",
                deprecated_key = %deprecated_key,
                new_key        = %new_key,
                "deprecated config key detected – please migrate",
            );
        }
    }

    fn validate(&self) -> Result<(), ValidationError> {
        crate::config_validate::validate_config(self)
    }

    pub fn write_to_file(&self, path: &Path) -> std::io::Result<()> {
        let mut file = File::create(path)?;
        let str = serde_json::to_string_pretty(self)?;
        file.write_all(str.as_bytes())
    }

    pub fn rpc_addr(&self) -> Option<String> {
        #[cfg(feature = "json_rpc")]
        if let Some(rpc) = &self.rpc {
            return Some(rpc.addr.to_string());
        }
        None
    }

    #[cfg_attr(not(feature = "json_rpc"), allow(unused_variables))]
    pub fn set_rpc_addr(&mut self, addr: tcp::ListenerAddr) {
        #[cfg(feature = "json_rpc")]
        {
            self.rpc.get_or_insert_with(Default::default).addr = addr;
        }
    }

    pub fn tracked_shards_config(&self) -> TrackedShardsConfig {
        if let Some(tracked_shards_config) = self.tracked_shards_config.clone() {
            return tracked_shards_config;
        }
        TrackedShardsConfig::from_deprecated_config_values(
            &self.tracked_shards,
            &self.tracked_shard_schedule,
            &self.tracked_shadow_validator,
            &self.tracked_accounts,
        )
    }

    pub fn contract_cache_path(&self) -> PathBuf {
        if let Some(explicit) = &self.contract_cache_path {
            explicit.clone()
        } else {
            let store_path = self.store.path.as_deref().unwrap_or_else(|| "data".as_ref());
            [store_path, "contract.cache".as_ref()].into_iter().collect()
        }
    }

    /// Returns the state sync configuration, deriving it from cloud archival settings
    /// when archival is enabled, or using the configured/default value otherwise.
    fn state_sync_config(&self) -> StateSyncConfig {
        if let Some(cloud_archival) = &self.cloud_archival
            && cloud_archival.writer.is_some()
        {
            let mut config = StateSyncConfig::default();
            config.dump = Some(cloud_archival.clone().into_default_dump_config());
            return config;
        }
        self.state_sync.clone().unwrap_or_default()
    }
}

#[derive(Clone)]
pub struct NearConfig {
    pub config: Config,
    pub client_config: ClientConfig,
    #[cfg(feature = "tx_generator")]
    pub tx_generator: Option<near_transactions_generator::Config>,
    #[cfg(feature = "rpc_probe")]
    pub rpc_probe: Option<near_rpc_probe::Config>,
    pub network_config: NetworkConfig,
    #[cfg(feature = "json_rpc")]
    pub rpc_config: Option<RpcConfig>,
    #[cfg(feature = "rosetta_rpc")]
    pub rosetta_rpc_config: Option<RosettaRpcConfig>,
    pub telemetry_config: TelemetryConfig,
    pub genesis: Genesis,
    /// Contains validator key for this node. This field is mutable and optional. Use with caution!
    /// Lock the value of mutable validator signer for the duration of a request to ensure consistency.
    /// Please note that the locked value should not be stored anywhere or passed through the thread boundary.
    pub validator_signer: MutableValidatorSigner,
}

impl NearConfig {
    pub fn new(
        config: Config,
        genesis: Genesis,
        network_key_pair: KeyFile,
        validator_signer: MutableValidatorSigner,
    ) -> anyhow::Result<Self> {
        let is_archive_or_rpc = config.archive || config.tracked_shards_config().is_rpc();
        Ok(NearConfig {
            config: config.clone(),
            client_config: ClientConfig {
                version: Default::default(),
                chain_id: genesis.config.chain_id.clone(),
                rpc_addr: config.rpc_addr(),
                expected_shutdown: MutableConfigValue::new(
                    config.expected_shutdown,
                    "expected_shutdown",
                ),
                block_production_tracking_delay: MutableConfigValue::new(
                    config.consensus.block_production_tracking_delay,
                    "block_production_tracking_delay",
                ),
                min_block_production_delay: MutableConfigValue::new(
                    config.consensus.min_block_production_delay,
                    "min_block_production_delay",
                ),
                max_block_production_delay: MutableConfigValue::new(
                    config.consensus.max_block_production_delay,
                    "max_block_production_delay",
                ),
                max_block_wait_delay: MutableConfigValue::new(
                    config.consensus.max_block_wait_delay,
                    "max_block_wait_delay",
                ),
                chunk_wait_mult: MutableConfigValue::new(
                    config.consensus.chunk_wait_mult,
                    "chunk_wait_mult",
                ),
                skip_sync_wait: config.network.skip_sync_wait,
                sync_check_period: config.consensus.sync_check_period,
                sync_step_period: config.consensus.sync_step_period,
                sync_height_threshold: config.consensus.sync_height_threshold,
                sync_max_block_requests: config.consensus.sync_max_block_requests,
                header_sync_initial_timeout: config.consensus.header_sync_initial_timeout,
                header_sync_progress_timeout: config.consensus.header_sync_progress_timeout,
                header_sync_stall_ban_timeout: config.consensus.header_sync_stall_ban_timeout,
                header_sync_expected_height_per_second: config
                    .consensus
                    .header_sync_expected_height_per_second,
                block_request_timeout: config.consensus.block_request_timeout,
                state_sync_p2p_timeout: config.consensus.state_sync_p2p_timeout,
                state_sync_retry_backoff: config.consensus.state_sync_retry_backoff,
                min_num_peers: config.consensus.min_num_peers,
                log_summary_period: config.log_summary_period,
                produce_empty_blocks: config.consensus.produce_empty_blocks,
                epoch_length: genesis.config.epoch_length,
                num_block_producer_seats: genesis.config.num_block_producer_seats,
                block_header_fetch_horizon: config.consensus.block_header_fetch_horizon,
                catchup_step_period: config.consensus.catchup_step_period,
                chunk_request_retry_period: config.consensus.chunk_request_retry_period,
                doomslug_step_period: MutableConfigValue::new(
                    config.consensus.doomslug_step_period,
                    "doomslug_step_period",
                ),
                tracked_shards_config: config.tracked_shards_config(),
                state_sync: config.state_sync_config(),
                archive: config.archive,
                cloud_archival_writer: config
                    .cloud_archival
                    .as_ref()
                    .and_then(|c| c.writer.clone()),
                save_trie_changes: config.save_trie_changes.unwrap_or(!config.archive),
                save_tx_outcomes: config.save_tx_outcomes.unwrap_or(is_archive_or_rpc),
                save_receipt_to_tx: config
                    .save_receipt_to_tx
                    .unwrap_or_else(|| config.save_tx_outcomes.unwrap_or(is_archive_or_rpc)),
                receipt_to_tx_max_hint_window: config.receipt_to_tx_max_hint_window.unwrap_or(20),
                receipt_to_tx_max_hop_distance: config.receipt_to_tx_max_hop_distance.unwrap_or(20),
                receipt_to_tx_max_outcomes_per_request: config
                    .receipt_to_tx_max_outcomes_per_request
                    .unwrap_or(20_000),
                save_state_changes: config.save_state_changes.unwrap_or(true),
                save_untracked_partial_chunks_parts: config
                    .save_untracked_partial_chunks_parts
                    .unwrap_or(true),
                log_summary_style: config.log_summary_style,
                gc: config.gc,
                view_client_threads: config.view_client_threads,
                chunk_validation_threads: config
                    .chunk_validation_threads
                    .unwrap_or_else(default_chunk_validation_threads),
                state_request_throttle_period: config.state_request_throttle_period,
                state_requests_per_throttle_period: config.state_requests_per_throttle_period,
                state_request_server_threads: config.state_request_server_threads,
                trie_viewer_state_size_limit: config.trie_viewer_state_size_limit,
                view_access_keys_limit: config
                    .view_access_keys_limit
                    .unwrap_or_else(default_view_access_keys_limit),
                max_gas_burnt_view: config.max_gas_burnt_view,
                enable_statistics_export: config.store.enable_statistics_export,
                client_background_migration_threads: 8,
                epoch_sync: config.epoch_sync.unwrap_or_default(),
                transaction_pool_size_limit: config.transaction_pool_size_limit,
                transaction_pool_strict_nonce_ttl_blocks: config
                    .transaction_pool_strict_nonce_ttl_blocks
                    .unwrap_or_else(default_transaction_pool_strict_nonce_ttl_blocks),
                enable_multiline_logging: config.enable_multiline_logging.unwrap_or(true),
                resharding_config: MutableConfigValue::new(
                    config.resharding_config,
                    "resharding_config",
                ),
                tx_routing_height_horizon: config.tx_routing_height_horizon,
                disable_tx_routing: config.disable_tx_routing,
                produce_chunk_add_transactions_time_limit: MutableConfigValue::new(
                    config.produce_chunk_add_transactions_time_limit,
                    "produce_chunk_add_transactions_time_limit",
                ),
                ecc_time_share: MutableConfigValue::new(
                    config.ecc_time_share.unwrap_or_else(default_ecc_time_share),
                    "ecc_time_share",
                ),
                ecc_pool_size_share: config
                    .ecc_pool_size_share
                    .unwrap_or_else(default_ecc_pool_size_share),
                chunk_distribution_network: config.chunk_distribution_network,
                orphan_state_witness_pool_size: config.orphan_state_witness_pool_size,
                orphan_state_witness_max_size: config.orphan_state_witness_max_size,
                save_latest_witnesses: config.save_latest_witnesses,
                save_invalid_witnesses: config.save_invalid_witnesses,
                transaction_request_handler_threads: config.transaction_request_handler_threads,
                protocol_version_check: config
                    .protocol_version_check_config_override
                    .unwrap_or(ProtocolVersionCheckConfig::NextNext),
                enable_early_prepare_transactions: config
                    .enable_early_prepare_transactions
                    .unwrap_or_else(default_enable_early_prepare_transactions),
                chunks_cache_height_horizon: config
                    .chunks_cache_height_horizon
                    .unwrap_or_else(default_chunks_cache_height_horizon),
                #[cfg(feature = "protocol_feature_spice")]
                spice_pending_transaction_queue_enabled: config
                    .spice_pending_transaction_queue_enabled,
            },
            #[cfg(feature = "tx_generator")]
            tx_generator: config.tx_generator,
            #[cfg(feature = "rpc_probe")]
            rpc_probe: config.rpc_probe,
            network_config: NetworkConfig::new(
                config.network,
                network_key_pair.secret_key,
                validator_signer.clone(),
                config.archive,
            )?,
            telemetry_config: config.telemetry,
            #[cfg(feature = "json_rpc")]
            rpc_config: config.rpc,
            #[cfg(feature = "rosetta_rpc")]
            rosetta_rpc_config: config.rosetta_rpc,
            genesis,
            validator_signer,
        })
    }

    pub fn rpc_addr(&self) -> Option<String> {
        #[cfg(feature = "json_rpc")]
        if let Some(rpc) = &self.rpc_config {
            return Some(rpc.addr.to_string());
        }
        None
    }

    /// Returns the cloud archival storage config.
    pub fn cloud_storage_context(&self) -> Option<CloudStorageContext> {
        let Some(cloud_archive_config) = &self.config.cloud_archival else {
            return None;
        };
        let cloud_storage_context = CloudStorageContext {
            location: cloud_archive_config.location.clone(),
            credentials_file: cloud_archive_config.credentials_file.clone(),
            chain_id: self.client_config.chain_id.clone(),
        };
        Some(cloud_storage_context)
    }
}

impl NearConfig {
    /// Test tool to save configs back to the folder.
    /// Useful for dynamic creating testnet configs and then saving them in different folders.
    pub fn save_to_dir(&self, dir: &Path) {
        fs::create_dir_all(dir).expect("Failed to create directory");

        self.config.write_to_file(&dir.join(CONFIG_FILENAME)).expect("Error writing config");

        // The ML-DSA key file is not written on purpose. The state dump that calls this builds a
        // genesis without ML-DSA key hashes, so a copied key would only trigger the key mismatch
        // warning in the new home dir.
        if let Some(validator_signer) = &self.validator_signer.get() {
            validator_signer
                .write_to_file(&dir.join(&self.config.validator_key_file))
                .expect("Error writing validator key file");
        }

        let network_signer = InMemorySigner::from_secret_key(
            "node".parse().unwrap(),
            self.network_config.node_key.clone(),
        );
        network_signer
            .write_to_file(&dir.join(&self.config.node_key_file))
            .expect("Error writing key file");

        self.genesis.to_file(dir.join(&self.config.genesis_file));
    }
}

#[easy_ext::ext(NightshadeRuntimeExt)]
impl NightshadeRuntime {
    pub fn from_config(
        home_dir: &Path,
        store: Store,
        config: &NearConfig,
        epoch_manager: Arc<EpochManagerHandle>,
    ) -> std::io::Result<Arc<NightshadeRuntime>> {
        Self::from_config_with_external_call_cache(home_dir, store, config, epoch_manager, None)
    }

    /// Like [`NightshadeRuntimeExt::from_config`], sharing `external_call_cache` if it is given.
    pub fn from_config_with_external_call_cache(
        home_dir: &Path,
        store: Store,
        config: &NearConfig,
        epoch_manager: Arc<EpochManagerHandle>,
        external_call_cache: Option<ExternalCallCache>,
    ) -> std::io::Result<Arc<NightshadeRuntime>> {
        #[allow(clippy::or_fun_call)] // Closure cannot return reference to a temporary value
        let hot_store_path =
            home_dir.join(config.config.store.path.as_ref().unwrap_or(&"data".into()));
        // State snapshots are always enabled for a running node; they let it serve
        // state parts to peers and are required by cloud archival. Offline tools that
        // must run without snapshots use `from_config_with_state_snapshot` instead.
        let state_snapshot_config = match &config.client_config.cloud_archival_writer {
            Some(writer_config) => StateSnapshotConfig::enabled_with_cadence(
                hot_store_path,
                writer_config.snapshot_every_n_epochs,
            ),
            None => StateSnapshotConfig::enabled(hot_store_path),
        };
        Self::from_config_with_state_snapshot(
            home_dir,
            store,
            config,
            epoch_manager,
            state_snapshot_config,
            external_call_cache,
        )
    }

    /// Like [`NightshadeRuntimeExt::from_config`] but with an explicitly provided
    /// state snapshot config. Regular nodes should use `from_config`, which always
    /// enables snapshots. This entry point exists for offline tools (e.g.
    /// fork-network) that need to run with `StateSnapshotConfig::Disabled`.
    pub fn from_config_with_state_snapshot(
        home_dir: &Path,
        store: Store,
        config: &NearConfig,
        epoch_manager: Arc<EpochManagerHandle>,
        state_snapshot_config: StateSnapshotConfig,
        external_call_cache: Option<ExternalCallCache>,
    ) -> std::io::Result<Arc<NightshadeRuntime>> {
        // FIXME: this (and other contract runtime resources) should probably get constructed by
        // the caller and passed into this `NightshadeRuntime::from_config` here. But that's a big
        // refactor...
        let contract_cache = FilesystemContractRuntimeCache::with_memory_cache(
            home_dir,
            config.config.store.path.as_ref(),
            &config.config.contract_cache_path(),
            config.config.max_loaded_contracts,
            Some("filesystem".to_string()),
            config.config.contract_cache_max_size.as_u64(),
            Arc::new(|task| background_runtime_tasks().spawn_boxed(task)),
        )?;
        Ok(NightshadeRuntime::new(
            store,
            ContractRuntimeCache::handle(&contract_cache),
            &config.genesis.config,
            epoch_manager,
            config.client_config.trie_viewer_state_size_limit,
            config.client_config.view_access_keys_limit,
            config.client_config.max_gas_burnt_view,
            None,
            config.config.gc.gc_num_epochs_to_keep(),
            TrieConfig::from_store_config(&config.config.store),
            state_snapshot_config,
            config.client_config.state_sync.parts_compression_lvl,
            RuntimeOptions {
                is_cloud_archival_writer: config.client_config.cloud_archival_writer.is_some(),
                save_receipt_to_tx: config.client_config.save_receipt_to_tx,
                external_call_cache,
            },
        ))
    }
}

/// Generates or loads a signer key from given file.
///
/// If the file already exists, loads the file (panicking if the file is
/// invalid), checks that account id in the file matches `account_id` if it’s
/// given and returns the key.  `test_seed` is ignored in this case.
///
/// If the file does not exist and `account_id` is not `None`, generates a new
/// key, saves it in the file and returns it.  If `test_seed` is not `None`, the
/// key generation algorithm is seeded with given string making it fully
/// deterministic.
fn generate_or_load_key(
    home_dir: &Path,
    filename: &str,
    account_id: Option<AccountId>,
    test_seed: Option<&str>,
) -> anyhow::Result<Option<Signer>> {
    let path = home_dir.join(filename);
    if path.exists() {
        let signer = InMemorySigner::from_file(&path)
            .with_context(|| format!("Failed initializing signer from {}", path.display()))?;
        if let Some(account_id) = account_id {
            if account_id != signer.get_account_id() {
                return Err(anyhow!(
                    "‘{}’ contains key for {} but expecting key for {}",
                    path.display(),
                    signer.get_account_id(),
                    account_id
                ));
            }
        }
        tracing::info!(target: "near", public_key = %signer.public_key(), account_id = %signer.get_account_id(), "reusing key for account");
        Ok(Some(signer))
    } else if let Some(account_id) = account_id {
        let signer = if let Some(seed) = test_seed {
            InMemorySigner::from_seed(account_id, KeyType::ED25519, seed)
        } else {
            InMemorySigner::from_random(account_id, KeyType::ED25519).into()
        };
        tracing::info!(target: "near", public_key = %signer.public_key(), account_id = %signer.get_account_id(), "using key for account");
        signer
            .write_to_file(&path)
            .with_context(|| anyhow!("Failed saving key to ‘{}’", path.display()))?;
        Ok(Some(signer))
    } else {
        Ok(None)
    }
}

/// Checks that validator and node keys exist.
/// If a key is needed and doesn't exist, then it gets created.
fn generate_or_load_keys(
    dir: &Path,
    config: &Config,
    chain_id: &str,
    account_id: Option<AccountId>,
    test_seed: Option<&str>,
) -> anyhow::Result<()> {
    generate_or_load_key(dir, &config.node_key_file, Some("node".parse().unwrap()), None)?;
    match chain_id {
        near_primitives::chains::MAINNET | near_primitives::chains::TESTNET => {
            generate_or_load_key(dir, &config.validator_key_file, account_id, None)?;
        }
        _ => {
            let account_id = account_id.unwrap_or_else(|| "test.near".parse().unwrap());
            generate_or_load_key(dir, &config.validator_key_file, Some(account_id), test_seed)?;
        }
    }
    Ok(())
}

pub(crate) fn set_block_production_delay(chain_id: &str, fast: bool, config: &mut Config) {
    match chain_id {
        near_primitives::chains::MAINNET => {
            config.consensus.min_block_production_delay =
                Duration::milliseconds(MAINNET_MIN_BLOCK_PRODUCTION_DELAY);
            config.consensus.max_block_production_delay =
                Duration::milliseconds(MAINNET_MAX_BLOCK_PRODUCTION_DELAY);
        }
        near_primitives::chains::TESTNET => {
            config.consensus.min_block_production_delay =
                Duration::milliseconds(TESTNET_MIN_BLOCK_PRODUCTION_DELAY);
            config.consensus.max_block_production_delay =
                Duration::milliseconds(TESTNET_MAX_BLOCK_PRODUCTION_DELAY);
        }
        _ => {
            if fast {
                config.consensus.min_block_production_delay =
                    Duration::milliseconds(FAST_MIN_BLOCK_PRODUCTION_DELAY);
                config.consensus.max_block_production_delay =
                    Duration::milliseconds(FAST_MAX_BLOCK_PRODUCTION_DELAY);
                // Garbage collection has to outpace block production.
                config.gc.gc_blocks_limit = recommended_gc_blocks_limit_for_block_delay(
                    config.gc.gc_step_period,
                    config.consensus.min_block_production_delay,
                );
            }
        }
    }
}

/// The `gc_blocks_limit` that keeps garbage collection comfortably ahead of block production,
/// i.e. reclaiming blocks about twice as fast as they are produced. This is the recommended
/// value, not the minimum one that passes validation.
pub(crate) fn recommended_gc_blocks_limit_for_block_delay(
    gc_step_period: Duration,
    min_block_production_delay: Duration,
) -> NumBlocks {
    let block_delay = min_block_production_delay.whole_nanoseconds();
    if block_delay <= 0 {
        return GCConfig::default().gc_blocks_limit;
    }
    let chain_time_per_step = gc_step_period.whole_nanoseconds().max(0) as u128;
    let limit = chain_time_per_step
        .saturating_mul(RECOMMENDED_GC_RATE_MULTIPLIER)
        .div_ceil(block_delay as u128);
    NumBlocks::try_from(limit).unwrap_or(NumBlocks::MAX).max(GCConfig::default().gc_blocks_limit)
}

/// Initializes Genesis, client Config, node and validator keys, and stores in the specified folder.
///
/// This method supports the following use cases:
/// * When no Config, Genesis or key files exist.
/// * When Config and Genesis files exist, but no keys exist.
/// * When all of Config, Genesis, and key files exist.
///
/// Note that this method does not support the case where the configuration file exists but the genesis file does not exist.
pub fn init_configs(
    dir: &Path,
    chain_id: Option<String>,
    account_id: Option<AccountId>,
    test_seed: Option<&str>,
    num_shards: NumShards,
    fast: bool,
    genesis: Option<&str>,
    should_download_genesis: bool,
    download_genesis_url: Option<&str>,
    download_records_url: Option<&str>,
    download_config_type: Option<DownloadConfigType>,
    download_config_url: Option<&str>,
    boot_nodes: Option<&str>,
    max_gas_burnt_view: Option<Gas>,
) -> anyhow::Result<()> {
    fs::create_dir_all(dir).with_context(|| anyhow!("Failed to create directory {:?}", dir))?;

    assert_ne!(chain_id, Some("".to_string()));
    let chain_id = chain_id.unwrap_or_else(random_chain_id);

    // Check if config already exists in home dir.
    if dir.join(CONFIG_FILENAME).exists() {
        let config = Config::from_file(&dir.join(CONFIG_FILENAME))
            .with_context(|| anyhow!("Failed to read config {}", dir.display()))?;
        let genesis_file = config.genesis_file.clone();
        let file_path = dir.join(&genesis_file);
        // Check that Genesis exists and can be read.
        // If `config.json` exists, but `genesis.json` doesn't exist,
        // that isn't supported by the `init` command.
        let _genesis = GenesisConfig::from_file(file_path).with_context(move || {
            anyhow!("Failed to read genesis config {}/{}", dir.display(), genesis_file)
        })?;
        // Check that `node_key.json` and `validator_key.json` exist.
        // Create if needed and they don't exist.
        generate_or_load_keys(dir, &config, &chain_id, account_id, test_seed)?;
        return Ok(());
    }

    let mut config = Config::default();
    // Make sure node tracks all shards, see
    // https://github.com/near/nearcore/issues/7388
    config.tracked_shards_config = Some(TrackedShardsConfig::AllShards);
    // If a config gets generated, block production times may need to be updated.
    set_block_production_delay(&chain_id, fast, &mut config);

    if let Some(url) = download_config_url {
        download_config(url, &dir.join(CONFIG_FILENAME))
            .context(format!("Failed to download the config file from {}", url))?;
        config = Config::from_file(&dir.join(CONFIG_FILENAME))?;
    } else if let Some(config_type) = download_config_type {
        let url = get_config_url(&chain_id, config_type);
        download_config(&url, &dir.join(CONFIG_FILENAME))
            .context(format!("Failed to download the config file from {}", url))?;
        config = Config::from_file(&dir.join(CONFIG_FILENAME))?;
    }
    if let Some(nodes) = boot_nodes {
        config.network.boot_nodes = nodes.to_string();
    }

    if let Some(max_gas_burnt_view) = max_gas_burnt_view {
        config.max_gas_burnt_view = Some(max_gas_burnt_view);
    }

    // Before finalizing the Config and Genesis, make sure the node and validator keys exist.
    generate_or_load_keys(dir, &config, &chain_id, account_id, test_seed)?;
    match chain_id.as_ref() {
        near_primitives::chains::MAINNET | near_primitives::chains::TESTNET => {
            if test_seed.is_some() {
                bail!("Test seed is not supported for {chain_id}");
            }
            if !config.telemetry.endpoints.contains(&NETWORK_TELEMETRY_URL.to_string()) {
                config.telemetry.endpoints.push(NETWORK_TELEMETRY_URL.to_string());
            }
        }
        _ => {
            // Create new configuration, key files and genesis for one validator.
            config.network.skip_sync_wait = true;
        }
    }

    config.write_to_file(&dir.join(CONFIG_FILENAME)).with_context(|| {
        format!("Error writing config to {}", dir.join(CONFIG_FILENAME).display())
    })?;

    match chain_id.as_ref() {
        near_primitives::chains::MAINNET => {
            let genesis = near_mainnet_res::mainnet_genesis();
            genesis.to_file(dir.join(config.genesis_file));
            tracing::info!(target: "near", dir = %dir.display(), "generated mainnet genesis file");
        }
        near_primitives::chains::TESTNET => {
            if let Some(ref filename) = config.genesis_records_file {
                let records_path = dir.join(filename);

                if let Some(url) = download_records_url {
                    download_records(url, &records_path)
                        .context(format!("Failed to download the records file from {}", url))?;
                } else if should_download_genesis {
                    let url = get_records_url(&chain_id);
                    download_records(&url, &records_path)
                        .context(format!("Failed to download the records file from {}", url))?;
                }
            }

            // download genesis from s3
            let genesis_path = dir.join("genesis.json");
            let mut genesis_path_str =
                genesis_path.to_str().with_context(|| "Genesis path must be initialized")?;

            if let Some(url) = download_genesis_url {
                download_genesis(url, &genesis_path)
                    .context(format!("Failed to download the genesis file from {}", url))?;
            } else if should_download_genesis {
                let url = get_genesis_url(&chain_id);
                download_genesis(&url, &genesis_path)
                    .context(format!("Failed to download the genesis file from {}", url))?;
            } else {
                genesis_path_str = match genesis {
                    Some(g) => g,
                    None => {
                        bail!(
                            "Genesis file is required for {chain_id}.\nUse <--genesis|--download-genesis>"
                        );
                    }
                };
            }

            let mut genesis = match &config.genesis_records_file {
                Some(records_file) => {
                    let records_path = dir.join(records_file);
                    let records_path_str = records_path
                        .to_str()
                        .with_context(|| "Records path must be initialized")?;
                    Genesis::from_files(
                        genesis_path_str,
                        records_path_str,
                        GenesisValidationMode::Full,
                    )
                }
                None => Genesis::from_file(genesis_path_str, GenesisValidationMode::Full),
            }?;

            genesis.config.chain_id.clone_from(&chain_id);

            genesis.to_file(dir.join(config.genesis_file));
            tracing::info!(target: "near", %chain_id, dir = %dir.display(), "generated network node key and genesis file");
        }
        _ => {
            let validator_file = dir.join(&config.validator_key_file);
            let signer = InMemorySigner::from_file(&validator_file).unwrap();

            let mut records = vec![];
            add_account_with_key(
                &mut records,
                signer.get_account_id(),
                &signer.public_key(),
                TESTING_INIT_BALANCE,
                TESTING_INIT_STAKE,
                CryptoHash::default(),
            );
            add_protocol_account(&mut records);
            let shards = ShardLayout::multi_shard(num_shards, 0);

            let genesis_config = GenesisConfig {
                protocol_version: PROTOCOL_VERSION,
                genesis_time: from_timestamp(Clock::real().now_utc().unix_timestamp_nanos() as u64),
                chain_id,
                genesis_height: 0,
                num_block_producer_seats: NUM_BLOCK_PRODUCER_SEATS,
                dynamic_resharding: false,
                protocol_upgrade_stake_threshold: PROTOCOL_UPGRADE_STAKE_THRESHOLD,
                epoch_length: if fast { FAST_EPOCH_LENGTH } else { EXPECTED_EPOCH_LENGTH },
                gas_limit: INITIAL_GAS_LIMIT,
                gas_price_adjustment_rate: GAS_PRICE_ADJUSTMENT_RATE,
                block_producer_kickout_threshold: BLOCK_PRODUCER_KICKOUT_THRESHOLD,
                chunk_producer_kickout_threshold: CHUNK_PRODUCER_KICKOUT_THRESHOLD,
                chunk_validator_only_kickout_threshold: CHUNK_VALIDATOR_ONLY_KICKOUT_THRESHOLD,
                online_max_threshold: Rational32::new(99, 100),
                online_min_threshold: Rational32::new(BLOCK_PRODUCER_KICKOUT_THRESHOLD as i32, 100),
                validators: vec![AccountInfo {
                    account_id: signer.get_account_id(),
                    public_key: signer.public_key(),
                    amount: TESTING_INIT_STAKE,
                }],
                transaction_validity_period: TRANSACTION_VALIDITY_PERIOD,
                protocol_reward_rate: PROTOCOL_REWARD_RATE,
                max_inflation_rate: MAX_INFLATION_RATE,
                total_supply: get_initial_supply(&records),
                num_blocks_per_year: NUM_BLOCKS_PER_YEAR,
                protocol_treasury_account: signer.get_account_id(),
                fishermen_threshold: FISHERMEN_THRESHOLD,
                shard_layout: shards,
                min_gas_price: MIN_GAS_PRICE,
                ..Default::default()
            };
            let genesis = Genesis::new(genesis_config, records.into())?;
            genesis.to_file(dir.join(config.genesis_file));
            tracing::info!(target: "near", dir = %dir.display(), "generated node key, validator key, genesis file");
        }
    }

    Ok(())
}

/// Params specific to a localnet node, used for configuring the node for certain roles.
/// The params are not mutually exclusive, both is_validator and is_archival may be set to true.
struct LocalnetNodeParams {
    /// If true, this node is used as a boot node.
    is_boot: bool,
    /// If true, this is a validator node.
    is_validator: bool,
    // If true, this is an archival node.
    is_archival: bool,
    // If true, this is an RPC node.
    is_rpc: bool,
}

impl LocalnetNodeParams {
    fn new_validator(is_boot: bool) -> Self {
        Self { is_boot, is_validator: true, is_archival: false, is_rpc: false }
    }

    fn new_non_validator_archival() -> Self {
        Self { is_boot: false, is_validator: false, is_archival: true, is_rpc: false }
    }

    fn new_non_validator_rpc() -> Self {
        Self { is_boot: false, is_validator: false, is_archival: false, is_rpc: true }
    }

    fn new_non_validator() -> Self {
        Self { is_boot: false, is_validator: false, is_archival: false, is_rpc: false }
    }
}

/// Creates configurations for a number of localnet nodes.
///
/// # Arguments
///
/// * `seeds` - Seeds to use for creating the signing keys for accounts
/// * `num_shards` - Number of shards to partition the chain into
/// * `num_validators` - Number of validator nodes to create
/// * `num_non_validators_archival` - Number of non-validator nodes to create and configure as an archival node (storing full chain history)
/// * `num_non_validators_rpc` - Number of non-validator nodes to create and configure as an RPC node (eg. for sending transactions)
/// * `num_non_validators` - Number of additional non-validator nodes to create
/// * `tracked_shards_config` - Tracked shards config for all nodes, except for archival and RPC nodes which track all shards
pub fn create_localnet_configs_from_seeds(
    seeds: Vec<String>,
    num_shards: NumShards,
    num_validators: NumSeats,
    num_non_validators_archival: NumSeats,
    num_non_validators_rpc: NumSeats,
    num_non_validators: NumSeats,
    tracked_shards_config: TrackedShardsConfig,
) -> (Vec<Config>, Vec<ValidatorSigner>, Vec<Signer>, Genesis) {
    assert_eq!(
        seeds.len() as u64,
        num_validators + num_non_validators_archival + num_non_validators_rpc + num_non_validators,
        "Number of seeds should match the total number of nodes including validators and non-validators."
    );
    let validator_signers =
        seeds.iter().map(|seed| create_test_signer(seed.as_str())).collect::<Vec<_>>();

    let network_signers = seeds
        .iter()
        .map(|seed| InMemorySigner::from_seed("node".parse().unwrap(), KeyType::ED25519, seed))
        .collect::<Vec<_>>();
    let network_addresses =
        seeds.iter().map(|_| *tcp::ListenerAddr::reserve_for_test()).collect::<Vec<_>>();

    let shard_layout = ShardLayout::multi_shard(num_shards, 0);
    let accounts_to_add_to_genesis: Vec<AccountId> =
        seeds.iter().map(|s| s.parse().unwrap()).collect();

    let genesis = Genesis::from_accounts(
        Clock::real(),
        accounts_to_add_to_genesis,
        num_validators,
        shard_layout,
    );
    let mut configs = vec![];

    // We assign the seeds to the nodes in the following order:
    // 1. Validators (num_validators)
    // 2. Non-validator archival nodes (num_non_validators_archival)
    // 3. Non-validator RPC nodes (num_non_validators_rpc)
    // 4. Non-validator nodes (num_non_validators)

    // We use the first validator node as the boot node.
    assert!(num_validators > 0, "No validators were added");
    let boot_node = (network_addresses[0], network_signers[0].clone());

    let mut network_configs_iter =
        network_addresses.iter().copied().zip(network_signers.iter().cloned());
    for i in 0..num_validators {
        let params = LocalnetNodeParams::new_validator(i == 0);
        let config = create_localnet_config(
            num_validators,
            &tracked_shards_config,
            network_configs_iter.next().unwrap(),
            boot_node.clone(),
            params,
        );
        configs.push(config);
    }
    for _ in 0..num_non_validators_archival {
        let params = LocalnetNodeParams::new_non_validator_archival();
        let config = create_localnet_config(
            num_validators,
            &tracked_shards_config,
            network_configs_iter.next().unwrap(),
            boot_node.clone(),
            params,
        );
        configs.push(config);
    }
    for _ in 0..num_non_validators_rpc {
        let params = LocalnetNodeParams::new_non_validator_rpc();
        let config = create_localnet_config(
            num_validators,
            &tracked_shards_config,
            network_configs_iter.next().unwrap(),
            boot_node.clone(),
            params,
        );
        configs.push(config);
    }
    for _ in 0..num_non_validators {
        let params = LocalnetNodeParams::new_non_validator();
        let config = create_localnet_config(
            num_validators,
            &tracked_shards_config,
            network_configs_iter.next().unwrap(),
            boot_node.clone(),
            params,
        );
        configs.push(config);
    }

    (configs, validator_signers, network_signers, genesis)
}

/// Makes the node its own TIER1 proxy at `addr`, the local address it listens on. A validator
/// advertises the address in its account data, and the other validators connect to it over TIER1.
fn set_local_tier1_proxy(config: &mut Config, addr: SocketAddr, node_key: PublicKey) {
    config.network.public_addrs = vec![PeerAddr { addr, peer_id: PeerId::new(node_key) }];
    config.network.allow_private_ip_in_public_addrs = true;
}

fn create_localnet_config(
    num_validators: NumSeats,
    tracked_shards_config: &TrackedShardsConfig,
    network_config: (SocketAddr, Signer),
    boot_node: (SocketAddr, Signer),
    params: LocalnetNodeParams,
) -> Config {
    let mut config = Config::default();

    // Configure consensus protocol.
    config.consensus.min_block_production_delay = Duration::milliseconds(600);
    config.consensus.max_block_production_delay = Duration::milliseconds(2000);
    config.consensus.min_num_peers =
        std::cmp::min(num_validators as usize - 1, config.consensus.min_num_peers);

    // Configure networking and RPC endpoint. Enable debug-RPC by default for all nodes.
    #[cfg(feature = "json_rpc")]
    {
        config.rpc.get_or_insert_with(Default::default).enable_debug_rpc = true;
    }
    config.network.addr = network_config.0.to_string();
    set_local_tier1_proxy(&mut config, network_config.0, network_config.1.public_key());
    config.network.tier1.connect_interval = Duration::seconds(5);
    config.set_rpc_addr(tcp::ListenerAddr::reserve_for_test());
    config.network.boot_nodes = if params.is_boot {
        "".to_string()
    } else {
        format!("{}@{}", boot_node.1.public_key(), boot_node.0)
    };
    config.network.skip_sync_wait = num_validators == 1;

    // Configure archival node with split storage (hot + cold DB).
    if params.is_archival {
        config.archive = true;
        config.cold_store.get_or_insert_with(|| config.store.clone()).path =
            Some(PathBuf::from("cold-data"));
        config
            .split_storage
            .get_or_insert_with(Default::default)
            .enable_split_storage_view_client = true;
        config.save_trie_changes = Some(true);
    }

    // Make non-validator archival and RPC nodes track all shards.
    // Note that validator nodes may track all or some of the shards.
    config.tracked_shards_config = if !params.is_validator && (params.is_archival || params.is_rpc)
    {
        Some(TrackedShardsConfig::AllShards)
    } else {
        Some(tracked_shards_config.clone())
    };

    // Save tx outcomes for the first validator node (for testing purposes).
    if params.is_boot {
        config.save_tx_outcomes = Some(true);
    }

    config
}

/// Create testnet configuration.
/// Sets up new ports for all nodes except the first one and sets boot node to it.
///
/// # Arguments
///
/// * `dir` - Root directory in which node-specific directories are created
/// * `num_shards` - Number of shards to partition the chain into
/// * `num_validators` - Number of validator nodes to create
/// * `num_non_validators_archival` - Number of non-validator nodes to create and configure as an archival node (storing full chain history)
/// * `num_non_validators_rpc` - Number of non-validator nodes to create and configure as an RPC node (eg. for sending transactions)
/// * `num_non_validators` - Number of additional non-validator nodes to create
/// * `prefix` - Prefix for the directory name for each node with (e.g. ‘node’ results in ‘node0’, ‘node1’, ...)
/// * `tracked_shards_config` - Tracked shards config for all nodes, except for archival and RPC nodes which track all shards
pub fn create_localnet_configs(
    num_shards: NumShards,
    num_validators: NumSeats,
    num_non_validators_archival: NumSeats,
    num_non_validators_rpc: NumSeats,
    num_non_validators: NumSeats,
    prefix: &str,
    tracked_shards_config: TrackedShardsConfig,
) -> (Vec<Config>, Vec<ValidatorSigner>, Vec<Signer>, Genesis, Vec<Signer>) {
    let num_all_nodes =
        num_validators + num_non_validators_archival + num_non_validators_rpc + num_non_validators;
    let seeds = (0..num_all_nodes).map(|i| format!("{}{}", prefix, i)).collect::<Vec<_>>();

    let (configs, validator_signers, network_signers, genesis) = create_localnet_configs_from_seeds(
        seeds,
        num_shards,
        num_validators,
        num_non_validators_archival,
        num_non_validators_rpc,
        num_non_validators,
        tracked_shards_config,
    );

    let shard_keys = vec![];
    (configs, validator_signers, network_signers, genesis, shard_keys)
}

/// Creates localnet configuration and initializes the local home directories for a number of nodes.
///
/// # Arguments
///
/// * `dir` - Root directory in which node-specific directories are created
/// * `num_shards` - Number of shards to partition the chain into
/// * `num_validators` - Number of validator nodes to create
/// * `num_non_validators_archival` - Number of non-validator nodes to create and configure as an archival node (storing full chain history)
/// * `num_non_validators_rpc` - Number of non-validator nodes to create and configure as an RPC node (eg. for sending transactions)
/// * `num_non_validators` - Number of additional non-validator nodes to create
/// * `prefix` - Prefix for the directory name for each node with (e.g. ‘node’ results in ‘node0’, ‘node1’, ...)
/// * `tracked_shards_config` - Tracked shards config for all nodes, except for archival and RPC nodes which track all shards
pub fn init_localnet_configs(
    dir: &Path,
    num_shards: NumShards,
    num_validators: NumSeats,
    num_non_validators_archival: NumSeats,
    num_non_validators_rpc: NumSeats,
    num_non_validators: NumSeats,
    prefix: &str,
    tracked_shards_config: TrackedShardsConfig,
) {
    let (configs, validator_signers, network_signers, genesis, shard_keys) =
        create_localnet_configs(
            num_shards,
            num_validators,
            num_non_validators_archival,
            num_non_validators_rpc,
            num_non_validators,
            prefix,
            tracked_shards_config,
        );

    // Save the generated configs to the corresponding files in the home directory for each node.
    let log_config = LogConfig::default();
    let num_all_nodes =
        num_validators + num_non_validators_archival + num_non_validators_rpc + num_non_validators;
    for i in 0..num_all_nodes as usize {
        let config = &configs[i];
        let node_dir = dir.join(format!("{}{}", prefix, i));
        fs::create_dir_all(&node_dir).expect("Failed to create directory");

        validator_signers[i]
            .write_to_file(&node_dir.join(&config.validator_key_file))
            .expect("Error writing validator key file");
        network_signers[i]
            .write_to_file(&node_dir.join(&config.node_key_file))
            .expect("Error writing key file");
        for key in &shard_keys {
            key.write_to_file(&node_dir.join(format!("{}_key.json", key.get_account_id())))
                .expect("Error writing shard file");
        }

        genesis.to_file(&node_dir.join(&config.genesis_file));
        config.write_to_file(&node_dir.join(CONFIG_FILENAME)).expect("Error writing config");
        log_config
            .write_to_file(&node_dir.join(LOG_CONFIG_FILENAME))
            .expect("Error writing log config");
        tracing::info!(target: "near", node_dir = %node_dir.display(), "generated node key, validator key, genesis file");
    }
}

pub fn get_genesis_url(chain_id: &str) -> String {
    format!(
        "https://s3-us-west-1.amazonaws.com/build.nearprotocol.com/nearcore-deploy/{}/genesis.json.xz",
        chain_id,
    )
}

pub fn get_records_url(chain_id: &str) -> String {
    format!(
        "https://s3-us-west-1.amazonaws.com/build.nearprotocol.com/nearcore-deploy/{}/records.json.xz",
        chain_id,
    )
}

pub fn get_config_url(chain_id: &str, config_type: DownloadConfigType) -> String {
    format!(
        "https://s3-us-west-1.amazonaws.com/build.nearprotocol.com/nearcore-deploy/{}/{}/config.json",
        chain_id,
        config_type.to_string()
    )
}

pub fn download_genesis(url: &str, path: &Path) -> Result<(), FileDownloadError> {
    tracing::info!(target: "near", %url, "downloading genesis file");
    let result = run_download_file(url, path);
    if result.is_ok() {
        tracing::info!(target: "near", path = %path.display(), "saved the genesis file");
    }
    result
}

pub fn download_records(url: &str, path: &Path) -> Result<(), FileDownloadError> {
    tracing::info!(target: "near", %url, "downloading records file");
    let result = run_download_file(url, path);
    if result.is_ok() {
        tracing::info!(target: "near", path = %path.display(), "saved the records file");
    }
    result
}

pub fn download_config(url: &str, path: &Path) -> Result<(), FileDownloadError> {
    tracing::info!(target: "near", %url, "downloading config file");
    let result = run_download_file(url, path);
    if result.is_ok() {
        tracing::info!(target: "near", path = %path.display(), "saved the config file");
    }
    result
}

#[derive(serde::Deserialize)]
struct NodeKeyFile {
    account_id: String,
    public_key: PublicKey,
    secret_key: near_crypto::SecretKey,
}

impl NodeKeyFile {
    // the file can be JSON with comments
    fn from_file(path: &Path) -> std::io::Result<Self> {
        let mut file = File::open(path)?;
        let mut json_str = String::new();
        file.read_to_string(&mut json_str)?;

        let json_str_without_comments = near_config_utils::strip_comments_from_json_str(&json_str)?;

        Ok(serde_json::from_str(&json_str_without_comments)?)
    }
}

impl From<NodeKeyFile> for KeyFile {
    fn from(this: NodeKeyFile) -> Self {
        Self {
            account_id: if this.account_id.is_empty() {
                "node".to_string()
            } else {
                this.account_id
            }
            .try_into()
            .unwrap(),
            public_key: this.public_key,
            secret_key: this.secret_key,
        }
    }
}

/// Loads the validator signer. The ML-DSA-65 key in `pq_key_file` is optional: if the file is
/// missing, undecodable or holds another kind of key, the signer has no ML-DSA key and the
/// result is still `Ok`, so a bad file never stops the node or cancels a config reload.
pub fn load_validator_key(
    validator_file: &Path,
    pq_key_file: &Path,
) -> anyhow::Result<Option<Arc<ValidatorSigner>>> {
    if !validator_file.exists() {
        return Ok(None);
    }
    let Ok(signer) = InMemorySigner::from_file(validator_file) else {
        return Err(anyhow!(
            "Failed initializing validator signer from {}",
            validator_file.display()
        ));
    };
    let validator_signer = match load_pq_signer(pq_key_file) {
        Some(pq_signer) => {
            tracing::info!(
                target: "neard",
                pq_key_file = %pq_key_file.display(),
                pq_key_hash = %pq_signer.key_hash(),
                "loaded the validator ML-DSA key"
            );
            InMemoryValidatorSigner::from_signer_with_pq(signer, pq_signer)
        }
        None => InMemoryValidatorSigner::from_signer(signer),
    };
    Ok(Some(Arc::new(validator_signer)))
}

/// Returns `None` if there is no usable ML-DSA-65 key. A bad file is logged, a missing one is not.
fn load_pq_signer(pq_key_file: &Path) -> Option<PqSigner> {
    read_pq_signer(pq_key_file)
        .inspect_err(|err| {
            tracing::warn!(
                target: "neard",
                pq_key_file = %pq_key_file.display(),
                "ignoring the validator ML-DSA key file: {err:#}"
            );
        })
        .ok()
        .flatten()
}

fn read_pq_signer(pq_key_file: &Path) -> anyhow::Result<Option<PqSigner>> {
    let signer = match InMemorySigner::from_file(pq_key_file) {
        Ok(signer) => signer,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    Ok(Some(PqSigner::try_from(signer)?))
}

/// Makes the ML-DSA-65 key of the validator node and returns the hybrid staking key for it: the
/// ed25519 key from the validator key file together with the hash of the ML-DSA key.
///
/// An existing ML-DSA key file is left untouched and its key is used, unless `force` is set. A
/// new file gets the account id of the validator key.
pub fn init_validator_pq_key(
    dir: &Path,
    validator_key_file: Option<&Path>,
    force: bool,
) -> anyhow::Result<StakingKey> {
    let config = Config::from_file(&dir.join(CONFIG_FILENAME))?;
    let validator_key_file =
        validator_key_file.map_or_else(|| dir.join(&config.validator_key_file), Path::to_path_buf);
    let pq_key_file = dir.join(&config.validator_pq_key_file);

    let validator_key = KeyFile::from_file(&validator_key_file).with_context(|| {
        format!("failed to read the validator key from {}", validator_key_file.display())
    })?;
    let PublicKey::ED25519(ed25519) = validator_key.public_key else {
        bail!("the validator key in {} is not an ed25519 key", validator_key_file.display());
    };

    let existing = if force {
        None
    } else {
        read_pq_signer(&pq_key_file).with_context(|| {
            format!(
                "failed to read the ML-DSA key from {}, pass --force to replace the file",
                pq_key_file.display()
            )
        })?
    };
    let pq_signer = match existing {
        Some(pq_signer) => {
            tracing::warn!(
                target: "neard",
                pq_key_file = %pq_key_file.display(),
                "the ML-DSA key file already exists and is left untouched, pass --force to replace it"
            );
            pq_signer
        }
        None => {
            let secret_key = SecretKey::from_random(KeyType::MLDSA65);
            let signer = InMemorySigner::from_secret_key(validator_key.account_id, secret_key);
            signer.write_to_file(&pq_key_file).with_context(|| {
                format!("failed to save the ML-DSA key to {}", pq_key_file.display())
            })?;
            tracing::info!(
                target: "neard",
                pq_key_file = %pq_key_file.display(),
                "generated the validator ML-DSA key"
            );
            PqSigner::try_from(signer)?
        }
    };
    Ok(StakingKey::Hybrid { ed25519, pq_hash: pq_signer.key_hash() })
}

pub fn load_config(
    dir: &Path,
    genesis_validation: GenesisValidationMode,
) -> anyhow::Result<NearConfig> {
    let mut validation_errors = ValidationErrors::new();

    // if config.json has file issues, the program will directly panic
    let config = Config::from_file_skip_validation(&dir.join(CONFIG_FILENAME))?;
    // do config.json validation later so that genesis_file, validator_file and genesis_file can be validated before program panic
    if let Err(e) = config.validate() {
        validation_errors.push_errors(e)
    };

    let validator_file: PathBuf = dir.join(&config.validator_key_file);
    let pq_key_file: PathBuf = dir.join(&config.validator_pq_key_file);
    let validator_signer = match load_validator_key(&validator_file, &pq_key_file) {
        Ok(validator_signer) => validator_signer,
        Err(e) => {
            validation_errors.push_validator_key_file_error(e.to_string());
            None
        }
    };

    // A writer would archive its own chunk rows under an inclusion height the chain has not
    // given them yet.
    let archives_as_writer = config
        .cloud_archival
        .as_ref()
        .is_some_and(|cloud_archival| cloud_archival.writer.is_some());
    if validator_signer.is_some() && archives_as_writer {
        validation_errors.push_cross_file_semantics_error(
            "a cloud archival writer must not produce chunks: it would archive its own chunk \
             rows under an inclusion height the chain has not given them yet. Remove the \
             validator key file, or unset cloud_archival.writer."
                .to_string(),
        );
    }

    let node_key_path = dir.join(&config.node_key_file);
    let network_signer_result = NodeKeyFile::from_file(&node_key_path);
    let network_signer = match network_signer_result {
        Ok(node_key_file) => Some(node_key_file),
        Err(_) => {
            let error_message =
                format!("Failed reading node key file from {}", node_key_path.display());
            validation_errors.push_node_key_file_error(error_message);
            None
        }
    };

    let genesis_file = dir.join(&config.genesis_file);
    let genesis_result = match &config.genesis_records_file {
        // only load Genesis from file. Skip test for now.
        // this allows us to know the chain_id in order to check tracked_shards even if semantics checks fail.
        Some(records_file) => Genesis::from_files(
            &genesis_file,
            dir.join(records_file),
            GenesisValidationMode::UnsafeFast,
        ),
        None => Genesis::from_file(&genesis_file, GenesisValidationMode::UnsafeFast),
    };

    let genesis = match genesis_result {
        Ok(genesis) => {
            if let Err(e) = genesis.validate(genesis_validation) {
                validation_errors.push_errors(e)
            };
            Some(genesis)
        }
        Err(error) => {
            validation_errors.push_errors(error);
            None
        }
    };

    validation_errors.return_ok_or_error()?;

    if genesis.is_none() || network_signer.is_none() {
        panic!("Genesis and network_signer should not be None by now.")
    }
    let near_config = NearConfig::new(
        config,
        genesis.unwrap(),
        network_signer.unwrap().into(),
        MutableConfigValue::new(validator_signer, "validator_signer"),
    )?;
    Ok(near_config)
}

pub fn load_test_config(seed: &str, addr: tcp::ListenerAddr, genesis: Genesis) -> NearConfig {
    let mut config = Config::default();
    config.network.addr = addr.to_string();
    config.set_rpc_addr(tcp::ListenerAddr::reserve_for_test());
    config.consensus.min_block_production_delay =
        Duration::milliseconds(FAST_MIN_BLOCK_PRODUCTION_DELAY);
    config.consensus.max_block_production_delay =
        Duration::milliseconds(FAST_MAX_BLOCK_PRODUCTION_DELAY);
    let (signer, validator_signer) = if seed.is_empty() {
        let signer = InMemorySigner::from_random("node".parse().unwrap(), KeyType::ED25519).into();
        (signer, None)
    } else {
        let signer = InMemorySigner::from_seed(seed.parse().unwrap(), KeyType::ED25519, seed);
        let validator_signer = Arc::new(create_test_signer(seed)) as Arc<ValidatorSigner>;
        (signer, Some(validator_signer))
    };
    set_local_tier1_proxy(&mut config, *addr, signer.public_key());
    config.network.tier1.connect_interval = Duration::seconds(1);
    NearConfig::new(
        config,
        genesis,
        signer.into(),
        MutableConfigValue::new(validator_signer, "validator_signer"),
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use crate::config::{
        CONFIG_FILENAME, Config, VALIDATOR_PQ_KEY_FILE, create_localnet_configs,
        generate_or_load_key, init_configs, init_validator_pq_key, load_config, load_validator_key,
        read_pq_signer,
    };
    use itertools::Itertools;
    use near_async::time::Duration;
    use near_chain_configs::{
        AdversarialMode, GCConfig, Genesis, GenesisValidationMode, TrackedShardsConfig,
    };
    use near_crypto::{InMemorySigner, KeyFile, KeyType, PublicKey, StakingKey};
    use near_primitives::types::{AccountId, NumShards, ShardId};
    use near_store::ShardUId;
    use serde_json::json;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::str::FromStr;
    use tempfile::{TempDir, tempdir};

    #[test]
    fn config_deserialization_with_missing_receipt_to_tx_fields() {
        // Locks serde-default migration contract: old config.json without
        // receipt_to_tx hint knobs must deserialize → `None`, so
        // `ClientConfig` mapper falls back to defaults. Failure here means
        // operator upgrade rejects old config at load time.
        let json_data = json!({});
        let config: Config = serde_json::from_value(json_data).unwrap();
        assert_eq!(config.receipt_to_tx_max_hint_window, None);
        assert_eq!(config.receipt_to_tx_max_hop_distance, None);
        assert_eq!(config.receipt_to_tx_max_outcomes_per_request, None);
    }

    #[test]
    fn test_validator_pq_key_file_default() {
        let config: Config = serde_json::from_value(json!({})).unwrap();
        assert_eq!(config.validator_pq_key_file, "validator_pq_key.json");
        let config: Config =
            serde_json::from_value(json!({ "validator_pq_key_file": "pq.json" })).unwrap();
        assert_eq!(config.validator_pq_key_file, "pq.json");
    }

    fn write_key(path: &Path, key_type: KeyType, seed: &str) -> PublicKey {
        let account_id = AccountId::from_str("validator.near").unwrap();
        let signer = InMemorySigner::from_seed(account_id, key_type, seed);
        signer.write_to_file(path).unwrap();
        signer.public_key()
    }

    /// The ML-DSA key is optional: only a valid ML-DSA-65 key file gives the signer a key, and
    /// nothing else about the file can make loading fail.
    #[test]
    fn test_load_validator_key_with_pq_key() {
        let dir = tempdir().unwrap();
        let validator_file = dir.path().join("validator_key.json");
        let pq_file = dir.path().join("validator_pq_key.json");
        let ed25519_key = write_key(&validator_file, KeyType::ED25519, "validator");
        let load = || load_validator_key(&validator_file, &pq_file).unwrap().unwrap();

        // Missing file.
        let signer = load();
        assert_eq!(signer.public_key(), ed25519_key);
        assert_eq!(signer.pq_public_key(), None);

        // Valid file.
        let pq_key = write_key(&pq_file, KeyType::MLDSA65, "pq");
        let signer = load();
        assert_eq!(signer.public_key(), ed25519_key);
        assert_eq!(signer.pq_public_key(), Some(pq_key));

        // Undecodable file.
        std::fs::write(&pq_file, "not a key file").unwrap();
        let signer = load();
        assert_eq!(signer.public_key(), ed25519_key);
        assert_eq!(signer.pq_public_key(), None);

        // A key of another kind.
        write_key(&pq_file, KeyType::ED25519, "not post-quantum");
        let signer = load();
        assert_eq!(signer.public_key(), ed25519_key);
        assert_eq!(signer.pq_public_key(), None);
    }

    #[test]
    fn test_load_validator_key_ignores_pq_key_without_validator_key() {
        let dir = tempdir().unwrap();
        let pq_file = dir.path().join("validator_pq_key.json");
        write_key(&pq_file, KeyType::MLDSA65, "pq");
        let validator_file = dir.path().join("validator_key.json");
        assert!(load_validator_key(&validator_file, &pq_file).unwrap().is_none());
    }

    /// A bad validator key file still fails, whatever the ML-DSA key file holds.
    #[test]
    fn test_load_validator_key_fails_on_bad_validator_key() {
        let dir = tempdir().unwrap();
        let validator_file = dir.path().join("validator_key.json");
        let pq_file = dir.path().join("validator_pq_key.json");
        write_key(&pq_file, KeyType::MLDSA65, "pq");
        std::fs::write(&validator_file, "not a key file").unwrap();
        assert!(load_validator_key(&validator_file, &pq_file).is_err());
    }

    /// The same through `load_config`, which is what `neard run` calls.
    #[test]
    fn test_load_config_with_validator_pq_key() {
        let dir = tempdir().unwrap();
        init_configs(
            dir.path(),
            Some("localnet".to_string()),
            Some(AccountId::from_str("account.near").unwrap()),
            Some("seed1"),
            1,
            false,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let load = || {
            let near_config = load_config(dir.path(), GenesisValidationMode::UnsafeFast).unwrap();
            near_config.validator_signer.get().unwrap()
        };
        assert_eq!(load().pq_public_key(), None);

        let pq_file = dir.path().join(VALIDATOR_PQ_KEY_FILE);
        let pq_key = write_key(&pq_file, KeyType::MLDSA65, "pq");
        assert_eq!(load().pq_public_key(), Some(pq_key.clone()));

        // A bad file does not fail the start.
        std::fs::write(&pq_file, "not a key file").unwrap();
        assert_eq!(load().pq_public_key(), None);

        // The file name comes from the config.
        write_key(&dir.path().join("custom_pq_key.json"), KeyType::MLDSA65, "pq");
        let config_path = dir.path().join(CONFIG_FILENAME);
        let mut config = Config::from_file_skip_validation(&config_path).unwrap();
        config.validator_pq_key_file = "custom_pq_key.json".to_string();
        config.write_to_file(&config_path).unwrap();
        assert_eq!(load().pq_public_key(), Some(pq_key));
    }

    /// A home dir with the default config and an ed25519 validator key.
    fn home_dir_with_validator_key() -> (TempDir, PublicKey) {
        let dir = tempdir().unwrap();
        Config::default().write_to_file(&dir.path().join(CONFIG_FILENAME)).unwrap();
        let validator_key =
            write_key(&dir.path().join("validator_key.json"), KeyType::ED25519, "validator");
        (dir, validator_key)
    }

    #[test]
    fn test_init_validator_pq_key() {
        let (dir, validator_key) = home_dir_with_validator_key();
        let PublicKey::ED25519(ed25519) = validator_key else { panic!("not ed25519") };
        let pq_file = dir.path().join(VALIDATOR_PQ_KEY_FILE);

        // The key that gets printed parses as the hybrid staking key for the new file.
        let staking_key = init_validator_pq_key(dir.path(), None, false).unwrap();
        let pq_signer = read_pq_signer(&pq_file).unwrap().unwrap();
        let printed = staking_key.to_public_key().to_string();
        assert!(printed.starts_with("secp256k1:"));
        assert_eq!(
            StakingKey::from(printed.parse::<PublicKey>().unwrap()),
            StakingKey::Hybrid { ed25519, pq_hash: pq_signer.key_hash() }
        );
        let key_file = KeyFile::from_file(&pq_file).unwrap();
        assert_eq!(key_file.account_id, AccountId::from_str("validator.near").unwrap());

        // The next run leaves the file untouched and prints the same key.
        let contents = std::fs::read(&pq_file).unwrap();
        assert_eq!(init_validator_pq_key(dir.path(), None, false).unwrap(), staking_key);
        assert_eq!(std::fs::read(&pq_file).unwrap(), contents);

        // With `force` the file gets a new key.
        let new_staking_key = init_validator_pq_key(dir.path(), None, true).unwrap();
        assert_ne!(std::fs::read(&pq_file).unwrap(), contents);
        assert_ne!(new_staking_key, staking_key);
        assert_eq!(new_staking_key.ed25519(), staking_key.ed25519());
        let new_pq_signer = read_pq_signer(&pq_file).unwrap().unwrap();
        assert_eq!(new_staking_key.pq_hash(), Some(&new_pq_signer.key_hash()));
    }

    #[test]
    fn test_init_validator_pq_key_with_custom_validator_key_file() {
        let (dir, _) = home_dir_with_validator_key();
        let custom_file = dir.path().join("custom_validator_key.json");
        let custom_key = write_key(&custom_file, KeyType::ED25519, "custom");
        let PublicKey::ED25519(custom_ed25519) = custom_key else { panic!("not ed25519") };

        let staking_key = init_validator_pq_key(dir.path(), Some(&custom_file), false).unwrap();
        assert_eq!(staking_key.ed25519(), Some(&custom_ed25519));
    }

    #[test]
    fn test_init_validator_pq_key_rejects_bad_files() {
        let (dir, _) = home_dir_with_validator_key();
        let pq_file = dir.path().join(VALIDATOR_PQ_KEY_FILE);
        let validator_file = dir.path().join("validator_key.json");

        // A bad validator key file does not leave an ML-DSA key file behind.
        write_key(&validator_file, KeyType::SECP256K1, "validator");
        assert!(init_validator_pq_key(dir.path(), None, false).is_err());
        std::fs::remove_file(&validator_file).unwrap();
        assert!(init_validator_pq_key(dir.path(), None, false).is_err());
        assert!(!pq_file.exists());

        // A bad ML-DSA key file is not replaced unless `force` is set.
        write_key(&validator_file, KeyType::ED25519, "validator");
        write_key(&pq_file, KeyType::ED25519, "not-pq");
        let contents = std::fs::read(&pq_file).unwrap();
        assert!(init_validator_pq_key(dir.path(), None, false).is_err());
        assert_eq!(std::fs::read(&pq_file).unwrap(), contents);
        assert!(init_validator_pq_key(dir.path(), None, true).is_ok());
        assert!(read_pq_signer(&pq_file).unwrap().is_some());
    }

    #[test]
    fn test_adversarial_mode_config() {
        let config: Config = serde_json::from_value(json!({})).unwrap();
        assert_eq!(config.adversarial_mode, AdversarialMode::None);
        let value = serde_json::to_value(&config).unwrap();
        assert!(value.get("adversarial_mode").is_none());

        for mode in [AdversarialMode::None, AdversarialMode::Rpc] {
            let config: Config =
                serde_json::from_value(json!({ "adversarial_mode": mode })).unwrap();
            assert_eq!(config.adversarial_mode, mode);
            let value = serde_json::to_value(&config).unwrap();
            assert_eq!(value.get("adversarial_mode").is_some(), mode != AdversarialMode::None);
        }
    }

    #[test]
    fn test_old_tracked_config_fields_are_parsed() {
        let json_data = json!({
            "tracked_accounts": ["account1.near", "account2.near"],
            "tracked_shadow_validator": "shadow.near",
            "tracked_shards": [0, 1],
            "tracked_shard_schedule": [[0], [1, 2]]
        });

        let config: Config = serde_json::from_value(json_data).unwrap();

        assert_eq!(
            config.tracked_accounts,
            Some(vec!["account1.near".parse().unwrap(), "account2.near".parse().unwrap()])
        );
        assert_eq!(config.tracked_shadow_validator, Some("shadow.near".parse().unwrap()));
        assert_eq!(config.tracked_shards, Some(vec![ShardId::new(0), ShardId::new(1)]));
        assert_eq!(
            config.tracked_shard_schedule,
            Some(vec![vec![ShardId::new(0)], vec![ShardId::new(1), ShardId::new(2)]])
        );
    }

    #[test]
    fn test_init_config_localnet() {
        // Check that we can initialize the config with multiple shards.
        let temp_dir = tempdir().unwrap();
        init_configs(
            &temp_dir.path(),
            Some("localnet".to_string()),
            None,
            Some("seed1"),
            3,
            false,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let genesis = Genesis::from_file(
            temp_dir.path().join("genesis.json"),
            GenesisValidationMode::UnsafeFast,
        )
        .unwrap();
        assert_eq!(genesis.config.chain_id, "localnet");
        let shard_layout = &genesis.config.shard_layout;
        let shard_ids = shard_layout.shard_ids().collect_vec();
        let [s0, s1, s2] = shard_ids[..] else {
            panic!("Expected 3 shards, got {:?}", shard_ids);
        };
        assert_eq!(
            shard_layout.account_id_to_shard_id(&AccountId::from_str("foobar.near").unwrap()),
            s0
        );
        assert_eq!(
            shard_layout.account_id_to_shard_id(&AccountId::from_str("test0.near").unwrap()),
            s0
        );
        assert_eq!(
            shard_layout.account_id_to_shard_id(&AccountId::from_str("test1.near").unwrap()),
            s1
        );
        assert_eq!(
            shard_layout.account_id_to_shard_id(&AccountId::from_str("test2.near").unwrap()),
            s2
        );
    }

    #[test]
    // Tests that `init_configs()` works if both config and genesis file exists, but the node key and validator key files don't exist.
    // Test does the following:
    // * Initialize all config and key files
    // * Check that the key files exist
    // * Remove the key files
    // * Run the initialization again
    // * Check that the key files got created
    fn test_init_config_localnet_keep_config_create_node_key() {
        let temp_dir = tempdir().unwrap();
        // Initialize all config and key files.
        init_configs(
            &temp_dir.path(),
            Some("localnet".to_string()),
            Some(AccountId::from_str("account.near").unwrap()),
            Some("seed1"),
            3,
            false,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();

        // Check that the key files exist.
        let _genesis =
            Genesis::from_file(temp_dir.path().join("genesis.json"), GenesisValidationMode::Full)
                .unwrap();
        let config = Config::from_file(&temp_dir.path().join(CONFIG_FILENAME)).unwrap();
        let node_key_file = temp_dir.path().join(config.node_key_file);
        let validator_key_file = temp_dir.path().join(config.validator_key_file);
        assert!(node_key_file.exists());
        assert!(validator_key_file.exists());

        // Remove the key files.
        std::fs::remove_file(&node_key_file).unwrap();
        std::fs::remove_file(&validator_key_file).unwrap();

        // Run the initialization again.
        init_configs(
            &temp_dir.path(),
            Some("localnet".to_string()),
            Some(AccountId::from_str("account.near").unwrap()),
            Some("seed1"),
            3,
            false,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();

        // Check that the key files got created.
        let _node_signer = InMemorySigner::from_file(&node_key_file).unwrap();
        let _validator_signer = InMemorySigner::from_file(&validator_key_file).unwrap();
    }

    /// Tests that loading a config.json file works and results in values being
    /// correctly parsed and defaults being applied correctly applied.
    /// We skip config validation since we only care about Config being correctly loaded from file.
    #[test]
    fn test_config_from_file_skip_validation() {
        let base = Path::new(env!("CARGO_MANIFEST_DIR"));

        for (has_gc, path) in
            [(true, "res/example-config-gc.json"), (false, "res/example-config-no-gc.json")]
        {
            let path = base.join(path);
            let data = std::fs::read(path).unwrap();
            let tmp = tempfile::NamedTempFile::new().unwrap();
            tmp.as_file().write_all(&data).unwrap();

            let config = Config::from_file_skip_validation(&tmp.into_temp_path()).unwrap();

            // TODO(mina86): We might want to add more checks.  Looking at all
            // values is probably not worth it but there may be some other defaults
            // we want to ensure that they happen.
            let want_gc = if has_gc {
                GCConfig {
                    gc_blocks_limit: 42,
                    gc_fork_clean_step: 420,
                    gc_num_epochs_to_keep: 24,
                    gc_step_period: Duration::milliseconds(500),
                }
            } else {
                GCConfig {
                    gc_blocks_limit: 2,
                    gc_fork_clean_step: 100,
                    gc_num_epochs_to_keep: 5,
                    gc_step_period: Duration::milliseconds(500),
                }
            };
            assert_eq!(want_gc, config.gc);

            assert_eq!(
                vec![
                    "https://explorer.mainnet.near.org/api/nodes".to_string(),
                    "https://telemetry.nearone.org/nodes".to_string()
                ],
                config.telemetry.endpoints
            );
        }
    }

    #[test]
    fn test_create_localnet_configs_track_single_shard() {
        let num_shards = 4;
        let num_validators = 4;
        let num_non_validators_archival = 2;
        let num_non_validators_rpc = 2;
        let num_non_validators = 2;
        let prefix = "node";

        let (configs, _validator_signers, _network_signers, genesis, _shard_keys) =
            create_localnet_configs(
                num_shards,
                num_validators,
                num_non_validators_archival,
                num_non_validators_rpc,
                num_non_validators,
                prefix,
                // Validators will track single shard but archival and RPC nodes will track all shards.
                TrackedShardsConfig::NoShards,
            );
        assert_eq!(
            configs.len() as u64,
            num_validators
                + num_non_validators_archival
                + num_non_validators_rpc
                + num_non_validators
        );

        // Check validator nodes.
        for i in 0..4 {
            let config = &configs[i];
            assert_eq!(config.archive, false);
            assert!(config.cold_store.is_none());
            assert!(config.split_storage.is_none());
            assert_eq!(
                config.tracked_shards_config.as_ref().unwrap(),
                &TrackedShardsConfig::NoShards
            );
        }

        // Check non-validator archival nodes.
        for i in 4..6 {
            let config = &configs[i];
            assert_eq!(config.archive, true);
            assert_eq!(
                config.cold_store.clone().unwrap().path.unwrap(),
                PathBuf::from("cold-data")
            );
            assert_eq!(config.save_trie_changes.unwrap(), true);
            assert_eq!(
                config.split_storage.clone().unwrap().enable_split_storage_view_client,
                true
            );
            assert_eq!(
                config.tracked_shards_config.as_ref().unwrap(),
                &TrackedShardsConfig::AllShards
            );
        }

        // Check non-validator RPC nodes.
        for i in 6..8 {
            let config = &configs[i];
            assert_eq!(config.archive, false);
            assert!(config.cold_store.is_none());
            assert!(config.split_storage.is_none());
            assert_eq!(
                config.tracked_shards_config.as_ref().unwrap(),
                &TrackedShardsConfig::AllShards
            );
        }

        // Check other non-validator nodes.
        for i in 8..10 {
            let config = &configs[i];
            assert_eq!(config.archive, false);
            assert!(config.cold_store.is_none());
            assert!(config.split_storage.is_none());
            assert_eq!(
                config.tracked_shards_config.as_ref().unwrap(),
                &TrackedShardsConfig::NoShards
            );
        }

        assert_eq!(genesis.config.validators.len() as u64, num_shards);
        assert_eq!(genesis.config.shard_layout.shard_ids().count() as NumShards, num_shards);
    }

    #[test]
    fn test_create_localnet_configs_track_some_shards() {
        let num_shards = 4;
        let num_validators = 4;
        let num_non_validators_archival = 2;
        let num_non_validators_rpc = 2;
        let num_non_validators = 2;
        let prefix = "node";

        // Validators will track 2 shards and non-validators will track all shards.
        let _tracked_shards =
            [ShardUId::new(0, ShardId::new(1)), ShardUId::new(0, ShardId::new(3))];
        // TODO(cloud_archival): When `TrackedShardsConfig::Shards` is added, use it here together with `tracked_shards`.
        let tracked_shards_config = TrackedShardsConfig::AllShards;

        let (configs, _validator_signers, _network_signers, genesis, _shard_keys) =
            create_localnet_configs(
                num_shards,
                num_validators,
                num_non_validators_archival,
                num_non_validators_rpc,
                num_non_validators,
                prefix,
                tracked_shards_config.clone(),
            );
        assert_eq!(
            configs.len() as u64,
            num_validators
                + num_non_validators_archival
                + num_non_validators_rpc
                + num_non_validators
        );

        // Check validator nodes.
        for i in 0..4 {
            let config = &configs[i];
            assert_eq!(config.archive, false);
            assert!(config.cold_store.is_none());
            assert!(config.split_storage.is_none());
            assert_eq!(config.tracked_shards_config.as_ref().unwrap(), &tracked_shards_config);
        }

        // Check non-validator archival nodes.
        for i in 4..6 {
            let config = &configs[i];
            assert_eq!(config.archive, true);
            assert_eq!(
                config.cold_store.clone().unwrap().path.unwrap(),
                PathBuf::from("cold-data")
            );
            assert_eq!(config.save_trie_changes.unwrap(), true);
            assert_eq!(
                config.split_storage.clone().unwrap().enable_split_storage_view_client,
                true
            );
            assert_eq!(
                config.tracked_shards_config.as_ref().unwrap(),
                &TrackedShardsConfig::AllShards
            );
        }

        // Check non-validator RPC nodes.
        for i in 6..8 {
            let config = &configs[i];
            assert_eq!(config.archive, false);
            assert!(config.cold_store.is_none());
            assert!(config.split_storage.is_none());
            assert_eq!(
                config.tracked_shards_config.as_ref().unwrap(),
                &TrackedShardsConfig::AllShards
            );
        }

        // Check other non-validator nodes.
        for i in 8..10 {
            let config = &configs[i];
            assert_eq!(config.archive, false);
            assert!(config.cold_store.is_none());
            assert!(config.split_storage.is_none());
            assert_eq!(config.tracked_shards_config.as_ref().unwrap(), &tracked_shards_config);
        }

        assert_eq!(genesis.config.validators.len() as u64, num_shards);
        assert_eq!(genesis.config.shard_layout.shard_ids().count() as NumShards, num_shards);
    }

    #[test]
    fn test_generate_or_load_key() {
        let tmp = tempfile::tempdir().unwrap();
        let home_dir = tmp.path();

        let r#gen = move |filename: &str, account: &str, seed: &str| {
            generate_or_load_key(
                home_dir,
                filename,
                if account.is_empty() { None } else { Some(account.parse().unwrap()) },
                if seed.is_empty() { None } else { Some(seed) },
            )
        };

        let test_ok = |filename: &str, account: &str, seed: &str| {
            let result = r#gen(filename, account, seed);
            let key = result.unwrap().unwrap();
            assert!(home_dir.join("key").exists());
            if !account.is_empty() {
                assert_eq!(account, key.get_account_id().as_str());
            }
            key
        };

        let test_err = |filename: &str, account: &str, seed: &str| {
            let result = r#gen(filename, account, seed);
            assert!(result.is_err());
        };

        // account_id == None → do nothing, return None
        assert!(generate_or_load_key(home_dir, "key", None, None).unwrap().is_none());
        assert!(!home_dir.join("key").exists());

        // account_id == Some, file doesn’t exist → create new key
        let key = test_ok("key", "fred", "");

        // file exists → load key, compare account if given
        assert!(key == test_ok("key", "", ""));
        assert!(key == test_ok("key", "fred", ""));
        test_err("key", "barney", "");

        // test_seed == Some → the same key is generated (same signature is produced)
        let k1 = test_ok("k1", "fred", "foo");
        let k2 = test_ok("k2", "barney", "foo");
        let k3 = test_ok("k3", "fred", "bar");

        let data: &[u8] = b"Example data for signature test";
        assert!(k1.public_key() == k2.public_key() && k1.sign(&data) == k2.sign(&data));
        assert!(k1 != k3);

        // file contains invalid JSON -> should return an error
        {
            let mut file = std::fs::File::create(&home_dir.join("bad_key")).unwrap();
            writeln!(file, "not JSON").unwrap();
        }
        test_err("bad_key", "fred", "");
    }

    #[test]
    fn detects_view_client_throttle_period() {
        let json = r#"{ "view_client_throttle_period": "10s" }"#;
        let deprecated = Config::deprecated_fields_in_json(json);
        assert_eq!(
            deprecated,
            vec![("view_client_throttle_period", "state_request_throttle_period")]
        );
    }

    #[test]
    fn detects_view_client_num_state_requests() {
        let json = r#"{ "view_client_num_state_requests_per_throttle_period": 256 }"#;
        let deprecated = Config::deprecated_fields_in_json(json);
        assert_eq!(
            deprecated,
            vec![(
                "view_client_num_state_requests_per_throttle_period",
                "state_requests_per_throttle_period"
            )]
        );
    }

    #[test]
    fn detects_both_deprecated_fields() {
        let json = r#"
        {
            "view_client_throttle_period": "10s",
            "view_client_num_state_requests_per_throttle_period": 256
        }
        "#;
        let mut deprecated = Config::deprecated_fields_in_json(json);
        deprecated.sort(); // order is implementation detail
        assert_eq!(
            deprecated,
            vec![
                (
                    "view_client_num_state_requests_per_throttle_period",
                    "state_requests_per_throttle_period"
                ),
                ("view_client_throttle_period", "state_request_throttle_period"),
            ]
        );
    }

    #[test]
    fn no_deprecated_fields_on_clean_config() {
        let json = r#"{ "state_request_throttle_period": "10s" }"#;
        assert!(Config::deprecated_fields_in_json(json).is_empty());
    }
}
