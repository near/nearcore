#[cfg(unix)]
use anyhow::Context;
use near_async::ActorSystem;
use near_chain_configs::{GenesisValidationMode, TrackedShardsConfig};
use near_client::ConfigUpdater;
use near_client::client_actor::ShutdownReason;
use near_cloud_archive_tool::CloudArchiveCommand;
use near_cold_store_tool::ColdStoreCommand;
use near_config_utils::DownloadConfigType;
use near_database_tool::commands::DatabaseCommand;
use near_dyn_configs::{UpdatableConfigLoader, UpdatableConfigLoaderError, UpdatableConfigs};
use near_flat_storage::commands::FlatStorageCommand;
use near_fork_network::cli::ForkNetworkCommand;
use near_jsonrpc_primitives::types::light_client::RpcLightClientExecutionProofResponse;
use near_mirror::MirrorCommand;
use near_o11y::tracing_subscriber::EnvFilter;
use near_o11y::{
    BuildEnvFilterError, EnvFilterBuilder, default_subscriber,
    default_subscriber_with_opentelemetry,
};
use near_ping::PingCommand;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::compute_root_from_path;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{Gas, NumSeats, NumShards, ProtocolVersion, ShardId};
use near_replay_archive_tool::ReplayArchiveCommand;
use near_replay_tool::ReplayCommand;
use near_state_viewer::StateViewerSubCommand;
use near_store::db::RocksDB;
use near_store::{Mode, ShardUId};
use near_undo_block::cli::UndoBlockCommand;
use serde_json::Value;
use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::sync::broadcast::Receiver;
#[cfg(feature = "dump-test-contract")]
use {
    near_dump_test_contract::DumpTestContractCommand, near_network::tcp,
    near_primitives::epoch_manager::EpochConfigStore,
};

/// Marker file written inside the hot store directory to signal that the data
/// directory should be wiped on the next startup for epoch sync re-bootstrap.
const EPOCH_SYNC_DATA_RESET_MARKER_FILE_NAME: &str = ".EPOCH_SYNC_DATA_RESET";

/// Signal received by the shutdown handler.
#[derive(Debug)]
enum ShutdownSignal {
    OsSignal(String),
    ClientShutdown(ShutdownReason),
}

/// NEAR Protocol Node
#[derive(clap::Parser)]
#[clap(version = crate::NEARD_VERSION_STRING.as_str())]
#[clap(subcommand_required = true, arg_required_else_help = true)]
pub(super) struct NeardCmd {
    #[clap(flatten)]
    opts: NeardOpts,
    #[clap(subcommand)]
    subcmd: NeardSubCommand,
}

impl NeardCmd {
    pub(super) fn parse_and_run() -> anyhow::Result<()> {
        let neard_cmd: Self = clap::Parser::parse();

        // Enable logging of the current thread.
        let _subscriber_guard = default_subscriber(
            make_env_filter(neard_cmd.opts.verbose_target())?,
            &neard_cmd.opts.o11y,
        )
        .local();

        tracing::info!(
            target: "neard",
            version = crate::NEARD_VERSION,
            build = crate::NEARD_BUILD,
            commit = crate::NEARD_COMMIT,
            latest_protocol = near_primitives::version::PROTOCOL_VERSION
        );

        let home_dir = neard_cmd.opts.home.clone();
        let genesis_validation = if neard_cmd.opts.unsafe_fast_startup {
            GenesisValidationMode::UnsafeFast
        } else {
            GenesisValidationMode::Full
        };

        match neard_cmd.subcmd {
            NeardSubCommand::Init(cmd) => cmd.run(&home_dir)?,
            NeardSubCommand::Localnet(cmd) => cmd.run(&home_dir)?,
            NeardSubCommand::Run(cmd) => cmd.run(
                &home_dir,
                genesis_validation,
                neard_cmd.opts.verbose_target(),
                &neard_cmd.opts.o11y,
            ),

            NeardSubCommand::StateViewer(cmd) => {
                let mode = if cmd.read_write { Mode::ReadWrite } else { Mode::ReadOnly };
                cmd.subcmd.run(&home_dir, genesis_validation, mode, cmd.store_temperature);
            }

            NeardSubCommand::VerifyProof(cmd) => {
                cmd.run();
            }
            NeardSubCommand::Ping(cmd) => {
                cmd.run()?;
            }
            NeardSubCommand::Mirror(cmd) => {
                cmd.run()?;
            }
            NeardSubCommand::CloudArchive(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::ColdStore(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::FlatStorage(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::ValidateConfig(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::UndoBlock(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::Database(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::ForkNetwork(cmd) => {
                cmd.run(
                    &home_dir,
                    genesis_validation,
                    neard_cmd.opts.verbose_target(),
                    &neard_cmd.opts.o11y,
                )?;
            }
            NeardSubCommand::ReplayArchive(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            NeardSubCommand::Replay(cmd) => {
                cmd.run(&home_dir, genesis_validation)?;
            }
            #[cfg(feature = "dump-test-contract")]
            NeardSubCommand::DumpTestContracts(cmd) => {
                cmd.run()?;
            }
            #[cfg(feature = "dump-test-contract")]
            NeardSubCommand::DumpEpochConfigs(cmd) => {
                cmd.run(&home_dir)?;
            }
        };
        Ok(())
    }
}

#[derive(clap::Parser)]
pub(super) struct StateViewerCommand {
    /// By default state viewer opens rocks DB in the read only mode, which allows it to run
    /// multiple instances in parallel and be sure that no unintended changes get written to the DB.
    /// In case an operation needs to write to caches, a read-write mode may be needed.
    #[clap(long, short = 'w')]
    read_write: bool,
    /// What store temperature should the state viewer open. Allowed values are hot and cold but
    /// cold is only available when cold_store is configured.
    /// Cold temperature actually means the split store will be used.
    #[clap(long, short = 't', default_value = "hot")]
    store_temperature: near_store::Temperature,
    #[clap(subcommand)]
    subcmd: StateViewerSubCommand,
}

#[derive(clap::Parser, Debug)]
struct NeardOpts {
    /// Sets verbose logging for the given target, or for all targets if no
    /// target is given.
    #[clap(long, name = "target")]
    verbose: Option<Option<String>>,
    /// Directory for config and data.
    #[clap(long, value_parser, default_value_os = crate::DEFAULT_HOME.as_os_str())]
    home: PathBuf,
    /// Skips consistency checks of genesis.json (and records.json) upon startup.
    /// Let's you start `neard` slightly faster.
    #[clap(long)]
    unsafe_fast_startup: bool,
    /// Enables export of span data using opentelemetry protocol.
    #[clap(flatten)]
    o11y: near_o11y::Options,
}

impl NeardOpts {
    // TODO(nikurt): Delete in 1.38 or later.
    pub fn verbose_target(&self) -> Option<&str> {
        self.verbose.as_ref().map(|inner| {
            tracing::error!(target: "neard", "--verbose flag is deprecated, please use RUST_LOG or log_config.json instead");
            inner.as_ref().map_or("", String::as_str)
        })
    }
}

#[derive(clap::Parser)]
pub(super) enum NeardSubCommand {
    /// Initializes NEAR configuration
    Init(InitCmd),

    /// Runs NEAR node
    Run(RunCmd),

    /// Sets up local configuration with all necessary files (validator key, node key, genesis and
    /// config)
    Localnet(LocalnetCmd),

    /// View DB state.
    #[clap(name = "view-state", alias = "view_state")]
    StateViewer(StateViewerCommand),

    /// Verify proofs
    #[clap(alias = "verify_proof")]
    VerifyProof(VerifyProofSubCommand),

    /// Connects to a NEAR node and sends ping messages to it, printing stats to
    /// stdout.
    Ping(PingCommand),

    /// Mirror transactions from a source chain to a test chain with state forked
    /// from it, reproducing traffic and state as closely as possible.
    Mirror(MirrorCommand),

    /// Cloud archive reader tools.
    #[clap(name = "cloud-archive")]
    CloudArchive(CloudArchiveCommand),

    /// Testing tool for cold storage
    ColdStore(ColdStoreCommand),

    /// Flat storage related tooling.
    FlatStorage(FlatStorageCommand),

    /// validate config files including genesis.json and config.json
    ValidateConfig(ValidateConfigCommand),

    /// reset the head of the chain locally to the prev block of current head
    UndoBlock(UndoBlockCommand),

    /// Set of commands to run on database
    Database(DatabaseCommand),

    /// Resets the network into a forked network at the given block height and state.
    ForkNetwork(ForkNetworkCommand),

    /// Replays the blocks in the chain from an archival node.
    ReplayArchive(ReplayArchiveCommand),

    /// Replay chunks from a database snapshot and verify results.
    Replay(ReplayCommand),

    #[cfg(feature = "dump-test-contract")]
    /// Placeholder for test contracts subcommand
    DumpTestContracts(DumpTestContractCommand),

    #[cfg(feature = "dump-test-contract")]
    /// Dump hard-coded epoch configs into JSON files
    DumpEpochConfigs(DumpEpochConfigsCommand),
}

#[allow(unused)]
#[derive(Debug, Clone)]
enum FirstProtocolVersion {
    Since(ProtocolVersion),
    Latest,
}

impl FromStr for FirstProtocolVersion {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        match input {
            "latest" => Ok(FirstProtocolVersion::Latest),
            _ => input
                .parse::<ProtocolVersion>()
                .map(FirstProtocolVersion::Since)
                .map_err(|_| format!("Invalid value for FirstProtocolVersion: {}", input)),
        }
    }
}

#[derive(clap::Parser)]
pub(super) struct InitCmd {
    /// Download the verified NEAR genesis file automatically.
    #[clap(long)]
    download_genesis: bool,
    /// Download the verified NEAR config file automatically.
    /// Can be one of "validator", "rpc", and "archival".
    /// If flag is present with no value, defaults to "validator".
    #[clap(long, default_missing_value = "validator", num_args(0..=1))]
    download_config: Option<String>,
    /// Makes block production fast (TESTING ONLY).
    #[clap(long)]
    fast: bool,
    /// Account ID for the validator key.
    #[clap(long)]
    account_id: Option<String>,
    /// Chain ID, by default creates new random.
    #[clap(long, value_parser(clap::builder::NonEmptyStringValueParser::new()))]
    chain_id: Option<String>,
    /// Specify a custom download URL for the genesis file.
    #[clap(long)]
    download_genesis_url: Option<String>,
    /// Specify a custom download URL for the records file.
    #[clap(long)]
    download_records_url: Option<String>,
    /// Specify a custom download URL for the config file.
    #[clap(long)]
    download_config_url: Option<String>,
    /// Genesis file to use when initializing testnet (including downloading).
    #[clap(long)]
    genesis: Option<String>,
    /// Initialize boots nodes in <node_key>@<ip_addr> format separated by commas
    /// to bootstrap the network and store them in config.json
    #[clap(long)]
    boot_nodes: Option<String>,
    /// Number of shards to initialize the chain with.
    #[clap(long, default_value = "1")]
    num_shards: NumShards,
    /// Specify private key generated from seed (TESTING ONLY).
    #[clap(long)]
    test_seed: Option<String>,
    /// Customize max_gas_burnt_view runtime limit.  If not specified, value
    /// from genesis configuration will be taken.
    #[clap(long)]
    max_gas_burnt_view: Option<Gas>,
}

/// Warns if unsupported build of the executable is used on mainnet or testnet.
///
/// Warns when running a debug or nightly build on mainnet or testnet.
///
/// The detection is done by checking that `NEAR_RELEASE_BUILD` environment
/// variable was set to `release` during compilation (set by build.rs for
/// release profile builds) and that the `nightly` feature is not enabled.
fn check_release_build(chain: &str) {
    let is_release_build =
        option_env!("NEAR_RELEASE_BUILD") == Some("release") && !cfg!(feature = "nightly");
    if !is_release_build
        && [near_primitives::chains::MAINNET, near_primitives::chains::TESTNET].contains(&chain)
    {
        tracing::warn!(
            target: "neard",
            %chain,
            concat!(
                "running a debug or nightly neard build on this chain is not recommended, ",
                "consider recompiling with `cargo build -p neard --release`",
            ),
        );
    }
}

/// Panics when attempting to run a mainnet or testnet validator on an
/// unsupported CPU architecture.
///
/// x86_64 is currently the only supported platform for mainnet or testnet
/// validators. Running a validator on any other architecture (e.g. aarch64/ARM)
/// risks diverging from the rest of the network, so we refuse to start rather
/// than risk producing invalid blocks.
fn check_validator_arch(chain: &str, is_validator: bool) {
    if !cfg!(target_arch = "x86_64")
        && is_validator
        && [near_primitives::chains::MAINNET, near_primitives::chains::TESTNET].contains(&chain)
    {
        panic!(
            "running a {chain} validator on the {} architecture is not supported; \
             validators must run on x86_64",
            std::env::consts::ARCH
        );
    }
}

impl InitCmd {
    pub(super) fn run(self, home_dir: &Path) -> anyhow::Result<()> {
        // TODO: Check if `home` exists. If exists check what networks we already have there.
        if (self.download_genesis || self.download_genesis_url.is_some()) && self.genesis.is_some()
        {
            anyhow::bail!("Please give either --genesis or --download-genesis, not both.");
        }

        if let Some(chain) = self.chain_id.as_ref() {
            check_release_build(chain)
        }

        let download_config_type = if let Some(config_type) = self.download_config.as_deref() {
            Some(DownloadConfigType::from_str(config_type)?)
        } else {
            None
        };

        nearcore::init_configs(
            home_dir,
            self.chain_id,
            self.account_id.and_then(|account_id| account_id.parse().ok()),
            self.test_seed.as_deref(),
            self.num_shards,
            self.fast,
            self.genesis.as_deref(),
            self.download_genesis,
            self.download_genesis_url.as_deref(),
            self.download_records_url.as_deref(),
            download_config_type,
            self.download_config_url.as_deref(),
            self.boot_nodes.as_deref(),
            self.max_gas_burnt_view,
        )
        .context("Failed to initialize configs")
    }
}

#[derive(clap::Parser)]
pub(super) struct RunCmd {
    /// Configure node to run as archival node which prevents deletion of old
    /// blocks.  This is a persistent setting; once client is started as
    /// archival node, it cannot be run in non-archival mode.
    #[clap(long)]
    archive: bool,
    /// Set the boot nodes to bootstrap network from.
    #[clap(long)]
    boot_nodes: Option<String>,
    /// Whether to re-establish connections from the ConnectionStore on startup
    #[clap(long)]
    connect_to_reliable_peers_on_startup: Option<bool>,
    /// Minimum number of peers to start syncing/producing blocks
    #[clap(long)]
    min_peers: Option<usize>,
    /// Customize network listening address (useful for running multiple nodes on the same machine).
    #[clap(long)]
    network_addr: Option<SocketAddr>,
    /// Set this to false to only produce blocks when there are txs or receipts (default true).
    #[clap(long)]
    produce_empty_blocks: Option<bool>,
    /// Customize RPC listening address (useful for running multiple nodes on
    /// the same machine).  Ignored if ‘--disable-rpc’ is given.
    #[cfg(feature = "json_rpc")]
    #[clap(long)]
    rpc_addr: Option<String>,
    /// Export prometheus metrics on an additional listening address, which is useful
    /// for having separate access restrictions for the RPC and prometheus endpoints.
    /// Ignored if RPC http server is disabled, see 'rpc_addr'.
    #[cfg(feature = "json_rpc")]
    #[clap(long)]
    rpc_prometheus_addr: Option<String>,
    /// Disable the RPC endpoint.  This is a no-op on builds which don’t support
    /// RPC endpoint.
    #[clap(long)]
    #[allow(dead_code)]
    disable_rpc: bool,
    /// Customize telemetry url.
    #[clap(long)]
    telemetry_url: Option<String>,
    /// Customize max_gas_burnt_view runtime limit.  If not specified, either
    /// value given at 'init' (i.e. present in config.json) or one from genesis
    /// configuration will be taken.
    #[clap(long)]
    max_gas_burnt_view: Option<Gas>,
}

impl RunCmd {
    pub(super) fn run(
        self,
        home_dir: &Path,
        genesis_validation: GenesisValidationMode,
        verbose_target: Option<&str>,
        o11y_opts: &near_o11y::Options,
    ) {
        // Load configs from home.
        let mut near_config = nearcore::config::load_config(home_dir, genesis_validation)
            .unwrap_or_else(|e| panic!("Error loading config: {:#}", e));

        check_release_build(&near_config.client_config.chain_id);
        check_validator_arch(
            &near_config.client_config.chain_id,
            near_config.validator_signer.get().is_some(),
        );
        check_kernel_params();

        // Set current version in client config.
        near_config.client_config.version = crate::neard_version();
        // Override some parameters from command line.
        if let Some(produce_empty_blocks) = self.produce_empty_blocks {
            near_config.client_config.produce_empty_blocks = produce_empty_blocks;
        }
        if let Some(connect_to_reliable_peers_on_startup) =
            self.connect_to_reliable_peers_on_startup
        {
            near_config.network_config.connect_to_reliable_peers_on_startup =
                connect_to_reliable_peers_on_startup;
        }
        if let Some(boot_nodes) = self.boot_nodes {
            if !boot_nodes.is_empty() {
                near_config.network_config.peer_store.boot_nodes = boot_nodes
                    .split(',')
                    .map(|chunk| chunk.parse().expect("Failed to parse PeerInfo"))
                    .collect();
            }
        }
        if let Some(min_peers) = self.min_peers {
            near_config.client_config.min_num_peers = min_peers;
        }
        if let Some(network_addr) = self.network_addr {
            near_config.network_config.node_addr =
                Some(near_network::tcp::ListenerAddr::new(network_addr));
        }
        #[cfg(feature = "json_rpc")]
        if self.disable_rpc {
            near_config.rpc_config = None;
        } else {
            if let Some(rpc_addr) = self.rpc_addr {
                near_config.rpc_config.get_or_insert_with(Default::default).addr =
                    tcp::ListenerAddr::new(rpc_addr.parse().unwrap());
            }
            if let Some(rpc_prometheus_addr) = self.rpc_prometheus_addr {
                near_config.rpc_config.get_or_insert_with(Default::default).prometheus_addr =
                    Some(rpc_prometheus_addr);
            }
        }
        if let Some(telemetry_url) = self.telemetry_url {
            if !telemetry_url.is_empty() {
                near_config.telemetry_config.endpoints.push(telemetry_url);
            }
        }
        if self.archive {
            near_config.client_config.archive = true;
        }
        if self.max_gas_burnt_view.is_some() {
            near_config.client_config.max_gas_burnt_view = self.max_gas_burnt_view;
        }

        #[cfg(feature = "sandbox")]
        {
            if near_config.client_config.chain_id == near_primitives::chains::MAINNET
                || near_config.client_config.chain_id == near_primitives::chains::TESTNET
            {
                eprintln!(
                    "Sandbox node can only run dedicate localnet, cannot connect to a network"
                );
                std::process::exit(1);
            }
        }

        // Resolve the hot store path from config (before config is moved).
        let hot_store_path = home_dir
            .join(near_config.config.store.path.as_deref().unwrap_or_else(|| Path::new("data")));

        // Check for epoch sync data reset marker from a previous run.
        check_epoch_sync_data_reset_marker(&hot_store_path, near_config.client_config.archive);

        let (tx_crash, mut rx_crash) = broadcast::channel::<ShutdownReason>(16);
        let (tx_config_update, rx_config_update) =
            broadcast::channel::<Result<UpdatableConfigs, Arc<UpdatableConfigLoaderError>>>(16);
        let tokio_runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("Failed to create tokio runtime");

        tokio_runtime.block_on(async move {
            // Initialize the subscriber that takes care of both logging and tracing.
            let _subscriber_guard = default_subscriber_with_opentelemetry(
                make_env_filter(verbose_target).unwrap(),
                o11y_opts,
                near_config.client_config.chain_id.clone(),
                near_config.network_config.node_key.public_key().clone(),
                near_config.network_config.validator.account_id(),
            )
            .await
            .global();

            let updatable_configs = nearcore::dyn_config::read_updatable_configs(home_dir)
                .unwrap_or_else(|e| panic!("Error reading dynamic configs: {:#}", e));
            let mut updatable_config_loader =
                UpdatableConfigLoader::new(updatable_configs.clone(), tx_config_update);
            let config_updater = ConfigUpdater::new(rx_config_update);

            let start_result = nearcore::start_with_config_and_synchronization(
                home_dir,
                near_config,
                ActorSystem::new(),
                Some(tx_crash),
                Some(config_updater),
            )
            .await;
            if let Err(err) = &start_result {
                if err.is::<nearcore::MissingAdversaryConsentError>() {
                    tracing::error!(target: "neard", %err, "refusing to start the node");
                    process::exit(1);
                }
            }
            let nearcore::NearNode { cold_store_loop_handle, resharding_handle, .. } =
                start_result.expect("start_with_config");

            let sig = loop {
                let sig = wait_for_interrupt_signal(home_dir, &mut rx_crash).await;
                match &sig {
                    ShutdownSignal::OsSignal(s) if s == "SIGHUP" => {
                        let maybe_updatable_configs =
                            nearcore::dyn_config::read_updatable_configs(home_dir);
                        updatable_config_loader.reload(maybe_updatable_configs);
                    }
                    _ => break sig,
                }
            };

            // Write marker if this is an epoch sync data reset shutdown.
            let needs_restart =
                matches!(&sig, ShutdownSignal::ClientShutdown(ShutdownReason::EpochSyncDataReset));
            if needs_restart {
                write_epoch_sync_data_reset_marker(&hot_store_path);
            }

            tracing::warn!(target: "neard", ?sig, "stopping, this may take a few minutes");
            if let Some(handle) = cold_store_loop_handle {
                handle.store(false, std::sync::atomic::Ordering::Relaxed);
            }
            resharding_handle.0.stop();
            near_async::shutdown_all_actors();
            // Disable the subscriber to properly shutdown the tracer.
            near_o11y::reload(Some("error"), None, Some("off"), None).unwrap();

            // Re-exec after shutting down actors. We skip RocksDB shutdown since
            // the data directory will be wiped on the next startup anyway.
            if needs_restart {
                exec_restart();
            }
        });
        tracing::info!(target: "neard", "waiting for rocksdb to gracefully shutdown");
        RocksDB::block_until_all_instances_are_dropped();
    }
}

/// Checks for the epoch sync data reset marker and deletes the data directory if found.
/// Archival nodes skip deletion to prevent accidental data loss.
fn check_epoch_sync_data_reset_marker(hot_store_path: &Path, is_archival: bool) {
    let marker_path = hot_store_path.join(EPOCH_SYNC_DATA_RESET_MARKER_FILE_NAME);
    if !marker_path.exists() {
        return;
    }
    if is_archival {
        tracing::warn!(target: "neard", "epoch sync data reset marker found but node is archival, ignoring");
    } else {
        tracing::info!(target: "neard", ?hot_store_path, "epoch sync data reset marker found, deleting data directory");
        std::fs::remove_dir_all(hot_store_path)
            .expect("failed to delete data directory for epoch sync reset");
    }
}

/// Writes the epoch sync data reset marker file inside the hot store directory.
/// On next startup, this marker signals that the data directory should be wiped.
fn write_epoch_sync_data_reset_marker(hot_store_path: &Path) {
    let marker_path = hot_store_path.join(EPOCH_SYNC_DATA_RESET_MARKER_FILE_NAME);
    // Ensure the data directory exists (it should, since we're running).
    std::fs::create_dir_all(hot_store_path)
        .expect("failed to create data directory for reset marker");
    std::fs::write(&marker_path, b"").expect("failed to write epoch sync reset marker");
    // Fsync the marker file and the parent directory to ensure the directory
    // entry is durably persisted (fsync on the file alone is not sufficient
    // on all filesystems).
    std::fs::File::open(&marker_path)
        .and_then(|f| f.sync_all())
        .expect("failed to fsync reset marker file");
    std::fs::File::open(hot_store_path)
        .and_then(|d| d.sync_all())
        .expect("failed to fsync hot store directory");
    tracing::info!(target: "neard", ?marker_path, "epoch sync data reset marker written");
}

/// On non-unix platforms, exec is not available.
#[cfg(not(unix))]
fn exec_restart() {
    tracing::warn!(
        target: "neard",
        "automatic restart after epoch sync data reset is not supported on this platform, \
         please restart manually"
    );
}

/// Re-execs the current process with the same arguments.
/// On success, this function never returns (the process image is replaced).
#[cfg(unix)]
fn exec_restart() {
    use std::env::{args_os, current_exe};
    use std::os::unix::process::CommandExt;
    use std::process::Command;

    let binary = current_exe().expect("failed to determine current executable path");
    let args: Vec<_> = args_os().skip(1).collect();

    tracing::info!(target: "neard", ?binary, ?args, "restarting process after epoch sync data reset");

    // exec() replaces the process image. If it returns, it failed.
    let err = Command::new(&binary).args(&args).exec();
    panic!("failed to exec {:?}: {}", binary, err);
}

#[cfg(not(unix))]
async fn wait_for_interrupt_signal(
    _home_dir: &Path,
    mut _rx_crash: &Receiver<ShutdownReason>,
) -> ShutdownSignal {
    // TODO(#6372): Support graceful shutdown on windows.
    tokio::signal::ctrl_c().await.unwrap();
    ShutdownSignal::OsSignal("Ctrl+C".to_string())
}

#[cfg(unix)]
async fn wait_for_interrupt_signal(
    _home_dir: &Path,
    rx_crash: &mut Receiver<ShutdownReason>,
) -> ShutdownSignal {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sigint = signal(SignalKind::interrupt()).unwrap();
    let mut sigterm = signal(SignalKind::terminate()).unwrap();
    let mut sighup = signal(SignalKind::hangup()).unwrap();

    tokio::select! {
         _ = sigint.recv()  => ShutdownSignal::OsSignal("SIGINT".to_string()),
         _ = sigterm.recv() => ShutdownSignal::OsSignal("SIGTERM".to_string()),
         _ = sighup.recv() => ShutdownSignal::OsSignal("SIGHUP".to_string()),
         Ok(reason) = rx_crash.recv() => ShutdownSignal::ClientShutdown(reason),
    }
}

#[derive(clap::Parser)]
pub(super) struct LocalnetCmd {
    /// Number of shards to initialize the localnet with.
    #[clap(short = 's', long, default_value = "1")]
    shards: NumShards,
    /// Number of validators to initialize the localnet with.
    #[clap(short = 'v', long, alias = "v", default_value = "4")]
    validators: NumSeats,
    /// Number of non-validator archival nodes to initialize the localnet with.
    /// They are created in addition to the other non-validators.
    /// The archival nodes will have split storage (hot + cold) and they will track all shards.
    #[clap(long, default_value = "0")]
    non_validators_archival: NumSeats,
    /// Number of non-validator RPC nodes to initialize the localnet with.
    /// They are created in addition to the other non-validators.
    /// The RPC nodes will track all shards.
    #[clap(long, default_value = "0")]
    non_validators_rpc: NumSeats,
    /// Number of non-validators to initialize the localnet with.
    /// Prefer `--non_validators_archival` and `--non_validators_rpc`
    /// to create non-validator nodes configured for the archival and RPC roles.
    #[clap(short = 'n', long, alias = "n", default_value = "0")]
    non_validators: NumSeats,
    /// Prefix for the directory name for each node with (e.g. ‘node’ results in
    /// ‘node0’, ‘node1’, ...)
    #[clap(long, default_value = "node")]
    prefix: String,
    /// Comma separated list of shards to track, the word 'all' to track all shards or the word 'none' to track no shards.
    #[clap(long, default_value = "all")]
    tracked_shards: String,
}

impl LocalnetCmd {
    /// Parses the `--tracked-shards` value: `all`, `none`, or a comma separated list of shard
    /// ids from the localnet's shard layout.
    fn parse_tracked_shards(
        tracked_shards: &str,
        shard_layout: &ShardLayout,
    ) -> anyhow::Result<TrackedShardsConfig> {
        if tracked_shards.eq_ignore_ascii_case("all") {
            return Ok(TrackedShardsConfig::AllShards);
        }
        if tracked_shards.eq_ignore_ascii_case("none") {
            return Ok(TrackedShardsConfig::NoShards);
        }
        let mut shard_uids = Vec::new();
        for shard_id in tracked_shards.split(',') {
            let shard_id = shard_id.trim();
            let shard_id: ShardId = shard_id.parse().with_context(|| {
                format!("invalid shard id {shard_id:?} in --tracked-shards {tracked_shards:?}")
            })?;
            if !shard_layout.shard_ids().any(|id| id == shard_id) {
                let mut valid_shard_ids: Vec<ShardId> = shard_layout.shard_ids().collect();
                valid_shard_ids.sort();
                anyhow::bail!(
                    "shard id {shard_id} in --tracked-shards is not in the localnet shard layout, valid shard ids: {valid_shard_ids:?}"
                );
            }
            let shard_uid = ShardUId::from_shard_id_and_layout(shard_id, shard_layout);
            if !shard_uids.contains(&shard_uid) {
                shard_uids.push(shard_uid);
            }
        }
        Ok(TrackedShardsConfig::Shards(shard_uids))
    }

    pub(super) fn run(self, home_dir: &Path) -> anyhow::Result<()> {
        let shard_layout = nearcore::config::localnet_shard_layout(self.shards);
        let tracked_shards_config =
            Self::parse_tracked_shards(&self.tracked_shards, &shard_layout)?;
        nearcore::config::init_localnet_configs(
            home_dir,
            self.shards,
            self.validators,
            self.non_validators_archival,
            self.non_validators_rpc,
            self.non_validators,
            &self.prefix,
            tracked_shards_config,
        );
        Ok(())
    }
}

#[derive(thiserror::Error, Debug, PartialEq)]
pub enum VerifyProofError {
    #[error("invalid outcome root proof")]
    InvalidOutcomeRootProof,
    #[error("invalid block hash proof")]
    InvalidBlockHashProof,
}

#[derive(clap::Parser)]
pub struct VerifyProofSubCommand {
    #[clap(long)]
    json_file_path: String,
}

impl VerifyProofSubCommand {
    /// Verifies light client transaction proof (result of the EXPERIMENTAL_light_client_proof RPC call).
    /// Returns the Hash and height of the block that transaction belongs to, and root of the light block merkle tree.
    pub fn run(self) -> ((CryptoHash, u64), CryptoHash) {
        let file = File::open(Path::new(self.json_file_path.as_str()))
            .with_context(|| "Could not open proof file.")
            .unwrap();
        let reader = BufReader::new(file);
        let light_client_rpc_response: Value =
            serde_json::from_reader(reader).with_context(|| "Failed to deserialize JSON.").unwrap();
        Self::verify_json(light_client_rpc_response).unwrap()
    }

    pub fn verify_json(
        light_client_rpc_response: Value,
    ) -> Result<((CryptoHash, u64), CryptoHash), VerifyProofError> {
        let light_client_proof: RpcLightClientExecutionProofResponse =
            serde_json::from_value(light_client_rpc_response["result"].clone()).unwrap();

        println!(
            "Verifying light client proof for txn id: {:?}",
            light_client_proof.outcome_proof.id
        );
        let outcome_hashes = light_client_proof.outcome_proof.to_hashes();
        println!("Hashes of the outcome are: {:?}", outcome_hashes);

        let outcome_hash = CryptoHash::hash_borsh(&outcome_hashes);
        println!("Hash of the outcome is: {:?}", outcome_hash);

        let outcome_shard_root =
            compute_root_from_path(&light_client_proof.outcome_proof.proof, outcome_hash);
        println!("Shard outcome root is: {:?}", outcome_shard_root);
        let block_outcome_root = compute_root_from_path(
            &light_client_proof.outcome_root_proof,
            CryptoHash::hash_borsh(outcome_shard_root),
        );
        println!("Block outcome root is: {:?}", block_outcome_root);

        if light_client_proof.block_header_lite.inner_lite.outcome_root != block_outcome_root {
            println!(
                "{}",
                yansi::Paint::default(format!(
                    "ERROR: computed outcome root: {:?} doesn't match the block one {:?}.",
                    block_outcome_root,
                    light_client_proof.block_header_lite.inner_lite.outcome_root
                ))
                .fg(yansi::Color::Red)
                .bold()
            );
            return Err(VerifyProofError::InvalidOutcomeRootProof);
        }
        let block_hash = light_client_proof.outcome_proof.block_hash;

        if light_client_proof.block_header_lite.hash()
            != light_client_proof.outcome_proof.block_hash
        {
            println!(
                "{}",
                yansi::Paint::default(format!(
                    "ERROR: block hash from header lite {:?} doesn't match the one from outcome proof {:?}",
                    light_client_proof.block_header_lite.hash(),
                    light_client_proof.outcome_proof.block_hash
                )).fg(yansi::Color::Red).bold()
            );
            return Err(VerifyProofError::InvalidBlockHashProof);
        } else {
            println!(
                "{}",
                yansi::Paint::green(format!("Block hash matches {:?}", block_hash)).bold()
            );
        }

        // And now check that block exists in the light client.

        let light_block_merkle_root =
            compute_root_from_path(&light_client_proof.block_proof, block_hash);

        println!(
            "Please verify that your light block has the following block merkle root: {:?}",
            light_block_merkle_root
        );
        println!(
            "OR verify that block with this hash {:?} is in the chain at this height {:?}",
            block_hash, light_client_proof.block_header_lite.inner_lite.height
        );
        Ok((
            (block_hash, light_client_proof.block_header_lite.inner_lite.height),
            light_block_merkle_root,
        ))
    }
}

fn make_env_filter(verbose: Option<&str>) -> Result<EnvFilter, BuildEnvFilterError> {
    let env_filter = EnvFilterBuilder::from_env().verbose(verbose).finish()?;
    // Sandbox node can log to sandbox logging target via sandbox_debug_log host function.
    // This is hidden by default so we enable it for sandbox node.
    let env_filter = if cfg!(feature = "sandbox") {
        env_filter.add_directive("sandbox=debug".parse().unwrap())
    } else {
        env_filter
    };
    Ok(env_filter)
}

#[derive(Debug, Clone, PartialEq, strum::EnumString, strum::AsRefStr)]
#[strum(serialize_all = "lowercase")]
pub(super) enum DumpEpochChainId {
    Mainnet,
    Testnet,
}

#[derive(clap::Parser)]
pub(super) struct DumpEpochConfigsCommand {
    /// Minimum protocol version to include in the output (inclusive lower bound).
    /// If omitted, earliest known protocol version is used.
    #[clap(long)]
    first_version: Option<ProtocolVersion>,

    /// Maximum protocol version to include in the output (inclusive upper bound).
    /// If omitted, latest known protocol version is used.
    #[clap(long)]
    last_version: Option<ProtocolVersion>,

    /// ID of the chain for which epoch configs will be dumped.
    #[clap(long)]
    chain_id: DumpEpochChainId,

    /// Directory where epoch config files will be saved.
    /// If it doesn't exist, it will be created.
    /// If not provided, `<neard_home>/epoch_configs` will be used.
    #[clap(long)]
    output_dir: Option<PathBuf>,
}

#[cfg(feature = "dump-test-contract")]
impl DumpEpochConfigsCommand {
    pub fn run(self, home_dir: &Path) -> anyhow::Result<()> {
        let output_dir = self.output_dir.unwrap_or_else(|| home_dir.join("epoch_configs"));
        if !output_dir.exists() {
            std::fs::create_dir_all(&output_dir).with_context(|| {
                anyhow::anyhow!("Failed to create output directory {}", output_dir.display())
            })?;
        } else if !output_dir.is_dir() {
            anyhow::bail!("Output directory {} is not a directory", output_dir.display());
        }

        EpochConfigStore::for_chain_id(self.chain_id.as_ref(), None)
            .unwrap()
            .dump_epoch_configs_between(
                self.first_version.as_ref(),
                self.last_version.as_ref(),
                &output_dir,
            );

        Ok(())
    }
}

#[derive(clap::Parser)]
pub(super) struct ValidateConfigCommand {}

impl ValidateConfigCommand {
    pub(super) fn run(
        &self,
        home_dir: &Path,
        genesis_validation: GenesisValidationMode,
    ) -> anyhow::Result<()> {
        nearcore::config::load_config(home_dir, genesis_validation)?;
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn normalize_whitespace(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Checks the provided kernel parameter from /proc/sys
/// and prints a warning if it is not set to the expected value.
#[cfg(target_os = "linux")]
fn check_kernel_param(param_name: &str, expected_value: &str) {
    // Convert the dotted param_name into a path under /proc/sys
    // For example, "net.core.rmem_max" -> "/proc/sys/net/core/rmem_max"
    let mut path = PathBuf::from("/proc/sys");
    for part in param_name.split('.') {
        path.push(part);
    }

    match std::fs::read_to_string(&path) {
        Ok(contents) => {
            let actual = contents.trim();
            let actual_normalized = normalize_whitespace(actual);
            let expected_normalized = normalize_whitespace(expected_value);

            if actual_normalized != expected_normalized {
                tracing::warn!(
                    %param_name,
                    %actual_normalized,
                    %expected_normalized,
                    "parameter is set to incorrect value, please run `scripts/set_kernel_params.sh`"
                );
            }
        }
        Err(e) => {
            tracing::error!(%param_name, path = %path.display(), ?e, "failed to read parameter");
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn check_kernel_params() {}

/// Checks if the system has the expected values for the sysctl parameters for optimal networking performance.
#[cfg(target_os = "linux")]
fn check_kernel_params() {
    let expected_rmem_max = "8388608";
    let expected_wmem_max = "8388608";
    let expected_tcp_rmem = "4096 87380 8388608";
    let expected_tcp_wmem = "4096 16384 8388608";
    let expected_slow_start = "0";
    let expected_congestion_control = "bbr";
    let expected_qdisc = "fq";
    let expected_mtu_probing = "1";
    let expected_syn_backlog = "8096";

    check_kernel_param("net.core.rmem_max", expected_rmem_max);
    check_kernel_param("net.core.wmem_max", expected_wmem_max);
    check_kernel_param("net.ipv4.tcp_rmem", expected_tcp_rmem);
    check_kernel_param("net.ipv4.tcp_wmem", expected_tcp_wmem);
    check_kernel_param("net.ipv4.tcp_slow_start_after_idle", expected_slow_start);
    check_kernel_param("net.ipv4.tcp_congestion_control", expected_congestion_control);
    check_kernel_param("net.core.default_qdisc", expected_qdisc);
    check_kernel_param("net.ipv4.tcp_mtu_probing", expected_mtu_probing);
    check_kernel_param("net.ipv4.tcp_max_syn_backlog", expected_syn_backlog);
}

#[cfg(test)]
mod tests {
    use super::{
        CryptoHash, LocalnetCmd, NeardCmd, NeardSubCommand, ShardId, ShardUId, TrackedShardsConfig,
        VerifyProofError, VerifyProofSubCommand,
    };
    use clap::Parser;
    use std::str::FromStr;

    #[test]
    fn optional_values() {
        let cmd = NeardCmd::parse_from(&["test", "init", "--chain-id=testid", "--fast"]);
        if let NeardSubCommand::Init(sub_cmd) = cmd.subcmd {
            assert_eq!(sub_cmd.chain_id, Some("testid".to_string()));
            assert!(sub_cmd.fast);
        } else {
            panic!("incorrect subcommand");
        }
    }

    #[test]
    fn equal_no_value_syntax() {
        assert!(
            NeardCmd::try_parse_from(&[
                "test",
                "init",
                // * This line currently fails to be parsed (= without a value)
                "--chain-id=",
                "--test-seed=alice.near",
                "--account-id=test.near",
                "--fast"
            ])
            .is_err()
        );
    }

    #[test]
    fn verify_proof_test() {
        assert_eq!(
            VerifyProofSubCommand::verify_json(
                serde_json::from_slice(include_bytes!("../res/proof_example.json")).unwrap()
            )
            .unwrap(),
            (
                (
                    CryptoHash::from_str("HqZHDTHSqH6Az22SZgFUjodGFDtfC2qSt4v9uYFpLuFC").unwrap(),
                    38 as u64
                ),
                CryptoHash::from_str("BWwZdhAhjAgKxZ5ycqn1CvXads5DjPMfj4kRdc1rWit8").unwrap()
            )
        );

        // Proof with a wrong outcome (as user specified wrong shard).
        assert_eq!(
            VerifyProofSubCommand::verify_json(
                serde_json::from_slice(include_bytes!("../res/invalid_proof.json")).unwrap()
            )
            .unwrap_err(),
            VerifyProofError::InvalidOutcomeRootProof
        );
    }

    #[test]
    fn localnet_parse_tracked_shards() {
        let shard_layout = nearcore::config::localnet_shard_layout(2);
        let parse = |value: &str| LocalnetCmd::parse_tracked_shards(value, &shard_layout);
        let shard_uid =
            |id: u64| ShardUId::from_shard_id_and_layout(ShardId::new(id), &shard_layout);

        assert_eq!(
            parse("0,1").unwrap(),
            TrackedShardsConfig::Shards(vec![shard_uid(0), shard_uid(1)])
        );
        assert_eq!(parse(" 1 ").unwrap(), TrackedShardsConfig::Shards(vec![shard_uid(1)]));
        assert_eq!(parse("1,1").unwrap(), TrackedShardsConfig::Shards(vec![shard_uid(1)]));
        assert_eq!(parse("all").unwrap(), TrackedShardsConfig::AllShards);
        assert_eq!(parse("ALL").unwrap(), TrackedShardsConfig::AllShards);
        assert_eq!(parse("none").unwrap(), TrackedShardsConfig::NoShards);

        let err = parse("a,b").unwrap_err().to_string();
        assert!(err.contains("invalid shard id \"a\""), "{err}");
        assert!(parse("0,").is_err());
        assert!(parse("").is_err());
        let err = parse("2").unwrap_err().to_string();
        assert!(err.contains("not in the localnet shard layout"), "{err}");
    }
}
