use super::env::TestLoopEnv;
use super::peer_manager_actor::{TestLoopNetworkSharedState, UnreachableActor};
use super::rpc::{FaultyRpcTransport, RpcFaultHandle};
use super::setup::setup_client;
use super::state::{NodeExecutionData, NodeSetupState, SharedState};
use crate::utils::account::{
    archival_account_id, create_validators_spec, rpc_account_id, validators_spec_clients,
};
use itertools::Itertools;
use near_async::test_loop::TestLoopV2;
use near_async::time::{Clock, Duration};
use near_chain_configs::test_genesis::{
    TestEpochConfigBuilder, TestGenesisBuilder, ValidatorsSpec,
};
use near_chain_configs::test_utils::TestClientConfigParams;
use near_chain_configs::{ClientConfig, DumpConfig, Genesis, SyncConfig, TrackedShardsConfig};
use near_epoch_manager::EarlyKickoutThresholds;
use near_jsonrpc::RpcConfig;
use near_jsonrpc::client::{JsonRpcClient, RpcTransport};
use near_jsonrpc::sharded_rpc::ShardedRpcNode;
use near_parameters::RuntimeConfigStore;
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::gas::Gas;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{AccountId, Balance, BlockHeight, NumBlocks, NumShards};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::version::{
    ProtocolVersion, get_protocol_upgrade_schedule_without_env_override,
};
use near_primitives_core::num_rational::Rational32;
use near_store::StoreConfig;
use near_store::archive::cloud_storage::bucket_config::BucketConfig;
use near_store::archive::cloud_storage::config::test_cloud_archival_config;
use near_store::genesis::initialize_genesis_state;
use near_store::test_utils::{TestNodeStorage, create_test_node_storage};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;

pub(crate) const MIN_BLOCK_PROD_TIME: u64 = 600;

pub(crate) struct TestLoopBuilder {
    test_loop: TestLoopV2,
    setup_config: SetupConfig,
    epoch_config_store: Option<EpochConfigStore>,
    shuffle_shard_assignment_for_chunk_producers: bool,
    /// Overrides the directory used for test loop shared data; rather than
    /// constructing fresh new tempdir, use the provided one (to test with
    /// existing data from a previous test loop run).
    test_loop_data_dir: TempDir,
    /// Number of latest epochs to keep before garbage collecting associated data.
    gc_num_epochs_to_keep: Option<u64>,
    /// The store of runtime configurations to be passed into runtime adapters.
    runtime_config_store: Option<RuntimeConfigStore>,
    /// Custom function to change the configs before constructing each client.
    config_modifier: Option<Box<dyn Fn(&mut ClientConfig, usize)>>,
    /// Controls warmup behavior. See `skip_warmup` and `delay_warmup`.
    warmup_mode: WarmupMode,
    /// Whether all nodes must track all shards.
    track_all_shards: bool,
    /// Whether to load mem tries for the tracked shards.
    load_memtries_for_tracked_shards: bool,
    /// Whether to give every node a no-op compiled contract cache, forcing
    /// validators to request contract code rather than reuse a precompiled copy.
    disable_compiled_contract_cache: bool,
    /// Whether to add a non-validator RPC node (tracks all shards). Honored by both the auto and
    /// manual setup APIs.
    enable_rpc: bool,
    rpc_config: RpcConfig,
    /// Upgrade schedule which determines when the clients start voting for new protocol versions.
    /// If not explicitly set, the chain_id from genesis determines the schedule.
    upgrade_schedule: Option<ProtocolUpgradeVotingSchedule>,
    early_kickout_thresholds: EarlyKickoutThresholds,
    /// Accounts whose clients should be configured in an RPC pool.
    rpc_pool: Option<Vec<AccountId>>,
    /// Archive-wide config for cloud archival clients. Defaults to
    /// `BucketConfig::canonical()`; tests override to use a batch size
    /// different from production.
    bucket_config: BucketConfig,
    /// Fault handles for pool entries. When a handle is set to `Some(msg)`,
    /// the corresponding pool entry's transport returns `Err(msg)` instead of
    /// dispatching the request. Used to simulate unreachable / stale nodes.
    rpc_pool_fault_handles: HashMap<AccountId, RpcFaultHandle>,
    /// Optional per-`(account, task_name)` override of the spawner's
    /// artificial virtual delay. Returning `None` falls back to the
    /// test-loop default. Returning `Some(d)` sets the delay for that task.
    /// Only consulted by the client's `AsyncComputationMultiSpawner` (which
    /// runs `apply_chunks` and other async client computation); other
    /// per-node spawners still use the fixed test-loop default.
    task_delay_fn: Option<Arc<dyn Fn(&AccountId, &str) -> Option<Duration> + Send + Sync>>,
    spice_apply_result_delay_fn: Option<Arc<dyn Fn(&AccountId) -> Option<Duration> + Send + Sync>>,
}

impl TestLoopBuilder {
    pub(crate) fn new() -> Self {
        Self {
            test_loop: TestLoopV2::new(),
            setup_config: SetupConfig::Undecided,
            epoch_config_store: None,
            shuffle_shard_assignment_for_chunk_producers: false,
            test_loop_data_dir: tempfile::tempdir().unwrap(),
            gc_num_epochs_to_keep: None,
            runtime_config_store: None,
            config_modifier: None,
            warmup_mode: WarmupMode::Auto,
            track_all_shards: false,
            load_memtries_for_tracked_shards: true,
            disable_compiled_contract_cache: false,
            enable_rpc: false,
            rpc_config: RpcConfig::default(),
            upgrade_schedule: None,
            early_kickout_thresholds: EarlyKickoutThresholds::default(),
            rpc_pool: None,
            bucket_config: BucketConfig::canonical(),
            rpc_pool_fault_handles: HashMap::new(),
            task_delay_fn: None,
            spice_apply_result_delay_fn: None,
        }
    }

    /// Override the test-loop spawner's artificial virtual delay per
    /// `(account, task_name)`. Returning `None` falls back to the test-loop
    /// default. Used by tests that need to slow specific tasks on specific
    /// nodes (e.g. delay `"apply_chunks_optimistic"` on one validator to
    /// repro the optimistic-apply / memtrie GC race).
    pub(crate) fn task_delay_fn(
        mut self,
        delay_fn: impl Fn(&AccountId, &str) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.task_delay_fn = Some(Arc::new(delay_fn));
        self
    }

    /// Delay, per account, the delivery of the spice chunk executor's apply results. The apply
    /// itself runs on time, so a test can have a node finish an apply against state that changed
    /// meanwhile. `task_delay_fn` instead delays the start of the apply.
    pub(crate) fn spice_apply_result_delay_fn(
        mut self,
        delay_fn: impl Fn(&AccountId) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.spice_apply_result_delay_fn = Some(Arc::new(delay_fn));
        self
    }

    pub(crate) fn bucket_config(mut self, bucket_config: BucketConfig) -> Self {
        self.bucket_config = bucket_config;
        self
    }

    // Creates TestLoop-compatible genesis builder
    pub(crate) fn new_genesis_builder() -> TestGenesisBuilder {
        TestGenesisBuilder::new()
            .genesis_time_from_clock(&near_async::time::FakeClock::default().clock())
    }

    /// Get the clock for the test loop.
    pub(crate) fn clock(&self) -> Clock {
        self.test_loop.clock()
    }

    // -- Old API methods (transition to Manual) --

    /// Set the genesis configuration for the test loop.
    pub(crate) fn genesis(mut self, genesis: Genesis) -> Self {
        let (genesis_slot, _) = self.setup_config.ensure_manual();
        assert!(genesis_slot.is_none(), "genesis is already set");
        *genesis_slot = Some(genesis);
        self
    }

    /// Set the clients for the test loop.
    pub(crate) fn clients(mut self, clients: Vec<AccountId>) -> Self {
        let (_, clients_slot) = self.setup_config.ensure_manual();
        assert!(clients_slot.is_empty(), "clients are already set");
        *clients_slot = clients
            .into_iter()
            .map(|account_id| ClientSpec { account_id, client_type: ClientType::Regular })
            .collect();
        self
    }

    // -- New API methods (transition to Auto) --

    pub(crate) fn chunk_producer_per_shard(mut self) -> Self {
        let auto = self.setup_config.ensure_auto();
        let num_block_and_chunk_producers =
            auto.shard_layout.as_ref().expect("shard layout should be set").num_shards() as usize;
        self.validators(num_block_and_chunk_producers, 0)
    }

    pub(crate) fn validators(
        self,
        num_block_and_chunk_producers: usize,
        num_chunk_validators_only: usize,
    ) -> Self {
        self.validators_spec(create_validators_spec(
            num_block_and_chunk_producers,
            num_chunk_validators_only,
        ))
    }

    pub(crate) fn enable_rpc(mut self) -> Self {
        assert!(!self.enable_rpc, "enable_rpc is already set");
        self.enable_rpc = true;
        self
    }

    pub(crate) fn enable_archival_node(mut self, kind: ArchivalKind) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.archival_node.is_none(), "archival_node is already set");
        auto.archival_node = Some(kind);
        self
    }

    pub(crate) fn validators_spec(mut self, spec: ValidatorsSpec) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.validators_spec.is_none(), "validators_spec is already set");
        auto.validators_spec = Some(spec);
        self
    }

    pub fn num_shards(self, num_shards: usize) -> Self {
        self.shard_layout(ShardLayout::multi_shard(num_shards as NumShards, 1))
    }

    pub fn shard_layout(mut self, layout: ShardLayout) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.shard_layout.is_none(), "shard_layout is already set");
        auto.shard_layout = Some(layout);
        self
    }

    pub fn epoch_length(mut self, epoch_length: u64) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.epoch_length.is_none(), "epoch_length is already set");
        auto.epoch_length = Some(epoch_length);
        self
    }

    pub fn gas_limit(mut self, gas_limit: Gas) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.gas_limit.is_none(), "gas_limit is already set");
        auto.gas_limit = Some(gas_limit);
        self
    }

    pub fn protocol_version(mut self, protocol_version: ProtocolVersion) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.protocol_version.is_none(), "protocol_version is already set");
        auto.protocol_version = Some(protocol_version);
        self
    }

    pub fn genesis_height(mut self, genesis_height: BlockHeight) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.genesis_height.is_none(), "genesis_height is already set");
        auto.genesis_height = Some(genesis_height);
        self
    }

    pub fn transaction_validity_period(mut self, transaction_validity_period: NumBlocks) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(
            auto.transaction_validity_period.is_none(),
            "transaction_validity_period is already set"
        );
        auto.transaction_validity_period = Some(transaction_validity_period);
        self
    }

    pub fn max_inflation_rate(mut self, max_inflation_rate: Rational32) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.max_inflation_rate.is_none(), "max_inflation_rate is already set");
        auto.max_inflation_rate = Some(max_inflation_rate);
        self
    }

    pub fn minimum_stake_ratio(mut self, minimum_stake_ratio: Rational32) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.minimum_stake_ratio.is_none(), "minimum_stake_ratio is already set");
        auto.minimum_stake_ratio = Some(minimum_stake_ratio);
        self
    }

    pub fn gas_prices(mut self, min: Balance, max: Balance) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(auto.gas_prices.is_none(), "gas_prices is already set");
        auto.gas_prices = Some((min, max));
        self
    }

    pub fn gas_price_adjustment_rate(mut self, gas_price_adjustment_rate: Rational32) -> Self {
        let auto = self.setup_config.ensure_auto();
        assert!(
            auto.gas_price_adjustment_rate.is_none(),
            "gas_price_adjustment_rate is already set"
        );
        auto.gas_price_adjustment_rate = Some(gas_price_adjustment_rate);
        self
    }

    pub fn add_user_account(mut self, account_id: &AccountId, initial_balance: Balance) -> Self {
        let auto = self.setup_config.ensure_auto();
        auto.user_accounts.push((account_id.clone(), initial_balance));
        self
    }

    /// Adds multiple user accounts with the same initial balance.
    /// Accepts any collection that yields `&AccountId`:
    ///
    /// ```ignore
    /// // Array of references:
    /// let sender = create_account_id("sender");
    /// let receiver = create_account_id("receiver");
    /// builder.add_user_accounts([&sender, &receiver], balance)
    ///
    /// // Slice of owned accounts:
    /// let accounts: Vec<AccountId> = vec![create_account_id("sender")];
    /// builder.add_user_accounts(&accounts, balance)
    ///
    /// // Iterator:
    /// let accounts: HashSet<AccountId> = HashSet::new();
    /// builder.add_user_accounts(accounts.iter(), balance)
    /// ```
    pub fn add_user_accounts<'a>(
        mut self,
        accounts: impl IntoIterator<Item = &'a AccountId>,
        initial_balance: Balance,
    ) -> Self {
        let auto = self.setup_config.ensure_auto();
        for account_id in accounts {
            auto.user_accounts.push((account_id.clone(), initial_balance));
        }
        self
    }

    pub fn add_non_validator_client(mut self, account_id: &AccountId) -> Self {
        let auto = self.setup_config.ensure_auto();
        auto.non_validator_clients.push(account_id.clone());
        self
    }

    pub fn add_non_validator_clients<'a>(
        mut self,
        accounts: impl IntoIterator<Item = &'a AccountId>,
    ) -> Self {
        for account_id in accounts {
            self = self.add_non_validator_client(account_id);
        }
        self
    }

    /// Set the accounts whose clients should be configured as cold DB split store archival nodes in the test loop.
    /// These accounts must already be in the `clients` list.
    pub(crate) fn cold_storage_archival_clients(self, accounts: Vec<AccountId>) -> Self {
        self.set_archival_clients(accounts, ClientType::enable_archival_cold)
    }

    fn set_archival_clients(
        mut self,
        accounts: Vec<AccountId>,
        type_setter: fn(&mut ClientType),
    ) -> Self {
        let (_, clients) = self.setup_config.ensure_manual();
        for account_id in &accounts {
            let client = clients
                .iter_mut()
                .find(|c| &c.account_id == account_id)
                .unwrap_or_else(|| panic!("client {account_id} not found"));
            type_setter(&mut client.client_type);
        }
        self
    }

    // -- Shared methods (work with both API paths) --

    pub(crate) fn epoch_config_store(mut self, epoch_config_store: EpochConfigStore) -> Self {
        self.epoch_config_store = Some(epoch_config_store);
        self
    }

    pub(crate) fn shuffle_shard_assignment_for_chunk_producers(mut self, shuffle: bool) -> Self {
        self.shuffle_shard_assignment_for_chunk_producers = shuffle;
        self
    }

    pub(crate) fn runtime_config_store(mut self, runtime_config_store: RuntimeConfigStore) -> Self {
        self.runtime_config_store = Some(runtime_config_store);
        self
    }

    pub(crate) fn gc_num_epochs_to_keep(mut self, num_epochs: u64) -> Self {
        self.gc_num_epochs_to_keep = Some(num_epochs);
        self
    }

    /// Specify which client accounts should be included in the sharded RPC pool.
    /// Only these nodes will be wired as remote nodes in each pool.
    pub(crate) fn add_rpc_pool(mut self, accounts: impl IntoIterator<Item = AccountId>) -> Self {
        assert!(self.rpc_pool.is_none(), "rpc_pool is already set");
        self.rpc_pool = Some(accounts.into_iter().collect());
        self
    }

    /// Register a fault handle for a pool entry. Returns the shared handle the
    /// caller can flip at runtime; setting it to `Some(msg)` makes every pool
    /// caller receive `Err(msg)` when trying to reach `account`.
    pub(crate) fn rpc_pool_fault_handle(&mut self, account: AccountId) -> RpcFaultHandle {
        let handle = Arc::new(parking_lot::RwLock::new(None));
        self.rpc_pool_fault_handles.insert(account, handle.clone());
        handle
    }

    pub(crate) fn rpc_config(mut self, config: RpcConfig) -> Self {
        self.rpc_config = config;
        self
    }

    /// Custom function to change the configs before constructing each client.
    pub fn config_modifier(
        mut self,
        modifier: impl Fn(&mut ClientConfig, usize) + 'static,
    ) -> Self {
        assert!(self.config_modifier.is_none());
        self.config_modifier = Some(Box::new(modifier));
        self
    }

    /// Do not automatically warmup the chain. Start from genesis instead.
    /// Note that this can cause unexpected issues, as the chain behaves
    /// somewhat differently (and correctly so) at genesis. So only skip
    /// warmup if you are interested in the behavior of starting from genesis.
    #[allow(dead_code)]
    pub fn skip_warmup(mut self) -> Self {
        self.warmup_mode = WarmupMode::Skip;
        self
    }

    /// Do not automatically warmup during `build()`, but warmup is still
    /// expected to be called manually later. Use this when you need to
    /// configure the environment between `build()` and `warmup()`.
    pub fn delay_warmup(mut self) -> Self {
        self.warmup_mode = WarmupMode::Manual;
        self
    }

    pub fn track_all_shards(mut self) -> Self {
        self.track_all_shards = true;
        self
    }

    /// Sets whether nodes load memtries for their tracked shards. Nodes added
    /// later with `TestLoopEnv::node_state_builder` start from this setting too.
    pub fn load_memtries_for_tracked_shards(mut self, load_memtries: bool) -> Self {
        self.load_memtries_for_tracked_shards = load_memtries;
        self
    }

    pub fn disable_compiled_contract_cache(mut self) -> Self {
        self.disable_compiled_contract_cache = true;
        self
    }

    pub fn protocol_upgrade_schedule(mut self, schedule: ProtocolUpgradeVotingSchedule) -> Self {
        self.upgrade_schedule = Some(schedule);
        self
    }

    pub fn early_kickout_thresholds(mut self, thresholds: EarlyKickoutThresholds) -> Self {
        self.early_kickout_thresholds = thresholds;
        self
    }

    // -- Build --

    /// Build the test loop environment. Automatically calls `warmup()` unless
    /// `skip_warmup()` or `delay_warmup()` was called on the builder.
    pub(crate) fn build(mut self) -> TestLoopEnv {
        let warmup_mode = self.warmup_mode;
        let (genesis, clients) = self.resolve_setup_config();
        let env = self.build_impl(genesis, clients);
        match warmup_mode {
            WarmupMode::Auto => env.warmup(),
            WarmupMode::Skip | WarmupMode::Manual => env,
        }
    }

    fn resolve_setup_config(&mut self) -> (Genesis, Vec<ClientSpec>) {
        let setup_config = std::mem::replace(&mut self.setup_config, SetupConfig::Undecided);
        let (genesis, mut clients) = setup_config.resolve();
        if self.enable_rpc {
            let account_id = rpc_account_id();
            assert!(
                !clients.iter().any(|client| client.account_id == account_id),
                "enable_rpc but rpc client already present",
            );
            clients.push(ClientSpec { account_id, client_type: ClientType::Regular });
        }
        (genesis, clients)
    }

    fn ensure_epoch_config_store(&mut self, genesis: &Genesis) {
        if self.epoch_config_store.is_some() {
            assert!(
                !self.shuffle_shard_assignment_for_chunk_producers,
                "shuffle_shard_assignment_for_chunk_producers cannot be used with epoch_config_store"
            );
            return;
        }
        self.epoch_config_store = Some(
            TestEpochConfigBuilder::from_genesis(genesis)
                .shuffle_shard_assignment_for_chunk_producers(
                    self.shuffle_shard_assignment_for_chunk_producers,
                )
                .build_store_for_genesis_protocol_version(),
        );
    }

    fn build_impl(mut self, genesis: Genesis, clients: Vec<ClientSpec>) -> TestLoopEnv {
        self.ensure_epoch_config_store(&genesis);

        let warmup_pending = Arc::new(AtomicBool::new(self.warmup_mode != WarmupMode::Skip));
        if self.warmup_mode != WarmupMode::Skip {
            let warmup_pending = warmup_pending.clone();
            self.test_loop.send_adhoc_event("warmup_pending".into(), move |_| {
                assert!(
                    !warmup_pending.load(Ordering::Relaxed),
                    "warmup is pending! Call env.warmup() or builder.skip_warmup()"
                );
            });
        }

        let rpc_pool = self.rpc_pool.take();
        let rpc_pool_fault_handles = std::mem::take(&mut self.rpc_pool_fault_handles);
        let node_states = (0..clients.len())
            .map(|idx| self.setup_node_state(idx, &genesis, &clients))
            .collect_vec();
        let (mut test_loop, shared_state) = self.setup_shared_state(genesis, warmup_pending);
        let datas = node_states
            .into_iter()
            .map(|node_state| {
                let account_id = node_state.account_id.clone();
                setup_client(account_id.as_str(), &mut test_loop, node_state, &shared_state)
            })
            .collect_vec();

        Self::setup_sharded_rpc_pools(&datas, rpc_pool.as_deref(), &rpc_pool_fault_handles);

        TestLoopEnv { test_loop, node_datas: datas, shared_state }
    }

    /// Wire each node's sharded RPC pool with clients pointing to other nodes.
    /// When `rpc_pool_accounts` is provided, only those accounts are included
    /// as remote nodes in the pool. Otherwise all nodes are included.
    /// Pool entries with a registered fault handle have their transport wrapped
    /// so tests can inject failures at runtime.
    fn setup_sharded_rpc_pools(
        datas: &[NodeExecutionData],
        rpc_pool_accounts: Option<&[AccountId]>,
        fault_handles: &HashMap<AccountId, RpcFaultHandle>,
    ) {
        let pool_nodes: Vec<ShardedRpcNode> = datas
            .iter()
            .filter(|data| {
                rpc_pool_accounts.map_or(true, |accounts| accounts.contains(&data.account_id))
            })
            .map(|data| {
                let transport: Arc<dyn RpcTransport> = match fault_handles.get(&data.account_id) {
                    Some(handle) => Arc::new(FaultyRpcTransport::new(
                        data.jsonrpc_transport.clone(),
                        handle.clone(),
                    )),
                    None => data.jsonrpc_transport.clone(),
                };
                let client = Arc::new(JsonRpcClient::new_with_transport(transport));
                let pool = data.sharded_rpc_pool.read();
                // TODO(sharded-rpc): find the right shard_ids in TestLoop.
                let tracked_shards = match pool.shard_tracker.tracked_shards_config() {
                    TrackedShardsConfig::Shards(uids) => {
                        uids.iter().map(|uid| uid.shard_id()).collect()
                    }
                    _ => vec![],
                };
                ShardedRpcNode { client, tracked_shards }
            })
            .collect();
        for data in datas {
            data.sharded_rpc_pool.write().nodes = pool_nodes.clone();
        }
    }

    fn setup_shared_state(
        mut self,
        genesis: Genesis,
        warmup_pending: Arc<AtomicBool>,
    ) -> (TestLoopV2, SharedState) {
        let unreachable_actor_sender =
            self.test_loop.data.register_actor("UnreachableActor", UnreachableActor {}, None);
        self.test_loop.event_denylist().lock().push("UnreachableActor".to_string());

        let upgrade_schedule = self.upgrade_schedule.unwrap_or_else(|| {
            get_protocol_upgrade_schedule_without_env_override(&genesis.config.chain_id)
        });
        let shared_state = SharedState {
            genesis,
            rpc_config: self.rpc_config,
            tempdir: self.test_loop_data_dir,
            epoch_config_store: self.epoch_config_store.unwrap(),
            runtime_config_store: self.runtime_config_store,
            network_shared_state: TestLoopNetworkSharedState::new(unreachable_actor_sender),
            upgrade_schedule,
            early_kickout_thresholds: self.early_kickout_thresholds,
            chunks_storage: Default::default(),
            drop_conditions: Default::default(),
            load_memtries_for_tracked_shards: self.load_memtries_for_tracked_shards,
            disable_compiled_contract_cache: self.disable_compiled_contract_cache,
            warmup_pending,
            bucket_config: self.bucket_config.clone(),
            task_delay_fn: self.task_delay_fn.clone(),
            spice_apply_result_delay_fn: self.spice_apply_result_delay_fn.clone(),
            spice_partial_data_faults: Default::default(),
        };
        (self.test_loop, shared_state)
    }

    fn setup_node_state(
        &self,
        idx: usize,
        genesis: &Genesis,
        clients: &[ClientSpec],
    ) -> NodeSetupState {
        let client = &clients[idx];
        let account_id = client.account_id.clone();
        let (enable_cold_storage, enable_cloud_storage) = match &client.client_type {
            ClientType::Regular => (false, false),
            ClientType::Archival(ArchivalKind::Cold) => (true, false),
            ClientType::Archival(ArchivalKind::Cloud) => (false, true),
            ClientType::Archival(ArchivalKind::ColdAndCloud) => (true, true),
        };
        let config_modifier = |client_config: &mut ClientConfig| {
            if let Some(num_epochs) = self.gc_num_epochs_to_keep {
                client_config.gc.gc_num_epochs_to_keep = num_epochs;
            }

            // Configure tracked shards.
            // * single shard tracking for validators
            // * all shard tracking for non-validators (RPCs and archival)
            let is_validator = genesis.config.validators.iter().any(|v| v.account_id == account_id);
            client_config.tracked_shards_config = if is_validator && !self.track_all_shards {
                TrackedShardsConfig::NoShards
            } else {
                TrackedShardsConfig::AllShards
            };

            if let Some(config_modifier) = &self.config_modifier {
                config_modifier(client_config, idx);
            }
        };
        let tempdir_path = self.test_loop_data_dir.path().to_path_buf();
        NodeStateBuilder::new(genesis.clone(), tempdir_path)
            .account_id(&account_id)
            .cold_storage(enable_cold_storage)
            .cloud_storage(enable_cloud_storage)
            .bucket_config(self.bucket_config.clone())
            .load_memtries_for_tracked_shards(self.load_memtries_for_tracked_shards)
            .config_modifier(config_modifier)
            .build()
    }
}

pub struct NodeStateBuilder<'a> {
    genesis: Genesis,
    tempdir_path: PathBuf,

    account_id: Option<AccountId>,
    enable_cold_storage: bool,
    enable_cloud_storage: bool,
    bucket_config: BucketConfig,
    store_config: StoreConfig,
    config_modifier: Option<Box<dyn Fn(&mut ClientConfig) + 'a>>,
}

impl<'a> NodeStateBuilder<'a> {
    pub fn new(genesis: Genesis, tempdir_path: PathBuf) -> Self {
        Self {
            genesis,
            tempdir_path,
            account_id: None,
            enable_cold_storage: false,
            enable_cloud_storage: false,
            bucket_config: BucketConfig::canonical(),
            store_config: StoreConfig {
                load_memtries_for_tracked_shards: true,
                ..Default::default()
            },
            config_modifier: None,
        }
    }

    pub fn account_id(mut self, account_id: &AccountId) -> Self {
        self.account_id = Some(account_id.clone());
        self
    }

    pub fn cold_storage(mut self, enable_cold_storage: bool) -> Self {
        self.enable_cold_storage = enable_cold_storage;
        self
    }

    pub fn cloud_storage(mut self, enable_cloud_storage: bool) -> Self {
        self.enable_cloud_storage = enable_cloud_storage;
        self
    }

    pub fn bucket_config(mut self, bucket_config: BucketConfig) -> Self {
        self.bucket_config = bucket_config;
        self
    }

    pub fn load_memtries_for_tracked_shards(mut self, load_memtries: bool) -> Self {
        self.store_config.load_memtries_for_tracked_shards = load_memtries;
        self
    }

    pub fn config_modifier(mut self, modifier: impl Fn(&mut ClientConfig) + 'a) -> Self {
        self.config_modifier = Some(Box::new(modifier));
        self
    }

    pub fn build(self) -> NodeSetupState {
        let client_config = self.create_client_config();
        let storage = self.setup_storage(client_config.chain_id.clone());
        let account_id = self.account_id.unwrap();
        NodeSetupState {
            account_id,
            client_config,
            storage,
            validator_signer: None,
            store_config: self.store_config,
        }
    }

    fn create_client_config(&self) -> ClientConfig {
        let archive = self.enable_cold_storage || self.enable_cloud_storage;

        let mut client_config = ClientConfig::test(TestClientConfigParams {
            skip_sync_wait: true,
            min_block_prod_time: MIN_BLOCK_PROD_TIME,
            max_block_prod_time: 2000,
            num_block_producer_seats: 4,
            archive,
            transaction_pool_size_limit: None,
        });
        client_config.epoch_length = self.genesis.config.epoch_length;
        client_config.max_block_wait_delay.update(Duration::seconds(6));
        client_config.block_request_timeout = Duration::milliseconds(100);
        client_config.state_sync_p2p_timeout = Duration::milliseconds(100);
        client_config.state_sync_retry_backoff = Duration::milliseconds(100);

        if !archive {
            client_config.state_sync.sync = SyncConfig::Peers;
        }

        if let Some(config_modifier) = &self.config_modifier {
            config_modifier(&mut client_config);
        }

        if client_config.cloud_archival_writer.is_some() {
            let cloud_archival_config = test_cloud_archival_config(&self.tempdir_path);
            let mut dump_config: DumpConfig = cloud_archival_config.into_default_dump_config();
            dump_config.iteration_delay = Some(Duration::seconds(1));
            client_config.state_sync.dump = Some(dump_config);
        }
        client_config
    }

    fn setup_storage(&self, chain_id: String) -> TestNodeStorage {
        let home_dir = Some(self.tempdir_path.clone());
        let storage = create_test_node_storage(
            self.enable_cold_storage,
            self.enable_cloud_storage,
            home_dir,
            Some(chain_id),
            self.bucket_config.clone(),
        );
        initialize_genesis_state(storage.hot_store.clone(), &self.genesis, None);
        storage
    }
}

/// Determines how genesis and clients are configured.
enum SetupConfig {
    /// Initial state before any setup methods are called.
    /// Will be resolved to `Auto` with defaults at build time.
    Undecided,
    /// New API: builder auto-derives genesis and clients from high-level topology.
    Auto(AutoSetupConfig),
    /// Old API: manually provided genesis and clients.
    Manual { genesis: Option<Genesis>, clients: Vec<ClientSpec> },
}

/// Data for auto-derived setup (new API).
struct AutoSetupConfig {
    validators_spec: Option<ValidatorsSpec>,
    archival_node: Option<ArchivalKind>,
    shard_layout: Option<ShardLayout>,
    user_accounts: Vec<(AccountId, Balance)>,
    non_validator_clients: Vec<AccountId>,
    epoch_length: Option<u64>,
    gas_limit: Option<Gas>,
    protocol_version: Option<ProtocolVersion>,
    genesis_height: Option<BlockHeight>,
    transaction_validity_period: Option<NumBlocks>,
    max_inflation_rate: Option<Rational32>,
    minimum_stake_ratio: Option<Rational32>,
    gas_prices: Option<(Balance, Balance)>,
    gas_price_adjustment_rate: Option<Rational32>,
}

impl SetupConfig {
    /// Transitions `Undecided` to `Auto` with defaults, or returns
    /// existing `Auto` data. Panics if `Manual`.
    fn ensure_auto(&mut self) -> &mut AutoSetupConfig {
        if matches!(self, SetupConfig::Undecided) {
            *self = SetupConfig::Auto(AutoSetupConfig::new());
        }
        match self {
            SetupConfig::Auto(data) => data,
            SetupConfig::Manual { .. } => {
                panic!("cannot use genesis builder API when genesis/clients are manually provided")
            }
            SetupConfig::Undecided => unreachable!(),
        }
    }

    /// Transitions `Undecided` to `Manual`, or returns existing `Manual`
    /// fields. Panics if `Auto`.
    fn ensure_manual(&mut self) -> (&mut Option<Genesis>, &mut Vec<ClientSpec>) {
        if matches!(self, SetupConfig::Undecided) {
            *self = SetupConfig::Manual { genesis: None, clients: vec![] };
        }
        match self {
            SetupConfig::Manual { genesis, clients } => (genesis, clients),
            SetupConfig::Auto { .. } => {
                panic!("cannot manually provide genesis/clients when using genesis builder API")
            }
            SetupConfig::Undecided => unreachable!(),
        }
    }

    fn resolve(self) -> (Genesis, Vec<ClientSpec>) {
        match self {
            SetupConfig::Undecided => AutoSetupConfig::new().resolve(),
            SetupConfig::Auto(auto) => auto.resolve(),
            SetupConfig::Manual { genesis, clients } => {
                let genesis = genesis.expect("genesis must be provided with manual setup");
                assert!(!clients.is_empty(), "clients must be provided with manual setup");
                (genesis, clients)
            }
        }
    }
}

impl AutoSetupConfig {
    fn new() -> Self {
        Self {
            validators_spec: None,
            archival_node: None,
            shard_layout: None,
            user_accounts: vec![],
            non_validator_clients: vec![],
            epoch_length: None,
            gas_limit: None,
            protocol_version: None,
            genesis_height: None,
            transaction_validity_period: None,
            max_inflation_rate: None,
            minimum_stake_ratio: None,
            gas_prices: None,
            gas_price_adjustment_rate: None,
        }
    }

    fn resolve(self) -> (Genesis, Vec<ClientSpec>) {
        let validators_spec = self.validators_spec.unwrap_or_else(|| create_validators_spec(1, 0));
        let mut genesis_builder =
            TestLoopBuilder::new_genesis_builder().validators_spec(validators_spec.clone());
        if let Some(shard_layout) = self.shard_layout {
            genesis_builder = genesis_builder.shard_layout(shard_layout);
        }
        if let Some(epoch_length) = self.epoch_length {
            genesis_builder = genesis_builder.epoch_length(epoch_length);
        }
        if let Some(gas_limit) = self.gas_limit {
            genesis_builder = genesis_builder.gas_limit(gas_limit);
        }
        if let Some(protocol_version) = self.protocol_version {
            genesis_builder = genesis_builder.protocol_version(protocol_version);
        }
        if let Some(genesis_height) = self.genesis_height {
            genesis_builder = genesis_builder.genesis_height(genesis_height);
        }
        if let Some(transaction_validity_period) = self.transaction_validity_period {
            genesis_builder =
                genesis_builder.transaction_validity_period(transaction_validity_period);
        }
        if let Some(max_inflation_rate) = self.max_inflation_rate {
            genesis_builder = genesis_builder.max_inflation_rate(max_inflation_rate);
        }
        if let Some(minimum_stake_ratio) = self.minimum_stake_ratio {
            genesis_builder = genesis_builder.minimum_stake_ratio(minimum_stake_ratio);
        }
        if let Some((min, max)) = self.gas_prices {
            genesis_builder = genesis_builder.gas_prices(min, max);
        }
        if let Some(gas_price_adjustment_rate) = self.gas_price_adjustment_rate {
            genesis_builder = genesis_builder.gas_price_adjustment_rate(gas_price_adjustment_rate);
        }
        for (account_id, balance) in self.user_accounts {
            genesis_builder = genesis_builder.add_user_account_simple(account_id, balance);
        }
        let genesis = genesis_builder.build();
        let mut clients: Vec<ClientSpec> = validators_spec_clients(&validators_spec)
            .into_iter()
            .map(|account_id| ClientSpec { account_id, client_type: ClientType::Regular })
            .collect();
        if let Some(kind) = self.archival_node {
            clients.push(ClientSpec {
                account_id: archival_account_id(),
                client_type: ClientType::Archival(kind),
            });
        }
        for account_id in self.non_validator_clients {
            clients.push(ClientSpec { account_id, client_type: ClientType::Regular });
        }
        (genesis, clients)
    }
}

#[derive(Clone)]
pub(crate) enum ArchivalKind {
    Cold,
    Cloud,
    ColdAndCloud,
}

#[derive(Clone)]
pub(crate) enum ClientType {
    Regular,
    Archival(ArchivalKind),
}

impl ClientType {
    fn enable_archival_cold(&mut self) {
        match self {
            ClientType::Archival(ArchivalKind::Cloud) => {
                *self = ClientType::Archival(ArchivalKind::ColdAndCloud)
            }
            ClientType::Archival(ArchivalKind::Cold | ArchivalKind::ColdAndCloud) => {
                panic!("cold storage is already enabled")
            }
            _ => *self = ClientType::Archival(ArchivalKind::Cold),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ClientSpec {
    pub account_id: AccountId,
    pub client_type: ClientType,
}

/// Controls how warmup is handled during `TestLoopBuilder::build()`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WarmupMode {
    /// Automatically call `warmup()` at the end of `build()`. This is the default.
    Auto,
    /// Skip warmup entirely. For tests that need genesis behavior.
    Skip,
    /// Do not auto-warmup, but the caller is expected to call `warmup()` manually.
    Manual,
}
