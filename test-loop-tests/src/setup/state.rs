use super::drop_condition::{AddedDropCondition, TestLoopChunksStorage};
use super::network_rules::RuleHandle;
use super::peer_manager_actor::{
    ChunkEndorsementSenderForTestLoopNetwork, ClientSenderForTestLoopNetwork, HandlerResult,
    SpiceDataDistributorSenderForTestLoopNetwork, TestLoopNetworkBlockInfo,
    TestLoopNetworkSharedState, TestLoopPeerManagerActor, TxRequestHandleSenderForTestLoopNetwork,
    ViewClientSenderForTestLoopNetwork,
};
use super::spice_partial_data_faults::SpicePartialDataFaultState;
use near_async::messaging::{IntoMultiSender, IntoSender, Sender};
use near_async::test_loop::data::{TestLoopData, TestLoopDataHandle};
use near_async::test_loop::sender::TestLoopSender;
use near_async::time::Duration;
use near_chain::resharding::resharding_actor::ReshardingActor;
use near_chain::spice::core_writer_actor::SpiceCoreWriterActor;
use near_chain_configs::{ClientConfig, Genesis};
use near_chunks::shards_manager_actor::ShardsManagerActor;
use near_client::archive::cloud_archival_writer::CloudArchivalWriterHandle;
use near_client::archive::cold_store_actor::ColdStoreActor;
use near_client::client_actor::ClientActor;
use near_client::spice::chunk_executor_actor::ChunkExecutorActor;
use near_client::spice::chunk_validator_actor::SpiceChunkValidatorActor;
use near_client::spice::data_distributor_actor::SpiceDataDistributorActor;
use near_client::{
    ChunkEndorsementHandlerActor, PartialWitnessActor, RpcHandlerActor, StateRequestActor,
    ViewClientActor,
};
use near_epoch_manager::EarlyKickoutThresholds;
use near_jsonrpc::client::{JsonRpcClient, RpcTransport};
use near_jsonrpc::sharded_rpc::ShardedRpcPool;
use near_jsonrpc::{RpcConfig, ViewClientSenderForRpc};
use near_network::client::SpiceChunkEndorsementMessage;
use near_network::shards_manager::ShardsManagerRequestFromNetwork;
use near_network::state_witness::PartialWitnessSenderForNetwork;
use near_network::types::{NetworkRequests, StateRequestSenderForNetwork};
use near_parameters::RuntimeConfigStore;
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::network::PeerId;
use near_primitives::types::{AccountId, Nonce};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::validator_signer::ValidatorSigner;
use near_store::InMemoryStateSnapshotHandle;
use near_store::StoreConfig;
use near_store::archive::cloud_storage::CloudStorage;
use near_store::archive::cloud_storage::bucket_config::BucketConfig;
use near_store::test_utils::TestNodeStorage;
use nearcore::state_sync_dumper::StateSyncDumpHandle;
use parking_lot::Mutex;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use tempfile::TempDir;

pub(crate) const NETWORK_DELAY: Duration = Duration::milliseconds(10);

/// This is the state associate with the test loop environment.
/// This state is shared across all nodes and none of it belongs to a specific node.
pub struct SharedState {
    pub genesis: Genesis,
    pub rpc_config: RpcConfig,
    /// Directory of the current test. This is automatically deleted once tempdir goes out of scope.
    pub tempdir: TempDir,
    pub epoch_config_store: EpochConfigStore,
    pub runtime_config_store: Option<RuntimeConfigStore>,
    /// Shared state across all the network actors. It handles the mapping between AccountId,
    /// PeerId, and the route back CryptoHash, so that individual network actors can do routing.
    pub network_shared_state: TestLoopNetworkSharedState,
    pub upgrade_schedule: ProtocolUpgradeVotingSchedule,
    pub early_kickout_thresholds: EarlyKickoutThresholds,
    /// Stores all chunks ever observed on chain. Used by drop conditions to simulate network drops.
    pub chunks_storage: Arc<Mutex<TestLoopChunksStorage>>,
    /// List of drop conditions that apply to all nodes in the network.
    pub drop_conditions: Vec<AddedDropCondition>,
    /// The memtrie setting that `TestLoopEnv::node_state_builder` starts from.
    pub load_memtries_for_tracked_shards: bool,
    /// When set, every node uses a no-op compiled contract cache so validators
    /// must request contract code instead of reusing a precompiled copy.
    pub disable_compiled_contract_cache: bool,
    /// Flag to indicate if warmup is pending. This is used to ensure that warmup is only done once.
    pub warmup_pending: Arc<AtomicBool>,
    /// Archive-wide config for cloud archival nodes. Defaults to
    /// `BucketConfig::canonical()`; tests may override.
    pub bucket_config: BucketConfig,
    /// Optional per-`(account, task_name)` override of the spawner's
    /// artificial virtual delay. `None` for a given pair falls back to the
    /// test-loop default. Used by tests that need to slow specific tasks on
    /// specific nodes.
    pub task_delay_fn: Option<Arc<dyn Fn(&AccountId, &str) -> Option<Duration> + Send + Sync>>,
    /// Fault injection for spice data distribution, armed by tests.
    pub spice_partial_data_faults: SpicePartialDataFaultState,
    /// The nodes set up so far, in `TestLoopEnv::node_datas` order, for code that only gets the
    /// test loop data, like the block observers' after-event hook.
    pub node_datas: TestLoopDataHandle<Vec<NodeExecutionData>>,
}

/// This is the state associated with each node in the test loop environment before being built.
/// The setup_client function will be called for each node to build the node and return TestData
pub struct NodeSetupState {
    pub account_id: AccountId,
    pub client_config: ClientConfig,
    pub storage: TestNodeStorage,
    pub validator_signer: Option<Arc<ValidatorSigner>>,
    /// The `store` section of the node config. `setup_client` sets the path.
    pub store_config: StoreConfig,
}

/// The endorsement delay of one account, shared by its node and the node's restarts.
#[derive(Default)]
pub struct EndorsementDelay {
    /// Extra blocks of delay between consensus head and execution head. Set by
    /// `delay_endorsements_propagation`, and read by timeouts to account for the delay.
    pub blocks: AtomicU64,
    /// The rule that drops the endorsements the delay holds back, once
    /// `delay_endorsements_propagation` has added it.
    pub rule: OnceLock<RuleHandle>,
}

/// This is the state associated with each node in the test loop environment after being built.
/// This state is specific to each node and is not shared across nodes.
/// We can access each of the individual actors and senders from this state.
#[derive(Clone)]
pub struct NodeExecutionData {
    pub identifier: String,
    pub account_id: AccountId,
    pub peer_id: PeerId,
    /// Passed on to the node's restart, which reopens the snapshot from it.
    pub state_snapshot_handle: InMemoryStateSnapshotHandle,
    pub client_sender: TestLoopSender<ClientActor>,
    pub view_client_sender: TestLoopSender<ViewClientActor>,
    pub state_request_sender: TestLoopSender<StateRequestActor>,
    pub rpc_handler_sender: TestLoopSender<RpcHandlerActor>,
    pub chunk_endorsement_handler_sender: TestLoopSender<ChunkEndorsementHandlerActor>,
    pub shards_manager_sender: TestLoopSender<ShardsManagerActor>,
    pub partial_witness_sender: TestLoopSender<PartialWitnessActor>,
    pub peer_manager_sender: TestLoopSender<TestLoopPeerManagerActor>,
    pub resharding_sender: TestLoopSender<ReshardingActor>,
    pub state_sync_dumper_handle: TestLoopDataHandle<Arc<StateSyncDumpHandle>>,
    pub spice_data_distributor_sender: TestLoopSender<SpiceDataDistributorActor>,
    pub spice_chunk_validator_sender: TestLoopSender<SpiceChunkValidatorActor>,
    pub spice_core_writer_sender: TestLoopSender<SpiceCoreWriterActor>,
    pub chunk_executor_sender: TestLoopSender<ChunkExecutorActor>,
    pub cold_store_sender: Option<TestLoopSender<ColdStoreActor>>,
    pub cloud_storage_sender: TestLoopDataHandle<Option<Arc<CloudStorage>>>,
    pub cloud_archival_writer_handle: TestLoopDataHandle<Option<CloudArchivalWriterHandle>>,
    pub jsonrpc_transport: Arc<dyn RpcTransport>,
    pub sharded_rpc_pool: Arc<RwLock<ShardedRpcPool>>,
    /// Kept so that a restarted node gets the same store config.
    pub store_config: StoreConfig,
    /// The endorsement delay of the node's account, shared with the node's restarts.
    pub(super) endorsement_delay: Arc<EndorsementDelay>,
    /// Tracks the next nonce to use per account across multiple transactions
    /// within the same block, before on-chain nonces are updated.
    pub(crate) pending_nonces: Arc<Mutex<HashMap<AccountId, Nonce>>>,
}

impl NodeExecutionData {
    pub fn register_override_handler(
        &self,
        test_loop_data: &mut TestLoopData,
        handler: impl Fn(NetworkRequests) -> HandlerResult + 'static,
    ) {
        let peer_actor = test_loop_data.get_mut(&self.peer_manager_sender.actor_handle());
        peer_actor.register_override_handler(Box::new(handler));
    }

    pub fn expected_execution_delay(&self) -> u64 {
        self.endorsement_delay.blocks.load(Ordering::Relaxed)
    }

    pub fn set_expected_execution_delay(&self, delay: u64) {
        self.endorsement_delay.blocks.store(delay, Ordering::Relaxed);
    }

    pub fn endorsement_delay(&self) -> &Arc<EndorsementDelay> {
        &self.endorsement_delay
    }

    pub fn jsonrpc_client(&self) -> JsonRpcClient {
        JsonRpcClient::new_with_transport(self.jsonrpc_transport.clone())
    }
}

impl From<&NodeExecutionData> for AccountId {
    fn from(data: &NodeExecutionData) -> AccountId {
        data.account_id.clone()
    }
}

impl From<&NodeExecutionData> for PeerId {
    fn from(data: &NodeExecutionData) -> PeerId {
        data.peer_id.clone()
    }
}

impl From<&NodeExecutionData> for ClientSenderForTestLoopNetwork {
    fn from(data: &NodeExecutionData) -> ClientSenderForTestLoopNetwork {
        data.client_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for ViewClientSenderForRpc {
    fn from(data: &NodeExecutionData) -> ViewClientSenderForRpc {
        data.view_client_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for ViewClientSenderForTestLoopNetwork {
    fn from(data: &NodeExecutionData) -> ViewClientSenderForTestLoopNetwork {
        data.view_client_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for StateRequestSenderForNetwork {
    fn from(data: &NodeExecutionData) -> StateRequestSenderForNetwork {
        data.state_request_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for PartialWitnessSenderForNetwork {
    fn from(data: &NodeExecutionData) -> PartialWitnessSenderForNetwork {
        data.partial_witness_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for Sender<ShardsManagerRequestFromNetwork> {
    fn from(data: &NodeExecutionData) -> Sender<ShardsManagerRequestFromNetwork> {
        data.shards_manager_sender.clone().with_delay(NETWORK_DELAY).into_sender()
    }
}

impl From<&NodeExecutionData> for TxRequestHandleSenderForTestLoopNetwork {
    fn from(data: &NodeExecutionData) -> TxRequestHandleSenderForTestLoopNetwork {
        data.rpc_handler_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for ChunkEndorsementSenderForTestLoopNetwork {
    fn from(data: &NodeExecutionData) -> ChunkEndorsementSenderForTestLoopNetwork {
        data.chunk_endorsement_handler_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for Sender<TestLoopNetworkBlockInfo> {
    fn from(data: &NodeExecutionData) -> Sender<TestLoopNetworkBlockInfo> {
        data.peer_manager_sender.clone().with_delay(NETWORK_DELAY).into_sender()
    }
}

impl From<&NodeExecutionData> for SpiceDataDistributorSenderForTestLoopNetwork {
    fn from(data: &NodeExecutionData) -> SpiceDataDistributorSenderForTestLoopNetwork {
        data.spice_data_distributor_sender.clone().with_delay(NETWORK_DELAY).into_multi_sender()
    }
}

impl From<&NodeExecutionData> for Sender<SpiceChunkEndorsementMessage> {
    fn from(data: &NodeExecutionData) -> Sender<SpiceChunkEndorsementMessage> {
        data.spice_core_writer_sender.clone().with_delay(NETWORK_DELAY).into_sender()
    }
}

impl NodeExecutionData {
    pub(crate) fn homedir(tempdir: &TempDir, identifier: &str) -> PathBuf {
        tempdir.path().join(identifier)
    }
}
