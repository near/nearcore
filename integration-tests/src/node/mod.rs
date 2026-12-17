pub use crate::node::process_node::ProcessNode;
pub use crate::node::runtime_node::RuntimeNode;
pub use crate::node::thread_node::ThreadNode;
use crate::user::User;
use near_async::time::Duration;
use near_chain_configs::Genesis;
use near_chain_configs::MutableConfigValue;
use near_chain_configs::TrackedShardsConfig;
use near_crypto::Signer;
use near_jsonrpc_primitives::errors::ServerError;
use near_network::concurrency::rate;
use near_network::config::NetworkConfig;
use near_primitives::account::AccountContract;
use near_primitives::num_rational::Ratio;
use near_primitives::state_record::StateRecord;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{AccountId, Balance, NumSeats};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::views::AccountView;
use near_vm_runner::ContractCode;
use nearcore::NearConfig;
use nearcore::config::{
    Config, FAST_MAX_BLOCK_PRODUCTION_DELAY, FAST_MIN_BLOCK_PRODUCTION_DELAY,
    create_localnet_configs_from_seeds,
};
use parking_lot::RwLock;
use std::sync::Arc;
use testlib::runtime_utils::{alice_account, bob_account};

mod process_node;
mod runtime_node;
mod thread_node;

pub fn configure_chain_spec() -> Genesis {
    Genesis::test(vec![alice_account(), bob_account()], 2)
}

/// Config that can be used to start a node or connect to an existing node.
#[allow(clippy::large_enum_variant)]
pub enum NodeConfig {
    /// A node with only runtime and state that is used to run runtime tests.
    Runtime { account_id: AccountId },
    /// A complete node with network, RPC, client, consensus and all tasks running in a thead.
    /// Should be the default choice for the tests, since it provides the most control through the
    /// internal access.
    Thread(NearConfig),
    /// A complete node running in a subprocess. Can be started and stopped, but besides that all
    /// interactions are limited to what is exposed through RPC.
    Process(NearConfig),
}

pub trait Node: Send + Sync {
    fn genesis(&self) -> &Genesis;

    fn account_id(&self) -> Option<AccountId>;

    fn start(&mut self);

    fn kill(&mut self);

    fn view_account(&self, account_id: &AccountId) -> Result<AccountView, String> {
        self.user().view_account(account_id)
    }

    fn get_access_key_nonce_for_signer(&self, account_id: &AccountId) -> Result<u64, String> {
        self.user().get_access_key_nonce_for_signer(account_id)
    }

    fn view_balance(&self, account_id: &AccountId) -> Result<Balance, String> {
        self.user().view_balance(account_id)
    }

    fn add_transaction(&self, transaction: SignedTransaction) -> Result<(), ServerError> {
        self.user().add_transaction(transaction)
    }

    fn signer(&self) -> Arc<Signer>;

    fn block_signer(&self) -> Arc<Signer> {
        unimplemented!()
    }

    fn is_running(&self) -> bool;

    fn user(&self) -> Box<dyn User>;

    fn as_thread_ref(&self) -> &ThreadNode {
        unimplemented!()
    }

    fn as_thread_mut(&mut self) -> &mut ThreadNode {
        unimplemented!()
    }

    fn as_process_ref(&self) -> &ProcessNode {
        unimplemented!()
    }

    fn as_process_mut(&mut self) -> &mut ProcessNode {
        unimplemented!()
    }
}

impl dyn Node {
    pub fn new_sharable(config: NodeConfig) -> Arc<RwLock<dyn Node>> {
        match config {
            NodeConfig::Runtime { account_id } => {
                Arc::new(RwLock::new(RuntimeNode::new(&account_id)))
            }
            NodeConfig::Thread(config) => Arc::new(RwLock::new(ThreadNode::new(config))),
            NodeConfig::Process(config) => Arc::new(RwLock::new(ProcessNode::new(config))),
        }
    }

    pub fn new(config: NodeConfig) -> Box<dyn Node> {
        match config {
            NodeConfig::Runtime { account_id } => Box::new(RuntimeNode::new(&account_id)),
            NodeConfig::Thread(config) => Box::new(ThreadNode::new(config)),
            NodeConfig::Process(config) => Box::new(ProcessNode::new(config)),
        }
    }
}

fn near_configs_to_node_configs(
    configs: Vec<Config>,
    validator_signers: Vec<ValidatorSigner>,
    network_signers: Vec<Signer>,
    genesis: Genesis,
) -> Vec<NodeConfig> {
    let mut result = vec![];
    for i in 0..configs.len() {
        let mut near_config = NearConfig::new(
            configs[i].clone(),
            genesis.clone(),
            network_signers[i].clone().into(),
            MutableConfigValue::new(
                Some(Arc::new(validator_signers[i].clone())),
                "validator_signer",
            ),
        )
        .unwrap();
        set_test_gossip_rate_limits(&mut near_config.network_config);
        result.push(NodeConfig::Thread(near_config))
    }
    result
}

/// Sets the gossip rate limits used by `NetworkConfig::from_seed`. With the
/// default limits of 0.1 qps, a gossip call that waits for the rate limiter
/// when the node stops keeps the node's store, and so its database, open for
/// up to 10 seconds.
fn set_test_gossip_rate_limits(network_config: &mut NetworkConfig) {
    network_config.accounts_data_broadcast_rate_limit = rate::Limit { qps: 100., burst: 1000000 };
    network_config.snapshot_hosts_broadcast_rate_limit = rate::Limit { qps: 100., burst: 1000000 };
    network_config.routing_table_update_rate_limit = rate::Limit { qps: 10., burst: 1 };
}

pub fn create_nodes_from_seeds(seeds: Vec<String>) -> Vec<NodeConfig> {
    let code = near_test_contracts::rs_contract();
    let (mut configs, validator_signers, network_signers, mut genesis) =
        create_localnet_configs_from_seeds(
            seeds.clone(),
            1,
            seeds.len() as NumSeats,
            0,
            0,
            0,
            TrackedShardsConfig::NoShards,
        );
    // Same block production delays as in `load_test_config`.
    for config in &mut configs {
        config.consensus.min_block_production_delay =
            Duration::milliseconds(FAST_MIN_BLOCK_PRODUCTION_DELAY);
        config.consensus.max_block_production_delay =
            Duration::milliseconds(FAST_MAX_BLOCK_PRODUCTION_DELAY);
    }
    genesis.config.gas_price_adjustment_rate = Ratio::from_integer(0);
    for seed in seeds {
        let mut found_account_record = false;
        let records = genesis.force_read_records().as_mut();
        for record in records.iter_mut() {
            if let StateRecord::Account { account_id, account } = record {
                if account_id == &seed {
                    found_account_record = true;
                    account
                        .set_contract(AccountContract::Local(
                            *ContractCode::new(code.to_vec(), None).hash(),
                        ))
                        .unwrap();
                }
            }
        }
        assert!(found_account_record);
        records
            .push(StateRecord::Contract { account_id: seed.parse().unwrap(), code: code.to_vec() });
    }
    near_configs_to_node_configs(configs, validator_signers, network_signers, genesis)
}
