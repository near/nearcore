mod chain;
mod receipts;
mod shard_tracking;
mod storage;

use crate::setup::block_observer::BlockSource;
use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::utils::node::TestLoopNode;
use crate::utils::resharding::{
    BlockAction, BlockNodes, NodeRoles, TrackedShardSchedule, gas_key_signer_for_account,
    install_block_action,
};
use crate::utils::sharding::{
    get_shards_will_care_about, get_tracked_shards, next_block_has_new_shard_layout,
    print_and_assert_shard_accounts, this_block_has_new_shard_layout,
};
use crate::utils::transactions::check_txs;
use crate::utils::trie_sanity::{TrieSanityCheck, check_state_shard_uid_mapping_after_resharding};
use itertools::Itertools;
use near_async::time::Duration;
use near_chain::Error;
use near_chain_configs::TrackedShardsConfig;
use near_chain_configs::test_genesis::{TestGenesisBuilder, ValidatorsSpec};
use near_crypto::PublicKey;
use near_parameters::{RuntimeConfig, RuntimeConfigStore};
use near_primitives::action::{GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::epoch_info::EpochInfo;
use near_primitives::epoch_manager::{
    DynamicReshardingConfig, EpochConfig, EpochConfigStore, ShardLayoutConfig,
};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::{ShardLayout, shard_uids_to_ids};
use near_primitives::types::{
    AccountId, Balance, BlockHeight, BlockHeightDelta, EpochHeight, Gas, Nonce, NumShards, ShardId,
    ShardIndex,
};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolVersion};
use near_primitives::views::FinalExecutionStatus;
use near_store::ShardUId;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::{ControlFlow, Range};
use std::rc::Rc;
use std::sync::Arc;

/// Default and minimal epoch length used in resharding tests.
const DEFAULT_EPOCH_LENGTH: u64 = 7;

/// Epoch length to use in tests involving two reshardings.
/// Using smaller epoch length resulted in 1 block producer not being assigned to any block
/// for the entire second epoch (bad luck). Because of that, it was not included in
/// `AggregatedEpochStats::version_tracker` and the second shard split happened two epochs
/// (instead of 1 epoch) after the first resharding.
const TWO_RESHARDINGS_EPOCH_LENGTH: u64 = 9;

/// Increased epoch length that has to be used in some tests due to the delay caused by catch up.
///
/// With shorter epoch length, a chunk producer might not finish catch up on time,
/// before it is supposed to accept transactions for the next epoch.
/// That would result in chunk producer rejecting a transaction
/// and later we would hit the `DBNotFoundErr("Transaction ...)` error in tests.
const INCREASED_EPOCH_LENGTH: u64 = 10;

/// Extra epochs needed for dynamic resharding: 2 for the longer pipeline (proposal → activation
/// delay) + 2 for the increased GC window to keep early transaction results alive.
const DYNAMIC_RESHARDING_EXTRA_EPOCHS: u64 = 4;

/// Garbage collection window length.
/// Dynamic resharding needs a wider GC window because of the 2-epoch proposal-to-activation delay.
const GC_NUM_EPOCHS_TO_KEEP: u64 = 5;

/// Default number of epochs for resharding testloop to run.
const DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT: u64 = 8 + DYNAMIC_RESHARDING_EXTRA_EPOCHS;

/// Increased number of epochs for resharding testloop to run.
/// To be used in tests with shard shuffling enabled, to cover more configurations of shard assignment.
const INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT: u64 = 12 + DYNAMIC_RESHARDING_EXTRA_EPOCHS;

/// Number of epochs for tracked-shard-schedule tests (stop_track_child variants).
/// These tests have 9-entry shard sequences and need extra epochs for state cleanup verification.
const TRACKED_SHARD_SCHEDULE_NUM_EPOCHS_TO_WAIT: u64 = 13 + DYNAMIC_RESHARDING_EXTRA_EPOCHS;

/// Time the setup transactions get before the test checks that they succeeded.
const SETUP_TRANSACTIONS_WAIT: Duration = Duration::milliseconds(2300);

/// Time a global contract deployment gets before the transactions that use the contract.
const GLOBAL_CONTRACT_DEPLOY_WAIT: Duration = Duration::seconds(5);

/// Account used in resharding tests as a split boundary.
const NEW_BOUNDARY_ACCOUNT: &str = "account6";

/// Sub-account of the split boundary account, so it lands in the right child shard after the split.
fn account_in_right_child() -> AccountId {
    format!("{NEW_BOUNDARY_ACCOUNT}.{NEW_BOUNDARY_ACCOUNT}").parse().unwrap()
}

#[allow(unused)]
struct TestReshardingParameters {
    /// Number of accounts.
    num_accounts: u64,
    /// Number of clients.
    num_clients: u64,
    /// Number of block and chunk producers.
    num_producers: u64,
    /// Number of chunk validators.
    num_validators: u64,
    /// Number of RPC clients.
    num_rpcs: u64,
    /// Number of archival clients.
    num_archivals: u64,
    accounts: Vec<AccountId>,
    clients: Vec<AccountId>,
    producers: Vec<AccountId>,
    validators: Vec<AccountId>,
    rpcs: Vec<AccountId>,
    // Index of the client used to serve requests (RPC node if available, otherwise first from `clients`)
    client_index: usize,
    archivals: Vec<AccountId>,
    new_boundary_account: AccountId,
    initial_balance: Balance,
    epoch_length: BlockHeightDelta,
    chunk_ranges_to_drop: HashMap<ShardIndex, Range<i64>>,
    shuffle_shard_assignment_for_chunk_producers: bool,
    track_all_shards: bool,
    // Manually specify what shards will be tracked for a given client ID.
    // The client ID must not be used for any other role (validator, RPC, etc.).
    // The schedule length must be more than `num_epochs_to_wait` so that it covers all epoch heights used in the test.
    // The suffix must consist of `GC_NUM_EPOCHS_TO_KEEP` repetitions of the same shard,
    // so that we can assert at the end of the test that the state of all other shards have been cleaned up.
    tracked_shard_schedule: Option<TrackedShardSchedule>,
    load_memtries_for_tracked_shards: bool,
    /// Gas keys to plant directly in genesis. Each tuple is
    /// `(account, gas-key public key, initial nonce per slot)`.
    gas_key_accounts: Vec<(AccountId, PublicKey, Vec<Nonce>)>,
    /// Enable a stricter limit on outgoing gas to easily trigger congestion control.
    limit_outgoing_gas: bool,
    /// If non zero, split parent shard for flat state resharding will be delayed by an additional
    /// `BlockHeightDelta` number of blocks. Useful to simulate slower task completion.
    delay_flat_state_resharding: BlockHeightDelta,
    /// Make promise yield timeout much shorter than normal.
    short_yield_timeout: bool,
    /// For how many epochs should the test be running.
    num_epochs_to_wait: u64,
    /// If set, proceed with second resharding using the provided boundary account.
    second_resharding_boundary_account: Option<AccountId>,
}

/// Overrides of the `TestReshardingParameters` defaults.
#[derive(Default)]
struct TestReshardingParametersBuilder {
    num_accounts: Option<u64>,
    num_clients: Option<u64>,
    num_producers: Option<u64>,
    num_validators: Option<u64>,
    num_rpcs: Option<u64>,
    num_archivals: Option<u64>,
    epoch_length: Option<BlockHeightDelta>,
    chunk_ranges_to_drop: HashMap<ShardIndex, Range<i64>>,
    shuffle_shard_assignment_for_chunk_producers: bool,
    track_all_shards: bool,
    tracked_shard_schedule: Option<TrackedShardSchedule>,
    load_memtries_for_tracked_shards: Option<bool>,
    gas_key_accounts: Vec<(AccountId, PublicKey, Vec<Nonce>)>,
    limit_outgoing_gas: bool,
    delay_flat_state_resharding: BlockHeightDelta,
    short_yield_timeout: bool,
    num_epochs_to_wait: Option<u64>,
    second_resharding_boundary_account: Option<AccountId>,
}

impl TestReshardingParametersBuilder {
    fn num_accounts(mut self, num_accounts: u64) -> Self {
        self.num_accounts = Some(num_accounts);
        self
    }

    fn num_clients(mut self, num_clients: u64) -> Self {
        self.num_clients = Some(num_clients);
        self
    }

    fn num_producers(mut self, num_producers: u64) -> Self {
        self.num_producers = Some(num_producers);
        self
    }

    fn num_validators(mut self, num_validators: u64) -> Self {
        self.num_validators = Some(num_validators);
        self
    }

    fn num_rpcs(mut self, num_rpcs: u64) -> Self {
        self.num_rpcs = Some(num_rpcs);
        self
    }

    fn num_archivals(mut self, num_archivals: u64) -> Self {
        self.num_archivals = Some(num_archivals);
        self
    }

    fn epoch_length(mut self, epoch_length: BlockHeightDelta) -> Self {
        self.epoch_length = Some(epoch_length);
        self
    }

    fn chunk_ranges_to_drop(
        mut self,
        chunk_ranges_to_drop: HashMap<ShardIndex, Range<i64>>,
    ) -> Self {
        self.chunk_ranges_to_drop = chunk_ranges_to_drop;
        self
    }

    fn shuffle_shard_assignment_for_chunk_producers(
        mut self,
        shuffle_shard_assignment_for_chunk_producers: bool,
    ) -> Self {
        self.shuffle_shard_assignment_for_chunk_producers =
            shuffle_shard_assignment_for_chunk_producers;
        self
    }

    fn track_all_shards(mut self, track_all_shards: bool) -> Self {
        self.track_all_shards = track_all_shards;
        self
    }

    fn tracked_shard_schedule(
        mut self,
        tracked_shard_schedule: Option<TrackedShardSchedule>,
    ) -> Self {
        self.tracked_shard_schedule = tracked_shard_schedule;
        self
    }

    fn load_memtries_for_tracked_shards(mut self, load_memtries_for_tracked_shards: bool) -> Self {
        self.load_memtries_for_tracked_shards = Some(load_memtries_for_tracked_shards);
        self
    }

    fn limit_outgoing_gas(mut self, limit_outgoing_gas: bool) -> Self {
        self.limit_outgoing_gas = limit_outgoing_gas;
        self
    }

    fn delay_flat_state_resharding(
        mut self,
        delay_flat_state_resharding: BlockHeightDelta,
    ) -> Self {
        self.delay_flat_state_resharding = delay_flat_state_resharding;
        self
    }

    fn short_yield_timeout(mut self, short_yield_timeout: bool) -> Self {
        self.short_yield_timeout = short_yield_timeout;
        self
    }

    fn num_epochs_to_wait(mut self, num_epochs_to_wait: u64) -> Self {
        self.num_epochs_to_wait = Some(num_epochs_to_wait);
        self
    }

    fn second_resharding_boundary_account(
        mut self,
        second_resharding_boundary_account: Option<AccountId>,
    ) -> Self {
        self.second_resharding_boundary_account = second_resharding_boundary_account;
        self
    }

    fn build(self) -> TestReshardingParameters {
        // Give enough time for GC to kick in after resharding.
        let num_epochs_to_wait =
            self.num_epochs_to_wait.unwrap_or(DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT);
        assert!(GC_NUM_EPOCHS_TO_KEEP + 3 < num_epochs_to_wait);
        let epoch_length = self.epoch_length.unwrap_or(DEFAULT_EPOCH_LENGTH);
        let tracked_shard_schedule = self.tracked_shard_schedule;

        let num_accounts = self.num_accounts.unwrap_or(8);
        let num_clients = self.num_clients.unwrap_or(7);
        let num_producers = self.num_producers.unwrap_or(3);
        let num_validators = self.num_validators.unwrap_or(2);
        let num_rpcs = self.num_rpcs.unwrap_or(1);
        let num_archivals = self.num_archivals.unwrap_or(1);
        let num_extra_nodes = if tracked_shard_schedule.is_some() { 1 } else { 0 };

        assert!(
            num_clients
                >= num_producers + num_validators + num_rpcs + num_archivals + num_extra_nodes
        );

        // #12195 prevents number of BPs bigger than `epoch_length`.
        assert!(num_producers > 0 && num_producers <= epoch_length);

        let accounts = Self::compute_initial_accounts(num_accounts);

        // This piece of code creates `num_clients` from `accounts`. First client is at index 0 and
        // other clients are spaced in the accounts' space as evenly as possible.
        let clients_per_account = num_clients as f64 / accounts.len() as f64;
        let mut client_parts = 1.0 - clients_per_account;
        let clients: Vec<_> = accounts
            .iter()
            .filter(|_| {
                client_parts += clients_per_account;
                if client_parts >= 1.0 {
                    client_parts -= 1.0;
                    true
                } else {
                    false
                }
            })
            .cloned()
            .collect();

        // Split the clients into producers, validators, rpc and archivals node.
        let tmp = clients.clone();
        let (producers, tmp) = tmp.split_at(num_producers as usize);
        let producers = producers.to_vec();
        let (validators, tmp) = tmp.split_at(num_validators as usize);
        let validators = validators.to_vec();
        let (rpcs, tmp) = tmp.split_at(num_rpcs as usize);
        let rpcs = rpcs.to_vec();
        let (archivals, clients_without_role) = tmp.split_at(num_archivals as usize);
        let archivals = archivals.to_vec();

        if let Some(tracked_shard_schedule) = &tracked_shard_schedule {
            let extra_node_account_id = &clients[tracked_shard_schedule.client_index];
            println!(
                "Extra node: {extra_node_account_id}\ntracked_shard_schedule: {tracked_shard_schedule:?}"
            );
            assert!(clients_without_role.contains(&extra_node_account_id));
            let schedule_length = tracked_shard_schedule.schedule.len();
            assert!(schedule_length > num_epochs_to_wait as usize);
            for i in (num_epochs_to_wait - GC_NUM_EPOCHS_TO_KEEP - 1) as usize..schedule_length {
                assert_eq!(
                    tracked_shard_schedule.schedule[i - 1],
                    tracked_shard_schedule.schedule[i]
                );
            }
        }

        let client_index =
            if rpcs.is_empty() { 0 } else { num_producers + num_validators } as usize;
        let client_id = clients[client_index].clone();

        println!("Clients setup:");
        println!("Producers: {producers:?}");
        println!("Validators: {validators:?}");
        println!("Rpcs: {rpcs:?}");
        println!("Archivals: {archivals:?}");
        println!("To serve requests, we use client: {client_id}");
        println!("Num extra nodes: {num_extra_nodes}");

        let new_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();

        TestReshardingParameters {
            num_accounts,
            num_clients,
            num_producers,
            num_validators,
            num_rpcs,
            num_archivals,
            accounts,
            clients,
            producers,
            validators,
            rpcs,
            client_index,
            archivals,
            new_boundary_account,
            initial_balance: Balance::from_near(1_000_000),
            epoch_length,
            chunk_ranges_to_drop: self.chunk_ranges_to_drop,
            shuffle_shard_assignment_for_chunk_producers: self
                .shuffle_shard_assignment_for_chunk_producers,
            track_all_shards: self.track_all_shards,
            tracked_shard_schedule,
            load_memtries_for_tracked_shards: self.load_memtries_for_tracked_shards.unwrap_or(true),
            gas_key_accounts: self.gas_key_accounts,
            limit_outgoing_gas: self.limit_outgoing_gas,
            delay_flat_state_resharding: self.delay_flat_state_resharding,
            short_yield_timeout: self.short_yield_timeout,
            num_epochs_to_wait,
            second_resharding_boundary_account: self.second_resharding_boundary_account,
        }
    }

    fn gas_key_account(mut self, account_id: &AccountId, target_nonces: &[Nonce]) -> Self {
        let public_key = gas_key_signer_for_account(account_id).public_key();
        self.gas_key_accounts.push((account_id.clone(), public_key, target_nonces.to_vec()));
        self
    }

    fn compute_initial_accounts(num_accounts: u64) -> Vec<AccountId> {
        (0..num_accounts)
            .map(|i| format!("account{}", i).parse().unwrap())
            .collect::<Vec<AccountId>>()
    }
}

fn get_base_shard_layout() -> ShardLayout {
    let boundary_accounts = vec!["account1".parse().unwrap(), "account3".parse().unwrap()];
    let shard_ids = vec![ShardId::new(5), ShardId::new(3), ShardId::new(6)];
    let shards_split_map = [(ShardId::new(0), shard_ids.clone())].into_iter().collect();
    let shards_split_map = Some(shards_split_map);
    ShardLayout::v2(boundary_accounts, shard_ids, shards_split_map)
}

/// Asserts the sticky-resharding invariants: every shard in `new_layout` that
/// already existed in `prev_layout` keeps at least one of its previous chunk
/// producers, and every shard in `new_layout` that is a child of a split parent
/// inherits at least one of the parent's previous chunk producers.
///
/// The check is skipped when the post-resharding assignment is in the
/// `assign_to_satisfy_shards` path (taken when
/// `num_chunk_producers < min_validators_per_shard * num_shards`) — that path
/// is unrelated to stickiness, it just round-robins producers across shards.
/// Caller must guarantee that `shuffle_shard_assignment_for_chunk_producers`
/// is disabled.
fn assert_validator_stickiness_after_resharding(
    prev_info: &EpochInfo,
    prev_layout: &ShardLayout,
    new_info: &EpochInfo,
    new_layout: &ShardLayout,
    min_validators_per_shard: u64,
) {
    let validators_for_shard = |info: &EpochInfo, idx: usize| -> HashSet<AccountId> {
        info.chunk_producers_settlement()[idx]
            .iter()
            .map(|&id| info.get_validator(id).account_id().clone())
            .collect()
    };

    // Skip when the post-resharding assignment must use `assign_to_satisfy_shards`
    // because there aren't enough chunk producers to fill every shard at least
    // `min_validators_per_shard` times. In that regime sticky-by-id doesn't apply.
    // Count *unique* producers — `chunk_producers_settlement` may repeat ids
    // across shards once satisfy-shards is hit, which would inflate a flat count.
    let num_chunk_producers = new_info
        .chunk_producers_settlement()
        .iter()
        .flatten()
        .copied()
        .collect::<HashSet<_>>()
        .len();
    let num_new_shards = new_layout.num_shards();
    if (num_chunk_producers as u64) < min_validators_per_shard * num_new_shards {
        println!(
            "sticky-resharding check skipped: too few producers ({num_chunk_producers}) \
             for {num_new_shards} shards at {min_validators_per_shard}/shard"
        );
        return;
    }

    let prev_id_set: HashSet<ShardId> = prev_layout.shard_ids().collect();
    for new_shard_id in new_layout.shard_ids() {
        let new_idx = new_layout.get_shard_index(new_shard_id).unwrap();
        let new_validators = validators_for_shard(new_info, new_idx);
        if prev_id_set.contains(&new_shard_id) {
            let prev_idx = prev_layout.get_shard_index(new_shard_id).unwrap();
            let prev_validators = validators_for_shard(prev_info, prev_idx);
            // Only meaningful if the unchanged shard had any validators before.
            if prev_validators.is_empty() {
                continue;
            }
            let kept = prev_validators.intersection(&new_validators).count();
            assert!(
                kept > 0,
                "sticky-resharding violation: unchanged shard {} kept zero validators \
                 across resharding (prev={:?}, post={:?})",
                new_shard_id,
                prev_validators,
                new_validators,
            );
        } else {
            let parent = new_layout.get_parent_shard_id(new_shard_id).unwrap();
            let parent_idx = prev_layout.get_shard_index(parent).unwrap();
            let parent_validators = validators_for_shard(prev_info, parent_idx);
            // We can only guarantee that *every* child inherits when the parent
            // had at least as many validators as it has children. Otherwise some
            // children unavoidably come up empty from the bin-pack and rely on
            // rebalancing.
            let children = new_layout.get_children_shards_ids(parent).unwrap_or_default();
            if parent_validators.len() < children.len() {
                continue;
            }
            let inherited = parent_validators.intersection(&new_validators).count();
            assert!(
                inherited > 0,
                "sticky-resharding violation: split child {} (parent {}) inherited zero \
                 validators from parent (parent_prev={:?}, child_post={:?})",
                new_shard_id,
                parent,
                parent_validators,
                new_validators,
            );
        }
    }
}

/// Builds the epoch config store for resharding tests.
///
/// With dynamic resharding, creates one extra epoch config with a `ShardLayoutConfig::Dynamic`
/// that uses `force_split_shards` to trigger shard splits. With static resharding, derives new
/// shard layouts from boundary accounts.
///
/// Returns `(store, expected_num_shards, voting_schedule)`. The caller must apply the voting
/// schedule (if present) to the test loop builder.
fn build_epoch_config_store(
    base_epoch_config: EpochConfig,
    base_shard_layout: &ShardLayout,
    base_protocol_version: ProtocolVersion,
    new_boundary_account: &mut AccountId,
    second_resharding_boundary_account: Option<&AccountId>,
) -> (EpochConfigStore, u64, Option<ProtocolUpgradeVotingSchedule>) {
    let initial_num_shards = base_shard_layout.num_shards();

    // Dynamic resharding: use force_split_shards to trigger shard splits.
    let mut force_split_shards =
        vec![base_shard_layout.account_id_to_shard_id(new_boundary_account)];

    if let Some(second_boundary) = second_resharding_boundary_account {
        force_split_shards.push(base_shard_layout.account_id_to_shard_id(second_boundary));
        *new_boundary_account = second_boundary.clone();
    }

    let num_splits = force_split_shards.len() as u64;
    let dynamic_config = DynamicReshardingConfig {
        memory_usage_threshold: u64::MAX,
        min_child_memory_usage: u64::MAX,
        max_number_of_shards: 100,
        min_epochs_between_resharding: 1.try_into().unwrap(),
        force_split_shards,
        block_split_shards: vec![],
    };
    let mut epoch_config = base_epoch_config.clone();
    epoch_config.shard_layout_config =
        ShardLayoutConfig::Dynamic { dynamic_resharding_config: dynamic_config };

    // base_protocol_version is PROTOCOL_VERSION - 1 for dynamic resharding.
    // The genesis epoch needs a static shard layout, and the dynamic config activates
    // after one protocol upgrade.
    let store = EpochConfigStore::test(BTreeMap::from([
        (base_protocol_version, Arc::new(base_epoch_config)),
        (base_protocol_version + 1, Arc::new(epoch_config)),
    ]));

    (store, initial_num_shards + num_splits, None)
}

/// Checks the shards and their accounts at the first sample of a resharding test.
struct InitialShardChecks {
    initial_num_shards: NumShards,
}

impl InitialShardChecks {
    fn new(initial_num_shards: NumShards) -> Self {
        Self { initial_num_shards }
    }
}

impl BlockAction for InitialShardChecks {
    fn on_new_block(&mut self, nodes: &BlockNodes<'_>) -> ControlFlow<()> {
        let tip = nodes.tip();
        let current_num_shards = nodes.num_shards_at_tip();
        println!("State before resharding:");
        print_and_assert_shard_accounts(&nodes.clients(), &tip);
        assert_eq!(current_num_shards, self.initial_num_shards);
        ControlFlow::Break(())
    }
}

struct ChainStateDebugPrint;

impl ChainStateDebugPrint {
    fn new() -> Self {
        Self
    }
}

impl BlockAction for ChainStateDebugPrint {
    fn on_new_block(&mut self, nodes: &BlockNodes<'_>) -> ControlFlow<()> {
        print_chain_state(nodes);
        ControlFlow::Continue(())
    }
}

struct AllChunksIncludedCheck {
    initial_num_shards: NumShards,
}

impl AllChunksIncludedCheck {
    fn new(initial_num_shards: NumShards) -> Self {
        Self { initial_num_shards }
    }
}

impl BlockAction for AllChunksIncludedCheck {
    fn on_new_block(&mut self, nodes: &BlockNodes<'_>) -> ControlFlow<()> {
        assert_all_chunks_included(nodes, self.initial_num_shards);
        ControlFlow::Continue(())
    }
}

/// Shared handle of the trie sanity check. The test registers a clone and asserts the epoch
/// coverage on its own handle once the run is over.
#[derive(Clone)]
struct TrieSanityChecks {
    check: Rc<RefCell<TrieSanityCheck>>,
    expected_num_shards: NumShards,
}

impl TrieSanityChecks {
    fn new(expected_num_shards: NumShards) -> Self {
        Self { check: Rc::new(RefCell::new(TrieSanityCheck::new(true))), expected_num_shards }
    }

    /// For tests that run without memtries for the shards a node tracks.
    fn without_memtries_for_tracked_shards(self) -> Self {
        Self { check: Rc::new(RefCell::new(TrieSanityCheck::new(false))), ..self }
    }

    /// The action to register on the slowest node's blocks: it compares the memtrie, the disk trie
    /// and flat storage of each node, for the shards it tracks.
    fn block_action(&self) -> Self {
        self.clone()
    }

    /// Asserts that every tracked shard of every node was checked in every epoch.
    fn assert_all_epochs_checked(&self, node: &TestLoopNode<'_>) {
        self.check.borrow().check_epochs(node.client());
    }
}

impl BlockAction for TrieSanityChecks {
    fn on_new_block(&mut self, nodes: &BlockNodes<'_>) -> ControlFlow<()> {
        self.check.borrow_mut().assert_state_sanity(&nodes.clients(), self.expected_num_shards);
        ControlFlow::Continue(())
    }
}

/// Prints the chain state and every node's tracked shards at the observed block.
fn print_chain_state(nodes: &BlockNodes<'_>) {
    let tip = nodes.tip();
    let client = nodes.request.client();
    let block_header = client.chain.get_block_header(&tip.last_block_hash).unwrap();
    let shard_layout = client.epoch_manager.get_shard_layout(&tip.epoch_id).unwrap();
    let epoch_height_dbg =
        client.epoch_manager.get_epoch_height_from_prev_block(&tip.prev_block_hash).unwrap();
    let protocol_version_dbg =
        client.epoch_manager.get_epoch_protocol_version(&tip.epoch_id).unwrap();
    let last_final_height = client
        .chain
        .get_block_header(block_header.last_final_block())
        .map(|h| h.height())
        .unwrap_or(0);
    println!(
        "block #{} shards={:?} epoch_height={} pv={} shard_split={:?} last_final={} chunk_mask={:?}",
        tip.height,
        shard_layout.shard_ids().collect_vec(),
        epoch_height_dbg,
        protocol_version_dbg,
        block_header.shard_split(),
        last_final_height,
        block_header.chunk_mask(),
    );
    for (client_index, node) in nodes.all.iter().enumerate() {
        let client = node.client();
        let tracked_shards = get_tracked_shards(client, &tip.last_block_hash);
        let tracked_shards = shard_uids_to_ids(&tracked_shards);
        // That's not accurate in case of tracked shard schedule: it won't return parent shard before resharding boundary, if we track child after resharding.
        let shards_will_care_about = &get_shards_will_care_about(client, &tip.last_block_hash);
        let shards_will_care_about = shard_uids_to_ids(shards_will_care_about);
        let signer = client.validator_signer.get().unwrap();
        let account_id = signer.validator_id().as_str();
        println!(
            "client_{client_index}: id={account_id:?} tracks={tracked_shards:?}\twill_care_about={shards_will_care_about:?}"
        );
    }
}

/// Asserts that the observed block includes a chunk for every shard.
fn assert_all_chunks_included(nodes: &BlockNodes<'_>, initial_num_shards: NumShards) {
    let tip = nodes.tip();
    let client = nodes.request.client();
    let block_header = client.chain.get_block_header(&tip.last_block_hash).unwrap();
    let current_num_shards =
        client.epoch_manager.get_shard_layout(&tip.epoch_id).unwrap().num_shards();
    assert!(
        block_header.chunk_mask().iter().all(|chunk_bit| *chunk_bit),
        "missing chunks at block #{} epoch_height={} shards={:?} mask={:?} \
         initial_num_shards={} current_num_shards={}",
        tip.height,
        client.epoch_manager.get_epoch_height_from_prev_block(&tip.prev_block_hash).unwrap_or(0),
        client
            .epoch_manager
            .get_shard_layout_from_prev_block(&tip.last_block_hash)
            .map(|l| l.shard_ids().collect::<Vec<_>>())
            .unwrap_or_default(),
        block_header.chunk_mask(),
        initial_num_shards,
        current_num_shards,
    );
}

/// Follows the splits of a resharding test and checks what depends on them: the split happens
/// early enough, the test runs long enough for garbage collection, the shards of the final layout,
/// validator stickiness, the gap between two splits, and the mapping of the children to the parent.
struct ReshardingProgress {
    initial_num_shards: NumShards,
    expected_num_shards: NumShards,
    parent_shard_uid: ShardUId,
    num_epochs_to_wait: u64,
    shuffle_shard_assignment_for_chunk_producers: bool,
    has_second_split: bool,
    first_split_epoch_height: Option<EpochHeight>,
    /// Last block of the old layout of the final split, from the first sample that showed it.
    final_split_resharding_block_hash: Option<CryptoHash>,
    /// Height of the last sample where no node mapped a tracked child to the parent.
    height_without_mapped_children: Option<BlockHeight>,
    /// Set at the sample where no tracked child maps to the parent and the epoch height passed
    /// `num_epochs_to_wait`.
    completed: bool,
}

/// Follows the splits of the test.
struct SplitTracking {
    progress: Rc<RefCell<ReshardingProgress>>,
}

impl BlockAction for SplitTracking {
    fn on_new_block(&mut self, nodes: &BlockNodes<'_>) -> ControlFlow<()> {
        self.progress.borrow_mut().track_split(nodes);
        ControlFlow::Continue(())
    }
}

/// Checks that every node can read the parent shard state through the children it tracks.
struct ParentMappingCheck {
    progress: Rc<RefCell<ReshardingProgress>>,
}

impl BlockAction for ParentMappingCheck {
    fn on_new_block(&mut self, nodes: &BlockNodes<'_>) -> ControlFlow<()> {
        self.progress.borrow_mut().check_parent_mapping(nodes);
        ControlFlow::Continue(())
    }
}

impl ReshardingProgress {
    fn track_split(&mut self, nodes: &BlockNodes<'_>) {
        let tip = nodes.tip();
        let clients = nodes.clients();
        let client = nodes.request.client();
        let current_num_shards = nodes.num_shards_at_tip();
        let epoch_height = nodes.epoch_height_at_tip();
        if self.first_split_epoch_height.is_none() && current_num_shards != self.initial_num_shards
        {
            self.first_split_epoch_height = Some(epoch_height);
        }

        if self.final_split_resharding_block_hash.is_some() {
            return;
        }
        // Resharding should activate within the first few epochs. Static resharding
        // activates at epoch ~2, dynamic at ~4 due to the proposal-to-activation delay.
        let epoch_height_limit = 5 + DYNAMIC_RESHARDING_EXTRA_EPOCHS;
        assert!(epoch_height < epoch_height_limit);
        if current_num_shards != self.expected_num_shards {
            return;
        }
        // Just resharded.
        self.final_split_resharding_block_hash = Some(tip.prev_block_hash);
        // Assert that we will have a chance for gc to kick in before the test is over.
        assert!(epoch_height + GC_NUM_EPOCHS_TO_KEEP < self.num_epochs_to_wait);
        println!("State after resharding:");
        print_and_assert_shard_accounts(&clients, &tip);

        // Verify chunk-producer stickiness across resharding: unchanged shards
        // keep at least one of their previous validators by ShardId, and split
        // children inherit at least one of the parent's validators. The shuffle
        // flag intentionally overrides stickiness, so this only fires when
        // shuffling is off (which is the default for these tests).
        if !self.shuffle_shard_assignment_for_chunk_producers {
            let post_epoch_id = client.epoch_manager.get_epoch_id(&tip.last_block_hash).unwrap();
            let prev_epoch_id = client
                .epoch_manager
                .get_prev_epoch_id_from_prev_block(&tip.prev_block_hash)
                .unwrap();
            let post_info = client.epoch_manager.get_epoch_info(&post_epoch_id).unwrap();
            let prev_info = client.epoch_manager.get_epoch_info(&prev_epoch_id).unwrap();
            let post_layout = client.epoch_manager.get_shard_layout(&post_epoch_id).unwrap();
            let prev_layout = client.epoch_manager.get_shard_layout(&prev_epoch_id).unwrap();
            let post_config = client.epoch_manager.get_epoch_config(&post_epoch_id).unwrap();
            assert_validator_stickiness_after_resharding(
                &prev_info,
                &prev_layout,
                &post_info,
                &post_layout,
                post_config.minimum_validators_per_shard,
            );
        }
        if self.has_second_split {
            // With dynamic resharding, each split has a 2-epoch proposal-to-activation
            // delay and only one shard is split per epoch, so the gap is 2 epochs.
            let first_split_epoch_height = self.first_split_epoch_height.unwrap();
            assert_eq!(epoch_height, first_split_epoch_height + 2);
        }
    }

    /// Asserts that every node can read the parent shard state through the children it tracks, and
    /// records whether any tracked child still maps to the parent at this sample.
    fn check_parent_mapping(&mut self, nodes: &BlockNodes<'_>) {
        let Some(resharding_block_hash) = self.final_split_resharding_block_hash else {
            return;
        };
        let tip = nodes.tip();
        let mut all_mappings_removed = true;
        for node in nodes.all {
            let client = node.client();
            let num_mapped_children = check_state_shard_uid_mapping_after_resharding(
                client,
                &resharding_block_hash,
                self.parent_shard_uid,
            );
            if num_mapped_children > 0 {
                all_mappings_removed = false;
            }
        }
        self.height_without_mapped_children = all_mappings_removed.then_some(tip.height);
        if !all_mappings_removed {
            return;
        }
        let epoch_height = nodes.epoch_height_at_tip();
        // Garbage collection needs to have had a chance to run since the resharding.
        if epoch_height <= self.num_epochs_to_wait {
            return;
        }
        self.completed = true;
    }
}

/// Env of a resharding test, with the values its checks need.
struct ReshardingTest {
    env: TestLoopEnv,
    /// Node that sends transactions and answers queries: the RPC node, or the first client.
    request_node_index: usize,
    request_node_account_id: AccountId,
    /// The nodes the per-block actions see as the request and archival nodes.
    roles: NodeRoles,
    progress: Rc<RefCell<ReshardingProgress>>,
    num_epochs_to_wait: u64,
    epoch_length: BlockHeightDelta,
}

impl TestReshardingParametersBuilder {
    /// Builds the test: genesis, epoch configs and env. The test body sends its setup transactions,
    /// then adds its per-block actions, so that they do not observe the setup.
    fn build_test(self) -> ReshardingTest {
        let params = self.build();
        let mut builder = TestLoopBuilder::new();
        let tracked_shard_schedule = params.tracked_shard_schedule.clone();

        builder = builder.config_modifier(move |config, client_index| {
            // Adjust the resharding configuration to make the tests faster.
            let mut resharding_config = config.resharding_config.get();
            resharding_config.batch_delay = Duration::milliseconds(1);
            config.resharding_config.update(resharding_config);
            // Set the tracked shard schedule if specified for the client at the given index.
            if let Some(tracked_shard_schedule) = &tracked_shard_schedule {
                if client_index == tracked_shard_schedule.client_index {
                    config.tracked_shards_config =
                        TrackedShardsConfig::Schedule(tracked_shard_schedule.schedule.clone());
                }
            }
        });
        // With dynamic resharding, we need one protocol upgrade (base → DynamicResharding version).
        // The genesis epoch must have a static shard layout, and dynamic resharding activates at
        // PROTOCOL_VERSION.
        let base_protocol_version = PROTOCOL_VERSION - 1;
        let mut base_epoch_config = EpochConfigStore::for_chain_id("mainnet", None)
            .unwrap()
            .get_config(base_protocol_version)
            .as_ref()
            .clone();
        base_epoch_config.num_block_producer_seats = params.num_producers;
        base_epoch_config.num_chunk_producer_seats = params.num_producers;
        base_epoch_config.num_chunk_validator_seats = params.num_producers + params.num_validators;
        base_epoch_config.shuffle_shard_assignment_for_chunk_producers =
            params.shuffle_shard_assignment_for_chunk_producers;
        if !params.chunk_ranges_to_drop.is_empty() {
            base_epoch_config.block_producer_kickout_threshold = 0;
            base_epoch_config.chunk_producer_kickout_threshold = 0;
            base_epoch_config.chunk_validator_only_kickout_threshold = 0;
        }

        let base_shard_layout = get_base_shard_layout();
        let base_epoch_config = base_epoch_config.with_shard_layout(base_shard_layout.clone());
        let mut new_boundary_account = params.new_boundary_account.clone();
        let initial_num_shards = base_shard_layout.num_shards();

        let genesis = TestGenesisBuilder::new()
            .genesis_time_from_clock(&builder.clock())
            .shard_layout(base_shard_layout.clone())
            .protocol_version(base_protocol_version)
            .epoch_length(params.epoch_length)
            .validators_spec(ValidatorsSpec::desired_roles(
                &params.producers.iter().map(|account_id| account_id.as_str()).collect_vec(),
                &params.validators.iter().map(|account_id| account_id.as_str()).collect_vec(),
            ))
            .add_user_accounts_simple(&params.accounts, params.initial_balance)
            .add_gas_keys(&params.gas_key_accounts)
            .build();

        let (epoch_config_store, expected_num_shards, voting_schedule) = build_epoch_config_store(
            base_epoch_config,
            &base_shard_layout,
            base_protocol_version,
            &mut new_boundary_account,
            params.second_resharding_boundary_account.as_ref(),
        );
        if let Some(schedule) = voting_schedule {
            builder = builder.protocol_upgrade_schedule(schedule);
        }

        if params.second_resharding_boundary_account.is_some() {
            assert_eq!(expected_num_shards, initial_num_shards + 2);
        } else {
            assert_eq!(expected_num_shards, initial_num_shards + 1);
        }
        let parent_shard_uid = base_shard_layout.account_id_to_shard_uid(&new_boundary_account);

        if params.track_all_shards {
            builder = builder.track_all_shards();
        }

        if params.limit_outgoing_gas || params.short_yield_timeout {
            // RuntimeConfig::test() sets yield_timeout_length_in_blocks to a lower value
            // (TEST_CONFIG_YIELD_TIMEOUT_LENGTH = 10). No need to set it manually for short_yield_timeout.
            let mut runtime_config = RuntimeConfig::test();
            if params.limit_outgoing_gas {
                runtime_config.congestion_control_config.max_outgoing_gas = Gas::from_teragas(100);
                runtime_config.congestion_control_config.min_outgoing_gas = Gas::from_teragas(100);
            }
            let runtime_config_store = RuntimeConfigStore::with_one_config(runtime_config);
            builder = builder.runtime_config_store(runtime_config_store);
        }

        let client_index = params.client_index;
        let client_account_id = params.clients[client_index].clone();

        let mut env = builder
            .genesis(genesis)
            .epoch_config_store(epoch_config_store)
            .clients(params.clients.clone())
            .cold_storage_archival_clients(params.archivals.clone())
            .load_memtries_for_tracked_shards(params.load_memtries_for_tracked_shards)
            .gc_num_epochs_to_keep(GC_NUM_EPOCHS_TO_KEEP)
            .delay_warmup()
            .build()
            .drop(DropCondition::ProtocolUpgradeChunkRange(
                base_protocol_version + 1,
                params.chunk_ranges_to_drop.clone(),
            ))
            .warmup();

        let roles = NodeRoles {
            request_node: env.node_datas[client_index].identifier.clone(),
            archival_node: params
                .archivals
                .first()
                .map(|archival_id| env.node_for_account(archival_id).node_data.identifier.clone()),
        };
        let progress = Rc::new(RefCell::new(ReshardingProgress {
            initial_num_shards,
            expected_num_shards,
            parent_shard_uid,
            num_epochs_to_wait: params.num_epochs_to_wait,
            shuffle_shard_assignment_for_chunk_producers: params
                .shuffle_shard_assignment_for_chunk_producers,
            has_second_split: params.second_resharding_boundary_account.is_some(),
            first_split_epoch_height: None,
            final_split_resharding_block_hash: None,
            height_without_mapped_children: None,
            completed: false,
        }));

        if params.delay_flat_state_resharding > 0 {
            for node_data in &env.node_datas {
                let handle = node_data.resharding_sender.actor_handle();
                let resharding_actor = env.test_loop.data.get_mut(&handle);
                resharding_actor.adv_task_delay_by_blocks = params.delay_flat_state_resharding;
            }
        }
        ReshardingTest {
            env,
            request_node_index: client_index,
            request_node_account_id: client_account_id,
            roles,
            progress,
            num_epochs_to_wait: params.num_epochs_to_wait,
            epoch_length: params.epoch_length,
        }
    }
}

impl ReshardingTest {
    /// Adds `action`, called on each new block of the request node. Tests add their actions after
    /// their setup transactions, so that the actions do not observe the setup.
    fn on_each_request_node_block(&self, action: impl BlockAction) {
        let source = BlockSource::Node(self.roles.request_node.clone());
        install_block_action(&self.env, source, self.roles.clone(), Box::new(action));
    }

    /// Adds `action`, called on each new block of the slowest live node.
    fn on_each_slowest_node_block(&self, action: impl BlockAction) {
        let source = BlockSource::SlowestNode;
        install_block_action(&self.env, source, self.roles.clone(), Box::new(action));
    }

    /// Tracks the split for the `run_until_*` helpers. Every test adds it on the slowest node.
    fn split_tracking(&self) -> SplitTracking {
        SplitTracking { progress: self.progress.clone() }
    }

    /// Checks the parent mapping and marks the test complete. Every test adds it on the slowest
    /// node.
    fn parent_mapping_check(&self) -> ParentMappingCheck {
        ParentMappingCheck { progress: self.progress.clone() }
    }

    /// Node that sends transactions and answers queries.
    fn request_node(&self) -> TestLoopNode<'_> {
        self.env.node(self.request_node_index)
    }

    /// Runs until the request node's head is the last block of the old shard layout, and returns
    /// its height.
    fn run_until_resharding_block(&mut self) -> BlockHeight {
        let timeout = self.timeout();
        let request_node_index = self.request_node_index;
        self.env.node_runner(request_node_index).run_until(
            |node| {
                next_block_has_new_shard_layout(node.client().epoch_manager.as_ref(), &node.head())
            },
            timeout,
        );
        self.request_node().head().height
    }

    fn node(&self, node_index: usize) -> TestLoopNode<'_> {
        self.env.node(node_index)
    }

    fn run_until_node_height(&mut self, node_index: usize, height: BlockHeight) {
        let timeout = self.timeout();
        self.env.node_runner(node_index).run_until(|node| node.head().height >= height, timeout);
    }

    /// Runs until the node's head is this height, for steps the old loop actions ran at that height
    /// and nowhere else. A skipped height fails the test instead of moving the step to a later one.
    fn run_until_node_height_exactly(&mut self, node_index: usize, height: BlockHeight) {
        self.run_until_node_height(node_index, height);
        let head_height = self.node(node_index).head().height;
        assert_eq!(head_height, height, "node {node_index} skipped height {height}");
    }

    fn run_until_node_epoch_height(&mut self, node_index: usize, epoch_height: EpochHeight) {
        let timeout = self.timeout();
        self.env.node_runner(node_index).run_until(
            |node| {
                let head = node.head();
                node.client()
                    .epoch_manager
                    .get_epoch_height_from_prev_block(&head.prev_block_hash)
                    .unwrap()
                    >= epoch_height
            },
            timeout,
        );
    }

    /// Runs until the node's head is the last block of the old shard layout, and returns its height.
    fn run_until_resharding_block_on_node(&mut self, node_index: usize) -> BlockHeight {
        let timeout = self.timeout();
        self.env.node_runner(node_index).run_until(
            |node| {
                next_block_has_new_shard_layout(node.client().epoch_manager.as_ref(), &node.head())
            },
            timeout,
        );
        self.node(node_index).head().height
    }

    /// Runs until the request node's head is the first block of the new shard layout.
    fn run_until_first_block_after_resharding(&mut self) {
        let timeout = self.timeout();
        let request_node_index = self.request_node_index;
        self.env.node_runner(request_node_index).run_until(
            |node| {
                this_block_has_new_shard_layout(node.client().epoch_manager.as_ref(), &node.head())
            },
            timeout,
        );
    }

    /// Runs until every transaction succeeded, reading the partial outcome from the request node
    /// on each stop condition call. Panics if there are no transactions, a transaction failed or,
    /// without spice, its outcome is missing.
    fn run_until_txs_succeeded(&mut self, txs: &[CryptoHash]) {
        assert!(!txs.is_empty(), "no transactions to wait for");
        let timeout = self.timeout();
        let mut unfinished_txs: Vec<CryptoHash> = txs.to_vec();
        let request_node_index = self.request_node_index;
        self.env.node_runner(request_node_index).run_until(
            |node| {
                unfinished_txs.retain(|tx_hash| {
                    let outcome =
                        node.client().chain.chain_store().get_partial_transaction_result(tx_hash);
                    let status = match outcome {
                        // Under spice an outcome is saved once the executor applies its chunk,
                        // which can be after the wait starts.
                        Err(Error::DBNotFoundErr(_))
                            if cfg!(feature = "protocol_feature_spice") =>
                        {
                            return true;
                        }
                        Err(err) => panic!("transaction {tx_hash} not found: {err}"),
                        Ok(outcome) => outcome.status,
                    };
                    match status {
                        FinalExecutionStatus::SuccessValue(_) => false,
                        FinalExecutionStatus::Started | FinalExecutionStatus::NotStarted => true,
                        FinalExecutionStatus::Failure(error) => {
                            panic!("transaction {tx_hash} failed with error: {error:?}")
                        }
                    }
                });
                unfinished_txs.is_empty()
            },
            timeout,
        );
    }

    /// Runs until the final outcome of every transaction is a success, reading from the request
    /// node on each stop condition call. A transaction whose outcome is not stored yet counts as
    /// unfinished, which is what the large receipt test needs and the partial outcome wait treats
    /// as a failure.
    fn run_until_final_outcomes_succeeded(&mut self, txs: &[CryptoHash]) {
        let timeout = self.timeout();
        let mut unfinished_txs: Vec<CryptoHash> = txs.to_vec();
        let request_node_index = self.request_node_index;
        self.env.node_runner(request_node_index).run_until(
            |node| {
                unfinished_txs.retain(|tx_hash| {
                    let outcome =
                        node.client().chain.chain_store().get_final_transaction_result(tx_hash);
                    let status = outcome.as_ref().map(|outcome| outcome.status.clone());
                    match status {
                        Ok(FinalExecutionStatus::SuccessValue(_)) => false,
                        Ok(FinalExecutionStatus::NotStarted)
                        | Ok(FinalExecutionStatus::Started)
                        | Err(Error::DBNotFoundErr(_)) => true,
                        _ => panic!("transaction {tx_hash} failed with status {status:?}"),
                    }
                });
                unfinished_txs.is_empty()
            },
            timeout,
        );
    }

    /// Runs until the request node's head is `num_blocks` from the end of the epoch whose next
    /// shard layout differs, which is where the tests send transactions just before the split.
    fn run_until_blocks_before_resharding_epoch_ends(&mut self, num_blocks: BlockHeightDelta) {
        let timeout = self.timeout();
        let request_node_index = self.request_node_index;
        self.env.node_runner(request_node_index).run_until(
            |node| {
                let head = node.head();
                let client = node.client();
                let epoch_manager = client.epoch_manager.as_ref();
                if !epoch_manager.will_shard_layout_change(&head.prev_block_hash).unwrap() {
                    return false;
                }
                let epoch_length = client.config.epoch_length;
                let epoch_start =
                    epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
                head.height + num_blocks >= epoch_start + epoch_length
            },
            timeout,
        );
        let node = self.request_node();
        assert!(
            !next_block_has_new_shard_layout(node.client().epoch_manager.as_ref(), &node.head()),
            "the epoch ended before the test could send its transactions",
        );
    }

    /// The height `num_blocks` before the end of the epoch whose next shard layout differs, which
    /// is where `run_until_blocks_before_resharding_epoch_ends` stops when no height is skipped.
    fn height_blocks_before_resharding_epoch_ends(
        &self,
        num_blocks: BlockHeightDelta,
    ) -> BlockHeight {
        let node = self.request_node();
        let head = node.head();
        let client = node.client();
        let epoch_start =
            client.epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
        epoch_start + client.config.epoch_length - num_blocks
    }

    /// Submits a transaction that deploys the test contract on `contract_id`, and returns its hash.
    fn submit_deploy_test_contract(&self, contract_id: &AccountId) -> CryptoHash {
        self.submit_deploy_contract(
            contract_id,
            near_test_contracts::backwards_compatible_rs_contract(),
        )
    }

    /// Deploys the test contract built for the latest protocol, which has the host functions the
    /// backwards compatible build misses.
    fn submit_deploy_latest_protocol_test_contract(&self, contract_id: &AccountId) -> CryptoHash {
        self.submit_deploy_contract(contract_id, near_test_contracts::rs_contract())
    }

    fn submit_deploy_contract(&self, contract_id: &AccountId, code: &[u8]) -> CryptoHash {
        let node = self.request_node();
        let tx = node.tx_deploy_contract(contract_id, code.into());
        node.submit_tx(tx)
    }

    fn submit_deploy_global_contract(
        &self,
        deployer_id: &AccountId,
        deploy_mode: GlobalContractDeployMode,
    ) -> CryptoHash {
        let node = self.request_node();
        let code = near_test_contracts::backwards_compatible_rs_contract().into();
        let tx = node.tx_deploy_global_contract(deployer_id, code, deploy_mode);
        node.submit_tx(tx)
    }

    fn submit_use_global_contract(
        &self,
        user_id: &AccountId,
        identifier: GlobalContractIdentifier,
    ) -> CryptoHash {
        let node = self.request_node();
        let tx = node.tx_use_global_contract(user_id, identifier);
        node.submit_tx(tx)
    }

    fn request_node_index(&self) -> usize {
        self.request_node_index
    }

    /// Runs for the time the setup transactions need, then checks that they succeeded.
    fn wait_for_setup_transactions(&mut self, txs: &[CryptoHash]) {
        self.wait_for_setup_transactions_for(txs, SETUP_TRANSACTIONS_WAIT);
    }

    /// Runs for `duration`, then checks that the setup transactions succeeded.
    fn wait_for_setup_transactions_for(&mut self, txs: &[CryptoHash], duration: Duration) {
        self.env.test_loop.run_for(duration);
        check_txs(
            &self.env.test_loop.data,
            &self.env.node_datas,
            &self.request_node_account_id,
            txs,
        );
    }

    /// Time the test has to produce `num_epochs_to_wait` epochs. The extra buffer accounts for the
    /// genesis epoch (which is double-length) and the need for epoch_height to exceed
    /// num_epochs_to_wait.
    fn timeout(&self) -> Duration {
        Duration::seconds(((self.num_epochs_to_wait + 3) * self.epoch_length) as i64)
    }

    /// Runs until no node maps a tracked child shard to the parent and the epoch height passed
    /// `num_epochs_to_wait`, both at the same sample.
    fn run_until_resharding_mapping_removed(&mut self) {
        let progress = self.progress.clone();
        let timeout = self.timeout();
        let request_node_index = self.request_node_index;
        self.env
            .node_runner(request_node_index)
            .run_until(move |_node| progress.borrow().completed, timeout);
    }
}
