use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::utils::loop_action::{LoopAction, LoopActionStatus};
use crate::utils::receipts::{
    ReceiptKind, check_receipts_presence_after_resharding_block,
    check_receipts_presence_at_resharding_block,
};
use crate::utils::resharding::call_promise_yield_with_id;
use crate::utils::resharding::fork_before_resharding_block;
use crate::utils::resharding::{
    TrackedShardSchedule, assert_after_resharding, call_burn_gas_contract, call_promise_yield,
    check_state_cleanup, delayed_receipts_repro_missing_trie_value, execute_money_transfers,
    execute_storage_operations, gas_key_signer_for_account, promise_yield_repro_missing_trie_value,
    send_large_cross_shard_receipts, temporary_account_during_resharding,
};
use crate::utils::sharding::{
    get_shards_will_care_about, get_tracked_shards, print_and_assert_shard_accounts,
};
use crate::utils::transactions::{check_txs, get_smallest_height_head};
use crate::utils::trie_sanity::{TrieSanityCheck, check_state_shard_uid_mapping_after_resharding};
use assert_matches::assert_matches;
#[cfg(feature = "test_features")]
use bytesize::ByteSize;
use itertools::Itertools;
use near_async::test_loop::data::TestLoopData;
use near_async::time::Duration;
#[cfg(feature = "test_features")]
use near_chain::resharding::trie_state_resharder::TrieStateResharder;
#[cfg(feature = "test_features")]
use near_chain::resharding::types::ReshardingTestInterruptPhase;
use near_chain_configs::TrackedShardsConfig;
use near_chain_configs::test_genesis::{TestGenesisBuilder, ValidatorsSpec};
use near_crypto::PublicKey;
use near_o11y::testonly::init_test_logger;
use near_parameters::{RuntimeConfig, RuntimeConfigStore};
use near_primitives::action::{GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::epoch_info::EpochInfo;
use near_primitives::epoch_manager::{
    DynamicReshardingConfig, EpochConfig, EpochConfigStore, ShardLayoutConfig,
};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::{ShardLayout, shard_uids_to_ids};
use near_primitives::types::{
    AccountId, Balance, BlockHeightDelta, Gas, Nonce, ShardId, ShardIndex,
};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolVersion};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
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

/// Account used in resharding tests as a split boundary.
const NEW_BOUNDARY_ACCOUNT: &str = "account6";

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
    /// Custom behavior executed at every iteration of test loop.
    loop_actions: Vec<LoopAction>,
    // When enabling shard shuffling with a short epoch length, sometimes a node might not finish
    // catching up by the end of the epoch, and then misses a chunk. This can be fixed by using a longer
    // epoch length, but it's good to also check what happens with shorter ones.
    all_chunks_expected: bool,
    /// Optionally deploy the test contract
    /// (see nearcore/runtime/near-test-contracts/test-contract-rs/src/lib.rs) on the provided accounts.
    deploy_test_contract: Vec<AccountId>,
    /// When true, `deploy_test_contract` deploys the latest-protocol build of the test contract
    /// (`near_test_contracts::rs_contract()`) instead of the backwards-compatible
    /// build. Required when the test invokes host functions that are only available
    /// in the latest stable protocol version.
    deploy_latest_protocol_test_contract: bool,
    /// Optionally deploy and use test global contracts
    deploy_test_global_contract: Vec<(AccountId, GlobalContractDeployMode)>,
    use_test_global_contract: Vec<(AccountId, GlobalContractIdentifier)>,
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
    /// If not disabled, use testloop action that will delete an account after resharding
    /// and check that the account is accessible through archival node but not through a regular node.
    disable_temporary_account_test: bool,
    temporary_account_id: AccountId,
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
    loop_actions: Vec<LoopAction>,
    all_chunks_expected: bool,
    deploy_test_contract: Vec<AccountId>,
    deploy_latest_protocol_test_contract: bool,
    deploy_test_global_contract: Vec<(AccountId, GlobalContractDeployMode)>,
    use_test_global_contract: Vec<(AccountId, GlobalContractIdentifier)>,
    gas_key_accounts: Vec<(AccountId, PublicKey, Vec<Nonce>)>,
    limit_outgoing_gas: bool,
    delay_flat_state_resharding: BlockHeightDelta,
    short_yield_timeout: bool,
    disable_temporary_account_test: bool,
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

    fn all_chunks_expected(mut self, all_chunks_expected: bool) -> Self {
        self.all_chunks_expected = all_chunks_expected;
        self
    }

    fn deploy_latest_protocol_test_contract(
        mut self,
        deploy_latest_protocol_test_contract: bool,
    ) -> Self {
        self.deploy_latest_protocol_test_contract = deploy_latest_protocol_test_contract;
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

    fn disable_temporary_account_test(mut self, disable_temporary_account_test: bool) -> Self {
        self.disable_temporary_account_test = disable_temporary_account_test;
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
        let temporary_account_id: AccountId =
            format!("{}.{}", new_boundary_account, new_boundary_account).parse().unwrap();
        let mut loop_actions = self.loop_actions;
        let disable_temporary_account_test = self.disable_temporary_account_test;
        if !disable_temporary_account_test {
            let archival_id = archivals.iter().next().cloned();
            loop_actions.push(temporary_account_during_resharding(
                archival_id,
                client_id,
                new_boundary_account.clone(),
                temporary_account_id.clone(),
            ));
        }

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
            loop_actions,
            all_chunks_expected: self.all_chunks_expected,
            deploy_test_contract: self.deploy_test_contract,
            deploy_latest_protocol_test_contract: self.deploy_latest_protocol_test_contract,
            deploy_test_global_contract: self.deploy_test_global_contract,
            use_test_global_contract: self.use_test_global_contract,
            gas_key_accounts: self.gas_key_accounts,
            limit_outgoing_gas: self.limit_outgoing_gas,
            delay_flat_state_resharding: self.delay_flat_state_resharding,
            short_yield_timeout: self.short_yield_timeout,
            disable_temporary_account_test,
            temporary_account_id,
            num_epochs_to_wait,
            second_resharding_boundary_account: self.second_resharding_boundary_account,
        }
    }

    fn add_loop_action(mut self, loop_action: LoopAction) -> Self {
        self.loop_actions.push(loop_action);
        self
    }

    fn deploy_test_contract(mut self, account_id: AccountId) -> Self {
        self.deploy_test_contract.push(account_id);
        self
    }

    fn deploy_test_global_contract(
        mut self,
        account_id: AccountId,
        deploy_mode: GlobalContractDeployMode,
    ) -> Self {
        self.deploy_test_global_contract.push((account_id, deploy_mode));
        self
    }

    fn use_test_global_contract(
        mut self,
        account_id: AccountId,
        identifier: GlobalContractIdentifier,
    ) -> Self {
        self.use_test_global_contract.push((account_id, identifier));
        self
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

/// Returns the two child shard IDs that result from splitting a shard.
/// Child IDs are always deterministic: max_shard_id + 1 and max_shard_id + 2.
fn get_child_shard_ids(base_shard_layout: &ShardLayout) -> (ShardId, ShardId) {
    let max_shard_id = base_shard_layout.shard_ids().max().unwrap();
    (max_shard_id + 1, max_shard_id + 2)
}

/// Creates a `TrackedShardSchedule` from a sequence of shard IDs.
///
/// Converts each shard ID to a single-element vector (as required by `TrackedShardSchedule`),
/// extends the schedule by repeating the last entry `num_epochs_to_wait` times, and inserts
/// extra pre-resharding entries for dynamic resharding (where the new shard layout activates
/// 2 epochs later than static resharding).
fn make_tracked_shard_schedule(
    shard_sequence: Vec<ShardId>,
    num_epochs_to_wait: u64,
    client_index: usize,
) -> TrackedShardSchedule {
    let mut schedule = shard_sequence_to_schedule(shard_sequence, num_epochs_to_wait);
    if schedule.len() > 2 {
        let pre_resharding_entry = schedule[1].clone();
        schedule.insert(2, pre_resharding_entry.clone());
        schedule.insert(2, pre_resharding_entry);
    }
    TrackedShardSchedule { client_index, schedule }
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

fn setup_global_contracts(
    env: &mut TestLoopEnv,
    client_account_id: &AccountId,
    deploy_test_global_contract: &[(AccountId, GlobalContractDeployMode)],
    use_test_global_contract: &[(AccountId, GlobalContractIdentifier)],
    test_setup_transactions: &mut Vec<CryptoHash>,
) {
    // Deploy global contracts
    let node = env.node_for_account(client_account_id);
    for (deployer_id, deploy_mode) in deploy_test_global_contract {
        let code = near_test_contracts::backwards_compatible_rs_contract().into();
        let tx = node.tx_deploy_global_contract(deployer_id, code, deploy_mode.clone());
        test_setup_transactions.push(node.submit_tx(tx));
    }

    // Make sure the global contract is deployed before the usage transactions.
    env.test_loop.run_for(Duration::seconds(5));
    check_txs(&env.test_loop.data, &env.node_datas, client_account_id, &test_setup_transactions);

    *test_setup_transactions = vec![];

    // Use global contracts
    let node = env.node_for_account(client_account_id);
    for (user_id, identifier) in use_test_global_contract {
        let tx = node.tx_use_global_contract(user_id, identifier.clone());
        test_setup_transactions.push(node.submit_tx(tx));
    }
}

/// Base setup to check sanity of Resharding V3.
fn test_resharding_v3_base(params: TestReshardingParameters) {
    init_test_logger();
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
    let mut new_boundary_account = params.new_boundary_account;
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
        .clients(params.clients)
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

    let mut test_setup_transactions = vec![];
    if !params.deploy_test_global_contract.is_empty() {
        setup_global_contracts(
            &mut env,
            &client_account_id,
            &params.deploy_test_global_contract,
            &params.use_test_global_contract,
            &mut test_setup_transactions,
        );
    }
    for contract_id in &params.deploy_test_contract {
        let node = env.node_for_account(&client_account_id);
        let code = if params.deploy_latest_protocol_test_contract {
            near_test_contracts::rs_contract().into()
        } else {
            near_test_contracts::backwards_compatible_rs_contract().into()
        };
        let tx = node.tx_deploy_contract(contract_id, code);
        test_setup_transactions.push(node.submit_tx(tx));
    }
    if !params.disable_temporary_account_test {
        let create_account_tx = create_account(
            &mut env,
            &client_account_id,
            &new_boundary_account,
            &params.temporary_account_id,
            Balance::from_near(10),
        );
        test_setup_transactions.push(create_account_tx);
    }
    // Wait for the test setup transactions to settle and ensure they all succeeded.
    env.test_loop.run_for(Duration::milliseconds(2300));
    check_txs(&env.test_loop.data, &env.node_datas, &client_account_id, &test_setup_transactions);

    let client_handles =
        env.node_datas.iter().map(|data| data.client_sender.actor_handle()).collect_vec();

    {
        if params.delay_flat_state_resharding > 0 {
            for node_data in &env.node_datas {
                let handle = node_data.resharding_sender.actor_handle();
                let resharding_actor = env.test_loop.data.get_mut(&handle);
                resharding_actor.adv_task_delay_by_blocks = params.delay_flat_state_resharding;
            }
        }
    }

    let clients = (0..env.node_datas.len()).map(|idx| env.node(idx).client()).collect_vec();
    let mut trie_sanity_check =
        TrieSanityCheck::new(&clients, params.load_memtries_for_tracked_shards);

    let num_epochs_to_wait = params.num_epochs_to_wait;
    let latest_block_height = Cell::new(0u64);
    let epoch_height_after_first_resharding = Cell::new(None);
    let resharding_block_hash = Cell::new(None);
    let epoch_height_after_resharding = Cell::new(None);
    let success_condition = |test_loop_data: &mut TestLoopData| -> bool {
        params.loop_actions.iter().for_each(|action| {
            action.call(&env.node_datas, test_loop_data, client_account_id.clone())
        });
        let clients =
            client_handles.iter().map(|handle| &test_loop_data.get(handle).client).collect_vec();

        // Skip if we already checked the latest height
        let tip = get_smallest_height_head(&clients);
        if latest_block_height.get() == tip.height {
            return false;
        }

        let client = clients[client_index];
        let block_header = client.chain.get_block_header(&tip.last_block_hash).unwrap();
        let shard_layout = client.epoch_manager.get_shard_layout(&tip.epoch_id).unwrap();
        let current_num_shards = shard_layout.num_shards();

        if latest_block_height.get() == 0 {
            println!("State before resharding:");
            print_and_assert_shard_accounts(&clients, &tip);
            assert_eq!(current_num_shards, initial_num_shards);
        }
        latest_block_height.set(tip.height);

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
        for (client_index, client) in clients.iter().enumerate() {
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

        // Check that all chunks are included.
        if params.all_chunks_expected && params.chunk_ranges_to_drop.is_empty() {
            assert!(
                block_header.chunk_mask().iter().all(|chunk_bit| *chunk_bit),
                "missing chunks at block #{} epoch_height={} shards={:?} mask={:?} \
                 initial_num_shards={} current_num_shards={}",
                tip.height,
                client
                    .epoch_manager
                    .get_epoch_height_from_prev_block(&tip.prev_block_hash)
                    .unwrap_or(0),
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

        trie_sanity_check.assert_state_sanity(&clients, expected_num_shards);

        let epoch_height =
            client.epoch_manager.get_epoch_height_from_prev_block(&tip.prev_block_hash).unwrap();

        if epoch_height_after_first_resharding.get().is_none()
            && current_num_shards != initial_num_shards
        {
            epoch_height_after_first_resharding.set(Some(epoch_height));
        }

        // Return false if we have not resharded yet.
        if epoch_height_after_resharding.get().is_none() {
            // Resharding should activate within the first few epochs. Static resharding
            // activates at epoch ~2, dynamic at ~4 due to the proposal-to-activation delay.
            assert!(epoch_height < 5 + DYNAMIC_RESHARDING_EXTRA_EPOCHS);
            if current_num_shards != expected_num_shards {
                return false;
            }
            // Just resharded.
            resharding_block_hash.set(Some(tip.prev_block_hash));
            epoch_height_after_resharding.set(Some(epoch_height));
            // Assert that we will have a chance for gc to kick in before the test is over.
            assert!(epoch_height + GC_NUM_EPOCHS_TO_KEEP < num_epochs_to_wait);
            println!("State after resharding:");
            print_and_assert_shard_accounts(&clients, &tip);

            // Verify chunk-producer stickiness across resharding: unchanged shards
            // keep at least one of their previous validators by ShardId, and split
            // children inherit at least one of the parent's validators. The shuffle
            // flag intentionally overrides stickiness, so this only fires when
            // shuffling is off (which is the default for these tests).
            if !params.shuffle_shard_assignment_for_chunk_producers {
                let post_epoch_id =
                    client.epoch_manager.get_epoch_id(&tip.last_block_hash).unwrap();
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
            if params.second_resharding_boundary_account.is_some() {
                // With dynamic resharding, each split has a 2-epoch proposal-to-activation
                // delay and only one shard is split per epoch, so the gap is 2 epochs.
                assert_eq!(epoch_height, epoch_height_after_first_resharding.get().unwrap() + 2);
            }
        }

        let mut all_mappings_removed = true;
        for (_i, client) in clients.iter().enumerate() {
            let num_mapped_children = check_state_shard_uid_mapping_after_resharding(
                client,
                &resharding_block_hash.get().unwrap(),
                parent_shard_uid,
            );

            if num_mapped_children > 0 {
                all_mappings_removed = false;
            }
        }
        if !all_mappings_removed {
            return false;
        }

        // Return false if garbage collection window has not passed yet since resharding.
        if epoch_height <= num_epochs_to_wait {
            return false;
        }
        for loop_action in &params.loop_actions {
            let status = loop_action.get_status();
            assert_matches!(status, LoopActionStatus::Succeeded);
        }
        return true;
    };

    env.test_loop.run_until(
        success_condition,
        // Give enough time to produce `num_epochs_to_wait` epochs.
        // Extra buffer accounts for the genesis epoch (which is double-length) and the
        // need for epoch_height to exceed num_epochs_to_wait.
        Duration::seconds(((num_epochs_to_wait + 3) * params.epoch_length) as i64),
    );
    let client = env.node(client_index).client();
    trie_sanity_check.check_epochs(client);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3() {
    test_resharding_v3_base(TestReshardingParametersBuilder::default().build());
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_two_independent_splits() {
    let second_resharding_boundary_account = "account2".parse().unwrap();
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .second_resharding_boundary_account(Some(second_resharding_boundary_account))
            // TODO(resharding) Adjust temporary account test to work with two reshardings.
            .disable_temporary_account_test(true)
            .epoch_length(TWO_RESHARDINGS_EPOCH_LENGTH)
            .build(),
    );
}

// Takes a sequence of shard ids to track in consecutive epochs,
// repeats the last element `repeat_last_elem_count` times,
// and maps each element: |id| -> vec![id], to the format required by `TrackedShardSchedule`.
fn shard_sequence_to_schedule(
    mut shard_sequence: Vec<ShardId>,
    repeat_last_elem_count: u64,
) -> Vec<Vec<ShardId>> {
    shard_sequence.extend(
        std::iter::repeat(*shard_sequence.last().unwrap()).take(repeat_last_elem_count as usize),
    );
    shard_sequence.iter().map(|shard_id| vec![*shard_id]).collect()
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_two_splits_one_after_another_at_single_node() {
    let first_resharding_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let second_resharding_boundary_account: AccountId = "account2".parse().unwrap();

    let base_shard_layout = get_base_shard_layout();
    let first_resharding_parent_shard_id =
        base_shard_layout.account_id_to_shard_id(&first_resharding_boundary_account);
    let second_resharding_parent_shard_id =
        base_shard_layout.account_id_to_shard_id(&second_resharding_boundary_account);

    // Child shard IDs are deterministic: first split produces max+1, max+2;
    // second split produces max+3, max+4.
    let max_shard_id = base_shard_layout.shard_ids().max().unwrap();
    let first_resharding_child_shard_id = max_shard_id + 1;
    let second_resharding_child_shard_id = max_shard_id + 3;

    // The two-splits schedule has more base entries than single-split tests, so use the increased
    // epoch count to ensure the schedule stabilizes before the builder's GC suffix validation.
    let num_epochs_to_wait = INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT;

    // Build tracked shard schedule aligned with resharding timeline.
    // With dynamic resharding, splits are delayed by ~2 extra epochs each due to the
    // two-epoch-delay mechanism, requiring extra schedule entries.
    let parent = vec![first_resharding_parent_shard_id];
    let child_and_next_parent =
        vec![first_resharding_child_shard_id, second_resharding_parent_shard_id];
    let final_child = vec![second_resharding_child_shard_id];
    // Epochs 0-3: original layout, track parent shard.
    // Epoch 4: first split takes effect, track child + second parent.
    // Epoch 5: between splits, same layout.
    // Epoch 6+: second split takes effect, track second child.
    let mut tracked_shard_schedule = vec![
        parent.clone(),
        parent.clone(),
        parent.clone(),
        parent,
        child_and_next_parent.clone(),
        child_and_next_parent,
        final_child.clone(),
    ];
    tracked_shard_schedule.extend(std::iter::repeat(final_child).take(num_epochs_to_wait as usize));
    let num_clients = 8;
    let tracked_shard_schedule = TrackedShardSchedule {
        client_index: (num_clients - 1) as usize,
        schedule: tracked_shard_schedule,
    };
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .num_epochs_to_wait(num_epochs_to_wait)
            // Make the test more challenging by enabling shard shuffling.
            .shuffle_shard_assignment_for_chunk_producers(true)
            .second_resharding_boundary_account(Some(second_resharding_boundary_account))
            .tracked_shard_schedule(Some(tracked_shard_schedule))
            .epoch_length(TWO_RESHARDINGS_EPOCH_LENGTH)
            // TODO(resharding) Adjust temporary account test to work with two reshardings.
            .disable_temporary_account_test(true)
            .build(),
    );
}

// Track parent shard before resharding, child shard after resharding, and then an unrelated shard forever.
// Eventually, the State column should only contain entries belonging to the last tracked shard.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_state_cleanup() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, child_shard_id, unrelated_shard_id];
    let num_clients = 8;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .num_epochs_to_wait(num_epochs_to_wait)
            .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
            .add_loop_action(check_state_cleanup(tracked_shard_schedule, num_epochs_to_wait))
            .build(),
    );
}

// Track parent shard before resharding, but do not track any child shard after resharding.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_do_not_track_children_after_resharding() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, unrelated_shard_id, unrelated_shard_id];
    let num_clients = 8;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .num_epochs_to_wait(num_epochs_to_wait)
            .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
            .add_loop_action(check_state_cleanup(tracked_shard_schedule, num_epochs_to_wait))
            .build(),
    );
}

// Track parent shard before resharding, and a child shard after resharding.
// Then do not track the child for 5 epochs and start tracking it again.
// We expect all parent state and mapping have been removed,
// then child shard was state synced without mapping.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_stop_track_child_for_5_epochs() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    let tracked_shard_sequence = vec![
        parent_shard_id,
        parent_shard_id,
        child_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        unrelated_shard_id,
        child_shard_id,
    ];
    let num_clients = 8;
    let num_epochs_to_wait = TRACKED_SHARD_SCHEDULE_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
            .add_loop_action(check_state_cleanup(tracked_shard_schedule, num_epochs_to_wait))
            .num_epochs_to_wait(num_epochs_to_wait)
            .build(),
    );
}

// Track parent shard before resharding, and track the first child after resharding.
// Then track unrelated shard for 2 epochs, track the second child for one epoch,
// track unrelated shard for 2 epochs, and track the original (first) child again.
// We expect the mapping to parent to be preserved, because there were not enough
// epochs where we did not track any child for mapping to be removed.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_stop_track_child_for_5_epochs_with_sibling_in_between() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (left_child_id, right_child_id) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    let tracked_shard_sequence = vec![
        parent_shard_id,
        parent_shard_id,
        left_child_id,
        unrelated_shard_id,
        unrelated_shard_id,
        right_child_id,
        unrelated_shard_id,
        unrelated_shard_id,
        left_child_id,
    ];
    let num_clients = 8;
    let num_epochs_to_wait = TRACKED_SHARD_SCHEDULE_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
            .add_loop_action(check_state_cleanup(tracked_shard_schedule, num_epochs_to_wait))
            .num_epochs_to_wait(num_epochs_to_wait)
            .build(),
    );
}

// Sets up an extra node that doesn't track the parent, doesn't track the child in the first post-resharding
// epoch, and then tracks a child in the epoch after that. This checks that state sync works in that case.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_sync_child() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    let tracked_shard_sequence =
        vec![unrelated_shard_id, unrelated_shard_id, unrelated_shard_id, child_shard_id];
    let num_clients = 8;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .num_epochs_to_wait(num_epochs_to_wait)
            .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
            .add_loop_action(check_state_cleanup(tracked_shard_schedule, num_epochs_to_wait))
            .build(),
    );
}

// Track parent shard before resharding, but do not track any child shard after resharding.
// This test verifies that resharding is completely skipped when no children are tracked.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_skip_when_no_children_tracked() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    // Track parent before resharding, then immediately switch to unrelated shard (no children tracked).
    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, unrelated_shard_id, unrelated_shard_id];
    let num_clients = 8;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );

    let parent_shard_uid = base_shard_layout.account_id_to_shard_uid(&split_boundary_account);

    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(num_clients)
            .num_epochs_to_wait(num_epochs_to_wait)
            .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
            .add_loop_action(
                crate::utils::resharding::check_resharding_skipped_when_no_children_tracked(
                    parent_shard_uid,
                    tracked_shard_schedule,
                ),
            )
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_track_all_shards() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .track_all_shards(true)
            .all_chunks_expected(true)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_drop_chunks_before() {
    let chunk_ranges_to_drop = HashMap::from([(1, -2..0)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_drop_chunks_after() {
    let chunk_ranges_to_drop = HashMap::from([(2, 0..2)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_drop_chunks_before_and_after() {
    let chunk_ranges_to_drop = HashMap::from([(0, -2..2)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_drop_chunks_all() {
    let chunk_ranges_to_drop = HashMap::from([(0, -1..2), (1, -3..0), (2, 0..3), (3, 0..1)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_resharding_block_in_fork() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(1)
            .num_producers(1)
            .num_validators(0)
            .num_rpcs(0)
            .num_archivals(0)
            .add_loop_action(fork_before_resharding_block(false, 3))
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
// Scenario:
// Two double signed blocks B(height=15) and B'(height=15) processed in the order B -> B'.
// In this scenario the chain discards the resharding at B' and performs resharding at B.
fn slow_test_resharding_v3_double_sign_resharding_block_first_fork() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(1)
            .num_producers(1)
            .num_validators(0)
            .num_rpcs(0)
            .num_archivals(0)
            .add_loop_action(fork_before_resharding_block(true, 1))
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
// Scenario:
// Two double signed blocks B(height=15) and B'(height=15) and a third block C(height=19)
// processed in the order B -> B' -> C.
// In this scenario the chain discards the reshardings at B and B' and performs resharding at C.
fn slow_test_resharding_v3_double_sign_resharding_block_last_fork() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(1)
            .num_producers(1)
            .num_validators(0)
            .num_rpcs(0)
            .num_archivals(0)
            .add_loop_action(fork_before_resharding_block(true, 3))
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_shard_shuffling() {
    let params = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_epochs_to_wait(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .build();
    test_resharding_v3_base(params);
}

/// This tests an edge case where we track the parent in the pre-resharding epoch, then we
/// track an unrelated shard in the first epoch after resharding, then we track a child of the resharding
/// in the next epoch after that. In that case we don't want to state sync because we can just perform
/// the resharding and continue applying chunks for the child in the first epoch post-resharding.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_shard_shuffling_untrack_then_track() {
    let account_in_stable_shard: AccountId = "account0".parse().unwrap();
    let split_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&split_boundary_account);
    let (child_shard_id, _) = get_child_shard_ids(&base_shard_layout);
    let unrelated_shard_id = base_shard_layout.account_id_to_shard_id(&account_in_stable_shard);

    let tracked_shard_sequence =
        vec![parent_shard_id, parent_shard_id, unrelated_shard_id, child_shard_id];
    let num_clients = 8;
    let num_epochs_to_wait = INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let tracked_shard_schedule = make_tracked_shard_schedule(
        tracked_shard_sequence,
        num_epochs_to_wait,
        (num_clients - 1) as usize,
    );
    let params = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_epochs_to_wait(num_epochs_to_wait)
        .num_clients(num_clients)
        .tracked_shard_schedule(Some(tracked_shard_schedule.clone()))
        .add_loop_action(check_state_cleanup(tracked_shard_schedule, num_epochs_to_wait))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_shard_shuffling_intense() {
    let chunk_ranges_to_drop = HashMap::from([(0, -1..2), (1, -3..0), (2, -3..3), (3, 0..1)]);
    let params = TestReshardingParametersBuilder::default()
        .num_accounts(8)
        .epoch_length(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .shuffle_shard_assignment_for_chunk_producers(true)
        .chunk_ranges_to_drop(chunk_ranges_to_drop)
        .add_loop_action(execute_money_transfers(
            TestReshardingParametersBuilder::compute_initial_accounts(8),
        ))
        .build();
    test_resharding_v3_base(params);
}

/// Executes storage operations at every block height.
/// In particular, checks that storage gas costs are computed correctly during
/// resharding. Caught a bug with invalid storage costs computed during flat
/// storage resharding.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_storage_operations() {
    let sender_account: AccountId = "account1".parse().unwrap();
    let account_in_parent: AccountId = "account4".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_parent.clone())
        .add_loop_action(execute_storage_operations(sender_account, account_in_parent))
        .all_chunks_expected(true)
        .delay_flat_state_resharding(2)
        .epoch_length(13)
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_gas_key() {
    let left_account: AccountId = "account4".parse().unwrap();
    let right_account: AccountId = "account7".parse().unwrap();
    let left_nonces: Vec<Nonce> = vec![1, 2];
    let right_nonces: Vec<Nonce> = vec![3, 4];
    let num_blocks_after_resharding_to_check = 3;

    let params = TestReshardingParametersBuilder::default()
        .gas_key_account(&left_account, &left_nonces)
        .gas_key_account(&right_account, &right_nonces)
        .add_loop_action(assert_after_resharding(
            num_blocks_after_resharding_to_check,
            move |node| {
                let base_layout = get_base_shard_layout();
                let new_layout =
                    node.client().epoch_manager.get_shard_layout(&node.head().epoch_id).unwrap();
                assert_eq!(
                    base_layout.account_id_to_shard_id(&left_account),
                    base_layout.account_id_to_shard_id(&right_account),
                    "left/right accounts must share the pre-split parent shard",
                );
                assert_ne!(
                    new_layout.account_id_to_shard_id(&left_account),
                    new_layout.account_id_to_shard_id(&right_account),
                    "left/right accounts must land on different child shards after the split",
                );

                for (account, expected) in
                    [(&left_account, &left_nonces), (&right_account, &right_nonces)]
                {
                    let gas_key = gas_key_signer_for_account(account);
                    let nonces = node
                        .view_gas_key_nonces_query(account, &gas_key.public_key())
                        .unwrap_or_else(|err| {
                            panic!("gas-key row missing after resharding for {account}: {err:?}")
                        });
                    assert_eq!(
                        &nonces, expected,
                        "gas-key nonces for {account} changed across resharding",
                    );
                }
            },
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_delayed_receipts_left_child() {
    let account: AccountId = "account4".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account.clone()],
            vec![account.clone()],
            Gas::from_teragas(275),
            DEFAULT_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account],
            ReceiptKind::Delayed,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_global_contract_by_hash() {
    let code_hash =
        CryptoHash::hash_bytes(&near_test_contracts::backwards_compatible_rs_contract());
    test_resharding_v3_global_contract_base(
        GlobalContractIdentifier::CodeHash(code_hash),
        GlobalContractDeployMode::CodeHash,
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_global_contract_by_account_id() {
    test_resharding_v3_global_contract_base(
        GlobalContractIdentifier::AccountId("account4".parse().unwrap()),
        GlobalContractDeployMode::AccountId,
    );
}

fn test_resharding_v3_global_contract_base(
    identifier: GlobalContractIdentifier,
    deploy_mode: GlobalContractDeployMode,
) {
    let global_contract_deployer: AccountId = "account4".parse().unwrap();
    let caller_accounts = vec![
        "account0".parse().unwrap(),
        "account1".parse().unwrap(),
        "account3".parse().unwrap(),
        "account5".parse().unwrap(),
        "account7".parse().unwrap(),
    ];
    let global_contract_user: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_global_contract(global_contract_deployer, deploy_mode)
        .use_test_global_contract(global_contract_user.clone(), identifier)
        .add_loop_action(call_burn_gas_contract(
            caller_accounts,
            vec![global_contract_user.clone()],
            Gas::from_teragas(275),
            INCREASED_EPOCH_LENGTH,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![global_contract_user],
            ReceiptKind::Delayed,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_delayed_receipts_right_child() {
    let account: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account.clone()],
            vec![account.clone()],
            Gas::from_teragas(275),
            INCREASED_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account],
            ReceiptKind::Delayed,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_split_parent_buffered_receipts() {
    let receiver_account: AccountId = "account0".parse().unwrap();
    let account_in_parent: AccountId = "account4".parse().unwrap();
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(receiver_account.clone())
        .limit_outgoing_gas(true)
        .add_loop_action(call_burn_gas_contract(
            vec![account_in_left_child.clone(), account_in_right_child],
            vec![receiver_account],
            Gas::from_teragas(10),
            INCREASED_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_parent],
            ReceiptKind::Buffered,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child],
            ReceiptKind::Buffered,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_buffered_receipts_towards_splitted_shard() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let account_in_stable_shard: AccountId = "account1".parse().unwrap();

    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .limit_outgoing_gas(true)
        .add_loop_action(call_burn_gas_contract(
            vec![account_in_stable_shard.clone()],
            vec![account_in_left_child, account_in_right_child],
            Gas::from_teragas(10),
            DEFAULT_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_stable_shard.clone()],
            ReceiptKind::Buffered,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_stable_shard],
            ReceiptKind::Buffered,
        ))
        .build();
    test_resharding_v3_base(params);
}

/// This test sends large (3MB) receipts from a stable shard to shard that will be split into two.
/// These large receipts are buffered and at the resharding boundary the stable shard's outgoing
/// buffer contains receipts to the shard that was split. Bandwidth requests to the child where the
/// receipts will be sent must include the receipts stored in outgoing buffer to the parent shard,
/// otherwise there will be no bandwidth grants to send them.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_large_receipts_towards_splitted_shard() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let account_in_stable_shard: AccountId = "account1".parse().unwrap();

    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .deploy_test_contract(account_in_stable_shard.clone())
        .add_loop_action(send_large_cross_shard_receipts(
            vec![account_in_stable_shard.clone()],
            vec![account_in_left_child, account_in_right_child],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_stable_shard.clone()],
            ReceiptKind::Buffered,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_stable_shard],
            ReceiptKind::Buffered,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_outgoing_receipts_towards_splitted_shard() {
    let receiver_account: AccountId = "account4".parse().unwrap();
    let account_1_in_stable_shard: AccountId = "account1".parse().unwrap();
    let account_2_in_stable_shard: AccountId = "account2".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(receiver_account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account_1_in_stable_shard, account_2_in_stable_shard],
            vec![receiver_account],
            Gas::from_teragas(5),
            DEFAULT_EPOCH_LENGTH,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_outgoing_receipts_from_splitted_shard() {
    let receiver_account: AccountId = "account0".parse().unwrap();
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(receiver_account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account_in_left_child, account_in_right_child],
            vec![receiver_account],
            Gas::from_teragas(5),
            INCREASED_EPOCH_LENGTH,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_load_memtrie() {
    let params =
        TestReshardingParametersBuilder::default().load_memtries_for_tracked_shards(false).build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_slower_post_processing_tasks() {
    // When there's a resharding task delay and single-shard tracking, the delay might be pushed out
    // even further because the resharding task might have to wait for the state snapshot to be made
    // before it can proceed, which might mean that flat storage won't be ready for the child shard for a whole epoch.
    // So we extend the epoch length a bit in this case.
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .delay_flat_state_resharding(2)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_shard_shuffling_slower_post_processing_tasks() {
    let params = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_epochs_to_wait(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .delay_flat_state_resharding(2)
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_yield_resume() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .add_loop_action(call_promise_yield(
            true,
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            ReceiptKind::PromiseYield,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child, account_in_right_child],
            ReceiptKind::PromiseYield,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_yield_resume_with_id() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        // yield_create_with_id / yield_resume_with_yield_id are only available in
        // the latest stable protocol, so we need the latest-protocol contract build.
        .deploy_latest_protocol_test_contract(true)
        .add_loop_action(call_promise_yield_with_id(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            ReceiptKind::PromiseYield,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child, account_in_right_child],
            ReceiptKind::PromiseYield,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_yield_timeout() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .short_yield_timeout(true)
        .add_loop_action(call_promise_yield(
            false,
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            ReceiptKind::PromiseYield,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child, account_in_right_child],
            ReceiptKind::PromiseYield,
        ))
        .build();
    test_resharding_v3_base(params);
}

/// Check that adding a new promise yield after resharding in one child doesn't
/// leave the other child's promise yield indices with a dangling trie value.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_promise_yield_indices_gc_correctness() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let shard_layout_after_resharding =
        ShardLayout::derive_shard_layout(&base_shard_layout, NEW_BOUNDARY_ACCOUNT.parse().unwrap());
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .add_loop_action(promise_yield_repro_missing_trie_value(
            account_in_left_child,
            account_in_right_child,
            shard_layout_after_resharding,
            GC_NUM_EPOCHS_TO_KEEP,
            DEFAULT_EPOCH_LENGTH,
        ))
        .build();
    test_resharding_v3_base(params);
}

/// Check that accumulating new delayed receipts after resharding in one child doesn't
/// leave the other child's delayed receipts indices with a dangling trie value.
#[ignore_spice("TODO(spice-test, spice-resharding)")]
#[test]
fn slow_test_resharding_v3_delayed_receipts_gc_correctness() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let shard_layout_after_resharding =
        ShardLayout::derive_shard_layout(&base_shard_layout, NEW_BOUNDARY_ACCOUNT.parse().unwrap());
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .add_loop_action(delayed_receipts_repro_missing_trie_value(
            account_in_left_child,
            account_in_right_child,
            shard_layout_after_resharding,
            GC_NUM_EPOCHS_TO_KEEP,
            DEFAULT_EPOCH_LENGTH,
        ))
        .build();
    test_resharding_v3_base(params);
}

fn create_account(
    env: &TestLoopEnv,
    rpc_id: &AccountId,
    originator: &AccountId,
    new_account_id: &AccountId,
    amount: Balance,
) -> CryptoHash {
    let node = env.node_for_account(rpc_id);
    let tx = node.tx_create_account(originator, new_account_id, amount);
    node.submit_tx(tx)
}

#[cfg(feature = "test_features")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReshardingRestartPhase {
    AtReshardingBlock,
    BeforeSplitBeforeFinality,
    BeforeSplit,
    FlatStorageSplit,
    CatchUp,
    TrieStateSplit,
}

#[cfg(feature = "test_features")]
#[derive(Clone, Copy)]
struct ReshardingRestartOptions {
    phase: ReshardingRestartPhase,
    load_memtries: bool,
    single_child_tracking: bool,
}

#[cfg(feature = "test_features")]
impl ReshardingRestartOptions {
    fn default_for(phase: ReshardingRestartPhase) -> Self {
        Self { phase, load_memtries: true, single_child_tracking: false }
    }
}

#[cfg(feature = "test_features")]
fn run_resharding_restart_test(options: ReshardingRestartOptions) {
    use near_primitives::state::FlatStateValue;
    use near_store::DBCol;
    use near_store::adapter::StoreAdapter;
    use near_store::db::{SCHEDULED_RESHARDING_EVENT_PREFIX, TRIE_STATE_RESHARDING_STATUS_KEY};
    use near_store::flat::{FlatStorageReshardingStatus, FlatStorageStatus};

    init_test_logger();

    let phase = options.phase;
    let builder = TestLoopBuilder::new();
    let epoch_length = INCREASED_EPOCH_LENGTH;
    let num_epochs_to_wait = DEFAULT_TESTLOOP_NUM_EPOCHS_TO_WAIT;
    let accounts = TestReshardingParametersBuilder::compute_initial_accounts(8);
    let producers: Vec<AccountId> = accounts[..4].to_vec();
    let rpc_id = accounts[4].clone();
    let archival_id = accounts[5].clone();
    let clients: Vec<AccountId> =
        if options.single_child_tracking { accounts[..7].to_vec() } else { accounts[..6].to_vec() };
    let target_idx = if options.single_child_tracking { 6 } else { 0 };
    let expected_num_mappings = if options.single_child_tracking { 1 } else { 2 };

    let base_protocol_version = PROTOCOL_VERSION - 1;
    let mut base_epoch_config = EpochConfigStore::for_chain_id("mainnet", None)
        .unwrap()
        .get_config(base_protocol_version)
        .as_ref()
        .clone();
    base_epoch_config.num_block_producer_seats = producers.len() as u64;
    base_epoch_config.num_chunk_producer_seats = producers.len() as u64;
    base_epoch_config.num_chunk_validator_seats = producers.len() as u64;
    // Allow stopping one validator briefly without triggering epoch kickout.
    base_epoch_config.block_producer_kickout_threshold = 0;
    base_epoch_config.chunk_producer_kickout_threshold = 0;
    base_epoch_config.chunk_validator_only_kickout_threshold = 0;

    let base_shard_layout = get_base_shard_layout();
    let base_epoch_config = base_epoch_config.with_shard_layout(base_shard_layout.clone());
    let mut new_boundary_account: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let genesis = TestGenesisBuilder::new()
        .genesis_time_from_clock(&builder.clock())
        .shard_layout(base_shard_layout.clone())
        .protocol_version(base_protocol_version)
        .epoch_length(epoch_length)
        .validators_spec(ValidatorsSpec::desired_roles(
            &producers.iter().map(|a| a.as_str()).collect_vec(),
            &[],
        ))
        .add_user_accounts_simple(&accounts, Balance::from_near(1_000_000))
        .build();

    let (epoch_config_store, expected_num_shards, _) = build_epoch_config_store(
        base_epoch_config,
        &base_shard_layout,
        base_protocol_version,
        &mut new_boundary_account,
        None,
    );
    let parent_shard_uid = base_shard_layout.account_id_to_shard_uid(&new_boundary_account);
    let post_split_layout =
        ShardLayout::derive_shard_layout(&base_shard_layout, new_boundary_account.clone());
    let children_uids =
        post_split_layout.get_children_shards_uids(parent_shard_uid.shard_id()).unwrap();
    let (left_child_uid, right_child_uid) = (children_uids[0], children_uids[1]);

    let mut env = builder
        .config_modifier(move |config, client_index| {
            let mut resharding_config = config.resharding_config.get();
            resharding_config.batch_delay = Duration::milliseconds(1);
            if options.single_child_tracking && client_index == target_idx {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(vec![vec![
                    parent_shard_uid.shard_id(),
                    left_child_uid.shard_id(),
                ]]);
            }
            if client_index == target_idx {
                match phase {
                    ReshardingRestartPhase::AtReshardingBlock
                    | ReshardingRestartPhase::BeforeSplitBeforeFinality
                    | ReshardingRestartPhase::BeforeSplit => {}
                    ReshardingRestartPhase::FlatStorageSplit
                    | ReshardingRestartPhase::TrieStateSplit => {
                        resharding_config.batch_size = ByteSize::b(1);
                    }
                    ReshardingRestartPhase::CatchUp => {
                        resharding_config.catch_up_blocks = 1;
                    }
                }
            }
            config.resharding_config.update(resharding_config);
        })
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(clients)
        .cold_storage_archival_clients(vec![archival_id.clone()])
        .track_all_shards()
        .load_memtries_for_tracked_shards(options.load_memtries)
        .gc_num_epochs_to_keep(GC_NUM_EPOCHS_TO_KEEP)
        .delay_warmup()
        .build()
        .warmup();

    let temporary_account_id: AccountId =
        format!("{}.{}", new_boundary_account, new_boundary_account).parse().unwrap();
    let create_account_tx = create_account(
        &env,
        &rpc_id,
        &new_boundary_account,
        &temporary_account_id,
        Balance::from_near(10),
    );
    env.test_loop.run_for(Duration::milliseconds(2300));
    check_txs(&env.test_loop.data, &env.node_datas, &rpc_id, &[create_account_tx]);

    // Arm the phase-specific delay / batch-interrupt hook on the target node.
    let restart_identifier = env.node_datas[target_idx].identifier.clone();
    {
        let resharding_handle = env.node_datas[target_idx].resharding_sender.actor_handle();
        let resharding_actor = env.test_loop.data.get_mut(&resharding_handle);
        match phase {
            ReshardingRestartPhase::AtReshardingBlock
            | ReshardingRestartPhase::BeforeSplitBeforeFinality => {}
            ReshardingRestartPhase::BeforeSplit => {
                resharding_actor.adv_task_delay_by_blocks = 2;
            }
            ReshardingRestartPhase::FlatStorageSplit => {
                resharding_actor
                    .adv_stop_after_batches(ReshardingTestInterruptPhase::FlatStorageSplit, 1);
            }
            ReshardingRestartPhase::CatchUp => {
                resharding_actor.adv_task_delay_by_blocks = 3;
                resharding_actor
                    .adv_stop_after_batches(ReshardingTestInterruptPhase::FlatStorageCatchUp, 1);
            }
            ReshardingRestartPhase::TrieStateSplit => {
                resharding_actor
                    .adv_stop_after_batches(ReshardingTestInterruptPhase::TrieStateSplit, 1);
            }
        }
    }

    // AtReshardingBlock and BeforeSplitBeforeFinality kill chunk producer node 0 right around
    // the epoch boundary, so verify transactions after restart instead of racing there.
    let skip_temp_account = matches!(
        phase,
        ReshardingRestartPhase::AtReshardingBlock
            | ReshardingRestartPhase::BeforeSplitBeforeFinality
    );
    let temp_account_action = (!skip_temp_account).then(|| {
        temporary_account_during_resharding(
            Some(archival_id),
            rpc_id.clone(),
            new_boundary_account.clone(),
            temporary_account_id.clone(),
        )
    });

    let mut client_handles =
        env.node_datas.iter().map(|data| data.client_sender.actor_handle()).collect_vec();
    let mut trie_sanity_check = {
        let clients =
            client_handles.iter().map(|h| &env.test_loop.data.get(h).client).collect_vec();
        TrieSanityCheck::new(&clients, options.load_memtries)
    };

    let resharding_block_height = Cell::new(None);
    let resharding_block_hash = Cell::new(None);
    let stop_condition = |test_loop_data: &mut TestLoopData| -> bool {
        if let Some(action) = &temp_account_action {
            action.call(&env.node_datas, test_loop_data, rpc_id.clone());
        }
        let clients = client_handles.iter().map(|h| &test_loop_data.get(h).client).collect_vec();
        trie_sanity_check.assert_state_sanity(&clients, expected_num_shards);

        let target_client = &test_loop_data.get(&client_handles[target_idx]).client;
        let head = target_client.chain.head().unwrap();
        let shard_layout = target_client.epoch_manager.get_shard_layout(&head.epoch_id).unwrap();
        if resharding_block_hash.get().is_none() && shard_layout.num_shards() == expected_num_shards
        {
            let block_info =
                target_client.epoch_manager.get_block_info(&head.last_block_hash).unwrap();
            let first_info =
                target_client.epoch_manager.get_block_info(block_info.epoch_first_block()).unwrap();
            let split_hash = *first_info.prev_hash();
            let split_height = target_client.chain.get_block_header(&split_hash).unwrap().height();
            resharding_block_hash.set(Some(split_hash));
            resharding_block_height.set(Some(split_height));
        }

        let store = target_client.chain.chain_store().store();
        let flat_store = store.flat_store();
        let parent_status = flat_store.get_flat_storage_status(parent_shard_uid);
        let left_status = flat_store.get_flat_storage_status(left_child_uid);
        let right_status = flat_store.get_flat_storage_status(right_child_uid);
        let trie_status = TrieStateResharder::test_get_resharding_progress(&store);

        match phase {
            ReshardingRestartPhase::AtReshardingBlock => {
                let matched = shard_layout.num_shards() < expected_num_shards
                    && store.iter(DBCol::StateShardUIdMapping).count() == expected_num_mappings
                    && matches!(parent_status, FlatStorageStatus::Ready(_))
                    && left_status == FlatStorageStatus::Empty
                    && right_status == FlatStorageStatus::Empty
                    && trie_status.is_none();
                if matched {
                    resharding_block_hash.set(Some(head.last_block_hash));
                    resharding_block_height.set(Some(head.height));
                }
                matched
            }
            ReshardingRestartPhase::BeforeSplitBeforeFinality => {
                shard_layout.num_shards() == expected_num_shards
                    && matches!(parent_status, FlatStorageStatus::Ready(_))
                    && left_status == FlatStorageStatus::Empty
                    && right_status == FlatStorageStatus::Empty
                    && trie_status.is_none()
            }
            ReshardingRestartPhase::BeforeSplit => {
                matches!(parent_status, FlatStorageStatus::Ready(_))
                    && left_status
                        == FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                    && right_status
                        == FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                    && trie_status.is_none()
            }
            ReshardingRestartPhase::FlatStorageSplit => {
                matches!(
                    parent_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
                ) && left_status
                    == FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                    && right_status
                        == FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                    && trie_status.is_some()
            }
            ReshardingRestartPhase::CatchUp => {
                let Some(split_h) = resharding_block_height.get() else {
                    return false;
                };
                matches!(
                    parent_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
                ) && matches!(
                    left_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(info))
                        if info.height > split_h
                ) && matches!(
                    right_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(_))
                ) && trie_status.is_some()
            }
            ReshardingRestartPhase::TrieStateSplit => {
                matches!(
                    parent_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
                ) && matches!(left_status, FlatStorageStatus::Ready(_))
                    && matches!(right_status, FlatStorageStatus::Ready(_))
                    && matches!(trie_status, Some((Some(_), _)))
            }
        }
    };

    env.test_loop.run_until(
        stop_condition,
        Duration::seconds(((num_epochs_to_wait + 3) * epoch_length) as i64),
    );

    let dirty_sentinel_key: &[u8] = b"dirty_partial_split_key";
    // Kill node 0 mid-resharding and explicitly verify the interrupted on-disk DB state.
    let killed_node_state = env.kill_node(&restart_identifier);
    {
        let store = &killed_node_state.storage.hot_store;
        let flat_store = store.flat_store();
        let parent_status = flat_store.get_flat_storage_status(parent_shard_uid);
        let left_status = flat_store.get_flat_storage_status(left_child_uid);
        let right_status = flat_store.get_flat_storage_status(right_child_uid);
        let trie_status = TrieStateResharder::test_get_resharding_progress(store);
        match phase {
            ReshardingRestartPhase::AtReshardingBlock
            | ReshardingRestartPhase::BeforeSplitBeforeFinality => {
                assert_matches!(parent_status, FlatStorageStatus::Ready(_));
                assert_eq!(left_status, FlatStorageStatus::Empty);
                assert_eq!(right_status, FlatStorageStatus::Empty);
                assert!(trie_status.is_none());
                assert_eq!(store.iter(DBCol::StateShardUIdMapping).count(), expected_num_mappings);
                assert_eq!(
                    store.iter_prefix(DBCol::Misc, SCHEDULED_RESHARDING_EVENT_PREFIX).count(),
                    1,
                    "scheduled resharding event must be persisted before split starts"
                );
            }
            ReshardingRestartPhase::BeforeSplit => {
                assert_matches!(parent_status, FlatStorageStatus::Ready(_));
                assert_eq!(
                    left_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                );
                assert_eq!(
                    right_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                );
                assert!(trie_status.is_none());
                assert_eq!(
                    store.iter_prefix(DBCol::Misc, SCHEDULED_RESHARDING_EVENT_PREFIX).count(),
                    1,
                    "scheduled resharding event must remain persisted during artificial delay"
                );
            }
            ReshardingRestartPhase::FlatStorageSplit => {
                assert_matches!(
                    parent_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
                );
                assert_eq!(
                    left_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                );
                assert_eq!(
                    right_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CreatingChild)
                );
                assert!(trie_status.is_some());
                // Simulate ungraceful crash leftovers in child flat state to verify cleanup on resume.
                let mut store_update = flat_store.store_update();
                for child in [left_child_uid, right_child_uid] {
                    store_update.set(
                        child,
                        dirty_sentinel_key.to_vec(),
                        Some(FlatStateValue::Inlined(b"stale".to_vec())),
                    );
                }
                store_update.commit();
            }
            ReshardingRestartPhase::CatchUp => {
                assert_matches!(
                    parent_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
                );
                let split_h = resharding_block_height.get().unwrap();
                match left_status {
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(
                        info,
                    )) => {
                        assert!(
                            info.height > split_h,
                            "left child flat head {} must advance past resharding block {}",
                            info.height,
                            split_h
                        );
                    }
                    other => panic!("expected left child CatchingUp, got {other:?}"),
                }
                assert_matches!(
                    right_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::CatchingUp(_))
                );
                assert!(trie_status.is_some());
            }
            ReshardingRestartPhase::TrieStateSplit => {
                assert_matches!(
                    parent_status,
                    FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(_))
                );
                assert_matches!(left_status, FlatStorageStatus::Ready(_));
                assert_matches!(right_status, FlatStorageStatus::Ready(_));
                let (left_next_key, _) =
                    trie_status.expect("TRIE_STATE_RESHARDING_STATUS_KEY must exist");
                assert!(
                    left_next_key.is_some(),
                    "left child must have partial next_key progress before restart"
                );
                assert_eq!(store.iter(DBCol::StateShardUIdMapping).count(), expected_num_mappings);
            }
        }
    }

    // Advance the rest of the network by a couple of blocks before restarting the target node.
    let stable_idx = if target_idx == 0 { 1 } else { 0 };
    env.node_runner(stable_idx).run_for_number_of_blocks(2);

    let restarted_idx =
        env.restart_node(&format!("{restart_identifier}-restart"), killed_node_state);
    client_handles[target_idx] = env.node_datas[restarted_idx].client_sender.actor_handle();

    let mappings_cleared = Cell::new(false);
    let completion_condition = |test_loop_data: &mut TestLoopData| -> bool {
        if let Some(action) = &temp_account_action {
            action.call(&env.node_datas, test_loop_data, rpc_id.clone());
        }
        let clients = client_handles.iter().map(|h| &test_loop_data.get(h).client).collect_vec();
        trie_sanity_check.assert_state_sanity(&clients, expected_num_shards);

        let restarted_client = &test_loop_data.get(&client_handles[target_idx]).client;
        let stable_client = &test_loop_data.get(&client_handles[stable_idx]).client;
        let restarted_head = restarted_client.chain.head().unwrap();
        let stable_head = stable_client.chain.head().unwrap();
        if restarted_head.height < stable_head.height {
            return false;
        }

        let store = restarted_client.chain.chain_store().store();
        let flat_store = store.flat_store();
        if flat_store.get_flat_storage_status(parent_shard_uid) != FlatStorageStatus::Empty {
            return false;
        }
        if !matches!(
            flat_store.get_flat_storage_status(left_child_uid),
            FlatStorageStatus::Ready(_)
        ) || (!options.single_child_tracking
            && !matches!(
                flat_store.get_flat_storage_status(right_child_uid),
                FlatStorageStatus::Ready(_)
            ))
        {
            return false;
        }
        if store.get(DBCol::Misc, TRIE_STATE_RESHARDING_STATUS_KEY).is_some()
            || store.iter_prefix(DBCol::Misc, SCHEDULED_RESHARDING_EVENT_PREFIX).next().is_some()
            || store.iter(DBCol::StateShardUIdMapping).count() > 0
        {
            return false;
        }
        if phase == ReshardingRestartPhase::FlatStorageSplit {
            assert!(flat_store.get(left_child_uid, dirty_sentinel_key).is_none());
            assert!(flat_store.get(right_child_uid, dirty_sentinel_key).is_none());
        }

        let shard_layout =
            restarted_client.epoch_manager.get_shard_layout(&restarted_head.epoch_id).unwrap();
        if shard_layout.num_shards() != expected_num_shards {
            return false;
        }
        if !mappings_cleared.get() {
            assert_eq!(
                check_state_shard_uid_mapping_after_resharding(
                    restarted_client,
                    &resharding_block_hash.get().unwrap(),
                    parent_shard_uid,
                ),
                0
            );
            mappings_cleared.set(true);
        }

        if let Some(action) = &temp_account_action {
            if !matches!(action.get_status(), LoopActionStatus::Succeeded) {
                return false;
            }
        }

        let epoch_height = restarted_client
            .epoch_manager
            .get_epoch_height_from_prev_block(&restarted_head.prev_block_hash)
            .unwrap();
        epoch_height > num_epochs_to_wait
    };

    env.test_loop.run_until(
        completion_condition,
        Duration::seconds(((num_epochs_to_wait + 4) * epoch_length) as i64),
    );

    if let Some(action) = &temp_account_action {
        assert_matches!(action.get_status(), LoopActionStatus::Succeeded);
    } else {
        let post_restart_account_id: AccountId =
            format!("post.{}", temporary_account_id).parse().unwrap();
        let tx = create_account(
            &env,
            &rpc_id,
            &temporary_account_id,
            &post_restart_account_id,
            Balance::from_near(1),
        );
        env.test_loop.run_for(Duration::milliseconds(2300));
        check_txs(&env.test_loop.data, &env.node_datas, &rpc_id, &[tx]);
    }
    let restarted_client = &env.test_loop.data.get(&client_handles[target_idx]).client;
    if options.single_child_tracking {
        let tries = restarted_client.chain.runtime_adapter.get_tries();
        assert!(
            tries.get_memtries(left_child_uid).is_some(),
            "left child memtrie should be loaded"
        );
        assert!(
            tries.get_memtries(right_child_uid).is_none(),
            "untracked right child memtrie should not be loaded"
        );
    }
    trie_sanity_check.check_epochs(restarted_client);
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_at_resharding_block_without_memtries() {
    run_resharding_restart_test(ReshardingRestartOptions {
        phase: ReshardingRestartPhase::AtReshardingBlock,
        load_memtries: false,
        single_child_tracking: false,
    });
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_before_split_before_finality() {
    run_resharding_restart_test(ReshardingRestartOptions::default_for(
        ReshardingRestartPhase::BeforeSplitBeforeFinality,
    ));
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_before_split() {
    run_resharding_restart_test(ReshardingRestartOptions::default_for(
        ReshardingRestartPhase::BeforeSplit,
    ));
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_during_flat_storage_split() {
    run_resharding_restart_test(ReshardingRestartOptions::default_for(
        ReshardingRestartPhase::FlatStorageSplit,
    ));
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_during_catchup() {
    run_resharding_restart_test(ReshardingRestartOptions::default_for(
        ReshardingRestartPhase::CatchUp,
    ));
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_single_child_tracked_during_catchup() {
    run_resharding_restart_test(ReshardingRestartOptions {
        phase: ReshardingRestartPhase::CatchUp,
        load_memtries: true,
        single_child_tracking: true,
    });
}

#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_restart_during_trie_state_split() {
    run_resharding_restart_test(ReshardingRestartOptions::default_for(
        ReshardingRestartPhase::TrieStateSplit,
    ));
}
