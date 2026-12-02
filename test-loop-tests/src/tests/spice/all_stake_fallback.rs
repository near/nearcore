use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::RuleHandle;
use crate::utils::account::{create_account_id, create_validator_ids};
use crate::utils::node::TestLoopNode;
use itertools::Itertools;
use near_async::time::Duration;
use near_chain::spice::all_stake_fallback::{
    SPICE_FALLBACK_CERTIFICATION_DELAY, all_stake_fallback_assignment, is_fallback_only_chunk,
};
use near_chain_configs::Genesis;
use near_chain_configs::test_genesis::{TestEpochConfigBuilder, ValidatorsSpec};
use near_o11y::testonly::init_test_logger;
use near_primitives::block::{Block, BlockHeader};
use near_primitives::block_body::SpiceCoreStatement;
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::gas::Gas;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::{create_test_signer, pre_spice_protocol_version};
use near_primitives::types::{
    AccountId, AccountInfo, Balance, BlockHeight, BlockHeightDelta, NumShards, ProtocolVersion,
    ShardId, SpiceChunkId,
};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::version::ProtocolFeature;
use std::collections::HashSet;

/// Shards in [`FallbackSetup`].
const NUM_SHARDS: NumShards = 6;

/// Genesis, epoch config, and client accounts for the fallback tests: 14 equal-stake validators
/// over `NUM_SHARDS` shards with 2 mandates each, keeping each chunk's designated subset under 1/3
/// of stake.
#[derive(Default)]
struct FallbackSetup {
    epoch_length: Option<BlockHeightDelta>,
    protocol_version: Option<ProtocolVersion>,
    user_accounts: Vec<(AccountId, Balance)>,
}

impl FallbackSetup {
    fn new() -> Self {
        Self::default()
    }

    fn epoch_length(mut self, epoch_length: BlockHeightDelta) -> Self {
        self.epoch_length = Some(epoch_length);
        self
    }

    fn protocol_version(mut self, protocol_version: ProtocolVersion) -> Self {
        self.protocol_version = Some(protocol_version);
        self
    }

    fn user_account(mut self, account_id: AccountId, balance: Balance) -> Self {
        self.user_accounts.push((account_id, balance));
        self
    }

    fn build(self) -> (Vec<AccountId>, Genesis, EpochConfigStore) {
        let num_producers = 4;
        let num_validators = 14;
        let accounts: Vec<AccountId> =
            (0..num_validators).map(|i| format!("validator{i}").parse().unwrap()).collect_vec();
        let all_validators: Vec<AccountInfo> = accounts
            .iter()
            .map(|account_id| AccountInfo {
                public_key: create_test_signer(account_id.as_str()).public_key(),
                account_id: account_id.clone(),
                amount: Balance::from_near(100),
            })
            .collect();
        let validators_spec =
            ValidatorsSpec::raw(all_validators, num_producers, num_producers, num_validators);

        let mut genesis_builder = TestLoopBuilder::new_genesis_builder()
            .shard_layout(ShardLayout::multi_shard(NUM_SHARDS, 0))
            .validators_spec(validators_spec);
        if let Some(epoch_length) = self.epoch_length {
            genesis_builder = genesis_builder.epoch_length(epoch_length);
        }
        if let Some(protocol_version) = self.protocol_version {
            genesis_builder = genesis_builder.protocol_version(protocol_version);
        }
        for (account_id, balance) in self.user_accounts {
            genesis_builder = genesis_builder.add_user_account_simple(account_id, balance);
        }
        let genesis = genesis_builder.build();
        let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
            .target_validator_mandates_per_shard(2)
            .build_store_for_genesis_protocol_version();
        (accounts, genesis, epoch_config_store)
    }
}

/// Asserts every (height, shard) of the genesis epoch has designated validators holding at most 1/3
/// of total stake, so the non-designated remainder alone can certify via the fallback. Genesis
/// epoch is representative.
fn assert_fallback_has_enough_stake(node: &TestLoopNode) {
    let epoch_manager = node.client().epoch_manager.clone();
    let epoch_id = node.head().epoch_id;
    let epoch_length = epoch_manager.get_epoch_config(&epoch_id).unwrap().epoch_length;
    let shard_ids: Vec<_> =
        epoch_manager.get_shard_layout(&epoch_id).unwrap().shard_ids().collect();
    let all_stake = all_stake_fallback_assignment(epoch_manager.as_ref(), &epoch_id).unwrap();
    for height in 1..=epoch_length {
        for &shard_id in &shard_ids {
            let designated_accounts: HashSet<AccountId> = epoch_manager
                .get_chunk_validator_assignments(&epoch_id, shard_id, height)
                .unwrap()
                .ordered_chunk_validators()
                .into_iter()
                .collect();
            assert!(
                !all_stake.is_endorsed_by_more_than_one_third(&designated_accounts),
                "designated stake exceeds 1/3 at height {height} shard {shard_id}",
            );
        }
    }
}

/// Asserts `header`'s block is certified and at least one of its chunks certified via the all-stake
/// fallback: the present designated endorsements alone don't meet the designated 2/3 threshold, so
/// the non-designated remainder must have carried it.
fn assert_certified_via_fallback(node: &TestLoopNode, header: &BlockHeader) {
    let core_reader = &node.client().chain.spice_core_reader;
    assert!(core_reader.all_execution_results_exist(header).unwrap(), "block is not certified");
    assert!(
        chunks_certified_via_fallback(node, header) > 0,
        "every chunk met the designated threshold; none certified via the fallback",
    );
}

/// How many of the chunks of `header`'s block lack enough designated endorsements to have
/// certified without the fallback.
fn chunks_certified_via_fallback(node: &TestLoopNode, header: &BlockHeader) -> usize {
    let client = node.client();
    let core_reader = &client.chain.spice_core_reader;
    let epoch_manager = client.epoch_manager.as_ref();
    let epoch_id = header.epoch_id();
    let mut fallback_certified_chunks = 0;
    for shard_id in epoch_manager.get_shard_layout(epoch_id).unwrap().shard_ids() {
        let designated = epoch_manager
            .get_chunk_validator_assignments(epoch_id, shard_id, header.height())
            .unwrap();
        let designated_present: HashSet<AccountId> = designated
            .assignments()
            .iter()
            .map(|(account_id, _)| account_id)
            .filter(|account_id| {
                core_reader.get_endorsement(header.hash(), shard_id, account_id).is_some()
            })
            .cloned()
            .collect();
        if !designated.is_endorsed(&designated_present) {
            fallback_certified_chunks += 1;
        }
    }
    fallback_certified_chunks
}

/// How many chunks `block` carries the execution result of with no endorsement for them, so that
/// only endorsements already on chain certified them. Fallback-only chunks don't count: they
/// certify on all stake from the start.
fn chunks_certified_on_chain_endorsements_alone(node: &TestLoopNode, block: &Block) -> usize {
    let client = node.client();
    let statements = block.spice_core_statements();
    let endorsed_chunks: HashSet<&SpiceChunkId> = statements
        .iter()
        .filter(|statement| matches!(statement, SpiceCoreStatement::Endorsement(_)))
        .map(|statement| statement.chunk_id())
        .collect();
    statements
        .iter()
        .filter_map(|statement| match statement {
            SpiceCoreStatement::ChunkExecutionResult { chunk_id, .. } => Some(chunk_id),
            SpiceCoreStatement::Endorsement(_) => None,
        })
        .filter(|chunk_id| !endorsed_chunks.contains(chunk_id))
        .filter(|chunk_id| {
            let chunk_block =
                client.chain.chain_store().get_block_header(&chunk_id.block_hash).unwrap();
            !is_fallback_only_chunk(client.epoch_manager.as_ref(), &chunk_block, chunk_id.shard_id)
                .unwrap()
        })
        .count()
}

/// Runs until the certified frontier moves four blocks past where it is, asserts the new
/// frontier certified via the fallback, then removes `drop`, the designated endorsement drop, and
/// runs until a block certifies on designated endorsements alone again.
fn certify_via_fallback_then_recover(env: &mut TestLoopEnv, drop: RuleHandle) {
    run_until_certification_advances_by(env, 4);
    let frontier = env.node(0).last_certified_block_header();
    assert_certified_via_fallback(&env.node(0), frontier.as_ref());
    assert!(drop.matched() > 0, "no designated endorsement was dropped");

    drop.remove();
    let removed_at = env.node(0).head().height;
    env.node_runner(0).run_until(
        |node| {
            let header = node.last_certified_block_header();
            header.height() > removed_at && chunks_certified_via_fallback(node, &header) == 0
        },
        Duration::seconds(60),
    );
}

/// Runs `env` until node 0's certified height advances by `heights`, which under a total outage
/// of designated endorsements takes a fallback window per height.
fn run_until_certification_advances_by(env: &mut TestLoopEnv, heights: BlockHeight) {
    let target = env.node(0).last_certified_block_header().height() + heights;
    env.node_runner(0).run_until(
        |node| node.last_certified_block_header().height() >= target,
        Duration::seconds(300),
    );
}

/// The producers push the witness to the whole fallback set when the fallback opens, one block
/// before anyone may pull it, so a network that loses nothing asks for no data.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_without_designated_endorsements() {
    init_test_logger();

    let (accounts, genesis, epoch_config_store) = FallbackSetup::new().build();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .build();
    let drop = env.add_drop_condition(DropCondition::DesignatedSpiceEndorsements);
    let (_faults, observed) = env.install_spice_partial_data_faults();
    assert_fallback_has_enough_stake(&env.node(0));

    // The certified frontier must advance via the all-stake fallback though every designated
    // endorsement is dropped.
    certify_via_fallback_then_recover(&mut env, drop);
    assert!(observed.lock().data_requests.is_empty(), "a network losing nothing requested data");
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_without_witness_requests() {
    init_test_logger();

    let (accounts, genesis, epoch_config_store) = FallbackSetup::new().build();
    // Every request for partial data is dropped, so a non-designated validator can endorse only if
    // the producers pushed the witness to it when the fallback opened.
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .build()
        .drop(DropCondition::SpiceDataRequests);
    let drop = env.add_drop_condition(DropCondition::DesignatedSpiceEndorsements);
    assert_fallback_has_enough_stake(&env.node(0));

    certify_via_fallback_then_recover(&mut env, drop);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_without_accesses_messages() {
    init_test_logger();

    let (accounts, genesis, epoch_config_store) = FallbackSetup::new().build();
    // The non-designated validators get the witness through the fallback push but never the
    // producers' contract accesses, so they can only endorse from what the witness itself lists.
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts.clone())
        .build();
    let drop = env.add_drop_condition(DropCondition::DesignatedSpiceEndorsements);
    let (faults, observed) = env.install_spice_partial_data_faults();
    faults.lock().drop_contract_accesses_from.extend(accounts);
    assert_fallback_has_enough_stake(&env.node(0));

    certify_via_fallback_then_recover(&mut env, drop);
    assert!(observed.lock().dropped_contract_accesses > 0, "no accesses message was dropped");
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_across_epoch_boundary() {
    init_test_logger();

    let epoch_length = 25;
    let (accounts, genesis, epoch_config_store) =
        FallbackSetup::new().epoch_length(epoch_length).build();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .build();
    assert_fallback_has_enough_stake(&env.node(0));

    // Run normally up to just before the epoch boundary, then drop designated endorsements: the
    // all-stake fallback alone must carry certification across into the next epoch.
    env.node_runner(0).run_until_head_height(epoch_length - 3);
    let initial_epoch = env.node(0).head().epoch_id;
    env.add_drop_condition(DropCondition::DesignatedSpiceEndorsements);

    // The certified frontier must reach the second epoch (height past the boundary, with a different
    // epoch id), proving the fallback certified the boundary chunks under the new assignments.
    env.node_runner(0).run_until(
        |node| {
            let header = node.last_certified_block_header();
            let epoch_id = node.client().epoch_manager.get_epoch_id(header.hash()).unwrap();
            header.height() > epoch_length && epoch_id != initial_epoch
        },
        Duration::seconds(300),
    );
    let frontier = env.node(0).last_certified_block_header();
    assert_certified_via_fallback(&env.node(0), frontier.as_ref());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_when_validators_track_all_shards() {
    init_test_logger();

    let (accounts, genesis, epoch_config_store) = FallbackSetup::new().build();

    // Every validator tracks every shard, so non-designated validators self-execute instead of
    // pulling witnesses; their stake must still certify the chunks via the fallback.
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .track_all_shards()
        .build();
    let drop = env.add_drop_condition(DropCondition::DesignatedSpiceEndorsements);
    assert_fallback_has_enough_stake(&env.node(0));

    certify_via_fallback_then_recover(&mut env, drop);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_chunk_accessing_contract_code() {
    init_test_logger();

    let contract_user = create_account_id("contract-user");
    // epoch_length 100 keeps the call chunk (~height 9) within the genesis epoch the precondition checks.
    let (accounts, genesis, epoch_config_store) = FallbackSetup::new()
        .epoch_length(100)
        .user_account(contract_user.clone(), Balance::from_near(100))
        .build();

    // The no-op compiled contract cache forces validators to fetch contract code via a
    // SpiceContractCodeRequest; otherwise the fallback code-request gate is never exercised.
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .enable_rpc()
        .disable_compiled_contract_cache()
        .build();
    assert_fallback_has_enough_stake(&env.rpc_node());

    // Wait for the deploy to be included before submitting the call, so the call runs against an
    // already-settled contract (`record_contract_call` skips newly-deployed code). The deploy
    // needs no fallback, so designated endorsements are only dropped from here on.
    let deploy_tx = env.rpc_node().tx_deploy_test_contract(&contract_user);
    let deploy_hash = env.rpc_node().submit_tx(deploy_tx);
    env.rpc_runner().run_until_included(&[deploy_hash]);
    env.add_drop_condition(DropCondition::DesignatedSpiceEndorsements);

    // The call's chunk witness omits the code, so a cold non-designated fallback validator must
    // fetch it via a contract-code request.
    let call_tx = env.rpc_node().tx_call(
        &contract_user,
        &contract_user,
        "log_something",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    let call_hash = env.rpc_node().submit_tx(call_tx);
    let call_height = env.rpc_runner().run_until_included(&[call_hash]);

    // Execution advances only as the fallback certifies; wait for the certified frontier to reach
    // the call chunk. Pre-fix its code requests are rejected, so the frontier stalls below it.
    env.rpc_runner().run_until(
        |node| node.last_certified_block_header().height() >= call_height,
        Duration::seconds(120),
    );
    let frontier = env.rpc_node().last_certified_block_header();
    assert_certified_via_fallback(&env.rpc_node(), frontier.as_ref());
}

/// The protocol upgrade with every designated endorsement dropped: the last
/// pre-spice block can only certify via the all-stake fallback.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_activation_boundary_all_stake_fallback() {
    init_test_logger();

    // Longer than the fallback window, so certification can lag by a full window
    // without the boundary chunks ever leaving the current epoch's uncertified set.
    let epoch_length = 25;
    let (accounts, genesis, epoch_config_store) = FallbackSetup::new()
        .epoch_length(epoch_length)
        .protocol_version(pre_spice_protocol_version())
        .build();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .protocol_upgrade_schedule(ProtocolUpgradeVotingSchedule::new_immediate(
            ProtocolFeature::Spice.protocol_version(),
        ))
        .build()
        .drop(DropCondition::DesignatedSpiceEndorsements);
    assert_fallback_has_enough_stake(&env.node(0));

    // Cross the boundary (pre-spice epochs are unaffected by the drop), then locate
    // the last pre-spice block under the head.
    env.node_runner(0).run_until(|node| node.head_block().is_spice_block(), Duration::seconds(120));
    let last_pre_spice = env.node(0).last_pre_spice_block_header();

    // An epoch cannot end before its first block certifies, so leaving the first spice
    // epoch proves the fallback alone certified the last pre-spice block and carried
    // certification on into spice while the chain kept producing blocks.
    env.node_runner(0).run_until_new_epoch();
    assert_certified_via_fallback(&env.node(0), last_pre_spice.as_ref());
    let frontier = env.node(0).last_certified_block_header();
    assert!(
        frontier.height() > last_pre_spice.height(),
        "certification must advance into the spice epoch",
    );
    assert_certified_via_fallback(&env.node(0), frontier.as_ref());
}

fn fallback_only_certification_schedule(
    node: &TestLoopNode,
    from_height: BlockHeight,
    to_height: BlockHeight,
) -> Vec<(BlockHeight, ShardId)> {
    let client = node.client();
    let chain_store = client.chain.chain_store();
    let epoch_manager = client.epoch_manager.as_ref();
    let mut fallback_schedule = Vec::new();
    for height in from_height..=to_height {
        let block = node.block(chain_store.get_block_hash_by_height(height).unwrap());
        let shard_layout = epoch_manager.get_shard_layout(block.header().epoch_id()).unwrap();
        for shard_id in shard_layout.shard_ids() {
            if is_fallback_only_chunk(epoch_manager, block.header(), shard_id).unwrap() {
                fallback_schedule.push((height, shard_id));
            }
        }
    }
    fallback_schedule
}

/// Asserts the chunk certified with non-designated validators endorsing it on chain. An ordinary
/// chunk never admits those on a healthy network: it is not fallback-eligible until it has been
/// stuck for the full window.
fn assert_certified_by_all_stake(
    node: &TestLoopNode,
    chunk_height: BlockHeight,
    shard_id: ShardId,
) {
    let client = node.client();
    let chain_store = client.chain.chain_store();
    let epoch_manager = client.epoch_manager.as_ref();
    let chunk_block_hash = chain_store.get_block_hash_by_height(chunk_height).unwrap();
    let chunk_id = SpiceChunkId { block_hash: chunk_block_hash, shard_id };
    let chunk_block = chain_store.get_block_header(&chunk_block_hash).unwrap();

    // The designated set alone must not hold more than 1/3 of total stake, or the chunk could
    // certify before any non-designated endorsement lands.
    let designated = epoch_manager
        .get_chunk_validator_assignments(chunk_block.epoch_id(), shard_id, chunk_height)
        .unwrap();
    let all_stake = all_stake_fallback_assignment(epoch_manager, chunk_block.epoch_id()).unwrap();
    let designated_accounts: HashSet<AccountId> =
        designated.assignments().iter().map(|(account_id, _)| account_id.clone()).collect();
    assert!(!all_stake.is_endorsed_by_more_than_one_third(&designated_accounts));

    let (certifying_height, endorsers) = node
        .certifying_height_and_endorsers(&chunk_id)
        .unwrap_or_else(|| panic!("fallback-only chunk {chunk_id:?} was not certified"));
    // Inside the ordinary fallback window, so the schedule opened the all-stake path rather than
    // the chunk sitting stuck long enough for the normal one to open.
    let delay = certifying_height - chunk_height;
    assert!(
        delay < SPICE_FALLBACK_CERTIFICATION_DELAY,
        "fallback-only chunk {chunk_id:?} took {delay} blocks, no better than the ordinary window",
    );

    assert!(
        endorsers.iter().any(|account_id| !designated.contains(account_id)),
        "fallback-only chunk {chunk_id:?} has only designated endorsers on chain",
    );
}

/// Runs to `epoch_length`, then asserts every chunk the schedule marked fallback-only over that
/// span certified through the all-stake path.
fn assert_every_fallback_only_chunk_certifies(
    env: &mut TestLoopEnv,
    epoch_length: BlockHeightDelta,
) {
    // The schedule is read off block headers, so the blocks have to exist first.
    env.node_runner(0).run_until_head_height(epoch_length);
    let fallback_schedule = fallback_only_certification_schedule(&env.node(0), 1, epoch_length);
    assert_eq!(
        fallback_schedule.len() as u64,
        NUM_SHARDS,
        "one slot per shard over the first epoch_length blocks"
    );

    // The schedule is ascending, so certifying the last entry means every one of them is certified.
    let (last_height, _) = *fallback_schedule.last().unwrap();
    env.node_runner(0).run_until_certified(last_height);
    for &(chunk_height, shard_id) in &fallback_schedule {
        assert_certified_by_all_stake(&env.node(0), chunk_height, shard_id);
    }
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_fallback_only_chunk_certifies_on_a_healthy_network() {
    init_test_logger();

    let epoch_length = 25;
    let (accounts, genesis, epoch_config_store) =
        FallbackSetup::new().epoch_length(epoch_length).build();
    // Unlike the outage tests above, no endorsements are dropped: the all-stake path runs because
    // the chunk is fallback-only, not because the designated set went missing.
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .build();

    assert_every_fallback_only_chunk_certifies(&mut env, epoch_length);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_fallback_only_chunk_certifies_when_execution_lags() {
    init_test_logger();

    let epoch_length = 25;
    let (accounts, genesis, epoch_config_store) =
        FallbackSetup::new().epoch_length(epoch_length).build();
    let env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .delay_warmup()
        .build();
    // Holding endorsements back puts certification behind consensus, so a chunk's endorsements can
    // reach the chain in the same block that first makes the chunk certifiable.
    let execution_delay = 4;
    env.delay_endorsements_propagation(execution_delay);
    let mut env = env.warmup();

    assert_every_fallback_only_chunk_certifies(&mut env, epoch_length);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_fallback_only_chunk_certifies_when_validators_track_all_shards() {
    init_test_logger();

    let epoch_length = 25;
    let (accounts, genesis, epoch_config_store) =
        FallbackSetup::new().epoch_length(epoch_length).build();
    // Every validator tracks every shard, so they apply the chunk themselves and never need the
    // witness that gets pushed to them.
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .track_all_shards()
        .build();

    assert_every_fallback_only_chunk_certifies(&mut env, epoch_length);
}

/// A validator that applies no shard moves its final execution head with consensus finality.
/// The fallback opens long after that head passed the chunk, and the validator still receives
/// the witness and endorses through the fallback.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_endorsed_by_a_validator_applying_no_shard() {
    init_test_logger();

    let (accounts, genesis, epoch_config_store) = FallbackSetup::new().build();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .build()
        .drop(DropCondition::DesignatedSpiceEndorsements);
    let (_faults, observed) = env.install_spice_partial_data_faults();
    let epoch_id = env.node(0).head().epoch_id;
    let epoch_manager = env.node(0).client().epoch_manager.clone();
    let producers: HashSet<AccountId> = epoch_manager
        .get_epoch_chunk_producers(&epoch_id)
        .unwrap()
        .into_iter()
        .map(|producer| producer.take_account_id())
        .collect();
    let validator = env
        .node_datas
        .iter()
        .map(|node| node.account_id.clone())
        .find(|account_id| !producers.contains(account_id))
        .expect("every validator produces chunks");
    assert!(
        !env.node_for_account(&validator)
            .client()
            .shard_tracker
            .tracks_non_empty_subset_of_shards(),
        "{validator} tracks shards, so it applies chunks itself"
    );

    run_until_certification_advances_by(&mut env, 4);

    let observed = observed.lock();
    let endorsed = observed.endorsements.get(&validator).cloned().unwrap_or_default();
    let fallback_endorsed = endorsed.iter().any(|chunk_id| {
        let header = env.node(0).client().chain.get_block_header(&chunk_id.block_hash).unwrap();
        !epoch_manager
            .get_chunk_validator_assignments(header.epoch_id(), chunk_id.shard_id, header.height())
            .unwrap()
            .contains(&validator)
    });
    assert!(fallback_endorsed, "{validator} endorsed no chunk through the fallback");
}

/// The fallback window opens with no new endorsement: every validator is designated, so no
/// non-designated endorsement arrives, and the offline validator never endorses. The block
/// producer must certify the chunk on the endorsements already on chain.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn slow_test_spice_all_stake_fallback_certifies_when_window_opens_without_new_endorsements() {
    init_test_logger();

    // Setup: two validators that are both designated for every chunk. validator1 holds 3/4 of
    // the stake, enough for doomslug alone, but on some chunks less than 2/3 of the designated
    // mandate stake.
    let accounts = create_validator_ids(2);
    let validators = accounts
        .iter()
        .zip([Balance::from_near(1_000_000), Balance::from_near(3_000_000)])
        .map(|(account_id, amount)| AccountInfo {
            account_id: account_id.clone(),
            public_key: create_test_signer(account_id.as_str()).public_key(),
            amount,
        })
        .collect();
    let epoch_length = 10;
    let genesis = TestLoopBuilder::new_genesis_builder()
        .epoch_length(epoch_length)
        .shard_layout(ShardLayout::multi_shard_custom(vec![create_account_id("account1")], 1))
        .validators_spec(ValidatorsSpec::raw(validators, 2, 2, 2))
        .build();
    let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
        .kickouts_standard_80_percent()
        .build_store_for_genesis_protocol_version();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(accounts)
        .track_all_shards()
        .build();

    // Apply: validator0 goes offline on the last block before an epoch start.
    env.node_runner(0).run_until(
        |node| {
            let head = node.head().last_block_hash;
            node.client().epoch_manager.is_next_block_epoch_start(&head).unwrap()
        },
        Duration::seconds(20),
    );
    let killed_at = env.node(0).head().height;
    env.kill_node(&env.node_datas[0].identifier);

    // Check: certification moves past a window, and a chunk certified via the fallback on the way.
    let target = killed_at + 2 * SPICE_FALLBACK_CERTIFICATION_DELAY;
    env.node_runner(1).run_until(
        |node| node.last_certified_block_header().height() >= target,
        Duration::seconds(300),
    );

    // Check: some block carries the execution result of a chunk that is not fallback-only, with no
    // endorsement for that chunk. Only endorsements already on chain certified it.
    let node = env.node(1);
    let chain_store = node.client().chain.chain_store();
    let certified_on_chain_endorsements_alone = (killed_at + 1..=node.head().height)
        .filter_map(|height| chain_store.get_block_hash_by_height(height).ok())
        .any(|hash| chunks_certified_on_chain_endorsements_alone(&node, &node.block(hash)) > 0);
    assert!(
        certified_on_chain_endorsements_alone,
        "no chunk certified on endorsements already on chain"
    );
}
