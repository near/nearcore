use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::{create_validators_spec, validators_spec_clients};
use crate::utils::certification::assert_certification_kept_up;
use crate::utils::setups::derive_new_epoch_config_from_boundary;
use itertools::Itertools as _;
use near_async::messaging::CanSend as _;
use near_async::time::Duration;
use near_chain::spice::core::get_last_certified_block_header;
use near_chain_configs::test_genesis::TestEpochConfigBuilder;
use near_client::spice::data_distributor_actor::RequesterFault;
use near_network::recv_permit::RecvMessagePermit;
use near_network::spice::data_distribution::SpiceDataRequestMessage;
use near_o11y::testonly::init_test_logger;
use near_primitives::action::{Action, StakeAction};
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::{ShardLayout, ShardUId};
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{SpiceCodedDataIdentifier, SpiceDataIdentifier};
use near_primitives::test_utils::{create_test_signer, pre_spice_protocol_version};
use near_primitives::types::{AccountId, Balance, BlockHeight, EpochId, ShardId};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives::views::{QueryRequest, QueryResponseKind};
use near_store::adapter::StoreAdapter as _;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Regression test: verifies that block processing works across a resharding
/// boundary in SPICE mode. A bug in get_last_certified_execution_results_for_next_block
/// used block_header.epoch_id() instead of last_certified_block_header.epoch_id()
/// to compute num_shards. With resharding and certification lag, this caused a
/// panic when the shard count changed between the certified block's epoch and
/// the current block's epoch.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_certified_results_across_resharding() {
    init_test_logger();

    let version = 3;
    let base_shard_layout = ShardLayout::multi_shard(1, version);
    let epoch_length = 5;
    let validators_spec = create_validators_spec(1, 0);
    let clients = validators_spec_clients(&validators_spec);

    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .validators_spec(validators_spec)
        .shard_layout(base_shard_layout)
        .epoch_length(epoch_length)
        .build();

    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();
    let boundary_account: AccountId = "boundary".parse().unwrap();
    let (new_epoch_config, new_shard_layout) =
        derive_new_epoch_config_from_boundary(&base_epoch_config, &boundary_account);

    let epoch_configs = vec![
        (genesis.config.protocol_version, Arc::new(base_epoch_config)),
        (genesis.config.protocol_version + 1, Arc::new(new_epoch_config)),
    ];
    let epoch_config_store = EpochConfigStore::test(BTreeMap::from_iter(epoch_configs));

    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(clients)
        .epoch_config_store(epoch_config_store)
        .delay_warmup()
        .build();

    let execution_delay = 2;
    env.delay_endorsements_propagation(execution_delay);
    env = env.warmup();

    let epoch_manager = env.validator().client().epoch_manager.clone();

    env.validator_runner().run_until(
        |node| {
            let epoch_id = node.head().epoch_id;
            epoch_manager.get_shard_layout(&epoch_id).unwrap() == new_shard_layout
        },
        Duration::seconds((3 * epoch_length) as i64),
    );
    let new_epoch_start = env.validator().head().height;

    // Run a few more blocks in the resharded epoch to exercise the code path
    // where last_certified_block is in the old epoch but current block is in the new epoch.
    env.validator_runner().run_for_number_of_blocks(5);

    // Assert that the first block of the resharded epoch has its last certified
    // block in the previous epoch with a different number of shards.
    let node = env.validator();
    let chain_store = &node.client().chain.chain_store;
    let header = chain_store.get_block_header_by_height(new_epoch_start).unwrap();
    let last_certified = get_last_certified_block_header(chain_store, header.hash()).unwrap();
    let certified_shard_layout = epoch_manager.get_shard_layout(last_certified.epoch_id()).unwrap();
    assert_ne!(
        epoch_manager.get_shard_layout(header.epoch_id()).unwrap(),
        certified_shard_layout,
        "expected the first block of the resharded epoch to have its last certified block in the previous epoch with different shard count"
    );
}

/// A receipt proof from the last block before a resharding names its destination in that
/// block's shard layout: its producer serves a request naming the split shard and refuses one
/// naming a shard it splits into.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_receipt_proof_request_names_destination_in_the_source_blocks_layout() {
    init_test_logger();

    let version = 3;
    let base_shard_layout = ShardLayout::multi_shard(2, version);
    let epoch_length = 10;
    let validators_spec = create_validators_spec(4, 0);
    let clients = validators_spec_clients(&validators_spec);

    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .validators_spec(validators_spec)
        .shard_layout(base_shard_layout.clone())
        .epoch_length(epoch_length)
        .build();

    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();
    let boundary_account: AccountId = "boundary".parse().unwrap();
    let (new_epoch_config, new_shard_layout) =
        derive_new_epoch_config_from_boundary(&base_epoch_config, &boundary_account);
    let epoch_configs = vec![
        (genesis.config.protocol_version, Arc::new(base_epoch_config)),
        (genesis.config.protocol_version + 1, Arc::new(new_epoch_config)),
    ];
    let epoch_config_store = EpochConfigStore::test(BTreeMap::from_iter(epoch_configs));

    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(clients.clone())
        .epoch_config_store(epoch_config_store)
        .track_all_shards()
        .build();

    let epoch_manager = env.validator().client().epoch_manager.clone();
    env.validator_runner().run_until(
        |node| epoch_manager.get_shard_layout(&node.head().epoch_id).unwrap() == new_shard_layout,
        Duration::seconds((3 * epoch_length) as i64),
    );

    let node = env.validator();
    let first_resharded = node.head().last_block_hash;
    let last_before = *node.client().chain.get_block_header(&first_resharded).unwrap().prev_hash();
    let source_epoch_id = *node.client().chain.get_block_header(&last_before).unwrap().epoch_id();
    let split_shard = base_shard_layout
        .shard_ids()
        .find(|shard_id| !new_shard_layout.shard_ids().contains(shard_id))
        .unwrap();
    let child_shard = new_shard_layout.get_children_shards_ids(split_shard).unwrap()[0];
    let from_shard =
        base_shard_layout.shard_ids().find(|shard_id| *shard_id != split_shard).unwrap();
    let producer = epoch_manager
        .get_epoch_chunk_producers_for_shard(&source_epoch_id, from_shard)
        .unwrap()
        .swap_remove(0);
    let distributor = env
        .node_datas
        .iter()
        .find(|data| data.account_id == producer)
        .unwrap()
        .spice_data_distributor_sender
        .clone();
    // A node of the network, which the producer can send the proof it serves to.
    let requester = clients.iter().find(|account| **account != producer).unwrap().clone();
    let request = |to_shard: ShardId| SpiceDataRequestMessage {
        request: SpiceDataRequest::new(
            BTreeMap::from([(
                SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
                    block_hash: last_before,
                    from_shard_id: from_shard,
                    to_shard_id: to_shard,
                }),
                BTreeSet::from([0]),
            )]),
            &producer,
            &create_test_signer(requester.as_str()),
        ),
        recv_permit: RecvMessagePermit::none(),
    };
    let refused = |env: &TestLoopEnv| {
        env.test_loop
            .data
            .get(&distributor.actor_handle())
            .requester_fault_count(RequesterFault::UnknownShard)
    };
    let refused_before = refused(&env);

    distributor.send(request(split_shard));
    env.test_loop.run_for(Duration::seconds(1));
    assert_eq!(refused(&env), refused_before, "the split shard was refused");

    distributor.send(request(child_shard));
    env.test_loop.run_for(Duration::seconds(1));
    assert_eq!(refused(&env), refused_before + 1, "the child shard was served");
}

const SPLIT_EPOCH_LENGTH: u64 = 5;

/// Two validators tracking all shards, whose single shard splits at the protocol upgrade.
/// Endorsements take `execution_delay` blocks to arrive, and neither validator certifies alone, so
/// certification and execution trail the head. The first validator has a user access key.
fn setup_split_with_execution_lag(
    execution_delay: u64,
) -> (TestLoopEnv, AccountId, ShardLayout, ShardLayout) {
    let base_shard_layout = ShardLayout::multi_shard(1, 3);
    let validators_spec = create_validators_spec(2, 0);
    let clients = validators_spec_clients(&validators_spec);
    let validator = clients[0].clone();
    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .validators_spec(validators_spec)
        .shard_layout(base_shard_layout.clone())
        .epoch_length(SPLIT_EPOCH_LENGTH)
        .add_user_account_simple(validator.clone(), Balance::from_near(10_000))
        .build();
    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();
    let (new_epoch_config, new_shard_layout) =
        derive_new_epoch_config_from_boundary(&base_epoch_config, &"boundary".parse().unwrap());
    let epoch_config_store = EpochConfigStore::test(BTreeMap::from([
        (genesis.config.protocol_version, Arc::new(base_epoch_config)),
        (genesis.config.protocol_version + 1, Arc::new(new_epoch_config)),
    ]));
    let env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(clients)
        .epoch_config_store(epoch_config_store)
        .track_all_shards()
        .delay_warmup()
        .build();
    env.delay_endorsements_propagation(execution_delay);
    (env.warmup(), validator, base_shard_layout, new_shard_layout)
}

fn chunk_extra_exists(
    env: &TestLoopEnv,
    account_id: &AccountId,
    block_hash: &CryptoHash,
    shard_uid: &ShardUId,
) -> bool {
    let chain_store = &env.node_for_account(account_id).client().chain.chain_store;
    chain_store.chunk_store().get_chunk_extra(block_hash, shard_uid).is_ok()
}

/// Runs `account_id`'s node into the first epoch of `new_shard_layout`, and returns that epoch's
/// first block.
fn run_into_split_epoch(
    env: &mut TestLoopEnv,
    account_id: &AccountId,
    new_shard_layout: &ShardLayout,
) -> CryptoHash {
    let epoch_manager = env.node_for_account(account_id).client().epoch_manager.clone();
    env.runner_for_account(account_id).run_until(
        |node| epoch_manager.get_shard_layout(&node.head().epoch_id).unwrap() == *new_shard_layout,
        Duration::seconds((3 * SPLIT_EPOCH_LENGTH) as i64),
    );
    env.node_for_account(account_id).head().last_block_hash
}

/// Asserts that certification moved past a split on every node: its last certified block is at
/// least as high as the new layout's first block, at `first_height`, so the parent's last chunk
/// and the children's first chunks are certified.
fn assert_certified_past_split(env: &TestLoopEnv, first_height: BlockHeight) {
    for node in env.live_nodes() {
        let certified_height = node.last_certified_block_header().height();
        assert!(
            certified_height >= first_height,
            "certification on {} stopped at {certified_height}, before the first block of the new \
             layout at {first_height}",
            node.node_data.account_id
        );
    }
}

/// A shard splits while certification and execution trail the head: the children's first chunks
/// are produced and certified, and their executors keep up.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_split_with_execution_lag() {
    init_test_logger();
    let execution_delay = 3;
    let (mut env, validator, _, new_shard_layout) = setup_split_with_execution_lag(execution_delay);

    let first_block = run_into_split_epoch(&mut env, &validator, &new_shard_layout);
    let first_height = env.validator().head().height;
    env.validator_runner().run_until_executed_height(first_height + SPLIT_EPOCH_LENGTH);

    let block = env.validator().client().chain.get_block(&first_block).unwrap();
    assert_eq!(
        block.chunks().iter_new().count(),
        new_shard_layout.num_shards() as usize,
        "the children's first chunks are missing"
    );
    for child_shard_uid in new_shard_layout.shard_uids() {
        assert!(chunk_extra_exists(&env, &validator, &first_block, &child_shard_uid));
    }
    assert_certified_past_split(&env, first_height);
}

/// A split due at the spice activation, from a static layout at spice's protocol version, takes
/// effect an epoch later: the execution results of the last block before the activation are
/// synthesized without spice and have no congestion info for the children.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_split_due_at_activation_takes_effect_an_epoch_later() {
    init_test_logger();
    let base_shard_layout = ShardLayout::multi_shard(1, 3);
    let validators_spec = create_validators_spec(2, 0);
    let clients = validators_spec_clients(&validators_spec);
    let validator = clients[0].clone();
    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(pre_spice_protocol_version())
        .validators_spec(validators_spec)
        .shard_layout(base_shard_layout.clone())
        .epoch_length(SPLIT_EPOCH_LENGTH)
        .build();
    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();
    let (split_epoch_config, split_shard_layout) =
        derive_new_epoch_config_from_boundary(&base_epoch_config, &"boundary".parse().unwrap());
    let epoch_config_store = EpochConfigStore::test(BTreeMap::from([
        (pre_spice_protocol_version(), Arc::new(base_epoch_config)),
        (ProtocolFeature::Spice.protocol_version(), Arc::new(split_epoch_config)),
    ]));
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(clients)
        .epoch_config_store(epoch_config_store)
        .protocol_upgrade_schedule(ProtocolUpgradeVotingSchedule::new_immediate(
            ProtocolFeature::Spice.protocol_version(),
        ))
        .track_all_shards()
        .build();
    let epoch_manager = env.validator().client().epoch_manager.clone();

    env.validator_runner().run_until(
        |node| {
            let protocol_version =
                epoch_manager.get_epoch_protocol_version(&node.head().epoch_id).unwrap();
            ProtocolFeature::Spice.enabled(protocol_version)
        },
        Duration::seconds((3 * SPLIT_EPOCH_LENGTH) as i64),
    );
    let first_spice_head = env.validator().head();
    env.validator_runner().run_until_executed_height(first_spice_head.height);
    assert_eq!(
        epoch_manager.get_shard_layout(&first_spice_head.epoch_id).unwrap(),
        base_shard_layout,
        "the shard split at the spice activation"
    );

    let first_block = run_into_split_epoch(&mut env, &validator, &split_shard_layout);
    let epoch_height =
        |epoch_id: &EpochId| epoch_manager.get_epoch_info(epoch_id).unwrap().epoch_height();
    assert_eq!(
        epoch_height(&env.validator().head().epoch_id),
        epoch_height(&first_spice_head.epoch_id) + 1
    );
    let first_height = env.validator().head().height;
    env.validator_runner().run_until_executed_height(first_height + SPLIT_EPOCH_LENGTH);
    for child_shard_uid in split_shard_layout.shard_uids() {
        assert!(chunk_extra_exists(&env, &validator, &first_block, &child_shard_uid));
    }
    assert_certified_past_split(&env, first_height);
    assert_certification_kept_up(&env);
}

/// A stake raised in the parent's chunks that the last block before a split leaves uncertified
/// stays locked: the children's first chunks take the parent's proposals.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_stake_raised_before_split_stays_locked() {
    init_test_logger();
    // An epoch's last chunks are still uncertified at its last block.
    let execution_delay = 3;
    let (mut env, validator, base_shard_layout, new_shard_layout) =
        setup_split_with_execution_lag(execution_delay);

    let epoch_manager = env.validator().client().epoch_manager.clone();
    env.validator_runner().run_until(
        |node| {
            let next_epoch_id =
                epoch_manager.get_next_epoch_id(&node.head().last_block_hash).unwrap();
            epoch_manager.get_shard_layout(&next_epoch_id).unwrap() == new_shard_layout
        },
        Duration::seconds((3 * SPLIT_EPOCH_LENGTH) as i64),
    );
    let last_height_before_split = env.validator().head().height + SPLIT_EPOCH_LENGTH - 1;
    env.validator_runner().run_until_head_height(last_height_before_split - execution_delay);
    let new_stake = epoch_manager
        .get_validator_by_account_id(&env.validator().head().epoch_id, &validator)
        .unwrap()
        .stake()
        .checked_add(Balance::from_near(1_000))
        .unwrap();
    let public_key = create_test_signer(validator.as_str()).public_key();
    let stake_tx = env.validator().tx_from_actions(
        &validator,
        &validator,
        vec![Action::Stake(Box::new(StakeAction { stake: new_stake, public_key }))],
    );
    env.validator().submit_tx(stake_tx);

    let first_block = run_into_split_epoch(&mut env, &validator, &new_shard_layout);
    let first_height = env.validator().head().height;
    env.validator_runner().run_until_executed_height(first_height);

    let node = env.validator();
    let chain = &node.client().chain;
    let last_before_split = *chain.get_block_header(&first_block).unwrap().prev_hash();
    let parent_shard_id = base_shard_layout.shard_ids().next().unwrap();
    let uncertified = chain
        .spice_core_reader
        .get_uncertified_validator_proposals(&last_before_split, parent_shard_id)
        .unwrap();
    assert!(
        uncertified
            .iter()
            .any(|proposal| proposal.account_id() == &validator && proposal.stake() == new_stake),
        "the stake must be raised in a chunk the last block before the split leaves uncertified"
    );
    let response = node
        .runtime_query_at(first_block, QueryRequest::ViewAccount { account_id: validator.clone() })
        .unwrap();
    let QueryResponseKind::ViewAccount(account) = response.kind else {
        panic!("unexpected query response type")
    };
    assert_eq!(account.locked, new_stake, "the child returned the raised stake");

    env.validator_runner().run_until_executed_height(first_height + SPLIT_EPOCH_LENGTH);
    assert_certified_past_split(&env, first_height);
}

/// A node restarted once its head passed a split, before it applied the parent's last block,
/// opens the parent, then splits it and executes the children.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_restart_before_split_is_executed() {
    init_test_logger();
    let execution_delay = 2;
    let (mut env, validator, base_shard_layout, new_shard_layout) =
        setup_split_with_execution_lag(execution_delay);

    let first_block = run_into_split_epoch(&mut env, &validator, &new_shard_layout);
    let first_height = env.validator().head().height;
    let last_before_split =
        *env.validator().client().chain.get_block_header(&first_block).unwrap().prev_hash();
    let parent_shard_uid = base_shard_layout.shard_uids().next().unwrap();
    assert!(
        !chunk_extra_exists(&env, &validator, &last_before_split, &parent_shard_uid),
        "the node must restart before it applies the parent's last block"
    );

    let identifier = env.get_node_data_by_account_id(&validator).identifier.clone();
    let state = env.kill_node(&identifier);
    env.restart_node(&format!("{identifier}-restart"), state);
    // Routes endorsements to the restarted node, with no delay from here on.
    env.delay_endorsements_propagation(0);

    env.runner_for_account(&validator).run_until_executed_height(first_height + SPLIT_EPOCH_LENGTH);
    for child_shard_uid in new_shard_layout.shard_uids() {
        assert!(chunk_extra_exists(&env, &validator, &first_block, &child_shard_uid));
    }
}

/// A node restarted after it applied the parent's last block before a split but not the split,
/// as a crash between the two commits leaves it, splits the parent on startup.
#[test]
#[cfg(feature = "test_features")]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_restart_between_parents_last_apply_and_split() {
    init_test_logger();
    let execution_delay = 2;
    let (mut env, validator, base_shard_layout, new_shard_layout) =
        setup_split_with_execution_lag(execution_delay);
    let executor = env.get_node_data_by_account_id(&validator).chunk_executor_sender.actor_handle();
    env.test_loop.data.get_mut(&executor).adv_skip_split = true;

    let first_block = run_into_split_epoch(&mut env, &validator, &new_shard_layout);
    let first_height = env.validator().head().height;
    let last_before_split =
        *env.validator().client().chain.get_block_header(&first_block).unwrap().prev_hash();
    let parent_shard_uid = base_shard_layout.shard_uids().next().unwrap();
    env.validator_runner().run_until(
        |node| {
            let chain_store = &node.client().chain.chain_store;
            chain_store.chunk_store().get_chunk_extra(&last_before_split, &parent_shard_uid).is_ok()
        },
        Duration::seconds((2 * SPLIT_EPOCH_LENGTH) as i64),
    );
    for child_shard_uid in new_shard_layout.shard_uids() {
        assert!(!chunk_extra_exists(&env, &validator, &last_before_split, &child_shard_uid));
    }

    let identifier = env.get_node_data_by_account_id(&validator).identifier.clone();
    let state = env.kill_node(&identifier);
    env.restart_node(&format!("{identifier}-restart"), state);
    // Routes endorsements to the restarted node, with no delay from here on.
    env.delay_endorsements_propagation(0);

    env.runner_for_account(&validator).run_until_executed_height(first_height + SPLIT_EPOCH_LENGTH);
    for child_shard_uid in new_shard_layout.shard_uids() {
        assert!(chunk_extra_exists(&env, &validator, &first_block, &child_shard_uid));
    }
}
