use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::utils::account::{
    create_account_id, create_account_ids, create_validator_ids, rpc_account_id,
};
use crate::utils::node::TestLoopNode;
use crate::utils::sharding::get_tracked_shards;
use crate::utils::transactions::execute_money_transfers;
use itertools::Itertools;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_chain_configs::test_genesis::ValidatorsSpec;
use near_network::types::NetworkRequests;
use near_o11y::testonly::init_test_logger;
use near_primitives::shard_layout::{ShardLayout, ShardUId};
use near_primitives::types::{AccountId, Balance, BlockHeight, ShardId};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_store::StoreConfig;
use near_store::adapter::StoreAdapter;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::Arc;

/// Runs chain with sequence of chunks with empty state changes, long enough to
/// cover 5 epochs which is default GC period.
/// After that, it checks that memtrie for the shard can be loaded.
/// This is a repro for #11583 where flat storage head was not moved at all at
/// this scenario, so chain data related to that block was garbage collected,
/// and loading memtrie failed because of missing `ChunkExtra` with desired
/// state root.
#[test]
fn test_load_memtrie_after_empty_chunks() {
    init_test_logger();

    let num_accounts = 3;
    let num_clients = 2;
    let epoch_length = 5;
    // Set 2 shards, first of which doesn't have any validators.
    let boundary_accounts = ["account1"].iter().map(|a| a.parse().unwrap()).collect();
    let shard_layout = ShardLayout::multi_shard_custom(boundary_accounts, 1);
    let accounts = (num_accounts - num_clients..num_accounts)
        .map(|i| format!("account{}", i).parse().unwrap())
        .collect::<Vec<AccountId>>();
    let client_accounts = accounts.iter().take(num_clients).cloned().collect_vec();
    let validators_spec = ValidatorsSpec::desired_roles(
        &client_accounts.iter().map(|t| t.as_str()).collect_vec(),
        &[],
    );

    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .shard_layout(shard_layout.clone())
        .validators_spec(validators_spec)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .genesis_height(10000)
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();

    // Make sure the chain progresses for several epochs.
    env.node_runner(0)
        .run_until(|node| node.head().height > 10000 + epoch_length * 10, Duration::seconds(10));

    // Find client currently tracking shard with index 0.
    let shard_uid = shard_layout.shard_uids().next().unwrap();
    let shard_id = shard_uid.shard_id();
    let tracked_shards_per_node = env
        .node_datas
        .iter()
        .map(|node_data| TestLoopNode { data: &env.test_loop.data, node_data }.tracked_shards())
        .collect_vec();
    tracing::info!(?tracked_shards_per_node, "current tracked shards");
    let idx = tracked_shards_per_node
        .iter()
        .enumerate()
        .find_map(|(idx, shards)| if shards.contains(&shard_id) { Some(idx) } else { None })
        .expect("Not found any client tracking shard 0");

    // Unload memtrie and load it back, check that it doesn't panic.
    let client =
        TestLoopNode { data: &env.test_loop.data, node_data: &env.node_datas[idx] }.client();
    client.runtime_adapter.get_tries().unload_memtrie(&shard_uid);
    client
        .runtime_adapter
        .get_tries()
        .load_memtrie(&shard_uid, None, true)
        .expect("Couldn't load memtrie");
}

#[test]
fn test_switch_between_memtries_and_disk_tries_on_restart() {
    init_test_logger();

    // Setup: four validators track all four shards and start with memtries.
    // Four, so that the chain keeps going while one of them restarts or holds
    // back a block. The RPC node sends the transfers and is never restarted.
    let validators = create_validator_ids(4);
    let users = create_account_ids([
        "account0", "account1", "account2", "account3", "account4", "account5", "account6",
        "account7",
    ]);
    // Two users in each shard, so every shard gets transfers. Each user sends to
    // the next one, so half of the transfers cross shards.
    let boundary_accounts = create_account_ids(["account2", "account4", "account6"]).to_vec();
    let shard_layout = ShardLayout::multi_shard_custom(boundary_accounts, 1);
    let [shard0, shard1, shard2, shard3] = shard_layout.shard_uids().collect_array().unwrap();
    let all_shards = [shard0, shard1, shard2, shard3];
    let initial_balance = Balance::from_near(1_000_000);
    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        // The whole test stays in one epoch, so `run_with_fork` can look up
        // the block producers of the fork heights in the head's epoch.
        .epoch_length(1000)
        .validators(validators.len(), 0)
        .track_all_shards()
        .enable_rpc()
        .add_user_accounts(&users, initial_balance)
        .build();
    let mut expected_balances: HashMap<AccountId, Balance> =
        users.iter().map(|user| (user.clone(), initial_balance)).collect();

    // Apply: all validators use memtries from genesis.
    transfer_and_check_balances(&mut env, &validators, &users, &mut expected_balances);
    run_with_fork(&mut env);
    for validator in &validators {
        check_memtries_loaded(&env, validator, &all_shards, &all_shards);
    }

    // Apply: validator0 switches to disk tries, and validator1 keeps memtries
    // for shards 0 and 2 only.
    restart_with_store_config(&mut env, &validators[0], disk_tries);
    restart_with_store_config(&mut env, &validators[1], memtries_for_shards(&[shard0, shard2]));
    transfer_and_check_balances(&mut env, &validators, &users, &mut expected_balances);
    run_with_fork(&mut env);
    check_memtries_loaded(&env, &validators[0], &all_shards, &[]);
    check_memtries_loaded(&env, &validators[1], &all_shards, &[shard0, shard2]);

    // Apply: swap the roles. validator0 loads memtries for shards 1 and 3 from
    // the state it wrote through disk tries, and validator1 switches to disk
    // tries.
    restart_with_store_config(&mut env, &validators[0], memtries_for_shards(&[shard1, shard3]));
    restart_with_store_config(&mut env, &validators[1], disk_tries);
    transfer_and_check_balances(&mut env, &validators, &users, &mut expected_balances);
    run_with_fork(&mut env);
    check_memtries_loaded(&env, &validators[0], &all_shards, &[shard1, shard3]);
    check_memtries_loaded(&env, &validators[1], &all_shards, &[]);
}

#[test]
fn test_switch_between_memtries_and_disk_tries_with_state_sync() {
    init_test_logger();

    // Setup: four validators produce the chain, and the RPC node sends the
    // transfers. The tracker node tracks one shard per epoch, a different one
    // each epoch, so it state-syncs a new shard every epoch.
    let users = create_account_ids([
        "account0", "account1", "account2", "account3", "account4", "account5", "account6",
        "account7",
    ]);
    // Two users in each shard, so every shard gets transfers. Each user sends to
    // the next one, so half of the transfers cross shards.
    let boundary_accounts = create_account_ids(["account2", "account4", "account6"]).to_vec();
    let shard_layout = ShardLayout::multi_shard_custom(boundary_accounts, 1);
    let schedule = shard_layout.shard_ids().map(|shard_id| vec![shard_id]).collect_vec();
    let initial_balance = Balance::from_near(1_000_000);
    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        .epoch_length(10)
        .validators(4, 0)
        .enable_rpc()
        .add_user_accounts(&users, initial_balance)
        .build();
    let tracker = create_account_id("tracker");
    let tracker_state = env
        .node_state_builder()
        .account_id(&tracker)
        .config_modifier(move |config| {
            config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
        })
        .build();
    env.add_node("tracker", tracker_state);
    let mut expected_balances: HashMap<AccountId, Balance> =
        users.iter().map(|user| (user.clone(), initial_balance)).collect();

    // Apply: two epochs with memtries, so the tracker catches up with the chain.
    for _ in 0..2 {
        transfer_and_check_balances(&mut env, &[rpc_account_id()], &users, &mut expected_balances);
        env.rpc_runner().run_until_new_epoch();
    }

    // Apply: the tracker switches to disk tries for three epochs.
    restart_with_store_config(&mut env, &tracker, disk_tries);
    let mut previous_shard = None;
    for _ in 0..3 {
        env.rpc_runner().run_until_new_epoch();
        transfer_and_check_balances(&mut env, &[rpc_account_id()], &users, &mut expected_balances);
        let shard_uid = check_tracked_shard_state(&env, &tracker);
        assert_ne!(Some(shard_uid), previous_shard, "the tracker did not switch shards");
        previous_shard = Some(shard_uid);
        check_tracked_shards_use_memtries(&env, &tracker, false);
    }

    // Apply: the tracker switches back to memtries for three epochs.
    restart_with_store_config(&mut env, &tracker, memtries);
    for _ in 0..3 {
        env.rpc_runner().run_until_new_epoch();
        transfer_and_check_balances(&mut env, &[rpc_account_id()], &users, &mut expected_balances);
        let shard_uid = check_tracked_shard_state(&env, &tracker);
        assert_ne!(Some(shard_uid), previous_shard, "the tracker did not switch shards");
        previous_shard = Some(shard_uid);
        check_tracked_shards_use_memtries(&env, &tracker, true);
    }
}

/// Checks that `account_id` tracks one shard at its last executed block and has
/// the same state root for it as the RPC node. Returns that shard.
fn check_tracked_shard_state(env: &TestLoopEnv, account_id: &AccountId) -> ShardUId {
    let node = env.node_for_account(account_id);
    let executed = node.last_executed().last_block_hash;
    let [shard_uid] = get_tracked_shards(node.client(), &executed)[..] else {
        panic!("{account_id} does not track exactly one shard");
    };
    let state_root = |node: &TestLoopNode| {
        *node.client().chain.get_chunk_extra(&executed, &shard_uid).unwrap().state_root()
    };
    assert_eq!(state_root(&node), state_root(&env.rpc_node()), "state of {shard_uid}");
    shard_uid
}

fn check_tracked_shards_use_memtries(env: &TestLoopEnv, account_id: &AccountId, expected: bool) {
    let node = env.node_for_account(account_id);
    let client = node.client();
    let tries = client.runtime_adapter.get_tries();
    for shard_uid in get_tracked_shards(client, &node.head().last_block_hash) {
        let loaded = tries.get_memtries(shard_uid).is_some();
        assert_eq!(loaded, expected, "memtrie of tracked {shard_uid} on {account_id}");
    }
}

fn memtries(config: &mut StoreConfig) {
    config.load_memtries_for_tracked_shards = true;
    config.load_memtries_for_shards.clear();
}

fn disk_tries(config: &mut StoreConfig) {
    config.load_memtries_for_tracked_shards = false;
    config.load_memtries_for_shards.clear();
}

fn memtries_for_shards(shards: &[ShardUId]) -> impl FnOnce(&mut StoreConfig) {
    let shards = shards.to_vec();
    move |config| {
        config.load_memtries_for_tracked_shards = false;
        config.load_memtries_for_shards = shards;
    }
}

/// Restarts the node of `account_id` after `change_store_config` edits its
/// store config.
fn restart_with_store_config(
    env: &mut TestLoopEnv,
    account_id: &AccountId,
    change_store_config: impl FnOnce(&mut StoreConfig),
) {
    let identifier = env.node_datas[env.account_data_idx(account_id)].identifier.clone();
    let mut node_state = env.kill_node(&identifier);
    change_store_config(&mut node_state.store_config);
    env.restart_node(&format!("{identifier}-restart"), node_state);
}

/// Sends a different amount from each user to the next one, then checks that
/// every node in `nodes` has the expected balances and the same head.
fn transfer_and_check_balances(
    env: &mut TestLoopEnv,
    nodes: &[AccountId],
    users: &[AccountId],
    expected_balances: &mut HashMap<AccountId, Balance>,
) {
    let rpc_node = env.rpc_node();
    let mut txs = vec![];
    for (i, (sender, receiver)) in users.iter().zip(users.iter().cycle().skip(1)).enumerate() {
        let amount = Balance::from_near(u128::try_from(i + 1).unwrap());
        txs.push(rpc_node.tx_send_money(sender, receiver, amount));
        let sender_balance = expected_balances.get_mut(sender).unwrap();
        *sender_balance = sender_balance.checked_sub(amount).unwrap();
        let receiver_balance = expected_balances.get_mut(receiver).unwrap();
        *receiver_balance = receiver_balance.checked_add(amount).unwrap();
    }
    env.rpc_runner().run_txs_parallel(txs, Duration::seconds(20));

    let head = env.rpc_node().head();
    for account_id in nodes {
        let node = env.node_for_account(account_id);
        assert_eq!(node.head(), head, "{account_id} is not at the same head");
        for user in users {
            assert_eq!(node.query_balance(user), expected_balances[user], "{user} on {account_id}");
        }
    }
}

/// Makes every node apply two blocks on the same parent. The producer of
/// `height` holds its block back until the next producer has built on the
/// block before it, then sends it.
fn run_with_fork(env: &mut TestLoopEnv) {
    let head = env.rpc_node().head();
    let (height, held_producer, _) = env.rpc_node().find_producer_change_in_epoch(head.height + 2);
    let epoch_manager = env.rpc_node().client().epoch_manager.clone();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&head.last_block_hash).unwrap();

    let held = Arc::new(Mutex::new(Vec::new()));
    let held_clone = held.clone();
    let network = env.node_network_for_account(&held_producer);
    network.observe_messages(
        NetworkRequestsMatcher::block_broadcasts(height..height + 1),
        move |request| held_clone.lock().push(request.clone()),
    );
    let dropped =
        network.drop_messages(NetworkRequestsMatcher::block_broadcasts(height..height + 1));
    env.rpc_runner().run_until_head_height(height + 1);
    dropped.remove();
    let held: Vec<_> = held.lock().drain(..).collect();
    assert_eq!(held.len(), 1, "{held_producer} did not broadcast exactly one block at {height}");
    let NetworkRequests::Block { block: held_block } = &held[0] else { unreachable!() };
    let held_hash = *held_block.hash();
    env.node_network_for_account(&held_producer).send(held[0].clone());

    // Run until every node has applied the held block, while its root is still
    // above the memtrie GC height, so the caller's memtrie check counts it.
    let shard_uid = epoch_manager.get_shard_layout(&epoch_id).unwrap().shard_uids().next().unwrap();
    let live_nodes = env.live_nodes().map(|node| node.node_data.clone()).collect_vec();
    env.test_loop.run_until(
        |data| {
            live_nodes.iter().all(|node_data| {
                let node = TestLoopNode { data, node_data };
                node.client().chain.get_chunk_extra(&held_hash, &shard_uid).is_ok()
            })
        },
        Duration::seconds(5),
    );

    // Check: the canonical chain skips the held block, and every node keeps its root.
    let rpc_node = env.rpc_node();
    let parent = rpc_node.client().chain.get_block_hash_by_height(height - 1).unwrap();
    let canonical = rpc_node.client().chain.get_block_by_height(height + 1).unwrap();
    assert_eq!(canonical.header().prev_hash(), &parent, "the chain did not skip {height}");
    for node in env.live_nodes() {
        assert!(
            oldest_kept_height(&node) <= height,
            "{} collected the held block's memtrie root",
            node.node_data.account_id
        );
    }
}

fn check_memtries_loaded(
    env: &TestLoopEnv,
    account_id: &AccountId,
    all_shards: &[ShardUId],
    loaded_shards: &[ShardUId],
) {
    let node = env.node_for_account(account_id);
    let tries = node.client().runtime_adapter.get_tries();
    for shard_uid in all_shards {
        let num_roots = tries.get_memtries(*shard_uid).map(|memtries| memtries.read().num_roots());
        let expected = loaded_shards.contains(shard_uid).then(|| num_roots_kept(&node, shard_uid));
        assert_eq!(num_roots, expected, "memtrie roots of {shard_uid} on {account_id}");
    }
}

/// A memtrie keeps one root for each block the node applied for the shard, on
/// any branch, from the oldest kept height up.
fn num_roots_kept(node: &TestLoopNode, shard_uid: &ShardUId) -> usize {
    let chain = &node.client().chain;
    (oldest_kept_height(node)..=node.head().height)
        .flat_map(|height| {
            let blocks = node.store().chain_store().get_all_block_hashes_by_height(height);
            blocks.values().flatten().copied().collect_vec()
        })
        .filter(|block_hash| chain.get_chunk_extra(block_hash, shard_uid).is_ok())
        .count()
}

/// Memtrie GC drops the roots below the parent of the final executed block.
fn oldest_kept_height(node: &TestLoopNode) -> BlockHeight {
    let chain = &node.client().chain;
    // With spice, memtrie GC follows the final execution head.
    let final_executed = if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        chain.chain_store().spice_final_execution_head().unwrap()
    } else {
        node.final_head()
    };
    chain.get_block_header(&final_executed.last_block_hash).unwrap().prev_height().unwrap()
}

#[spice_only_test]
fn test_spice_memtrie_kept_while_rotated_out_shard_applies() {
    init_test_logger();

    // Setup: a node tracks a different shard each epoch, so at an epoch switch it stops tracking
    // the shard of the epoch that ends, and its apply results can arrive late.
    let epoch_length = 10;
    let num_shards: u64 = 3;
    let rotating = create_account_id("rotating");
    // The schedule repeats: in epoch `e` the node tracks shard `e % num_shards`.
    let schedule: Vec<Vec<ShardId>> =
        (0..num_shards).map(|shard_id| vec![ShardId::new(shard_id)]).collect();
    let apply_result_delay = Arc::new(RwLock::new(Duration::ZERO));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .num_shards(num_shards as usize)
        .epoch_length(epoch_length)
        .add_non_validator_client(&rotating)
        .config_modifier(move |config, index| {
            // Validators come first, so the rotating node is node 1.
            if index == 1 {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
            }
        })
        .spice_apply_result_delay_fn({
            let apply_result_delay = apply_result_delay.clone();
            let rotating = rotating.clone();
            move |account_id| {
                if account_id == &rotating { *apply_result_delay.read() } else { Duration::ZERO }
            }
        })
        .build();
    env.runner_for_account(&rotating).run_until_new_epoch();
    env.runner_for_account(&rotating).run_until_new_epoch();
    let (rotated_out_shard_uid, last_height) = {
        let node = env.node_for_account(&rotating);
        let head = node.head();
        let tracked =
            node.client().shard_tracker.tracked_shard_uids(&head.prev_block_hash).unwrap();
        let epoch_start_height =
            node.client().epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
        (tracked[0], epoch_start_height + epoch_length - 1)
    };
    let next_epoch_start_height = last_height + 1;
    env.runner_for_account(&rotating).run_until_head_height(last_height - 1);

    // Apply: the result of the epoch's last apply arrives after the head enters the next epoch,
    // where the node no longer tracks the shard.
    let block_production_delay = env.validator().client().config.min_block_production_delay.get();
    // Longer than the two blocks up to the next epoch's first block.
    *apply_result_delay.write() = 3 * block_production_delay;
    env.runner_for_account(&rotating).run_until_head_height(next_epoch_start_height);
    let node = env.node_for_account(&rotating);
    assert!(node.last_executed().height < last_height);
    // Check: the memtrie stays while the shard's last apply is pending.
    let tries = node.client().runtime_adapter.get_tries();
    assert!(tries.get_memtries(rotated_out_shard_uid).is_some());
    *apply_result_delay.write() = Duration::ZERO;

    // Check: the node executes past the epoch switch, and drops the memtrie of the shard it
    // rotated out of once its final execution head is in the next epoch.
    env.runner_for_account(&rotating).run_until(
        |node| {
            let final_execution_head =
                node.client().chain.chain_store().spice_final_execution_head().unwrap();
            final_execution_head.height >= next_epoch_start_height
        },
        Duration::seconds(10),
    );
    let node = env.node_for_account(&rotating);
    let tries = node.client().runtime_adapter.get_tries();
    assert!(tries.get_memtries(rotated_out_shard_uid).is_none());
    let tracked =
        node.client().shard_tracker.tracked_shard_uids(&node.head().prev_block_hash).unwrap();
    assert!(tries.get_memtries(tracked[0]).is_some());
}
