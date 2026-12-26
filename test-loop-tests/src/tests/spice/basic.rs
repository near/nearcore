use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::utils::account::{
    create_account_id, create_account_ids, create_validators_spec, validators_spec_clients,
};
use crate::utils::get_node_data;
use crate::utils::node::TestLoopNode;
use crate::utils::transactions::{
    TransactionRunner, execute_money_transfers_with_delay, get_anchor_hash,
};
use assert_matches::assert_matches;
use itertools::Itertools;
use near_async::messaging::{CanSend as _, Handler as _};
use near_async::test_loop::data::TestLoopData;
use near_async::time::Duration;
use near_chain::spice::core::get_last_certified_block_header;
use near_chain::{Error, Provenance};
use near_chain_configs::test_genesis::ValidatorsSpec;
use near_client::{GetBlock, ProcessTxRequest, Query, QueryError};
use near_client_primitives::types::GetBlockError;
use near_epoch_manager::epoch_sync::derive_epoch_sync_proof_from_last_block;
use near_network::types::NetworkRequests;
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::num_rational::Rational32;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::{create_test_signer, create_user_test_signer};
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{
    AccountId, AccountInfo, Balance, BlockId, BlockReference, Finality, Gas, ShardId, SpiceChunkId,
};
use near_primitives::version::PROTOCOL_VERSION;
use near_primitives::views::QueryRequest;
use near_store::adapter::StoreAdapter as _;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use testlib::fees_utils::FeeHelper;

#[spice_only_test]
fn test_spice_chain() {
    init_test_logger();

    let accounts: Vec<AccountId> =
        (0..100).map(|i| format!("account{}", i).parse().unwrap()).collect_vec();

    let num_block_producers = 4;
    let num_validators = 5;

    let block_and_chunk_producers =
        accounts.iter().take(num_block_producers).cloned().collect_vec();
    let validators_only: Vec<AccountId> =
        (0..num_validators).map(|i| format!("validator{i}").parse().unwrap()).collect_vec();

    let epoch_length = 10;
    // With each block producer tracking more than one shard we are more likely to find bugs of
    // chunks being processed inconsistently.
    // More than one shard in total allows testing cross-shard communications.
    let shard_layout =
        ShardLayout::multi_shard_custom(vec![accounts[accounts.len() / 2].clone()], 1);
    // Skewed stakes keep the producer set stable across reward epochs: with equal
    // stakes a producer that misses its first post-genesis chunk can earn few enough
    // rewards to get replaced, and spice test-loop has no state sync for new producers.
    let all_validators: Vec<AccountInfo> = block_and_chunk_producers
        .iter()
        .map(|account_id| AccountInfo {
            public_key: create_test_signer(account_id.as_str()).public_key(),
            account_id: account_id.clone(),
            amount: Balance::from_near(10_000),
        })
        .chain(validators_only.iter().map(|account_id| AccountInfo {
            public_key: create_test_signer(account_id.as_str()).public_key(),
            account_id: account_id.clone(),
            amount: Balance::from_near(100),
        }))
        .collect();
    let validators_spec = ValidatorsSpec::raw(
        all_validators,
        num_block_producers as u64,
        num_block_producers as u64,
        num_validators as u64,
    );

    const INITIAL_BALANCE: Balance = Balance::from_near(1_000_000);
    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .shard_layout(shard_layout.clone())
        .validators_spec(validators_spec)
        .add_user_accounts(&accounts, INITIAL_BALANCE)
        .genesis_height(10000)
        .build();

    let client_handles =
        env.node_datas.iter().map(|data| data.client_sender.actor_handle()).collect_vec();

    // TODO(spice): Should be able to use execute_money_transfers here eventually. It shouldn't reach into
    // runtime directly though, or do it correctly with separated execution and chunks.

    let client = env.node(0).client();
    let epoch_manager = client.epoch_manager.clone();

    let node_datas = &env.node_datas;
    let get_balance = |test_loop_data: &mut TestLoopData, account: &AccountId, epoch_id| {
        let shard_id = shard_layout.account_id_to_shard_id(account);
        let cp =
            &epoch_manager.get_epoch_chunk_producers_for_shard(&epoch_id, shard_id).unwrap()[0];
        let node_data = get_node_data(node_datas, cp);
        let node = TestLoopNode { data: test_loop_data, node_data };
        node.query_balance(account)
    };

    let epoch_id = client.chain.head().unwrap().epoch_id;
    for account in &accounts {
        let got_balance = get_balance(&mut env.test_loop.data, account, epoch_id);
        assert_eq!(got_balance, INITIAL_BALANCE);
    }

    let (sent_txs, balance_changes) =
        schedule_send_money_txs(&env.node_datas, &accounts, &env.test_loop);

    let mut observed_txs = HashSet::new();
    env.test_loop.run_until(
        |test_loop_data| {
            let clients = client_handles
                .iter()
                .map(|handle| &test_loop_data.get(&handle).client)
                .collect_vec();

            let head = clients[0].chain.final_head().unwrap();
            let block = clients[0].chain.get_block(&head.last_block_hash).unwrap();

            let height = head.height;
            let chunk_mask = block.header().chunk_mask();
            assert_eq!(chunk_mask, vec![true; chunk_mask.len()]);

            for chunk in block.chunks().iter() {
                for client in &clients {
                    let Ok(chunk) = client.chain.get_chunk(&chunk.chunk_hash()) else {
                        continue;
                    };
                    for tx in chunk.to_transactions() {
                        observed_txs.insert(tx.get_hash());
                    }
                    assert_eq!(chunk.prev_outgoing_receipts(), vec![]);
                }
            }

            height > 10030
        },
        Duration::seconds(35),
    );

    assert_eq!(*sent_txs.lock(), observed_txs);

    let epoch_id = env.node(0).head().epoch_id;

    assert!(!balance_changes.is_empty());
    for (account, balance_change) in &balance_changes {
        let got_balance = get_balance(&mut env.test_loop.data, account, epoch_id);
        let want_balance = Balance::from_yoctonear(
            (INITIAL_BALANCE.as_yoctonear() as i128 + balance_change).try_into().unwrap(),
        );
        assert_eq!(got_balance, want_balance);
        assert_ne!(*balance_change, 0);
    }
}

/// Layout order differs from numeric shard id order.
#[spice_only_test]
fn test_spice_chain_with_shard_ids_256_and_1() {
    test_spice_chain_with_shard_ids_impl(vec![ShardId::new(256), ShardId::new(1)]);
}

/// Layout order differs from storage key order: little-endian keys sort 256 before 1.
#[spice_only_test]
fn test_spice_chain_with_shard_ids_1_and_256() {
    test_spice_chain_with_shard_ids_impl(vec![ShardId::new(1), ShardId::new(256)]);
}

/// Checks that chunk application and witness validation apply incoming receipts in the same
/// shard order, which does not depend on storage key order or numeric shard id order.
fn test_spice_chain_with_shard_ids_impl(shard_ids_in_layout_order: Vec<ShardId>) {
    init_test_logger();

    let accounts = create_account_ids(["account0", "account1", "account2", "account3"]).to_vec();
    let shard_layout = ShardLayout::v2(vec![accounts[2].clone()], shard_ids_in_layout_order, None);
    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        .validators(2, 0)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    let delay_between_transfers = Duration::ZERO;
    execute_money_transfers_with_delay(
        &mut env.test_loop,
        &env.node_datas,
        &accounts,
        delay_between_transfers,
    )
    .unwrap();
}

#[spice_only_test]
fn test_spice_chain_with_delayed_execution() {
    init_test_logger();

    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");

    let num_producers = 2;
    let num_validators = 0;
    let validators_spec = create_validators_spec(num_producers, num_validators);
    let clients = validators_spec_clients(&validators_spec);

    let producer_account = clients[0].clone();
    let mut env = TestLoopBuilder::new()
        .validators_spec(validators_spec)
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(0))
        .delay_warmup()
        .build();

    let execution_delay = 4;
    // We delay endorsements to simulate slow execution validation causing execution to lag behind.
    env.delay_endorsements_propagation(execution_delay);

    env = env.warmup();

    let tx = env.node_for_account(&producer_account).tx_send_money(
        &sender,
        &receiver,
        Balance::from_near(1),
    );
    env.runner_for_account(&producer_account).run_tx(tx, Duration::seconds(10));

    let view_account_result =
        env.node_for_account(&producer_account).view_account_query(&receiver).unwrap();
    assert_eq!(view_account_result.amount, Balance::from_near(1));
}

/// Test that consensus cannot be more than one epoch ahead of certification.
/// In case execution is lagging, the current epoch will be prolonged until
/// certification catches up.
#[spice_only_test]
fn test_spice_epoch_gated_by_certification() {
    init_test_logger();

    let num_producers = 2;
    let num_validators = 0;

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .validators(num_producers, num_validators)
        .delay_warmup()
        .build();
    let execution_delay = 2 * epoch_length;
    env.delay_endorsements_propagation(execution_delay);
    env = env.warmup();

    // With the delay active, verify the consensus chain can still produce many
    // blocks and the epoch advances but only one epoch ahead of the last
    // certified block's epoch.
    let starting_epoch_id = env.node(0).head().epoch_id;
    env.node_runner(0).run_until(
        |node| {
            let head = node.head();
            let client = node.client();
            let chain_store = &client.chain.chain_store;
            let last_cert = get_last_certified_block_header(chain_store, &head.last_block_hash)
                .expect("last certified block should be queryable");
            let epoch_manager = client.epoch_manager.as_ref();
            let head_epoch_height =
                epoch_manager.get_epoch_info(&head.epoch_id).unwrap().epoch_height();
            let cert_epoch_height =
                epoch_manager.get_epoch_info(last_cert.epoch_id()).unwrap().epoch_height();
            assert!(
                head_epoch_height <= cert_epoch_height + 1,
                "head epoch {head_epoch_height} more than 1 ahead of cert epoch {cert_epoch_height}",
            );
            head.height >= 5 * epoch_length && head.epoch_id != starting_epoch_id
        },
        Duration::seconds(30),
    );

    // Lift the delay and wrap up the current epoch. The chain should go back to transitioning epochs normally.
    env.delay_endorsements_propagation(0);
    env.node_runner(0).run_until_new_epoch();
    let current_epoch_id = env.node(0).head().epoch_id;
    env.node_runner(0).run_for_number_of_blocks(epoch_length as usize);
    let new_epoch_id = env.node(0).head().epoch_id;
    assert_ne!(
        current_epoch_id, new_epoch_id,
        "epoch should have advanced after delay is lifted with normal amount of blocks"
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_epoch_gated_by_certification_ends_on_final_block() {
    init_test_logger();

    // BlocksByHeight needs more than 2 nodes to keep the chain moving.
    let epoch_length = 10;
    let mut env =
        TestLoopBuilder::new().epoch_length(epoch_length).validators(4, 0).delay_warmup().build();

    // Setup: execution lags consensus by more than an epoch, so certification holds the
    // epoch open past its estimated end.
    env.delay_endorsements_propagation(2 * epoch_length);
    env = env.warmup();
    env.node_runner(0).run_until(
        |node| {
            let head = node.head();
            let epoch_manager = node.client().epoch_manager.as_ref();
            let epoch_start = epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
            head.height > epoch_start + epoch_length + 2
        },
        Duration::seconds(300),
    );
    let extended_epoch_id = env.node(0).head().epoch_id;

    // Apply: skip four heights while certification catches up, so the block where
    // certification reaches the epoch likely follows a skipped height.
    let head_height = env.node(0).head().height;
    let dropped_heights: HashSet<_> = (1..8).step_by(2).map(|i| head_height + i).collect();
    let dropped = env.add_drop_condition(DropCondition::BlocksByHeight(dropped_heights));
    env.delay_endorsements_propagation(0);
    env.test_loop.run_for(Duration::seconds(15));
    dropped.remove();
    env.node_runner(0)
        .run_until(|node| node.head().epoch_id != extended_epoch_id, Duration::seconds(300));
    // Two more epochs, so an epoch sync proof can target an epoch after the extended one.
    env.node_runner(0).run_for_number_of_blocks(2 * epoch_length as usize);

    // Check: every epoch ends on a block that advances finality, so its grandparent is the
    // last final block and the three blocks have consecutive heights. The two blocks after
    // that final block carry approvals from the next epoch's block producers, so finality
    // across the switch has a quorum of the next epoch's set.
    let node = env.node(0);
    let chain_store = node.client().chain.chain_store();
    let epoch_manager = node.client().epoch_manager.as_ref();
    let mut child = chain_store.get_block_header(&node.head().last_block_hash).unwrap();
    let mut epoch_ends = 0;
    let mut latest_epoch_last_block = None;
    let genesis_height = node.client().chain.genesis().height();
    while child.height() > genesis_height {
        let last = chain_store.get_block_header(child.prev_hash()).unwrap();
        if last.epoch_id() != child.epoch_id() && last.height() > genesis_height {
            epoch_ends += 1;
            latest_epoch_last_block.get_or_insert_with(|| *last.hash());
            let second_last = chain_store.get_block_header(last.prev_hash()).unwrap();
            assert_eq!(
                last.last_final_block(),
                second_last.prev_hash(),
                "epoch {:?} ends at height {} whose grandparent is not final",
                last.epoch_id(),
                last.height()
            );
            assert_eq!(
                second_last.height() + 1,
                last.height(),
                "epoch {:?} ends after a skipped height",
                last.epoch_id()
            );
            // The approvers of a block are set by its parent.
            for block in [&second_last, &last] {
                let approvers =
                    epoch_manager.get_epoch_block_approvers_ordered(block.prev_hash()).unwrap();
                assert!(
                    approvers.iter().any(|approver| approver.stake_next_epoch > Balance::ZERO),
                    "block at height {} lacks approvals from the next epoch",
                    block.height()
                );
            }
        }
        child = last;
    }
    assert!(epoch_ends >= 2, "too few epoch ends checked");

    // Check: an epoch sync proof through the latest finished epoch, which covers the
    // extended epoch, verifies.
    let latest_epoch_last_block = latest_epoch_last_block.unwrap();
    let proof = derive_epoch_sync_proof_from_last_block(
        &node.store().epoch_store(),
        &latest_epoch_last_block,
        false,
    )
    .expect("failed to derive epoch sync proof");
    node.client()
        .sync_handler
        .epoch_sync
        .verify_proof(&proof.into_v1(), epoch_manager)
        .expect("epoch sync proof does not verify");
}

/// Sets up a spice env with delayed endorsements so execution lags behind
/// consensus, and runs until there is a gap of at least 3 blocks.
fn setup_spice_env_with_execution_delay() -> (TestLoopEnv, AccountId) {
    let num_producers = 2;
    let num_validators = 0;
    let validators_spec = create_validators_spec(num_producers, num_validators);
    let clients = validators_spec_clients(&validators_spec);

    let producer_account = clients[0].clone();
    let env = TestLoopBuilder::new().validators_spec(validators_spec).delay_warmup().build();

    let execution_delay = 4;
    env.delay_endorsements_propagation(execution_delay);

    let mut env = env.warmup();

    env.runner_for_account(&producer_account).run_until(
        |node| {
            let head = node.head();
            let execution_head = node.last_executed();
            head.height > execution_head.height + 2
        },
        Duration::seconds(20),
    );

    (env, producer_account)
}

#[spice_only_test]
fn test_spice_rpc_get_block_by_finality() {
    init_test_logger();
    let (mut env, producer_account) = setup_spice_env_with_execution_delay();

    let execution_head = env.node_for_account(&producer_account).last_executed();
    let final_head = env.node_for_account(&producer_account).final_head();

    let mut node = env.node_for_account_mut(&producer_account);
    let view_client = node.view_client_actor();
    let block_none =
        view_client.handle(GetBlock(BlockReference::Finality(Finality::None))).unwrap();
    assert_eq!(block_none.header.height, execution_head.height);
    let block_final =
        view_client.handle(GetBlock(BlockReference::Finality(Finality::Final))).unwrap();
    assert!(block_final.header.height <= execution_head.height);
    assert!(block_final.header.height <= final_head.height);
    let block_doomslug =
        view_client.handle(GetBlock(BlockReference::Finality(Finality::DoomSlug))).unwrap();
    assert!(block_doomslug.header.height <= execution_head.height);
}

#[spice_only_test]
fn test_spice_rpc_unknown_block_past_execution_head() {
    init_test_logger();
    let (mut env, producer_account) = setup_spice_env_with_execution_delay();

    let execution_head = env.node_for_account(&producer_account).last_executed();
    let consensus_head = env.node_for_account(&producer_account).head();
    assert!(consensus_head.height > execution_head.height + 1);

    let mut node = env.node_for_account_mut(&producer_account);
    let view_client = node.view_client_actor();

    // Query by height within execution head: should succeed
    let result = view_client
        .handle(GetBlock(BlockReference::BlockId(BlockId::Height(execution_head.height))));
    assert!(result.is_ok(), "block at execution_head height should be found");

    // Query by height past execution head: should return UnknownBlock
    let result = view_client
        .handle(GetBlock(BlockReference::BlockId(BlockId::Height(consensus_head.height))));
    assert!(
        matches!(result, Err(GetBlockError::UnknownBlock { .. })),
        "block past execution_head should be unknown, got: {result:?}"
    );

    // Query by hash of the consensus head (not yet executed): should return UnknownBlock
    let result = view_client
        .handle(GetBlock(BlockReference::BlockId(BlockId::Hash(consensus_head.last_block_hash))));
    assert!(
        matches!(result, Err(GetBlockError::UnknownBlock { .. })),
        "block at consensus_head hash should be unknown, got: {result:?}"
    );

    // Query by finality None: should succeed and return execution head
    let block_none =
        view_client.handle(GetBlock(BlockReference::Finality(Finality::None))).unwrap();
    assert_eq!(block_none.header.height, execution_head.height);

    // Query handle_query by height past execution head: should return UnknownBlock
    let query_result = view_client.handle(Query::new(
        BlockReference::BlockId(BlockId::Height(consensus_head.height)),
        QueryRequest::ViewAccount { account_id: "account0".parse().unwrap() },
    ));
    assert!(
        matches!(query_result, Err(QueryError::UnknownBlock { .. })),
        "query past execution_head should be unknown block, got: {query_result:?}"
    );
}

#[spice_only_test]
fn test_restart_rpc_node() {
    init_test_logger();

    let num_producers = 1;
    let num_validators = 0;

    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");

    let mut env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(0))
        .enable_rpc()
        .build();

    let rpc_id = crate::utils::account::rpc_account_id();
    let node_account = env.node_datas[0].account_id.clone();
    assert_ne!(rpc_id, node_account);

    env.rpc_runner().run_until_head_height(5);
    let rpc_identifier = env.get_node_data_by_account_id(&rpc_id).identifier.clone();
    let killed_rpc_state = env.kill_node(&rpc_identifier);

    let tx = env.node(0).tx_send_money(&sender, &receiver, Balance::from_near(1));
    env.node_runner(0).run_tx(tx, Duration::seconds(20));

    let new_rpc_identifier = format!("{}-restart", rpc_identifier);
    env.restart_node(&new_rpc_identifier, killed_rpc_state);
    // After restart new node_datas are created.

    assert_ne!(env.rpc_node().head().height, env.node(0).head().height);

    env.rpc_runner().run_for_number_of_blocks(5);

    let view_account_result = env.rpc_node().view_account_query(&receiver).unwrap();
    assert_eq!(view_account_result.amount, Balance::from_near(1));
}

#[spice_only_test]
fn test_restart_producer_node() {
    init_test_logger();

    let num_producers = 4;
    let num_validators = 0;

    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let shard_layout = ShardLayout::multi_shard_custom(vec![create_account_id("zzzz")], 3);
    // Keeping both sender and receiver in the same shards makes it easier to send and track
    // transaction on the correct node.
    assert_eq!(
        shard_layout.account_id_to_shard_id(&sender),
        shard_layout.account_id_to_shard_id(&receiver)
    );

    let env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .shard_layout(shard_layout.clone())
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(0))
        .delay_warmup()
        .build();

    let execution_delay = 2;
    // Delay is required to make sure that new blocks processing doesn't trigger requests for
    // missing data.
    env.delay_endorsements_propagation(execution_delay);

    let mut env = env.warmup();

    let epoch_id = env.node(0).head().epoch_id;
    let shard_id = shard_layout.account_id_to_shard_id(&receiver);
    let epoch_manager = env.node(0).client().epoch_manager.clone();
    let producers = epoch_manager.get_epoch_chunk_producers_for_shard(&epoch_id, shard_id).unwrap();

    let restart_account = producers[0].clone();
    let stable_account = producers[1].clone();

    env.runner_for_account(&restart_account).run_until_head_height(5);
    let restart_identifier = env.get_node_data_by_account_id(&restart_account).identifier.clone();
    let killed_node_state = env.kill_node(&restart_identifier);

    let tx = env.node_for_account(&stable_account).tx_send_money(
        &sender,
        &receiver,
        Balance::from_near(1),
    );
    env.runner_for_account(&stable_account).run_tx(tx, Duration::seconds(20));

    let new_node_identifier = format!("{}-restart", restart_identifier);
    env.restart_node(&new_node_identifier, killed_node_state);
    // After restart new node_datas are created.

    assert_ne!(
        env.node_for_account(&restart_account).head().height,
        env.node_for_account(&stable_account).head().height
    );

    env.runner_for_account(&restart_account).run_for_number_of_blocks(10);

    let view_account_result =
        env.node_for_account(&restart_account).view_account_query(&receiver).unwrap();
    assert_eq!(view_account_result.amount, Balance::from_near(1));
}

/// After `add_node`, call `delay_endorsements_propagation` again so the new node's account
/// gets its endorsement-delay rule. Rules are tracked per account, so existing nodes aren't
/// instrumented twice, and a restarted node keeps the rule of its account.
#[spice_only_test]
fn test_spice_delay_endorsements_propagation_instruments_added_node() {
    init_test_logger();

    let validators_spec = create_validators_spec(2, 0);
    let clients = validators_spec_clients(&validators_spec);
    let env = TestLoopBuilder::new().validators_spec(validators_spec).delay_warmup().build();

    env.delay_endorsements_propagation(2);
    let mut env = env.warmup();
    env.node_runner(0).run_until_head_height(5);

    let has_rule = |env: &TestLoopEnv, account: &AccountId| {
        get_node_data(&env.node_datas, account).endorsement_delay().rule.get().is_some()
    };
    assert!(has_rule(&env, &clients[0]));

    let new_account = create_account_id("new_node");
    let new_identifier = "new_node";
    let node_state = env.node_state_builder().account_id(&new_account).build();
    env.add_node(new_identifier, node_state);
    assert!(!has_rule(&env, &new_account));

    // Re-run to cover the new account; the accounts covered before keep their one rule.
    env.delay_endorsements_propagation(2);
    assert!(has_rule(&env, &new_account));

    // Chain keeps progressing.
    env.node_runner(0).run_for_number_of_blocks(5);
}

#[spice_only_test]
fn test_restart_validator_node() {
    init_test_logger();

    let num_producers = 1;
    let num_validators = 1;

    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");

    let env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(0))
        .delay_warmup()
        .build();

    let execution_delay = 2;
    // Delay is required to make sure that new blocks processing doesn't trigger requests of
    // missing data.
    env.delay_endorsements_propagation(execution_delay);

    let mut env = env.warmup();

    let epoch_id = env.node(0).head().epoch_id;
    let epoch_manager = env.node(0).client().epoch_manager.clone();
    let producer = epoch_manager
        .get_epoch_chunk_producers(&epoch_id)
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
        .take_account_id();

    let validator_account: AccountId =
        env.node_datas.iter().find(|data| data.account_id != producer).unwrap().account_id.clone();

    env.runner_for_account(&producer).run_until_head_height(5);
    let validator_identifier =
        env.get_node_data_by_account_id(&validator_account).identifier.clone();
    // Save block hash from validator before killing it.
    let validator_block_hash = env.node_for_account(&validator_account).head().last_block_hash;
    let killed_node_state = env.kill_node(&validator_identifier);

    let tx = SignedTransaction::send_money(
        1,
        sender.clone(),
        receiver.clone(),
        &create_user_test_signer(&sender),
        Balance::from_near(1),
        validator_block_hash,
    );
    let tx_processor_sender = env.get_node_data_by_account_id(&producer).rpc_handler_sender.clone();
    let retry_when_congested = false;
    let mut tx_runner = TransactionRunner::new(tx, retry_when_congested);
    let future_spawner = env.test_loop.future_spawner("TransactionRunner");

    let start_height = env.node_for_account(&producer).head().height;
    env.runner_for_account(&producer).run_until(
        |node| {
            let client = node.client();
            if let Poll::Ready(tx_res) =
                tx_runner.poll(&tx_processor_sender, client, &future_spawner)
            {
                panic!("Transaction executed without validator in place, result: {tx_res:?}");
            }
            node.head().height > start_height + 5
        },
        Duration::seconds(5),
    );

    let new_node_identifier = format!("{}-restart", validator_identifier);
    env.restart_node(&new_node_identifier, killed_node_state);
    // After restart new node_datas are created.

    assert_ne!(
        env.node_for_account(&producer).head().height,
        env.node_for_account(&validator_account).head().height
    );

    let view_account_result =
        env.node_for_account(&producer).view_account_query(&receiver).unwrap();
    assert_eq!(view_account_result.amount, Balance::from_near(0));

    env.runner_for_account(&producer).run_for_number_of_blocks(10);

    let view_account_result =
        env.node_for_account(&producer).view_account_query(&receiver).unwrap();
    assert_eq!(view_account_result.amount, Balance::from_near(1));
}

#[spice_only_test]
fn test_spice_chain_with_missing_chunks() {
    init_test_logger();
    let accounts: Vec<AccountId> =
        (0..100).map(|i| create_account_id(&format!("account{}", i))).collect_vec();

    // With 2 shards and 4 producers we should still be able to include all transactions
    // when one of the producers starts missing chunks.
    let num_producers = 4;
    let num_validators = 0;
    let boundary_account = accounts[accounts.len() / 2].clone();
    let shard_layout = ShardLayout::multi_shard_custom(vec![boundary_account], 1);

    const INITIAL_BALANCE: Balance = Balance::from_near(1_000_000);

    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        .validators(num_producers, num_validators)
        .add_user_accounts(&accounts, INITIAL_BALANCE)
        .enable_rpc()
        .build();

    let epoch_manager = env.rpc_node().client().epoch_manager.clone();
    let head_epoch_id = *env.rpc_node().head_block().header().epoch_id();
    let node_with_missing_chunks_account = epoch_manager
        .get_epoch_chunk_producers(&head_epoch_id)
        .unwrap()
        .swap_remove(0)
        .take_account_id();
    env.runner_for_account(&node_with_missing_chunks_account).send_adversarial_message(
        near_client::NetworkAdversarialMessage::AdvProduceChunks(
            near_client::client_actor::AdvProduceChunksMode::StopProduce,
        ),
    );

    for account in &accounts {
        let got_balance = env.rpc_node().query_balance(account);
        assert_eq!(got_balance, INITIAL_BALANCE);
    }

    // We cannot use rpc_node to schedule transactions since it may direct transactions to
    // producer with missing chunks.
    let node_data = env
        .node_datas
        .iter()
        .find(|node_data| node_data.account_id != node_with_missing_chunks_account)
        .unwrap()
        .clone();
    let (sent_txs, balance_changes) =
        schedule_send_money_txs(&[node_data], &accounts, &env.test_loop);

    // A final result requires the whole receipt tree to resolve, including the gas-refund
    // receipt, so balances have fully settled once every transaction reaches one.
    let mut finalized_txs = HashSet::new();
    env.rpc_runner().run_until(
        |node| {
            let sent_txs = sent_txs.lock();
            if sent_txs.len() < accounts.len() {
                return false;
            }
            for tx_hash in sent_txs.iter() {
                if !finalized_txs.contains(tx_hash)
                    && node.get_final_transaction_result(tx_hash).is_ok()
                {
                    finalized_txs.insert(*tx_hash);
                }
            }
            finalized_txs.len() == sent_txs.len()
        },
        Duration::seconds(200),
    );

    {
        let node = env.rpc_node();
        let client = node.client();
        let mut block =
            client.chain.get_block(&client.chain.final_head().unwrap().last_block_hash).unwrap();
        let mut missed_execution = false;
        let mut have_missing_chunks = false;
        while !block.header().is_genesis() {
            for chunk in block.chunks().iter_raw() {
                if !chunk.is_new_chunk(block.header().height()) {
                    have_missing_chunks = true;
                }
            }

            if !client.chain.spice_core_reader.all_execution_results_exist(block.header()).unwrap()
            {
                let execution_results = client
                    .chain
                    .spice_core_reader
                    .get_execution_results_by_shard_id(block.header())
                    .unwrap();
                missed_execution = true;
                println!(
                    "not all execution result for block at height: {}; execution_results: {:?}",
                    block.header().height(),
                    execution_results
                );
            }
            block = client.chain.get_block(block.header().prev_hash()).unwrap();
        }

        assert!(!missed_execution, "some of the blocks are missing execution results");
        assert!(have_missing_chunks);
    }

    assert!(!balance_changes.is_empty());
    for (account, balance_change) in &balance_changes {
        let got_balance = env.rpc_node().query_balance(account);
        let want_balance = Balance::from_yoctonear(
            (INITIAL_BALANCE.as_yoctonear() as i128 + balance_change).try_into().unwrap(),
        );
        assert_eq!(got_balance, want_balance);
        assert_ne!(*balance_change, 0);
    }
}

/// Verifies that validator-only nodes (non-chunk-producers) do not emit
/// SpiceDistributorOutgoingReceipts / SpiceDistributorStateWitness messages.
/// These nodes track and execute shards but should not distribute witnesses
/// or receipt proofs since only chunk producers are allowed to do so.
#[spice_only_test]
fn test_spice_validator_only_does_not_distribute_witness_and_receipts() {
    init_test_logger();

    let num_producers = 2;
    let num_validators = 2;

    let env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .num_shards(2)
        .delay_warmup()
        .build();

    // Add observing rules on validator-only nodes to track any
    // SpicePartialData messages they attempt to send. These messages are the
    // downstream network effect of handling SpiceDistributorOutgoingReceipts
    // and SpiceDistributorStateWitness, so their absence proves no distribution
    // happened.
    let spice_data_sent_count = Arc::new(AtomicUsize::new(0));
    for i in num_producers..env.node_datas.len() {
        let counter = spice_data_sent_count.clone();
        env.node_network(i).observe_messages(
            NetworkRequestsMatcher::new(|request| {
                matches!(request, NetworkRequests::SpicePartialData { .. })
            }),
            move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            },
        );
    }

    let mut env = env.warmup();

    // Run long enough for multiple blocks to be executed across all shards.
    env.node_runner(0).run_until_head_height_with_timeout(15, Duration::seconds(20));

    assert_eq!(
        spice_data_sent_count.load(Ordering::SeqCst),
        0,
        "validator-only nodes must not distribute witnesses or receipt proofs"
    );
}

/// Verifies that validator-only nodes (non-chunk-producers) still send
/// SpiceChunkEndorsement messages even though they do not distribute witnesses
/// or receipt proofs.
#[spice_only_test]
fn test_spice_validator_only_sends_endorsements() {
    init_test_logger();

    let num_producers = 2;
    let num_validators = 2;

    let env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .num_shards(2)
        .delay_warmup()
        .build();

    // Add observing rules on validator-only nodes to count outgoing
    // SpiceChunkEndorsement messages.
    let endorsement_count = Arc::new(AtomicUsize::new(0));
    for i in num_producers..env.node_datas.len() {
        let counter = endorsement_count.clone();
        env.node_network(i).observe_messages(
            NetworkRequestsMatcher::new(|request| {
                matches!(request, NetworkRequests::SpiceChunkEndorsement(..))
            }),
            move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            },
        );
    }

    let mut env = env.warmup();

    // Run long enough for multiple blocks to be executed across all shards.
    env.node_runner(0).run_until_head_height_with_timeout(15, Duration::seconds(20));

    assert!(
        endorsement_count.load(Ordering::SeqCst) > 0,
        "validator-only nodes must send chunk endorsements"
    );
}

fn schedule_send_money_txs(
    node_datas: &[crate::setup::state::NodeExecutionData],
    accounts: &[AccountId],
    test_loop: &near_async::test_loop::TestLoopV2,
) -> (Arc<Mutex<HashSet<near_primitives::hash::CryptoHash>>>, HashMap<AccountId, i128>) {
    let sent_txs = Arc::new(Mutex::new(HashSet::new()));
    let mut balance_changes = HashMap::new();
    let node_data = Arc::new(node_datas.to_vec());
    for (i, sender) in accounts.iter().cloned().enumerate() {
        let amount = Balance::from_near(1).checked_mul((i + 1).try_into().unwrap()).unwrap();
        let receiver = accounts[(i + 1) % accounts.len()].clone();
        *balance_changes.entry(sender.clone()).or_default() -= amount.as_yoctonear() as i128;
        *balance_changes.entry(receiver.clone()).or_default() += amount.as_yoctonear() as i128;

        let node_data = node_data.clone();
        let sent_txs = sent_txs.clone();
        test_loop.send_adhoc_event_with_delay(
            format!("transaction {}", i),
            Duration::milliseconds(100 * i as i64),
            move |data| {
                let clients = node_data
                    .iter()
                    .map(|test_data| &data.get(&test_data.client_sender.actor_handle()).client)
                    .collect_vec();

                let anchor_hash = get_anchor_hash(&clients);

                let tx = SignedTransaction::send_money(
                    1,
                    sender.clone(),
                    receiver.clone(),
                    &create_user_test_signer(&sender),
                    amount,
                    anchor_hash,
                );
                sent_txs.lock().insert(tx.get_hash());
                let process_tx_request = ProcessTxRequest {
                    transaction: tx.into(),
                    is_forwarded: false,
                    check_only: false,
                };
                node_data[i % clients.len()].rpc_handler_sender.send(process_tx_request);
            },
        );
    }
    (sent_txs, balance_changes)
}

#[spice_only_test]
fn test_spice_total_supply_decreases_with_gas_burn() {
    init_test_logger();

    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");

    let gas_price = Balance::from_yoctonear(100_000_000);
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .gas_prices(gas_price, gas_price)
        // No epoch reward, so only the burn changes the supply.
        .max_inflation_rate(Rational32::new(0, 1))
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .build();

    let initial_total_supply = env.validator().head_block().header().total_supply();
    let runtime_config =
        env.validator().client().runtime_adapter.get_runtime_config(PROTOCOL_VERSION).clone();
    let transfer_cost = FeeHelper::new(runtime_config, gas_price).transfer_cost();

    let tx = env.validator().tx_send_money(&sender, &receiver, Balance::from_near(1));
    env.validator_runner().run_tx(tx, Duration::seconds(10));

    // A block subtracts the burn of the blocks it newly certifies.
    let head_height = env.validator().head().height;
    env.validator_runner().run_until_certified(head_height);
    assert_eq!(
        env.validator().head_block().header().total_supply(),
        initial_total_supply.checked_sub(transfer_cost).unwrap(),
        "total_supply should decrease by exactly the burnt fees once they are certified",
    );
}

#[spice_only_test]
fn test_spice_transaction_burns_gas_at_prev_block_gas_price() {
    init_test_logger();

    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let min_gas_price = Balance::from_yoctonear(100_000_000);
    let max_gas_price = min_gas_price.checked_mul(20).unwrap();
    // A transfer burns about 446 Ggas, more than half of this limit, so the price goes up.
    let chunk_gas_limit = Gas::from_gigagas(500);
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .gas_limit(chunk_gas_limit)
        .gas_prices(min_gas_price, max_gas_price)
        .gas_price_adjustment_rate(Rational32::new(1, 10))
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .build();

    let num_transactions = 10;
    let transfer_amount = Balance::from_millinear(1);
    let mut tx_hashes = Vec::new();
    for _ in 0..num_transactions {
        let tx = env.validator().tx_send_money(&sender, &receiver, transfer_amount);
        tx_hashes.push(env.validator().submit_tx(tx));
        env.validator_runner().run_for_number_of_blocks(1);
    }

    let mut num_blocks_with_changed_gas_price = 0;
    for tx_hash in tx_hashes {
        let outcome_with_proof =
            env.validator_runner().run_until_outcome_available(tx_hash, Duration::seconds(20));
        let block = env.validator().block(outcome_with_proof.block_hash);
        let prev_block = env.validator().block(*block.header().prev_hash());
        let prev_block_gas_price = prev_block.header().next_gas_price();
        if block.header().next_gas_price() != prev_block_gas_price {
            num_blocks_with_changed_gas_price += 1;
        }
        let outcome = outcome_with_proof.outcome_with_id.outcome;
        let expected_tokens_burnt =
            prev_block_gas_price.checked_mul(u128::from(outcome.gas_burnt.as_gas())).unwrap();
        assert_eq!(outcome.tokens_burnt, expected_tokens_burnt);
    }
    assert!(num_blocks_with_changed_gas_price > 0);
}

#[spice_only_test]
fn test_spice_block_rejected_on_chunk_execution_root_mismatch() {
    init_test_logger();

    let validators_spec = create_validators_spec(1, 0);
    let producer = validators_spec_clients(&validators_spec)[0].clone();
    let mut env = TestLoopBuilder::new().validators_spec(validators_spec).build();

    let mut node = env.node_mut(0);
    let client = &mut node.client_actor().client;

    // Use an already-produced block: it carries valid doomslug approvals, so
    // processing the tampered copy reaches the chunk_execution_root check instead
    // of failing the earlier approvals check. Tampering keeps height and prev, so
    // its approvals stay valid; only the header hash changes.
    let head = client.chain.head().unwrap();
    let mut block = client.chain.get_block(&head.last_block_hash).unwrap();

    // Tamper the committed root, then resign so the block is otherwise valid and
    // reaches the chunk_execution_root check rather than failing signature first.
    let tampered_root = CryptoHash::hash_bytes(b"tampered chunk execution root");
    let signer = create_test_signer(producer.as_str());
    {
        let block = Arc::make_mut(&mut block);
        block.mut_header().set_chunk_execution_root(tampered_root);
        block.mut_header().resign(&signer);
    }

    let result = client.process_block_test(block.into(), Provenance::NONE);
    assert_matches!(result, Err(Error::InvalidChunkExecutionRoot(_)));
}

#[spice_only_test]
fn test_spice_block_rejected_on_non_default_prev_state_root() {
    init_test_logger();

    let validators_spec = create_validators_spec(1, 0);
    let producer = validators_spec_clients(&validators_spec)[0].clone();
    let mut env = TestLoopBuilder::new().validators_spec(validators_spec).build();

    let mut node = env.node_mut(0);
    let client = &mut node.client_actor().client;

    // Use an already-produced block: it carries valid doomslug approvals, so
    // processing the tampered copy reaches the state root check instead of
    // failing the earlier approvals check.
    let head = client.chain.head().unwrap();
    let mut block = client.chain.get_block(&head.last_block_hash).unwrap();
    assert_eq!(block.header().prev_state_root(), &CryptoHash::default());

    // With spice the header state root must stay default. Set it to something else
    // and resign so the block is otherwise valid.
    let signer = create_test_signer(producer.as_str());
    {
        let block = Arc::make_mut(&mut block);
        block.mut_header().set_prev_state_root(CryptoHash::hash_bytes(b"non-default state root"));
        block.mut_header().resign(&signer);
    }

    // `start_process_block` returns after validation. If the block passed validation,
    // `process_block_test` would wait for chunk application, which runs as test loop events.
    let result = client.start_process_block(block.into(), Provenance::NONE);
    assert_matches!(result, Err(Error::InvalidStateRoot));
}

#[spice_only_test]
fn test_spice_chunk_certifying_block_index() {
    init_test_logger();

    let env = TestLoopBuilder::new().validators(2, 0).delay_warmup().build();
    // Certification lags consensus, so at the final head older chunks are
    // certified by final blocks while recent ones are not certified yet.
    env.delay_endorsements_propagation(4);
    let mut env = env.warmup();

    let genesis_height = env.node(0).client().chain.genesis().height();
    env.node_runner(0).run_until_certified(genesis_height + 10);

    let chain_store = &env.node(0).client().chain.chain_store;
    let final_head = chain_store.final_head().unwrap();
    let head = chain_store.head().unwrap();
    assert!(head.height > final_head.height, "expected a non-final block above the final head");

    // Ground truth over the whole canonical chain: a chunk is indexed iff a final
    // block certified it. Collect every chunk and, from final blocks only, the
    // block that certified it.
    let mut certified_by_final: HashMap<SpiceChunkId, CryptoHash> = HashMap::new();
    let mut chunks: Vec<SpiceChunkId> = Vec::new();
    let mut hash = head.last_block_hash;
    loop {
        let block = chain_store.get_block(&hash).unwrap();
        for chunk in block.chunks().iter() {
            chunks.push(SpiceChunkId { block_hash: *block.hash(), shard_id: chunk.shard_id() });
        }
        if block.header().height() <= final_head.height {
            for (chunk_id, _) in block.spice_core_statements().iter_execution_results() {
                certified_by_final.insert(chunk_id.clone(), *block.hash());
            }
        }
        let prev_hash = *block.header().prev_hash();
        if prev_hash == CryptoHash::default() {
            break;
        }
        hash = prev_hash;
    }
    assert!(!certified_by_final.is_empty(), "expected some chunks certified by a final block");

    for chunk_id in &chunks {
        let expected = certified_by_final.get(chunk_id).copied();
        assert_eq!(chain_store.get_chunk_certifying_block(chunk_id), expected);
    }
}

/// Endorsements of blocks processed before the handler was installed are already overdue, so
/// installing the delay on a running chain does not hold them forever.
#[spice_only_test]
fn test_spice_delay_endorsements_propagation_installed_on_a_running_chain_keeps_certifying() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().validators(4, 2).build();

    env.delay_endorsements_propagation(4);
    let certified = env.node(0).last_certified_block_header().height();

    env.node_runner(0).run_for_number_of_blocks(12);

    let certified_after = env.node(0).last_certified_block_header().height();
    assert!(certified_after >= certified + 4, "certification stalled at {certified_after}");
}
