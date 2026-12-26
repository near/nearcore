//! Sharded RPC tests that involve dynamic resharding.
//!
//! These tests verify that RPC queries with different finality levels and
//! block references route correctly after a shard layout change.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::{create_account_id, rpc_account_id};
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_chain_configs::test_genesis::{TestEpochConfigBuilder, ValidatorsSpec};
use near_jsonrpc_primitives::types::query::{QueryResponseKind, RpcQueryRequest};
use near_jsonrpc_primitives::types::transactions::{RpcTransactionStatusRequest, TransactionInfo};
use near_o11y::testonly::init_test_logger;
use near_primitives::epoch_manager::{
    DynamicReshardingConfig, EpochConfigStore, ShardLayoutConfig,
};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{
    AccountId, Balance, BlockHeight, BlockId, BlockReference, Finality, ShardId,
};
use near_primitives::version::PROTOCOL_VERSION;
use near_primitives::views::{
    FinalExecutionOutcomeView, FinalExecutionOutcomeViewEnum, FinalExecutionOutcomeWithReceiptView,
    QueryRequest, TxExecutionStatus,
};
use near_store::ShardUId;
use std::collections::BTreeMap;
use std::sync::Arc;

fn dynamic_resharding_config_store(
    base_shard_layout: &ShardLayout,
    epoch_length: u64,
    validator: &AccountId,
    shard_to_split: ShardId,
    extra_accounts: &[AccountId],
) -> (near_chain_configs::Genesis, EpochConfigStore) {
    let validators_spec = ValidatorsSpec::desired_roles(&[validator.as_str()], &[]);
    let mut genesis_builder = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .shard_layout(base_shard_layout.clone())
        .validators_spec(validators_spec)
        .epoch_length(epoch_length);
    for account in extra_accounts {
        genesis_builder =
            genesis_builder.add_user_account_simple(account.clone(), Balance::from_near(100));
    }
    let genesis = genesis_builder.build();
    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();

    // Dynamic resharding config: force a split on the target shard.
    let dynamic_config = DynamicReshardingConfig {
        memory_usage_threshold: u64::MAX,
        min_child_memory_usage: u64::MAX,
        max_number_of_shards: 100,
        min_epochs_between_resharding: 1.try_into().unwrap(),
        force_split_shards: vec![shard_to_split],
        block_split_shards: vec![],
    };
    let mut dynamic_epoch_config = base_epoch_config.clone();
    dynamic_epoch_config.shard_layout_config =
        ShardLayoutConfig::Dynamic { dynamic_resharding_config: dynamic_config };

    let epoch_config_store = EpochConfigStore::test(BTreeMap::from([
        (PROTOCOL_VERSION - 1, Arc::new(base_epoch_config)),
        (PROTOCOL_VERSION, Arc::new(dynamic_epoch_config)),
    ]));
    (genesis, epoch_config_store)
}

fn wait_for_shard_layout_change(
    env: &mut TestLoopEnv,
    validator: &AccountId,
    initial_layout: &ShardLayout,
    epoch_length: u64,
) -> ShardLayout {
    let epoch_manager = env.node_for_account(validator).client().epoch_manager.clone();
    // Dynamic resharding has a 2-epoch activation delay; multiply by 8
    // (2 epochs delay + buffer for catchup) with 1 second per block.
    let max_wait = Duration::seconds((epoch_length * 8) as i64);
    env.runner_for_account(validator).run_until(
        |node| {
            let epoch_id = node.head().epoch_id;
            match epoch_manager.get_shard_layout(&epoch_id) {
                Ok(layout) => &layout != initial_layout,
                Err(_) => false,
            }
        },
        max_wait,
    );
    let post_epoch = env.node_for_account(validator).head().epoch_id;
    let post_layout = epoch_manager.get_shard_layout(&post_epoch).unwrap();
    assert_ne!(
        initial_layout, &post_layout,
        "resharding did not happen: shard layout is the same before and after",
    );
    post_layout
}

fn submit_cross_shard_tx(
    env: &mut TestLoopEnv,
    nonce_source_account: &AccountId,
    submit_rpc_account: &AccountId,
    sender: &AccountId,
    receiver: &AccountId,
) -> (CryptoHash, FinalExecutionOutcomeView) {
    let tx = env.node_for_account(nonce_source_account).tx_send_money(
        sender,
        receiver,
        Balance::from_near(1),
    );
    let tx_hash = tx.get_hash();
    let response = env
        .runner_for_account(submit_rpc_account)
        .run_with_jsonrpc_client(
            |client| client.send_tx(tx, TxExecutionStatus::Final),
            Duration::seconds(10),
        )
        .unwrap_or_else(|e| panic!("send_tx {sender}->{receiver} failed: {e:?}"));
    let outcome =
        response.final_execution_outcome.expect("missing final_execution_outcome").into_outcome();
    (tx_hash, outcome)
}

fn assert_final_outcome_matches(
    method: &str,
    sender: &AccountId,
    outcome: &FinalExecutionOutcomeView,
    submit_outcome: &FinalExecutionOutcomeView,
) {
    assert_eq!(outcome.status, submit_outcome.status, "{method} status mismatch for {sender}");
    assert_eq!(
        outcome.transaction, submit_outcome.transaction,
        "{method} envelope mismatch for {sender}"
    );
    assert_eq!(
        outcome.transaction_outcome, submit_outcome.transaction_outcome,
        "{method} transaction_outcome mismatch for {sender}"
    );
    assert_eq!(
        outcome.receipts_outcome, submit_outcome.receipts_outcome,
        "{method} receipts_outcome mismatch for {sender}"
    );
}

fn assert_tx_rpc_matches(
    env: &mut TestLoopEnv,
    rpc_account: &AccountId,
    tx_hash: CryptoHash,
    sender: &AccountId,
    submit_outcome: &FinalExecutionOutcomeView,
) {
    let make_req = || RpcTransactionStatusRequest {
        transaction_info: TransactionInfo::TransactionId {
            tx_hash,
            sender_account_id: sender.clone(),
        },
        wait_until: TxExecutionStatus::Final,
    };

    let tx_resp = env
        .runner_for_account(rpc_account)
        .run_with_jsonrpc_client(|client| client.tx(make_req()), Duration::seconds(10))
        .unwrap_or_else(|e| {
            panic!("tx RPC for {tx_hash} ({sender}) on {rpc_account} failed: {e:?}")
        });
    let FinalExecutionOutcomeViewEnum::FinalExecutionOutcome(tx_outcome) =
        tx_resp.final_execution_outcome.expect("missing tx outcome")
    else {
        panic!("tx RPC for {sender} unexpectedly returned FinalExecutionOutcomeWithReceipt");
    };
    assert_final_outcome_matches("tx", sender, &tx_outcome, submit_outcome);

    let tx_status_resp = env
        .runner_for_account(rpc_account)
        .run_with_jsonrpc_client(|client| client.tx_status(make_req()), Duration::seconds(10))
        .unwrap_or_else(|e| {
            panic!("tx_status RPC for {tx_hash} ({sender}) on {rpc_account} failed: {e:?}")
        });
    let FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(
        FinalExecutionOutcomeWithReceiptView { final_outcome: tx_status_outcome, receipts },
    ) = tx_status_resp.final_execution_outcome.expect("missing tx_status outcome")
    else {
        panic!("tx_status RPC for {sender} unexpectedly omitted receipts");
    };
    let receipt_ids: Vec<CryptoHash> = receipts.iter().map(|r| r.receipt_id).collect();
    let expected_receipt_ids: Vec<CryptoHash> =
        submit_outcome.receipts_outcome.iter().map(|r| r.id).collect();
    assert!(!receipt_ids.is_empty(), "tx_status should return non-empty receipts for {sender}");
    assert_eq!(receipt_ids, expected_receipt_ids, "tx_status receipt IDs mismatch for {sender}");
    assert_final_outcome_matches("tx_status", sender, &tx_status_outcome, submit_outcome);
}

/// Test harness for sharded RPC tests with dynamic resharding.
///
/// Sets up a multi-shard environment with RPC nodes, triggers a shard split via
/// `force_split_shards`, and records block heights before and after resharding.
#[allow(dead_code)]
struct ReshardingRpcHarness {
    env: TestLoopEnv,
    /// An account placed on the shard that will be split.
    test_account: AccountId,
    /// RPC node identifiers (used by #[ignore]d tests).
    rpc0: AccountId,
    rpc1: AccountId,
    /// Validator node (tracks all shards).
    validator: AccountId,
    /// Block height recorded before the resharding epoch.
    pre_resharding_height: BlockHeight,
    /// Block height recorded after resharding completes.
    post_resharding_height: BlockHeight,
}

impl ReshardingRpcHarness {
    fn new() -> Self {
        let base_shard_layout = ShardLayout::multi_shard(2, 3);
        let shard_uids: Vec<ShardUId> = base_shard_layout.shard_uids().collect();
        let epoch_length: u64 = 7;

        let test_account = create_account_id("alice");
        let shard_to_split = base_shard_layout.account_id_to_shard_id(&test_account);
        let validator0: AccountId = create_account_id("validator");
        let (genesis, epoch_config_store) = dynamic_resharding_config_store(
            &base_shard_layout,
            epoch_length,
            &validator0,
            shard_to_split,
            std::slice::from_ref(&test_account),
        );

        let rpc0 = create_account_id("rpc0");
        let rpc1 = create_account_id("rpc1");
        let clients = vec![rpc0.clone(), rpc1.clone(), validator0.clone()];

        let rpc0_shard = shard_uids[0];
        let rpc1_shard = shard_uids[1];
        let mut env = TestLoopBuilder::new()
            .genesis(genesis)
            .clients(clients)
            .epoch_config_store(epoch_config_store)
            .config_modifier(move |config, client_index| match client_index {
                0 => config.tracked_shards_config = TrackedShardsConfig::Shards(vec![rpc0_shard]),
                1 => config.tracked_shards_config = TrackedShardsConfig::Shards(vec![rpc1_shard]),
                _ => {}
            })
            .add_rpc_pool([rpc0.clone(), rpc1.clone()])
            .build();

        // Record height before resharding.
        let pre_resharding_height = env.node_for_account(&validator0).head().height;

        wait_for_shard_layout_change(&mut env, &validator0, &base_shard_layout, epoch_length);

        let post_resharding_height = env.node_for_account(&validator0).head().height;

        Self {
            env,
            test_account,
            rpc0,
            rpc1,
            validator: validator0,
            pre_resharding_height,
            post_resharding_height,
        }
    }
}

/// After dynamic resharding completes (2 → 3 shards), RPC queries with
/// different finality levels and block references should succeed from any RPC
/// node in the pool. Verifies the view client can resolve accounts in both old
/// and new shard layouts.
///
/// TODO(sharded-rpc): currently ignored because the RPC pool's tracked_shards
/// is static and becomes stale after resharding — child shards are unknown to
/// the pool, causing UNAVAILABLE_SHARD errors. Remove ignore once the pool
/// supports dynamic shard updates.
#[test]
#[ignore = "TODO(sharded-rpc): the RPC pool's tracked shards are static and go stale after resharding"]
fn test_rpc_query_after_resharding() {
    init_test_logger();
    let mut h = ReshardingRpcHarness::new();

    let test_account = h.test_account.clone();
    let validator = h.validator.clone();

    // Verify resharding actually happened.
    let epoch_manager = h.env.node_for_account(&validator).client().epoch_manager.clone();
    let pre_hash = h
        .env
        .node_for_account(&validator)
        .client()
        .chain
        .get_block_hash_by_height(h.pre_resharding_height)
        .unwrap();
    let pre_epoch = epoch_manager.get_epoch_id_from_prev_block(&pre_hash).unwrap();
    let post_epoch = h.env.node_for_account(&validator).head().epoch_id;
    let pre_layout = epoch_manager.get_shard_layout(&pre_epoch).unwrap();
    let post_layout = epoch_manager.get_shard_layout(&post_epoch).unwrap();
    assert_ne!(
        pre_layout, post_layout,
        "resharding did not happen: shard layout is the same before and after",
    );
    // Advance a few more blocks so finality catches up to the post-resharding epoch.
    h.env.runner_for_account(&validator).run_for_number_of_blocks(5);

    // Query from both RPC nodes. Each tracks only one shard, so queries for
    // accounts on the other shard must be forwarded within the pool.
    let rpc_nodes = [h.rpc0.clone(), h.rpc1.clone()];
    let block_refs: Vec<(&str, BlockReference)> = vec![
        ("Finality::Final", BlockReference::Finality(Finality::Final)),
        ("Finality::None", BlockReference::Finality(Finality::None)),
        ("Height(pre)", BlockReference::BlockId(BlockId::Height(h.pre_resharding_height))),
        ("Height(post)", BlockReference::BlockId(BlockId::Height(h.post_resharding_height))),
    ];

    for (ref_name, block_ref) in &block_refs {
        for node_id in &rpc_nodes {
            let result = h
                .env
                .runner_for_account(node_id)
                .run_jsonrpc_query(
                    RpcQueryRequest {
                        block_reference: block_ref.clone(),
                        request: QueryRequest::ViewAccount { account_id: test_account.clone() },
                    },
                    Duration::seconds(5),
                )
                .unwrap_or_else(|e| panic!("{ref_name} from {node_id} failed: {e:?}"));
            match result.kind {
                QueryResponseKind::ViewAccount(view) => {
                    assert_eq!(view.amount, Balance::from_near(100), "{ref_name} from {node_id}");
                }
                other => {
                    panic!("{ref_name} from {node_id}: expected ViewAccount, got: {other:?}")
                }
            }
        }
    }
}

/// Sends transactions before a shard split between accounts that land in different
/// child shards after the split, then checks `tx` and `tx_status` RPC responses
/// after resharding through an RPC node.
#[test]
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_rpc_tx_status_after_resharding() {
    init_test_logger();

    let base_shard_layout = ShardLayout::multi_shard(2, 3);
    let epoch_length: u64 = 7;
    // Place 6 accounts in shard 0 (< "test1") so dynamic resharding splits near the middle,
    // separating `alice0` and `alice5` into different child shards.
    let split_accounts: Vec<AccountId> =
        (0..6).map(|i| create_account_id(&format!("alice{i}"))).collect();
    let left_account = split_accounts[0].clone();
    let right_account = split_accounts[5].clone();
    let shard_to_split = base_shard_layout.account_id_to_shard_id(&left_account);
    assert_eq!(base_shard_layout.account_id_to_shard_id(&right_account), shard_to_split);

    let validator: AccountId = create_account_id("validator");
    let (genesis, epoch_config_store) = dynamic_resharding_config_store(
        &base_shard_layout,
        epoch_length,
        &validator,
        shard_to_split,
        &split_accounts,
    );

    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(vec![validator.clone()])
        .epoch_config_store(epoch_config_store)
        .enable_rpc()
        .gc_num_epochs_to_keep(10)
        .build();
    let rpc_id = rpc_account_id();

    let (tx_lr_hash, submit_lr) =
        submit_cross_shard_tx(&mut env, &rpc_id, &rpc_id, &left_account, &right_account);
    let (tx_rl_hash, submit_rl) =
        submit_cross_shard_tx(&mut env, &rpc_id, &rpc_id, &right_account, &left_account);

    let post_layout =
        wait_for_shard_layout_change(&mut env, &validator, &base_shard_layout, epoch_length);
    assert_ne!(
        post_layout.account_id_to_shard_id(&left_account),
        post_layout.account_id_to_shard_id(&right_account),
        "sender and receiver must land in different child shards after resharding"
    );

    env.runner_for_account(&validator).run_for_number_of_blocks(5);

    assert_tx_rpc_matches(&mut env, &rpc_id, tx_lr_hash, &left_account, &submit_lr);
    assert_tx_rpc_matches(&mut env, &rpc_id, tx_rl_hash, &right_account, &submit_rl);
}

/// Companion sharded-RPC-pool test for `tx` and `tx_status` across resharding.
///
/// TODO(sharded-rpc): currently ignored because the RPC pool's tracked_shards
/// is static and becomes stale after resharding — child shards are unknown to
/// the pool, causing UNAVAILABLE_SHARD errors. Remove ignore once the pool
/// supports dynamic shard updates.
#[test]
#[ignore]
fn test_sharded_rpc_pool_tx_status_after_resharding() {
    init_test_logger();

    let base_shard_layout = ShardLayout::multi_shard(2, 3);
    let shard_uids: Vec<ShardUId> = base_shard_layout.shard_uids().collect();
    let epoch_length: u64 = 7;

    let split_accounts: Vec<AccountId> =
        (0..6).map(|i| create_account_id(&format!("alice{i}"))).collect();
    let left_account = split_accounts[0].clone();
    let right_account = split_accounts[5].clone();
    let shard_to_split = base_shard_layout.account_id_to_shard_id(&left_account);

    let validator: AccountId = create_account_id("validator");
    let (genesis, epoch_config_store) = dynamic_resharding_config_store(
        &base_shard_layout,
        epoch_length,
        &validator,
        shard_to_split,
        &split_accounts,
    );

    let rpc0 = create_account_id("rpc0");
    let rpc1 = create_account_id("rpc1");
    let rpc0_shard = shard_uids[0];
    let rpc1_shard = shard_uids[1];
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(vec![rpc0.clone(), rpc1.clone(), validator.clone()])
        .epoch_config_store(epoch_config_store)
        .gc_num_epochs_to_keep(10)
        .config_modifier(move |config, client_index| match client_index {
            0 => config.tracked_shards_config = TrackedShardsConfig::Shards(vec![rpc0_shard]),
            1 => config.tracked_shards_config = TrackedShardsConfig::Shards(vec![rpc1_shard]),
            _ => {}
        })
        .add_rpc_pool([rpc0.clone(), rpc1.clone()])
        .build();

    let (tx_lr_hash, submit_lr) =
        submit_cross_shard_tx(&mut env, &rpc0, &rpc0, &left_account, &right_account);
    let (tx_rl_hash, submit_rl) =
        submit_cross_shard_tx(&mut env, &rpc0, &rpc1, &right_account, &left_account);

    let post_layout =
        wait_for_shard_layout_change(&mut env, &validator, &base_shard_layout, epoch_length);
    assert_ne!(
        post_layout.account_id_to_shard_id(&left_account),
        post_layout.account_id_to_shard_id(&right_account),
    );
    env.runner_for_account(&validator).run_for_number_of_blocks(5);

    for node_id in [&rpc0, &rpc1] {
        assert_tx_rpc_matches(&mut env, node_id, tx_lr_hash, &left_account, &submit_lr);
        assert_tx_rpc_matches(&mut env, node_id, tx_rl_hash, &right_account, &submit_rl);
    }
}
