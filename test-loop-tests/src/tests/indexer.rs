use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::setup::state::NodeExecutionData;
use crate::utils::account::create_account_id;
use assert_matches::assert_matches;
use futures::future::join;
use itertools::Itertools;
use near_async::futures::FutureSpawnerExt;
use near_async::time::Duration;
use near_client::NetworkAdversarialMessage;
use near_client::client_actor::AdvProduceChunksMode;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_indexer::{
    AwaitForNodeSyncedEnum, IndexerConfig, IndexerExecutionOutcomeWithReceipt, StreamerMessage,
    SyncModeEnum, start,
};
use near_jsonrpc::RpcConfig;
use near_o11y::testonly::init_test_logger;
use near_primitives::action::{GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::transaction::{
    ECC_METHOD_NAME, EccTransaction, ExecutionStatus, SignedTransaction,
};
use near_primitives::types::{AccountId, Balance, BlockHeight, Finality, NumBlocks};
use near_primitives::utils::{
    create_ecc_outcome_id, get_block_shard_id, get_outcome_id_block_hash,
};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives::views::{
    AccountContractView, ActionView, ExecutionStatusView, ReceiptEnumView, ReceiptView,
    StateChangeCauseView, StateChangeValueView, TransactionEnvelopeView,
};
use near_store::{DBCol, StoreConfig};
use serde_json::{from_value, to_value};
use std::collections::HashSet;
use std::iter::repeat_with;
use tokio::sync::mpsc;

#[test]
fn test_indexer_basic() {
    init_test_logger();

    let mut env = setup();
    let start_block_height = 1;
    let last_block_height = 5;
    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(start_block_height));
    for expected_height in start_block_height..=last_block_height {
        let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
        assert_eq!(msg.block.header.height, expected_height);
    }
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_local_receipt() {
    init_test_logger();

    let mut env = setup();
    let tx = create_local_tx(&env);
    let submit_tx_height = env.rpc_node().head().height;
    let outcome = env.rpc_runner().execute_tx(tx, Duration::seconds(5)).unwrap();
    let tx_outcome_status = outcome.transaction_outcome.outcome.status;
    let ExecutionStatusView::SuccessReceiptId(receipt_id) = tx_outcome_status else {
        panic!("failed to convert transaction to receipt {tx_outcome_status:?}");
    };
    // The function-call receipt also produces a price_surplus gas-refund receipt addressed
    // to the signer, which shows up as an extra outcome.
    assert_eq!(outcome.receipts_outcome.len(), 2);
    let receipt_outcome = &outcome.receipts_outcome[0];

    let tx_included_height = submit_tx_height + 3;
    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(tx_included_height));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    let indexer_shard = &msg.shards[0];
    let indexer_chunk = indexer_shard.chunk.as_ref().unwrap();
    assert_eq!(indexer_chunk.transactions.len(), 1);
    assert_eq!(indexer_chunk.local_receipts.len(), 1);
    assert!(indexer_chunk.receipts.is_empty());
    assert_eq!(indexer_shard.receipt_execution_outcomes.len(), 1);
    let receipt_execution_outcome = &indexer_shard.receipt_execution_outcomes[0];
    assert_eq!(receipt_execution_outcome.receipt.receipt_id, receipt_id);
    assert_eq!(&receipt_execution_outcome.execution_outcome, receipt_outcome);
}

/// An external call is streamed with its outcome under its unique id, and the receipt it sends to
/// its own contract is an incoming receipt of the next chunk, as for a receipt's run.
#[test]
// TODO(spice-test, spice-ecc): chunk producers do not pack external calls under spice yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_external_call() {
    init_test_logger();
    let mut env = setup();
    let deploy = env.rpc_node().tx_deploy_contract(&user_account(), ecc_self_transfer_contract());
    env.rpc_runner().run_tx(deploy, Duration::seconds(5));

    let call = EccTransaction::new(user_account(), vec![]);
    env.rpc_node().process_tx(call.clone(), false);
    let included_at = env.rpc_runner().run_until_included(&[call.get_hash()]);
    let transaction_id = create_ecc_outcome_id(&call.get_hash(), included_at);

    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(included_at));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, included_at);
    let chunk = msg.shards[0].chunk.as_ref().unwrap();
    let [tx] = chunk.transactions.as_slice() else { panic!("{:?}", chunk.transactions) };
    let TransactionEnvelopeView::Unsigned(view) = &tx.transaction else {
        panic!("expected an external call, got {:?}", tx.transaction);
    };
    assert_eq!(view.transaction_id, transaction_id);
    let outcome = &tx.outcome.execution_outcome;
    assert_eq!(outcome.id, transaction_id);
    let [receipt_id] = outcome.outcome.receipt_ids.as_slice() else {
        panic!("expected one receipt, got {outcome:?}");
    };
    assert!(chunk.local_receipts.is_empty(), "{:?}", chunk.local_receipts);

    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, included_at + 1);
    let chunk = msg.shards[0].chunk.as_ref().unwrap();
    let [receipt] = chunk.receipts.as_slice() else {
        panic!("expected one incoming receipt, got {:?}", chunk.receipts);
    };
    assert_eq!(receipt.receipt_id, *receipt_id);
    assert_eq!(receipt.receiver_id, user_account());
}

/// A contract whose external call method sends 1 yoctoNEAR to its own account.
fn ecc_self_transfer_contract() -> Vec<u8> {
    const AMOUNT_OFFSET: usize = 256;
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "current_account_id" (func $current_account_id (param i64)))
  (import "env" "register_len" (func $register_len (param i64) (result i64)))
  (import "env" "read_register" (func $read_register (param i64 i64)))
  (import "env" "promise_batch_create" (func $promise_batch_create (param i64 i64) (result i64)))
  (import "env" "promise_batch_action_transfer"
    (func $promise_batch_action_transfer (param i64 i64)))
  (memory (export "memory") 1)
  (data (i32.const {AMOUNT_OFFSET}) "\01")
  (func (export "{ECC_METHOD_NAME}")
    (call $current_account_id (i64.const 0))
    (call $read_register (i64.const 0) (i64.const 0))
    (call $promise_batch_action_transfer
      (call $promise_batch_create (call $register_len (i64.const 0)) (i64.const 0))
      (i64.const {AMOUNT_OFFSET})))
)"#
    ))
}

/// Test that instant receipts (PromiseYield) are correctly indexed.
///
/// The PromiseYield instant receipt is stored/postponed in DBCol::Receipts when
/// it is first processed (persisted as a PromiseYield receipt awaiting data via
/// `promise_yield_create`). When the yield
/// is later resumed, the callback executes and produces an execution outcome.
/// The indexer pairs the outcome with the receipt fetched from DBCol::Receipts.
///
/// Without storing instant receipts, the indexer would fail to find the receipt
/// for the callback's execution outcome (it's neither an incoming receipt nor
/// a local receipt generated from a transaction).
///
/// This test needs two transactions (unlike the GC test which only needs one):
/// the GC test only checks that the receipt is *stored*, while this test needs
/// the callback to *execute* so the indexer has an outcome to index.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_instant_receipt() {
    init_test_logger();

    let mut env = setup();
    deploy_test_contract(&mut env);

    // Step 1: Call yield_create — produces a PromiseYield instant receipt that
    // gets stored/postponed as a PromiseYield receipt (awaiting data) and persisted in DBCol::Receipts.
    let yield_create_tx = env.rpc_node().tx_call(
        &user_account(),
        &user_account(),
        "call_yield_create_return_promise",
        vec![42u8; 16],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    env.rpc_node().submit_tx(yield_create_tx.clone());
    let tx_outcome = env
        .rpc_runner()
        .run_until_outcome_available(yield_create_tx.get_hash(), Duration::seconds(5));
    let ExecutionStatus::SuccessReceiptId(local_receipt_id) =
        tx_outcome.outcome_with_id.outcome.status
    else {
        panic!("failed to convert transaction to receipt");
    };
    // Wait for local receipt to execute (this also processes the instant receipt).
    let local_outcome =
        env.rpc_runner().run_until_outcome_available(local_receipt_id, Duration::seconds(5));
    // The function-call receipt also emits a price_surplus gas refund receipt; the yield
    // receipt itself is still the first child.
    let yield_receipt_id = {
        let receipt_ids = &local_outcome.outcome_with_id.outcome.receipt_ids;
        assert_eq!(receipt_ids.len(), 2, "expected PromiseYield + gas refund");
        receipt_ids[0]
    };

    // Step 2: Call yield_resume — provides data for the PromiseYield, causing
    // the callback to execute in a subsequent block.
    let resume_tx = env.rpc_node().tx_call(
        &user_account(),
        &user_account(),
        "call_yield_resume_read_data_id_from_storage",
        vec![42u8; 16],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    env.rpc_runner().run_tx(resume_tx, Duration::seconds(5));

    // Wait for the PromiseYield callback execution outcome.
    let yield_outcome =
        env.rpc_runner().run_until_outcome_available(yield_receipt_id, Duration::seconds(5));

    // Step 3: Start the indexer at the block where the instant receipt was created
    // and stream through to the callback block.
    let yield_create_block_hash = local_outcome.block_hash;
    let yield_create_height = env.rpc_node().block(yield_create_block_hash).header().height();
    let callback_block_hash = yield_outcome.block_hash;
    let callback_height = env.rpc_node().block(callback_block_hash).header().height();

    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(yield_create_height));

    // Verify instant_receipts at the block where the instant receipt was created.
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, yield_create_height);
    let indexer_shard = &msg.shards[0];
    let indexer_chunk = indexer_shard.chunk.as_ref().unwrap();
    assert_eq!(indexer_chunk.instant_receipts.len(), 1);
    assert_eq!(indexer_chunk.instant_receipts[0].receipt_id, yield_receipt_id);
    // Skip intermediate blocks to reach the callback block.
    let num_blocks_to_skip = callback_height - yield_create_height - 1;
    for _ in 0..num_blocks_to_skip {
        receive_indexer_message(&mut env, &mut indexer_receiver);
    }
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, callback_height);
    let indexer_shard = &msg.shards[0];

    // Verify the PromiseYield callback is in receipt_execution_outcomes
    // with the correct receipt data (is_promise_yield: true).
    let indexed_outcome = indexer_shard
        .receipt_execution_outcomes
        .iter()
        .find(|o| o.execution_outcome.id == yield_receipt_id)
        .expect("PromiseYield callback should be present in receipt_execution_outcomes");

    let ReceiptEnumView::Action { is_promise_yield, .. } = &indexed_outcome.receipt.receipt else {
        panic!("expected Action receipt variant for PromiseYield callback");
    };
    assert!(is_promise_yield, "receipt should have is_promise_yield=true");
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_delayed_local_receipt() {
    init_test_logger();

    let mut env = setup();
    deploy_test_contract(&mut env);

    // Each transaction generates local receipt consuming more than a half
    // the chunk space, so chunk can only fit 2 such receipts.
    let gas_to_burn = GAS_LIMIT.checked_div(2).unwrap().checked_add(Gas::from_gas(1)).unwrap();
    // Use 5 transactions so execution of the last receipt is delayed by 2 blocks.
    // This way we ensure that the receipt can be found beyond previous block.
    let txs = repeat_with(|| create_burn_gas_tx(&env, gas_to_burn)).take(5).collect_vec();
    for tx in &txs {
        env.validator().submit_tx(tx.clone());
    }
    let last_tx = txs.last().unwrap();
    let last_tx_outcome = env
        .validator_runner()
        .run_until_outcome_available(last_tx.get_hash(), Duration::seconds(2));
    let last_tx_included_height = env.validator().head().height;
    let ExecutionStatus::SuccessReceiptId(last_tx_receipt_id) =
        last_tx_outcome.outcome_with_id.outcome.status
    else {
        panic!("failed to convert tx to receipt");
    };
    let last_tx_receipt_outcome = env
        .validator_runner()
        .run_until_outcome_available(last_tx_receipt_id, Duration::seconds(2));
    let last_tx_receipt_executed_height = env.validator().head().height;
    assert_eq!(last_tx_receipt_executed_height, last_tx_included_height + 2);

    let mut indexer_receiver =
        start_indexer(&env, SyncModeEnum::BlockHeight(last_tx_receipt_executed_height));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    let shard_outcomes = &msg.shards[0].receipt_execution_outcomes;
    // Each prior action receipt also produces a price_surplus gas-refund receipt; those
    // refunds end up processed in the same chunk as the last delayed receipt, so we filter
    // them out before asserting on the delayed one.
    let action_outcomes: Vec<_> =
        shard_outcomes.iter().filter(|o| !o.receipt.predecessor_id.is_system()).collect();
    assert_eq!(action_outcomes.len(), 1);
    let delayed_receipt_outcome = action_outcomes[0];
    assert_eq!(delayed_receipt_outcome.execution_outcome, last_tx_receipt_outcome.into());
    assert_eq!(delayed_receipt_outcome.receipt.receipt_id, last_tx_receipt_id);
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_failed_local_tx() {
    init_test_logger();

    let mut env = setup();
    env.validator_runner().send_adversarial_message(NetworkAdversarialMessage::AdvProduceChunks(
        AdvProduceChunksMode::ProduceWithoutTx,
    ));
    let tx = create_local_tx(&env);
    env.validator().submit_tx(tx);
    // Wait for the transaction to expire. This will happen because the chunk producer
    // does not include any transactions in the chunks (enabled by the adversarial message above).
    env.validator_runner().run_for_number_of_blocks((TX_VALIDITY_PERIOD + 1) as usize);
    // Make chunk producer include the transaction without checking the validity period.
    // This effectively results in invalid transaction included in the chunk.
    env.validator_runner().send_adversarial_message(NetworkAdversarialMessage::AdvProduceChunks(
        AdvProduceChunksMode::ProduceWithoutTxValidityCheck,
    ));

    let tx_included_height = env.validator().head().height + 2;
    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(tx_included_height));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    let indexer_shard = &msg.shards[0];
    let indexer_chunk = indexer_shard.chunk.as_ref().unwrap();
    assert_eq!(indexer_chunk.transactions.len(), 1);
    assert!(indexer_chunk.local_receipts.is_empty());
    assert!(indexer_chunk.receipts.is_empty());
    let outcome = &indexer_chunk.transactions[0].outcome.execution_outcome.outcome;
    assert_matches!(outcome.status, ExecutionStatusView::Failure(_));
    assert!(outcome.receipt_ids.is_empty());
    assert!(indexer_shard.receipt_execution_outcomes.is_empty());
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_deploy_contract_local_tx() {
    init_test_logger();
    let mut env = setup();
    deploy_test_contract(&mut env);
    // The deploy_contract receipt also produces a price_surplus refund receipt processed one
    // block later, so `head` ends up one block past the block that actually contains the tx;
    // back off by that amount to land on the tx block.
    let deploy_contract_height = env.validator().head().height - 1;

    let mut indexer_receiver =
        start_indexer(&env, SyncModeEnum::BlockHeight(deploy_contract_height));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    let indexer_shard = &msg.shards[0];
    assert_eq!(indexer_shard.chunk.as_ref().unwrap().transactions.len(), 1);
    let [
        IndexerExecutionOutcomeWithReceipt {
            receipt: ReceiptView { receipt: ReceiptEnumView::Action { actions, .. }, .. },
            ..
        },
    ] = indexer_shard.receipt_execution_outcomes.as_slice()
    else {
        panic!("expected single action receipt")
    };
    let [ActionView::DeployContract { code }] = actions.as_slice() else {
        panic!("expected single deploy contract action")
    };
    assert_eq!(code, CryptoHash::hash_bytes(near_test_contracts::rs_contract()).as_bytes());
}

/// Deploys a global contract, points the user account at it, then calls a
/// function on that account. The function-call receipt's `ExecutionMetadata`
/// view (V4+) must carry the resolved `GlobalHash` contract — the case the
/// new metadata variant exists to surface, since the receiver account is
/// `user_account` but the actually-executed code lives at the global hash.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_global_contract_function_call_metadata() {
    init_test_logger();

    let mut env = setup();
    let code = near_test_contracts::rs_contract();
    let code_hash = CryptoHash::hash_bytes(code);

    // Deploy the global contract under a CodeHash identifier.
    let deploy_tx = env.rpc_node().tx_deploy_global_contract(
        &user_account(),
        code.to_vec(),
        GlobalContractDeployMode::CodeHash,
    );
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(5));

    // Point the user account at the just-deployed global contract.
    let use_tx = env
        .rpc_node()
        .tx_use_global_contract(&user_account(), GlobalContractIdentifier::CodeHash(code_hash));
    env.rpc_runner().run_tx(use_tx, Duration::seconds(5));

    // Invoke a function on the user account; the call executes through the
    // global contract.
    let call_tx = env.rpc_node().tx_call(
        &user_account(),
        &user_account(),
        "log_something",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(100),
    );
    let call_tx_hash = env.rpc_node().submit_tx(call_tx);
    let tx_outcome =
        env.rpc_runner().run_until_outcome_available(call_tx_hash, Duration::seconds(5));
    let ExecutionStatus::SuccessReceiptId(call_receipt_id) =
        tx_outcome.outcome_with_id.outcome.status
    else {
        panic!("function-call tx should convert to a receipt");
    };
    let call_outcome =
        env.rpc_runner().run_until_outcome_available(call_receipt_id, Duration::seconds(5));
    let call_height = env.rpc_node().block(call_outcome.block_hash).header().height();

    // Read the function-call receipt out of the indexer stream and check the
    // V4 metadata.
    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(call_height));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, call_height);
    let indexer_outcome_with_receipt = msg.shards[0]
        .receipt_execution_outcomes
        .iter()
        .find(|o| o.execution_outcome.id == call_receipt_id)
        .expect("function-call receipt should appear in receipt_execution_outcomes");

    let metadata = &indexer_outcome_with_receipt.execution_outcome.outcome.metadata;
    assert_eq!(metadata.version, 4);
    assert_eq!(
        metadata.contracts.as_deref(),
        Some(&[Some(AccountContractView::GlobalHash(code_hash))][..]),
    );
}

/// Test that `receipt_execution_outcomes` preserves execution order (not hash-sorted order).
///
/// Submits multiple local transactions in the same chunk and verifies
/// that the indexer returns receipt execution outcomes in the same order
/// as the corresponding transactions, which is the execution order.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_receipt_execution_outcomes_order() {
    init_test_logger();

    let mut env = setup();

    // Submit 3 local transactions that all fit in one chunk.
    let txs: Vec<SignedTransaction> = (0..3).map(|_| create_local_tx(&env)).collect();
    for tx in &txs {
        env.validator().submit_tx(tx.clone());
    }

    // Wait for all transactions to be included and local receipts executed.
    let last_tx = txs.last().unwrap();
    env.validator_runner().run_until_outcome_available(last_tx.get_hash(), Duration::seconds(5));
    let tx_included_height = env.validator().head().height;

    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(tx_included_height));
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    let indexer_shard = &msg.shards[0];
    let indexer_chunk = indexer_shard.chunk.as_ref().unwrap();
    assert_eq!(indexer_chunk.transactions.len(), 3);
    assert_eq!(indexer_shard.receipt_execution_outcomes.len(), 3);

    // Extract receipt IDs from transaction outcomes in transaction order.
    let expected_receipt_ids: Vec<CryptoHash> = indexer_chunk
        .transactions
        .iter()
        .map(|tx| {
            let ExecutionStatusView::SuccessReceiptId(id) =
                &tx.outcome.execution_outcome.outcome.status
            else {
                panic!("expected SuccessReceiptId");
            };
            *id
        })
        .collect();

    // Verify receipt_execution_outcomes are in the same order.
    let actual_receipt_ids: Vec<CryptoHash> =
        indexer_shard.receipt_execution_outcomes.iter().map(|o| o.execution_outcome.id).collect();
    assert_eq!(
        actual_receipt_ids, expected_receipt_ids,
        "receipt execution outcomes must be in execution order"
    );
}

/// A block whose receipt is gone from the store cannot be turned into a
/// `StreamerMessage`, and no amount of retrying brings the receipt back. With
/// `skip_broken_blocks` the streamer must give up on that height and carry on
/// with the next one instead of terminating the node.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_skip_broken_block() {
    init_test_logger();

    let mut env = setup();
    let broken_height = drop_receipt_of_local_tx(&mut env);

    let mut indexer_receiver =
        start_indexer_skipping_broken_blocks(&env, SyncModeEnum::BlockHeight(broken_height - 1));
    // The height before the broken one still streams normally.
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, broken_height - 1);
    // The broken height is dropped and streaming resumes at the next one.
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, broken_height + 1);
}

/// Two consecutive broken blocks are correctly skipped when `skip_broken_blocks` is enabled.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_skip_adjacent_broken_blocks() {
    init_test_logger();

    let mut env = setup();
    let broken_heights = drop_receipts_of_consecutive_delayed_local_txs(&mut env);
    let first_broken = *broken_heights.iter().min().unwrap();
    let last_broken = *broken_heights.iter().max().unwrap();
    assert_eq!(first_broken + 1, last_broken);

    let mut indexer_receiver =
        start_indexer_skipping_broken_blocks(&env, SyncModeEnum::BlockHeight(first_broken - 1));
    // The height before the broken ones still streams normally.
    let msg = receive_indexer_message(&mut env, &mut indexer_receiver);
    assert_eq!(msg.block.header.height, first_broken - 1);

    // Streaming must get past every broken height instead of looping on them.
    let height = receive_indexer_message(&mut env, &mut indexer_receiver).block.header.height;
    assert!(!broken_heights.contains(&height), "height {height} should have been skipped");
    assert_eq!(height, first_broken + 2);
}

/// The very same block must instead terminate a regular indexer: silently
/// dropping it would leave an unnoticed gap in the stream.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
#[should_panic(expected = "failed to build streamer message at height")]
fn test_indexer_broken_block_terminates_streamer() {
    init_test_logger();

    let mut env = setup();
    let broken_height = drop_receipt_of_local_tx(&mut env);

    let mut indexer_receiver = start_indexer(&env, SyncModeEnum::BlockHeight(broken_height));
    receive_indexer_message(&mut env, &mut indexer_receiver);
}

/// Runs a local transaction to completion and then drops the receipt it was
/// converted into from the store, which is what the indexer pairs with the
/// receipt's execution outcome. Returns the height of the block that executed
/// the receipt, i.e. the block that can no longer be built.
fn drop_receipt_of_local_tx(env: &mut TestLoopEnv) -> BlockHeight {
    let tx = create_local_tx(env);
    let tx_hash = env.validator().submit_tx(tx);
    let tx_outcome =
        env.validator_runner().run_until_outcome_available(tx_hash, Duration::seconds(5));
    let ExecutionStatus::SuccessReceiptId(receipt_id) = tx_outcome.outcome_with_id.outcome.status
    else {
        panic!("failed to convert transaction to receipt");
    };
    let receipt_outcome =
        env.validator_runner().run_until_outcome_available(receipt_id, Duration::seconds(5));
    let broken_height = env.validator().block(receipt_outcome.block_hash).header().height();
    // Get the broken height off the chain head, so that the streamer has a later
    // height to resume at once it gives up on it.
    env.validator_runner().run_for_number_of_blocks(3);

    let store = env.validator().store();
    let mut store_update = store.store_update();
    store_update.decrement_refcount(DBCol::Receipts, receipt_id.as_ref());
    store_update.commit();
    assert!(
        !store.exists(DBCol::Receipts, receipt_id.as_ref()),
        "receipt should be gone from the store"
    );

    broken_height
}

/// Runs local transactions whose receipts spill over into consecutive blocks and
/// drops all of those receipts from the store, leaving a run of adjacent heights
/// that can no longer be built. Returns those heights.
fn drop_receipts_of_consecutive_delayed_local_txs(env: &mut TestLoopEnv) -> HashSet<BlockHeight> {
    deploy_test_contract(env);
    // Each local receipt burns more than half the chunk gas limit, so only two of
    // them fit in a chunk and the third one is delayed into the next block.
    let gas_to_burn = GAS_LIMIT.checked_div(2).unwrap().checked_add(Gas::from_gas(1)).unwrap();
    let txs = repeat_with(|| create_burn_gas_tx(env, gas_to_burn)).take(3).collect_vec();
    for tx in &txs {
        env.validator().submit_tx(tx.clone());
    }

    let receipt_ids = txs
        .iter()
        .map(|tx| {
            let tx_outcome = env
                .validator_runner()
                .run_until_outcome_available(tx.get_hash(), Duration::seconds(5));
            let ExecutionStatus::SuccessReceiptId(receipt_id) =
                tx_outcome.outcome_with_id.outcome.status
            else {
                panic!("failed to convert transaction to receipt");
            };
            receipt_id
        })
        .collect_vec();
    let broken_heights = receipt_ids
        .iter()
        .map(|receipt_id| {
            let outcome = env
                .validator_runner()
                .run_until_outcome_available(*receipt_id, Duration::seconds(5));
            env.validator().block(outcome.block_hash).header().height()
        })
        .collect::<HashSet<_>>();

    // Get the broken heights off the chain head, so that the streamer has a later
    // height to resume at once it gives up on them.
    env.validator_runner().run_for_number_of_blocks(3);

    let store = env.validator().store();
    let mut store_update = store.store_update();
    for receipt_id in &receipt_ids {
        store_update.decrement_refcount(DBCol::Receipts, receipt_id.as_ref());
    }
    store_update.commit();
    for receipt_id in &receipt_ids {
        assert!(
            !store.exists(DBCol::Receipts, receipt_id.as_ref()),
            "receipt should be gone from the store"
        );
    }

    broken_heights
}

fn user_account() -> AccountId {
    create_account_id("user")
}

const TX_VALIDITY_PERIOD: NumBlocks = 5;
const GAS_LIMIT: Gas = Gas::from_teragas(300);

fn setup() -> TestLoopEnv {
    TestLoopBuilder::new()
        .enable_rpc()
        .rpc_config(RpcConfig { enable_indexer_rpc: true, ..RpcConfig::default() })
        .gas_limit(GAS_LIMIT)
        .add_user_account(&user_account(), Balance::from_near(1000))
        .transaction_validity_period(TX_VALIDITY_PERIOD)
        .build()
}

fn start_indexer(env: &TestLoopEnv, sync_mode: SyncModeEnum) -> mpsc::Receiver<StreamerMessage> {
    let shard_tracker = env.validator().client().shard_tracker.clone();
    start_indexer_with_shard_tracker(env, sync_mode, shard_tracker, false)
}

fn start_indexer_skipping_broken_blocks(
    env: &TestLoopEnv,
    sync_mode: SyncModeEnum,
) -> mpsc::Receiver<StreamerMessage> {
    let shard_tracker = env.validator().client().shard_tracker.clone();
    start_indexer_with_shard_tracker(env, sync_mode, shard_tracker, true)
}

fn start_indexer_with_shard_tracker(
    env: &TestLoopEnv,
    sync_mode: SyncModeEnum,
    shard_tracker: ShardTracker,
    skip_broken_blocks: bool,
) -> mpsc::Receiver<StreamerMessage> {
    let node_data = &env.node_datas[0];
    let indexer_config = IndexerConfig {
        home_dir: NodeExecutionData::homedir(&env.shared_state.tempdir, &node_data.identifier),
        sync_mode,
        await_for_node_synced: AwaitForNodeSyncedEnum::StreamWhileSyncing,
        finality: Finality::None,
        validate_genesis: false,
        skip_broken_blocks,
    };

    let store_config =
        StoreConfig { path: Some(indexer_config.home_dir.clone()), ..Default::default() };
    let (sender, receiver) = tokio::sync::mpsc::channel(100);
    let future = start(
        node_data.view_client_sender.clone().into(),
        node_data.client_sender.clone().into(),
        shard_tracker,
        indexer_config,
        store_config,
        sender,
        env.test_loop.clock(),
    );
    env.test_loop.future_spawner("Indexer").spawn("main indexer loop", future);
    receiver
}

fn receive_indexer_message(
    env: &mut TestLoopEnv,
    indexer_receiver: &mut mpsc::Receiver<StreamerMessage>,
) -> StreamerMessage {
    let mut ret: Option<StreamerMessage> = None;
    env.test_loop.run_until(
        |_| {
            if let Ok(msg) = indexer_receiver.try_recv() {
                ret = Some(msg);
                true
            } else {
                false
            }
        },
        Duration::seconds(20),
    );
    let message = ret.unwrap();
    let response = env.node_runner(0).run_with_jsonrpc_client(
        |client| client.experimental_indexer_block(message.block.header.hash),
        Duration::seconds(5),
    );
    // spice-return-ok: the indexer RPC is unsupported under spice, which this checks.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        assert_eq!(response.unwrap_err().data.as_ref().unwrap()["name"], "UNSUPPORTED");
        return message;
    }
    let response = response.unwrap();
    let direct: StreamerMessage = from_value(to_value(&response).unwrap()).unwrap();
    assert_eq!(to_value(&direct).unwrap(), to_value(&message).unwrap());
    assert_eq!(
        response.tracked_shards,
        message.shards.iter().map(|shard| shard.shard_id).collect::<Vec<_>>()
    );
    message
}

fn create_local_tx(env: &TestLoopEnv) -> SignedTransaction {
    env.rpc_node().tx_call(
        &user_account(),
        &user_account(),
        "does_not_matter",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(100),
    )
}

fn create_burn_gas_tx(env: &TestLoopEnv, gas_to_burn: Gas) -> SignedTransaction {
    env.rpc_node().tx_call(
        &user_account(),
        &user_account(),
        "burn_gas_raw",
        gas_to_burn.as_gas().to_le_bytes().to_vec(),
        Balance::ZERO,
        GAS_LIMIT,
    )
}

fn deploy_test_contract(env: &mut TestLoopEnv) {
    let tx = env.rpc_node().tx_deploy_test_contract(&user_account());
    env.rpc_runner().run_tx(tx, Duration::seconds(3));
}

#[test]
// TODO(spice-test): the indexer streams no receipts, outcomes or state changes under spice yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_rpc_state_changes_and_retained_history() {
    let mut env = setup();
    deploy_test_contract(&mut env);
    let key = b"indexer-key";
    let value = 42u64.to_le_bytes();
    let args = [key.as_slice(), value.as_slice()].concat();
    let tx = env.rpc_node().tx_call(
        &user_account(),
        &user_account(),
        "write_key_value",
        args,
        Balance::ZERO,
        Gas::from_teragas(100),
    );
    let result = env.rpc_runner().execute_tx(tx, Duration::seconds(5)).unwrap();
    let ExecutionStatusView::SuccessReceiptId(receipt_hash) =
        result.transaction_outcome.outcome.status
    else {
        panic!("expected a local receipt");
    };
    let executed =
        result.receipts_outcome.iter().find(|outcome| outcome.id == receipt_hash).unwrap();
    let block_hash = executed.block_hash;
    let height = env.validator().block(block_hash).header().height();
    env.validator_runner().run_for_number_of_blocks(10);
    let mut receiver = start_indexer(&env, SyncModeEnum::BlockHeight(height));
    let message = receive_indexer_message(&mut env, &mut receiver);
    assert_eq!(message.block.header.hash, block_hash);
    let changes = &message.shards[0].state_changes;
    assert!(changes.iter().any(|change| {
        matches!(&change.value, StateChangeValueView::DataUpdate { account_id, key: actual_key, value: actual_value }
            if account_id == &user_account() && actual_key.as_slice() == key && actual_value.as_slice() == value)
            && matches!(&change.cause, StateChangeCauseView::ReceiptProcessing { receipt_hash: cause } if cause == &receipt_hash)
    }), "expected exact key, value and receipt cause in historical HTTP message");
}

#[test]
// TODO(spice-test): EXPERIMENTAL_indexer_block returns Unsupported under spice.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_rpc_rejects_missing_execution_indexes() {
    for column in [DBCol::OutcomeIds, DBCol::ProcessedReceiptIds] {
        let mut env = setup();
        let block_hash = env.validator().head().last_block_hash;
        let key = get_block_shard_id(&block_hash, 0.into());
        let store = env.validator().store();
        assert!(store.exists(column, &key));
        let mut update = store.store_update();
        update.delete(column, &key);
        update.commit();
        let error = env
            .node_runner(0)
            .run_with_jsonrpc_client(
                |client| client.experimental_indexer_block(block_hash),
                Duration::seconds(5),
            )
            .unwrap_err();
        assert_eq!(error.data.as_ref().unwrap()["name"], "DATA_UNAVAILABLE");
    }
}

#[test]
// TODO(spice-test): EXPERIMENTAL_indexer_block returns Unsupported under spice.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_rpc_rejects_missing_outcome_or_receipt() {
    for drop_outcome in [true, false] {
        let mut env = setup();
        let tx = create_local_tx(&env);
        let tx_hash = tx.get_hash();
        let result = env.rpc_runner().execute_tx(tx, Duration::seconds(5)).unwrap();
        let ExecutionStatusView::SuccessReceiptId(receipt_id) =
            result.transaction_outcome.outcome.status
        else {
            panic!("expected local receipt");
        };
        let block_hash = result.transaction_outcome.block_hash;
        let store = env.validator().store();
        let mut update = store.store_update();
        if drop_outcome {
            let key = get_outcome_id_block_hash(&tx_hash, &block_hash);
            assert!(store.exists(DBCol::TransactionResultForBlock, &key));
            update.delete(DBCol::TransactionResultForBlock, &key);
        } else {
            update.decrement_refcount(DBCol::Receipts, receipt_id.as_ref());
        }
        update.commit();
        if !drop_outcome {
            assert!(!store.exists(DBCol::Receipts, receipt_id.as_ref()));
        }
        let error = env
            .node_runner(0)
            .run_with_jsonrpc_client(
                |client| client.experimental_indexer_block(block_hash),
                Duration::seconds(5),
            )
            .unwrap_err();
        let expected = if drop_outcome { "INCOMPLETE_DATA" } else { "DATA_UNAVAILABLE" };
        assert_eq!(error.data.as_ref().unwrap()["name"], expected);
    }
}

#[test]
fn test_indexer_rpc_rejects_unknown_block() {
    let mut env = setup();
    let error = env
        .node_runner(0)
        .run_with_jsonrpc_client(
            |client| client.experimental_indexer_block(CryptoHash::default()),
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_eq!(error.data.as_ref().unwrap()["name"], "DATA_UNAVAILABLE");
}

#[test]
fn test_indexer_rpc_requires_execution_data() {
    for disable_outcomes in [true, false] {
        let mut env = TestLoopBuilder::new()
            .enable_rpc()
            .rpc_config(RpcConfig { enable_indexer_rpc: true, ..RpcConfig::default() })
            .config_modifier(move |config, _| {
                if disable_outcomes {
                    config.save_tx_outcomes = false;
                } else {
                    config.save_state_changes = false;
                }
            })
            .build();
        let block_hash = env.validator().head().last_block_hash;
        let error = env
            .node_runner(0)
            .run_with_jsonrpc_client(
                |client| client.experimental_indexer_block(block_hash),
                Duration::seconds(5),
            )
            .unwrap_err();
        assert_eq!(error.data.as_ref().unwrap()["name"], "UNSUPPORTED");
    }
}

#[test]
// TODO(spice-test): EXPERIMENTAL_indexer_block returns Unsupported under spice.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_rpc_rejects_concurrent_assembly() {
    let mut env = setup();
    let block_hash = env.validator().head().last_block_hash;
    let (first, second) = env
        .node_runner(0)
        .run_with_jsonrpc_client(
            |client| {
                let first = client.experimental_indexer_block(block_hash);
                let second = client.experimental_indexer_block(block_hash);
                Box::pin(async move { Ok(join(first, second).await) })
            },
            Duration::seconds(5),
        )
        .unwrap();
    let results = [first, second];
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    let error = results.into_iter().find_map(Result::err).unwrap();
    assert_eq!(error.data.as_ref().unwrap()["name"], "BUSY");
    env.node_runner(0)
        .run_with_jsonrpc_client(
            |client| client.experimental_indexer_block(block_hash),
            Duration::seconds(5),
        )
        .unwrap();
}

#[test]
// TODO(spice-test): the indexer streams no receipts, outcomes or state changes under spice yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_indexer_rpc_tracks_multiple_shards() {
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .rpc_config(RpcConfig { enable_indexer_rpc: true, ..RpcConfig::default() })
        .num_shards(2)
        .track_all_shards()
        .build();
    let height = env.validator().head().height;
    let mut receiver = start_indexer(&env, SyncModeEnum::BlockHeight(height));
    let message = receive_indexer_message(&mut env, &mut receiver);
    assert_eq!(message.shards.len(), 2);
    assert!(message.shards.iter().all(|shard| shard.chunk.is_some()));
}

#[test]
fn test_indexer_rpc_disabled_by_default() {
    let mut env = TestLoopBuilder::new().enable_rpc().build();
    let error = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.experimental_indexer_block(CryptoHash::default()),
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_eq!(error.code, -32601);
}
