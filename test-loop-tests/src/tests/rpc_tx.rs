use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::create_account_id;
use crate::utils::node::{assert_receipts_match_outcomes, total_tokens_burnt};
use assert_matches::assert_matches;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_jsonrpc_primitives::types::transactions::{
    RpcTransactionResponse, RpcTransactionStatusRequest, TransactionInfo,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::serialize::to_base64;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{AccountId, Balance, Gas};
use near_primitives::views::{
    ActionView, ExecutionStatusView, FinalExecutionOutcomeView, FinalExecutionOutcomeViewEnum,
    FinalExecutionOutcomeWithReceiptView, FinalExecutionStatus, ReceiptEnumView, TxExecutionStatus,
};
use serde_json::json;

#[test]
fn test_rpc_tx_status_by_signed_transaction_after_inclusion() {
    init_test_logger();

    // Setup: an RPC node and two user accounts.
    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .build();

    // Apply: send a transfer and wait until it is executed.
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, Balance::from_near(1));
    broadcast_tx_commit(&mut env, &tx);

    // Check: asking for the status with the signed transaction, whose nonce is now used, returns
    // its outcome.
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::from_signed_tx(tx.clone()),
                    wait_until: TxExecutionStatus::Executed,
                })
            },
            Duration::seconds(10),
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    assert_eq!(outcome.transaction.id(), tx.get_hash());
    assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_));

    // Check: asking without waiting for a signed transaction that was never sent returns an error
    // that it does not exist.
    let unsent = env.rpc_node().tx_send_money(&sender, &receiver, Balance::from_near(1));
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::from_signed_tx(unsent.clone()),
                    wait_until: TxExecutionStatus::None,
                })
            },
            Duration::seconds(10),
        )
        .unwrap_err();
    assert_eq!(
        *err.data.unwrap(),
        json!(format!("Transaction {} doesn't exist", unsent.get_hash()))
    );
}

#[test]
fn test_rpc_send_included_transaction_again_returns_its_outcome() {
    init_test_logger();

    // Setup: an RPC node and two user accounts.
    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .build();
    let sender_balance = env.rpc_node().query_balance(&sender);
    let receiver_balance = env.rpc_node().query_balance(&receiver);

    // Apply: send a transfer, then send the same signed transaction again after it is executed,
    // as a client does when it retries after losing the first answer.
    let amount = Balance::from_near(1);
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, amount);
    let first = broadcast_tx_commit(&mut env, &tx);
    let second = broadcast_tx_commit(&mut env, &tx);
    // `broadcast_tx_commit` does not wait for the gas refund, so run until it lands.
    for receipt_id in first.receipts_outcome.iter().flat_map(|outcome| &outcome.outcome.receipt_ids)
    {
        env.rpc_runner().run_until_outcome_available(*receipt_id, Duration::seconds(5));
    }

    // Check: the second send returns the outcome of the first instead of an `InvalidNonce` error,
    // and the transfer is applied once: the sender pays the amount and the gas once.
    assert_eq!(second.transaction.id(), first.transaction.id());
    assert_matches!(second.status, FinalExecutionStatus::SuccessValue(_));
    let sender_paid = amount.checked_add(total_tokens_burnt(&first)).unwrap();
    assert_eq!(
        env.rpc_node().query_balance(&sender),
        sender_balance.checked_sub(sender_paid).unwrap()
    );
    assert_eq!(
        env.rpc_node().query_balance(&receiver),
        receiver_balance.checked_add(amount).unwrap()
    );
}

#[test]
fn test_rpc_tx_status_lists_receipts_of_outcomes() {
    init_test_logger();

    // Setup: an RPC node, a sender, and a contract account with the test contract.
    let sender = create_account_id("sender");
    let contract = create_account_id("contract");
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .add_user_accounts([&sender, &contract], Balance::from_near(100))
        .build();

    // Apply and check: the final status lists a receipt for every receipt outcome, gas refunds
    // included. A contract deploy goes to the signer's own account, so the status does not list
    // its local receipt, and lists only the refund of the gas bought for it.
    let deploy = env.rpc_node().tx_deploy_test_contract(&contract);
    broadcast_tx_commit(&mut env, &deploy);
    let outcome = tx_status(&mut env, deploy.get_hash(), &contract, TxExecutionStatus::Final);
    assert_receipts_match_outcomes(&outcome);
    let [refund] = &outcome.receipts[..] else {
        panic!("expected only the refund receipt, got {:?}", outcome.receipts);
    };
    assert!(refund.predecessor_id.is_system(), "not a refund: {refund:?}");

    // Apply and check: a transfer and a function call go to another account, so the status also
    // lists the receipt each transaction created.
    let transfer = env.rpc_node().tx_send_money(&sender, &contract, Balance::from_near(1));
    broadcast_tx_commit(&mut env, &transfer);
    let outcome = tx_status(&mut env, transfer.get_hash(), &sender, TxExecutionStatus::Final);
    assert_receipts_match_outcomes(&outcome);

    let mut key_value = 42u64.to_le_bytes().to_vec();
    key_value.extend(24u64.to_le_bytes());
    let call = env.rpc_node().tx_call(
        &sender,
        &contract,
        "write_key_value",
        key_value,
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    broadcast_tx_commit(&mut env, &call);
    let outcome = tx_status(&mut env, call.get_hash(), &sender, TxExecutionStatus::Final);
    assert_receipts_match_outcomes(&outcome);

    // Check: `EXPERIMENTAL_tx_status`, the deprecated name of `tx_status` that nodes still serve,
    // lists the same receipts.
    let request = RpcTransactionStatusRequest {
        transaction_info: TransactionInfo::TransactionId {
            tx_hash: call.get_hash(),
            sender_account_id: sender.clone(),
        },
        wait_until: TxExecutionStatus::Final,
    };
    #[allow(deprecated)]
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.EXPERIMENTAL_tx_status(request),
            Duration::seconds(10),
        )
        .unwrap();
    let Some(FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(experimental)) =
        response.final_execution_outcome
    else {
        panic!("EXPERIMENTAL_tx_status returned no outcome with receipts");
    };
    assert_eq!(experimental.receipts, outcome.receipts);
}

#[test]
fn test_rpc_tx_status_includes_cross_contract_receipt() {
    init_test_logger();

    // Setup: an RPC node and a user account with the test contract. The gas price is at least the
    // price gas is bought at, so the call gets no refund receipt and the `ext_sha256` receipt is
    // its last outgoing receipt, as on mainnet.
    let user = create_account_id("user");
    let gas_price = Balance::from_yoctonear(1_000_000_000);
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .gas_prices(gas_price, gas_price)
        .add_user_account(&user, Balance::from_near(100))
        .build();
    let deploy = env.rpc_node().tx_deploy_test_contract(&user);
    broadcast_tx_commit(&mut env, &deploy);

    // Apply: call a method that calls `ext_sha256` on the same account through a receipt, and
    // run until the call itself is executed. The `ext_sha256` receipt runs in a later block.
    let args =
        format!(r#"{{"account_id": "{user}", "method_name": "ext_sha256", "total_args_size": 1}}"#);
    let call = env.rpc_node().tx_call(
        &user,
        &user,
        "generate_large_receipt",
        args.into_bytes(),
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    env.rpc_node().submit_tx(call.clone());
    env.rpc_runner().run_until_outcome_available(call.get_hash(), Duration::seconds(5));
    let call_receipt_id = env.rpc_node().tx_receipt_id(call.get_hash());
    env.rpc_runner().run_until_outcome_available(call_receipt_id, Duration::seconds(5));
    let [ext_sha256_receipt_id] =
        env.rpc_node().execution_outcome(call_receipt_id).outcome.receipt_ids[..]
    else {
        panic!("expected the call to create one receipt");
    };
    assert!(
        env.rpc_node().get_execution_outcome(&ext_sha256_receipt_id).is_err(),
        "the ext_sha256 receipt ran before tx_status was called"
    );

    // Check: the executed status waits for the `ext_sha256` receipt and lists it with its
    // successful outcome. The RPC used to treat the last outgoing receipt as a refund and return
    // before it ran (#13872).
    let outcome =
        tx_status(&mut env, call.get_hash(), &user, TxExecutionStatus::ExecutedOptimistic);
    let function_call_receipts: Vec<_> = outcome
        .receipts
        .iter()
        .filter(|receipt| {
            matches!(&receipt.receipt, ReceiptEnumView::Action { actions, .. }
                if actions.iter().any(|action| matches!(action, ActionView::FunctionCall { .. })))
        })
        .collect();
    let [receipt] = function_call_receipts[..] else {
        panic!("expected one function call receipt, got {function_call_receipts:?}");
    };
    assert_matches!(&receipt.receipt, ReceiptEnumView::Action { actions, .. }
        if matches!(&actions[0], ActionView::FunctionCall { method_name, .. } if method_name == "ext_sha256"));
    let receipt_outcome = outcome
        .final_outcome
        .receipts_outcome
        .iter()
        .find(|receipt_outcome| receipt_outcome.id == receipt.receipt_id)
        .expect("no outcome for the ext_sha256 receipt");
    assert_matches!(receipt_outcome.outcome.status, ExecutionStatusView::SuccessValue(_));
}

#[test]
fn test_rpc_node_without_the_shard_forwards_transaction() {
    init_test_logger();

    // Setup: two validators, an observer that tracks no shard, and an RPC node that tracks all
    // shards. The builder puts the observer after the validators and the RPC node last.
    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let observer = create_account_id("observer");
    let observer_index = 2;
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .num_shards(2)
        .enable_rpc()
        .add_non_validator_client(&observer)
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .config_modifier(move |config, index| {
            if index == observer_index {
                config.tracked_shards_config = TrackedShardsConfig::NoShards;
            }
        })
        .build();
    assert_eq!(env.node_datas[observer_index].account_id, observer);
    assert!(env.node(observer_index).tracked_shards().is_empty(), "the observer tracks a shard");
    let sender_balance = env.rpc_node().query_balance(&sender);
    let receiver_balance = env.rpc_node().query_balance(&receiver);

    // Apply: send a transfer to the observer with `broadcast_tx_async`.
    let amount = Balance::from_near(1);
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, amount);
    let tx_base64 = to_base64(&borsh::to_vec(&tx).unwrap());
    env.node_runner(observer_index)
        .run_with_jsonrpc_client(
            |client| client.broadcast_tx_async(tx_base64),
            Duration::seconds(5),
        )
        .unwrap();

    // Check: the observer cannot check or include the transfer, so it lands only if the observer
    // forwards it. The RPC node reports it final and the amount moved.
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId {
                        tx_hash: tx.get_hash(),
                        sender_account_id: sender.clone(),
                    },
                    wait_until: TxExecutionStatus::Final,
                })
            },
            Duration::seconds(30),
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_));
    let sender_paid = amount.checked_add(total_tokens_burnt(&outcome)).unwrap();
    assert_eq!(
        env.rpc_node().query_balance(&sender),
        sender_balance.checked_sub(sender_paid).unwrap()
    );
    assert_eq!(
        env.rpc_node().query_balance(&receiver),
        receiver_balance.checked_add(amount).unwrap()
    );
}

/// Sends `tx` with `broadcast_tx_commit` and returns its successful outcome.
fn broadcast_tx_commit(env: &mut TestLoopEnv, tx: &SignedTransaction) -> FinalExecutionOutcomeView {
    let tx_base64 = to_base64(&borsh::to_vec(tx).unwrap());
    let response: RpcTransactionResponse = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.broadcast_tx_commit(tx_base64),
            Duration::seconds(10),
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_));
    outcome
}

/// Asks the `tx_status` method for the status of a transaction, with its receipts, waiting until
/// `wait_until`.
fn tx_status(
    env: &mut TestLoopEnv,
    tx_hash: CryptoHash,
    sender_account_id: &AccountId,
    wait_until: TxExecutionStatus,
) -> FinalExecutionOutcomeWithReceiptView {
    let sender_account_id = sender_account_id.clone();
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx_status(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId { tx_hash, sender_account_id },
                    wait_until,
                })
            },
            Duration::seconds(10),
        )
        .unwrap();
    assert_matches!(
        response.final_execution_status,
        TxExecutionStatus::ExecutedOptimistic
            | TxExecutionStatus::Executed
            | TxExecutionStatus::Final
    );
    let Some(FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(outcome)) =
        response.final_execution_outcome
    else {
        panic!("tx_status returned no outcome with receipts");
    };
    assert_matches!(outcome.final_outcome.status, FinalExecutionStatus::SuccessValue(_));
    outcome
}
