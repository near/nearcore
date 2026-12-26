use crate::env::setup::setup_no_network;
use near_async::ActorSystem;
use near_async::messaging::CanSendAsync;
use near_async::time::Clock;
use near_client::{GetBlock, Query, Status};
use near_crypto::InMemorySigner;
use near_network::client::{ProcessTxRequest, ProcessTxResponse};
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt;
use near_parameters::{RuntimeConfig, RuntimeConfigView};
use near_primitives::action::{Action, DeployContractAction};
use near_primitives::hash::CryptoHash;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{AccountId, BlockReference, Finality};
use near_primitives::views::{QueryRequest, QueryResponseKind};
use std::time::Duration;

#[tokio::test]
async fn test_convert_block_changes_to_transactions() {
    let actor_system = ActorSystem::new();
    let runtime_config: RuntimeConfigView = RuntimeConfig::test().into();
    let actor_handles = setup_no_network(
        Clock::real(),
        actor_system.clone(),
        vec!["test".parse().unwrap()],
        "other".parse().unwrap(),
        true,
        false,
    );
    near_rosetta_rpc::test::test_convert_block_changes_to_transactions(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_gas_key_changes_to_transactions(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_stake_gas_prepayment(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_function_call_deposit_separation(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_external_call_operations(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_execution_status_propagation(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_block_transactions_are_sorted_by_identifier(
        &actor_handles.view_client_actor,
        &runtime_config,
    )
    .await;
    near_rosetta_rpc::test::test_query_gas_key_info(&actor_handles.view_client_actor).await;
    actor_system.stop();
}

#[ignore_spice("TODO(spice-test)")]
#[tokio::test]
async fn test_account_balance_currencies() {
    let actor_system = ActorSystem::new();
    let account_id: AccountId = "test".parse().unwrap();
    let actor_handles = setup_no_network(
        Clock::real(),
        actor_system.clone(),
        vec![account_id.clone()],
        account_id.clone(),
        true,
        false,
    );

    let code = near_test_contracts::wat_contract(
        r#"(module
            (import "env" "value_return" (func $value_return (param i64 i64)))
            (memory 1)
            (data (i32.const 0) "\"42\"")
            (func (export "ft_balance_of")
                (call $value_return (i64.const 4) (i64.const 0)))
        )"#,
    );
    let block = actor_handles.view_client_actor.send_async(GetBlock::latest()).await;
    let transaction = SignedTransaction::from_actions(
        1,
        account_id.clone(),
        account_id.clone(),
        &InMemorySigner::test_signer(&account_id),
        vec![Action::DeployContract(DeployContractAction { code })],
        block.unwrap().unwrap().header.hash,
    );
    let response = actor_handles
        .rpc_handler_actor
        .send_async(ProcessTxRequest {
            transaction: transaction.into(),
            is_forwarded: false,
            check_only: false,
        })
        .await
        .unwrap();
    assert!(matches!(response, ProcessTxResponse::ValidTx));

    // `/account/balance` reads the final block, so wait until the contract is there.
    let is_contract_deployed = async || {
        let query = Query::new(
            BlockReference::Finality(Finality::Final),
            QueryRequest::ViewAccount { account_id: account_id.clone() },
        );
        let response = actor_handles.view_client_actor.send_async(query).await.unwrap();
        matches!(
            response.map(|response| response.kind),
            Ok(QueryResponseKind::ViewAccount(account)) if account.code_hash != CryptoHash::default()
        )
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while !is_contract_deployed().await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("contract should be deployed in a final block");

    let status = actor_handles
        .client_actor
        .send_async(Status { is_health_check: false, detailed: false }.span_wrap())
        .await
        .unwrap()
        .unwrap();
    near_rosetta_rpc::test::test_account_balance_currencies(
        &actor_handles.client_actor,
        &actor_handles.view_client_actor,
        &actor_handles.rpc_handler_actor,
        &status.chain_id,
        "42",
    )
    .await;
    actor_system.stop();
}
