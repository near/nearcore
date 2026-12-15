use crate::utils::sharded_rpc::{TwoShardHarness, assert_rpc_error, rpc_error_info};
use near_async::time::Duration;
use near_client_primitives::types::QueryError;
use near_crypto::{KeyType, PublicKey, PublicKeyHandle, SecretKey};
use near_jsonrpc::client::ChunkId;
use near_jsonrpc_primitives::errors::{RpcError, RpcErrorKind};
use near_jsonrpc_primitives::message::Message;
use near_jsonrpc_primitives::types::call_function::RpcCallFunctionRequest;
use near_jsonrpc_primitives::types::changes::{
    RpcStateChangesInBlockByTypeRequest, RpcStateChangesInBlockByTypeResponse,
    RpcStateChangesInBlockRequest, RpcStateChangesInBlockResponse,
};
use near_jsonrpc_primitives::types::chunks::ChunkReference;
use near_jsonrpc_primitives::types::congestion::RpcCongestionLevelRequest;
use near_jsonrpc_primitives::types::light_client::{
    RpcLightClientExecutionProofRequest, RpcLightClientExecutionProofResponse,
};
use near_jsonrpc_primitives::types::query::{QueryResponseKind, RpcQueryRequest};
use near_jsonrpc_primitives::types::receipts::{
    ReceiptReference, RpcReceiptRequest, RpcReceiptResponse,
};
use near_jsonrpc_primitives::types::view_access_key::RpcViewAccessKeyRequest;
use near_jsonrpc_primitives::types::view_access_key_list::RpcViewAccessKeyListRequest;
use near_jsonrpc_primitives::types::view_account::RpcViewAccountRequest;
use near_jsonrpc_primitives::types::view_code::RpcViewCodeRequest;
use near_jsonrpc_primitives::types::view_gas_key_nonces::RpcViewGasKeyNoncesRequest;
use near_jsonrpc_primitives::types::view_state::RpcViewStateRequest;
use near_o11y::testonly::init_test_logger;
use near_primitives::account::AccessKey;
use near_primitives::action::{
    Action, AddKeyAction, GlobalContractDeployMode, GlobalContractIdentifier,
};
use near_primitives::errors::ActionsValidationError;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{
    AccountId, Balance, BlockId, BlockReference, Finality, FunctionArgs, Gas, StoreKey,
    TransactionOrReceiptId,
};
use near_primitives::universal_state_init::{UniversalStateInit, UniversalStateInitV1};
use near_primitives::views::{
    FinalExecutionStatus, QueryRequest, StateChangesRequestView, StateInitView,
};
use near_store::ShardUId;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// EXPERIMENTAL_view_account queries should be forwarded to the right shard.
#[test]
fn test_rpc_view_account_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_view_account = |node_id: &AccountId,
                                account: &AccountId,
                                expected_balance: Balance|
     -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_account(RpcViewAccountRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    account_id: account.clone(),
                })
            },
            Duration::seconds(5),
        )?;
        assert_eq!(result.account.amount, expected_balance, "node: {node_id}, account: {account}");
        Ok(())
    };

    // Cross-shard forwarding.
    run_view_account(&h.zoe_node, &h.alice, Balance::from_near(100)).unwrap();
    run_view_account(&h.alice_node, &h.zoe, Balance::from_near(200)).unwrap();
    // Local.
    run_view_account(&h.alice_node, &h.alice, Balance::from_near(100)).unwrap();
    run_view_account(&h.zoe_node, &h.zoe, Balance::from_near(200)).unwrap();
}

/// Standard `query` ViewAccount should be forwarded to the right shard.
#[test]
fn test_rpc_query_view_account_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_query_view_account = |node_id: &AccountId,
                                      account: &AccountId,
                                      expected_balance: Balance|
     -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
            RpcQueryRequest {
                block_reference: BlockReference::Finality(Finality::None),
                request: QueryRequest::ViewAccount { account_id: account.clone() },
            },
            Duration::seconds(5),
        )?;
        match result.kind {
            QueryResponseKind::ViewAccount(view) => {
                assert_eq!(view.amount, expected_balance, "node: {node_id}, account: {account}");
            }
            other => panic!("expected ViewAccount, got: {other:?}"),
        }
        Ok(())
    };

    // Cross-shard forwarding.
    run_query_view_account(&h.zoe_node, &h.alice, Balance::from_near(100)).unwrap();
    run_query_view_account(&h.alice_node, &h.zoe, Balance::from_near(200)).unwrap();
    // Local.
    run_query_view_account(&h.alice_node, &h.alice, Balance::from_near(100)).unwrap();
    run_query_view_account(&h.zoe_node, &h.zoe, Balance::from_near(200)).unwrap();
}

/// Standard `query` ViewAccessKey should be forwarded to the right shard.
#[test]
fn test_rpc_query_view_access_key_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_query_view_access_key = |node_id: &AccountId,
                                         account: &AccountId|
     -> Result<(), RpcError> {
        let public_key = near_primitives::test_utils::create_user_test_signer(account.as_ref())
            .public_key()
            .into();
        let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
            RpcQueryRequest {
                block_reference: BlockReference::Finality(Finality::None),
                request: QueryRequest::ViewAccessKey { account_id: account.clone(), public_key },
            },
            Duration::seconds(5),
        )?;
        match result.kind {
            QueryResponseKind::AccessKey(_) => {}
            other => panic!("expected AccessKey, got: {other:?}"),
        }
        Ok(())
    };

    // Cross-shard forwarding.
    run_query_view_access_key(&h.zoe_node, &h.alice).unwrap();
    run_query_view_access_key(&h.alice_node, &h.zoe).unwrap();
    // Local.
    run_query_view_access_key(&h.alice_node, &h.alice).unwrap();
    run_query_view_access_key(&h.zoe_node, &h.zoe).unwrap();
}

/// Cross-shard query for a nonexistent access key should return the backward-compatible
/// error.
#[test]
fn test_rpc_query_unknown_access_key_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let alice = h.alice.clone();
    // Use a public key that doesn't belong to alice.
    let bogus_key: near_crypto::PublicKey =
        "ed25519:6E8sCci9badyRkXb3JoRpBj5p8C6Tw41ELDZoiihKEtp".parse().unwrap();

    let response = h
        .env
        .runner_for_account(&h.zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                let request = Message::request(
                    "query".to_string(),
                    serde_json::to_value(RpcQueryRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        request: QueryRequest::ViewAccessKey {
                            account_id: alice.clone(),
                            public_key: bogus_key.clone().into(),
                        },
                    })
                    .unwrap(),
                );
                client.transport.send_jsonrpc_request(request, false)
            },
            Duration::seconds(5),
        )
        .unwrap();

    // process_query_response wraps UnknownAccessKey as a successful JSON-RPC result.
    match response {
        Message::Response(resp) => {
            let value = resp.result.expect("expected Ok result with backward-compat error JSON");
            assert!(value.get("error").is_some());
            assert!(value.get("logs").is_some());
            assert!(value.get("block_height").is_some());
            assert!(value.get("block_hash").is_some());
            let error_msg = value["error"].as_str().unwrap();
            assert_eq!(
                error_msg,
                format!("access key {bogus_key} does not exist while viewing"),
                "an existing account must report the key, not the account: {error_msg}"
            );
        }
        other => panic!("expected Response, got: {other:?}"),
    }
}

/// `query` must report a missing account as a structured error, not a flat message.
/// Legacy clients word-match the flat message and read an unrecognized one as a
/// contract execution error. See nearcore#16185.
#[test]
fn test_rpc_query_unknown_account_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let nonexistent: AccountId = "nonexistent.near".parse().unwrap();
    let bogus_key: near_crypto::PublicKey =
        "ed25519:6E8sCci9badyRkXb3JoRpBj5p8C6Tw41ELDZoiihKEtp".parse().unwrap();

    let response = h
        .env
        .runner_for_account(&h.zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                let request = Message::request(
                    "query".to_string(),
                    serde_json::to_value(RpcQueryRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        request: QueryRequest::ViewAccessKey {
                            account_id: nonexistent.clone(),
                            public_key: bogus_key.clone().into(),
                        },
                    })
                    .unwrap(),
                );
                client.transport.send_jsonrpc_request(request, false)
            },
            Duration::seconds(5),
        )
        .unwrap();

    match response {
        Message::Response(resp) => {
            let err = resp.result.expect_err("a missing account must be a structured error");
            assert_rpc_error(&err, "UNKNOWN_ACCOUNT");
        }
        other => panic!("expected Response, got: {other:?}"),
    }
}

/// The handler error `method` returns on `node`.
fn handler_error(h: &mut TwoShardHarness, node: &AccountId, method: &str, params: &Value) -> Value {
    let response = h
        .env
        .runner_for_account(node)
        .run_with_jsonrpc_client(
            |client| {
                let request = Message::request(method.to_string(), params.clone());
                client.transport.send_jsonrpc_request(request, false)
            },
            Duration::seconds(5),
        )
        .unwrap();
    let Message::Response(response) = response else {
        panic!("{method} on {node}: expected a response, got {response:?}");
    };
    let err = match response.result {
        Ok(value) => panic!("{method} on {node}: expected an error, got {value}"),
        Err(err) => err,
    };
    let Some(RpcErrorKind::HandlerError(cause)) = err.error_struct.as_ref() else {
        panic!("{method} on {node}: expected a handler error, got {err:?}");
    };
    cause.as_ref().clone()
}

/// All six queries give a structured `UNINITIALIZED_ACCOUNT` for an uninitialized `0u`
/// account, via `query` and `EXPERIMENTAL_*`.
#[test]
fn test_rpc_uninitialized_account_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // Funding a `0u` id leaves it uninitialized.
    let public_key = SecretKey::from_seed(KeyType::ED25519, "uninitialized").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();
    let tx = h.env.node_for_account(&h.alice_node).tx_send_money(
        &h.alice,
        &account,
        Balance::from_near(1),
    );
    h.env.runner_for_account(&h.alice_node).run_tx(tx, Duration::seconds(5));
    h.env.runner_for_account(&h.alice_node).run_for_number_of_blocks(1);

    let block_reference = BlockReference::Finality(Finality::None);
    let queries = [
        QueryRequest::CallFunction {
            account_id: account.clone(),
            method_name: "log_something".to_string(),
            args: FunctionArgs::from(vec![]),
            state_init: None,
        },
        QueryRequest::ViewCode { account_id: account.clone() },
        QueryRequest::ViewState {
            account_id: account.clone(),
            prefix: StoreKey::from(vec![]),
            after_key: None,
            limit: None,
            include_proof: false,
        },
        QueryRequest::ViewAccessKey {
            account_id: account.clone(),
            public_key: public_key.clone().into(),
        },
        QueryRequest::ViewAccessKeyList {
            account_id: account.clone(),
            after_key: None,
            limit: None,
        },
        QueryRequest::ViewGasKeyNonces {
            account_id: account.clone(),
            public_key: public_key.clone().into(),
        },
    ];
    let mut requests: Vec<_> = queries
        .into_iter()
        .map(|request| {
            let params = RpcQueryRequest { block_reference: block_reference.clone(), request };
            ("query", serde_json::to_value(params).unwrap())
        })
        .collect();
    requests.extend([
        (
            "EXPERIMENTAL_call_function",
            serde_json::to_value(RpcCallFunctionRequest {
                block_reference: block_reference.clone(),
                account_id: account.clone(),
                method_name: "log_something".to_string(),
                args: FunctionArgs::from(vec![]),
                state_init: None,
            })
            .unwrap(),
        ),
        (
            "EXPERIMENTAL_view_code",
            serde_json::to_value(RpcViewCodeRequest {
                block_reference: block_reference.clone(),
                account_id: account.clone(),
            })
            .unwrap(),
        ),
        (
            "EXPERIMENTAL_view_state",
            serde_json::to_value(RpcViewStateRequest {
                block_reference: block_reference.clone(),
                account_id: account.clone(),
                prefix: StoreKey::from(vec![]),
                after_key: None,
                limit: None,
                include_proof: false,
            })
            .unwrap(),
        ),
        (
            "EXPERIMENTAL_view_access_key",
            serde_json::to_value(RpcViewAccessKeyRequest {
                block_reference: block_reference.clone(),
                account_id: account.clone(),
                public_key: public_key.clone().into(),
            })
            .unwrap(),
        ),
        (
            "EXPERIMENTAL_view_access_key_list",
            serde_json::to_value(RpcViewAccessKeyListRequest {
                block_reference: block_reference.clone(),
                account_id: account.clone(),
                after_key: None,
                limit: None,
            })
            .unwrap(),
        ),
        (
            "EXPERIMENTAL_view_gas_key_nonces",
            serde_json::to_value(RpcViewGasKeyNoncesRequest {
                block_reference: block_reference.clone(),
                account_id: account.clone(),
                public_key: public_key.into(),
            })
            .unwrap(),
        ),
    ]);

    // Locally and forwarded.
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        for (method, params) in &requests {
            let cause = handler_error(&mut h, &node, method, params);
            assert_eq!(cause["name"], "UNINITIALIZED_ACCOUNT", "{method} on {node}");
            assert_eq!(
                cause["info"]["requested_account_id"],
                account.as_str(),
                "{method} on {node}"
            );
        }
    }
}

/// `state_init` through `query` and `EXPERIMENTAL_call_function` on both nodes, errors included.
#[test]
fn test_rpc_call_function_with_state_init() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    let deploy = h.env.node_for_account(&h.alice_node).tx_deploy_global_contract(
        &h.alice,
        near_test_contracts::rs_contract().to_vec(),
        GlobalContractDeployMode::AccountId,
    );
    h.env.runner_for_account(&h.alice_node).run_tx(deploy, Duration::seconds(5));
    // `run_tx` doesn't wait for the code's distribution.
    h.env.runner_for_account(&h.alice_node).run_for_number_of_blocks(1);

    let key = 7u64.to_le_bytes().to_vec();
    let value = 42u64.to_le_bytes().to_vec();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(GlobalContractIdentifier::AccountId(h.alice.clone())),
        data: BTreeMap::from([(key.clone(), value.clone())]),
        access_keys: BTreeSet::new(),
    });
    let account = state_init.derive_account_id();
    let state_init = StateInitView::Universal(state_init.to_raw());

    // Locally and forwarded.
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        let response = h
            .env
            .runner_for_account(&node)
            .run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::CallFunction {
                        account_id: account.clone(),
                        method_name: "read_value".to_string(),
                        args: FunctionArgs::from(key.clone()),
                        state_init: Some(state_init.clone()),
                    },
                },
                Duration::seconds(5),
            )
            .unwrap();
        let QueryResponseKind::CallResult(call) = response.kind else {
            panic!("query on {node}: unexpected response {:?}", response.kind);
        };
        assert_eq!(call.result, value, "query on {node}");

        let response = h
            .env
            .runner_for_account(&node)
            .run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_call_function(RpcCallFunctionRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        account_id: account.clone(),
                        method_name: "read_value".to_string(),
                        args: FunctionArgs::from(key.clone()),
                        state_init: Some(state_init.clone()),
                    })
                },
                Duration::seconds(5),
            )
            .unwrap();
        assert_eq!(response.result.result, value, "EXPERIMENTAL_call_function on {node}");
    }

    // Errors: an init for another account, and one with missing code.
    let other = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let missing_code = GlobalContractIdentifier::CodeHash(CryptoHash::hash_bytes(b"missing"));
    let missing = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(missing_code.clone()),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let invalid_receiver = ActionsValidationError::InvalidUniversalStateInitReceiver {
        derived_id: other.derive_account_id(),
        receiver_id: account.clone(),
    };
    let cases = [
        (
            account,
            other.to_raw(),
            "INVALID_STATE_INIT",
            "error",
            serde_json::to_value(invalid_receiver).unwrap(),
        ),
        (
            missing.derive_account_id(),
            missing.to_raw(),
            "NO_GLOBAL_CONTRACT_CODE",
            "identifier",
            serde_json::to_value(missing_code).unwrap(),
        ),
    ];
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        for (account_id, raw, name, field, expected) in &cases {
            let state_init = Some(StateInitView::Universal(raw.clone()));
            let query = RpcQueryRequest {
                block_reference: BlockReference::Finality(Finality::None),
                request: QueryRequest::CallFunction {
                    account_id: account_id.clone(),
                    method_name: "read_value".to_string(),
                    args: FunctionArgs::from(key.clone()),
                    state_init: state_init.clone(),
                },
            };
            let call = RpcCallFunctionRequest {
                block_reference: BlockReference::Finality(Finality::None),
                account_id: account_id.clone(),
                method_name: "read_value".to_string(),
                args: FunctionArgs::from(key.clone()),
                state_init,
            };
            let requests = [
                ("query", serde_json::to_value(query).unwrap()),
                ("EXPERIMENTAL_call_function", serde_json::to_value(call).unwrap()),
            ];
            for (method, params) in &requests {
                let cause = handler_error(&mut h, &node, method, params);
                assert_eq!(cause["name"], *name, "{method} on {node}");
                assert_eq!(cause["info"][*field], *expected, "{method} on {node}");
            }
        }
    }
}

/// Standard `query` ViewCode should be forwarded to the right shard.
#[test]
fn test_rpc_query_view_code_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    let mut run_query_view_code =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::ViewCode { account_id: account.clone() },
                },
                Duration::seconds(5),
            )?;
            match result.kind {
                QueryResponseKind::ViewCode(view) => {
                    assert!(!view.code.is_empty(), "node: {node_id}, account: {account}");
                }
                other => panic!("expected ViewCode, got: {other:?}"),
            }
            Ok(())
        };

    // Cross-shard.
    run_query_view_code(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_query_view_code(&h.alice_node, &h.alice).unwrap();
}

/// Standard `query` ViewState should be forwarded to the right shard.
#[test]
fn test_rpc_query_view_state_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    // Write a key-value pair to alice's contract state.
    let alice = h.alice.clone();
    let alice_node = h.alice_node.clone();
    let mut args = b"key42".to_vec();
    args.extend_from_slice(&42u64.to_le_bytes());
    let tx = h.env.node_for_account(&alice_node).tx_call(
        &alice,
        &alice,
        "write_key_value",
        args,
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    h.env.runner_for_account(&alice_node).run_tx(tx, Duration::seconds(5));

    let mut run_query_view_state =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::ViewState {
                        account_id: account.clone(),
                        prefix: StoreKey::from(vec![]),
                        after_key: None,
                        limit: None,
                        include_proof: false,
                    },
                },
                Duration::seconds(5),
            )?;
            match result.kind {
                QueryResponseKind::ViewState(view) => {
                    assert!(!view.values.is_empty(), "node: {node_id}, account: {account}");
                }
                other => panic!("expected ViewState, got: {other:?}"),
            }
            Ok(())
        };

    // Cross-shard.
    run_query_view_state(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_query_view_state(&h.alice_node, &h.alice).unwrap();
}

/// Standard `query` ViewAccessKeyList should be forwarded to the right shard.
#[test]
fn test_rpc_query_view_access_key_list_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_query_view_access_key_list =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::ViewAccessKeyList {
                        account_id: account.clone(),
                        after_key: None,
                        limit: None,
                    },
                },
                Duration::seconds(5),
            )?;
            match result.kind {
                QueryResponseKind::AccessKeyList(view) => {
                    assert!(!view.keys.is_empty(), "node: {node_id}, account: {account}");
                }
                other => panic!("expected AccessKeyList, got: {other:?}"),
            }
            Ok(())
        };

    // Cross-shard forwarding.
    run_query_view_access_key_list(&h.zoe_node, &h.alice).unwrap();
    run_query_view_access_key_list(&h.alice_node, &h.zoe).unwrap();
    // Local.
    run_query_view_access_key_list(&h.alice_node, &h.alice).unwrap();
    run_query_view_access_key_list(&h.zoe_node, &h.zoe).unwrap();
}

/// Standard `query` CallFunction should be forwarded to the right shard.
#[test]
fn test_rpc_query_call_function_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    let mut run_query_call_function =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::CallFunction {
                        account_id: account.clone(),
                        method_name: "log_something".to_string(),
                        args: FunctionArgs::from(vec![]),
                        state_init: None,
                    },
                },
                Duration::seconds(5),
            )?;
            match result.kind {
                QueryResponseKind::CallResult(_) => {}
                other => panic!("expected CallResult, got: {other:?}"),
            }
            Ok(())
        };

    // Cross-shard.
    run_query_call_function(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_query_call_function(&h.alice_node, &h.alice).unwrap();
}

/// Standard `query` ViewGasKeyNonces should be forwarded to the right shard.
/// Genesis accounts don't have gas keys, so this returns UNKNOWN_GAS_KEY.
/// The important thing is we get that error (not UNAVAILABLE_SHARD), proving forwarding works.
#[test]
fn test_rpc_query_view_gas_key_nonces_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_query_view_gas_key_nonces = |node_id: &AccountId, account: &AccountId| {
        let public_key =
            near_primitives::test_utils::create_user_test_signer(account.as_ref()).public_key();
        let err = h
            .env
            .runner_for_account(node_id)
            .run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::ViewGasKeyNonces {
                        account_id: account.clone(),
                        public_key: public_key.into(),
                    },
                },
                Duration::seconds(5),
            )
            .unwrap_err();
        assert!(
            err.message.contains("Server error"),
            "node: {node_id}, account: {account}, error: {err:?}"
        );
        match err.error_struct.unwrap() {
            near_jsonrpc_primitives::errors::RpcErrorKind::HandlerError(value) => {
                assert_eq!(value["name"], "UNKNOWN_GAS_KEY");
            }
            other => panic!("expected HandlerError, got: {other:?}"),
        }
    };

    // Cross-shard forwarding.
    run_query_view_gas_key_nonces(&h.zoe_node, &h.alice);
    run_query_view_gas_key_nonces(&h.alice_node, &h.zoe);
    // Local.
    run_query_view_gas_key_nonces(&h.alice_node, &h.alice);
    run_query_view_gas_key_nonces(&h.zoe_node, &h.zoe);
}

/// Standard `query` ViewGlobalContractCodeByAccountId should be forwarded to the right shard.
#[test]
fn test_rpc_query_view_global_contract_code_by_account_id_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let alice = h.alice.clone();
    let alice_node = h.alice_node.clone();

    // Deploy a global contract with AccountId mode.
    let code = near_test_contracts::trivial_contract().to_vec();
    let tx = h.env.node_for_account(&alice_node).tx_deploy_global_contract(
        &alice,
        code,
        near_primitives::action::GlobalContractDeployMode::AccountId,
    );
    h.env.runner_for_account(&alice_node).run_tx(tx, Duration::seconds(5));

    // Have alice use the global contract.
    let tx = h.env.node_for_account(&alice_node).tx_use_global_contract(
        &alice,
        near_primitives::action::GlobalContractIdentifier::AccountId(alice.clone()),
    );
    h.env.runner_for_account(&alice_node).run_tx(tx, Duration::seconds(5));

    let mut run_query_view_global_contract =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    request: QueryRequest::ViewGlobalContractCodeByAccountId {
                        account_id: account.clone(),
                    },
                },
                Duration::seconds(5),
            )?;
            match result.kind {
                QueryResponseKind::ViewCode(view) => {
                    assert!(!view.code.is_empty(), "node: {node_id}, account: {account}");
                }
                other => panic!("expected ViewCode, got: {other:?}"),
            }
            Ok(())
        };

    // Cross-shard.
    run_query_view_global_contract(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_query_view_global_contract(&h.alice_node, &h.alice).unwrap();
}

/// Global contract code is replicated to every shard, so a node should serve a code-hash query
/// from any shard it tracks. Queries each node's view client directly, bypassing RPC routing,
/// so a node that does not track the epoch's first shard must answer on its own.
#[test]
fn test_view_global_contract_code_on_node_not_tracking_first_shard() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let code = near_test_contracts::trivial_contract().to_vec();
    let code_hash = CryptoHash::hash_bytes(&code);
    let deploy = h.env.node_for_account(&h.alice_node).tx_deploy_global_contract(
        &h.alice,
        code.clone(),
        GlobalContractDeployMode::CodeHash,
    );
    h.env.runner_for_account(&h.alice_node).run_tx(deploy, Duration::seconds(5));
    // `run_tx` doesn't wait for the code's distribution.
    h.env.runner_for_account(&h.alice_node).run_for_number_of_blocks(1);
    // With SPICE, queries read the last executed block, which can trail the head.
    let head = h.env.node_for_account(&h.alice_node).head_block().header().clone();
    for node in [&h.alice_node, &h.zoe_node] {
        h.env.runner_for_account(node).run_until_block_executed(&head, Duration::seconds(5));
    }

    // Check the setup: each RPC node tracks exactly one shard, so one of them does not track
    // the epoch's first shard.
    let mut nodes_tracking_first_shard = 0;
    for node in [&h.alice_node, &h.zoe_node] {
        let client = h.env.node_for_account(node).client();
        let epoch_id = h.env.node_for_account(node).head().epoch_id;
        let shard_ids = client.epoch_manager.shard_ids(&epoch_id).unwrap();
        let tracked: Vec<bool> = shard_ids
            .iter()
            .map(|&shard_id| {
                client.shard_tracker.rpc_tracks_shard_at_epoch(shard_id, &epoch_id).unwrap()
            })
            .collect();
        assert_eq!(tracked.iter().filter(|&&t| t).count(), 1, "{node} should track one shard");
        if tracked[0] {
            nodes_tracking_first_shard += 1;
        }
    }
    assert_eq!(nodes_tracking_first_shard, 1, "exactly one RPC node should track the first shard");

    for node in [&h.alice_node, &h.zoe_node] {
        let response = h
            .env
            .node_for_account(node)
            .runtime_query(QueryRequest::ViewGlobalContractCode { code_hash })
            .unwrap_or_else(|err| panic!("query on {node} failed: {err:?}"));
        let near_primitives::views::QueryResponseKind::ViewCode(view) = response.kind else {
            panic!("query on {node}: unexpected response {:?}", response.kind);
        };
        assert_eq!(view.hash, code_hash, "query on {node}");
        assert_eq!(view.code, code, "query on {node}");

        // An unknown hash reports missing code, not an unavailable shard.
        let missing_hash = CryptoHash::hash_bytes(b"missing");
        let err = h
            .env
            .node_for_account(node)
            .runtime_query(QueryRequest::ViewGlobalContractCode { code_hash: missing_hash })
            .unwrap_err();
        assert!(
            matches!(err, QueryError::NoGlobalContractCode { .. }),
            "query on {node}: expected missing global contract code, got {err:?}"
        );
    }
}

/// Cross-shard CallFunction that triggers a VM error should return the backward-compatible
/// error format from `process_query_response`.
#[test]
fn test_rpc_query_call_function_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    let alice = h.alice.clone();
    // Cross-shard: call a nonexistent method on alice's contract from zoe's node.
    let response = h
        .env
        .runner_for_account(&h.zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                let request = Message::request(
                    "query".to_string(),
                    serde_json::to_value(RpcQueryRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        request: QueryRequest::CallFunction {
                            account_id: alice.clone(),
                            method_name: "nonexistent_method".to_string(),
                            args: FunctionArgs::from(vec![]),
                            state_init: None,
                        },
                    })
                    .unwrap(),
                );
                client.transport.send_jsonrpc_request(request, false)
            },
            Duration::seconds(5),
        )
        .unwrap();

    // process_query_response wraps ContractExecutionError as a successful JSON-RPC result.
    match response {
        Message::Response(resp) => {
            let value = resp.result.expect("expected Ok result with backward-compat error JSON");
            assert!(value.get("error").is_some());
            let error_msg = value["error"].as_str().unwrap();
            assert!(error_msg.contains("MethodNotFound"), "unexpected error message: {error_msg}");
            assert!(value.get("logs").is_some());
            assert!(value.get("block_height").is_some());
            assert!(value.get("block_hash").is_some());
        }
        other => panic!("expected Response, got: {other:?}"),
    }
}

/// EXPERIMENTAL_receipt queries should fan out across shards and return the receipt
/// regardless of which RPC node receives the query.
#[test]
// TODO(spice-test): SPICE does not save receipts to DBCol::Receipts, see #17045.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_rpc_receipt_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // Submit a cross-shard transfer to generate a receipt.
    let alice = h.alice.clone();
    let zoe = h.zoe.clone();
    let validator = h.validator.clone();
    let tx = h.env.node_for_account(&validator).tx_send_money(&alice, &zoe, Balance::from_near(1));
    let tx_hash = h.env.node_for_account(&validator).submit_tx(tx);

    // Wait for execution to complete.
    let target_height = h.env.node_for_account(&validator).head().height + 10;
    h.env.runner_for_account(&validator).run_until_executed_height(target_height);

    // Get receipt ID from the transaction outcome.
    let outcome = h.env.node_for_account(&validator).execution_outcome(tx_hash);
    let receipt_id = outcome.outcome.receipt_ids[0];

    let run_receipt_query = |h: &mut TwoShardHarness,
                             node_id: &AccountId,
                             receipt_id: CryptoHash|
     -> Result<RpcReceiptResponse, RpcError> {
        h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_receipt(RpcReceiptRequest {
                    receipt_reference: ReceiptReference { receipt_id },
                })
            },
            Duration::seconds(5),
        )
    };

    // Both RPC nodes should be able to return the receipt, even though only one shard has it.
    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();

    for node_id in [&alice_node, &zoe_node] {
        let receipt = run_receipt_query(&mut h, node_id, receipt_id)
            .unwrap_or_else(|e| panic!("receipt query from {node_id} failed: {e:?}"));
        let view = &receipt.receipt_view;
        assert_eq!(view.receipt_id, receipt_id);
        assert_eq!(view.predecessor_id, alice);
        assert_eq!(view.receiver_id, zoe);
    }

    // Query a nonexistent receipt — both nodes should return UnknownReceipt.
    let bogus_receipt_id = CryptoHash::hash_bytes(b"bogus");

    let err = run_receipt_query(&mut h, &alice_node, bogus_receipt_id).unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_RECEIPT");
    assert_eq!(rpc_error_info(&err)["receipt_id"], bogus_receipt_id.to_string());

    let err = run_receipt_query(&mut h, &zoe_node, bogus_receipt_id).unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_RECEIPT");
    assert_eq!(rpc_error_info(&err)["receipt_id"], bogus_receipt_id.to_string());
}

/// EXPERIMENTAL_view_code queries should be forwarded to the right shard.
#[test]
fn test_rpc_experimental_view_code_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    let mut run_view_code = |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_code(RpcViewCodeRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    account_id: account.clone(),
                })
            },
            Duration::seconds(5),
        )?;
        assert!(!result.code.code.is_empty(), "node: {node_id}, account: {account}");
        Ok(())
    };

    // Cross-shard.
    run_view_code(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_view_code(&h.alice_node, &h.alice).unwrap();
}

/// EXPERIMENTAL_view_state queries should be forwarded to the right shard.
#[test]
fn test_rpc_experimental_view_state_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    // Write a key-value pair to alice's contract state.
    let alice = h.alice.clone();
    let alice_node = h.alice_node.clone();
    let mut args = b"key42".to_vec();
    args.extend_from_slice(&42u64.to_le_bytes());
    let tx = h.env.node_for_account(&alice_node).tx_call(
        &alice,
        &alice,
        "write_key_value",
        args,
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    h.env.runner_for_account(&alice_node).run_tx(tx, Duration::seconds(5));

    let mut run_view_state = |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_state(RpcViewStateRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    account_id: account.clone(),
                    prefix: StoreKey::from(vec![]),
                    after_key: None,
                    limit: None,
                    include_proof: false,
                })
            },
            Duration::seconds(5),
        )?;
        assert!(!result.state.values.is_empty(), "node: {node_id}, account: {account}");
        Ok(())
    };

    // Cross-shard.
    run_view_state(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_view_state(&h.alice_node, &h.alice).unwrap();
}

/// EXPERIMENTAL_view_access_key queries should be forwarded to the right shard.
#[test]
fn test_rpc_experimental_view_access_key_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_view_access_key =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let public_key =
                near_primitives::test_utils::create_user_test_signer(account.as_ref()).public_key();
            let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_view_access_key(RpcViewAccessKeyRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        account_id: account.clone(),
                        public_key: public_key.into(),
                    })
                },
                Duration::seconds(5),
            )?;
            // Just verify we got a response without error.
            let _ = result.access_key;
            Ok(())
        };

    // Cross-shard forwarding.
    run_view_access_key(&h.zoe_node, &h.alice).unwrap();
    run_view_access_key(&h.alice_node, &h.zoe).unwrap();
    // Local.
    run_view_access_key(&h.alice_node, &h.alice).unwrap();
    run_view_access_key(&h.zoe_node, &h.zoe).unwrap();
}

/// EXPERIMENTAL_view_access_key_list queries should be forwarded to the right shard.
#[test]
fn test_rpc_experimental_view_access_key_list_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_view_access_key_list =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_view_access_key_list(RpcViewAccessKeyListRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        account_id: account.clone(),
                        after_key: None,
                        limit: None,
                    })
                },
                Duration::seconds(5),
            )?;
            assert!(!result.access_key_list.keys.is_empty(), "node: {node_id}, account: {account}");
            Ok(())
        };

    // Cross-shard forwarding.
    run_view_access_key_list(&h.zoe_node, &h.alice).unwrap();
    run_view_access_key_list(&h.alice_node, &h.zoe).unwrap();
    // Local.
    run_view_access_key_list(&h.alice_node, &h.alice).unwrap();
    run_view_access_key_list(&h.zoe_node, &h.zoe).unwrap();
}

/// EXPERIMENTAL_view_gas_key_nonces queries should be forwarded to the right shard.
/// Genesis accounts don't have gas keys, so this returns an error.
/// The important thing is we get UNKNOWN_GAS_KEY (not UNAVAILABLE_SHARD), proving forwarding works.
#[test]
fn test_rpc_experimental_view_gas_key_nonces_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let mut run_view_gas_key_nonces = |node_id: &AccountId, account: &AccountId| {
        let public_key =
            near_primitives::test_utils::create_user_test_signer(account.as_ref()).public_key();
        let err = h
            .env
            .runner_for_account(node_id)
            .run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_view_gas_key_nonces(RpcViewGasKeyNoncesRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        account_id: account.clone(),
                        public_key: public_key.into(),
                    })
                },
                Duration::seconds(5),
            )
            .unwrap_err();
        assert!(
            err.message.contains("Server error"),
            "node: {node_id}, account: {account}, error: {err:?}"
        );
        assert_rpc_error(&err, "UNKNOWN_GAS_KEY");
    };

    // Cross-shard forwarding.
    run_view_gas_key_nonces(&h.zoe_node, &h.alice);
    run_view_gas_key_nonces(&h.alice_node, &h.zoe);
    // Local.
    run_view_gas_key_nonces(&h.alice_node, &h.alice);
    run_view_gas_key_nonces(&h.zoe_node, &h.zoe);
}

/// EXPERIMENTAL_call_function queries should be forwarded to the right shard.
#[test]
fn test_rpc_experimental_call_function_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    let mut run_call_function =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_call_function(RpcCallFunctionRequest {
                        block_reference: BlockReference::Finality(Finality::None),
                        account_id: account.clone(),
                        method_name: "log_something".to_string(),
                        args: FunctionArgs::from(vec![]),
                        state_init: None,
                    })
                },
                Duration::seconds(5),
            )?;
            let _ = result.result;
            Ok(())
        };

    // Cross-shard.
    run_call_function(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_call_function(&h.alice_node, &h.alice).unwrap();
}

/// EXPERIMENTAL_congestion_level with BlockShardId should be forwarded to the right shard.
#[test]
fn test_rpc_experimental_congestion_level_block_shard_id_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let shard_layout = ShardLayout::multi_shard(2, 1);
    let shard_uids: Vec<ShardUId> = shard_layout.shard_uids().collect();
    let head_height = h.env.node_for_account(&h.validator).head().height;
    // Under SPICE execution trails the head; each RPC node must have executed the queried block.
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        h.env.runner_for_account(&node).run_until_executed_height(head_height);
    }

    let mut run_congestion_level =
        |node_id: &AccountId, shard_uid: ShardUId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_congestion_level(RpcCongestionLevelRequest {
                        chunk_reference: ChunkReference::BlockShardId {
                            block_id: near_primitives::types::BlockId::Height(head_height),
                            shard_id: shard_uid.shard_id(),
                        },
                    })
                },
                Duration::seconds(5),
            )?;
            assert!(result.congestion_level >= 0.0);
            Ok(())
        };

    // Cross-shard: query shard 1 from shard 0's node and vice versa.
    run_congestion_level(&h.alice_node, shard_uids[1]).unwrap();
    run_congestion_level(&h.zoe_node, shard_uids[0]).unwrap();
    // Local.
    run_congestion_level(&h.alice_node, shard_uids[0]).unwrap();
    run_congestion_level(&h.zoe_node, shard_uids[1]).unwrap();
}

/// EXPERIMENTAL_congestion_level with ChunkHash should be forwarded across shards.
#[test]
fn test_rpc_experimental_congestion_level_chunk_hash_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // Get a chunk hash from the head block.
    let validator = h.validator.clone();
    let head_block = h.env.node_for_account(&validator).head_block();
    // Under SPICE execution trails the head; each RPC node must have executed the queried block.
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        h.env.runner_for_account(&node).run_until_executed_height(head_block.header().height());
    }
    let chunk_hash = head_block.chunks()[0].chunk_hash().0;

    let mut run_congestion_level =
        |node_id: &AccountId, chunk_id: CryptoHash| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
                |client| {
                    client.EXPERIMENTAL_congestion_level(RpcCongestionLevelRequest {
                        chunk_reference: ChunkReference::ChunkHash { chunk_id },
                    })
                },
                Duration::seconds(5),
            )?;
            assert!(result.congestion_level >= 0.0);
            Ok(())
        };

    // Both nodes should be able to serve a ChunkHash query (falls back to all nodes).
    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();
    run_congestion_level(&alice_node, chunk_hash).unwrap();
    run_congestion_level(&zoe_node, chunk_hash).unwrap();
}

/// chunk queries by BlockId::Height + ShardId should be forwarded across shards.
#[test]
fn test_rpc_chunk_block_height_shard_id_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let shard_layout = ShardLayout::multi_shard(2, 1);
    let shard_uids: Vec<ShardUId> = shard_layout.shard_uids().collect();
    let head_height = h.env.node_for_account(&h.validator).head().height;

    let mut run_chunk = |node_id: &AccountId, shard_uid: ShardUId| -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.chunk(ChunkId::BlockShardId(
                    BlockId::Height(head_height),
                    shard_uid.shard_id(),
                ))
            },
            Duration::seconds(5),
        )?;
        assert_eq!(result.header.shard_id, shard_uid.shard_id());
        Ok(())
    };

    // Cross-shard: query shard 1 from shard 0's node and vice versa.
    run_chunk(&h.alice_node, shard_uids[1]).unwrap();
    run_chunk(&h.zoe_node, shard_uids[0]).unwrap();
    // Local.
    run_chunk(&h.alice_node, shard_uids[0]).unwrap();
    run_chunk(&h.zoe_node, shard_uids[1]).unwrap();
}

/// chunk queries by BlockId::Hash + ShardId should be forwarded across shards.
#[test]
fn test_rpc_chunk_block_hash_shard_id_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let shard_layout = ShardLayout::multi_shard(2, 1);
    let shard_uids: Vec<ShardUId> = shard_layout.shard_uids().collect();
    let validator = h.validator.clone();
    let head = h.env.node_for_account(&validator).head();
    let block_hash = head.last_block_hash;

    let mut run_chunk = |node_id: &AccountId, shard_uid: ShardUId| -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.chunk(ChunkId::BlockShardId(BlockId::Hash(block_hash), shard_uid.shard_id()))
            },
            Duration::seconds(5),
        )?;
        assert_eq!(result.header.shard_id, shard_uid.shard_id());
        Ok(())
    };

    // Cross-shard: query shard 1 from shard 0's node and vice versa.
    run_chunk(&h.alice_node, shard_uids[1]).unwrap();
    run_chunk(&h.zoe_node, shard_uids[0]).unwrap();
    // Local.
    run_chunk(&h.alice_node, shard_uids[0]).unwrap();
    run_chunk(&h.zoe_node, shard_uids[1]).unwrap();
}

/// chunk queries by ChunkHash should be forwarded across shards.
#[test]
fn test_rpc_chunk_hash_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // Get chunk hashes from both shards in the head block.
    let validator = h.validator.clone();
    let head_block = h.env.node_for_account(&validator).head_block();
    let chunk_hash_shard0 = head_block.chunks()[0].chunk_hash().0;
    let chunk_hash_shard1 = head_block.chunks()[1].chunk_hash().0;

    let mut run_chunk = |node_id: &AccountId, chunk_id: CryptoHash| -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| client.chunk(ChunkId::Hash(chunk_id)),
            Duration::seconds(5),
        )?;
        assert_eq!(result.header.chunk_hash, chunk_id);
        Ok(())
    };

    // Both nodes should be able to serve ChunkHash queries for both shards
    // (resolved via partial chunk store).
    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();
    run_chunk(&alice_node, chunk_hash_shard0).unwrap();
    run_chunk(&alice_node, chunk_hash_shard1).unwrap();
    run_chunk(&zoe_node, chunk_hash_shard0).unwrap();
    run_chunk(&zoe_node, chunk_hash_shard1).unwrap();
}

/// Cross-shard EXPERIMENTAL_view_code for an account with no contract should return a proper error.
#[test]
fn test_rpc_experimental_view_code_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // zoe has no contract deployed.
    let err = h
        .env
        .runner_for_account(&h.alice_node)
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_code(RpcViewCodeRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    account_id: h.zoe.clone(),
                })
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "NO_CONTRACT_CODE");
}

/// Cross-shard EXPERIMENTAL_call_function on a nonexistent method should return a proper error.
#[test]
fn test_rpc_experimental_call_function_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    let err = h
        .env
        .runner_for_account(&h.zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_call_function(RpcCallFunctionRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    account_id: h.alice.clone(),
                    method_name: "nonexistent_method".to_string(),
                    args: FunctionArgs::from(vec![]),
                    state_init: None,
                })
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "CONTRACT_EXECUTION_ERROR");
}

/// Cross-shard EXPERIMENTAL_view_access_key for a nonexistent key should return a proper error.
#[test]
fn test_rpc_experimental_view_access_key_error_format() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let bogus_key: near_crypto::PublicKey =
        "ed25519:6E8sCci9badyRkXb3JoRpBj5p8C6Tw41ELDZoiihKEtp".parse().unwrap();

    let err = h
        .env
        .runner_for_account(&h.zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_access_key(RpcViewAccessKeyRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                    account_id: h.alice.clone(),
                    public_key: bogus_key.clone().into(),
                })
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_ACCESS_KEY");
}

/// The per-key view requests take an ML-DSA-65 key by its full public key or by its handle on
/// every entry point, and report a missing one in the form it was asked for.
#[test]
fn test_rpc_key_views_by_handle() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let num_nonces = 2;
    let public_key = SecretKey::from_seed(KeyType::MLDSA65, "pq").public_key();
    let missing_key = SecretKey::from_seed(KeyType::MLDSA65, "missing").public_key();
    let both_forms = |key: &PublicKey| [key.to_string(), PublicKeyHandle::from(key).to_string()];

    let tx = h.env.node_for_account(&h.alice_node).tx_from_actions(
        &h.alice,
        &h.alice,
        vec![Action::AddKey(Box::new(AddKeyAction {
            public_key: public_key.clone(),
            access_key: AccessKey::gas_key_full_access(num_nonces),
        }))],
    );
    let outcome =
        h.env.runner_for_account(&h.alice_node).execute_tx(tx, Duration::seconds(5)).unwrap();
    assert!(matches!(outcome.status, FinalExecutionStatus::SuccessValue(_)), "{outcome:?}");
    let added_in = outcome.receipts_outcome[0].block_hash;
    h.env.runner_for_account(&h.alice_node).run_for_number_of_blocks(2);

    let alice = h.alice.clone();
    let view = |request_type: &str, key: &str| {
        let params = json!({ "finality": "optimistic", "account_id": alice, "public_key": key });
        let mut query_params = params.clone();
        query_params["request_type"] = request_type.into();
        [(format!("EXPERIMENTAL_{request_type}"), params), ("query".to_string(), query_params)]
    };
    let view_by_path =
        |key: &str| ("query".to_string(), json!([format!("access_key/{alice}/{key}"), ""]));
    let key_changes = |key: &str| {
        let keys = json!([{ "account_id": alice, "public_key": key }]);
        let changes_type = "single_access_key_changes";
        let params = json!({ "block_id": added_in, "changes_type": changes_type, "keys": keys });
        ("changes".to_string(), params)
    };
    let mut call = |node_id: &AccountId, (method, params): (String, Value)| {
        let request = Message::request(method, params);
        let response = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| client.transport.send_jsonrpc_request(request, false),
            Duration::seconds(5),
        );
        match response {
            Ok(Message::Response(response)) => response.result,
            other => panic!("expected a response, got: {other:?}"),
        }
    };

    // zoe's node forwards the request, alice's node answers it itself.
    for node_id in [&h.zoe_node, &h.alice_node] {
        for key in both_forms(&public_key) {
            let [experimental, query] = view("view_access_key", &key);
            for request in [experimental, query, view_by_path(&key)] {
                let access_key = call(node_id, request).unwrap();
                assert_eq!(access_key["permission"]["GasKeyFullAccess"]["num_nonces"], num_nonces);
            }
            for request in view("view_gas_key_nonces", &key) {
                let nonces = call(node_id, request).unwrap();
                assert_eq!(nonces["nonces"].as_array().unwrap().len(), usize::from(num_nonces));
            }
        }
        let [by_key, by_handle] =
            both_forms(&public_key).map(|key| call(node_id, key_changes(&key)).unwrap());
        assert!(!by_key["changes"].as_array().unwrap().is_empty());
        assert_eq!(by_key, by_handle);
        for key in both_forms(&missing_key) {
            let [experimental, query] = view("view_access_key", &key);
            let err = call(node_id, experimental).unwrap_err();
            assert_rpc_error(&err, "UNKNOWN_ACCESS_KEY");
            assert_eq!(rpc_error_info(&err)["public_key"], key);
            // `query` reports it in its backward-compatible shape.
            for request in [query, view_by_path(&key)] {
                let message = format!("access key {key} does not exist while viewing");
                assert_eq!(call(node_id, request).unwrap()["error"], message);
            }
            for request in view("view_gas_key_nonces", &key) {
                let err = call(node_id, request).unwrap_err();
                assert_rpc_error(&err, "UNKNOWN_GAS_KEY");
                assert_eq!(rpc_error_info(&err)["public_key"], key);
            }
            assert_eq!(call(node_id, key_changes(&key)).unwrap()["changes"], json!([]));
        }
    }
}

/// Queries with Finality::Final should be forwarded cross-shard just like
/// Finality::None, and the response should reference the final block (not head).
#[test]
fn test_rpc_view_account_finality_final() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    let (final_height, _head_height) = h.ensure_finality_lag();

    let mut run_view_account = |node_id: &AccountId,
                                account: &AccountId,
                                expected_balance: Balance|
     -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_account(RpcViewAccountRequest {
                    block_reference: BlockReference::Finality(Finality::Final),
                    account_id: account.clone(),
                })
            },
            Duration::seconds(5),
        )?;
        assert_eq!(result.account.amount, expected_balance, "node: {node_id}, account: {account}");
        assert!(
            result.block_height <= final_height,
            "expected block_height <= final_height ({final_height}), got {}",
            result.block_height,
        );
        Ok(())
    };

    // Cross-shard forwarding with Finality::Final.
    run_view_account(&h.zoe_node, &h.alice, Balance::from_near(100)).unwrap();
    run_view_account(&h.alice_node, &h.zoe, Balance::from_near(200)).unwrap();
    // Local.
    run_view_account(&h.alice_node, &h.alice, Balance::from_near(100)).unwrap();
    run_view_account(&h.zoe_node, &h.zoe, Balance::from_near(200)).unwrap();
}

/// Queries with Finality::DoomSlug should route correctly and reference a
/// near-final block.
#[test]
fn test_rpc_view_account_finality_doomslug() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    let (final_height, head_height) = h.ensure_finality_lag();

    let mut run_view_account = |node_id: &AccountId,
                                account: &AccountId,
                                expected_balance: Balance|
     -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_view_account(RpcViewAccountRequest {
                    block_reference: BlockReference::Finality(Finality::DoomSlug),
                    account_id: account.clone(),
                })
            },
            Duration::seconds(5),
        )?;
        assert_eq!(result.account.amount, expected_balance, "node: {node_id}, account: {account}");
        // DoomSlug finality should reference a block at or between final and head.
        assert!(
            result.block_height >= final_height && result.block_height <= head_height,
            "expected final_height ({final_height}) <= block_height <= head_height ({head_height}), got {}",
            result.block_height,
        );
        Ok(())
    };

    // Cross-shard forwarding with Finality::DoomSlug.
    run_view_account(&h.zoe_node, &h.alice, Balance::from_near(100)).unwrap();
    run_view_account(&h.alice_node, &h.zoe, Balance::from_near(200)).unwrap();
    // Local.
    run_view_account(&h.alice_node, &h.alice, Balance::from_near(100)).unwrap();
    run_view_account(&h.zoe_node, &h.zoe, Balance::from_near(200)).unwrap();
}

/// Contract calls with Finality::Final should be forwarded cross-shard.
/// Note: this test verifies routing, not that the result comes from the final
/// block's state specifically.
#[test]
fn test_rpc_call_function_finality_final() {
    init_test_logger();
    let mut h = TwoShardHarness::new();
    h.deploy_contract_to_alice();

    // Advance a few blocks so the contract deploy is included in the final block.
    let validator = h.validator.clone();
    h.env.runner_for_account(&validator).run_for_number_of_blocks(3);

    let mut run_call_function =
        |node_id: &AccountId, account: &AccountId| -> Result<(), RpcError> {
            let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: BlockReference::Finality(Finality::Final),
                    request: QueryRequest::CallFunction {
                        account_id: account.clone(),
                        method_name: "log_something".to_string(),
                        args: FunctionArgs::from(vec![]),
                        state_init: None,
                    },
                },
                Duration::seconds(5),
            )?;
            match result.kind {
                QueryResponseKind::CallResult(_) => {}
                other => panic!("expected CallResult, got: {other:?}"),
            }
            Ok(())
        };

    // Cross-shard with Finality::Final.
    run_call_function(&h.zoe_node, &h.alice).unwrap();
    // Local.
    run_call_function(&h.alice_node, &h.alice).unwrap();
}

/// Queries with an explicit BlockId::Height should succeed cross-shard,
/// exercising the BlockHint::Height code path in nodes_for_query.
#[test]
fn test_rpc_query_view_account_by_block_height() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let validator = h.validator.clone();
    let head_height = h.env.node_for_account(&validator).head().height;
    // Under SPICE execution trails the head; each RPC node must have executed the queried block.
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        h.env.runner_for_account(&node).run_until_executed_height(head_height);
    }

    let mut run_query = |node_id: &AccountId,
                         account: &AccountId,
                         expected_balance: Balance|
     -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
            RpcQueryRequest {
                block_reference: BlockReference::BlockId(BlockId::Height(head_height)),
                request: QueryRequest::ViewAccount { account_id: account.clone() },
            },
            Duration::seconds(5),
        )?;
        assert_eq!(
            result.block_height, head_height,
            "result should come from the requested height"
        );
        match result.kind {
            QueryResponseKind::ViewAccount(view) => {
                assert_eq!(view.amount, expected_balance, "node: {node_id}, account: {account}");
            }
            other => panic!("expected ViewAccount, got: {other:?}"),
        }
        Ok(())
    };

    // Cross-shard forwarding with explicit block height.
    run_query(&h.zoe_node, &h.alice, Balance::from_near(100)).unwrap();
    run_query(&h.alice_node, &h.zoe, Balance::from_near(200)).unwrap();
    // Local.
    run_query(&h.alice_node, &h.alice, Balance::from_near(100)).unwrap();
    run_query(&h.zoe_node, &h.zoe, Balance::from_near(200)).unwrap();
}

/// Queries with an explicit BlockId::Hash should succeed cross-shard,
/// exercising the BlockHint::Hash code path in nodes_for_query.
#[test]
fn test_rpc_query_view_account_by_block_hash() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let validator = h.validator.clone();
    let head = h.env.node_for_account(&validator).head();
    // Under SPICE execution trails the head; each RPC node must have executed the queried block.
    for node in [h.alice_node.clone(), h.zoe_node.clone()] {
        h.env.runner_for_account(&node).run_until_executed_height(head.height);
    }
    let head_hash = head.last_block_hash;

    let mut run_query = |node_id: &AccountId,
                         account: &AccountId,
                         expected_balance: Balance|
     -> Result<(), RpcError> {
        let result = h.env.runner_for_account(node_id).run_jsonrpc_query(
            RpcQueryRequest {
                block_reference: BlockReference::BlockId(BlockId::Hash(head_hash)),
                request: QueryRequest::ViewAccount { account_id: account.clone() },
            },
            Duration::seconds(5),
        )?;
        assert_eq!(result.block_hash, head_hash, "result should come from the requested hash");
        match result.kind {
            QueryResponseKind::ViewAccount(view) => {
                assert_eq!(view.amount, expected_balance, "node: {node_id}, account: {account}");
            }
            other => panic!("expected ViewAccount, got: {other:?}"),
        }
        Ok(())
    };

    // Cross-shard forwarding with explicit block hash.
    run_query(&h.zoe_node, &h.alice, Balance::from_near(100)).unwrap();
    run_query(&h.alice_node, &h.zoe, Balance::from_near(200)).unwrap();
    // Local.
    run_query(&h.alice_node, &h.alice, Balance::from_near(100)).unwrap();
    run_query(&h.zoe_node, &h.zoe, Balance::from_near(200)).unwrap();
}

/// Queries referencing nonexistent blocks should fall back to trying all nodes
/// and return UnknownBlock, not UnavailableShard or a panic.
#[test]
fn test_rpc_query_unknown_block_fallback() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let alice = h.alice.clone();
    let alice_node = h.alice_node.clone();

    // Unknown block hash — exercises the fallback.
    let err = h
        .env
        .runner_for_account(&alice_node)
        .run_jsonrpc_query(
            RpcQueryRequest {
                block_reference: BlockReference::BlockId(BlockId::Hash(CryptoHash::hash_bytes(
                    b"bogus",
                ))),
                request: QueryRequest::ViewAccount { account_id: alice.clone() },
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_BLOCK");

    // Unknown block height — exercises the fallback.
    let err = h
        .env
        .runner_for_account(&alice_node)
        .run_jsonrpc_query(
            RpcQueryRequest {
                block_reference: BlockReference::BlockId(BlockId::Height(999_999_999)),
                request: QueryRequest::ViewAccount { account_id: alice },
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_BLOCK");
}

/// `light_client_proof` should be forwarded to the RPC node that tracks the shard
/// derived from the account in `TransactionOrReceiptId` under the epoch of
/// `light_client_head`, for both transaction and receipt variants.
#[test]
fn test_rpc_light_client_proof_forwarding() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // Submit a cross-shard transfer so we have both a transaction outcome (alice's shard)
    // and a receipt outcome (zoe's shard).
    let alice = h.alice.clone();
    let zoe = h.zoe.clone();
    let validator = h.validator.clone();
    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();

    let tx = h.env.node_for_account(&validator).tx_send_money(&alice, &zoe, Balance::from_near(1));
    let tx_hash = h.env.node_for_account(&validator).submit_tx(tx);

    // Wait for tx + receipt to execute and for several further blocks so the
    // outcome's block is final and we have a final head ahead of it. Advance
    // both RPC nodes so their canonical chain includes the chosen
    // `light_client_head`.
    let target_height = h.env.node_for_account(&validator).head().height + 10;
    h.env.runner_for_account(&validator).run_until_executed_height(target_height);
    h.env.runner_for_account(&alice_node).run_until_executed_height(target_height);
    h.env.runner_for_account(&zoe_node).run_until_executed_height(target_height);

    let receipt_id = h
        .env
        .node_for_account(&validator)
        .get_execution_outcome(&tx_hash)
        .unwrap()
        .outcome_with_id
        .outcome
        .receipt_ids[0];

    // Pick the final head from an RPC node so the block is guaranteed to be
    // canonical on the node that actually answers the request.
    let light_client_head = h.env.node_for_account(&alice_node).final_head().last_block_hash;

    let run_proof_query = |h: &mut TwoShardHarness,
                           node_id: &AccountId,
                           id: TransactionOrReceiptId|
     -> Result<RpcLightClientExecutionProofResponse, RpcError> {
        h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.light_client_proof(RpcLightClientExecutionProofRequest {
                    id: id.clone(),
                    light_client_head,
                })
            },
            Duration::seconds(5),
        )
    };

    // Transaction variant — routes to alice's shard via `sender_id`.
    for node_id in [&alice_node, &zoe_node] {
        let resp = run_proof_query(
            &mut h,
            node_id,
            TransactionOrReceiptId::Transaction {
                transaction_hash: tx_hash,
                sender_id: alice.clone(),
            },
        )
        .unwrap_or_else(|e| panic!("tx proof query from {node_id} failed: {e:?}"));
        assert_eq!(resp.outcome_proof.id, tx_hash);
        assert_ne!(resp.outcome_proof.block_hash, CryptoHash::default());
        assert!(resp.block_header_lite.inner_lite.height > 0);
        // With 2 shards, the per-shard outcome root must be lifted into the
        // block-level outcome root via exactly one merkle step.
        assert!(
            !resp.outcome_root_proof.is_empty(),
            "expected non-empty outcome_root_proof from {node_id}",
        );
    }

    // Receipt variant — routes to zoe's shard via `receiver_id`.
    for node_id in [&alice_node, &zoe_node] {
        let resp = run_proof_query(
            &mut h,
            node_id,
            TransactionOrReceiptId::Receipt { receipt_id, receiver_id: zoe.clone() },
        )
        .unwrap_or_else(|e| panic!("receipt proof query from {node_id} failed: {e:?}"));
        assert_eq!(resp.outcome_proof.id, receipt_id);
        assert_ne!(resp.outcome_proof.block_hash, CryptoHash::default());
        assert!(!resp.outcome_root_proof.is_empty());
    }
}

/// `light_client_proof` should surface `UNKNOWN_TRANSACTION_OR_RECEIPT` cleanly
/// through the coordinator for bogus tx and receipt ids, exercised from both the
/// local (target-shard node resolves directly) and the forwarded (other-shard
/// node forwards via the coordinator) paths.
#[test]
fn test_rpc_light_client_proof_unknown_outcome() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let validator = h.validator.clone();
    let alice = h.alice.clone();
    let zoe = h.zoe.clone();
    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();

    // Run a few blocks so we have a final head to use as `light_client_head`.
    let target_height = h.env.node_for_account(&validator).head().height + 5;
    h.env.runner_for_account(&validator).run_until_executed_height(target_height);
    h.env.runner_for_account(&alice_node).run_until_executed_height(target_height);
    h.env.runner_for_account(&zoe_node).run_until_executed_height(target_height);

    let light_client_head = h.env.node_for_account(&alice_node).final_head().last_block_hash;

    let run_proof_query = |h: &mut TwoShardHarness,
                           node_id: &AccountId,
                           id: TransactionOrReceiptId|
     -> Result<RpcLightClientExecutionProofResponse, RpcError> {
        h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.light_client_proof(RpcLightClientExecutionProofRequest {
                    id: id.clone(),
                    light_client_head,
                })
            },
            Duration::seconds(5),
        )
    };

    // Bogus transaction hash — routes by `sender_id` to alice's shard.
    let bogus_tx = TransactionOrReceiptId::Transaction {
        transaction_hash: CryptoHash::hash_bytes(b"bogus-tx"),
        sender_id: alice,
    };
    for node_id in [&alice_node, &zoe_node] {
        let err = run_proof_query(&mut h, node_id, bogus_tx.clone())
            .expect_err("expected UNKNOWN_TRANSACTION_OR_RECEIPT");
        assert_rpc_error(&err, "UNKNOWN_TRANSACTION_OR_RECEIPT");
    }

    // Bogus receipt id — routes by `receiver_id` to zoe's shard.
    let bogus_receipt = TransactionOrReceiptId::Receipt {
        receipt_id: CryptoHash::hash_bytes(b"bogus-receipt"),
        receiver_id: zoe,
    };
    for node_id in [&alice_node, &zoe_node] {
        let err = run_proof_query(&mut h, node_id, bogus_receipt.clone())
            .expect_err("expected UNKNOWN_TRANSACTION_OR_RECEIPT");
        assert_rpc_error(&err, "UNKNOWN_TRANSACTION_OR_RECEIPT");
    }
}

/// `block_effects` should scatter-gather across shards: an RPC node tracking
/// only one shard should return changes for ALL shards by forwarding to peers.
#[test]
fn test_rpc_changes_in_block_scatter_gather() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    // Submit a transfer so that alice has account changes in a block.
    let alice = h.alice.clone();
    let zoe = h.zoe.clone();
    let validator = h.validator.clone();
    let tx = h.env.node_for_account(&validator).tx_send_money(&alice, &zoe, Balance::from_near(1));
    let tx_hash = h.env.node_for_account(&validator).submit_tx(tx);

    let target_height = h.env.node_for_account(&validator).head().height + 10;
    h.env.runner_for_account(&validator).run_until_executed_height(target_height);

    // Find the block where the transaction was executed (has alice's state changes).
    let outcome = h.env.node_for_account(&validator).execution_outcome_with_proof(tx_hash);
    let block_hash = outcome.block_hash;

    let run_block_effects = |h: &mut TwoShardHarness,
                             node_id: &AccountId|
     -> Result<RpcStateChangesInBlockByTypeResponse, RpcError> {
        h.env.runner_for_account(node_id).run_with_jsonrpc_client(
            |client| {
                client.block_effects(RpcStateChangesInBlockRequest {
                    block_reference: BlockReference::BlockId(BlockId::Hash(block_hash)),
                })
            },
            Duration::seconds(5),
        )
    };

    // Query from alice_node (tracks shard 0 only) — should get changes for both shards.
    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();

    let result = run_block_effects(&mut h, &alice_node).unwrap();
    let accounts_touched: Vec<_> = result.changes.iter().map(|c| c.account_id().clone()).collect();
    assert!(
        accounts_touched.iter().any(|a| a == &alice),
        "alice_node: missing alice's changes, got: {accounts_touched:?}",
    );

    // Same from zoe_node (tracks shard 1 only) — scatter-gather should still find alice.
    let result = run_block_effects(&mut h, &zoe_node).unwrap();
    let accounts_touched: Vec<_> = result.changes.iter().map(|c| c.account_id().clone()).collect();
    assert!(
        accounts_touched.iter().any(|a| a == &alice),
        "zoe_node: missing alice's changes, got: {accounts_touched:?}",
    );
}

/// `changes` with AccountChanges should scatter-gather: requesting changes for
/// accounts on different shards from a node that only tracks one shard should
/// return results for all requested accounts.
#[test]
fn test_rpc_changes_scatter_gather() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let alice = h.alice.clone();
    let zoe = h.zoe.clone();
    let validator = h.validator.clone();

    // Submit two independent TXs before running any blocks: alice → validator and
    // zoe → validator. Both are on different shards, so their TX executions (which
    // produce the sender-side AccountChanges) will land in chunks of the same block.
    let tx_alice =
        h.env.node_for_account(&validator).tx_send_money(&alice, &validator, Balance::from_near(1));
    let tx_zoe =
        h.env.node_for_account(&validator).tx_send_money(&zoe, &validator, Balance::from_near(1));
    let tx_alice_hash = h.env.node_for_account(&validator).submit_tx(tx_alice);
    let tx_zoe_hash = h.env.node_for_account(&validator).submit_tx(tx_zoe);

    let target_height = h.env.node_for_account(&validator).head().height + 10;
    h.env.runner_for_account(&validator).run_until_executed_height(target_height);

    let alice_outcome =
        h.env.node_for_account(&validator).get_execution_outcome(&tx_alice_hash).unwrap();
    let zoe_outcome =
        h.env.node_for_account(&validator).get_execution_outcome(&tx_zoe_hash).unwrap();

    // Both TXs are on different shards, so they execute in chunks of the same block.
    let block_hash = alice_outcome.block_hash;
    assert_eq!(
        alice_outcome.block_hash, zoe_outcome.block_hash,
        "alice and zoe TXs should execute in the same block"
    );

    let alice_node = h.alice_node.clone();
    let zoe_node = h.zoe_node.clone();

    // Helper: send a raw "changes" request and parse the response.
    let send_changes_request =
        |h: &mut TwoShardHarness, node_id: &AccountId, account_ids: Vec<AccountId>| {
            let params = serde_json::to_value(RpcStateChangesInBlockByTypeRequest {
                block_reference: BlockReference::BlockId(BlockId::Hash(block_hash)),
                state_changes_request: StateChangesRequestView::AccountChanges { account_ids },
            })
            .unwrap();
            let response = h
                .env
                .runner_for_account(node_id)
                .run_with_jsonrpc_client(
                    |client| {
                        client.transport.send_jsonrpc_request(
                            Message::request("changes".to_string(), params.clone()),
                            false,
                        )
                    },
                    Duration::seconds(5),
                )
                .unwrap();
            match response {
                Message::Response(resp) => {
                    let value = resp.result.expect("expected Ok result");
                    serde_json::from_value::<RpcStateChangesInBlockResponse>(value)
                        .expect("failed to parse changes response")
                }
                other => panic!("expected Response, got: {other:?}"),
            }
        };

    // Query alice's changes from alice_node (local shard) — baseline.
    let result = send_changes_request(&mut h, &alice_node, vec![alice.clone()]);
    let accounts_changed: Vec<_> =
        result.changes.iter().map(|c| c.value.account_id().clone()).collect();
    assert!(
        accounts_changed.contains(&alice),
        "alice_node (local): missing alice's changes, got: {accounts_changed:?}",
    );

    // Cross-shard forwarding: query alice's changes from zoe_node (doesn't track alice's shard).
    let result = send_changes_request(&mut h, &zoe_node, vec![alice.clone()]);
    let accounts_changed: Vec<_> =
        result.changes.iter().map(|c| c.value.account_id().clone()).collect();
    assert!(
        accounts_changed.contains(&alice),
        "zoe_node (cross-shard): missing alice's changes, got: {accounts_changed:?}",
    );

    // Cross-shard merge: query alice AND zoe together from zoe_node in a single request.
    // This exercises the scatter-gather split-by-shard path: the coordinator sends
    // alice's shard query to alice_node and zoe's shard query to zoe_node (local),
    // then merges both results.
    let result = send_changes_request(&mut h, &zoe_node, vec![alice.clone(), zoe.clone()]);
    let accounts_changed: Vec<_> =
        result.changes.iter().map(|c| c.value.account_id().clone()).collect();
    assert!(
        accounts_changed.contains(&alice),
        "zoe_node (cross-shard merge): missing alice's changes, got: {accounts_changed:?}",
    );
    assert!(
        accounts_changed.contains(&zoe),
        "zoe_node (cross-shard merge): missing zoe's changes, got: {accounts_changed:?}",
    );
}

/// `changes` with empty account_ids returns an empty result for the requested
/// block without error. Empty account_ids means "no accounts requested" — the
/// scatter-gather coordinator short-circuits without fanning out.
#[test]
fn test_rpc_changes_empty_account_ids_scatter_gather() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let zoe_node = h.zoe_node.clone();
    let head = h.env.node_for_account(&h.validator).head();
    // With spice, the node answers only for blocks it has executed.
    h.env.runner_for_account(&zoe_node).run_until_executed_height(head.height);

    let params = serde_json::to_value(RpcStateChangesInBlockByTypeRequest {
        block_reference: BlockReference::BlockId(BlockId::Height(head.height)),
        state_changes_request: StateChangesRequestView::AccountChanges { account_ids: vec![] },
    })
    .unwrap();
    let response = h
        .env
        .runner_for_account(&zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                client.transport.send_jsonrpc_request(
                    Message::request("changes".to_string(), params.clone()),
                    false,
                )
            },
            Duration::seconds(5),
        )
        .unwrap();
    match response {
        Message::Response(resp) => {
            let value = resp.result.expect("empty account_ids request should succeed");
            let parsed: RpcStateChangesInBlockResponse =
                serde_json::from_value(value).expect("failed to parse");
            assert_eq!(parsed.block_hash, head.last_block_hash);
            assert!(
                parsed.changes.is_empty(),
                "empty account_ids should return empty changes, got: {:?}",
                parsed.changes.len(),
            );
        }
        other => panic!("expected Response, got: {other:?}"),
    }
}

/// `changes` with SingleAccessKeyChanges variant should scatter-gather
/// correctly, routing by the access key's account_id to the right shard.
#[test]
fn test_rpc_changes_single_access_key_scatter_gather() {
    init_test_logger();
    let mut h = TwoShardHarness::new();

    let alice = h.alice.clone();
    let zoe = h.zoe.clone();
    let validator = h.validator.clone();

    // Create a transaction so alice has access key changes in a block.
    let tx = h.env.node_for_account(&validator).tx_send_money(&alice, &zoe, Balance::from_near(1));
    let tx_hash = h.env.node_for_account(&validator).submit_tx(tx);

    let target_height = h.env.node_for_account(&validator).head().height + 10;
    h.env.runner_for_account(&validator).run_until_executed_height(target_height);

    let outcome = h.env.node_for_account(&validator).execution_outcome_with_proof(tx_hash);
    let block_hash = outcome.block_hash;

    let zoe_node = h.zoe_node.clone();

    // Use SingleAccessKeyChanges with alice's key — alice is on a different shard
    // from zoe_node, so scatter-gather must forward to alice's node.
    let signer = near_crypto::InMemorySigner::from_seed(
        alice.clone(),
        near_crypto::KeyType::ED25519,
        alice.as_ref(),
    );
    let params = serde_json::to_value(RpcStateChangesInBlockByTypeRequest {
        block_reference: BlockReference::BlockId(BlockId::Hash(block_hash)),
        state_changes_request: StateChangesRequestView::SingleAccessKeyChanges {
            keys: vec![near_primitives::types::AccountWithPublicKey {
                account_id: alice,
                public_key: signer.public_key().into(),
            }],
        },
    })
    .unwrap();
    let response = h
        .env
        .runner_for_account(&zoe_node)
        .run_with_jsonrpc_client(
            |client| {
                client.transport.send_jsonrpc_request(
                    Message::request("changes".to_string(), params.clone()),
                    false,
                )
            },
            Duration::seconds(5),
        )
        .unwrap();
    match response {
        Message::Response(resp) => {
            // The request should succeed — scatter-gather forwards to alice's shard.
            let value = resp.result.expect("SingleAccessKeyChanges request should succeed");
            let parsed: RpcStateChangesInBlockResponse =
                serde_json::from_value(value).expect("failed to parse");
            assert_eq!(parsed.block_hash, block_hash, "response block_hash should match request");
        }
        other => panic!("expected Response, got: {other:?}"),
    }
}
