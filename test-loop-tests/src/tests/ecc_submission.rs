//! Submitting ECCs to an RPC node: what it refuses, and where it sends what it accepts.

use crate::setup::builder::{ArchivalKind, TestLoopBuilder};
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::setup::peer_manager_actor::HandlerResult;
use crate::utils::account::{archival_account_id, create_account_id, create_validator_ids};
use crate::utils::cloud_archival::{apply_writer_settings, get_cloud_storage};
use crate::utils::node::TestLoopNode;
use assert_matches::assert_matches;
use near_async::messaging::CanSend as _;
use near_async::time::Duration;
use near_chain_configs::test_genesis::ValidatorsSpec;
use near_chain_configs::{ClientConfig, MutableConfigValue, TrackedShardsConfig};
use near_client::BlockResponse;
use near_client::ProcessTxResponse;
use near_client::QueryError;
use near_client::test_utils::create_chunk_on_block_at_height;
use near_jsonrpc_primitives::message::Message;
use near_jsonrpc_primitives::types::call_function::RpcCallFunctionRequest;
use near_jsonrpc_primitives::types::light_client::RpcLightClientExecutionProofRequest;
use near_jsonrpc_primitives::types::query::RpcQueryRequest;
use near_jsonrpc_primitives::types::receipts::{ReceiptReference, RpcReceiptToTxRequest};
use near_jsonrpc_primitives::types::transactions::{RpcTransactionStatusRequest, TransactionInfo};
use near_network::types::{NetworkRequests, NetworkResponses};
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt;
use near_o11y::testonly::init_test_logger;
use near_parameters::{RuntimeConfig, RuntimeConfigStore};
use near_primitives::action::{GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::block::Block;
use near_primitives::errors::{ActionError, ActionErrorKind, InvalidTxError, TxExecutionError};
use near_primitives::hash::CryptoHash;
use near_primitives::num_rational::Rational32;
use near_primitives::receipt::{ActionReceiptV3, AuthorizationContext, ReceiptEnum};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::ChunkHash;
use near_primitives::transaction::{
    Action, ECC_METHOD_NAME, EccTransaction, ExecutionStatus, TransactionEnvelope, TransferAction,
    ValidatedEcc, ValidatedTransactionEnvelope,
};
use near_primitives::types::{
    AccountId, Balance, BlockHeight, BlockReference, Finality, TransactionOrReceiptId,
};
use near_primitives::universal_state_init::{
    RawStateInit, UniversalStateInit, UniversalStateInitV1,
};
use near_primitives::utils::{create_ecc_outcome_id, derive_universal_account_id};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives::views::{
    EccTransactionView, FinalExecutionOutcomeView, FinalExecutionStatus,
    GlobalContractIdentifierView, QueryRequest, QueryResponseKind, StateInitView,
    TransactionEnvelopeView, TxExecutionStatus,
};
use near_primitives_core::serialize::to_base64;
use near_store::adapter::StoreAdapter;
use near_store::archive::cloud_storage::bucket_config::BucketConfig;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

fn ecc(contract_id: &AccountId) -> EccTransaction {
    EccTransaction::new(contract_id.clone(), vec![1, 2, 3])
}

/// The first byte of the payload of the ECCs that `ecc_contract` refuses.
const REFUSED_TAG: u8 = 255;

/// The log that `ecc_contract` writes on every call, before it decides.
const ECC_CONTRACT_LOG: &str = "checked";

/// A contract whose ECC method logs `ECC_CONTRACT_LOG`, returns the payload, and refuses a call
/// whose payload starts with `REFUSED_TAG`.
pub(crate) fn ecc_contract() -> Vec<u8> {
    let log_len = ECC_CONTRACT_LOG.len();
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "input" (func $input (param i64)))
  (import "env" "register_len" (func $register_len (param i64) (result i64)))
  (import "env" "read_register" (func $read_register (param i64 i64)))
  (import "env" "value_return" (func $value_return (param i64 i64)))
  (import "env" "log_utf8" (func $log_utf8 (param i64 i64)))
  (memory (export "memory") 1)
  (data (i32.const 1024) "{ECC_CONTRACT_LOG}")
  (func (export "{ECC_METHOD_NAME}")
    (call $input (i64.const 0))
    (call $read_register (i64.const 0) (i64.const 0))
    (call $log_utf8 (i64.const {log_len}) (i64.const 1024))
    (if (i32.eq (i32.load8_u (i32.const 0)) (i32.const {REFUSED_TAG})) (then unreachable))
    (call $value_return (call $register_len (i64.const 0)) (i64.const 0))
  )
)"#
    ))
}

/// Gives the producers plenty of time to prepare a chunk, and so ECCs half of it. A producer runs
/// an ECC against the wall clock, and it drops an ECC that is late with all the time ECCs get, so
/// on a slow machine, or at the first run of a contract that compiles it, the default 100 ms could
/// lose an ECC that the test waits for.
pub(crate) fn give_eccs_time(client_config: &mut ClientConfig) {
    client_config.produce_chunk_add_transactions_time_limit = MutableConfigValue::new(
        Some(Duration::seconds(10)),
        "produce_chunk_add_transactions_time_limit",
    );
}

/// A chain with an RPC node that tracks every shard and produces no chunks, and a contract on it.
fn setup(protocol_version: u32, accounts: &[&AccountId], contract_id: &AccountId) -> TestLoopEnv {
    let mut builder = TestLoopBuilder::new()
        .enable_rpc()
        .protocol_version(protocol_version)
        .epoch_length(10)
        .track_all_shards()
        .config_modifier(|client_config, _| give_eccs_time(client_config));
    for account_id in accounts {
        builder = builder.add_user_account(account_id, Balance::from_near(1_000));
    }
    let mut env = builder.build();
    let deploy_tx = env.rpc_node().tx_deploy_contract(contract_id, ecc_contract());
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));
    env
}

#[test]
fn test_rpc_refuses_ecc_before_the_feature() {
    init_test_logger();
    // A chain cannot run above the binary's protocol version, so on a stable build this is
    // `PROTOCOL_VERSION` itself.
    let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
    let protocol_version = PROTOCOL_VERSION.min(feature_version - 1);
    let contract_id = create_account_id("contract");
    let env = setup(protocol_version, &[&contract_id], &contract_id);

    let response = env.rpc_node().process_tx(ecc(&contract_id), false);
    assert_eq!(response, ProcessTxResponse::InvalidTx(InvalidTxError::InvalidTransactionVersion));
}

#[test]
fn test_rpc_refuses_ecc_to_account_without_contract() {
    init_test_logger();
    let contract_id = create_account_id("contract");
    let alice = create_account_id("alice");
    let nobody = create_account_id("nobody");
    let env = setup(PROTOCOL_VERSION, &[&contract_id, &alice], &contract_id);

    // An account that exists but holds no contract.
    let response = env.rpc_node().process_tx(ecc(&alice), false);
    assert_eq!(
        response,
        ProcessTxResponse::InvalidTx(InvalidTxError::ContractNotFound { contract_id: alice })
    );

    // An account that does not exist: the error is the one apply gives.
    let response = env.rpc_node().process_tx(ecc(&nobody), false);
    assert_eq!(
        response,
        ProcessTxResponse::InvalidTx(InvalidTxError::ContractNotFound { contract_id: nobody })
    );
}

/// `send_tx` with `NONE` hands an ECC to the node without waiting, and a refusal comes back as
/// an error.
#[test]
fn test_jsonrpc_send_tx_with_ecc() {
    init_test_logger();
    let contract_id = create_account_id("contract");
    let alice = create_account_id("alice");
    let mut env = setup(PROTOCOL_VERSION, &[&contract_id, &alice], &contract_id);

    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(ecc(&contract_id), TxExecutionStatus::None),
            Duration::seconds(5),
        )
        .unwrap();
    assert!(response.final_execution_outcome.is_none());
    assert_eq!(response.final_execution_status, TxExecutionStatus::None);

    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(ecc(&alice), TxExecutionStatus::Final),
            Duration::seconds(5),
        )
        .unwrap_err();
    assert!(format!("{err:?}").contains("ContractNotFound"), "unexpected error: {err:?}");
}

#[test]
fn test_rpc_refuses_oversized_ecc() {
    init_test_logger();
    let contract_id = create_account_id("contract");
    let env = setup(PROTOCOL_VERSION, &[&contract_id], &contract_id);

    let oversized = EccTransaction::new(contract_id.clone(), vec![0; 2 * 1024 * 1024]);
    let response = env.rpc_node().process_tx(oversized, false);
    assert_matches!(
        response,
        ProcessTxResponse::InvalidTx(InvalidTxError::TransactionSizeExceeded { .. })
    );

    // Past the limit of an ECC, though far below the limit of any transaction.
    let config = env.rpc_node().client().runtime_adapter.get_runtime_config(PROTOCOL_VERSION);
    let limit = config.external_calls_config.max_call_size;
    let payload_len = usize::try_from(limit).unwrap();
    let oversized = EccTransaction::new(contract_id, vec![0; payload_len]);
    let response = env.rpc_node().process_tx(oversized, false);
    assert_matches!(
        response,
        ProcessTxResponse::InvalidTx(InvalidTxError::TransactionSizeExceeded { limit: l, .. })
            if l == limit
    );
}

/// Two shards, split at "bb", a chunk producer for each of them, and a contract in each shard
/// (deployed through a chunk producer). The RPC node does not produce chunks, and tracks the
/// shards only if `rpc_tracks_shards`.
fn setup_two_shards(contracts: &[&AccountId], rpc_tracks_shards: bool) -> TestLoopEnv {
    let mut builder = TestLoopBuilder::new()
        .enable_rpc()
        .epoch_length(10)
        .validators_spec(ValidatorsSpec::desired_roles(&["cp0", "cp1"], &[]))
        .shard_layout(ShardLayout::multi_shard_custom(vec![create_account_id("bb")], 1))
        .track_all_shards()
        .config_modifier(move |client_config, idx| {
            give_eccs_time(client_config);
            // The RPC node is the client after the two chunk producers.
            if !rpc_tracks_shards && idx == 2 {
                client_config.tracked_shards_config = TrackedShardsConfig::NoShards;
            }
        });
    for contract_id in contracts {
        builder = builder.add_user_account(contract_id, Balance::from_near(1_000));
    }
    let mut env = builder.build();
    for contract_id in contracts {
        let deploy_tx = env.validator().tx_deploy_contract(contract_id, ecc_contract());
        env.validator_runner().run_tx(deploy_tx, Duration::seconds(10));
    }
    env
}

/// On an RPC node that does not track the contract's shard, `send_tx` waiting for an external call
/// times out on the first block instead of after the whole wait.
#[test]
fn test_send_tx_times_out_early_for_ecc_on_rpc_without_the_shard() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_id = create_account_id("contract");
    let mut env = setup_two_shards(&[&contract_id], false);
    // The test network does not route status queries, and the node never reads the answer.
    let rpc_data_idx = env.rpc_data_idx();
    env.node_datas[rpc_data_idx].register_override_handler(&mut env.test_loop.data, |request| {
        match request {
            NetworkRequests::TxStatus(..) => HandlerResult::Handled(NetworkResponses::NoResponse),
            request => HandlerResult::Unhandled(request),
        }
    });

    let call = EccTransaction::new(contract_id, vec![1]);
    let error = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(call, TxExecutionStatus::Included),
            // Shorter than the 10 second wait, which a timeout at its end would exceed.
            Duration::seconds(3),
        )
        .unwrap_err();
    let error = format!("{error:?}");
    assert!(error.contains("TIMEOUT_ERROR") && error.contains("DOES_NOT_TRACK_SHARD"), "{error}");
}

/// An ECC goes to the chunk producers of the contract's shard, whichever shard that is.
#[test]
fn test_rpc_forwards_ecc_to_producers_of_the_contracts_shard() {
    init_test_logger();
    let contracts = [create_account_id("a-contract"), create_account_id("contract")];
    let mut env = setup_two_shards(&[&contracts[0], &contracts[1]], true);

    let forwarded: Rc<RefCell<Vec<(AccountId, CryptoHash)>>> = Rc::default();
    let forwarded_clone = forwarded.clone();
    let rpc_data_idx = env.rpc_data_idx();
    env.node_datas[rpc_data_idx].register_override_handler(&mut env.test_loop.data, move |nr| {
        if let NetworkRequests::ForwardTx(target, tx) = &nr {
            forwarded_clone.borrow_mut().push((target.clone(), tx.get_hash()));
        }
        HandlerResult::Unhandled(nr)
    });

    let client = env.rpc_node().client();
    let head = env.rpc_node().head();
    let shard_layout = client.epoch_manager.get_shard_layout(&head.epoch_id).unwrap();
    let producers_of = |contract_id: &AccountId| {
        let shard_id = shard_layout.account_id_to_shard_id(contract_id);
        client.epoch_manager.get_epoch_chunk_producers_for_shard(&head.epoch_id, shard_id).unwrap()
    };
    let producers = contracts.each_ref().map(producers_of);
    // Otherwise a wrong shard would go unnoticed.
    assert!(
        producers[0].iter().all(|p| !producers[1].contains(p)),
        "the shards share producers: {producers:?}"
    );

    for (contract_id, producers) in contracts.iter().zip(&producers) {
        forwarded.borrow_mut().clear();
        let ecc = EccTransaction::new(contract_id.clone(), vec![1, 2, 3]);
        let response = env.rpc_node().process_tx(ecc.clone(), false);
        assert_eq!(response, ProcessTxResponse::RequestRouted);
        env.rpc_runner().run_for_number_of_blocks(1);

        let forwarded = forwarded.borrow();
        assert!(!forwarded.is_empty(), "the ECC to {contract_id} was not forwarded");
        for (target, hash) in forwarded.iter() {
            assert!(producers.contains(target), "{contract_id}: sent to {target}");
            assert_eq!(*hash, ecc.get_hash());
        }
    }
}

/// A node that does not track the contract's shard cannot tell whether the account holds a
/// contract, so it forwards the ECC as it would a signed transaction.
#[test]
fn test_rpc_without_the_shard_forwards_ecc_unchecked() {
    init_test_logger();
    let contract_id = create_account_id("contract");
    let nobody = create_account_id("nobody");
    let env = setup_two_shards(&[&contract_id], false);

    let client = env.rpc_node().client();
    let head = env.rpc_node().head();
    let shard_layout = client.epoch_manager.get_shard_layout(&head.epoch_id).unwrap();
    let shard_id = shard_layout.account_id_to_shard_id(&nobody);
    assert!(
        !client.shard_tracker.cares_about_shard_this_or_next_epoch(&head.last_block_hash, shard_id),
        "the RPC node tracks the shard"
    );

    let response = env.rpc_node().process_tx(EccTransaction::new(nobody, vec![]), false);
    assert_eq!(response, ProcessTxResponse::RequestRouted);
}

/// The chunks, from `from_height` on, that hold the ECC with the given hash. A chunk that a block
/// has again because its shard missed a chunk counts once.
fn chunks_with_ecc(
    node: &TestLoopNode,
    ecc_hash: CryptoHash,
    from_height: u64,
) -> HashSet<ChunkHash> {
    let chain = &node.client().chain;
    (from_height..=node.head().height)
        .filter_map(|height| chain.get_block_by_height(height).ok())
        .flat_map(|block| node.block_chunks(&block))
        .filter(|chunk| chunk.to_transactions().iter().any(|tx| tx.get_hash() == ecc_hash))
        .map(|chunk| chunk.chunk_hash().clone())
        .collect()
}

/// The id of the outcome of the ECC with the given hash, in the first chunk from `from_height` on
/// that holds it. Apply derives it from the hash and the height of that chunk.
fn ecc_outcome_id(node: &TestLoopNode, ecc_hash: CryptoHash, from_height: u64) -> CryptoHash {
    let chain = &node.client().chain;
    let height = (from_height..=node.head().height)
        .filter_map(|height| chain.get_block_by_height(height).ok())
        .flat_map(|block| node.block_chunks(&block))
        .find(|chunk| chunk.to_transactions().iter().any(|tx| tx.get_hash() == ecc_hash))
        .expect("the ECC should be in a chunk")
        .height_included();
    create_ecc_outcome_id(&ecc_hash, height)
}

/// RPC finds an external call by its unique id: `send_tx` waits for the copy that lands and returns
/// it, and `tx`, `light_client_proof` and `EXPERIMENTAL_receipt_to_tx` take that id.
#[test]
fn test_jsonrpc_finds_ecc_by_unique_id() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    const RPC_TIMEOUT: Duration = Duration::seconds(30);
    // Enough blocks for the outcome's block to be final under the light client head.
    const BLOCKS_TO_FINALITY: usize = 4;
    let echo_id = create_account_id("echo");
    let sender_id = create_account_id("sender");
    let receiver_id = create_account_id("receiver");
    let mut env = setup(PROTOCOL_VERSION, &[&echo_id, &sender_id, &receiver_id], &echo_id);
    let deploy_tx = env.rpc_node().tx_deploy_contract(&echo_id, ecc_contract());
    env.rpc_runner().run_tx(deploy_tx, RPC_TIMEOUT);
    let deploy_tx =
        env.rpc_node().tx_deploy_contract(&sender_id, ecc_transfer_contract(&receiver_id));
    env.rpc_runner().run_tx(deploy_tx, RPC_TIMEOUT);

    // `INCLUDED` answers with the copy that landed, under the unique id of its block's height.
    let included = EccTransaction::new(echo_id.clone(), vec![1]);
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(included.clone(), TxExecutionStatus::Included),
            RPC_TIMEOUT,
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    let TransactionEnvelopeView::Unsigned(view) = &outcome.transaction else {
        panic!("expected an external call, got {:?}", outcome.transaction);
    };
    assert_eq!(view.contract_id, echo_id);
    let block_hash = outcome.transaction_outcome.block_hash;
    let height = env.rpc_node().client().chain.get_block_header(&block_hash).unwrap().height();
    let transaction_id = create_ecc_outcome_id(&included.get_hash(), height);
    assert_eq!(view.transaction_id, transaction_id);
    assert_eq!(outcome.transaction_outcome.id, transaction_id);

    // `FINAL` also answers with the return value.
    let payload = vec![2, 3];
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                let call = EccTransaction::new(echo_id.clone(), payload.clone());
                client.send_tx(call, TxExecutionStatus::Final)
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    assert_eq!(outcome.status, FinalExecutionStatus::SuccessValue(vec![2, 3]));

    // `tx` and `light_client_proof` take the unique id, with the contract as sender.
    let tx_status = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId {
                        tx_hash: transaction_id,
                        sender_account_id: echo_id.clone(),
                    },
                    wait_until: TxExecutionStatus::Final,
                })
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    let found = tx_status.final_execution_outcome.unwrap().into_outcome();
    assert_eq!(found.transaction_outcome.id, transaction_id);
    assert_matches!(&found.transaction, TransactionEnvelopeView::Unsigned(found_view) if found_view == view);
    env.rpc_runner().run_for_number_of_blocks(BLOCKS_TO_FINALITY);
    // The proof is checked against a final block.
    let head_header = env.rpc_node().client().chain.head_header().unwrap();
    let light_client_head = *head_header.last_final_block();
    let proof = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.light_client_proof(RpcLightClientExecutionProofRequest {
                    id: TransactionOrReceiptId::Transaction {
                        transaction_hash: transaction_id,
                        sender_id: echo_id.clone(),
                    },
                    light_client_head,
                })
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert_eq!(proof.outcome_proof.id, transaction_id);
    // The proof names the block whose outcome root confirms the outcome, a later one.
    assert!(proof.block_header_lite.inner_lite.height > height);

    // `broadcast_tx_async` has no id to return, and `broadcast_tx_commit` returns the outcome.
    let async_call = to_base64(
        &borsh::to_vec(&TransactionEnvelope::from(EccTransaction::new(echo_id.clone(), vec![4])))
            .unwrap(),
    );
    let hash = env
        .rpc_runner()
        .run_with_jsonrpc_client(|client| client.broadcast_tx_async(async_call), RPC_TIMEOUT)
        .unwrap();
    assert_eq!(hash, None);
    let commit_call = to_base64(
        &borsh::to_vec(&TransactionEnvelope::from(EccTransaction::new(echo_id, vec![5]))).unwrap(),
    );
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(|client| client.broadcast_tx_commit(commit_call), RPC_TIMEOUT)
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    assert_eq!(outcome.status, FinalExecutionStatus::SuccessValue(vec![5]));

    // `EXPERIMENTAL_receipt_to_tx` maps a call's receipt to the call's unique id and contract.
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(ecc(&sender_id), TxExecutionStatus::Final),
            RPC_TIMEOUT,
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    let [receipt_id] = outcome.transaction_outcome.outcome.receipt_ids.as_slice() else {
        panic!("expected one receipt, got {:?}", outcome.transaction_outcome);
    };
    let receipt_id = *receipt_id;
    let origin = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_receipt_to_tx(RpcReceiptToTxRequest {
                    receipt_reference: ReceiptReference { receipt_id },
                    block_height: None,
                    shard_id: None,
                    window: None,
                })
            },
            RPC_TIMEOUT,
        )
        .unwrap();
    assert_eq!(origin.transaction_hash, outcome.transaction_outcome.id);
    assert_eq!(origin.sender_account_id, sender_id);
}

/// An ECC sent to an RPC node that produces no chunks lands in a chunk of its contract's shard,
/// once, and runs there: the contract accepts it, and the outcome holds what its method returned.
#[test]
fn test_ecc_lands_in_a_chunk() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_id = create_account_id("contract");
    let mut env = setup(PROTOCOL_VERSION, &[&contract_id], &contract_id);

    let payload = vec![1, 2, 3];
    let ecc = EccTransaction::new(contract_id, payload.clone());
    let ecc_hash = ecc.get_hash();
    assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);

    let included_at = env.rpc_runner().run_until_included(&[ecc_hash]);
    let outcome_id = create_ecc_outcome_id(&ecc_hash, included_at);
    let outcome = env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
    let outcome = outcome.outcome_with_id.outcome;
    assert_eq!(outcome.status, ExecutionStatus::SuccessValue(payload));

    // Nothing packs it again once a block has it.
    env.rpc_runner().run_for_number_of_blocks(5);
    assert_eq!(chunks_with_ecc(&env.rpc_node(), ecc_hash, included_at).len(), 1);
}

/// A contract gets one ECC per chunk, so the ECCs to it that wait go into the following chunks,
/// in the order they came.
#[test]
fn test_eccs_to_one_contract_land_in_separate_chunks_in_order() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_id = create_account_id("contract");
    let mut env = setup(PROTOCOL_VERSION, &[&contract_id], &contract_id);

    let eccs = [1, 2, 3].map(|tag| EccTransaction::new(contract_id.clone(), vec![tag]));
    let hashes = eccs.each_ref().map(EccTransaction::get_hash);
    for ecc in eccs {
        assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);
    }

    let heights = hashes.map(|hash| env.rpc_runner().run_until_included(&[hash]));

    assert!(heights[0] < heights[1] && heights[1] < heights[2], "heights: {heights:?}");
    env.rpc_runner().run_for_number_of_blocks(5);
    for hash in hashes {
        assert_eq!(chunks_with_ecc(&env.rpc_node(), hash, heights[0]).len(), 1);
    }
}

/// The producer packs no more ECCs into a chunk than their share of its transaction bytes
/// holds: six ECCs of the largest size to different contracts go into chunks of five at most,
/// each within the share, and every one of them gets an outcome.
#[test]
fn test_chunks_hold_eccs_within_their_size_share() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_ids = ["c1", "c2", "c3", "c4", "c5", "c6"].map(create_account_id);
    let mut builder = TestLoopBuilder::new()
        .enable_rpc()
        .epoch_length(10)
        .config_modifier(|client_config, _| give_eccs_time(client_config));
    for contract_id in &contract_ids {
        builder = builder.add_user_account(contract_id, Balance::from_near(1_000));
    }
    let mut env = builder.build();
    for contract_id in &contract_ids {
        let deploy_tx = env.rpc_node().tx_deploy_contract(contract_id, ecc_contract());
        env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));
    }
    let node = env.rpc_node();
    let config = node.client().runtime_adapter.get_runtime_config(PROTOCOL_VERSION);
    let max_call_size = config.external_calls_config.max_call_size;
    let size_share = config.external_calls_config.transactions_size_share(&config.witness_config);
    assert_eq!(size_share / max_call_size, 5);
    let first_height = node.head().height;

    let eccs = contract_ids.each_ref().map(|id| {
        let overhead = EccTransaction::new(id.clone(), vec![]).get_size();
        let payload_len = usize::try_from(max_call_size - overhead).unwrap();
        EccTransaction::new(id.clone(), vec![1; payload_len])
    });
    let hashes = eccs.each_ref().map(EccTransaction::get_hash);
    for ecc in eccs {
        assert_eq!(ecc.get_size(), max_call_size);
        assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);
    }
    env.rpc_runner().run_until(
        |node| hashes.iter().all(|hash| !chunks_with_ecc(node, *hash, first_height).is_empty()),
        Duration::seconds(30),
    );
    for hash in hashes {
        let outcome_id = ecc_outcome_id(&env.rpc_node(), hash, first_height);
        env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
    }

    let node = env.rpc_node();
    let chain = &node.client().chain;
    let chunks = (first_height..=node.head().height)
        .filter_map(|height| chain.get_block_by_height(height).ok())
        .flat_map(|block| node.block_chunks(&block))
        .map(|chunk| (chunk.chunk_hash().clone(), chunk))
        .collect::<HashMap<_, _>>();
    let ecc_sizes_per_chunk = chunks
        .values()
        .map(|chunk| {
            let transactions = chunk.to_transactions();
            let eccs = transactions.iter().filter_map(|tx| tx.as_unsigned());
            eccs.map(EccTransaction::get_size).collect::<Vec<_>>()
        })
        .filter(|sizes| !sizes.is_empty())
        .collect::<Vec<_>>();
    let num_eccs = ecc_sizes_per_chunk.iter().map(Vec::len).sum::<usize>();
    assert_eq!(num_eccs, 6, "{ecc_sizes_per_chunk:?}");
    for sizes in &ecc_sizes_per_chunk {
        assert!(sizes.len() <= 5, "{ecc_sizes_per_chunk:?}");
        assert!(sizes.iter().sum::<u64>() <= size_share, "{ecc_sizes_per_chunk:?}");
    }
}

/// The producer runs each ECC before it packs it: one that the contract accepts lands with a
/// successful outcome, and one that it refuses never lands, and is not tried again.
#[test]
fn test_producer_packs_the_ecc_the_contract_accepts_and_drops_the_one_it_refuses() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_id = create_account_id("contract");
    let mut env = setup(PROTOCOL_VERSION, &[&contract_id], &contract_id);
    let first_height = env.rpc_node().head().height;

    // The refused call comes first, and the producer drops it without giving up the contract's
    // place in the chunk for the next one.
    let refused = EccTransaction::new(contract_id.clone(), vec![REFUSED_TAG]);
    let accepted = EccTransaction::new(contract_id, vec![1, 2]);
    let (refused_hash, accepted_hash) = (refused.get_hash(), accepted.get_hash());
    for ecc in [refused, accepted] {
        assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);
    }

    let included_at = env.rpc_runner().run_until_included(&[accepted_hash]);
    let outcome_id = create_ecc_outcome_id(&accepted_hash, included_at);
    let outcome = env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
    assert_eq!(outcome.outcome_with_id.outcome.status, ExecutionStatus::SuccessValue(vec![1, 2]));

    env.rpc_runner().run_for_number_of_blocks(10);
    assert!(chunks_with_ecc(&env.rpc_node(), refused_hash, first_height).is_empty());
    assert_eq!(chunks_with_ecc(&env.rpc_node(), accepted_hash, first_height).len(), 1);
}

/// The producer stops packing ECCs once they use up their share of the chunk's compute, so apply
/// refuses none of the ones it packed. With a share that one ECC uses up, three ECCs to different
/// contracts, which wait in the pool together, go into three chunks, one each, and the contracts
/// accept all of them. Had the producer packed them into one chunk, apply would have refused the
/// last two for reaching the share.
#[test]
fn test_chunks_hold_eccs_within_their_compute_share() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_ids = ["c1", "c2", "c3"].map(create_account_id);
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.external_calls_config.chunk_compute_share = Rational32::new(1, i32::MAX);
    let mut builder = TestLoopBuilder::new()
        .enable_rpc()
        .epoch_length(10)
        .runtime_config_store(RuntimeConfigStore::with_one_config(runtime_config))
        .config_modifier(|client_config, _| give_eccs_time(client_config));
    for contract_id in &contract_ids {
        builder = builder.add_user_account(contract_id, Balance::from_near(1_000));
    }
    let mut env = builder.build();
    for contract_id in &contract_ids {
        let deploy_tx = env.rpc_node().tx_deploy_contract(contract_id, ecc_contract());
        env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));
    }
    let first_height = env.rpc_node().head().height;

    let eccs = contract_ids.each_ref().map(ecc);
    let hashes = eccs.each_ref().map(EccTransaction::get_hash);
    for ecc in eccs {
        assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);
    }
    env.rpc_runner().run_until(
        |node| hashes.iter().all(|hash| !chunks_with_ecc(node, *hash, first_height).is_empty()),
        Duration::seconds(30),
    );

    for hash in hashes {
        let outcome_id = ecc_outcome_id(&env.rpc_node(), hash, first_height);
        let outcome =
            env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
        let status = outcome.outcome_with_id.outcome.status;
        assert_eq!(status, ExecutionStatus::SuccessValue(vec![1, 2, 3]));
    }
    let chunks_of_hash = hashes.map(|hash| chunks_with_ecc(&env.rpc_node(), hash, first_height));
    let distinct_chunks = chunks_of_hash.iter().flatten().collect::<HashSet<_>>();
    assert_eq!(distinct_chunks.len(), 3, "{chunks_of_hash:?}");
}

/// What goes wrong at the start of the epoch in `check_ecc_to_staked_contract_waits_for_epoch_start`.
#[derive(Clone, Copy)]
enum EpochStartFault {
    None,
    MissingChunk,
    MissingBlock,
}

/// A call to a staked contract that reaches the producers just before an epoch starts does not go
/// into the epoch's first chunk, because apply pays the stake back to the contract before it runs
/// anything, and the producer's dry run does not. The call waits in the pool, and lands in the
/// first chunk that the producer prepares on a block of the new epoch. `fault` breaks the first
/// chunk or block of the epoch, and the call still lands.
fn check_ecc_to_staked_contract_waits_for_epoch_start(fault: EpochStartFault) {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    // Four producers, as the chain does not move on without a block of a producer that is down.
    // The first one stakes and holds the contract.
    let validator_ids = create_validator_ids(4);
    let contract_id = validator_ids[0].clone();
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .validators(4, 0)
        .epoch_length(10)
        .track_all_shards()
        .add_user_accounts(&validator_ids, Balance::from_near(1_000))
        .config_modifier(|client_config, _| give_eccs_time(client_config))
        .build();
    let deploy_tx = env.rpc_node().tx_deploy_contract(&contract_id, ecc_contract());
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));
    env.rpc_runner().run_until_new_epoch();

    // The first block of the next epoch, when the chain skips no height.
    let node = env.rpc_node();
    let client = node.client();
    let epoch_start = client.epoch_manager.get_epoch_start_height(&node.head().last_block_hash);
    let next_epoch_start = epoch_start.unwrap() + client.config.epoch_length;
    let shard_id = ShardLayout::single_shard().shard_ids().next().unwrap();
    env = match fault {
        EpochStartFault::None => env,
        // The chunk that is the first of an epoch for its shard, in every epoch.
        EpochStartFault::MissingChunk => env
            .drop(DropCondition::ChunksProducedByHeight(HashMap::from([(shard_id, vec![false])]))),
        EpochStartFault::MissingBlock => {
            env.drop(DropCondition::BlocksByHeight(HashSet::from([next_epoch_start])))
        }
    };

    // The chunk for the last height of the epoch is prepared once the chain reaches the height
    // before it, so the call is the first the producers can pack into the first chunk of the
    // epoch, which they prepare on the last block of the old one.
    env.rpc_runner().run_until_head_height(next_epoch_start - 2);
    let sent_at = env.rpc_node().head().height;
    let call = ecc(&contract_id);
    let call_hash = call.get_hash();
    assert_eq!(env.rpc_node().process_tx(call, false), ProcessTxResponse::RequestRouted);
    env.rpc_runner().run_until_included(&[call_hash]);
    let outcome_id = ecc_outcome_id(&env.rpc_node(), call_hash, sent_at);
    let outcome = env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
    assert_eq!(
        outcome.outcome_with_id.outcome.status,
        ExecutionStatus::SuccessValue(vec![1, 2, 3])
    );

    let node = env.rpc_node();
    let client = node.client();
    let epoch_start = client.epoch_manager.get_epoch_start_height(&node.head().last_block_hash);
    let epoch_start = epoch_start.unwrap();
    let first_block = client.chain.get_block_by_height(epoch_start).unwrap();
    let missing_block = matches!(fault, EpochStartFault::MissingBlock);
    assert_eq!(epoch_start, next_epoch_start + u64::from(missing_block));
    let missing_chunk = matches!(fault, EpochStartFault::MissingChunk);
    assert_eq!(first_block.header().chunk_mask(), [!missing_chunk]);

    let chunks = chunks_with_ecc(&node, call_hash, sent_at);
    assert_eq!(chunks.len(), 1, "{chunks:?}");
    let chunk = client.chain.get_chunk(chunks.iter().next().unwrap()).unwrap();
    assert!(
        chunk.height_created() > epoch_start,
        "the call is in the chunk of height {}, and the epoch starts at {epoch_start}",
        chunk.height_created(),
    );
}

#[test]
fn test_ecc_to_staked_contract_waits_for_epoch_start() {
    check_ecc_to_staked_contract_waits_for_epoch_start(EpochStartFault::None);
}

#[test]
fn test_ecc_to_staked_contract_waits_for_epoch_start_with_missing_chunk() {
    check_ecc_to_staked_contract_waits_for_epoch_start(EpochStartFault::MissingChunk);
}

#[test]
fn test_ecc_to_staked_contract_waits_for_epoch_start_with_missing_block() {
    check_ecc_to_staked_contract_waits_for_epoch_start(EpochStartFault::MissingBlock);
}

/// What the contract from `ecc_transfer_contract` sends to its receiver on every ECC.
const ECC_TRANSFER_AMOUNT: Balance = Balance::from_near(1);

/// A contract whose ECC method transfers `ECC_TRANSFER_AMOUNT` to `receiver_id`.
fn ecc_transfer_contract(receiver_id: &AccountId) -> Vec<u8> {
    const RECEIVER_OFFSET: usize = 0;
    const AMOUNT_OFFSET: usize = 256;
    let receiver = receiver_id.as_str();
    let receiver_len = receiver.len();
    // WAT data strings take raw bytes as `\xx` escapes; the amount is a little-endian u128.
    let amount_bytes = ECC_TRANSFER_AMOUNT.as_yoctonear().to_le_bytes();
    let amount: String = amount_bytes.iter().map(|byte| format!("\\{byte:02x}")).collect();
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "promise_batch_create" (func $promise_batch_create (param i64 i64) (result i64)))
  (import "env" "promise_batch_action_transfer"
    (func $promise_batch_action_transfer (param i64 i64)))
  (memory (export "memory") 1)
  (data (i32.const {RECEIVER_OFFSET}) "{receiver}")
  (data (i32.const {AMOUNT_OFFSET}) "{amount}")
  (func (export "{ECC_METHOD_NAME}")
    (call $promise_batch_action_transfer
      (call $promise_batch_create (i64.const {receiver_len}) (i64.const {RECEIVER_OFFSET}))
      (i64.const {AMOUNT_OFFSET})))
)"#
    ))
}

/// An accepted ECC's promise becomes a receipt that runs on another shard: the receiver gets the
/// transfer, paid from the contract's balance.
#[test]
fn test_ecc_promise_transfers_to_another_shard() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    // Enough blocks for the receipts of a transaction, refunds included, to finish.
    const BLOCKS_TO_SETTLE: usize = 3;
    const OUTCOME_TIMEOUT: Duration = Duration::seconds(10);
    let contract_id = create_account_id("a-contract");
    let receiver_id = create_account_id("receiver");
    let mut env = setup_two_shards(&[&contract_id, &receiver_id], true);
    let head = env.rpc_node().head();
    let shard_layout =
        env.rpc_node().client().epoch_manager.get_shard_layout(&head.epoch_id).unwrap();
    assert_ne!(
        shard_layout.account_id_to_shard_id(&contract_id),
        shard_layout.account_id_to_shard_id(&receiver_id),
        "the contract and the receiver share a shard"
    );
    let deploy_tx =
        env.rpc_node().tx_deploy_contract(&contract_id, ecc_transfer_contract(&receiver_id));
    env.rpc_runner().run_tx(deploy_tx, OUTCOME_TIMEOUT);
    env.rpc_runner().run_for_number_of_blocks(BLOCKS_TO_SETTLE);
    let receiver_before = env.rpc_node().query_balance(&receiver_id);
    let contract_before = env.rpc_node().query_balance(&contract_id);

    let ecc = ecc(&contract_id);
    let ecc_hash = ecc.get_hash();
    assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);
    let included_at = env.rpc_runner().run_until_included(&[ecc_hash]);
    let outcome_id = create_ecc_outcome_id(&ecc_hash, included_at);
    let outcome = env.rpc_runner().run_until_outcome_available(outcome_id, OUTCOME_TIMEOUT);
    let outcome = outcome.outcome_with_id.outcome;
    let [receipt_id] = outcome.receipt_ids.as_slice() else {
        panic!("expected one receipt, got {outcome:?}");
    };
    let receipt_outcome =
        env.rpc_runner().run_until_outcome_available(*receipt_id, OUTCOME_TIMEOUT);
    let receipt_outcome = receipt_outcome.outcome_with_id.outcome;
    assert_matches!(receipt_outcome.status, ExecutionStatus::SuccessValue(_));
    // The gas the transfer did not burn at the purchase price comes back as a gas refund of the
    // external call's chain, to the contract.
    let [refund_id] = receipt_outcome.receipt_ids.as_slice() else {
        panic!("expected one refund, got {receipt_outcome:?}");
    };
    let refund_outcome = env.rpc_runner().run_until_outcome_available(*refund_id, OUTCOME_TIMEOUT);
    assert_matches!(
        refund_outcome.outcome_with_id.outcome.status,
        ExecutionStatus::SuccessValue(_)
    );
    let refund = env.rpc_node().receipt(*refund_id);
    assert!(refund.predecessor_id().is_system());
    assert_eq!(refund.receiver_id(), &contract_id);
    let ReceiptEnum::ActionV3(ActionReceiptV3 {
        signer_id,
        refund_to: None,
        authorization_context: AuthorizationContext::ExternalContractCall,
        gas_price,
        output_data_receivers,
        input_data_ids,
        actions,
        ..
    }) = refund.receipt()
    else {
        panic!("expected a gas refund of the external call's chain, got {refund:?}");
    };
    assert_eq!(signer_id, &contract_id);
    assert_eq!(*gas_price, Balance::ZERO);
    assert!(output_data_receivers.is_empty() && input_data_ids.is_empty());
    assert_matches!(
        actions.as_slice(),
        [Action::Transfer(TransferAction { deposit })] if *deposit > Balance::ZERO
    );
    env.rpc_runner().run_for_number_of_blocks(BLOCKS_TO_SETTLE);

    let receiver_after = env.rpc_node().query_balance(&receiver_id);
    assert_eq!(receiver_after, receiver_before.checked_add(ECC_TRANSFER_AMOUNT).unwrap());
    // The test chain burns gas at price 0 but buys the call's attached gas at the minimum purchase
    // price, and the transfer refunds all of it, so the contract pays exactly the transfer.
    let contract_after = env.rpc_node().query_balance(&contract_id);
    assert_eq!(contract_after, contract_before.checked_sub(ECC_TRANSFER_AMOUNT).unwrap());
}

/// The time an RPC request in the universal account tests may take.
const UNIVERSAL_RPC_TIMEOUT: Duration = Duration::seconds(30);

/// How many blocks a test waits to see that a repeat of a call that ran does not land.
const REPEAT_CHECK_BLOCKS: usize = 5;

/// Deploys `ecc_contract` as a global contract from `sponsor` and funds the universal account whose
/// state init uses it, which a transfer leaves uninitialized. Returns the account and its state
/// init.
fn fund_universal_wallet(env: &mut TestLoopEnv, sponsor: &AccountId) -> (AccountId, RawStateInit) {
    let code = ecc_contract();
    let code_hash = CryptoHash::hash_bytes(&code);
    let deploy =
        env.rpc_node().tx_deploy_global_contract(sponsor, code, GlobalContractDeployMode::CodeHash);
    env.rpc_runner().run_tx(deploy, UNIVERSAL_RPC_TIMEOUT);
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(GlobalContractIdentifier::CodeHash(code_hash)),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    })
    .to_raw();
    let wallet = derive_universal_account_id(&state_init);
    let fund = env.rpc_node().tx_send_money(sponsor, &wallet, Balance::from_near(10));
    env.rpc_runner().run_tx(fund, UNIVERSAL_RPC_TIMEOUT);
    (wallet, state_init)
}

/// The cold store and the cloud archive keep a copy of a call that carries a state init with its
/// init, and under the unique id RPC returned for it.
#[test]
fn test_ecc_with_state_init_in_the_archives() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    // Enough blocks for the call's block to be final, copied to cold and written to the bucket.
    const BLOCKS_TO_ARCHIVE: usize = 10;
    let sponsor = create_account_id("sponsor");
    let shard_layout = ShardLayout::single_shard();
    let shard_uids: Vec<_> = shard_layout.shard_uids().collect();
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .shard_layout(shard_layout)
        .epoch_length(10)
        .add_user_account(&sponsor, Balance::from_near(1_000))
        .enable_archival_node(ArchivalKind::ColdAndCloud)
        .bucket_config(BucketConfig::with_batch_size_for_test(4))
        .config_modifier(move |config, _| {
            give_eccs_time(config);
            if config.archive {
                apply_writer_settings(config, true, &shard_uids, 1, Duration::ZERO);
            }
        })
        .build();
    let (wallet, state_init) = fund_universal_wallet(&mut env, &sponsor);
    let call = EccTransaction::new_with_state_init(wallet.clone(), vec![1], Some(state_init));
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(call.clone(), TxExecutionStatus::Final),
            UNIVERSAL_RPC_TIMEOUT,
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    let transaction_id = outcome.transaction_outcome.id;
    let block_hash = outcome.transaction_outcome.block_hash;
    let block_header = env.rpc_node().client().chain.get_block_header(&block_hash).unwrap();
    let height = block_header.height();
    let shard_layout =
        env.rpc_node().client().epoch_manager.get_shard_layout(block_header.epoch_id()).unwrap();
    let shard_id = shard_layout.account_id_to_shard_id(&wallet);
    env.rpc_runner().run_for_number_of_blocks(BLOCKS_TO_ARCHIVE);

    // Cold maps the unique id to the copy as it landed, state init included.
    let archival_idx = env.archival_data_idx();
    let cold_store_sender = env.node_datas[archival_idx].cold_store_sender.as_ref().unwrap();
    let cold_db = env.test_loop.data.get(&cold_store_sender.actor_handle()).get_cold_db();
    let cold_chain_store = cold_db.as_store().chain_store();
    let landed_hash = cold_chain_store.get_external_call_hash(&transaction_id, &block_hash);
    assert_eq!(landed_hash, Some(call.get_hash()));
    let landed = cold_chain_store.get_transaction(&call.get_hash()).unwrap();
    assert_eq!(landed.as_unsigned().unwrap().state_init(), call.state_init());
    assert!(
        cold_chain_store.get_outcome_by_id_and_block_hash(&transaction_id, &block_hash).is_some()
    );

    // The bucket holds the chunk with the copy as it landed, and its outcome under the unique id.
    let cloud_storage = get_cloud_storage(&env, &archival_account_id());
    let shard_data = cloud_storage.get_shard_data(height, shard_id).unwrap().unwrap();
    let new_chunk = shard_data.new_chunk().unwrap();
    let transactions = new_chunk.chunk().to_transactions();
    let archived = transactions.iter().find_map(|tx| tx.as_unsigned()).unwrap();
    assert_eq!(archived.get_hash(), call.get_hash());
    assert_eq!(archived.state_init(), call.state_init());
    let outcome_ids = new_chunk.transaction_result_for_block();
    assert!(outcome_ids.iter().any(|(id, _)| *id == transaction_id));
}

/// Builds a block on `parent` at `height` whose chunk holds `txs`, and hands it and its chunk to
/// every node, as a producer on another fork would. The validator signs both. The nodes put the
/// block on a fork, or switch to it if it makes a longer chain than the head.
fn add_fork_block(
    env: &mut TestLoopEnv,
    parent: &Block,
    height: BlockHeight,
    txs: Vec<ValidatedTransactionEnvelope>,
) -> Arc<Block> {
    let mut validator = env.validator_mut();
    let client = &mut validator.client_actor().client;
    let (chunk, block) = create_chunk_on_block_at_height(client, parent, height, txs);
    let validator_id = client.validator_signer.get().unwrap().validator_id().clone();
    client
        .distribute_and_persist_encoded_chunk(
            chunk.chunk,
            chunk.encoded_chunk_parts_paths,
            chunk.receipts,
            validator_id,
        )
        .unwrap();
    for node_data in &env.node_datas {
        let response = BlockResponse {
            block: block.clone(),
            peer_id: node_data.peer_id.clone(),
            // A node drops an unrequested block at a height it already has a block for.
            was_requested: true,
        };
        node_data.client_sender.send(response.span_wrap());
    }
    block
}

/// Replaces the head block at `height` with a block on its parent at the next height, which the
/// nodes take as the head: a reorg. The chunk of the new block holds `txs`. Returns the block.
///
/// The validator must still be on the head block, with no later block produced, or the assert
/// below fails. The parent must not be the last block of its epoch, which
/// `create_chunk_on_block_at_height` does not handle.
fn reorg_to_fork(
    env: &mut TestLoopEnv,
    height: BlockHeight,
    txs: Vec<ValidatedTransactionEnvelope>,
) -> Arc<Block> {
    let validator = env.validator();
    let head = validator.head();
    assert_eq!(head.height, height, "the chain has moved past the block to replace");
    let parent = validator.client().chain.get_block(&head.prev_block_hash).unwrap();
    let epoch_manager = &validator.client().epoch_manager;
    let ends_epoch = epoch_manager.is_next_block_epoch_start(parent.hash()).unwrap();
    assert!(!ends_epoch, "the fork would cross an epoch boundary");

    let fork_block = add_fork_block(env, &parent, height + 1, txs);
    let timeout = Duration::seconds(10);
    env.rpc_runner().run_until(|node| node.head().last_block_hash == *fork_block.hash(), timeout);
    assert_eq!(env.validator().head().last_block_hash, *fork_block.hash());
    fork_block
}

/// Two copies of one call land at one height on two forks: the canonical one stripped of
/// the state init by the honest producer, and the other with it. Each block keeps its own copy
/// under the same unique id, and `tx` returns the canonical copy as it ran.
#[test]
fn test_ecc_copies_with_and_without_state_init_on_two_forks() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    // Enough blocks for every node to process both blocks at the height.
    const BLOCKS_AFTER_FORK: usize = 3;
    let sponsor = create_account_id("sponsor");
    let mut env = setup(PROTOCOL_VERSION, &[&sponsor], &sponsor);
    let (wallet, state_init) = fund_universal_wallet(&mut env, &sponsor);
    let install =
        EccTransaction::new_with_state_init(wallet.clone(), vec![1], Some(state_init.clone()));
    env.rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(install, TxExecutionStatus::Final),
            UNIVERSAL_RPC_TIMEOUT,
        )
        .unwrap();

    // The wallet is initialized, so the producer strips the state init of this call.
    let call = EccTransaction::new_with_state_init(wallet, vec![2], Some(state_init));
    let stripped = call.without_state_init();
    assert_eq!(env.rpc_node().process_tx(call.clone(), false), ProcessTxResponse::RequestRouted);
    let height = env.rpc_runner().run_until_included(&[stripped.get_hash()]);

    // A block at the same height on the same parent, whose chunk carries the copy with the init.
    let canonical = env.validator().client().chain.get_block_by_height(height).unwrap();
    let parent = env.validator().client().chain.get_block(canonical.header().prev_hash()).unwrap();
    assert_eq!(parent.header().height() + 1, height, "the canonical block skips no height");
    let copy_with_init: ValidatedTransactionEnvelope =
        ValidatedEcc::new_for_test(call.clone()).into();
    let fork_block = add_fork_block(&mut env, &parent, height, vec![copy_with_init]);
    env.rpc_runner().run_for_number_of_blocks(BLOCKS_AFTER_FORK);

    let chain_store = env.rpc_node().store().chain_store();
    let blocks_at_height = chain_store.get_all_block_hashes_by_height(height);
    let blocks_at_height: HashSet<_> = blocks_at_height.values().flatten().copied().collect();
    assert_eq!(blocks_at_height, HashSet::from([*canonical.hash(), *fork_block.hash()]));
    let unique_id = create_ecc_outcome_id(stripped.hash(), height);
    let landed = chain_store.get_external_call_hash(&unique_id, canonical.hash());
    assert_eq!(landed, Some(stripped.get_hash()));
    let landed_on_fork = chain_store.get_external_call_hash(&unique_id, fork_block.hash());
    assert_eq!(landed_on_fork, Some(call.get_hash()));

    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId {
                        tx_hash: unique_id,
                        sender_account_id: call.contract_id().clone(),
                    },
                    wait_until: TxExecutionStatus::Final,
                })
            },
            UNIVERSAL_RPC_TIMEOUT,
        )
        .unwrap();
    let outcome = response.final_execution_outcome.unwrap().into_outcome();
    assert_eq!(outcome.transaction_outcome.block_hash, *canonical.hash());
    let TransactionEnvelopeView::Unsigned(view) = &outcome.transaction else {
        panic!("expected an external call, got {:?}", outcome.transaction);
    };
    assert_eq!(view.state_init, None);
}

/// A call has no nonce, so putting it back in the pool is what keeps a reorg from losing it.
/// A call that lands in a block that a reorg drops goes back to the pool when the fork that takes
/// over does not have it, and lands again.
#[test]
fn test_ecc_from_the_losing_branch_of_a_reorg_lands_again() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let contract_id = create_account_id("contract");
    let mut env = setup(PROTOCOL_VERSION, &[&contract_id], &contract_id);

    let call = ecc(&contract_id);
    let hash = call.get_hash();
    assert_eq!(env.rpc_node().process_tx(call.clone(), false), ProcessTxResponse::RequestRouted);
    let height = env.rpc_runner().run_until_included(&[hash]);

    let fork_block = reorg_to_fork(&mut env, height, vec![]);

    // The block with the call is off the chain, and the chain has no call.
    let node = env.rpc_node();
    let chain = &node.client().chain;
    assert_eq!(chain.get_block_by_height(height + 1).unwrap().hash(), fork_block.hash());
    assert!(chain.get_block_by_height(height).is_err(), "the fork skips the height");
    assert_eq!(chunks_with_ecc(&node, hash, height), HashSet::new());

    // The call lands again, once, and runs.
    let landed_at = env.rpc_runner().run_until_included(&[hash]);
    let outcome_id = create_ecc_outcome_id(&hash, landed_at);
    let outcome = env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
    let status = outcome.outcome_with_id.outcome.status;
    assert_eq!(status, ExecutionStatus::SuccessValue(call.payload().to_vec()));
    env.rpc_runner().run_for_number_of_blocks(5);
    assert_eq!(chunks_with_ecc(&env.rpc_node(), hash, height).len(), 1);
}

/// A call that lands in a block that a reorg drops does not go back to the pool when the fork that
/// takes over has it, even as another copy: one with the state init and one without are one call,
/// and run once.
#[test]
fn test_ecc_on_both_branches_of_a_reorg_does_not_land_again() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let sponsor = create_account_id("sponsor");
    let mut env = setup(PROTOCOL_VERSION, &[&sponsor], &sponsor);
    let (wallet, state_init) = fund_universal_wallet(&mut env, &sponsor);
    let install =
        EccTransaction::new_with_state_init(wallet.clone(), vec![1], Some(state_init.clone()));
    env.rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(install, TxExecutionStatus::Final),
            UNIVERSAL_RPC_TIMEOUT,
        )
        .unwrap();

    // The wallet is initialized, so the producer strips the state init of this call. The fork
    // has the copy with the init.
    let call = EccTransaction::new_with_state_init(wallet, vec![2], Some(state_init));
    let stripped = call.without_state_init();
    assert_eq!(env.rpc_node().process_tx(call.clone(), false), ProcessTxResponse::RequestRouted);
    let height = env.rpc_runner().run_until_included(&[stripped.get_hash()]);
    let lost_block = env.rpc_node().client().chain.get_block_by_height(height).unwrap();

    let copy_with_init: ValidatedTransactionEnvelope =
        ValidatedEcc::new_for_test(call.clone()).into();
    let fork_block = reorg_to_fork(&mut env, height, vec![copy_with_init]);

    // Long enough for the call to land again, as it would if it went back to the pool.
    env.rpc_runner().run_for_number_of_blocks(5);
    let node = env.rpc_node();
    let block_at_height = node.client().chain.get_block_by_height(height + 1).unwrap();
    assert_eq!(block_at_height.hash(), fork_block.hash());
    assert_ne!(block_at_height.hash(), lost_block.hash());
    assert_eq!(chunks_with_ecc(&node, call.get_hash(), height).len(), 1);
    assert_eq!(chunks_with_ecc(&node, stripped.get_hash(), height), HashSet::new());
    let unique_id = create_ecc_outcome_id(stripped.hash(), height + 1);
    let outcome = node.get_execution_outcome(&unique_id).unwrap();
    assert_eq!(outcome.block_hash, *fork_block.hash());
}

/// A wallet funded by a transfer gets its code from its first external call's state init. Later
/// calls run it, and a resent first call lands without its init under a new unique id.
#[test]
fn test_ecc_initializes_universal_account() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let sponsor = create_account_id("sponsor");
    let mut env = setup(PROTOCOL_VERSION, &[&sponsor], &sponsor);
    let (wallet, state_init) = fund_universal_wallet(&mut env, &sponsor);

    let response = env.rpc_node().process_tx(ecc(&wallet), false);
    let error = InvalidTxError::ContractNotFound { contract_id: wallet.clone() };
    assert_eq!(response, ProcessTxResponse::InvalidTx(error));

    let first_call = EccTransaction::new_with_state_init(wallet.clone(), vec![1], Some(state_init));
    let second_call = EccTransaction::new(wallet, vec![2]);
    let first_state_init = first_call.state_init().map(|state_init| state_init.0.clone());
    let mut transaction_ids = vec![];
    for (call, included_state_init) in [(&first_call, first_state_init), (&second_call, None)] {
        let outcome = send_and_wait(&mut env, call);
        let view = assert_included(&env, call, &outcome);
        assert_eq!(view.state_init, included_state_init);
        transaction_ids.push(view.transaction_id);
    }

    // The first call again, once its first inclusion is final. `send_tx` finds that inclusion by
    // the call's hash, and the repeat goes nowhere.
    let from_height = env.rpc_node().head().height + 1;
    let outcome = send_and_wait(&mut env, &first_call);
    let TransactionEnvelopeView::Unsigned(view) = &outcome.transaction else {
        panic!("expected an external call, got {:?}", outcome.transaction);
    };
    assert_eq!(view.transaction_id, transaction_ids[0]);
    env.rpc_runner().run_for_number_of_blocks(REPEAT_CHECK_BLOCKS);
    let stripped_hash = *first_call.hash_without_state_init();
    assert!(chunks_with_ecc(&env.rpc_node(), stripped_hash, from_height).is_empty());
    assert!(chunks_with_ecc(&env.rpc_node(), *first_call.hash(), from_height).is_empty());
}

/// A resend of a call whose own run deleted its contract returns the first inclusion. Nodes check
/// for a repeat before they check the contract, which the first run removed.
#[test]
fn test_resend_of_ecc_that_deleted_its_contract_returns_the_first_inclusion() {
    init_test_logger();
    // TODO(spice): the producer does not pack ECCs under Spice yet.
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: ECCs are not packed in this build");
        return;
    }
    let beneficiary = create_account_id("beneficiary");
    let contract_id = create_account_id("contract");
    let mut env = setup(PROTOCOL_VERSION, &[&beneficiary, &contract_id], &beneficiary);
    let deploy_tx =
        env.rpc_node().tx_deploy_contract(&contract_id, self_deleting_contract(&beneficiary));
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));

    let call = EccTransaction::new(contract_id.clone(), vec![1]);
    let first = send_and_wait(&mut env, &call);
    env.rpc_runner().run_for_number_of_blocks(REPEAT_CHECK_BLOCKS);
    // The setup: the first run deleted the contract's account.
    assert!(env.rpc_node().view_account_query(&contract_id).is_err());

    let resent = send_and_wait(&mut env, &call);
    assert_eq!(resent.transaction_outcome.id, first.transaction_outcome.id);
}

/// A contract whose ECC method deletes its own account, sending the balance to `beneficiary`.
fn self_deleting_contract(beneficiary: &AccountId) -> Vec<u8> {
    let beneficiary_len = beneficiary.len();
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "current_account_id" (func $current_account_id (param i64)))
  (import "env" "register_len" (func $register_len (param i64) (result i64)))
  (import "env" "promise_batch_create" (func $promise_batch_create (param i64 i64) (result i64)))
  (import "env" "promise_batch_action_delete_account" (func $delete_account (param i64 i64 i64)))
  (import "env" "read_register" (func $read_register (param i64 i64)))
  (memory (export "memory") 1)
  (data (i32.const 1024) "{beneficiary}")
  (func (export "{ECC_METHOD_NAME}")
    (call $current_account_id (i64.const 0))
    (call $read_register (i64.const 0) (i64.const 0))
    (call $delete_account
      (call $promise_batch_create (call $register_len (i64.const 0)) (i64.const 0))
      (i64.const {beneficiary_len})
      (i64.const 1024))
  )
)"#
    ))
}

/// Sends `call` through `send_tx` and returns its outcome once final.
fn send_and_wait(env: &mut TestLoopEnv, call: &EccTransaction) -> FinalExecutionOutcomeView {
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.send_tx(call.clone(), TxExecutionStatus::Final),
            UNIVERSAL_RPC_TIMEOUT,
        )
        .unwrap();
    response.final_execution_outcome.unwrap().into_outcome()
}

/// Checks that `outcome` is an accepted inclusion of `call`, with the unique id of the call's hash
/// without state init at its height, and returns the inclusion's view.
fn assert_included<'a>(
    env: &TestLoopEnv,
    call: &EccTransaction,
    outcome: &'a FinalExecutionOutcomeView,
) -> &'a EccTransactionView {
    assert_eq!(outcome.status, FinalExecutionStatus::SuccessValue(call.payload().to_vec()));
    let TransactionEnvelopeView::Unsigned(view) = &outcome.transaction else {
        panic!("expected an external call, got {:?}", outcome.transaction);
    };
    let block_hash = outcome.transaction_outcome.block_hash;
    let height = env.rpc_node().client().chain.get_block_header(&block_hash).unwrap().height();
    let expected_id = create_ecc_outcome_id(call.hash_without_state_init(), height);
    assert_eq!(view.transaction_id, expected_id);
    view
}

/// A view call of the ECC method runs the call as the chunk producer would. A call the contract
/// accepts returns the payload and the logs, and one it refuses returns the reason and the logs.
#[test]
fn test_view_call_runs_the_ecc_method_as_an_ecc() {
    init_test_logger();
    let contract_id = create_account_id("contract");
    let mut env = setup(PROTOCOL_VERSION, &[&contract_id], &contract_id);
    let view = |contract_id: &AccountId, payload: Vec<u8>| {
        env.rpc_node().runtime_query(QueryRequest::CallFunction {
            account_id: contract_id.clone(),
            method_name: ECC_METHOD_NAME.to_owned(),
            args: payload.into(),
            state_init: None,
        })
    };

    let response = view(&contract_id, vec![1, 2]).expect("the contract accepts the call");
    let QueryResponseKind::CallResult(call_result) = response.kind else {
        panic!("expected a call result, got {:?}", response.kind);
    };
    assert_eq!(call_result.result, vec![1, 2]);
    assert_eq!(call_result.logs, vec![ECC_CONTRACT_LOG.to_string()]);

    let refusal = view(&contract_id, vec![REFUSED_TAG]).expect_err("the contract refuses the call");
    let QueryError::ExternalCallRefused { error, logs, .. } = refusal else {
        panic!("expected the contract's refusal, got {refusal:?}");
    };
    assert_matches!(
        *error,
        TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::FunctionCallError(_),
            ..
        })
    );
    assert_eq!(logs, vec![ECC_CONTRACT_LOG.to_string()]);

    // A call refused before its run has no logs.
    let nobody = create_account_id("nobody");
    let refusal = view(&nobody, vec![1]).expect_err("a missing contract refuses the call");
    let QueryError::ExternalCallRefused { error, logs, .. } = refusal else {
        panic!("expected a refusal, got {refusal:?}");
    };
    assert_matches!(
        *error,
        TxExecutionError::InvalidTxError(InvalidTxError::ContractNotFound { .. })
    );
    assert!(logs.is_empty());

    // On JSON-RPC `query` and `EXPERIMENTAL_call_function`, a refusal is a structured error with
    // the reason and the logs.
    let query = RpcQueryRequest {
        block_reference: BlockReference::Finality(Finality::None),
        request: QueryRequest::CallFunction {
            account_id: contract_id.clone(),
            method_name: ECC_METHOD_NAME.to_owned(),
            args: vec![REFUSED_TAG].into(),
            state_init: None,
        },
    };
    let call_function = RpcCallFunctionRequest {
        block_reference: BlockReference::Finality(Finality::None),
        account_id: contract_id,
        method_name: ECC_METHOD_NAME.to_owned(),
        args: vec![REFUSED_TAG].into(),
        state_init: None,
    };
    let requests = [
        ("query", serde_json::to_value(query).unwrap()),
        ("EXPERIMENTAL_call_function", serde_json::to_value(call_function).unwrap()),
    ];
    for (method, params) in requests {
        let message = Message::request(method.to_string(), params);
        let response = env
            .rpc_runner()
            .run_with_jsonrpc_client(
                |client| client.transport.send_jsonrpc_request(message, false),
                Duration::seconds(5),
            )
            .unwrap();
        let Message::Response(response) = response else {
            panic!("expected a response to {method}, got {response:?}");
        };
        let error = response.result.expect_err("a refusal comes back as an error");
        let error = serde_json::to_value(&error).unwrap();
        assert_eq!(error["cause"]["name"], "EXTERNAL_CALL_REFUSED", "{method}: {error}");
        assert_eq!(error["cause"]["info"]["logs"], serde_json::json!([ECC_CONTRACT_LOG]));
    }
}

/// A view call of the ECC method with a state init runs the first call to an uninitialized
/// universal account, and leaves the account uninitialized.
#[test]
fn test_view_call_of_the_ecc_method_installs_its_state_init() {
    init_test_logger();
    let sponsor = create_account_id("sponsor");
    let mut env = setup(PROTOCOL_VERSION, &[&sponsor], &sponsor);
    let (wallet, state_init) = fund_universal_wallet(&mut env, &sponsor);
    let view = |state_init: Option<StateInitView>| {
        env.rpc_node().runtime_query(QueryRequest::CallFunction {
            account_id: wallet.clone(),
            method_name: ECC_METHOD_NAME.to_owned(),
            args: vec![1, 2].into(),
            state_init,
        })
    };

    let refusal = view(None).expect_err("an uninitialized account has no contract");
    let QueryError::ExternalCallRefused { error, .. } = refusal else {
        panic!("expected a refusal, got {refusal:?}");
    };
    assert_matches!(
        *error,
        TxExecutionError::InvalidTxError(InvalidTxError::ContractNotFound { .. })
    );

    let response = view(Some(StateInitView::Universal(state_init))).expect("the call runs");
    let QueryResponseKind::CallResult(call_result) = response.kind else {
        panic!("expected a call result, got {:?}", response.kind);
    };
    assert_eq!(call_result.result, vec![1, 2]);
    assert_eq!(call_result.logs, vec![ECC_CONTRACT_LOG.to_string()]);

    // The view saved nothing: the account is still uninitialized.
    assert_matches!(view(None), Err(QueryError::ExternalCallRefused { .. }));

    // An external call carries only a universal state init.
    let code = GlobalContractIdentifierView::CodeHash(CryptoHash::default());
    let deterministic = StateInitView::Deterministic { code, data: BTreeMap::new() };
    assert_matches!(view(Some(deterministic)), Err(QueryError::InvalidStateInit { .. }));
}
