use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::peer_manager_actor::HandlerResult;
use crate::utils::account::{create_account_id, create_validator_id};
use crate::utils::sharded_rpc::assert_rpc_error;
use assert_matches::assert_matches;
use axum::http::StatusCode;
use futures::FutureExt;
use near_async::time::Duration;
use near_jsonrpc::client::JSONRPC_RESPONSE_LIMIT;
use near_jsonrpc_primitives::errors::ServerError;
use near_jsonrpc_primitives::message::Message;
use near_jsonrpc_primitives::types::config::RpcProtocolConfigRequest;
use near_jsonrpc_primitives::types::transactions::{RpcTransactionStatusRequest, TransactionInfo};
use near_network::types::{NetworkRequests, ReasonForBan};
use near_o11y::testonly::init_test_logger;
use near_parameters::{RuntimeConfigStore, RuntimeConfigView};
use near_primitives::block_header::BlockHeader;
use near_primitives::errors::{InvalidTxError, TxExecutionError};
use near_primitives::fees::tx_cost;
use near_primitives::hash::CryptoHash;
use near_primitives::serialize::to_base64;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{
    AccountId, Balance, BlockId, BlockReference, EpochReference, Finality,
};
use near_primitives::version::PROTOCOL_VERSION;
use near_primitives::views::{FinalExecutionOutcomeViewEnum, TxExecutionStatus};
use parking_lot::Mutex;
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;

/// Get a block by height using jsonrpc
#[test]
fn test_rpc_block_by_height() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().epoch_length(10).build();

    let result = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.block_by_id(BlockId::Height(1)),
            Duration::seconds(5),
        )
        .unwrap();

    assert_eq!(result.header.height, 1, "expected block height 1, got {}", result.header.height);
}

#[test]
fn test_rpc_block_by_missing_height() {
    init_test_logger();

    // Setup: four validators, so the chain keeps going without the block at the skipped height.
    // Dropping a block right after genesis stops the chain, so run into the middle of the second
    // epoch first.
    let epoch_length = 10;
    let mut env =
        TestLoopBuilder::new().validators(4, 0).enable_rpc().epoch_length(epoch_length).build();
    env.rpc_runner().run_until_head_height(epoch_length + epoch_length / 2);

    // Apply: drop the broadcast of a block not produced yet. Its producer keeps it, so pick a
    // height whose next block has another producer; that one builds on the block before it.
    let head_height = env.rpc_node().head().height;
    let (skipped_height, _, _) = env.rpc_node().find_producer_change_in_epoch(head_height + 2);
    env = env.drop(DropCondition::BlocksByHeight(HashSet::from([skipped_height])));
    env.rpc_runner().run_until_executed_height(skipped_height + 3);
    let latest_height = env.rpc_node().head().height;
    assert!(
        env.rpc_node().client().chain.get_block_hash_by_height(skipped_height).is_err(),
        "the chain has a block at the skipped height {skipped_height}"
    );

    // Check: a height without a block returns HTTP 422 with `UNKNOWN_BLOCK` below the latest
    // block, and HTTP 200 with `UNKNOWN_BLOCK` above it. Every other height returns its block.
    let mut block_by_height = |height| {
        let request = json!({
            "jsonrpc": "2.0",
            "id": "dontcare",
            "method": "block",
            "params": { "block_id": height },
        });
        let (status, body) = env
            .rpc_runner()
            .run_with_jsonrpc_client(
                |client| {
                    let transport = client.transport.clone();
                    async move {
                        let body = request.to_string().into_bytes();
                        Ok(transport
                            .send_http_request("/", body, JSONRPC_RESPONSE_LIMIT, &[])
                            .await
                            .unwrap())
                    }
                    .boxed()
                },
                Duration::seconds(5),
            )
            .unwrap();
        (status, serde_json::from_slice::<serde_json::Value>(&body).unwrap())
    };
    for height in 1..=latest_height {
        let (status, body) = block_by_height(height);
        if height == skipped_height {
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "height {height}: {body}");
            assert_eq!(body["error"]["cause"]["name"], "UNKNOWN_BLOCK", "height {height}");
        } else {
            assert_eq!(status, StatusCode::OK, "height {height}: {body}");
            assert_eq!(body["result"]["header"]["height"], height, "height {height}");
        }
    }
    let (status, body) = block_by_height(latest_height + 9999);
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["error"]["cause"]["name"], "UNKNOWN_BLOCK");
}

/// Submit a simple transfer transaction using jsonrpc "broadcast_tx_commit" and wait for it to finish.
#[test]
fn test_rpc_broadcast_tx_commit_transfer() {
    init_test_logger();

    let validator_account: AccountId = "validator0".parse().unwrap();
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .epoch_length(10)
        .add_user_account(&validator_account, Balance::from_near(1_000))
        .build();

    let tx =
        env.rpc_node().tx_send_money(&validator_account, &validator_account, Balance::from_near(1));
    let tx_bytes = borsh::to_vec(&tx).unwrap();
    let tx_base64 = to_base64(&tx_bytes);

    let result = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.broadcast_tx_commit(tx_base64),
            Duration::seconds(10),
        )
        .unwrap();

    // Extract the execution outcome.
    let outcome =
        result.final_execution_outcome.expect("missing final_execution_outcome").into_outcome();

    // Verify the transaction succeeded.
    assert!(
        matches!(outcome.status, near_primitives::views::FinalExecutionStatus::SuccessValue(_)),
        "expected SuccessValue in status, got {:?}",
        outcome.status
    );
}

/// `adv_produce_blocks` with `only_valid = false` makes the node produce blocks at heights it does
/// not own, and every other node bans it.
#[test]
fn test_rpc_adv_produce_blocks() {
    init_test_logger();

    // Setup: four validators, so the other three keep the chain going after they ban node 0.
    let num_validators = 4;
    let mut env = TestLoopBuilder::new().validators(num_validators, 0).epoch_length(10).build();
    let adversary = env.node_datas[0].peer_id.clone();
    let banned_by: Arc<Mutex<HashSet<AccountId>>> = Arc::new(Mutex::new(HashSet::new()));
    for node in &env.node_datas[1..] {
        let adversary = adversary.clone();
        let banned_by = banned_by.clone();
        let account_id = node.account_id.clone();
        node.register_override_handler(&mut env.test_loop.data, move |request| {
            if let NetworkRequests::BanPeer { peer_id, ban_reason } = &request {
                assert_eq!(peer_id, &adversary);
                assert_eq!(ban_reason, &ReasonForBan::BadBlockHeader);
                banned_by.lock().insert(account_id.clone());
            }
            HandlerResult::Unhandled(request)
        });
    }
    // Record the blocks node 0 signs for heights it does not own. Blocks it only forwards are
    // signed by their producers.
    let epoch_manager = env.node(0).client().epoch_manager.clone();
    let adversary_account = env.node_datas[0].account_id.clone();
    let adversary_key = create_test_signer(adversary_account.as_str()).public_key();
    let foreign_blocks: Arc<Mutex<Vec<CryptoHash>>> = Arc::new(Mutex::new(Vec::new()));
    let foreign_blocks_clone = foreign_blocks.clone();
    env.node_datas[0].register_override_handler(&mut env.test_loop.data, move |request| {
        if let NetworkRequests::Block { block } = &request {
            let header = block.header();
            let producer = epoch_manager.get_block_producer(header.epoch_id(), header.height());
            let signed_by_adversary =
                header.signature().verify(header.hash().as_ref(), &adversary_key);
            if producer.unwrap() != adversary_account && signed_by_adversary {
                foreign_blocks_clone.lock().push(*block.hash());
            }
        }
        HandlerResult::Unhandled(request)
    });

    // Apply: ask node 0 for one block per validator. Most land at heights it does not own.
    let num_blocks = num_validators;
    let request = Message::request("adv_produce_blocks".to_string(), json!([num_blocks, false]));
    let response = env
        .node_runner(0)
        .run_with_jsonrpc_client(
            |client| client.transport.send_jsonrpc_request(request, false),
            Duration::seconds(5),
        )
        .unwrap();
    assert_matches!(response, Message::Response(response) if response.result.is_ok());

    // Check: every other node bans node 0, and the chain keeps going without it.
    env.test_loop
        .run_until(|_| banned_by.lock().len() == num_validators - 1, Duration::seconds(10));
    let head_height = env.node(1).head().height;
    env.node_runner(1).run_until_head_height(head_height + 5);
    // Check: the other nodes did not take any block node 0 signed for a height it does not own.
    let foreign_blocks = foreign_blocks.lock().clone();
    assert!(!foreign_blocks.is_empty());
    for node_index in 1..num_validators {
        for hash in &foreign_blocks {
            let chain = &env.node(node_index).client().chain;
            assert!(chain.get_block(hash).is_err(), "node {node_index} took block {hash}");
        }
    }
}

/// `adv_switch_to_height` moves the head back to an older block, and the node builds a fork from
/// there.
#[test]
fn test_rpc_adv_switch_to_height() {
    init_test_logger();

    // Setup: a single validator, so nothing else competes with the new blocks.
    let mut env = TestLoopBuilder::new().validators(1, 0).epoch_length(10).build();
    env.validator_runner().run_until_head_height(20);
    let old_head_height = env.validator().head().height;
    // The chain rejects a fork below the last final block, so switch to the final block itself.
    let switch_height = env.validator().final_head().height;
    let chain_store = env.validator().client().chain.chain_store.clone();
    let replaced_block = chain_store.get_block_hash_by_height(switch_height + 1).unwrap();

    // Apply: switch the head back through the adversarial JSON-RPC method.
    let request = Message::request("adv_switch_to_height".to_string(), json!([switch_height]));
    let response = env
        .validator_runner()
        .run_with_jsonrpc_client(
            |client| client.transport.send_jsonrpc_request(request, false),
            Duration::seconds(5),
        )
        .unwrap();
    assert!(matches!(response, Message::Response(response) if response.result.is_ok()));

    // Check: the node builds past the old head on a new block at the next height, and keeps the
    // replaced block as a fork.
    env.validator_runner().run_until_head_height(old_head_height + 1);
    let new_block = chain_store.get_block_hash_by_height(switch_height + 1).unwrap();
    assert_ne!(new_block, replaced_block);
    assert_eq!(
        *chain_store.get_block_header(&new_block).unwrap().prev_hash(),
        chain_store.get_block_hash_by_height(switch_height).unwrap()
    );
    assert!(chain_store.get_block(&replaced_block).is_ok());
}

#[test]
fn test_rpc_block_unknown_block_error() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let unknown_height = env.rpc_node().head().height + 100;
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.block_by_id(BlockId::Height(unknown_height)),
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_BLOCK");
}

#[test]
fn test_rpc_protocol_config_unknown_block_error() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let unknown_height = env.rpc_node().head().height + 100;
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_protocol_config(RpcProtocolConfigRequest {
                    block_reference: BlockReference::BlockId(BlockId::Height(unknown_height)),
                })
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_BLOCK");
}

#[test]
fn test_rpc_gas_price_unknown_block_error() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let unknown_height = env.rpc_node().head().height + 100;
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.gas_price(Some(BlockId::Height(unknown_height))),
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "UNKNOWN_BLOCK");
}

#[test]
fn test_rpc_protocol_config_runtime_config() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let config = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_protocol_config(RpcProtocolConfigRequest {
                    block_reference: BlockReference::Finality(Finality::None),
                })
            },
            Duration::seconds(5),
        )
        .unwrap();
    let latest_runtime_config =
        RuntimeConfigStore::new().get_config(PROTOCOL_VERSION).as_ref().clone();
    assert_eq!(
        json!(config.config_view.runtime_config),
        json!(RuntimeConfigView::from(latest_runtime_config))
    );
}

#[test]
fn test_rpc_validators_by_block_id() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().epoch_length(5).enable_rpc().build();

    // A block id names an epoch only if it is the epoch's last block. The head is now the first
    // block of a new epoch, so its parent is the last block of the previous epoch.
    env.rpc_runner().run_until_new_epoch();
    let head = env.rpc_node().head();
    let last_block = env.rpc_node().client().chain.get_block_header(&head.prev_block_hash).unwrap();
    let mid_block_hash = *last_block.prev_hash();

    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.validators(Some(EpochReference::BlockId(BlockId::Hash(mid_block_hash))))
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_rpc_error(&err, "VALIDATOR_INFO_UNAVAILABLE");

    let last_block_hash = *last_block.hash();
    let validators = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.validators(Some(EpochReference::BlockId(BlockId::Hash(last_block_hash))))
            },
            Duration::seconds(5),
        )
        .unwrap();
    let validator_ids: Vec<_> =
        validators.current_validators.into_iter().map(|v| v.account_id).collect();
    assert_eq!(validator_ids, vec![create_validator_id(0)]);

    let validators = env
        .rpc_runner()
        .run_with_jsonrpc_client(|client| client.validators(None), Duration::seconds(5))
        .unwrap();
    let validator_ids: Vec<_> =
        validators.current_validators.into_iter().map(|v| v.account_id).collect();
    assert_eq!(validator_ids, vec![create_validator_id(0)]);
}

#[test]
fn test_rpc_validators_by_current_epoch_id() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let epoch_id = env.rpc_node().head().epoch_id;
    let validators = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.validators(Some(EpochReference::EpochId(epoch_id))),
            Duration::seconds(5),
        )
        .unwrap();
    let validator_ids: Vec<_> =
        validators.current_validators.into_iter().map(|v| v.account_id).collect();
    assert_eq!(validator_ids, vec![create_validator_id(0)]);
}

#[test]
fn test_rpc_broadcast_tx_commit_not_enough_balance() {
    init_test_logger();

    let user = create_account_id("user");
    let balance = Balance::from_near(10);
    let gas_price = Balance::from_yoctonear(100_000_000);
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .add_user_account(&user, balance)
        // Equal min and max keep the gas price fixed, so `tx_cost` at this price is the exact cost.
        .gas_prices(gas_price, gas_price)
        .build();

    let amount = Balance::from_near(100);
    let tx = env.rpc_node().tx_send_money(&user, &user, amount);
    let node = env.rpc_node();
    let config = node.client().runtime_adapter.get_runtime_config(PROTOCOL_VERSION);
    let expected_cost = tx_cost(config, &tx.transaction, gas_price).unwrap().total_cost;
    let tx_base64 = to_base64(&borsh::to_vec(&tx).unwrap());
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| client.broadcast_tx_commit(tx_base64),
            Duration::seconds(10),
        )
        .unwrap_err();
    let error: ServerError = serde_json::from_value(*err.data.unwrap()).unwrap();
    assert_eq!(
        error,
        ServerError::TxExecutionError(TxExecutionError::InvalidTxError(
            InvalidTxError::NotEnoughBalance { signer_id: user, balance, cost: expected_cost }
        ))
    );
}

#[test]
fn test_rpc_tx_status_unknown_transaction() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let tx_hash = CryptoHash::hash_bytes(b"unknown transaction");
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx_status(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId {
                        tx_hash,
                        sender_account_id: create_validator_id(0),
                    },
                    wait_until: TxExecutionStatus::None,
                })
            },
            Duration::seconds(5),
        )
        .unwrap_err();
    assert_eq!(*err.data.unwrap(), json!(format!("Transaction {tx_hash} doesn't exist")));
}

#[test]
fn test_rpc_header_view_gives_back_block_hash() {
    init_test_logger();

    // Setup: run past an epoch start. The check below only notices a hashed field missing from
    // the RPC view when the real header has a non-default value in it, and only the first block
    // of an epoch has an `epoch_sync_data_hash`. The golden hashes in `views.rs` pin how the
    // view is hashed, including empty fields and a missing approval.
    let epoch_length = 10;
    let mut env = TestLoopBuilder::new().enable_rpc().epoch_length(epoch_length).build();
    env.rpc_runner().run_until_new_epoch();
    // The RPC only returns executed blocks.
    let epoch_start_height = env.rpc_node().head().height;
    env.rpc_runner().run_until_executed_height(epoch_start_height);

    // Check: the header of every block the RPC returns, from the last executed block back to
    // genesis, gives back the block hash.
    let mut block_hash = env.rpc_node().last_executed().last_block_hash;
    while block_hash != CryptoHash::default() {
        let header = env
            .rpc_runner()
            .run_with_jsonrpc_client(
                |client| client.block_by_id(BlockId::Hash(block_hash)),
                Duration::seconds(5),
            )
            .unwrap()
            .header;
        assert_eq!(header.hash, block_hash);
        let height = header.height;
        let prev_hash = header.prev_hash;
        assert_eq!(*BlockHeader::from(header).hash(), block_hash, "at height {height}");
        block_hash = prev_hash;
    }
}

#[test]
fn test_tx_status_lists_receipts_of_cross_shard_transfer() {
    init_test_logger();

    // Setup: two shards, with the sender and the receiver on different ones, and an RPC node that
    // tracks both.
    let sender = create_account_id("account0");
    let receiver = create_account_id("account9");
    let shard_layout = ShardLayout::multi_shard_custom(vec![create_account_id("account5")], 1);
    assert_ne!(
        shard_layout.account_id_to_shard_id(&sender),
        shard_layout.account_id_to_shard_id(&receiver)
    );
    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        .enable_rpc()
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(10))
        .build();

    // Apply: transfer between the shards and wait until it is executed.
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, Balance::from_near(1));
    let tx_hash = tx.get_hash();
    env.rpc_runner().run_tx(tx, Duration::seconds(10));

    // Check: `tx_status` returns the body of every receipt the transfer led to, including the ones
    // each shard received from the other.
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx_status(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId {
                        tx_hash,
                        sender_account_id: sender,
                    },
                    wait_until: TxExecutionStatus::Final,
                })
            },
            Duration::seconds(10),
        )
        .unwrap();
    let Some(FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(outcome)) =
        response.final_execution_outcome
    else {
        panic!("tx_status returned no outcome with receipts");
    };
    let outcome_receipt_ids: HashSet<_> = outcome
        .final_outcome
        .receipts_outcome
        .iter()
        .map(|receipt_outcome| receipt_outcome.id)
        .collect();
    let receipt_ids: HashSet<_> =
        outcome.receipts.iter().map(|receipt| receipt.receipt_id).collect();
    assert_eq!(receipt_ids, outcome_receipt_ids);
}
