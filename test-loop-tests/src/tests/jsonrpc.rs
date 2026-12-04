use crate::setup::builder::TestLoopBuilder;
use crate::utils::sharded_rpc::{assert_rpc_error, rpc_error_info};
use near_async::time::Duration;
use near_jsonrpc_primitives::message::Message;
use near_jsonrpc_primitives::types::receipts::{ReceiptReference, RpcReceiptRequest};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::serialize::to_base64;
use near_primitives::types::{AccountId, Balance, BlockId};
use serde_json::json;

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

/// `EXPERIMENTAL_receipt` with an id no node has returns `UNKNOWN_RECEIPT` naming that id.
// TODO(spice-test): remove once test_rpc_receipt_forwarding runs under SPICE, see #17045.
#[test]
fn test_rpc_receipt_unknown_receipt_error() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().enable_rpc().build();

    let bogus_receipt_id = CryptoHash::hash_bytes(b"bogus receipt id");
    let err = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_receipt(RpcReceiptRequest {
                    receipt_reference: ReceiptReference { receipt_id: bogus_receipt_id },
                })
            },
            Duration::seconds(5),
        )
        .unwrap_err();

    assert_rpc_error(&err, "UNKNOWN_RECEIPT");
    assert_eq!(rpc_error_info(&err)["receipt_id"], bogus_receipt_id.to_string());
}
