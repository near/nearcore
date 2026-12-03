use crate::setup::builder::TestLoopBuilder;
use crate::setup::peer_manager_actor::HandlerResult;
use assert_matches::assert_matches;
use near_async::time::Duration;
use near_jsonrpc_primitives::message::Message;
use near_network::types::{NetworkRequests, ReasonForBan};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::serialize::to_base64;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{AccountId, Balance, BlockId};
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
