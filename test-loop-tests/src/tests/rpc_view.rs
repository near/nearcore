use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::create_account_id;
use crate::utils::node::total_tokens_burnt;
use near_async::time::Duration;
use near_chain_configs::MIN_GAS_PRICE;
use near_jsonrpc_primitives::types::query::{QueryResponseKind, RpcQueryRequest};
use near_o11y::testonly::init_test_logger;
use near_primitives::fees::tx_cost;
use near_primitives::hash::CryptoHash;
use near_primitives::types::{AccountId, Balance, BlockId, BlockReference, Finality};
use near_primitives::version::PROTOCOL_VERSION;
use near_primitives::views::QueryRequest;

#[test]
fn test_rpc_view_account_by_finality() {
    init_test_logger();

    // Setup: an RPC node, two user accounts and a fixed gas price.
    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let gas_price = Balance::from_yoctonear(100_000_000);
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        // Equal min and max keep the gas price fixed, so `tx_cost` at this price is the exact charge.
        .gas_prices(gas_price, gas_price)
        .build();
    let sender_balance = env.rpc_node().query_balance(&sender);
    let receiver_balance = env.rpc_node().query_balance(&receiver);

    // Apply: send a transfer and run until the block that applies its receipt is the head. The
    // block before it applied the transaction, and the block before that has neither.
    let amount = Balance::from_near(1);
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, amount);
    let config = env.rpc_node().client().runtime_adapter.get_runtime_config(PROTOCOL_VERSION);
    let charge = tx_cost(config, &tx.transaction, gas_price).unwrap().total_cost;
    env.rpc_node().submit_tx(tx.clone());
    env.rpc_runner().run_until_outcome_available(tx.get_hash(), Duration::seconds(5));
    let receipt_id = env.rpc_node().tx_receipt_id(tx.get_hash());
    env.rpc_runner().run_until_outcome_available(receipt_id, Duration::seconds(5));

    // Check: the head, the doomslug final block and the final block are three consecutive blocks,
    // and the RPC node has executed the head. Under SPICE each finality maps to the first executed
    // ancestor of its block, so each one still answers from its own block.
    let node = env.rpc_node();
    let head = node.head_block();
    assert_eq!(node.last_executed().last_block_hash, *head.hash());
    let doomslug_final = node.block(*head.header().last_ds_final_block());
    let final_head = node.final_head();
    assert_eq!(doomslug_final.header().height(), head.header().height() - 1);
    assert_eq!(final_head.height, head.header().height() - 2);

    // Check: each finality answers from its own block. The head has the transfer, the doomslug
    // final block has only the sender's charge, and the final block has neither.
    let (hash, sender_now, receiver_now) =
        view_balances(&mut env, BlockReference::Finality(Finality::None), &sender, &receiver);
    assert_eq!(hash, *head.hash());
    assert_eq!(sender_now, sender_balance.checked_sub(charge).unwrap());
    assert_eq!(receiver_now, receiver_balance.checked_add(amount).unwrap());

    let (hash, sender_ds, receiver_ds) =
        view_balances(&mut env, BlockReference::Finality(Finality::DoomSlug), &sender, &receiver);
    assert_eq!(hash, *doomslug_final.hash());
    assert_eq!(sender_ds, sender_now);
    assert_eq!(receiver_ds, receiver_balance);

    let (hash, sender_final, receiver_final) =
        view_balances(&mut env, BlockReference::Finality(Finality::Final), &sender, &receiver);
    assert_eq!(hash, final_head.last_block_hash);
    assert_eq!(sender_final, sender_balance);
    assert_eq!(receiver_final, receiver_balance);
}

#[test]
fn test_rpc_view_account_at_old_block() {
    init_test_logger();

    // Setup: an RPC node with in-memory tries, two user accounts and a gas price that is not zero,
    // so the sender pays for gas. Save an executed block from before the transfer, and its state
    // root, which the in-memory trie still holds.
    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .gas_prices(MIN_GAS_PRICE, MIN_GAS_PRICE)
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .load_memtries_for_tracked_shards(true)
        .build();
    let old_block = env.rpc_node().last_executed();
    let shard_uid = env
        .rpc_node()
        .client()
        .epoch_manager
        .get_shard_layout(&old_block.epoch_id)
        .unwrap()
        .account_id_to_shard_uid(&sender);
    let old_state_root = *env
        .rpc_node()
        .client()
        .chain
        .get_chunk_extra(&old_block.last_block_hash, &shard_uid)
        .unwrap()
        .state_root();
    let memtries =
        env.rpc_node().client().runtime_adapter.get_tries().get_memtries(shard_uid).unwrap();
    assert!(
        memtries.read().get_root(&old_state_root).is_ok(),
        "the in-memory trie no longer holds the old state root"
    );
    let sender_balance = env.rpc_node().query_balance(&sender);
    let receiver_balance = env.rpc_node().query_balance(&receiver);

    // Apply: send a transfer, then run until the final block includes all its receipts, the gas
    // refund included, and the in-memory trie no longer holds the old block's state root. A view
    // at the old block must then read the trie from disk (#11312).
    let amount = Balance::from_near(1);
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, amount);
    let outcome = env.rpc_runner().execute_tx(tx, Duration::seconds(5)).unwrap();
    let last_receipt_height = outcome
        .receipts_outcome
        .iter()
        .map(|receipt_outcome| env.rpc_node().block(receipt_outcome.block_hash).header().height())
        .max()
        .unwrap();
    env.rpc_runner().run_until(
        |node| {
            let memtries =
                node.client().runtime_adapter.get_tries().get_memtries(shard_uid).unwrap();
            node.final_head().height >= last_receipt_height
                && memtries.read().get_root(&old_state_root).is_err()
        },
        Duration::seconds(10),
    );

    // Check: the final block has the transfer, and the old block still has the old balances.
    let (_, sender_final, receiver_final) =
        view_balances(&mut env, BlockReference::Finality(Finality::Final), &sender, &receiver);
    let sender_paid = amount.checked_add(total_tokens_burnt(&outcome)).unwrap();
    assert_eq!(sender_final, sender_balance.checked_sub(sender_paid).unwrap());
    assert_eq!(receiver_final, receiver_balance.checked_add(amount).unwrap());

    let old_block_reference = BlockReference::BlockId(BlockId::Height(old_block.height));
    let (hash, sender_old, receiver_old) =
        view_balances(&mut env, old_block_reference, &sender, &receiver);
    assert_eq!(hash, old_block.last_block_hash);
    assert_eq!(sender_old, sender_balance);
    assert_eq!(receiver_old, receiver_balance);
}

/// Asks the RPC node for both accounts' balances at `block_reference`. Returns the hash of the
/// block it answered from, and the two balances.
fn view_balances(
    env: &mut TestLoopEnv,
    block_reference: BlockReference,
    sender: &AccountId,
    receiver: &AccountId,
) -> (CryptoHash, Balance, Balance) {
    let mut view = |account_id: &AccountId| {
        let response = env
            .rpc_runner()
            .run_jsonrpc_query(
                RpcQueryRequest {
                    block_reference: block_reference.clone(),
                    request: QueryRequest::ViewAccount { account_id: account_id.clone() },
                },
                Duration::seconds(5),
            )
            .unwrap();
        let QueryResponseKind::ViewAccount(account) = response.kind else {
            panic!("unexpected query response {:?}", response.kind);
        };
        (response.block_hash, account.amount)
    };
    let (sender_hash, sender_balance) = view(sender);
    let (receiver_hash, receiver_balance) = view(receiver);
    assert_eq!(sender_hash, receiver_hash);
    (sender_hash, sender_balance, receiver_balance)
}
