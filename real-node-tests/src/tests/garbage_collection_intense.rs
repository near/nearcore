use crate::cluster::{ClusterBuilder, Node, set_stake, test_contract};
use near_chain_configs::AdversarialMode;
use near_crypto::Signer;
use near_primitives::action::{Action, FunctionCallAction};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, Gas, Nonce};
use serde_json::json;
use std::time::Duration;

#[test]
fn ultra_slow_test_garbage_collection_intense() {
    // Setup: two validators with fast blocks and fast GC, one shard, and the test contract on
    // `test0`. `test0` has most of the stake.
    let epoch_length = 5;
    let cluster = ClusterBuilder::new()
        .validators(2)
        .epoch_length(epoch_length)
        .genesis(|genesis| {
            genesis.config.num_block_producer_seats = 5;
            genesis.config.chunk_producer_kickout_threshold = 80;
            #[allow(deprecated)]
            let shard_layout = ShardLayout::v0(1, 1);
            genesis.config.shard_layout = shard_layout;
            set_stake(genesis, "test0", Balance::from_near(110_000_000));
            genesis.config.total_supply = Balance::from_near(3_060_000_000);
        })
        .config(|config| {
            config.consensus.min_block_production_delay =
                near_async::time::Duration::milliseconds(150);
            config.consensus.max_block_production_delay =
                near_async::time::Duration::milliseconds(600);
            config.consensus.max_block_wait_delay = near_async::time::Duration::milliseconds(600);
            config.gc.gc_step_period = near_async::time::Duration::milliseconds(100);
            let polling = &mut config.rpc.as_mut().unwrap().polling_config;
            polling.polling_interval = near_async::time::Duration::milliseconds(10);
            polling.polling_timeout = near_async::time::Duration::seconds(10);
            config.save_tx_outcomes = Some(true);
            // Enables the `adv_check_store` RPC.
            config.adversarial_mode = AdversarialMode::Rpc;
        })
        .start();
    let [validator, sender] = &cluster.nodes[..] else { unreachable!() };
    let signer = validator.signer();
    let deploy = SignedTransaction::deploy_contract(
        validator.next_nonce(&signer),
        &signer.get_account_id(),
        test_contract("backwards_compatible_rs_contract.wasm"),
        &signer,
        validator.head_hash(),
    );
    let outcome = validator.send_tx_and_wait(&deploy);
    assert!(outcome["status"].get("SuccessValue").is_some(), "{outcome}");
    let mut nonce = validator.next_nonce(&signer);

    // Apply: until height 300, send up to four groups of transactions per block through `test1`.
    // Each group inserts or deletes the contract's strings 0..i for each i in 1..20, alternating.
    let mut last_height = 0;
    let mut groups_at_height = 0;
    let mut group = 0;
    loop {
        let height = sender.head_height();
        if height > 300 {
            break;
        }
        if height > last_height {
            last_height = height;
            groups_at_height = 0;
        }
        if groups_at_height >= 4 {
            continue;
        }
        groups_at_height += 1;
        group += 1;
        for i in 1..20 {
            let method = if (group + i) % 2 == 0 { "insert_strings" } else { "delete_strings" };
            sender.send_tx_async(&call(sender, &signer, nonce, method, i));
            nonce += 1;
        }
    }

    // Apply: delete all strings.
    for i in 1..20 {
        let outcome = sender.send_tx_and_wait(&call(sender, &signer, nonce, "delete_strings", i));
        assert!(outcome["status"].get("SuccessValue").is_some(), "{outcome}");
        nonce += 1;
    }

    // Check: once GC has caught up, the block where the deletions finished is garbage
    // collected, and the store is consistent.
    let deletions_height = sender.head_height();
    sender.wait_for_height(deletions_height + 6 * epoch_length, Duration::from_secs(60));
    let error = sender
        .try_rpc(
            "query",
            json!({
                "request_type": "view_account",
                "account_id": signer.get_account_id(),
                "block_id": deletions_height,
            }),
        )
        .unwrap_err();
    assert_eq!(error["cause"]["name"], "GARBAGE_COLLECTED_BLOCK", "{error}");
    let checks = sender.rpc("adv_check_store", json!([]));
    assert_ne!(checks, json!(0), "the store is inconsistent");
}

/// A call of `method` on the contract with strings `0..end`, signed by `signer`.
fn call(node: &Node, signer: &Signer, nonce: Nonce, method: &str, end: u64) -> SignedTransaction {
    let mut args = 0u64.to_le_bytes().to_vec();
    args.extend(end.to_le_bytes());
    SignedTransaction::from_actions(
        nonce,
        signer.get_account_id(),
        signer.get_account_id(),
        signer,
        vec![Action::FunctionCall(Box::new(FunctionCallAction {
            method_name: method.to_string(),
            args,
            gas: Gas::from_teragas(100),
            deposit: Balance::ZERO,
        }))],
        node.head_hash(),
    )
}
