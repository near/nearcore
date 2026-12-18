use crate::cluster::ClusterBuilder;
use near_primitives::action::{Action, TransferAction};
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::Balance;
use serde_json::{Value, json};
use std::fs;
use std::time::{Duration, Instant};

/// The end-to-end test of moving a validator key to another node. It covers what test-loop does
/// not: reloading the key file on `SIGHUP`, and the account announcement that makes peers send the
/// validator's messages to the new node.
#[test]
fn ultra_slow_test_validator_switch_key_quick() {
    // Setup: validators `test0` and `test1`, and a third node that shadows `test0`, so it already
    // tracks the shards it gets once it holds `test0`'s key. `test0` has a bit more stake than
    // `test1`, so their places in the validator set do not swap because of rewards.
    let epoch_length = 20;
    let default_stake: u128 = 50_000_000_000_000_000_000_000_000_000_000;
    let stake_delta: u128 = 5_000_000_000_000_000_000_000_000_000_000;
    let mut cluster = ClusterBuilder::new()
        .validators(2)
        .non_validators(1)
        .shards(3)
        .epoch_length(epoch_length)
        .genesis(move |genesis| {
            genesis["block_producer_kickout_threshold"] = json!(10);
            genesis["chunk_producer_kickout_threshold"] = json!(10);
            let higher = (default_stake + stake_delta).to_string();
            let lower = (default_stake - stake_delta).to_string();
            genesis["validators"][0]["amount"] = json!(higher);
            genesis["validators"][1]["amount"] = json!(lower);
            genesis["records"][0]["Account"]["account"]["locked"] = json!(higher);
            genesis["records"][2]["Account"]["account"]["locked"] = json!(lower);
        })
        .node_config(
            2,
            json!({
                "tracked_shards_config": { "ShadowValidator": "test0" },
                "store": { "load_mem_tries_for_tracked_shards": true },
            }),
        )
        .start();
    let (old, new) = (0, 2);

    // Setup: the shadowing node has no validator key of its own.
    fs::remove_file(cluster.nodes[new].home.join("validator_key.json")).unwrap();
    cluster.nodes[new].reload_config();
    let other = &cluster.nodes[1];
    other.wait_for_height(other.head_height() + 5, Duration::from_secs(30));
    let status = cluster.nodes[new].rpc("status", json!([]));
    assert_eq!(status["validator_account_id"], Value::Null);

    // Apply: move `test0`'s key to the shadowing node, stop the old node, and reload the key.
    fs::copy(
        cluster.nodes[old].home.join("validator_key.json"),
        cluster.nodes[new].home.join("validator_key.json"),
    )
    .unwrap();
    cluster.nodes[old].kill();
    cluster.nodes[new].reload_config();
    let other = &cluster.nodes[1];
    let new = &cluster.nodes[new];
    other.wait_for_height(other.head_height() + 2, Duration::from_secs(30));

    // Check: for about three and a half epochs, `test0` and `test1` stay the next validators,
    // and the two running nodes stay in sync, each having the other's head block.
    let max_height = other.head_height() + 4 * epoch_length;
    let target_height = max_height - epoch_length / 2;
    let started = Instant::now();
    loop {
        assert!(started.elapsed() < Duration::from_secs(100), "the validators got stuck");
        let validators = other.rpc("validators", json!([null]));
        let mut next_validators: Vec<String> =
            serde_json::from_value::<Vec<Value>>(validators["next_validators"].clone())
                .unwrap()
                .iter()
                .map(|validator| validator["account_id"].as_str().unwrap().to_string())
                .collect();
        next_validators.sort();
        assert_eq!(next_validators, ["test0", "test1"]);

        let heads: Vec<Value> = [new, other]
            .iter()
            .map(|node| node.rpc("block", json!({ "finality": "optimistic" }))["header"].clone())
            .collect();
        let heights: Vec<u64> = heads.iter().map(|head| head["height"].as_u64().unwrap()).collect();
        assert!(heights.iter().all(|height| *height < max_height), "the nodes are not in sync");
        let has_block = |node: &crate::cluster::Node, head: &Value| {
            node.try_rpc("block", json!({ "block_id": head["hash"] })).is_ok()
        };
        let synchronized = has_block(new, &heads[1]) && has_block(other, &heads[0]);
        if synchronized && heights[0] > target_height {
            break;
        }
        other.wait_for_height(heights[1] + 1, Duration::from_secs(10));
    }

    // Check: a transfer to `test0` is applied, so chunks keep being executed with the moved key.
    // Only the new node tracks `test0`'s shard.
    let test0_balance = || -> u128 {
        let account = new.rpc(
            "query",
            json!({ "request_type": "view_account", "finality": "optimistic", "account_id": "test0" }),
        );
        account["amount"].as_str().unwrap().parse().unwrap()
    };
    let balance_before = test0_balance();
    let signer = other.signer();
    let transfer = SignedTransaction::from_actions(
        other.next_nonce(&signer),
        signer.get_account_id(),
        "test0".parse().unwrap(),
        &signer,
        vec![Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(100) })],
        other.head_hash(),
    );
    other.send_tx_async(&transfer);
    crate::cluster::wait_for(Duration::from_secs(100), || test0_balance() == balance_before + 100);
}
