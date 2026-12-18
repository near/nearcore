use crate::cluster::{ClusterBuilder, Node, sleep, test_contract};
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_primitives::action::{Action, FunctionCallAction};
use near_primitives::hash::CryptoHash;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, Gas};
use serde_json::json;

#[ignore_spice(
    "intentional: under spice a chunk is included without waiting for its execution, so a slow chunk causes no missing chunks"
)]
#[test]
fn ultra_slow_test_slow_chunk() {
    // Setup: four validators that track only their own shards, and an RPC node that tracks all
    // four. The epoch is long, so the test never sees an epoch without chunks.
    let cluster = ClusterBuilder::new()
        .validators(4)
        .non_validators(1)
        .shards(4)
        .epoch_length(100)
        .node_config(4, |config| {
            config.tracked_shards_config = Some(TrackedShardsConfig::AllShards)
        })
        .start();
    let rpc = &cluster.nodes[4];
    // The chain is slow to warm up, and missing blocks there would also cause missing chunks.
    rpc.wait_for_height(10, Duration::seconds(60));
    let signer = rpc.signer();
    let deploy = SignedTransaction::deploy_contract(
        rpc.next_nonce(&signer),
        &signer.get_account_id(),
        test_contract("rs_contract.wasm"),
        &signer,
        rpc.head_hash(),
    );
    rpc.send_tx_and_wait(&deploy);

    // Apply: call a method that sleeps for 5 seconds but burns little gas, the extreme case of
    // undercharging. It is sent without waiting, as its chunk takes long to apply.
    let call = SignedTransaction::from_actions(
        rpc.next_nonce(&signer),
        signer.get_account_id(),
        signer.get_account_id(),
        &signer,
        vec![Action::FunctionCall(Box::new(FunctionCallAction {
            method_name: "sleep".to_string(),
            args: 5_000_000_000u64.to_le_bytes().to_vec(),
            gas: Gas::from_teragas(150),
            deposit: Balance::from_yoctonear(1),
        }))],
        rpc.head_hash(),
    );
    rpc.send_tx_async(&call);

    // Check: within 50 blocks a block misses a chunk, and within 50 more blocks the chain
    // recovers and a block has all chunks again.
    let start = rpc.head_height();
    let missing_at = wait_for_block(rpc, start + 50, |mask| mask.contains(&false))
        .expect("no block missed a chunk");
    wait_for_block(rpc, missing_at + 50, |mask| !mask.contains(&false))
        .expect("the chain did not recover");

    // Check: the slow call succeeded.
    let outcome = rpc.wait_tx_final(&call);
    assert!(outcome["status"].get("SuccessValue").is_some(), "{outcome}");
}

/// Follows the node's head block by block until the chunk mask of a block matches `condition`,
/// up to `last_height`. Returns the height of that block.
fn wait_for_block(
    node: &Node,
    last_height: u64,
    condition: impl Fn(&[bool]) -> bool,
) -> Option<u64> {
    let mut seen: Option<CryptoHash> = None;
    loop {
        let header = node.rpc("block", json!({ "finality": "optimistic" }))["header"].clone();
        let hash: CryptoHash = header["hash"].as_str().unwrap().parse().unwrap();
        let height = header["height"].as_u64().unwrap();
        if seen != Some(hash) {
            seen = Some(hash);
            let mask: Vec<bool> = serde_json::from_value(header["chunk_mask"].clone()).unwrap();
            if condition(&mask) {
                return Some(height);
            }
            if height >= last_height {
                return None;
            }
        }
        sleep(Duration::milliseconds(100));
    }
}
