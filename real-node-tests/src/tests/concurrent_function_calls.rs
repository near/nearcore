use crate::cluster::{ClusterBuilder, test_contract};
use near_chain_configs::TrackedShardsConfig;
use near_primitives::action::{Action, FunctionCallAction};
use near_primitives::serialize::to_base64;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, Gas};
use serde_json::json;

#[test]
fn ultra_slow_test_concurrent_function_calls() {
    // Setup: four validators and an observer that tracks all four shards. The test contract is
    // deployed on `test0`, and holds key `i` with value `i` for `i` in 0..10.
    let cluster = ClusterBuilder::new()
        .validators(4)
        .non_validators(1)
        .shards(4)
        .epoch_length(10)
        .genesis(|genesis| genesis.config.block_producer_kickout_threshold = 80)
        .node_config(4, |config| {
            config.tracked_shards_config = Some(TrackedShardsConfig::AllShards)
        })
        .start();
    let observer = &cluster.nodes[4];
    let signer = cluster.nodes[0].signer();
    let contract = cluster.nodes[0].account_id();
    let deploy = SignedTransaction::deploy_contract(
        observer.next_nonce(&signer),
        &contract,
        test_contract("backwards_compatible_rs_contract.wasm"),
        &signer,
        observer.head_hash(),
    );
    cluster.nodes[0].send_tx_and_wait(&deploy);
    for i in 0..10u64 {
        let mut key_value = i.to_le_bytes().to_vec();
        key_value.extend(i.to_le_bytes());
        let write = SignedTransaction::from_actions(
            observer.next_nonce(&signer),
            contract.clone(),
            contract.clone(),
            &signer,
            vec![Action::FunctionCall(Box::new(FunctionCallAction {
                method_name: "write_key_value".to_string(),
                args: key_value,
                gas: Gas::from_teragas(10),
                deposit: Balance::from_yoctonear(100_000_000_000),
            }))],
            observer.head_hash(),
        );
        // Sent through another node, which forwards it. Waiting on that node fails while it does
        // not track the contract's shard, so the observer waits instead.
        cluster.nodes[1].send_tx_async(&write);
        let outcome = observer.wait_tx_final(&write);
        assert!(outcome["status"].get("SuccessValue").is_some(), "{outcome}");
    }

    // Apply and check: six threads at once each read 100 values from the observer, and every
    // read returns the value written for its key.
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                for i in 0..100u64 {
                    let key = i % 10;
                    let result = observer.rpc(
                        "query",
                        json!({
                            "request_type": "call_function",
                            "finality": "optimistic",
                            "account_id": contract,
                            "method_name": "read_value",
                            "args_base64": to_base64(&key.to_le_bytes()),
                        }),
                    );
                    let bytes: Vec<u8> = serde_json::from_value(result["result"].clone()).unwrap();
                    assert_eq!(u64::from_le_bytes(bytes.try_into().unwrap()), key);
                }
            });
        }
    });
}
