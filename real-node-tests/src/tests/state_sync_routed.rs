use crate::cluster::{ClusterBuilder, Node, wait_for};
use near_chain_configs::TrackedShardsConfig;
use near_primitives::action::{Action, TransferAction};
use near_primitives::num_rational::Rational32;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, Nonce};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::Duration;

/// Two validators and two observers run for several epochs. Then a third observer starts that
/// both validators blacklist, so it has to state sync through the observers. Transfers between
/// `test0` and `test1` keep going the whole time.
#[ignore_spice(
    "TODO(spice-test): the late node does not catch up through the observers; it stayed at genesis in one run, and in another its head advanced but the block RPC never reached the target height"
)]
#[test]
fn ultra_slow_test_state_sync_routed() {
    // Setup: validators `test0` and `test1`, observers `test2` and `test3`, and the late observer
    // `test4`. With a zero gas price and no inflation, balances change only by the transfers.
    let start_late_node_at = 115;
    let mut cluster = ClusterBuilder::new()
        .validators(2)
        .non_validators(3)
        .epoch_length(10)
        .genesis(|genesis| {
            genesis.config.min_gas_price = Balance::ZERO;
            genesis.config.max_inflation_rate = Rational32::new(0, 1);
            genesis.config.block_producer_kickout_threshold = 80;
        })
        .config(|config| {
            config.tracked_shards_config = Some(TrackedShardsConfig::AllShards);
            config.consensus.state_sync_p2p_timeout = near_async::time::Duration::milliseconds(500);
            // With short test epochs, the default of 100 puts the trigger past the last block a
            // node in state sync can verify.
            config.state_sync.get_or_insert_with(Default::default).stale_sync_hash_threshold = 5;
        })
        .build();
    let addr = |index: usize| cluster.nodes[index].network_socket_addr().to_string();
    let (validator0, validator1, late) = (addr(0), addr(1), addr(4));
    for index in [0, 1] {
        cluster.nodes[index].update_config(|config| config.network.blacklist = vec![late.clone()]);
    }
    cluster.nodes[4]
        .update_config(|config| config.network.blacklist = vec![validator0, validator1]);
    // Every node boots from the first observer, since the validators blacklist the late node.
    let boot_node = cluster.nodes[2].public_addr.clone();
    for index in [3, 0, 1, 4] {
        cluster.nodes[index].set_boot_node(boot_node.clone());
    }
    for index in [2, 3, 0, 1] {
        cluster.nodes[index].start();
    }
    let signers = [cluster.nodes[0].signer(), cluster.nodes[1].signer()];
    let mut transfers =
        Transfers { expected_balances: balances(&cluster.nodes[0]), next_nonce: 2, step: 0 };

    // Apply: until height 115, send three more transfers whenever the earlier ones are done.
    let boot = &cluster.nodes[2];
    let mut sent = 0;
    while boot.head_height() < start_late_node_at {
        if balances(&cluster.nodes[0]) == transfers.expected_balances {
            transfers.send(&cluster.nodes[0], &signers, boot);
            sent += 1;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    let observed_height = boot.head_height();
    boot.wait_for_height(observed_height + 5, Duration::from_secs(30));
    assert_eq!(balances(&cluster.nodes[0]), transfers.expected_balances);
    assert!(sent > 1, "sent {sent} rounds of transfers");

    // Apply: start the late node, and keep sending transfers while it catches up. It may restart
    // its own process during state sync, so its RPC can be down for a moment.
    cluster.nodes[4].start();
    let (boot, late_node) = (&cluster.nodes[2], &cluster.nodes[4]);
    wait_for(Duration::from_secs(300), || {
        if balances(&cluster.nodes[0]) == transfers.expected_balances {
            transfers.send(&cluster.nodes[0], &signers, boot);
        }
        std::thread::sleep(Duration::from_millis(100));
        head_height(late_node).is_some_and(|height| height >= observed_height)
    });

    // Check: the late node's head is a block the boot node has kept.
    let catch_up_height = late_node.head_height();
    boot.wait_for_height(catch_up_height, Duration::from_secs(60));
    assert!(kept_heights(boot).contains(&catch_up_height), "{catch_up_height} not kept");

    // Check: the late node is connected to the two observers.
    wait_for(Duration::from_secs(60), || tier2_connections(late_node) == 2);

    // Check: both a validator and the late node reach the expected balances.
    wait_for(Duration::from_secs(60), || {
        balances(&cluster.nodes[0]) == transfers.expected_balances
    });
    wait_for(Duration::from_secs(60), || balances(late_node) == transfers.expected_balances);
}

/// Transfers between `test0` and `test1`, and the balances they should lead to.
struct Transfers {
    expected_balances: [Balance; 2],
    next_nonce: Nonce,
    step: u64,
}

impl Transfers {
    /// Sends three transfers through `via`, with amounts in 0..=500 yoctoNEAR.
    fn send(&mut self, via: &Node, signers: &[near_crypto::Signer; 2], head: &Node) {
        let block_hash = head.head_hash();
        for _ in 0..3 {
            self.step += 1;
            let from = (self.step % 2) as usize;
            let to = 1 - from;
            let amount = Balance::from_yoctonear((self.step * 37 % 501) as u128);
            let tx = SignedTransaction::from_actions(
                self.next_nonce,
                signers[from].get_account_id(),
                signers[to].get_account_id(),
                &signers[from],
                vec![Action::Transfer(TransferAction { deposit: amount })],
                block_hash,
            );
            via.send_tx_async(&tx);
            self.expected_balances[from] =
                self.expected_balances[from].checked_sub(amount).unwrap();
            self.expected_balances[to] = self.expected_balances[to].checked_add(amount).unwrap();
            self.next_nonce += 1;
        }
    }
}

/// `amount + locked` of `test0` and `test1`, as `node` sees them.
fn balances(node: &Node) -> [Balance; 2] {
    ["test0", "test1"].map(|account_id| {
        let account = node.rpc(
            "query",
            json!({ "request_type": "view_account", "finality": "optimistic", "account_id": account_id }),
        );
        let amount = |key: &str| account[key].as_str().unwrap().parse::<u128>().unwrap();
        Balance::from_yoctonear(amount("amount") + amount("locked"))
    })
}

fn head_height(node: &Node) -> Option<u64> {
    let block = node.try_rpc("block", json!({ "finality": "optimistic" })).ok()?;
    block["header"]["height"].as_u64()
}

/// The heights of the blocks `node` still has, walking back from its head until GC removed one.
fn kept_heights(node: &Node) -> HashSet<u64> {
    let mut heights = HashSet::new();
    let mut block_id: Value =
        node.rpc("block", json!({ "finality": "optimistic" }))["header"]["hash"].clone();
    while let Ok(block) = node.try_rpc("block", json!({ "block_id": block_id })) {
        heights.insert(block["header"]["height"].as_u64().unwrap());
        block_id = block["header"]["prev_hash"].clone();
    }
    heights
}

/// The number of tier 2 peer connections, from the `near_peer_connections` metric.
fn tier2_connections(node: &Node) -> u64 {
    node.metrics()
        .lines()
        .filter(|line| line.starts_with("near_peer_connections{") && line.contains("tier=\"T2\""))
        .map(|line| line.rsplit_once(' ').unwrap().1.parse::<f64>().unwrap() as u64)
        .sum()
}
