use crate::cluster::{Cluster, ClusterBuilder};
use serde_json::{Value, json};
use std::time::Duration;

/// The protobuf to borsh transition spans four releases, see `NetworkTransitionConfig`. Each is
/// simulated on the current binary by its `(connection_encoding, signed_struct_format)`.
const RELEASE_2_14: (&str, &str) = ("ProtobufOnly", "ProtobufOnly");
const RELEASE_2_15: (&str, &str) = ("PreferBorsh", "AcceptBorsh");
const RELEASE_2_16: (&str, &str) = ("BorshOnly", "SendBorsh");
const RELEASE_2_17: (&str, &str) = ("BorshOnly", "BorshOnly");

/// The transition can be rolled out without interrupting the network: after each node restarts
/// with the next release, the cluster keeps producing blocks and every node stays connected to
/// every other node.
#[test]
fn ultra_slow_test_network_borsh_transition() {
    // Setup: three validators on release 2.14.
    let mut cluster =
        ClusterBuilder::new().validators(3).shards(3).config(network_config(RELEASE_2_14)).start();
    wait_for_all_blocks(&cluster, 10);
    wait_for_all_peers(&cluster);

    // Apply and check: upgrade to each next release, one node at a time.
    for release in [RELEASE_2_15, RELEASE_2_16, RELEASE_2_17] {
        for index in 0..cluster.nodes.len() {
            let target = max_height(&cluster) + 2;
            // A node that stays up is the restarted node's boot node.
            let boot_node = cluster.nodes[(index + 1) % cluster.nodes.len()].public_addr.clone();
            let node = &mut cluster.nodes[index];
            node.kill();
            node.update_config(network_config(release));
            node.set_boot_node(boot_node);
            node.start();
            wait_for_all_blocks(&cluster, target);
            wait_for_all_peers(&cluster);
        }
    }

    // Check: the cluster is still healthy after the whole transition.
    let target = max_height(&cluster) + 10;
    wait_for_all_blocks(&cluster, target);
    wait_for_all_peers(&cluster);
}

fn network_config((connection_encoding, signed_struct_format): (&str, &str)) -> Value {
    json!({
        "network": {
            "experimental": {
                "network_config_overrides": {
                    "connection_encoding": connection_encoding,
                    "signed_struct_format": signed_struct_format,
                },
            },
        },
    })
}

fn max_height(cluster: &Cluster) -> u64 {
    cluster.nodes.iter().map(|node| node.head_height()).max().unwrap()
}

fn wait_for_all_blocks(cluster: &Cluster, height: u64) {
    for node in &cluster.nodes {
        node.wait_for_height(height, Duration::from_secs(60));
    }
}

/// Waits until every node is connected to every other node.
fn wait_for_all_peers(cluster: &Cluster) {
    let others = cluster.nodes.len() as u64 - 1;
    crate::cluster::wait_for(Duration::from_secs(60), || {
        cluster.nodes.iter().all(|node| {
            node.rpc("network_info", json!({}))["num_active_peers"].as_u64().unwrap() >= others
        })
    });
}
