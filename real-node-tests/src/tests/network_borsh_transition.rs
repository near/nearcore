use crate::cluster::{Cluster, ClusterBuilder};
use near_async::time::Duration;
use near_network::config::{ConnectionEncoding, SignedStructFormat};
use nearcore::config::Config;
use serde_json::json;

/// The protobuf to borsh transition spans four releases, see `NetworkTransitionConfig`. Each is
/// simulated on the current binary by its `(connection_encoding, signed_struct_format)`.
const RELEASE_2_14: (ConnectionEncoding, SignedStructFormat) =
    (ConnectionEncoding::ProtobufOnly, SignedStructFormat::ProtobufOnly);
const RELEASE_2_15: (ConnectionEncoding, SignedStructFormat) =
    (ConnectionEncoding::PreferBorsh, SignedStructFormat::AcceptBorsh);
const RELEASE_2_16: (ConnectionEncoding, SignedStructFormat) =
    (ConnectionEncoding::BorshOnly, SignedStructFormat::SendBorsh);
const RELEASE_2_17: (ConnectionEncoding, SignedStructFormat) =
    (ConnectionEncoding::BorshOnly, SignedStructFormat::BorshOnly);

/// The transition can be rolled out without interrupting the network: after each node restarts
/// with the next release, the cluster keeps producing blocks and every node stays connected to
/// every other node.
#[test]
fn ultra_slow_test_network_borsh_transition() {
    // Setup: three validators on release 2.14.
    let mut cluster =
        ClusterBuilder::new().validators(3).shards(3).config(set_release(RELEASE_2_14)).start();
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
            node.update_config(set_release(release));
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

fn set_release(
    (connection_encoding, signed_struct_format): (ConnectionEncoding, SignedStructFormat),
) -> impl Fn(&mut Config) {
    move |config| {
        let overrides = &mut config.network.experimental.network_config_overrides;
        overrides.connection_encoding = Some(connection_encoding);
        overrides.signed_struct_format = Some(signed_struct_format);
    }
}

fn max_height(cluster: &Cluster) -> u64 {
    cluster.nodes.iter().map(|node| node.head_height()).max().unwrap()
}

fn wait_for_all_blocks(cluster: &Cluster, height: u64) {
    for node in &cluster.nodes {
        node.wait_for_height(height, Duration::seconds(60));
    }
}

/// Waits until every node is connected to every other node.
fn wait_for_all_peers(cluster: &Cluster) {
    let others = cluster.nodes.len() as u64 - 1;
    crate::cluster::wait_for(Duration::seconds(60), || {
        cluster.nodes.iter().all(|node| {
            node.rpc("network_info", json!({}))["num_active_peers"].as_u64().unwrap() >= others
        })
    });
}
