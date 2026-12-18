use crate::cluster::ClusterBuilder;
use near_async::time::{Duration, Instant};
use near_chain_configs::TrackedShardsConfig;
use serde_json::json;
use std::collections::{HashMap, HashSet};

#[test]
fn ultra_slow_test_block_production() {
    // Setup: four validators that track all four shards.
    let epoch_length = 20;
    let target_height = epoch_length * 5;
    let cluster = ClusterBuilder::new()
        .validators(4)
        .shards(4)
        .epoch_length(epoch_length)
        .genesis(|genesis| {
            genesis.config.block_producer_kickout_threshold = 60;
            genesis.config.chunk_producer_kickout_threshold = 60;
        })
        .config(|config| config.tracked_shards_config = Some(TrackedShardsConfig::AllShards))
        .start();

    // Apply and check: poll every node's head until one reaches the target height. All nodes
    // agree on the block at each height, and no node falls more than two heights behind the
    // newest height that every pair of nodes has both seen.
    let started = Instant::now();
    let mut hash_at_height: HashMap<u64, String> = HashMap::new();
    let mut seen_heights = vec![HashSet::new(); cluster.nodes.len()];
    let mut last_common = vec![vec![0; cluster.nodes.len()]; cluster.nodes.len()];
    let min_common =
        |last_common: &Vec<Vec<u64>>| last_common.iter().flatten().copied().min().unwrap();
    let mut max_height = 0;
    while max_height < target_height {
        assert!(started.elapsed() < Duration::seconds(150), "too slow: height {max_height}");
        for (index, node) in cluster.nodes.iter().enumerate() {
            let header = &node.rpc("block", json!({ "finality": "optimistic" }))["header"];
            let height = header["height"].as_u64().unwrap();
            let hash = header["hash"].as_str().unwrap().to_string();
            max_height = max_height.max(height);
            let expected_hash = hash_at_height.entry(height).or_insert_with(|| hash.clone());
            assert_eq!(*expected_hash, hash, "two blocks at height {height}");

            seen_heights[index].insert(height);
            for other in 0..cluster.nodes.len() {
                if seen_heights[other].contains(&height) {
                    last_common[index][other] = height;
                    last_common[other][index] = height;
                }
            }
            // Until every node was queried once, some pairs have no common height yet.
            if min_common(&last_common) > 0 {
                assert!(
                    min_common(&last_common) + 2 >= height,
                    "a node fell behind: {seen_heights:?}"
                );
            }
        }
    }
    assert!(min_common(&last_common) + 2 >= target_height, "a node fell behind: {seen_heights:?}");

    // Check: the doomslug final and the final blocks are close to the head.
    let node = &cluster.nodes[0];
    for finality in ["near-final", "final"] {
        let height = node.rpc("block", json!({ "finality": finality }))["header"]["height"]
            .as_u64()
            .unwrap();
        assert!(height >= target_height - 10, "{finality} block at {height}");
    }
}
