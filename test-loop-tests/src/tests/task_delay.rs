use crate::setup::builder::TestLoopBuilder;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_chain_configs::{DumpConfig, ExternalStorageLocation};
use near_o11y::testonly::init_test_logger;

/// `TestLoopBuilder::task_delay_fn` delays the start of the futures a node spawns.
#[test]
fn test_task_delay_applies_to_futures() {
    init_test_logger();
    const EPOCH_LENGTH: u64 = 10;
    const DUMP_DELAY: Duration = Duration::seconds(30);

    let dump_dir = tempfile::tempdir().unwrap();
    let root_dir = dump_dir.path().to_path_buf();
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .epoch_length(EPOCH_LENGTH)
        .config_modifier(move |config, _| {
            config.state_sync.dump = Some(DumpConfig {
                location: ExternalStorageLocation::Filesystem { root_dir: root_dir.clone() },
                restart_dump_for_shards: None,
                iteration_delay: Some(Duration::seconds(1)),
                credentials_file: None,
            });
        })
        .task_delay_fn(|_, task_name| (task_name == "state_sync_dump").then_some(DUMP_DELAY))
        // The delay starts when the node is created, which is before the warmup.
        .skip_warmup()
        .build();
    let start_time = env.test_loop.clock().now();

    // Enough for the dumper to start on an epoch if it was running.
    env.validator_runner().run_until_head_height(3 * EPOCH_LENGTH);
    assert!(env.test_loop.clock().now() - start_time < DUMP_DELAY);
    let is_dump_started = |node: &TestLoopNode<'_>| {
        node.client().chain.chain_store().iter_state_sync_dump_progress().next().is_some()
    };
    assert!(!is_dump_started(&env.validator()));

    env.validator_runner().run_until(|node| is_dump_started(node), DUMP_DELAY);
    assert!(env.test_loop.clock().now() - start_time >= DUMP_DELAY);
}
