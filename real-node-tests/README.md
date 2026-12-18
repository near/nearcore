# Real node tests

These tests run real `neard` processes on one machine and talk to them through JSON-RPC and
the `neard` command line. Use them for what test-loop cannot simulate: the network stack,
threads, wall-clock time, process restarts, config reloads and `neard` subcommands. For
protocol logic, write a test-loop test (`test-loop-tests/README.md`), which is faster and
deterministic.

## Running a test

The tests start a `neard` binary that is built separately. Build it with the same features
as the tests, so the protocol and the config types match:

```sh
cargo build --profile dev-release -p neard --features test_features
NEARD_PATH=$PWD/target/dev-release/neard \
  cargo test --profile dev-release -p real-node-tests --features test_features \
  -- tests::block_production --nocapture
```

For SPICE, add `nightly,protocol_feature_spice` to both feature lists. Without `NEARD_PATH`,
the tests use `target/debug/neard`, where nayduck builds it.

Test names start with `ultra_slow_test_`, so `cargo nextest` skips them. Nayduck runs them
from `nightly/expensive.txt`, with one line per feature set: plain, `nightly`, and
`nightly,protocol_feature_spice`.

A test that does not run under SPICE has `#[ignore_spice("<reason>")]` above `#[test]`, with
the reasons that `test-loop-tests/README.md` describes. Its SPICE line stays in the list.

## Writing a test

`ClusterBuilder` creates the node homes with `neard localnet`. Node `i` has account
`test{i}`; the validators come first. Change the genesis and the configs through the nearcore
types:

```rust
let cluster = ClusterBuilder::new()
    .validators(2)
    .non_validators(1)
    .epoch_length(10)
    .genesis(|genesis| genesis.config.block_producer_kickout_threshold = 80)
    .config(|config| config.tracked_shards_config = Some(TrackedShardsConfig::AllShards))
    .node_config(2, |config| config.archive = true)
    .start();
```

Use `build()` in place of `start()` to change the nodes before they start, and start them in
your own order with `Node::start`.

`Node` has the calls most tests need:

- Views: `head`, `block`, `view_account`, `call_function`, `status`. For any other JSON-RPC
  method use `call`, for example `node.call(|client| client.validators(None))`.
- Transactions: `tx_send_money`, `tx_call`, `tx_deploy_contract`, `tx_create_account` and
  `tx_delete_account` build a signed transaction. The nonce comes from a cache that all nodes
  of the cluster share, so transactions sent before earlier ones land still get distinct
  nonces. `run_tx` sends one and asserts success, `execute_tx` returns its outcome, and
  `send_tx_async` does not wait.
- Processes: `kill`, `start`, `restart`, `reload_config` (`SIGHUP`), `update_config` and
  `run_neard` for a subcommand.

Waits take a timeout in wall-clock time: `node.wait_for_height(height, timeout)` and
`wait_for(timeout, condition)`. Blocks take about 0.6 seconds; faster block production makes
most tests flaky on one machine.

## When a test fails

The cluster kills its nodes, prints the last 30 lines of each node's log, and keeps the node
homes in a temporary directory, whose path it prints. On Linux, a node also dies when the
test thread that started it exits, so a test killed at its timeout leaves no `neard` behind.
