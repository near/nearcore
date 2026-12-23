# Integration tests

## TestLoopEnv

`TestLoopEnv` is a framework that enables writing multi-node tests for NEAR protocol components. It simulates an entire blockchain environment within a single test, allowing for synchronous testing of complex scenarios.

This framework is an attempt to achieve the best of all our previous frameworks, to make tests powerful, deterministic and easy to write and understand. The core test loop framework is in `core/async/src/test_loop/mod.rs`.

## Directory structure

- `src/setup/` — builder, environment, node setup, drop conditions
- `src/utils/` — shared helpers (account creation, network simulation, etc.)
- `src/examples/` — **start here** — minimal self-contained examples demonstrating the API
- `src/tests/` — full integration tests

## Features

The crate builds only with `--features test_features` (see `src/lib.rs`). Use
test hooks such as adversarial messages and `test_only_*` methods directly. Do
not gate code in this crate with `#[cfg(feature = "test_features")]`.

A test that does not run under SPICE has `#[ignore_spice("<reason>")]` above `#[test]`.
The reason starts with a label:

- `TODO(spice-test)` if it should run once SPICE supports it. Add `: <what is missing>`
  when known, for example `#[ignore_spice("TODO(spice-test): <what is missing>")]`.
- `intentional: <reason>` if SPICE does not apply to it. A test that pins a protocol version
  before SPICE uses `#[ignore_spice("intentional: pins pre-spice version")]`.

The macro rejects any other reason. `cargo test` prints the reason, and
`git grep '"intentional: '` lists the intended ones.

Do not return early from a test on the SPICE feature instead: it would pass without running.
A SPICE-only test uses `#[spice_only_test]` in place of `#[test]`. A test helper that should
do nothing in one of the two builds needs `// spice-return-ok: <reason>` right above its
`if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION)`. `scripts/check_spice_ignores.py`
checks these rules in CI.

Here's a step-by-step guide on how to create a test.

## 1. Build the environment

`TestLoopBuilder` provides a high-level API for setting up the test environment.
See `src/examples/setup.rs` for a full set of setup examples.

The simplest setup uses all defaults (one validator, one shard, no RPC):

```rust
let mut env = TestLoopBuilder::new().build();
```

`build()` automatically warms up the chain (advances a few blocks), so tests don't start on heights where blocks may be missing chunks or approvals. Use `.skip_warmup()` if you need to observe behavior starting from genesis, or `.delay_warmup()` if you need to configure the environment between `build()` and an explicit `env.warmup()` call.

Configure topology with `.validators()`, `.num_shards()`, and `.enable_rpc()`:

```rust
let mut env = TestLoopBuilder::new()
    .validators(2, 1)  // 2 block+chunk producers, 1 chunk-only validator
    .num_shards(2)
    .enable_rpc()
    .build();
```

Use `.rpc_config()` to configure RPC endpoints for the test nodes. For example,
opt in to the indexer RPC while leaving the other RPC settings at their defaults:

```rust
use near_jsonrpc::RpcConfig;

let mut env = TestLoopBuilder::new()
    .enable_rpc()
    .rpc_config(RpcConfig { enable_indexer_rpc: true, ..RpcConfig::default() })
    .build();
```

Add user accounts and override genesis parameters as needed:

```rust
let mut env = TestLoopBuilder::new()
    .add_user_account(&user_account, Balance::from_near(10))
    .epoch_length(10)
    .gas_limit(Gas::from_teragas(300))
    .protocol_version(PROTOCOL_VERSION - 1)
    .build();
```

Other available genesis overrides: `genesis_height`, `transaction_validity_period`, `max_inflation_rate`, `minimum_stake_ratio`, `gas_prices`, `gas_price_adjustment_rate`.

### Manual genesis setup

DO NOT USE `.genesis()`/`.clients()` unless you need direct access to the genesis object before passing it to the builder (e.g. to derive epoch configs from it). See `resharding_example_test` for such a case.

```rust
let validators_spec = create_validators_spec(1, 0);
let clients = validators_spec_clients(&validators_spec);
let genesis = TestLoopBuilder::new_genesis_builder()
    .validators_spec(validators_spec)
    .build();
let mut env = TestLoopBuilder::new()
    .genesis(genesis)
    .clients(clients)
    .build();
```

## 2. Trigger and execute events

`TestLoopEnv` provides two main abstractions for interacting with nodes:

- **`TestLoopNode`** — read-only access to a node's state (head, client, store, runtime queries). Holds `&TestLoopData`, so accessors like `env.node()` take `&self` and multiple nodes can be held simultaneously.
- **`TestLoopNodeMut`** — mutable access to a node for operations like `client_actor()` or `view_client_actor()`. Holds `&mut TestLoopData`.
- **`NodeRunner`** — drives the test loop forward while observing a specific node (run until a condition, produce blocks, execute transactions).

Convenience accessors on `TestLoopEnv`:

| Accessor | Returns | Selects |
|---|---|---|
| `env.validator()` / `env.validator_runner()` | `TestLoopNode` / `NodeRunner` | First validator (index 0) |
| `env.rpc_node()` / `env.rpc_runner()` | `TestLoopNode` / `NodeRunner` | The RPC node |
| `env.node(i)` / `env.node_runner(i)` | `TestLoopNode` / `NodeRunner` | Node at index `i` |
| `env.node_for_account(id)` / `env.runner_for_account(id)` | `TestLoopNode` / `NodeRunner` | Node with given account id |

Mutable node access is available via `_mut()` variants (`env.validator_mut()`, `env.node_mut(i)`, etc.) which return `TestLoopNodeMut`:

```rust
// Access ClientActor for adversarial testing.
env.validator_mut().client_actor().adv_produce_blocks_on(3, true, height_selection);
```

Example usage:

```rust
// Execute a transaction via the RPC node.
env.rpc_runner().run_tx(tx, Duration::seconds(5));

// Wait for the validator to reach a certain height.
env.validator_runner().run_until_head_height(10);
```

`NodeRunner::run_until` can be used to progress the blockchain until a condition is met. The condition closure receives a `&TestLoopNode` for the associated node:

```rust
env.validator_runner().run_until(
    |node| node.head().epoch_id == expected_epoch_id,
    Duration::seconds(20),
);
```

Note: The time here is not actual real-world time. `TestLoopEnv` simulates the clock to ensure high speed and reproducibility of test results. This allows tests to run quickly while still accurately modeling time-dependent blockchain behavior.

## 3. Assert expected outcomes

Verify that the test produced the expected results.

```rust
let account = env.validator().view_account_query(&account_id).unwrap();
assert_eq!(account.amount, Balance::from_near(42));
```

The test environment shuts down automatically when dropped (with a 30-second default timeout).

## Examples

The `src/examples/` directory contains minimal self-contained tests demonstrating key API patterns. These are the best starting point for writing new tests.

| Example | Demonstrates |
|---|---|
| `basic.rs` | Token transfer, contract deploy & call, account create & delete, JSON-RPC queries |
| `setup.rs` | Builder API: defaults, validators, shards, user accounts, genesis overrides, manual setup |
| `node_lifecycle.rs` | Killing/restarting a node, adding a new node to a running cluster |
| `archival.rs` | Archival node with cold storage |
| `gas_limit.rs` | Gas limit behavior verification |
| `delayed_receipts.rs` | Creating and observing delayed receipts |
| `network_rules.rs` | Dropping, observing, delaying and holding back the requests a node sends or receives |
| `missing_chunk.rs` | Triggering missing chunks using adversarial messages |
| `validator_rotation.rs` | Validator rotation across epochs |
| `resharding.rs` | Dynamic resharding (manual genesis setup) |

## Advanced features

### Node lifecycle

Nodes can be killed and restarted to test recovery scenarios, or new nodes can be added to a running cluster. See `src/examples/node_lifecycle.rs` for full examples.

```rust
// Kill a node and restart it later.
let killed_state = env.kill_node(&identifier);
// ... run other nodes ...
env.restart_node(&new_identifier, killed_state);

// Add a brand new non-validator node.
let new_node_state = env.node_state_builder().account_id(&new_account_id).build();
env.add_node(identifier, new_node_state);
```

### Network rules

A rule drops or observes the requests that match a `NetworkRequestsMatcher` until its
`RuleHandle` is removed. Rules are added through `env.node_network(idx)` or
`env.node_network_for_account(&account_id)`. They are keyed by account, so they survive a node
restart. See `src/setup/network_rules.rs`.

| Method | Applies to |
| --- | --- |
| `drop_messages` / `observe_messages` | what the node sends, once per request |
| `drop_incoming` / `observe_incoming` | what reaches the node, once per sender |
| `drop_messages_to(&to, ..)` | what the node sends `to` alone |
| `disconnect(&peers)` | everything between the node and `peers`, both ways, answers included |

```rust
let rule = env.node_network(2).drop_messages(NetworkRequestsMatcher::new(|request| {
    matches!(request, NetworkRequests::ChunkEndorsement(..))
}));
env.node_runner(0).run_for_number_of_blocks(5);
assert!(rule.matched() > 0);
rule.remove();

// Delay node 1's approvals by a second: observe, then drop, then re-send the copy.
let sender = env.node_network(1).sender();
env.node_network(1).observe_messages(approvals(), move |request| {
    sender.send_after(request.clone(), Duration::seconds(1))
});
env.node_network(1).drop_messages(approvals());
```

- Rules run in the order they were added: an observer added before a drop sees what it drops.
- A rule never delays or holds a request. A test drops it and sends a copy later with
  `node_network(i).sender()`, which sends as the node past its outgoing rules, through the
  delivery rules of the recipients. The re-sent request gets no answer, so a state sync request
  can't be delayed this way.
- Neither incoming rules nor `drop_messages_to` affect the other recipients of a broadcast.
- Dropping a block broadcast does not keep the block from the network: peers can still
  fetch it by hash. To keep peers from fetching it, a test also drops the `BlockRequest`s for it.
- `env.add_drop_condition` returns one handle for a drop condition on every account,
  including nodes added later.
- `register_override_handler` is still available for tests that deliver messages
  themselves.

### Block observers

`env.on_each_block` registers code that runs once per new head height of one node, after a test loop event. Use it for checks or traffic that must run on each new block, next to the linear steps of the test body.

```rust
env.on_each_block(BlockSource::SlowestNode, move |block| {
    let chunk_mask = block.observed_node.head_block().header().chunk_mask().to_vec();
    assert!(chunk_mask.iter().all(|chunk_included| *chunk_included), "missing chunk at #{}", block.height());
    ControlFlow::Continue(())
});
env.validator_runner().run_for_number_of_blocks(5);
```

- `BlockSource::SlowestNode` follows the first live node with the lowest head height, skipping nodes the test loop has denylisted, like killed ones. `BlockSource::Node(identifier)` follows the node with that identifier. The selection compares heights only, so on a fork the other nodes may not have the selected block.
- The observer gets an `ObservedBlock` with `observed_node`, `nodes` (all nodes), `node(identifier)` and `height()`.
- A `BlockSource::Node` observer stays with the node it was registered on: after a restart, register it again on the new identifier.
- Returning `ControlFlow::Break(())` removes the observer.
- An observer is called when its source node's head height differs from the height at its previous call, so a new block at the same height does not call it again. The height is kept per observer, across runners.
- Observers run in registration order after each test loop event, however the loop is run (`env.test_loop.run_*` too), so before a runner checks its stop condition. They do not run once the env shuts down.

See `src/tests/block_observers.rs` for the behavior these rules describe.

## Utilities

### Transaction helpers

`TestLoopNode` provides `tx_*` methods that build signed transactions, automatically resolving the nonce, block hash, and test signer. Instead of:

```rust
let signer = create_user_test_signer(&sender);
let nonce = get_next_nonce(&env.test_loop.data, &env.node_datas, &sender);
let block_hash = env.rpc_node().head().last_block_hash;
let tx = SignedTransaction::send_money(nonce, sender.clone(), receiver.clone(), &signer, amount, block_hash);
```

Write:

```rust
let tx = env.rpc_node().tx_send_money(&sender, &receiver, amount);
```

Available methods:

| Method | Description |
|---|---|
| `tx_send_money(sender, receiver, amount)` | Transfer tokens |
| `tx_deploy_contract(account, code)` | Deploy contract code |
| `tx_deploy_test_contract(account)` | Deploy the standard test contract |
| `tx_call(sender, contract, method, args, deposit, gas)` | Call a contract method |
| `tx_create_account(originator, new_account, amount)` | Create a sub-account |
| `tx_delete_account(account, beneficiary)` | Delete an account |
| `tx_from_actions(signer, receiver, actions)` | Build from raw actions |

The `tx_*` helpers automatically track nonces, so multiple transactions for the same signer can be created without waiting for processing in between. For advanced use cases, `get_next_nonce` is also available.

### Account helpers

`src/utils/account.rs` provides various utilities for creating account IDs.
Use `create_account_id` instead of manual parsing:

```rust
// Good:
let user = create_account_id("user");

// Avoid:
let user: AccountId = "user".parse().unwrap();
```

## Migration

For historical context, there are multiple existing ways for writing such tests. The following list presents these methods in order of their development:

* `setup_mock_all_validators(...)` - very powerful, spawns all actors required for multi-node chain to operate and supports network communication among them. However, very hard to understand, uses a lot of resources and almost not maintained.
* pytest - quite powerful as well, spawns actual nodes in Python and uses exposed RPC handlers to test different behavior. Quite obsolete as well, exposed to flakiness.
* different environments spawning clients: `TestEnv`, `TestReshardingEnv`, etc. Good middle ground for testing specific features, but doesn't test actual network behavior. Modifications like forcing skipping chunks require a lot of manual intervention.

If test became problematic, it is encouraged to migrate it to `TestLoopEnv`. However, it would be _extremely_ hard to migrate the logic precisely. Instead, migrate tests only if they make sense to you and their current implementation became a huge burden. We hope that reproducing such logic in `TestLoopEnv` is much easier.

Enjoy!
