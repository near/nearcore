//! Test that the compiled-contract cache is warmed during the epoch
//! preceding a protocol upgrade that changes the cache-key signature.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::utils::account::create_account_id;
use crate::utils::contract_distribution::assert_all_chunk_endorsements_received;
use crate::utils::node::TestLoopNode;
use crate::utils::transactions::make_accounts;
use near_async::time::Duration;
use near_chain_configs::test_genesis::ValidatorsSpec;
use near_o11y::testonly::init_test_logger;
use near_parameters::RuntimeConfigStore;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::types::Balance;
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::version::{MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION};
use std::sync::Arc;

/// Deploy and call a contract during a pre-upgrade epoch, then assert the
/// deployed contract's compiled artifact is already present in the on-disk
/// cache under the *new* protocol's `wasm_config`. The only mechanism that
/// could have populated that entry by this point is warming during the
/// pre-upgrade epoch.
#[test]
fn slow_test_cache_warming_across_vm_config_change() {
    init_test_logger();

    let runtime_config_store = RuntimeConfigStore::new();
    // Exercise the latest real VM transition supported by this build, rather
    // than injecting a config change at a version with no consensus generation bump.
    let new_protocol = runtime_config_store.vm_generation(PROTOCOL_VERSION).0;
    assert!(new_protocol > MIN_SUPPORTED_PROTOCOL_VERSION);
    let old_protocol = new_protocol - 1;
    let epoch_length = 10;
    let user = create_account_id("user");

    // The real config transition must change the cache key to trigger warming.
    assert_ne!(
        runtime_config_store.get_config(old_protocol).wasm_config.non_crypto_hash(),
        runtime_config_store.get_config(new_protocol).wasm_config.non_crypto_hash(),
    );
    let protocol_upgrade_schedule = ProtocolUpgradeVotingSchedule::new_immediate(new_protocol);

    let mut env = TestLoopBuilder::new()
        .protocol_version(old_protocol)
        .epoch_length(epoch_length)
        .enable_rpc()
        .add_user_account(&user, Balance::from_near(10_000))
        .protocol_upgrade_schedule(protocol_upgrade_schedule)
        .runtime_config_store(runtime_config_store)
        .build();

    // Deploy during the old-protocol epoch, exercising the deploy warming hook.
    // Uses the backwards-compatible contract since this runs below the latest
    // protocol version, where `rs_contract`'s newest host-fn imports are absent.
    let deploy_tx = env.rpc_node().tx_deploy_contract(
        &user,
        near_test_contracts::backwards_compatible_rs_contract().to_vec(),
    );
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));

    // Calls exercise the pipelining warming path on receipt preparation.
    for _ in 0..3 {
        let call_tx = env.rpc_node().tx_call(
            &user,
            &user,
            "log_something",
            vec![],
            Balance::ZERO,
            Gas::from_teragas(300),
        );
        env.rpc_runner().run_tx(call_tx, Duration::seconds(10));
    }

    // Wait until the chain crosses into the new protocol version.
    env.node_runner(0).run_until(
        |node| node.protocol_version_at_head() == new_protocol,
        Duration::seconds((6 * epoch_length) as i64),
    );

    // The contract must already be cached under the new protocol's wasm_config.
    // No contract activity has run under new_protocol yet, so this can only
    // have been populated by pre-upgrade warming.
    let code_hash = CryptoHash::hash_bytes(near_test_contracts::backwards_compatible_rs_contract());
    let client = env.node(0).client();
    let next_runtime_config = client.runtime_adapter.get_runtime_config(new_protocol);
    let cache = client.runtime_adapter.compiled_contract_cache();
    let warmed = near_vm_runner::contract_cached(
        Arc::clone(&next_runtime_config.wasm_config),
        cache,
        code_hash,
    )
    .expect("compiled-contract cache lookup failed");
    assert!(warmed, "contract not cached under new-protocol wasm_config; warming did not work");

    // Post-upgrade sanity: the call succeeds under the new protocol.
    let post_call_tx = env.rpc_node().tx_call(
        &user,
        &user,
        "log_something",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    let outcome = env.rpc_runner().execute_tx(post_call_tx, Duration::seconds(10)).unwrap();
    assert_eq!(outcome.receipts_outcome[0].outcome.logs, vec!["hello"]);
}

/// The same transition seen by a chunk validator that tracks no shard.
///
/// Such a node has no contract code in state: it only has the code that a
/// witness, a code response or a deploy broadcast brought. Warming for the
/// next protocol version needs the code, so the validator reads it from the
/// contract code cache. Code requests are dropped throughout, so none of the
/// code can come from a chunk producer.
#[test]
fn slow_test_cache_warming_on_stateless_validator() {
    init_test_logger();

    let runtime_config_store = RuntimeConfigStore::new();
    let new_protocol = runtime_config_store.vm_generation(PROTOCOL_VERSION).0;
    assert!(new_protocol > MIN_SUPPORTED_PROTOCOL_VERSION);
    let old_protocol = new_protocol - 1;
    assert_ne!(
        runtime_config_store.get_config(old_protocol).wasm_config.non_crypto_hash(),
        runtime_config_store.get_config(new_protocol).wasm_config.non_crypto_hash(),
    );
    let epoch_length = 10;

    // One block and chunk producer, which tracks the shard, and one chunk
    // validator that tracks no shard.
    let accounts = make_accounts(3);
    let producer = accounts[0].clone();
    let stateless_validator = accounts[1].clone();
    let user = accounts[2].clone();
    let validators_spec =
        ValidatorsSpec::desired_roles(&[producer.as_str()], &[stateless_validator.as_str()]);

    let mut env = TestLoopBuilder::new()
        .protocol_version(old_protocol)
        .epoch_length(epoch_length)
        .validators_spec(validators_spec)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .enable_rpc()
        .protocol_upgrade_schedule(ProtocolUpgradeVotingSchedule::new_immediate(new_protocol))
        .runtime_config_store(runtime_config_store)
        .build()
        .drop(DropCondition::ContractCodeRequests);

    let code = near_test_contracts::backwards_compatible_rs_contract();
    let code_hash = CryptoHash::hash_bytes(code);
    let is_warmed = |node: &TestLoopNode<'_>| {
        let runtime = &node.client().runtime_adapter;
        let next_wasm_config = Arc::clone(&runtime.get_runtime_config(new_protocol).wasm_config);
        let cache = runtime.compiled_contract_cache();
        near_vm_runner::contract_cached(next_wasm_config, cache, code_hash)
            .expect("compiled-contract cache lookup failed")
    };

    let deploy_tx = env.rpc_node().tx_deploy_contract(&user, code.to_vec());
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));
    env.runner_for_account(&stateless_validator).run_until(
        |node| node.client().runtime_adapter.contract_code_cache().get(&code_hash).is_some(),
        Duration::seconds(5),
    );

    // Warming runs in the epoch before the upgrade.
    env.runner_for_account(&stateless_validator).run_until(
        |node| {
            let next_epoch_id = node.head().next_epoch_id;
            let epoch_manager = &node.client().epoch_manager;
            let next_protocol = epoch_manager.get_epoch_protocol_version(&next_epoch_id).unwrap();
            next_protocol == new_protocol
        },
        Duration::seconds((4 * epoch_length) as i64),
    );
    assert!(
        !is_warmed(&env.node_for_account(&stateless_validator)),
        "the deploy must not have warmed the contract, or the check below means nothing"
    );

    // Validating the call is what triggers warming on the validator.
    let call_tx = env.rpc_node().tx_call(
        &user,
        &user,
        "log_something",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    env.rpc_runner().run_tx(call_tx, Duration::seconds(10));
    assert_eq!(
        env.node_for_account(&stateless_validator).protocol_version_at_head(),
        old_protocol,
        "the call must run under the old protocol for the check below to mean anything"
    );

    // Warming compiles on a background thread, so give it a moment.
    env.runner_for_account(&stateless_validator)
        .run_until(|node| is_warmed(node), Duration::seconds(5));

    env.runner_for_account(&stateless_validator).run_until(
        |node| node.protocol_version_at_head() == new_protocol,
        Duration::seconds((6 * epoch_length) as i64),
    );

    // Under the new protocol the stateless validator endorses the call without
    // fetching the code.
    let call_height = env.node_for_account(&producer).head().height;
    let post_call_tx = env.rpc_node().tx_call(
        &user,
        &user,
        "log_something",
        vec![],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    let outcome = env.rpc_runner().execute_tx(post_call_tx, Duration::seconds(10)).unwrap();
    assert_eq!(outcome.receipts_outcome[0].outcome.logs, vec!["hello"]);
    let end_height = env.node_for_account(&producer).head().height;
    assert_all_chunk_endorsements_received(&env, call_height, end_height);
}
