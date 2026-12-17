//! Test that the compiled-contract cache is warmed during the epoch
//! preceding a protocol upgrade that changes the cache-key signature.

use crate::setup::builder::TestLoopBuilder;
use crate::tests::ecc_submission::{ecc_contract, give_eccs_time};
use crate::utils::account::create_account_id;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_client::ProcessTxResponse;
use near_o11y::testonly::init_test_logger;
use near_parameters::RuntimeConfigStore;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::transaction::{EccTransaction, ExecutionStatus};
use near_primitives::types::{Balance, BlockHeight};
use near_primitives::upgrade_schedule::ProtocolUpgradeVotingSchedule;
use near_primitives::utils::create_ecc_outcome_id;
use near_primitives::version::{
    MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION, ProtocolFeature, ProtocolVersion,
};
use near_vm_runner::contract_cached;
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
    let warmed = contract_cached(Arc::clone(&next_runtime_config.wasm_config), cache, code_hash)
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

/// The protocol version of the epoch after the one of `node`'s head block. Chunks applied on top
/// of the head warm the cache for that version's VM config if it differs from the current one.
fn next_epoch_protocol_version(node: &TestLoopNode) -> ProtocolVersion {
    let head = node.head();
    node.client()
        .epoch_manager
        .get_next_epoch_protocol_version_from_prev_block(&head.last_block_hash)
        .unwrap()
}

/// The protocol version of the block at `height`.
fn protocol_version_at(node: &TestLoopNode, height: BlockHeight) -> ProtocolVersion {
    let block = node.client().chain.get_block_by_height(height).unwrap();
    node.client().epoch_manager.get_epoch_protocol_version(block.header().epoch_id()).unwrap()
}

/// A contract called only through ECCs, never by a receipt, is warmed too: its compiled artifact
/// for the new protocol's `wasm_config` is in the cache before the first call under it. ECCs don't
/// go through the receipt preparation pipeline, which warms the contracts that receipts call.
#[test]
fn slow_test_cache_warming_of_contract_called_only_through_eccs() {
    init_test_logger();

    let runtime_config_store = RuntimeConfigStore::new();
    let new_protocol = runtime_config_store.vm_generation(PROTOCOL_VERSION).0;
    let old_protocol = new_protocol - 1;
    // On stable, the latest VM config change is the version that brings ECCs, so there are no
    // ECCs before it. TODO(spice): the producer does not pack ECCs under Spice yet.
    if !ProtocolFeature::ExternalContractCalls.enabled(old_protocol)
        || ProtocolFeature::Spice.enabled(PROTOCOL_VERSION)
    {
        tracing::info!("skipping: no ECCs before the latest VM config change in this build");
        return;
    }
    assert_ne!(
        runtime_config_store.get_config(old_protocol).wasm_config.non_crypto_hash(),
        runtime_config_store.get_config(new_protocol).wasm_config.non_crypto_hash(),
    );
    let epoch_length = 10;
    let contract_id = create_account_id("contract");
    let mut env = TestLoopBuilder::new()
        .protocol_version(old_protocol)
        .epoch_length(epoch_length)
        .enable_rpc()
        .add_user_account(&contract_id, Balance::from_near(1_000))
        .protocol_upgrade_schedule(ProtocolUpgradeVotingSchedule::new_immediate(new_protocol))
        .runtime_config_store(runtime_config_store)
        .config_modifier(|client_config, _| give_eccs_time(client_config))
        .build();

    // Deploy while the next epoch still runs the old protocol, so that nothing warms the code
    // then: the deploy hook warms only before an upgrade that changes the cache key.
    let code = ecc_contract();
    let deploy_tx = env.rpc_node().tx_deploy_contract(&contract_id, code.clone());
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(10));
    assert_eq!(next_epoch_protocol_version(&env.node(0)), old_protocol, "deployed too late");

    // From the last epoch before the upgrade on, apply warms the contracts it runs.
    env.node_runner(0).run_until(
        |node| next_epoch_protocol_version(node) == new_protocol,
        Duration::seconds((4 * epoch_length) as i64),
    );
    for tag in 1..=2u8 {
        let ecc = EccTransaction::new(contract_id.clone(), vec![tag]);
        let ecc_hash = ecc.get_hash();
        assert_eq!(env.rpc_node().process_tx(ecc, false), ProcessTxResponse::RequestRouted);
        let included_at = env.rpc_runner().run_until_included(&[ecc_hash]);
        let outcome_id = create_ecc_outcome_id(&ecc_hash, included_at);
        let outcome =
            env.rpc_runner().run_until_outcome_available(outcome_id, Duration::seconds(10));
        assert_eq!(
            outcome.outcome_with_id.outcome.status,
            ExecutionStatus::SuccessValue(vec![tag])
        );
        // A call under the new protocol would compile the code for it on demand, which is not
        // what this test is about.
        assert_eq!(protocol_version_at(&env.rpc_node(), included_at), old_protocol);
    }

    env.node_runner(0).run_until(
        |node| node.protocol_version_at_head() == new_protocol,
        Duration::seconds((4 * epoch_length) as i64),
    );

    // Nothing ran the contract under the new protocol, so only warming can have compiled it for
    // the new config.
    let client = env.node(0).client();
    let next_runtime_config = client.runtime_adapter.get_runtime_config(new_protocol);
    let warmed = contract_cached(
        Arc::clone(&next_runtime_config.wasm_config),
        client.runtime_adapter.compiled_contract_cache(),
        CryptoHash::hash_bytes(&code),
    )
    .expect("compiled-contract cache lookup failed");
    assert!(warmed, "contract called only through ECCs was not warmed for the new wasm_config");
}
