use crate::setup::builder::TestLoopBuilder;
use crate::utils::account::create_validator_ids;
use crate::utils::node::TestLoopNode;
use near_async::time::Duration;
use near_chain_configs::test_genesis::ValidatorsSpec;
use near_chain_configs::test_utils::{TESTING_INIT_BALANCE, TESTING_INIT_STAKE};
use near_crypto::{InMemorySigner, KeyType, MlDsa65PublicKeyHandle, PublicKey, StakingKey};
use near_o11y::testonly::init_test_logger;
use near_primitives::action::Action;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{AccountId, AccountInfo};
use near_primitives::validator_signer::{InMemoryValidatorSigner, PqSigner};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use std::sync::Arc;

#[test]
#[should_panic(expected = "validator key mismatch")]
fn test_validator_key_mismatch_mid_epoch() {
    init_test_logger();

    let epoch_length = 10;
    let mut env = TestLoopBuilder::new().validators(4, 0).epoch_length(epoch_length).build();

    // Run a few blocks into the epoch.
    env.validator_runner().run_until_head_height(3);

    let restart_node_data = &env.node_datas[0];
    let restart_account = restart_node_data.account_id.clone();
    let restart_identifier = restart_node_data.identifier.clone();
    let mut killed_node_state = env.kill_node(&restart_identifier);

    // Replace the signer with one that has a different key for the same account.
    let wrong_signer =
        InMemoryValidatorSigner::from_seed(restart_account, KeyType::ED25519, "wrong_seed");
    killed_node_state.validator_signer = Some(Arc::new(wrong_signer));

    // Restart the node mid-epoch with the wrong key. last_validator_key_check_epoch
    // starts as None, so the first head block processed triggers the check and panics.
    env.restart_node(&format!("{}-restart", restart_identifier), killed_node_state);
    env.validator_runner().run_for_number_of_blocks(1);
}

#[test]
#[should_panic(expected = "validator key mismatch")]
fn test_validator_key_mismatch_after_on_chain_rotation() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = create_validator_ids(3);

    // accounts[2] will stake on-chain with this key...
    let on_chain_key =
        InMemoryValidatorSigner::from_seed(accounts[2].clone(), KeyType::ED25519, "on_chain")
            .public_key();
    // ...but their local validator_signer holds a different key.
    let local_signer =
        InMemoryValidatorSigner::from_seed(accounts[2].clone(), KeyType::ED25519, "local");

    let validators: Vec<AccountInfo> = accounts[..2]
        .iter()
        .map(|account| AccountInfo {
            account_id: account.clone(),
            public_key: create_test_signer(account.as_str()).public_key(),
            amount: TESTING_INIT_STAKE,
        })
        .collect();
    let mut env = TestLoopBuilder::new()
        .validators_spec(ValidatorsSpec::raw(validators, 2, 2, 2))
        .add_non_validator_client(&accounts[2])
        .add_user_account(&accounts[2], TESTING_INIT_BALANCE)
        .epoch_length(epoch_length)
        .build();

    // Set accounts[2]'s local validator_signer to local_signer (K_local).
    env.node_mut(2).client_actor().client.validator_signer.update(Some(Arc::new(local_signer)));

    // Stake accounts[2] on-chain with on_chain_key (K_staking ≠ K_local). This simulates
    // the primary scenario the check is designed to catch: a validator's on-chain key
    // diverges from their local validator_key.json.
    let stake_tx = env.node(0).tx_from_actions(
        &accounts[2],
        &accounts[2],
        vec![Action::stake(TESTING_INIT_STAKE, on_chain_key)],
    );
    env.node_runner(0).run_tx(stake_tx, Duration::seconds(5));

    // The staked key takes effect after 2 epochs. Run through both epochs from node(2)'s
    // perspective so that node(2) definitely processes the first block of epoch 2, which
    // is when check_validator_key_on_new_head fires and detects the mismatch.
    env.node_runner(2).run_until_new_epoch();
    env.node_runner(2).run_until_new_epoch();
}

/// Whether the head epoch of `node` has `account_id` as a validator with this ML-DSA key hash.
fn is_validator_with_pq_key_hash(
    node: &TestLoopNode<'_>,
    account_id: &AccountId,
    pq_key_hash: &MlDsa65PublicKeyHandle,
) -> bool {
    let epoch_id = node.head().epoch_id;
    let validators = node.client().epoch_manager.get_epoch_all_validators(&epoch_id).unwrap();
    validators.iter().any(|v| v.account_id() == account_id && v.pq_key_hash() == Some(pq_key_hash))
}

/// A validator staked with a hybrid staking key keeps running whatever ML-DSA key the node
/// holds: the right one, another one, or none. The check only warns about a mismatch.
#[test]
fn test_validator_pq_key_mismatch_does_not_stop_node() {
    init_test_logger();
    if !ProtocolFeature::PostQuantumCheckpoints.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping the test, PostQuantumCheckpoints is not enabled in this build");
        return;
    }

    let epoch_length = 10;
    let accounts = create_validator_ids(3);
    let staker = &accounts[2];
    let ed25519_signer =
        || InMemorySigner::from_seed(staker.clone(), KeyType::ED25519, staker.as_str());
    let pq_signer = |seed: &str| {
        PqSigner::try_from(InMemorySigner::from_seed(staker.clone(), KeyType::MLDSA65, seed))
            .unwrap()
    };
    let signer_with_pq = |seed: &str| {
        InMemoryValidatorSigner::from_signer_with_pq(ed25519_signer(), pq_signer(seed))
    };

    let PublicKey::ED25519(ed25519) = ed25519_signer().public_key() else { panic!("not Ed25519") };
    let pq_key_hash = pq_signer("registered").key_hash();
    let hybrid_key = StakingKey::Hybrid { ed25519, pq_hash: pq_key_hash };

    let validators: Vec<AccountInfo> = accounts[..2]
        .iter()
        .map(|account| AccountInfo {
            account_id: account.clone(),
            public_key: create_test_signer(account.as_str()).public_key(),
            amount: TESTING_INIT_STAKE,
        })
        .collect();
    let mut env = TestLoopBuilder::new()
        .validators_spec(ValidatorsSpec::raw(validators, 2, 2, 2))
        .add_non_validator_client(staker)
        .add_user_account(staker, TESTING_INIT_BALANCE)
        .epoch_length(epoch_length)
        .build();

    let stake_tx = env.node(0).tx_from_actions(
        staker,
        staker,
        vec![Action::stake(TESTING_INIT_STAKE, hybrid_key)],
    );
    env.node_runner(0).run_tx(stake_tx, Duration::seconds(10));

    // The new validator is the node 2, with the hash registered in the epoch.
    let validator_signer = env.node(2).client().validator_signer.clone();
    validator_signer.update(Some(Arc::new(signer_with_pq("registered"))));
    env.node_runner(2).run_until(
        |node| is_validator_with_pq_key_hash(node, staker, &pq_key_hash),
        Duration::seconds(60),
    );

    // The check runs on the first head block of each epoch. The epoch in progress may have been
    // checked already with the previous signer, so wait for two new epochs per signer: the second
    // one is certain to be checked with the new signer.
    let signers = [
        signer_with_pq("registered"),
        signer_with_pq("another"),
        InMemoryValidatorSigner::from_signer(ed25519_signer()),
    ];
    for signer in signers {
        validator_signer.update(Some(Arc::new(signer)));
        for _ in 0..2 {
            env.node_runner(2).run_until_new_epoch();
            // Otherwise the check would return early and the test would prove nothing.
            assert!(is_validator_with_pq_key_hash(&env.node(2), staker, &pq_key_hash));
        }
    }
}

#[test]
fn test_validator_key_hot_removal_and_reload() {
    init_test_logger();

    // Setup: a single validator, so the chain stops when it has no key, and an RPC node to watch.
    let epoch_length = 10;
    let mut env =
        TestLoopBuilder::new().validators(1, 0).enable_rpc().epoch_length(epoch_length).build();
    env.rpc_runner().run_until_head_height(epoch_length);

    // Apply: remove the validator key while the node runs, through the signer its actors share.
    let validator_signer = env.validator().client().validator_signer.clone();
    let validator_key = validator_signer.get();
    validator_signer.update(None);
    // Let blocks made before the removal reach the RPC node.
    env.test_loop.run_for(Duration::seconds(1));

    // Check: no new block is produced.
    let stalled_height = env.rpc_node().head().height;
    env.test_loop.run_for(Duration::seconds(10));
    assert_eq!(env.rpc_node().head().height, stalled_height, "blocks produced without a key");

    // Reloading the key restarts block production.
    validator_signer.update(validator_key);
    env.rpc_runner().run_until_head_height(stalled_height + 2 * epoch_length);
}
