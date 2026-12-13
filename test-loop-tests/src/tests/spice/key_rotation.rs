use crate::setup::builder::TestLoopBuilder;
use crate::utils::account::{create_validators_spec, validators_spec_clients};
use near_async::time::Duration;
use near_client::spice::data_manager::DATA_PARTS_RATIO;
use near_crypto::KeyType;
use near_o11y::testonly::init_test_logger;
use near_primitives::action::{Action, StakeAction};
use near_primitives::block_body::SpiceCoreStatement;
use near_primitives::reed_solomon::reed_solomon_num_data_parts;
use near_primitives::types::{Balance, SpiceChunkId};
use near_primitives::validator_signer::InMemoryValidatorSigner;
use std::collections::{BTreeSet, HashSet};
use std::slice::from_ref;
use std::sync::Arc;

/// Under spice a chunk is executed, and so endorsed, after it is produced, which may be after
/// the epoch transition. A validator that rotates its key at the transition then endorses the
/// last chunks of epoch E with its key from E+1. Make sure such endorsements are accepted.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_endorsement_signed_with_next_epoch_key() {
    init_test_logger();

    let epoch_length = 10;
    // The chunk validator holds more than a third of the stake, so chunks can't be certified
    // without its endorsements.
    let validators_spec = create_validators_spec(1, 1);
    let clients = validators_spec_clients(&validators_spec);
    let producer = clients[0].clone();
    let rotating = clients[1].clone();

    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .validators_spec(validators_spec)
        .add_user_account(&rotating, Balance::from_near(10))
        .build();

    let new_signer =
        Arc::new(InMemoryValidatorSigner::from_seed(rotating.clone(), KeyType::ED25519, "rotated"));
    let new_key = new_signer.public_key();

    let epoch_manager = env.node_for_account(&producer).client().epoch_manager.clone();
    let head = env.node_for_account(&producer).head();
    let stake =
        epoch_manager.get_validator_by_account_id(&head.epoch_id, &rotating).unwrap().stake();
    let stake_tx = env.node_for_account(&producer).tx_from_actions(
        &rotating,
        &rotating,
        vec![Action::Stake(Box::new(StakeAction { stake, public_key: new_key.clone() }))],
    );
    env.runner_for_account(&producer).run_tx(stake_tx, Duration::seconds(5));

    // Run until the new key takes effect in the next epoch, i.e. the head is in epoch E.
    env.runner_for_account(&producer).run_until(
        |node| {
            let next_epoch_id = node.head().next_epoch_id;
            epoch_manager
                .get_validator_by_account_id(&next_epoch_id, &rotating)
                .unwrap()
                .public_key()
                == &new_key
        },
        Duration::seconds(5 * epoch_length as i64),
    );
    let epoch_e = env.node_for_account(&producer).head().epoch_id;
    assert_ne!(
        epoch_manager.get_validator_by_account_id(&epoch_e, &rotating).unwrap().public_key(),
        &new_key
    );

    // Swap the key a few blocks before the end of E, so that endorsements of the last chunks of E
    // are signed with the key from E+1 like they would be if execution lagged behind.
    let epoch_start_height = epoch_manager
        .get_epoch_start_height(&env.node_for_account(&producer).head().last_block_hash)
        .unwrap();
    let swap_height = epoch_start_height + epoch_length - 3;
    env.runner_for_account(&rotating).run_until_head_height(swap_height);
    assert_eq!(env.node_for_account(&rotating).head().epoch_id, epoch_e);
    env.node_for_account_mut(&rotating)
        .client_actor()
        .client
        .validator_signer
        .update(Some(new_signer));

    // Endorsements of the rotating validator are required for certification, so this stalls if
    // they're rejected.
    let target_height = epoch_start_height + 2 * epoch_length;
    env.runner_for_account(&producer).run_until_certified(target_height);

    // The endorsements signed with the new key for chunks of E are on chain.
    let mut endorsed_heights_in_e = BTreeSet::new();
    let mut block = env.node_for_account(&producer).head_block();
    while block.header().height() > swap_height {
        for statement in block.spice_core_statements() {
            let SpiceCoreStatement::Endorsement(endorsement) = statement else { continue };
            if endorsement.account_id() != &rotating {
                continue;
            }
            let endorsed_block =
                env.node_for_account(&producer).block(endorsement.chunk_id().block_hash);
            if endorsed_block.header().epoch_id() == &epoch_e
                && endorsed_block.header().height() > swap_height
            {
                assert!(
                    endorsement.verified_signed_data(from_ref(&new_key)).is_some(),
                    "endorsement of a chunk after the swap isn't signed with the new key"
                );
                endorsed_heights_in_e.insert(endorsed_block.header().height());
            }
        }
        block = env.node_for_account(&producer).block(*block.header().prev_hash());
    }
    let expected_heights = (swap_height + 1..epoch_start_height + epoch_length).collect();
    assert_eq!(endorsed_heights_in_e, expected_heights);
}

/// Under spice the last chunks of epoch E are executed, and their data pushed and served, after the
/// head has entered E+1. A producer of E that is in no validator set of E+1 or E+2 still signs that
/// data with its key from E. Make sure a validator accepts it once its head is in E+1.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_data_from_a_producer_that_left_the_validator_set_is_accepted() {
    init_test_logger();

    let epoch_length = 10;
    // The producers hold too little stake to certify a chunk alone, so a chunk certifies only once
    // validators that produce nothing endorse it, which they can only do after decoding its witness.
    let validators_spec = create_validators_spec(2, 3);
    let clients = validators_spec_clients(&validators_spec);
    let leaving = clients[0].clone();
    let staying = clients[1].clone();
    let recipients = clients[2..].to_vec();
    let validator = recipients[0].clone();

    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .validators_spec(validators_spec)
        .add_user_account(&leaving, Balance::from_near(10))
        .build();
    let (faults, observed) = env.install_spice_partial_data_faults();

    let epoch_manager = env.node_for_account(&validator).client().epoch_manager.clone();
    let head = env.node_for_account(&validator).head();
    let shard_id = epoch_manager.shard_ids(&head.epoch_id).unwrap()[0];
    let producers =
        epoch_manager.get_epoch_chunk_producers_for_shard(&head.epoch_id, shard_id).unwrap();
    assert_eq!(
        HashSet::from_iter(producers.clone()),
        HashSet::from([leaving.clone(), staying.clone()])
    );
    assert!(
        !epoch_manager
            .get_chunk_validator_assignments(&head.epoch_id, shard_id, head.height)
            .unwrap()
            .is_endorsed(&HashSet::from_iter(producers.clone())),
        "the producers certify without the validator, so chain progress proves nothing"
    );
    assert_eq!(
        reed_solomon_num_data_parts(producers.len(), DATA_PARTS_RATIO),
        1,
        "the leaving producer's parts alone must decode a witness"
    );

    let public_key = epoch_manager
        .get_validator_by_account_id(&head.epoch_id, &leaving)
        .unwrap()
        .public_key()
        .clone();
    let unstake_tx = env.node_for_account(&staying).tx_from_actions(
        &leaving,
        &leaving,
        vec![Action::Stake(Box::new(StakeAction { stake: Balance::ZERO, public_key }))],
    );
    env.runner_for_account(&staying).run_tx(unstake_tx, Duration::seconds(5));

    // Run until the head is in E, the last epoch with the leaving producer as a validator.
    env.runner_for_account(&validator).run_until(
        |node| {
            epoch_manager.get_validator_by_account_id(&node.head().next_epoch_id, &leaving).is_err()
        },
        Duration::seconds(5 * epoch_length as i64),
    );
    let epoch_e = env.node_for_account(&validator).head().epoch_id;
    assert!(epoch_manager.get_validator_by_account_id(&epoch_e, &leaving).is_ok());

    // Nothing either producer sends for the last chunks of E arrives while the head is in E.
    let epoch_start_height = epoch_manager
        .get_epoch_start_height(&env.node_for_account(&validator).head().last_block_hash)
        .unwrap();
    env.runner_for_account(&validator).run_until_head_height(epoch_start_height + epoch_length - 3);
    assert_eq!(env.node_for_account(&validator).head().epoch_id, epoch_e);
    faults.lock().drop_from.extend([leaving.clone(), staying.clone()]);
    env.runner_for_account(&validator).run_until(
        |node| node.head().epoch_id != epoch_e,
        Duration::seconds(5 * epoch_length as i64),
    );
    let epoch_after_e = env.node_for_account(&validator).head().epoch_id;
    assert!(epoch_manager.get_validator_by_account_id(&epoch_after_e, &leaving).is_err());

    let mut last_block_of_e = env.node_for_account(&validator).head_block();
    while last_block_of_e.header().epoch_id() != &epoch_e {
        last_block_of_e =
            env.node_for_account(&validator).block(*last_block_of_e.header().prev_hash());
    }
    let last_chunk_of_e = SpiceChunkId { block_hash: *last_block_of_e.hash(), shard_id };

    // With the head in E+1, only the leaving producer answers, so a validator endorses the last
    // chunk of E only if it accepts that producer's data.
    faults.lock().drop_from.remove(&leaving);
    env.runner_for_account(&validator).run_until(
        move |_| {
            let observed = observed.lock();
            recipients.iter().all(|recipient| {
                observed
                    .endorsements
                    .get(recipient)
                    .is_some_and(|chunks| chunks.contains(&last_chunk_of_e))
            })
        },
        Duration::seconds(3 * epoch_length as i64),
    );

    faults.lock().drop_from.clear();
    env.runner_for_account(&validator).run_until_certified(epoch_start_height + 2 * epoch_length);
}
