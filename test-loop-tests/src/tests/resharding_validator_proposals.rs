use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::{
    create_account_id, create_validator_id, create_validators_spec, validators_spec_clients,
};
use crate::utils::setups::derive_new_epoch_config_from_boundary;
use near_async::time::Duration;
use near_chain::ChainStoreAccess;
use near_chain_configs::TrackedShardsConfig;
use near_chain_configs::test_genesis::TestEpochConfigBuilder;
use near_o11y::testonly::init_test_logger;
use near_primitives::action::{Action, StakeAction};
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::num_rational::Rational32;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{AccountId, Balance};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::Arc;

// The chunk-validator-only nodes hold more than 1/3 of the stake, so the children's chunks
// get endorsed only if those nodes accept them.
const NUM_CHUNK_PRODUCERS: usize = 5;
const NUM_CHUNK_VALIDATORS_ONLY: usize = 4;

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_late_child_chunk_keeps_newer_stake() {
    init_test_logger();
    if !ProtocolFeature::SplitValidatorProposalsByChild.enabled(PROTOCOL_VERSION) {
        return;
    }

    // Setup: the shard holding the validator accounts splits at "validator3" when the
    // protocol upgrades to PROTOCOL_VERSION. The staker lives in the left child. The right
    // child misses its first chunks, so its first chunk comes after the staker's newer
    // proposal. No inflation, so stakes get no rewards.
    let epoch_length = 10;
    let num_dropped_right_chunks = 6;
    let base_shard_layout = ShardLayout::multi_shard(3, 3);
    let boundary_account = create_account_id("validator3");
    let staker = create_account_id("validator0");

    let validators_spec = create_validators_spec(NUM_CHUNK_PRODUCERS, NUM_CHUNK_VALIDATORS_ONLY);
    let clients = validators_spec_clients(&validators_spec);
    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .validators_spec(validators_spec)
        .shard_layout(base_shard_layout.clone())
        .epoch_length(epoch_length)
        .max_inflation_rate(Rational32::from_integer(0))
        // A user account gives the staking validator an access key to sign with.
        .add_user_account_simple(staker.clone(), Balance::from_near(1_000))
        .build();
    // Precondition: the chunk-validator-only nodes hold more than 1/3 of the stake.
    let stake_of = |validator_indices: Range<usize>| -> u128 {
        validator_indices
            .map(|idx| {
                let account_id = create_validator_id(idx);
                let validator =
                    genesis.config.validators.iter().find(|v| v.account_id == account_id);
                validator.unwrap().amount.as_yoctonear()
            })
            .sum()
    };
    let num_validators = NUM_CHUNK_PRODUCERS + NUM_CHUNK_VALIDATORS_ONLY;
    assert!(3 * stake_of(NUM_CHUNK_PRODUCERS..num_validators) > stake_of(0..num_validators));

    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();
    let (new_epoch_config, new_shard_layout) =
        derive_new_epoch_config_from_boundary(&base_epoch_config, &boundary_account);
    let epoch_config_store = EpochConfigStore::test(BTreeMap::from_iter(vec![
        (PROTOCOL_VERSION - 1, Arc::new(base_epoch_config)),
        (PROTOCOL_VERSION, Arc::new(new_epoch_config)),
    ]));

    let left_child_id = new_shard_layout.account_id_to_shard_id(&staker);
    let right_child_id = new_shard_layout.account_id_to_shard_id(&boundary_account);
    assert_ne!(left_child_id, right_child_id);
    let left_index = new_shard_layout.get_shard_index(left_child_id).unwrap();
    let right_index = new_shard_layout.get_shard_index(right_child_id).unwrap();
    let drop_condition = DropCondition::ProtocolUpgradeChunkRange(
        PROTOCOL_VERSION,
        HashMap::from([(right_index, 0..num_dropped_right_chunks)]),
    );

    let mut env = TestLoopBuilder::new()
        .enable_rpc()
        .config_modifier(|config, idx| {
            // Chunk producers track every shard, so no node needs state sync at the split.
            // The chunk-validator-only nodes keep the validator default of tracking no
            // shard, so they validate the children's first chunks from the state witness.
            if idx < NUM_CHUNK_PRODUCERS {
                config.tracked_shards_config = TrackedShardsConfig::AllShards;
            }
        })
        .genesis(genesis)
        .clients(clients)
        .epoch_config_store(epoch_config_store)
        .build()
        .drop(drop_condition);

    // The staker stakes its locked amount, the older stake, in every block until the split.
    let epoch_manager = env.rpc_node().client().epoch_manager.clone();
    let public_key = create_test_signer(staker.as_str()).public_key();
    let stake_tx = |env: &TestLoopEnv, stake| {
        let action = Action::Stake(Box::new(StakeAction { stake, public_key: public_key.clone() }));
        env.rpc_node().tx_from_actions(&staker, &staker, vec![action])
    };
    let older_stake = env.rpc_node().view_account_query(&staker).unwrap().locked;
    // max_split_height ensures the test does not wait forever.
    let max_split_height = env.rpc_node().head().height + 5 * epoch_length;
    while epoch_manager.get_shard_layout(&env.rpc_node().head().epoch_id).unwrap()
        != new_shard_layout
    {
        let height = env.rpc_node().head().height;
        assert!(height < max_split_height, "no split by height {max_split_height}");
        env.rpc_node().submit_tx(stake_tx(&env, older_stake));
        env.rpc_runner().run_until_head_height(height + 1);
    }

    // Precondition: the parent's last chunk extra holds the staker's older proposal, which
    // the split copies into the children.
    let head = env.rpc_node().head();
    let parent_shard_uid = base_shard_layout.account_id_to_shard_uid(&staker);
    let chain_store = env.rpc_node().client().chain.chain_store();
    let parent_chunk_extra =
        chain_store.get_chunk_extra(&head.prev_block_hash, &parent_shard_uid).unwrap();
    let parent_proposals: Vec<AccountId> =
        parent_chunk_extra.validator_proposals().map(|p| p.account_id().clone()).collect();
    assert_eq!(parent_proposals, vec![staker.clone()]);

    // Apply: in the first block of the new layout the staker raises its stake, in its own
    // child, before the right child's first chunk.
    let split_epoch_height = epoch_manager.get_epoch_info(&head.epoch_id).unwrap().epoch_height();
    let newer_stake = older_stake.checked_add(Balance::from_near(500)).unwrap();
    env.rpc_node().submit_tx(stake_tx(&env, newer_stake));
    env.rpc_runner().run_until(
        |node| {
            let epoch_info = epoch_manager.get_epoch_info(&node.head().epoch_id).unwrap();
            epoch_info.epoch_height() == split_epoch_height + 2
        },
        Duration::seconds((3 * epoch_length) as i64),
    );

    // Precondition: the right child's chunks are missing in the dropped blocks, and the
    // staker's newer proposal reaches a block header before the right child's first chunk.
    let right_first_chunk_height = head.height + num_dropped_right_chunks as u64;
    assert!(right_first_chunk_height < head.height + epoch_length);
    let chain_store = env.rpc_node().client().chain.chain_store();
    let mut newer_proposal_seen = false;
    for height in head.height..right_first_chunk_height {
        let Ok(block_hash) = chain_store.get_block_hash_by_height(height) else {
            continue;
        };
        let header = chain_store.get_block_header(&block_hash).unwrap();
        assert!(!header.chunk_mask()[right_index], "right child's chunk not dropped at {height}");
        newer_proposal_seen |= header
            .prev_validator_proposals()
            .any(|p| p.account_id() == &staker && p.stake() == newer_stake);
    }
    assert!(newer_proposal_seen, "newer proposal not seen before the right child's first chunk");

    // Check: validators accept the children's first chunks. The left child's is in the first
    // block of the new layout. The right child's is in the block right after the dropped
    // ones, which is still in the split epoch, and carries no proposal for the staker.
    let first_block_mask =
        env.rpc_node().block(head.last_block_hash).header().chunk_mask().to_vec();
    assert!(first_block_mask[left_index], "left child's first chunk missing");
    let block_hash = chain_store.get_block_hash_by_height(right_first_chunk_height).unwrap();
    let block = env.rpc_node().block(block_hash);
    assert!(block.header().chunk_mask()[right_index], "right child's first chunk missing");
    let right_first_chunk = block.chunks().iter_raw().nth(right_index).unwrap().clone();
    assert!(right_first_chunk.prev_validator_proposals().all(|p| p.account_id() != &staker));

    // Check: validator selection two epochs after the split uses the newer stake.
    let epoch_info = epoch_manager.get_epoch_info(&env.rpc_node().head().epoch_id).unwrap();
    assert_eq!(epoch_info.get_validator_stake(&staker), Some(newer_stake));
}
