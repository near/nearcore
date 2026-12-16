use crate::setup;
use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::utils::certification::assert_certification_kept_up;
use crate::utils::setups::derive_new_epoch_config_from_boundary;
use near_async::time::Duration;
use near_chain_configs::test_genesis::{TestEpochConfigBuilder, ValidatorsSpec};
use near_o11y::testonly::init_test_logger;
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{AccountId, ShardId};
use near_primitives::utils::{get_block_shard_id, get_block_shard_id_rev};
use near_primitives::version::PROTOCOL_VERSION;
use near_store::DBCol;
use near_store::adapter::StoreAdapter as _;
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

// We set small gc_step_period in tests to help make sure gc runs at least as often as blocks are
// produced.
const GC_STEP_PERIOD: Duration = Duration::milliseconds(setup::builder::MIN_BLOCK_PROD_TIME as i64);

#[test]
fn test_state_transition_data_gc_simple() {
    init_test_logger();

    let chunk_producer = "cp0";
    let validators_spec = ValidatorsSpec::desired_roles(&[chunk_producer], &[]);

    let shard_layout = ShardLayout::single_shard();
    let genesis = TestLoopBuilder::new_genesis_builder()
        .validators_spec(validators_spec)
        .shard_layout(shard_layout.clone())
        .build();

    let client: AccountId = chunk_producer.parse().unwrap();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(vec![client.clone()])
        .config_modifier(move |config, _client_index| {
            config.gc.gc_step_period = GC_STEP_PERIOD;
        })
        .build();

    env.test_loop.run_for(Duration::seconds(20));

    assert_state_transition_data_is_cleared(
        &env.node_for_account(&client).client().chain.chain_store,
        &shard_layout.shard_ids().collect(),
    );
    assert_certification_kept_up(&env);
}

#[test]
fn test_state_transition_data_gc_when_resharding() {
    init_test_logger();

    let base_shard_layout = ShardLayout::multi_shard(3, 3);
    let epoch_length = 5;
    let chunk_producer = "cp0";
    let validators_spec = ValidatorsSpec::desired_roles(&[chunk_producer], &[]);
    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .validators_spec(validators_spec)
        .shard_layout(base_shard_layout.clone())
        .epoch_length(epoch_length)
        .build();

    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();

    let (new_epoch_config, new_shard_layout) = {
        let boundary_account: AccountId = "account6".parse().unwrap();
        derive_new_epoch_config_from_boundary(&base_epoch_config, &boundary_account)
    };

    let epoch_configs = vec![
        (genesis.config.protocol_version, Arc::new(base_epoch_config)),
        (genesis.config.protocol_version + 1, Arc::new(new_epoch_config)),
    ];
    let epoch_config_store = EpochConfigStore::test(BTreeMap::from_iter(epoch_configs));

    let client: AccountId = chunk_producer.parse().unwrap();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(vec![client])
        .epoch_config_store(epoch_config_store)
        .gc_num_epochs_to_keep(5)
        .config_modifier(move |config, _client_index| {
            config.gc.gc_step_period = GC_STEP_PERIOD;
        })
        .build();

    let client = env.node(0).client();
    let chain_store = client.chain.chain_store.clone();
    let epoch_manager = client.epoch_manager.clone();

    assert_state_transition_data_is_cleared(&chain_store, &base_shard_layout.shard_ids().collect());

    env.test_loop.run_until(
        |_| {
            let prev_hash = chain_store.final_head().unwrap().prev_block_hash;
            let prev_block = chain_store.get_block(&prev_hash).unwrap();
            let epoch_id = prev_block.header().epoch_id();

            // Because GC is async we need to wait for one extra block after epoch changes to make
            // sure it runs after shard layout change.
            epoch_manager.get_shard_layout(&epoch_id).unwrap() == new_shard_layout
        },
        Duration::seconds((3 * epoch_length) as i64),
    );

    assert_state_transition_data_is_cleared(&chain_store, &new_shard_layout.shard_ids().collect());

    // Certification moves past the split.
    env.node_runner(0).run_for_number_of_blocks(epoch_length as usize);
    assert_certification_kept_up(&env);
}

fn assert_state_transition_data_is_cleared(
    chain_store: &ChainStoreAdapter,
    expected_shard_ids: &HashSet<ShardId>,
) {
    let final_block_height = chain_store.final_head().unwrap().height;
    let store = chain_store.store().store();
    for (key, _) in store.iter(DBCol::StateTransitionData) {
        let (block_hash, shard_id) = get_block_shard_id_rev(&key).unwrap();
        let block_height = chain_store.get_block_height(&block_hash).unwrap();
        assert!(
            expected_shard_ids.contains(&shard_id),
            "StateTransitionData gc didn't clear data for shard {shard_id}"
        );
        // Ideally data for all blocks with height < final_block_height should be gc-ed, however gc
        // is run async and may not run right after a new block is finalized. Because of this we're using
        // weaker check here.
        assert!(
            block_height >= final_block_height - 1,
            "StateTransitionData data contains too old block at height {block_height} while final_block_height is {final_block_height}"
        );
    }

    // Spice saves no StateTransitionData for the chunks it applies: their witnesses come from the
    // apply's own recorded storage. Only a split saves some, for the children's first chunk.
    if cfg!(feature = "protocol_feature_spice") {
        return;
    }
    let head_height = chain_store.head().unwrap().height;
    for height in final_block_height..head_height {
        let block_hash = chain_store.get_block_hash_by_height(height).unwrap();
        for shard_id in expected_shard_ids {
            assert!(
                store
                    .get(DBCol::StateTransitionData, &get_block_shard_id(&block_hash, *shard_id))
                    .is_some(),
                "StateTransitionData missing for shard id {shard_id} and height {height}",
            );
        }
    }
}

#[test]
fn test_gc_removes_forks() {
    init_test_logger();

    // Setup: four validators. Dropping a block's broadcast needs at least four nodes, or the
    // chain gets stuck.
    let num_validators = 4;
    let epoch_length = 10;
    let mut env =
        TestLoopBuilder::new().validators(num_validators, 0).epoch_length(epoch_length).build();
    // Dropping a block right after genesis stops the chain, so run for one epoch first.
    env.validator_runner().run_until_head_height(epoch_length);

    // Apply: drop the broadcast of a block at a height not produced yet. Its producer keeps it,
    // and the next producer builds on the block before it, so the dropped block becomes a fork.
    let fork_height = env.validator().head().height + 2;
    env = env.drop(DropCondition::BlocksByHeight(HashSet::from([fork_height])));
    env.validator_runner().run_until_head_height(fork_height + 1);
    // The canonical chain skips the fork height, and only the producer has the dropped block.
    // This needs another node to produce the next block: the producer of the dropped block
    // would build on it, and peers would fetch it as the missing parent.
    assert!(
        env.validator().client().chain.get_block_hash_by_height(fork_height).is_err(),
        "the producer of the next height built on the dropped block"
    );
    let fork_blocks: Vec<(usize, CryptoHash)> = (0..num_validators)
        .flat_map(|node_index| {
            let blocks = env
                .node(node_index)
                .client()
                .chain
                .chain_store
                .get_all_block_hashes_by_height(fork_height);
            blocks.values().flatten().map(|hash| (node_index, *hash)).collect::<Vec<_>>()
        })
        .collect();
    let [(producer_index, fork_block)] = fork_blocks[..] else {
        panic!("expected one fork block, got {fork_blocks:?}")
    };

    // Check: once GC moves past the fork, the producer has removed the fork block.
    env.node_runner(producer_index)
        .run_until(|node| node.tail() > fork_height, Duration::seconds(120));
    let chain_store = &env.node(producer_index).client().chain.chain_store;
    assert!(chain_store.get_block(&fork_block).is_err());
}
