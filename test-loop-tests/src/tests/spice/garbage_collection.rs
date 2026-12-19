use crate::setup::builder::TestLoopBuilder;
use crate::utils::account::{create_account_id, rpc_account_id};
use crate::utils::node::TestLoopNode;
use near_async::messaging::Handler;
use near_async::time::Duration;
use near_chain::spice::core::get_last_certified_block_header;
use near_chain_configs::TrackedShardsConfig;
use near_client::NetworkAdversarialMessage;
use near_client::Query;
use near_client::client_actor::AdvProduceChunksMode;
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::ChunkHash;
use near_primitives::test_utils::create_user_test_signer;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::BlockHeight;
use near_primitives::types::{Balance, BlockId, BlockReference, ShardId};
use near_primitives::utils::{get_block_shard_id, get_block_shard_id_rev};
use near_primitives::utils::{get_spice_invalid_chunk_key, get_spice_invalid_chunk_key_rev};
use near_primitives::views::{FinalExecutionStatus, QueryRequest};
use near_store::DBCol;
use parking_lot::RwLock;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[spice_only_test]
fn test_spice_garbage_collection() {
    init_test_logger();

    let num_producers = 2;
    let num_validators = 0;

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .epoch_length(epoch_length)
        .enable_rpc()
        .gc_num_epochs_to_keep(1)
        .build();

    // We want to make sure that gc runs at least once and it doesn't trigger any asserts.
    env.rpc_runner().run_until(|node| node.tail() >= epoch_length, Duration::seconds(20));
}

/// The chunk executor of the RPC node falls further behind consensus than the epochs GC keeps. GC
/// must not pass the blocks it has yet to apply, nor the epochs behind them, which hold the base
/// blocks of their transactions.
#[spice_only_test]
fn test_spice_gc_waits_for_lagging_executor() {
    init_test_logger();

    let epoch_length = 10;
    let gc_num_epochs_to_keep = 3;
    let sender = create_account_id("sender");
    let receiver = create_account_id("receiver");
    let slow_apply = Arc::new(AtomicBool::new(true));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .enable_rpc()
        .epoch_length(epoch_length)
        .gc_num_epochs_to_keep(gc_num_epochs_to_keep)
        .add_user_accounts([&sender, &receiver], Balance::from_near(10))
        .task_delay_fn({
            let slow_apply = slow_apply.clone();
            move |account_id, task_name| {
                (account_id == &rpc_account_id()
                    && task_name == "apply_chunks"
                    && slow_apply.load(Ordering::Relaxed))
                .then(|| Duration::seconds(3))
            }
        })
        .build();

    // Each transfer refers to a block hash from a prior epoch. If the header is GC'd incorrectly
    // on lagging nodes, this triggers a divergence.
    env.validator_runner().run_until_head_height(epoch_length + 5);
    let mut transfers = Vec::new();
    for _ in 0..(gc_num_epochs_to_keep + 2) * epoch_length {
        let validator = env.validator();
        let chain_store = validator.client().chain.chain_store();
        let base_block =
            chain_store.get_block_hash_by_height(validator.head().height - epoch_length).unwrap();
        transfers.push(validator.submit_tx(SignedTransaction::send_money(
            validator.get_next_nonce(&sender),
            sender.clone(),
            receiver.clone(),
            &create_user_test_signer(&sender),
            Balance::from_millinear(1),
            base_block,
        )));
        env.validator_runner().run_for_number_of_blocks(1);
    }
    let head = env.rpc_node().head();
    let executed = env.rpc_node().last_executed();
    assert!(
        executed.height + gc_num_epochs_to_keep * epoch_length < head.height,
        "execution at {} does not lag the head at {} enough",
        executed.height,
        head.height,
    );

    // The RPC node serves the last block it executed, however far back it is.
    let query = Query::new(
        BlockReference::BlockId(BlockId::Height(executed.height)),
        QueryRequest::ViewAccount { account_id: receiver.clone() },
    );
    let response = env.rpc_node_mut().view_client_actor().handle(query);
    assert!(response.is_ok(), "query at the last executed block failed: {response:?}");

    slow_apply.store(false, Ordering::Relaxed);
    // Each transfer succeeds on the RPC node. Its result is read once final, before GC, which
    // follows execution again, collects the block that holds it.
    env.rpc_runner().run_until(
        |node| {
            transfers.retain(|tx_hash| {
                let Ok(result) = node.get_final_transaction_result(tx_hash) else {
                    return true;
                };
                assert!(
                    matches!(result.status, FinalExecutionStatus::SuccessValue(_)),
                    "transfer {tx_hash} failed on the RPC node: {:?}",
                    result.status,
                );
                false
            });
            transfers.is_empty()
        },
        Duration::seconds(60),
    );
    env.rpc_runner().run_until_executed_height(head.height);
    assert_eq!(
        env.rpc_node().view_account_balance_at(head.last_block_hash, &receiver).unwrap(),
        env.validator().view_account_balance_at(head.last_block_hash, &receiver).unwrap(),
    );

    // GC resumes once execution has caught up.
    env.rpc_runner().run_until(|node| node.tail() > executed.height, Duration::seconds(20));
}

// TODO(spice-resharding): Add a test for witness GC during resharding.
#[spice_only_test]
fn test_spice_garbage_collection_witnesses() {
    init_test_logger();

    let num_producers = 2;
    let num_validators = 0;
    let epoch_length = 5;
    let shard_layout = ShardLayout::multi_shard(2, 0);
    let mut env = TestLoopBuilder::new()
        .validators(num_producers, num_validators)
        .shard_layout(shard_layout.clone())
        .epoch_length(epoch_length)
        .enable_rpc()
        .gc_num_epochs_to_keep(1)
        .delay_warmup()
        .build();

    // We delay endorsements to simulate slow execution validation causing execution to lag behind.
    let execution_delay = 4;
    env.delay_endorsements_propagation(execution_delay);
    env = env.warmup();

    // Use a chunk producer node (not RPC) since only chunk producers store witnesses.
    env.node_runner(0).run_until(
        |node| {
            let chain_store = &node.client().chain.chain_store;
            let final_head = chain_store.final_head().unwrap();
            get_last_certified_block_header(chain_store, &final_head.last_block_hash)
                .map_or(0, |header| header.height())
                >= 10
        },
        Duration::seconds(20),
    );
    let shard_tracker = env.node(0).client().shard_tracker.clone();
    let tracked_shards: Vec<_> = shard_layout
        .shard_ids()
        // This gets tracked shards for genesis, but it should not change during the test.
        .filter(|shard_id| shard_tracker.cares_about_shard(&CryptoHash::default(), *shard_id))
        .collect();
    assert_witness_gc_invariant(&env.node(0), &tracked_shards);
}

/// Verifies witness GC invariant, as seen from the final head: witnesses and contract accesses of
/// certified blocks are gone, those of uncertified blocks are still there.
fn assert_witness_gc_invariant(node: &TestLoopNode, tracked_shards: &[ShardId]) {
    let chain_store = &node.client().chain.chain_store;
    let final_head = chain_store.final_head().unwrap();
    let last_certified_height =
        get_last_certified_block_header(chain_store, &final_head.last_block_hash).unwrap().height();
    let execution_head = chain_store.spice_execution_head().unwrap();
    let store = node.store();

    for col in [DBCol::witnesses(), DBCol::contract_accesses()] {
        for (key, _) in store.iter(col) {
            let (block_hash, shard_id) = get_block_shard_id_rev(&key).unwrap();
            let block_height = chain_store.get_block_height(&block_hash).unwrap();
            assert!(
                // Note we allow 1 block difference here since GC is async.
                block_height > last_certified_height - 1,
                "{col} at height {block_height} shard {shard_id} should have been GC'd (last_certified_height = {last_certified_height})"
            );
        }

        for height in (last_certified_height + 1)..=execution_head.height {
            let block_hash = chain_store.get_block_hash_by_height(height).unwrap();
            for &shard_id in tracked_shards {
                assert!(
                    store.get(col, &get_block_shard_id(&block_hash, shard_id)).is_some(),
                    "{col} at height {height} shard {shard_id} should exist"
                );
            }
        }
    }
}

#[spice_only_test]
fn test_spice_chunk_certifying_block_index_is_collected_with_its_block() {
    init_test_logger();

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .epoch_length(epoch_length)
        .gc_num_epochs_to_keep(1)
        .build();

    env.node_runner(0).run_until(|node| node.tail() >= 2 * epoch_length, Duration::seconds(30));

    let node = env.node(0);
    let chain_store = &node.client().chain.chain_store;
    let tail = node.tail();
    let mut indexed_chunks = 0;
    for (key, _) in node.store().iter(DBCol::chunk_certifying_block()) {
        let (block_hash, shard_id) = get_block_shard_id_rev(&key).unwrap();
        let block = chain_store.get_block(&block_hash).unwrap_or_else(|_| {
            panic!(
                "chunk ({block_hash}, {shard_id}) is indexed but its block is collected, tail {tail}"
            )
        });
        assert!(block.header().height() >= tail);
        indexed_chunks += 1;
    }
    assert!(indexed_chunks > 0, "expected the index to hold chunks of retained blocks");
}

#[spice_only_test]
fn test_spice_outcome_ids_of_missing_chunks_are_collected() {
    init_test_logger();

    let epoch_length = 5;
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .epoch_length(epoch_length)
        .gc_num_epochs_to_keep(1)
        .build();

    // Setup: node 0 stops producing chunks, so its blocks have no new chunk. Execution still
    // applies the shard for these blocks and writes OutcomeIds for them.
    env.node_runner(0).send_adversarial_message(NetworkAdversarialMessage::AdvProduceChunks(
        AdvProduceChunksMode::StopProduce,
    ));
    env.node_runner(1).run_until(|node| node.tail() >= 2 * epoch_length, Duration::seconds(30));

    // Check: every OutcomeIds row belongs to a block that GC has not collected.
    let node = env.node(1);
    let chain_store = &node.client().chain.chain_store;
    let tail = node.tail();
    let mut outcome_blocks = HashSet::new();
    for (key, _) in node.store().iter(DBCol::OutcomeIds) {
        let (block_hash, shard_id) = get_block_shard_id_rev(&key).unwrap();
        chain_store.get_block(&block_hash).unwrap_or_else(|_| {
            panic!("OutcomeIds ({block_hash}, {shard_id}) outlived its block, tail {tail}")
        });
        outcome_blocks.insert(block_hash);
    }
    // Check: the rows are exactly those of the executed blocks GC keeps, one shard each.
    let execution_head = chain_store.spice_execution_head().unwrap();
    let executed_blocks: HashSet<CryptoHash> = (tail..=execution_head.height)
        .filter_map(|height| chain_store.get_block_hash_by_height(height).ok())
        .collect();
    assert_eq!(outcome_blocks, executed_blocks);
}

#[spice_only_test]
fn test_spice_invalid_chunks_are_collected() {
    init_test_logger();

    let mut env =
        TestLoopBuilder::new().validators(4, 0).epoch_length(5).gc_num_epochs_to_keep(1).build();

    let (malicious_node, honest_node) = (0, 1);
    env.node_runner(malicious_node).send_adversarial_message(
        NetworkAdversarialMessage::AdvProduceChunks(
            AdvProduceChunksMode::ProduceWithCorruptedTxRoot,
        ),
    );

    let mut seen_invalid_chunks: HashSet<(BlockHeight, ChunkHash)> = HashSet::new();
    env.node_runner(honest_node).run_until(
        |node| {
            seen_invalid_chunks.extend(stored_invalid_chunks(node));
            let chunk_tail = node.chunk_tail();
            seen_invalid_chunks.iter().any(|(height, _)| *height < chunk_tail)
        },
        Duration::seconds(60),
    );

    let node = env.node(honest_node);
    let chunk_tail = node.chunk_tail();
    let collected: Vec<_> =
        seen_invalid_chunks.iter().filter(|(height, _)| *height < chunk_tail).collect();
    assert!(!collected.is_empty(), "gc did not pass any invalid chunk");
    for (height, chunk_hash) in collected {
        assert!(!node.store().exists(
            DBCol::spice_invalid_chunks(),
            &get_spice_invalid_chunk_key(*height, chunk_hash)
        ));
        for col in [DBCol::PartialChunks, DBCol::Chunks] {
            assert!(!node.store().exists(col, chunk_hash.as_ref()));
        }
    }

    for (height, _) in stored_invalid_chunks(&node) {
        assert!(height >= chunk_tail, "invalid chunk at height {height}, chunk_tail {chunk_tail}");
    }

    let producer = env.node(malicious_node);
    let producer_chunk_tail = producer.chunk_tail();
    for (height, _) in stored_invalid_chunks(&producer) {
        assert!(
            height >= producer_chunk_tail,
            "producer kept invalid chunk at height {height}, chunk_tail {producer_chunk_tail}",
        );
    }
}

fn stored_invalid_chunks(node: &TestLoopNode) -> HashSet<(BlockHeight, ChunkHash)> {
    node.store()
        .iter(DBCol::spice_invalid_chunks())
        .map(|(key, _)| get_spice_invalid_chunk_key_rev(&key).unwrap())
        .collect()
}

#[spice_only_test]
fn test_spice_lagging_executor_with_shard_rotation() {
    init_test_logger();

    // Setup: a node tracks a different shard each epoch and its chunk applies can be slowed.
    // GC removes the state of shards a node no longer tracks, so the node's execution must fall
    // more epochs behind its head than GC keeps.
    let epoch_length = 10;
    let gc_num_epochs_to_keep = 3;
    let lag_epochs = gc_num_epochs_to_keep + 1;
    // Each shard comes back only after the lag, so no catch-up of a shard replaces state the
    // lagging executor still applies.
    let num_shards = lag_epochs + 2;
    // More epochs than the test runs.
    let num_epochs = 100;
    let lagging = create_account_id("lagging");
    let schedule: Vec<Vec<ShardId>> =
        (0..num_epochs).map(|epoch_height| vec![ShardId::new(epoch_height % num_shards)]).collect();
    let apply_delay: Arc<RwLock<Option<Duration>>> = Arc::new(RwLock::new(None));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .num_shards(num_shards as usize)
        .epoch_length(epoch_length)
        .gc_num_epochs_to_keep(gc_num_epochs_to_keep)
        .add_non_validator_client(&lagging)
        .config_modifier(move |config, index| {
            // Validators come first, so the validator is node 0 and the lagging node node 1.
            if index == 0 {
                // The validator keeps the data the lagging node fetches from it.
                config.gc.gc_num_epochs_to_keep = num_epochs;
            } else {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
            }
        })
        .task_delay_fn({
            let apply_delay = apply_delay.clone();
            let lagging = lagging.clone();
            move |account_id, task_name| {
                if account_id == &lagging && task_name == "apply_chunks" {
                    *apply_delay.read()
                } else {
                    None
                }
            }
        })
        .build();
    // GC removes old shard state only once execution is past the epochs it keeps.
    env.validator_runner().run_until_head_height((gc_num_epochs_to_keep + 1) * epoch_length);

    // Apply: the lagging node's execution falls `lag_epochs` epochs behind its head, while its
    // head moves to new shards, evicts executors, unloads memtries and GCs shard state.
    // At most one block applied per two blocks produced.
    let block_production_delay = env.validator().client().config.min_block_production_delay.get();
    *apply_delay.write() = Some(2 * block_production_delay);
    let lag = lag_epochs * epoch_length;
    env.runner_for_account(&lagging).run_until(
        |node| node.head().height >= node.last_executed().height + lag,
        // The lag grows by one block per two blocks produced.
        4 * block_production_delay * lag as u32,
    );
    *apply_delay.write() = None;

    // Check: once applies are fast again, the lagging node executes up to its head.
    let head_height = env.node_for_account(&lagging).head().height;
    env.runner_for_account(&lagging).run_until_executed_height(head_height);
}

#[spice_only_test]
fn test_spice_executor_applies_shard_after_rotating_out() {
    init_test_logger();

    // Setup: a node tracks a different shard each epoch, so at an epoch switch it stops tracking
    // the shard of the epoch that ends, and its apply results can arrive late.
    let epoch_length = 10;
    let num_shards: u64 = 3;
    // More epochs than the test runs.
    let num_epochs = 100;
    let rotating = create_account_id("rotating");
    let schedule: Vec<Vec<ShardId>> =
        (0..num_epochs).map(|epoch_height| vec![ShardId::new(epoch_height % num_shards)]).collect();
    let apply_result_delay = Arc::new(RwLock::new(Duration::ZERO));
    let mut env = TestLoopBuilder::new()
        .validators(1, 0)
        .num_shards(num_shards as usize)
        .epoch_length(epoch_length)
        .add_non_validator_client(&rotating)
        .config_modifier(move |config, index| {
            // Validators come first, so the rotating node is node 1.
            if index == 1 {
                config.tracked_shards_config = TrackedShardsConfig::Schedule(schedule.clone());
            }
        })
        .spice_apply_result_delay_fn({
            let apply_result_delay = apply_result_delay.clone();
            let rotating = rotating.clone();
            move |account_id| {
                if account_id == &rotating { *apply_result_delay.read() } else { Duration::ZERO }
            }
        })
        .build();
    env.runner_for_account(&rotating).run_until_new_epoch();
    env.runner_for_account(&rotating).run_until_new_epoch();
    let (rotated_out_shard_uid, last_height) = {
        let node = env.node_for_account(&rotating);
        let head = node.head();
        let tracked =
            node.client().shard_tracker.tracked_shard_uids(&head.prev_block_hash).unwrap();
        let epoch_start_height =
            node.client().epoch_manager.get_epoch_start_height(&head.last_block_hash).unwrap();
        (tracked[0], epoch_start_height + epoch_length - 1)
    };
    let next_epoch_start_height = last_height + 1;
    env.runner_for_account(&rotating).run_until_head_height(last_height - 1);

    // Apply: the result of the epoch's last apply arrives after the head enters the next epoch,
    // where the node no longer tracks the shard.
    let block_production_delay = env.validator().client().config.min_block_production_delay.get();
    // Longer than the two blocks up to the next epoch's first block.
    *apply_result_delay.write() = 3 * block_production_delay;
    env.runner_for_account(&rotating).run_until_head_height(next_epoch_start_height);
    assert!(env.node_for_account(&rotating).last_executed().height < last_height);
    *apply_result_delay.write() = Duration::ZERO;

    // Check: the node executes past the epoch switch, and drops the memtrie of the shard it
    // rotated out of once its final execution head is in the next epoch.
    env.runner_for_account(&rotating).run_until(
        |node| {
            let final_execution_head =
                node.client().chain.chain_store().spice_final_execution_head().unwrap();
            final_execution_head.height >= next_epoch_start_height
        },
        Duration::seconds(10),
    );
    let node = env.node_for_account(&rotating);
    let tries = node.client().runtime_adapter.get_tries();
    assert!(tries.get_memtries(rotated_out_shard_uid).is_none());
    let tracked =
        node.client().shard_tracker.tracked_shard_uids(&node.head().prev_block_hash).unwrap();
    assert!(tries.get_memtries(tracked[0]).is_some());
}
