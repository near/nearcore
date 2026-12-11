use crate::setup::builder::TestLoopBuilder;
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::setup::state::NodeExecutionData;
use itertools::Itertools;
use near_async::messaging::CanSend;
use near_async::test_loop::TestLoopV2;
use near_async::test_loop::data::TestLoopData;
use near_async::time::Duration;
use near_chain::Error;
use near_chain::types::Tip;
use near_chain_configs::test_genesis::ValidatorsSpec;
use near_client::{PrepareTransactionsJobCounts, ProcessTxRequest};
use near_o11y::testonly::init_test_logger;
use near_primitives::block::ChunkType;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::create_user_test_signer;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{AccountId, Balance, BlockHeight, BlockHeightDelta};
use std::collections::HashSet;
use std::sync::Arc;

/// N block/chunk producer nodes. 1 shard.
fn setup(num_nodes: usize, epoch_length: BlockHeightDelta) -> TestLoopEnv {
    let accounts =
        (0..num_nodes).map(|i| format!("account{i}").parse().unwrap()).collect::<Vec<AccountId>>();
    let account_names = accounts.iter().map(|acc| acc.as_str()).collect_vec();
    let shard_layout = ShardLayout::single_shard();
    let validators_spec = ValidatorsSpec::desired_roles(&account_names, &[]);
    TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .shard_layout(shard_layout)
        .validators_spec(validators_spec)
        .add_user_accounts(&accounts, Balance::from_near(10_000))
        .genesis_height(10000)
        .config_modifier(|config, _| {
            config.enable_early_prepare_transactions = true;
        })
        .build()
}

/// Very long epochs, no epoch switches in the test.
const LONG_EPOCH_LENGTH: BlockHeightDelta = 100_000;

/// Submit a few transactions which send 1 mNEAR from account0 to account1
fn submit_transactions(
    node_datas: &[NodeExecutionData],
    base_block_hash: CryptoHash,
    nonce_counter: &mut u64,
) {
    let account0: AccountId = "account0".parse().unwrap();
    let account0_signer = &create_user_test_signer(&account0).into();
    let account1: AccountId = "account1".parse().unwrap();

    for _ in 0..4 {
        let tx = SignedTransaction::send_money(
            *nonce_counter,
            account0.clone(),
            account1.clone(),
            &account0_signer,
            Balance::from_millinear(1),
            base_block_hash,
        );
        *nonce_counter += 1;

        node_datas[0].rpc_handler_sender.send(ProcessTxRequest {
            transaction: tx.into(),
            is_forwarded: false,
            check_only: false,
        });
    }
}

fn get_tip(test_loop_data: &TestLoopData, node_datas: &[NodeExecutionData]) -> Arc<Tip> {
    test_loop_data.get(&node_datas[0].client_sender.actor_handle()).client.chain.head().unwrap()
}

/// Run the chain until all nodes reach the next height.
/// Waiting for all nodes makes the tests more consistent.
fn run_until_next_height(test_loop: &mut TestLoopV2, node_datas: &[NodeExecutionData]) {
    let initial_height = get_tip(&test_loop.data, node_datas).height;
    test_loop.run_until(
        |tl_data| {
            let cur_height = node_datas
                .iter()
                .map(|node_data| {
                    tl_data
                        .get(&node_data.client_sender.actor_handle())
                        .client
                        .chain
                        .head()
                        .unwrap()
                        .height
                })
                .min()
                .unwrap();
            cur_height > initial_height
        },
        Duration::seconds(5),
    );
}

#[derive(Default)]
struct ChainTxs {
    txs: Vec<SignedTransaction>,
    num_blocks_with_txs: usize,
    num_missing_chunks: usize,
    num_missing_blocks: u64,
}

fn collect_chain_txs(
    start_height: BlockHeight,
    test_loop: &TestLoopV2,
    node_datas: &[NodeExecutionData],
) -> ChainTxs {
    let mut result: ChainTxs = ChainTxs::default();

    let chain = &test_loop.data.get(&node_datas[0].client_sender.actor_handle()).client.chain;
    let last_height = chain.head().unwrap().height;

    for height in start_height..=last_height {
        let block = match chain.get_block_by_height(height) {
            Ok(block) => block,
            Err(Error::DBNotFoundErr(_)) => {
                result.num_missing_blocks += 1;
                continue;
            }
            Err(e) => panic!("Error reading block: {}", e),
        };

        let mut contains_txs = false;
        for chunk in block.chunks().iter() {
            match chunk {
                ChunkType::Old(_) => {
                    result.num_missing_chunks += 1;
                }
                ChunkType::New(chunk_header) => {
                    let chunk = chain.get_chunk(chunk_header.chunk_hash()).unwrap();
                    for tx in chunk.into_transactions() {
                        result.txs.push(tx.into_signed().expect("no ECCs in this test"));
                        contains_txs = true;
                    }
                }
            }
        }
        if contains_txs {
            result.num_blocks_with_txs += 1;
        }
    }

    result
}

fn assert_no_duplicates(chain_txs: &ChainTxs) {
    let mut observed_txs = HashSet::new();

    for tx in &chain_txs.txs {
        if observed_txs.contains(&tx.get_hash()) {
            panic!("Transaction {:?} occurs twice!", tx);
        }
        observed_txs.insert(tx.hash());
    }
}

fn assert_all_included(chain_txs: &ChainTxs, nonce_counter: u64) {
    let mut observed_nonces =
        chain_txs.txs.iter().map(|tx| tx.transaction.nonce().nonce()).collect_vec();
    observed_nonces.sort();
    for i in 1..nonce_counter {
        if observed_nonces[(i - 1) as usize] != i {
            panic!("Transaction with nonce {} is missing! (all nonces: {:?})", i, observed_nonces);
        }
    }
}

/// Sum of the prepare-transactions job counts of all nodes. Only the next height's chunk
/// producer starts and uses a job, so the sum counts one job per height.
fn prepare_job_counts(
    test_loop_data: &TestLoopData,
    node_datas: &[NodeExecutionData],
) -> PrepareTransactionsJobCounts {
    let mut total = PrepareTransactionsJobCounts::default();
    for node_data in node_datas {
        let client = &test_loop_data.get(&node_data.client_sender.actor_handle()).client;
        let counts = client.chunk_producer.prepare_transactions_job_counts;
        total.started += counts.started;
        total.result_used += counts.result_used;
        total.result_not_found += counts.result_not_found;
        total.error += counts.error;
    }
    total
}

/// The jobs counted in `after` but not in `before`.
fn counts_since(
    before: PrepareTransactionsJobCounts,
    after: PrepareTransactionsJobCounts,
) -> PrepareTransactionsJobCounts {
    PrepareTransactionsJobCounts {
        started: after.started - before.started,
        result_used: after.result_used - before.result_used,
        result_not_found: after.result_not_found - before.result_not_found,
        error: after.error - before.error,
    }
}

/// Test that early transaction preparation works as expected on the happy path
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_early_prepare_tx_basic() {
    init_test_logger();

    let mut env = setup(2, LONG_EPOCH_LENGTH);
    let start_height = get_tip(&env.test_loop.data, &env.node_datas).height;
    let counts_before = prepare_job_counts(&env.test_loop.data, &env.node_datas);

    // Run the chain for a few heights, submit some transactions at each height
    let mut nonce_counter = 1;
    for _ in 0..5 {
        let block_hash = get_tip(&env.test_loop.data, &env.node_datas).last_block_hash;
        submit_transactions(&env.node_datas, block_hash, &mut nonce_counter);
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Run for a few more heights to make sure that all transactions were picked up
    for _ in 0..5 {
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Collect transactions included in chunks
    let chain_txs = collect_chain_txs(start_height, &env.test_loop, &env.node_datas);

    // Make sure that all transactions were included, none were rejected/lost.
    assert_all_included(&chain_txs, nonce_counter);

    // Make sure that no transactions were included twice
    assert_no_duplicates(&chain_txs);

    // There were at least 3 blocks with some transactions inside
    assert!(chain_txs.num_blocks_with_txs > 3);

    // No missing chunks and blocks
    assert_eq!(chain_txs.num_missing_chunks, 0);
    assert_eq!(chain_txs.num_missing_blocks, 0);

    // Job counts have the right values - all jobs were successfully started and used
    let counts =
        counts_since(counts_before, prepare_job_counts(&env.test_loop.data, &env.node_datas));
    assert_eq!(counts.started, 10);
    assert_eq!(counts.result_used, 10);
    assert_eq!(counts.result_not_found, 0);
    assert_eq!(counts.error, 0);
}

/// Test that early transaction preparation works as expected when there is a missing chunk
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_early_prepare_tx_missing_chunk() {
    init_test_logger();

    let env = setup(2, LONG_EPOCH_LENGTH);
    let start_height = get_tip(&env.test_loop.data, &env.node_datas).height;

    // Drop a chunk 3 heights after the start height
    let start_height_after_epoch = start_height - 10000; // genesis height from setup()
    let shard_id = ShardLayout::single_shard().shard_ids().next().unwrap();
    let mut drop_map = vec![true; 1000];
    drop_map[start_height_after_epoch as usize + 3] = false;
    let mut env = env.drop(DropCondition::ChunksProducedByHeight(
        std::iter::once((shard_id, drop_map)).collect(),
    ));
    let counts_before = prepare_job_counts(&env.test_loop.data, &env.node_datas);

    // Run the chain for a few heights, submit some transactions at each height
    let mut nonce_counter = 1;
    for _ in 0..5 {
        let block_hash = get_tip(&env.test_loop.data, &env.node_datas).last_block_hash;
        submit_transactions(&env.node_datas, block_hash, &mut nonce_counter);
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Make sure that there was a missing chunk during those 5 blocks
    assert_eq!(
        collect_chain_txs(start_height, &env.test_loop, &env.node_datas).num_missing_chunks,
        1
    );

    // Run for a few more heights to make sure that all transactions were picked up
    for _ in 0..5 {
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Collect transactions included in chunks
    let chain_txs = collect_chain_txs(start_height, &env.test_loop, &env.node_datas);

    // Make sure that all transactions were included, none were rejected/lost.
    assert_all_included(&chain_txs, nonce_counter);

    // Make sure that no transactions were included twice
    assert_no_duplicates(&chain_txs);

    // There were at least 3 blocks with some transactions inside
    assert!(chain_txs.num_blocks_with_txs > 3);

    // One missing chunk, no missing blocks.
    assert_eq!(chain_txs.num_missing_chunks, 1);
    assert_eq!(chain_txs.num_missing_blocks, 0);

    // Job counts have the right values
    let counts =
        counts_since(counts_before, prepare_job_counts(&env.test_loop.data, &env.node_datas));
    assert_eq!(counts.started, 10);

    // One job was not used because of the missing chunk
    assert_eq!(counts.result_used, 9);
    assert_eq!(counts.result_not_found, 1);
    assert_eq!(counts.error, 0);
}

/// Test that early transaction preparation works as expected when there is a missing block
///
/// The situation looks like this:
/// 10005 -> 10006 -> 10007
///              \------------> 10008 -> 10009
///
/// A block is always processed before preparing transactions for the next chunk, so ideally all
/// jobs should be found and used. However sometimes testloop can cause weird timing issues where
/// one of the jobs doesn't start in time.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_early_prepare_tx_missing_block() {
    init_test_logger();

    // `DropCondition::BlocksByHeight` doesn't work well with 2 nodes, the chain gets stuck. With 4 nodes it works fine.
    let env = setup(4, LONG_EPOCH_LENGTH);
    let start_height = get_tip(&env.test_loop.data, &env.node_datas).height;

    // Drop a block 3 heights after the start height
    let mut env =
        env.drop(DropCondition::BlocksByHeight(std::iter::once(start_height + 3).collect()));
    let counts_before = prepare_job_counts(&env.test_loop.data, &env.node_datas);

    // Run the chain for a few heights, submit some transactions at each height
    let mut nonce_counter = 1;
    // Use one block hash for all transactions. Preparing using the latest hash can sometimes cause the transactions
    // to get rejected when they are prepared on top of the missing block, which isn't on the canonical chain.
    let tx_block_hash = get_tip(&env.test_loop.data, &env.node_datas).last_block_hash;
    for _ in 0..5 {
        submit_transactions(&env.node_datas, tx_block_hash, &mut nonce_counter);
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Make sure that there was a missing block during those 5 blocks
    assert_eq!(
        collect_chain_txs(start_height, &env.test_loop, &env.node_datas).num_missing_blocks,
        1
    );

    // Run for a few more heights to make sure that all transactions were picked up
    for _ in 0..5 {
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Collect transactions included in chunks
    let chain_txs = collect_chain_txs(start_height, &env.test_loop, &env.node_datas);

    // Make sure that all transactions were included, none were rejected/lost.
    assert_all_included(&chain_txs, nonce_counter);

    // Make sure that no transactions were included twice
    assert_no_duplicates(&chain_txs);

    // There were at least 3 blocks with some transactions inside
    assert!(chain_txs.num_blocks_with_txs > 3);

    // No missing chunks. One missing block.
    assert_eq!(chain_txs.num_missing_chunks, 0);
    assert_eq!(chain_txs.num_missing_blocks, 1);

    // Job counts have the right values
    let counts =
        counts_since(counts_before, prepare_job_counts(&env.test_loop.data, &env.node_datas));
    assert_eq!(counts.started, 11);

    // One job was not used because of the missing block

    // If (used, not_found) changes to (9, 1), it's ok to change the asserts.
    // Ideally it would be (10, 0), but it depends on the timing and sometimes
    // testloop delays can cause a job to not start in time.
    assert_eq!(counts.result_used, 10);
    assert_eq!(counts.result_not_found, 0);
    assert_eq!(counts.error, 0);
}

/// Test that early transaction preparation works as expected when there is an epoch switch
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_early_prepare_tx_epoch_switch() {
    init_test_logger();

    let short_epoch_length = 6;
    let mut env = setup(2, short_epoch_length);
    let start_tip = get_tip(&env.test_loop.data, &env.node_datas);
    let start_height = start_tip.height;
    let counts_before = prepare_job_counts(&env.test_loop.data, &env.node_datas);

    // Run the chain for a few heights, submit some transactions at each height
    let mut nonce_counter = 1;
    for _ in 0..5 {
        let block_hash = get_tip(&env.test_loop.data, &env.node_datas).last_block_hash;
        submit_transactions(&env.node_datas, block_hash, &mut nonce_counter);
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // Make sure that the epoch switch happened while submitting transactions
    assert_eq!(start_tip.next_epoch_id, get_tip(&env.test_loop.data, &env.node_datas).epoch_id);

    // Run for a few more heights to make sure that all transactions were picked up
    for _ in 0..2 {
        run_until_next_height(&mut env.test_loop, &env.node_datas);
    }

    // There should be only one epoch switch in the test
    assert_eq!(start_tip.next_epoch_id, get_tip(&env.test_loop.data, &env.node_datas).epoch_id);

    // Collect transactions included in chunks
    let chain_txs = collect_chain_txs(start_height, &env.test_loop, &env.node_datas);

    // Make sure that all transactions were included, none were rejected/lost.
    assert_all_included(&chain_txs, nonce_counter);

    // Make sure that no transactions were included twice
    assert_no_duplicates(&chain_txs);

    // There were at least 3 blocks with some transactions inside
    assert!(chain_txs.num_blocks_with_txs > 3);

    // No missing chunks and blocks
    assert_eq!(chain_txs.num_missing_chunks, 0);
    assert_eq!(chain_txs.num_missing_blocks, 0);

    // Job counts have the right values
    // 1 job was not used because of the epoch switch
    let counts =
        counts_since(counts_before, prepare_job_counts(&env.test_loop.data, &env.node_datas));
    assert_eq!(counts.started, 7);
    assert_eq!(counts.result_used, 6);
    assert_eq!(counts.result_not_found, 1);
    assert_eq!(counts.error, 0);
}
