use crate::cluster::{ClusterBuilder, Node, sleep, test_contract};
use assert_matches::assert_matches;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_crypto::{InMemorySigner, KeyType, Signer};
use near_primitives::action::{Action, FunctionCallAction, TransferAction};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, BlockId, BlockReference, Gas, Nonce};
use near_primitives::views::FinalExecutionStatus;
use std::collections::HashMap;

#[ignore_spice(
    "TODO(spice-test): the archival node cannot serve an early block after GC: UNKNOWN_BLOCK, DB Not Found Error: epoch block"
)]
#[test]
fn ultra_slow_test_replay_chain_from_archive() {
    // Setup: two validators that track only their own shards, an RPC node and an archival node
    // that track all five shards, and GC that runs well before the workload ends.
    let epoch_length = 10;
    let gc_num_epochs_to_keep = 3;
    let gc_blocks_limit = 5;
    let mut cluster = ClusterBuilder::new()
        .validators(2)
        .non_validators(2)
        .shards(5)
        .epoch_length(epoch_length)
        .genesis(|genesis| {
            genesis.config.genesis_height = 0;
            let boundaries = ["fff", "kkk", "ppp", "uuu"].map(|account| account.parse().unwrap());
            #[allow(deprecated)]
            let shard_layout = ShardLayout::v1(boundaries.to_vec(), None, 2);
            genesis.config.shard_layout = shard_layout;
            genesis.config.block_producer_kickout_threshold = 0;
            genesis.config.chunk_producer_kickout_threshold = 0;
        })
        .config(move |config| {
            config.consensus.state_sync_p2p_timeout = Duration::milliseconds(500);
            config.gc.gc_num_epochs_to_keep = gc_num_epochs_to_keep;
            config.gc.gc_blocks_limit = gc_blocks_limit;
            config.gc.gc_step_period = Duration::milliseconds(100);
        })
        .node_config(0, |config| config.tracked_shards_config = Some(TrackedShardsConfig::NoShards))
        .node_config(1, |config| config.tracked_shards_config = Some(TrackedShardsConfig::NoShards))
        .node_config(2, |config| {
            config.tracked_shards_config = Some(TrackedShardsConfig::AllShards)
        })
        .node_config(3, |config| {
            config.tracked_shards_config = Some(TrackedShardsConfig::AllShards);
            config.archive = true;
        })
        .start();
    let rpc = &cluster.nodes[2];
    rpc.wait_for_height(5, Duration::seconds(60));

    // Setup: one account in each shard, each created by a validator and holding the test
    // contract.
    let mut nonces = HashMap::new();
    let mut next_nonce = |signer: &Signer| -> Nonce {
        let nonce = nonces.entry(signer.get_account_id()).or_insert_with(|| rpc.next_nonce(signer));
        *nonce += 1;
        *nonce - 1
    };
    let validators: Vec<Signer> = cluster.nodes[..2].iter().map(Node::signer).collect();
    let mut accounts = vec![];
    for (index, prefix) in ["aaa", "ggg", "lll", "rrr", "vvv"].into_iter().enumerate() {
        let creator = &validators[index % validators.len()];
        let account_id = format!("{prefix}.{}", creator.get_account_id()).parse().unwrap();
        let account = InMemorySigner::from_seed(account_id, KeyType::ED25519, prefix);
        let create = SignedTransaction::create_account(
            next_nonce(creator),
            creator.get_account_id(),
            account.get_account_id(),
            Balance::from_near(1000),
            account.public_key(),
            creator,
            rpc.head_hash(),
        );
        let outcome = rpc.send_tx_and_wait(&create);
        assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_), "{outcome:?}");
        accounts.push(account);
    }
    for account in &accounts {
        let deploy = SignedTransaction::deploy_contract(
            next_nonce(account),
            &account.get_account_id(),
            test_contract("backwards_compatible_rs_contract.wasm"),
            account,
            rpc.head_hash(),
        );
        let outcome = rpc.send_tx_and_wait(&deploy);
        assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_), "{outcome:?}");
    }

    // Apply: until GC has run for a while, keep sending transfers between the accounts, which
    // cross shards, and writes and reads of the contracts' storage.
    let last_workload_height = epoch_length * (gc_num_epochs_to_keep + 2) + gc_blocks_limit;
    let mut step: u64 = 0;
    while rpc.head_height() <= last_workload_height {
        let block_hash = rpc.head_hash();
        let txs: Vec<SignedTransaction> = match step % 3 {
            0 => {
                let from = &accounts[step as usize % accounts.len()];
                let to = &accounts[(step as usize + 1) % accounts.len()];
                vec![SignedTransaction::from_actions(
                    next_nonce(from),
                    from.get_account_id(),
                    to.get_account_id(),
                    from,
                    vec![Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) })],
                    block_hash,
                )]
            }
            kind => {
                let (method, args) = if kind == 1 {
                    let mut key_value = step.to_le_bytes().to_vec();
                    key_value.extend(step.to_le_bytes());
                    ("write_key_value", key_value)
                } else {
                    ("read_value", (step - 1).to_le_bytes().to_vec())
                };
                accounts
                    .iter()
                    .map(|account| {
                        SignedTransaction::from_actions(
                            next_nonce(account),
                            account.get_account_id(),
                            account.get_account_id(),
                            account,
                            vec![Action::FunctionCall(Box::new(FunctionCallAction {
                                method_name: method.to_string(),
                                args: args.clone(),
                                gas: Gas::from_teragas(300),
                                deposit: Balance::ZERO,
                            }))],
                            block_hash,
                        )
                    })
                    .collect()
            }
        };
        for tx in &txs {
            rpc.send_tx_async(tx);
        }
        step += 1;
        sleep(Duration::milliseconds(500));
    }

    // Check: the archival node still has an early block, and GC removed it from the other
    // nodes.
    let early_height = gc_blocks_limit - 1;
    for (index, node) in cluster.nodes.iter().enumerate() {
        let block = node.try_block(BlockReference::BlockId(BlockId::Height(early_height)));
        if index == 3 {
            assert!(block.is_ok(), "the archival node lost block {early_height}: {block:?}");
        } else {
            assert!(block.is_err(), "node {index} still has block {early_height}");
        }
    }

    // Apply: stop the nodes and replay the chain from genesis on the archival node.
    let end_height = rpc.head_height() + 1;
    cluster.nodes[2].wait_for_height(end_height, Duration::seconds(30));
    for node in &mut cluster.nodes {
        node.kill();
    }
    let end_height = end_height.to_string();
    let replay = cluster.nodes[3].run_neard(&[
        "replay-archive",
        "--start-height",
        "0",
        "--end-height",
        &end_height,
    ]);

    // Check: the replay succeeds.
    assert!(replay.status.success(), "{}", String::from_utf8_lossy(&replay.stderr));
}
