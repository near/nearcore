use crate::env::nightshade_setup::TestEnvNightshadeSetupExt;
use crate::env::test_env::TestEnv;
use borsh::BorshDeserialize;
use near_async::ActorSystem;
use near_chain::Provenance;
use near_chain_configs::{Genesis, MutableConfigValue};
use near_client::ProcessTxResponse;
use near_client::archive::cold_store_actor::create_cold_store_actor;
use near_crypto::{InMemorySigner, KeyType, Signer};
use near_epoch_manager::EpochManager;
use near_o11y::testonly::init_test_logger;
use near_primitives::block::Tip;
use near_primitives::sharding::ShardChunk;
use near_primitives::transaction::{
    Action, DeployContractAction, ECC_METHOD_NAME, EccTransaction, SignedTransaction,
};
use near_primitives::types::{Balance, Gas};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives_core::hash::CryptoHash;
use near_primitives_core::types::AccountId;
use near_store::archive::cold_storage::{
    test_copy_all_data_to_cold, update_cold_db, update_cold_head,
};
use near_store::db::metadata::{DB_VERSION, DbKind};
use near_store::db::{DBIterator, DBSlice, DBTransaction, Database, StoreStatistics};
use near_store::test_utils::create_test_node_storage_with_cold;
use near_store::{COLD_HEAD_KEY, DBCol, HEAD_KEY, Store, set_genesis_height};
use nearcore::NearConfig;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;
use strum::IntoEnumIterator;

/// Hot database for `update_cold_db` that panics on any State read. Cold storage must
/// copy State from TrieChanges, not read it from the hot State column.
struct NoStateReadsDB {
    hot_store: Store,
}

fn assert_not_state(col: DBCol) {
    assert_ne!(col, DBCol::State, "update_cold_db must not read State from the hot db");
}

impl Database for NoStateReadsDB {
    fn get_raw_bytes(&self, col: DBCol, key: &[u8]) -> Option<DBSlice<'_>> {
        assert_not_state(col);
        self.hot_store.database().get_raw_bytes(col, key)
    }
    fn iter<'a>(&'a self, col: DBCol) -> DBIterator<'a> {
        assert_not_state(col);
        self.hot_store.database().iter(col)
    }
    fn iter_prefix<'a>(&'a self, col: DBCol, key_prefix: &'a [u8]) -> DBIterator<'a> {
        assert_not_state(col);
        self.hot_store.database().iter_prefix(col, key_prefix)
    }
    fn iter_range<'a>(
        &'a self,
        col: DBCol,
        lower_bound: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
    ) -> DBIterator<'a> {
        assert_not_state(col);
        self.hot_store.database().iter_range(col, lower_bound, upper_bound)
    }
    fn iter_raw_bytes<'a>(&'a self, col: DBCol) -> DBIterator<'a> {
        assert_not_state(col);
        self.hot_store.database().iter_raw_bytes(col)
    }
    fn write(&self, _batch: DBTransaction) {
        unreachable!("update_cold_db must not write to the hot db");
    }
    fn flush(&self) {}
    fn compact(&self) {}
    fn get_store_statistics(&self) -> Option<StoreStatistics> {
        None
    }
    fn create_checkpoint(
        &self,
        _path: &std::path::Path,
        _columns_to_keep: Option<&[DBCol]>,
    ) -> anyhow::Result<()> {
        unreachable!("update_cold_db must not checkpoint the hot db");
    }
}

fn check_key(first_store: &Store, second_store: &Store, col: DBCol, key: &[u8]) {
    let pretty_key = near_fmt::StorageKey(key);
    tracing::debug!(?col, ?pretty_key, "checking");

    let first_res = first_store.get(col, key);
    let second_res = second_store.get(col, key);

    assert_eq!(first_res, second_res, "col: {:?} key: {:?}", col, pretty_key);
}

fn check_iter(
    first_store: &Store,
    second_store: &Store,
    col: DBCol,
    no_check_rules: &Vec<Box<dyn Fn(DBCol, &Box<[u8]>, &Box<[u8]>) -> bool>>,
) -> u64 {
    let mut num_checks = 0;
    for (key, value) in first_store.iter(col) {
        let mut check = true;
        for no_check in no_check_rules {
            if no_check(col, &key, &value) {
                check = false;
            }
        }
        if check {
            check_key(first_store, second_store, col, &key);
            num_checks += 1;
        }
    }
    num_checks
}

fn test0() -> AccountId {
    "test0".parse().unwrap()
}

fn test1() -> AccountId {
    "test1".parse().unwrap()
}

fn create_tx_send_money(nonce: u64, signer: &Signer, block_hash: CryptoHash) -> SignedTransaction {
    SignedTransaction::send_money(
        nonce,
        test0(),
        test1(),
        signer,
        Balance::from_yoctonear(1),
        block_hash,
    )
}

fn create_tx_deploy_contract(
    height: u64,
    signer: &Signer,
    block_hash: CryptoHash,
) -> SignedTransaction {
    let code = near_test_contracts::rs_contract().to_vec();
    let action = DeployContractAction { code };
    let action = Action::DeployContract(action);
    SignedTransaction::from_actions(height, test0(), test0(), signer, vec![action], block_hash)
}

/// Deploys to test1 a contract that accepts every external call.
fn create_tx_deploy_ecc_contract(block_hash: CryptoHash) -> SignedTransaction {
    let code = near_test_contracts::wat_contract(&format!(
        r#"(module (func (export "{ECC_METHOD_NAME}")))"#
    ));
    let action = Action::DeployContract(DeployContractAction { code });
    let signer = InMemorySigner::test_signer(&test1());
    SignedTransaction::from_actions(1, test1(), test1(), &signer, vec![action], block_hash)
}

fn create_tx_function_call(
    nonce: u64,
    signer: &Signer,
    block_hash: CryptoHash,
) -> SignedTransaction {
    let action = Action::function_call("write_random_value", vec![], Gas::from_teragas(100));
    SignedTransaction::from_actions(nonce, test0(), test0(), signer, vec![action], block_hash)
}

/// Deploying test contract and calling write_random_value 5 times every block for 4 epochs.
/// Also doing 5 send transactions and an external call every block.
/// 4 epochs, because this test does not cover gc behavior.
/// After every block updating a separate database with data from client's storage.
/// After 4 epochs we check that everything, that exists in cold columns
/// of the storage of the client also exists in the database to which we were writing.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_storage_after_commit_of_cold_update() {
    init_test_logger();

    let epoch_length = 5;
    let max_height = epoch_length * 4;

    let mut genesis = Genesis::test(vec![test0(), test1()], 1);
    genesis.config.epoch_length = epoch_length;
    genesis.config.transaction_validity_period = epoch_length * 2;
    genesis.config.min_gas_price = Balance::ZERO;
    let mut env = TestEnv::builder(&genesis.config).nightshade_runtimes(&genesis).build();

    let (storage, ..) = create_test_node_storage_with_cold(DB_VERSION, DbKind::Hot);
    let cold_db = storage.cold_db().unwrap();

    test_copy_all_data_to_cold(&cold_db, &env.clients[0].runtime_adapter.store());

    let mut last_hash = *env.clients[0].chain.genesis().hash();
    for height in 1..max_height {
        let signer = InMemorySigner::test_signer(&test0());
        if height == 1 {
            let tx = create_tx_deploy_contract(height, &signer, last_hash);
            assert_eq!(
                env.rpc_handlers[0].process_tx(tx, false, false),
                ProcessTxResponse::ValidTx
            );
            let tx = create_tx_deploy_ecc_contract(last_hash);
            assert_eq!(
                env.rpc_handlers[0].process_tx(tx, false, false),
                ProcessTxResponse::ValidTx
            );
        }
        // Don't send transactions in last two blocks. Because on last block production a chunk from
        // the next block will be produced and information about these transactions will be written
        // into db. And it is a PAIN to filter it out, especially for Receipts.
        if height + 2 < max_height {
            for i in 0..5 {
                let tx = create_tx_function_call(height * 10 + i, &signer, last_hash);
                assert_eq!(
                    env.rpc_handlers[0].process_tx(tx, false, false),
                    ProcessTxResponse::ValidTx
                );
            }
            for i in 0..5 {
                let tx = create_tx_send_money(height * 10 + i, &signer, last_hash);
                assert_eq!(
                    env.rpc_handlers[0].process_tx(tx, false, false),
                    ProcessTxResponse::ValidTx
                );
            }
            // An external call to the contract deployed on test1 at height 1. The producer packs
            // only a call the contract accepts, and its copy gets a row in the external calls' column.
            if height >= 3 {
                let call = EccTransaction::new(test1(), height.to_le_bytes().to_vec());
                assert_eq!(
                    env.rpc_handlers[0].process_tx(call, false, false),
                    ProcessTxResponse::ValidTx
                );
            }
        }

        let block = env.clients[0].produce_block(height).unwrap().unwrap();
        env.process_block(0, block.clone(), Provenance::PRODUCED);

        let client = &env.clients[0];
        let client_store = client.runtime_adapter.store();
        // assert that we don't read State from db, but from TrieChanges
        let hot_store_without_state_reads =
            Store::new(Arc::new(NoStateReadsDB { hot_store: client_store.clone() }));
        let epoch_id = client.epoch_manager.get_epoch_id(block.hash()).unwrap();
        let shard_layout = client.epoch_manager.get_shard_layout(&epoch_id).unwrap();
        let shard_uids = shard_layout.shard_uids().collect();
        let prev_hash = block.header().prev_hash();
        let resharding_block_hash =
            client.epoch_manager.is_resharding_boundary(prev_hash).unwrap().then_some(prev_hash);
        update_cold_db(
            cold_db,
            &hot_store_without_state_reads,
            &shard_layout,
            &shard_uids,
            &height,
            resharding_block_hash,
            4,
        )
        .unwrap();

        last_hash = *block.hash();
    }

    // We still need to filter out one chunk
    let mut no_check_rules: Vec<Box<dyn Fn(DBCol, &Box<[u8]>, &Box<[u8]>) -> bool>> = vec![];
    no_check_rules.push(Box::new(move |col, _key, value| -> bool {
        if col == DBCol::Chunks {
            let chunk = ShardChunk::try_from_slice(&*value).unwrap();
            if *chunk.prev_block() == last_hash {
                return true;
            }
        }
        false
    }));
    no_check_rules.push(Box::new(move |col, key, _value| -> bool {
        if col == DBCol::ChunkHashesByHeight {
            let height = u64::from_le_bytes(key[0..8].try_into().unwrap());
            if height == max_height {
                return true;
            }
        }
        false
    }));

    for col in DBCol::iter() {
        if !col.is_cold() {
            continue;
        }
        let client_store = env.clients[0].runtime_adapter.store();
        let cold_store = &storage.get_cold_store().unwrap();
        let num_checks = check_iter(client_store, cold_store, col, &no_check_rules);
        // assert that this test actually checks something.  Note that some
        // columns are expected to be empty.
        assert!(
            col == DBCol::StateChangesForSplitStates
                || col == DBCol::StateHeaders
                || col == DBCol::StateShardUIdMapping
                // Empty until EarlyKickout activates.
                || (col == DBCol::ChunkProducers
                    && !ProtocolFeature::EarlyKickout.enabled(PROTOCOL_VERSION))
                || num_checks > 0
        );
    }
}

/// Producing 10 * 5 blocks and updating HEAD of cold storage after each one.
/// After every update checking that HEAD in cold db, COLD_HEAD in hot db and HEAD in hot store are equal.
#[test]
fn test_cold_db_head_update() {
    init_test_logger();

    let epoch_length = 5;
    let max_height = epoch_length * 10;

    let mut genesis = Genesis::test(vec![test0(), test1()], 1);
    genesis.config.epoch_length = epoch_length;
    genesis.config.transaction_validity_period = epoch_length * 2;
    let (storage, ..) = create_test_node_storage_with_cold(DB_VERSION, DbKind::Hot);
    let hot_store = &storage.get_hot_store();
    let cold_store = &storage.get_cold_store().unwrap();
    let cold_db = storage.cold_db().unwrap();
    let mut env = TestEnv::builder(&genesis.config)
        .stores(vec![hot_store.clone()])
        .nightshade_runtimes(&genesis)
        .build();

    for height in 1..max_height {
        env.produce_block(0, height);
        let client_store = env.clients[0].runtime_adapter.store();
        update_cold_head(&cold_db, &client_store, &height).unwrap();

        let head = &client_store.get_ser::<Tip>(DBCol::BlockMisc, HEAD_KEY).unwrap();
        let cold_head_in_hot = hot_store.get_ser::<Tip>(DBCol::BlockMisc, COLD_HEAD_KEY).unwrap();
        let cold_head_in_cold = cold_store.get_ser::<Tip>(DBCol::BlockMisc, HEAD_KEY).unwrap();

        assert_eq!(head, &cold_head_in_cold);
        assert_eq!(head, &cold_head_in_hot);
    }
}

/// Very similar to `test_storage_after_commit_of_cold_update`, but has less transactions,
/// and more importantly SKIPS.
/// Here we are testing that `update_cold_db` handles itself correctly
/// if some heights are not present in blockchain.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cold_db_copy_with_height_skips() {
    init_test_logger();

    let epoch_length = 5;
    let max_height = epoch_length * 4;

    let skips = HashSet::from([1, 4, 5, 7, 11, 14, 16, 19]);

    let mut genesis = Genesis::test(vec![test0(), test1()], 1);
    genesis.config.epoch_length = epoch_length;
    genesis.config.transaction_validity_period = epoch_length * 2;
    genesis.config.min_gas_price = Balance::ZERO;
    let mut env = TestEnv::builder(&genesis.config)
        .nightshade_runtimes_congestion_control_disabled(&genesis)
        .build();

    let (storage, ..) = create_test_node_storage_with_cold(DB_VERSION, DbKind::Hot);
    let cold_db = storage.cold_db().unwrap();

    test_copy_all_data_to_cold(&cold_db, &env.clients[0].runtime_adapter.store());

    let mut last_hash = *env.clients[0].chain.genesis().hash();
    for height in 1..max_height {
        let signer = InMemorySigner::test_signer(&test0());
        // It is still painful to filter out transactions in last two blocks.
        // So, as block 19 is skipped, blocks 17 and 18 shouldn't contain any transactions.
        // So, we shouldn't send any transactions between block 17 and the previous block.
        // And as block 16 is skipped, the previous block to 17 is 15.
        // Therefore, no transactions after block 15.
        if height < 16 {
            for i in 0..5 {
                let tx = create_tx_send_money(height * 10 + i, &signer, last_hash);
                assert_eq!(
                    env.rpc_handlers[0].process_tx(tx, false, false),
                    ProcessTxResponse::ValidTx
                );
            }
        }

        let block = {
            if !skips.contains(&height) {
                let block = env.clients[0].produce_block(height).unwrap().unwrap();
                env.process_block(0, block.clone(), Provenance::PRODUCED);
                Some(block)
            } else {
                None
            }
        };

        let client = &env.clients[0];
        let hot_store = client.runtime_adapter.store();
        let block_hash = hot_store.get_ser::<CryptoHash>(DBCol::BlockHeight, &height.to_le_bytes());
        let Some(block) = block else {
            assert!(block_hash.is_none());
            continue;
        };
        let block_hash = block_hash.unwrap();
        assert!(&block_hash == block.hash());
        let epoch_id = client.epoch_manager.get_epoch_id(&block_hash).unwrap();
        let shard_layout = client.epoch_manager.get_shard_layout(&epoch_id).unwrap();
        let shard_uids = shard_layout.shard_uids().collect();
        let prev_hash = block.header().prev_hash();
        let resharding_block_hash =
            client.epoch_manager.is_resharding_boundary(prev_hash).unwrap().then_some(prev_hash);
        update_cold_db(
            &cold_db,
            hot_store,
            &shard_layout,
            &shard_uids,
            &height,
            resharding_block_hash,
            1,
        )
        .unwrap();
        last_hash = block_hash;
    }

    // We still need to filter out one chunk
    let mut no_check_rules: Vec<Box<dyn Fn(DBCol, &Box<[u8]>, &Box<[u8]>) -> bool>> = vec![];
    no_check_rules.push(Box::new(move |col, _key, value| -> bool {
        if col == DBCol::Chunks {
            let chunk = ShardChunk::try_from_slice(&*value).unwrap();
            if *chunk.prev_block() == last_hash {
                return true;
            }
        }
        false
    }));

    for col in DBCol::iter() {
        if col.is_cold() && col != DBCol::ChunkHashesByHeight {
            let client_store = env.clients[0].runtime_adapter.store();
            let cold_store = storage.get_cold_store().unwrap();
            let num_checks = check_iter(&client_store, &cold_store, col, &no_check_rules);
            // assert that this test actually checks something.  Note that some
            // columns are expected to be empty.
            assert!(
                col == DBCol::StateChangesForSplitStates
                    || col == DBCol::StateHeaders
                    || col == DBCol::StateShardUIdMapping
                    // Empty: this test sends no external calls.
                    || col == DBCol::ExternalCallTransactions
                    // Empty until EarlyKickout activates.
                    || (col == DBCol::ChunkProducers
                        && !ProtocolFeature::EarlyKickout.enabled(PROTOCOL_VERSION))
                    || num_checks > 0
            );
        }
    }
}

/// This test checks that garbage collection does not remove data needed for cold storage copying prematurely.
/// Test flow:
/// - Produce a lot of blocks.
/// - Copy all data to cold storage.
/// - Produce a lot more blocks for hot tail to reach its boundary.
/// - Spawn a cold store loop (just like we do in neard).
/// - Wait 10 seconds.
/// - Check that cold head progressed.
#[test]
fn test_cold_loop_on_gc_boundary() {
    init_test_logger();

    let epoch_length = 5;

    let mut genesis = Genesis::test(vec![test0(), test1()], 1);
    genesis.config.epoch_length = epoch_length;
    genesis.config.transaction_validity_period = epoch_length * 2;

    let (storage, ..) = create_test_node_storage_with_cold(DB_VERSION, DbKind::Hot);
    let hot_store = &storage.get_hot_store();
    let cold_store = &storage.get_cold_store().unwrap();
    let mut env = TestEnv::builder(&genesis.config)
        .enable_split_store(true)
        .save_trie_changes(true)
        .stores(vec![hot_store.clone()])
        .track_all_shards()
        .nightshade_runtimes(&genesis)
        .build();

    let height_delta = env.clients[0].config.gc.gc_num_epochs_to_keep * epoch_length * 2;

    let mut last_hash = *env.clients[0].chain.genesis().hash();

    for height in 1..height_delta {
        let signer = InMemorySigner::test_signer(&test0());
        for i in 0..5 {
            let tx = create_tx_send_money(height * 10 + i, &signer, last_hash);
            assert_eq!(
                env.rpc_handlers[0].process_tx(tx, false, false),
                ProcessTxResponse::ValidTx
            );
        }

        let block = env.clients[0].produce_block(height).unwrap().unwrap();
        env.process_block(0, block.clone(), Provenance::PRODUCED);
        last_hash = *block.hash();
    }

    let cold_db = storage.cold_db().unwrap();
    let mut store_update = cold_db.as_store().store_update();
    set_genesis_height(&mut store_update, &0);
    store_update.commit();

    test_copy_all_data_to_cold(cold_db, hot_store);

    update_cold_head(cold_db, hot_store, &(height_delta - 1)).unwrap();

    for height in height_delta..height_delta * 2 {
        let signer = InMemorySigner::test_signer(&test0());
        for i in 0..5 {
            let tx = create_tx_send_money(height * 10 + i, &signer, last_hash);
            assert_eq!(
                env.rpc_handlers[0].process_tx(tx, false, false),
                ProcessTxResponse::ValidTx
            );
        }

        let block = env.clients[0].produce_block(height).unwrap().unwrap();
        env.process_block(0, block.clone(), Provenance::PRODUCED);
        last_hash = *block.hash();
    }

    let start_cold_head =
        cold_store.get_ser::<Tip>(DBCol::BlockMisc, COLD_HEAD_KEY).unwrap().height;

    let signer =
        InMemorySigner::from_random(AccountId::from_str("test").unwrap(), KeyType::ED25519);

    let mut near_config = NearConfig::new(
        nearcore::config::Config::default(),
        genesis.clone(),
        near_crypto::KeyFile {
            account_id: signer.account_id,
            public_key: signer.public_key,
            secret_key: signer.secret_key,
        },
        MutableConfigValue::new(None, "validator_signer"),
    )
    .unwrap();
    near_config.client_config = env.clients[0].config.clone();
    near_config.config.save_trie_changes = Some(true);

    let epoch_manager = EpochManager::new_arc_handle(hot_store.clone(), &genesis.config, None);
    let shard_tracker = env.clients[0].shard_tracker.clone();
    let (actor, _keep_going) = create_cold_store_actor(
        near_config.config.save_trie_changes,
        &near_config.config.split_storage.clone().unwrap_or_default(),
        near_config.genesis.config.genesis_height,
        hot_store.clone(),
        Some(cold_db),
        epoch_manager,
        shard_tracker,
    )
    .unwrap()
    .unwrap();
    let actor_system = ActorSystem::new();
    let _cold_store_addr = actor_system.spawn_tokio_actor(actor);
    std::thread::sleep(std::time::Duration::from_secs(1));

    let end_cold_head = cold_store.get_ser::<Tip>(DBCol::BlockMisc, COLD_HEAD_KEY).unwrap().height;

    assert!(
        end_cold_head > start_cold_head,
        "Start cold head is {}, end cold head is {}",
        start_cold_head,
        end_cold_head
    );
}
