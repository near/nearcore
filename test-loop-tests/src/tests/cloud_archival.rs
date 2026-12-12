use crate::setup::builder::{ArchivalKind, TestLoopBuilder};
use crate::setup::drop_condition::DropCondition;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::archival_account_id;
use crate::utils::cloud_archival::{
    ReshardingInfo, WriterConfig, add_writer_node, apply_writer_settings,
    assert_blob_stats_are_archived, assert_resharding_epoch_snapshot_forced, assert_store_parity,
    assert_writer_agrees_with_rpc_node, assert_writer_inverse_deltas, bootstrap_historical_reader,
    bootstrap_reader_range, check_account_balance, check_data_at_height_for_shards,
    delete_epoch_sync_hash, epoch_id_at, exec, gc_and_heads_sanity_checks, get_cloud_storage,
    get_local_min_head, get_state_header_for_epoch, get_writer_handle, has_state_root,
    run_node_until, run_receipts_of_every_kind, run_until_one_epoch_after_resharding,
    run_until_resharding_epoch_starts, set_scheduler_run_time, simulate_lagging_shard,
    snapshots_sanity_check, stop_and_restart_node,
};
use assert_matches::assert_matches;
use borsh::to_vec;
use near_async::futures::FutureSpawnerExt;
use near_async::time::Duration;
use near_chain::ChainStoreAccess;
use near_chain::state_sync::derive_epoch_sync_hash;
use near_chain_configs::MIN_GC_NUM_EPOCHS_TO_KEEP;
use near_chain_configs::test_genesis::TestEpochConfigBuilder;
use near_client::archive::cloud_archival_utils::find_snapshot_at_or_before;
use near_client::archive::cloud_archival_utils::save_block_data;
use near_client::archive::cloud_reader_trie_utils::build_shard_tries;
use near_client::archive::cloud_recent_reader::CloudArchivalRecentReader;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block::Block;
use near_primitives::chunk_apply_stats::ChunkApplyStats;
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::errors::EpochError;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::{Receipt, ReceiptOrigin, ReceiptToTxInfo};
use near_primitives::shard_layout::{ShardLayout, get_block_shard_uid};
use near_primitives::sharding::ShardChunk;
use near_primitives::transaction::ExecutionOutcomeWithProof;
use near_primitives::types::{
    AccountId, Balance, BlockHeight, BlockHeightDelta, ShardId, ValidatorInfoIdentifier,
};
use near_primitives::utils::get_block_shard_id_rev;
use near_primitives::utils::{get_block_shard_id, get_outcome_id_block_hash, index_to_bytes};
use near_primitives::version::PROTOCOL_VERSION;
use near_store::adapter::cloud_archival_store::CloudReaderHead;
use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};
use near_store::archive::cloud_storage::CloudStorage;
use near_store::archive::cloud_storage::bucket_config::BucketConfig;
use near_store::archive::cloud_storage::config::create_test_cloud_storage;
use near_store::test_utils::create_test_store;
use near_store::{DBCol, KeyForStateChanges, ShardUId, Store};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Test harness for cloud archival tests. Owns the `TestLoopEnv` and exposes
/// composable action and assertion methods so each test reads as an explicit
/// Arrange-Act-Assert sequence.
struct CloudArchiveHarness {
    env: TestLoopEnv,
    /// Account ID of the first cloud archival writer node.
    writer_id: AccountId,
    /// Epoch length in blocks.
    epoch_length: BlockHeightDelta,
    /// Whether cold (split) storage is enabled on the writer node.
    cold_storage_enabled: bool,
    /// Cadence of state snapshots, passed through to assertions.
    snapshot_every_n_epochs: u64,
    /// Epochs garbage collection keeps, so a test can scale its run off it.
    gc_num_epochs_to_keep: u64,
    /// Cloud archival batch size in blocks.
    batch_size: u32,
    /// Whether the recent reader has taken over the RPC node.
    rpc_taken_over: bool,
    /// Account ID of the historical reader node, set after
    /// `bootstrap_historical_reader()`.
    historical_reader_id: Option<AccountId>,
    /// Post-resharding shard layout when `enable_resharding` was used.
    new_shard_layout: Option<ShardLayout>,
    /// Boundary account of the resharding split when `enable_resharding` was used.
    resharding_boundary: Option<AccountId>,
}

struct CloudArchiveHarnessBuilder {
    cold_storage: bool,
    writer: WriterConfig,
    num_validators: Option<usize>,
    gc_num_epochs_to_keep: u64,
    dropped_block_heights: HashSet<BlockHeight>,
    /// Per-shard chunk-production schedule applied every epoch.
    dropped_chunks_by_shard: HashMap<ShardId, Vec<bool>>,
    /// Whether to schedule a static resharding split.
    resharding_enabled: bool,
    /// Whether the RPC node keeps following the chain once the harness is built, so a
    /// test can start the recent reader on it at a moment of its own choosing.
    dont_take_over_rpc: bool,
    /// Cloud archival batch size in blocks.
    batch_size: u32,
    /// Delay between catch-up batches. Zero by default, so a small batch size
    /// cannot hold catch-up below block production.
    catch_up_throttle: Duration,
    /// Height of the genesis block, left to the test-loop default when unset.
    genesis_height: Option<BlockHeight>,
    /// Chunk gas limit, left to the test-loop default when unset.
    gas_limit: Option<Gas>,
}

impl CloudArchiveHarnessBuilder {
    fn cold_storage(mut self, enabled: bool) -> Self {
        self.cold_storage = enabled;
        self
    }

    fn archive_block_data(mut self, enabled: bool) -> Self {
        self.writer.archive_block_data = enabled;
        self
    }

    fn tracked_shards(mut self, shards: Vec<ShardUId>) -> Self {
        self.writer.tracked_shards = shards;
        self
    }

    fn snapshot_every_n_epochs(mut self, cadence: u64) -> Self {
        self.writer.snapshot_every_n_epochs = cadence;
        self
    }

    fn genesis_height(mut self, height: BlockHeight) -> Self {
        self.genesis_height = Some(height);
        self
    }

    fn gas_limit(mut self, gas_limit: Gas) -> Self {
        self.gas_limit = Some(gas_limit);
        self
    }

    /// Effectively disables GC so the writer retains the bootstrap range for
    /// reader-writer-parity assertions.
    fn disable_gc(mut self) -> Self {
        self.gc_num_epochs_to_keep = 1000;
        self
    }

    /// Sets the number of block-and-chunk-producer validators.
    // TODO(cloud_archival): drop the raised counts once the block drop condition also
    // intercepts `BlockRequest` responses.
    fn validators(mut self, count: usize) -> Self {
        // `drop_blocks_at` / `drop_chunks` need count >= 4 to be observable on
        // the chain; see `blocks_at_heights_matcher` in `test-loop-tests/src/utils/network.rs`.
        assert!(count > 0);
        self.num_validators = Some(count);
        self
    }

    fn drop_blocks_at(mut self, heights: &[BlockHeight]) -> Self {
        self.dropped_block_heights.extend(heights.iter().copied());
        self
    }

    /// `pattern[i] == false` drops the chunk at offset `i` of every epoch.
    fn drop_chunks(mut self, shard_id: ShardId, pattern: Vec<bool>) -> Self {
        self.dropped_chunks_by_shard.insert(shard_id, pattern);
        self
    }

    /// Schedules a static resharding split at the default boundary account in
    /// the successor protocol version.
    fn enable_resharding(mut self) -> Self {
        self.resharding_enabled = true;
        self
    }

    /// Keeps the RPC node following the chain, so the test picks the moment it is taken
    /// over with `start_recent_reader`.
    fn dont_take_over_rpc(mut self) -> Self {
        self.dont_take_over_rpc = true;
        self
    }

    fn batch_size(mut self, batch_size: u32) -> Self {
        self.batch_size = batch_size;
        self
    }

    fn catch_up_throttle(mut self, throttle: Duration) -> Self {
        self.catch_up_throttle = throttle;
        self
    }

    fn build(self) -> CloudArchiveHarness {
        let user_account = CloudArchiveHarness::test_user_account();
        let archival_kind =
            if self.cold_storage { ArchivalKind::ColdAndCloud } else { ArchivalKind::Cloud };
        let writer_id = self.writer.id.clone();
        let snapshot_every_n_epochs = self.writer.snapshot_every_n_epochs;
        let catch_up_throttle = self.catch_up_throttle;
        let has_drops =
            !self.dropped_block_heights.is_empty() || !self.dropped_chunks_by_shard.is_empty();
        let base_shard_layout = CloudArchiveHarness::default_shard_layout();
        let mut builder = TestLoopBuilder::new()
            .shard_layout(base_shard_layout.clone())
            .epoch_length(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH)
            .add_user_account(&user_account, CloudArchiveHarness::USER_BALANCE)
            .enable_archival_node(archival_kind)
            .gc_num_epochs_to_keep(self.gc_num_epochs_to_keep)
            .bucket_config(BucketConfig::with_batch_size_for_test(self.batch_size))
            .config_modifier(move |config, _client_index| {
                if !config.archive {
                    return;
                }
                apply_writer_settings(
                    config,
                    self.writer.archive_block_data,
                    &self.writer.tracked_shards,
                    snapshot_every_n_epochs,
                    catch_up_throttle,
                );
            });
        let mut new_shard_layout = None;
        let mut resharding_boundary = None;
        if self.resharding_enabled {
            let boundary: AccountId =
                CloudArchiveHarness::RESHARDING_BOUNDARY_ACCOUNT.parse().unwrap();
            assert!(
                self.num_validators.is_none(),
                "resharding tests use the default single validator; the explicit \
                 EpochConfigStore does not carry a custom validator seat count"
            );
            let base_epoch_config = TestEpochConfigBuilder::new()
                .shard_layout(base_shard_layout)
                .epoch_length(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH)
                .build();
            let split_base_layout = base_epoch_config.static_shard_layout().unwrap();
            let derived_layout = split_base_layout
                .derive_v3(boundary.clone(), || vec![split_base_layout.clone()])
                .unwrap();
            let new_epoch_config =
                base_epoch_config.clone().with_shard_layout(derived_layout.clone());
            new_shard_layout = Some(derived_layout);
            let epoch_config_store = EpochConfigStore::test(BTreeMap::from_iter([
                (PROTOCOL_VERSION - 1, Arc::new(base_epoch_config)),
                (PROTOCOL_VERSION, Arc::new(new_epoch_config)),
            ]));
            builder = builder
                .protocol_version(PROTOCOL_VERSION - 1)
                .epoch_config_store(epoch_config_store);
            resharding_boundary = Some(boundary);
        }
        if let Some(count) = self.num_validators {
            builder = builder.validators(count, 0);
        }
        if let Some(height) = self.genesis_height {
            builder = builder.genesis_height(height);
        }
        if let Some(gas_limit) = self.gas_limit {
            builder = builder.gas_limit(gas_limit);
        }
        let recent_reader_id: AccountId =
            CloudArchiveHarness::RECENT_READER_ACCOUNT.parse().unwrap();
        builder = builder.add_non_validator_client(&recent_reader_id);
        // Drop conditions must be registered after build but before warmup;
        // delay_warmup splits build/warmup so we can call drop() in between.
        // No-drop tests keep the default auto-warmup.
        if has_drops {
            builder = builder.delay_warmup();
        }
        let mut env = builder.build();
        if !self.dropped_block_heights.is_empty() {
            env = env.drop(DropCondition::BlocksByHeight(self.dropped_block_heights));
        }
        if !self.dropped_chunks_by_shard.is_empty() {
            env = env.drop(DropCondition::ChunksProducedByHeight(self.dropped_chunks_by_shard));
        }
        if has_drops {
            env = env.warmup();
        }
        let mut harness = CloudArchiveHarness {
            env,
            writer_id,
            epoch_length: CloudArchiveHarness::DEFAULT_EPOCH_LENGTH,
            cold_storage_enabled: self.cold_storage,
            snapshot_every_n_epochs,
            gc_num_epochs_to_keep: self.gc_num_epochs_to_keep,
            batch_size: self.batch_size,
            rpc_taken_over: false,
            historical_reader_id: None,
            new_shard_layout,
            resharding_boundary,
        };
        if !self.dont_take_over_rpc {
            harness.start_recent_reader();
        }
        harness
    }
}

/// Which reader a check runs against.
#[derive(Clone, Copy)]
enum Reader {
    Historical,
    Recent,
}

impl CloudArchiveHarness {
    const DEFAULT_EPOCH_LENGTH: BlockHeightDelta = 10;
    /// The node the recent reader takes over from. Every test runs one.
    const RECENT_READER_ACCOUNT: &str = "recent_reader";
    const RECENT_READER_POLLING_INTERVAL: Duration = Duration::seconds(1);
    const RESHARDING_BOUNDARY_ACCOUNT: &str = "boundary";
    const TEST_BATCH_SIZE: u32 = 4;
    const USER_ACCOUNT: &str = "user_account";
    const USER_BALANCE: Balance = Balance::from_near(42);

    fn builder() -> CloudArchiveHarnessBuilder {
        CloudArchiveHarnessBuilder {
            cold_storage: false,
            writer: WriterConfig {
                id: archival_account_id(),
                archive_block_data: true,
                tracked_shards: Self::all_shard_uids(),
                snapshot_every_n_epochs: 1,
            },
            num_validators: None,
            gc_num_epochs_to_keep: MIN_GC_NUM_EPOCHS_TO_KEEP,
            dropped_block_heights: HashSet::new(),
            dropped_chunks_by_shard: HashMap::new(),
            resharding_enabled: false,
            dont_take_over_rpc: false,
            batch_size: Self::TEST_BATCH_SIZE,
            catch_up_throttle: Duration::ZERO,
            genesis_height: None,
            gas_limit: None,
        }
    }

    fn run_until(&mut self, height: BlockHeight) {
        run_node_until(&mut self.env, &self.writer_id, height);
    }

    fn run_until_epoch(&mut self, num_epochs: u64) {
        self.run_until(num_epochs * self.epoch_length);
    }

    /// Post-resharding shard layout. Requires `enable_resharding` on the builder.
    fn new_shard_layout(&self) -> &ShardLayout {
        self.new_shard_layout.as_ref().expect("enable_resharding required")
    }

    /// Runs into the resharding epoch's first blocks and returns the old epoch's last block.
    fn run_until_resharding_epoch_starts(&mut self) -> CryptoHash {
        let new_layout = self.new_shard_layout().clone();
        run_until_resharding_epoch_starts(
            &mut self.env,
            &self.writer_id,
            &new_layout,
            self.epoch_length,
        )
    }

    /// Runs the chain one epoch past the resharding.
    fn run_until_one_epoch_after_resharding(&mut self) -> ReshardingInfo {
        let new_layout = self.new_shard_layout().clone();
        let base_layout = Self::default_shard_layout();
        let boundary = self.resharding_boundary.clone().expect("enable_resharding required");
        run_until_one_epoch_after_resharding(
            &mut self.env,
            &self.writer_id,
            &base_layout,
            &new_layout,
            &boundary,
            self.epoch_length,
        )
    }

    fn pause_writer(&self) {
        get_writer_handle(&self.env, &self.writer_id).0.stop();
    }

    /// Stops the writer node and starts it again. The writer resolves its tracked shards on
    /// startup, against the layout in force at that height.
    fn restart_writer(&mut self) {
        let node_data = self.env.get_node_data_by_account_id(&self.writer_id);
        let node_identifier = node_data.identifier.clone();
        stop_and_restart_node(&mut self.env, node_identifier.as_str());
    }

    fn bootstrap_historical_reader(
        &mut self,
        start_height: BlockHeight,
        target_height: BlockHeight,
    ) {
        let reader_id: AccountId = "reader".parse().unwrap();
        bootstrap_historical_reader(&mut self.env, &reader_id, start_height, target_height, false);
        self.historical_reader_id = Some(reader_id);
    }

    /// Bootstraps a second range into the historical reader's store, on top of the first.
    fn extend_historical_reader(&self, start_height: BlockHeight, target_height: BlockHeight) {
        let reader_id =
            self.historical_reader_id.as_ref().expect("no historical reader bootstrapped");
        bootstrap_reader_range(&self.env, reader_id, start_height, target_height, false);
    }

    fn kill_historical_reader(&mut self) {
        let reader_id = self.historical_reader_id.take().expect("no historical reader");
        self.env.kill_node(reader_id.as_ref());
    }

    /// Kills the RPC node the recent reader takes over from and brings up the
    /// reader on the database that node leaves behind. No gc runs on it from here.
    fn start_recent_reader(&mut self) -> CloudArchivalRecentReader {
        let reader_id: AccountId = Self::RECENT_READER_ACCOUNT.parse().unwrap();
        let client = self.env.node_for_account(&reader_id).client();
        let epoch_manager = client.epoch_manager.clone();
        let shard_tracker = client.shard_tracker.clone();
        let cloud_storage = self.open_cloud_storage(&reader_id);
        self.env.kill_node(Self::RECENT_READER_ACCOUNT);
        let reader = CloudArchivalRecentReader::new(
            self.env.test_loop.clock(),
            self.recent_reader_store(),
            cloud_storage,
            epoch_manager,
            shard_tracker,
            Self::RECENT_READER_POLLING_INTERVAL,
        );
        let handle = reader.clone();
        self.env
            .test_loop
            .future_spawner("CloudArchivalRecentReader")
            .spawn("cloud archival recent reader", async move {
                reader.cloud_archival_loop().await.expect("the recent reader stopped")
            });
        self.rpc_taken_over = true;
        handle
    }

    /// Opens a handle on the archive's bucket, keyed by the chain the node it is opened
    /// for runs.
    fn open_cloud_storage(&self, account_id: &AccountId) -> Arc<CloudStorage> {
        let chain_id = self.env.node_for_account(account_id).client().config.chain_id.clone();
        create_test_cloud_storage(
            self.env.shared_state.tempdir.path().to_path_buf(),
            chain_id,
            BucketConfig::with_batch_size_for_test(self.batch_size),
        )
    }

    /// The height the recent reader has copied through.
    fn recent_reader_height(&self) -> BlockHeight {
        self.recent_reader_store()
            .cloud_archival_store()
            .reader_head()
            .expect("the recent reader holds a head")
            .height
    }

    fn cloud_block_head(&self) -> BlockHeight {
        exec(get_cloud_storage(&self.env, &self.writer_id).get_cloud_block_head())
            .expect("reading the bucket's block head")
            .expect("the writer published a block head")
    }

    fn cloud_shard_head(&self, shard_id: ShardId) -> BlockHeight {
        exec(get_cloud_storage(&self.env, &self.writer_id).get_cloud_shard_head(shard_id))
            .expect("reading the bucket's shard head")
            .expect("the writer published a head for this shard")
    }

    /// Rewinds the bucket's head for `shard_id`, and the writer's copy, so the archive
    /// announces less of that shard than it holds. Pause the writer first or it
    /// republishes over this.
    fn rewind_cloud_shard_head(&self, shard_id: ShardId, height: BlockHeight) {
        let cloud_storage = get_cloud_storage(&self.env, &self.writer_id);
        exec(cloud_storage.update_cloud_shard_head(shard_id, height)).unwrap();
        let mut update = self.writer_store().store_update();
        update.cloud_archival_store_update().set_writer_shard_head(shard_id, height);
        update.commit();
    }

    /// Rewinds `CLOUD_READER_HEAD` so the recent reader has batches left to take.
    fn rewind_reader_head(&self, height: BlockHeight) {
        let store = self.recent_reader_store();
        let last_present_block_hash = store.chain_store().get_block_hash_by_height(height).unwrap();
        let head = CloudReaderHead { height, last_present_block_hash };
        let mut update = store.store_update();
        update.cloud_archival_store_update().set_reader_head(&head);
        update.commit();
    }

    fn genesis_height(&self) -> BlockHeight {
        self.env.node_for_account(&self.writer_id).client().chain.genesis().height()
    }

    fn recent_reader_store(&self) -> Store {
        let reader_id: AccountId = Self::RECENT_READER_ACCOUNT.parse().unwrap();
        self.store_for(&reader_id)
    }

    /// The account of the RPC node, which tracks every shard and follows the chain until
    /// the recent reader takes it over.
    fn rpc_id(&self) -> AccountId {
        assert!(
            !self.rpc_taken_over,
            "the RPC node has been taken over and does not follow the chain"
        );
        Self::RECENT_READER_ACCOUNT.parse().unwrap()
    }

    fn test_user_account() -> AccountId {
        Self::USER_ACCOUNT.parse().unwrap()
    }

    fn rpc_store(&self) -> Store {
        self.store_for(&self.rpc_id())
    }

    fn historical_reader_store(&self) -> Store {
        let reader_id =
            self.historical_reader_id.as_ref().expect("no historical reader bootstrapped");
        self.store_for(reader_id)
    }

    fn writer_store(&self) -> Store {
        self.store_for(&self.writer_id)
    }

    /// Checks heads alignment and GC tail bounds. Use after a full run when
    /// GC has had time to trigger.
    fn assert_heads_and_gc_ok(&self) {
        gc_and_heads_sanity_checks(
            &self.env,
            &self.writer_id,
            self.cold_storage_enabled,
            Some(self.epoch_length),
        );
    }

    /// Checks heads alignment expecting gc_tail == 1 (no GC has happened yet).
    /// Use during pause scenarios before GC can advance past genesis.
    fn assert_heads_ok_before_gc(&self) {
        gc_and_heads_sanity_checks(&self.env, &self.writer_id, self.cold_storage_enabled, None);
    }

    /// Checks that each epoch (except the final one) has complete snapshots
    /// and epoch data uploaded. Derives `final_epoch_height` from the current
    /// chain head.
    fn assert_snapshots_ok(&self) {
        let head_height = self.env.archival_node().head().height;
        let final_epoch_height = head_height / self.epoch_length;
        snapshots_sanity_check(
            &self.env,
            &self.writer_id,
            final_epoch_height,
            self.snapshot_every_n_epochs,
        );
    }

    fn reader_store(&self, reader: Reader) -> Store {
        match reader {
            Reader::Historical => self.historical_reader_store(),
            Reader::Recent => self.recent_reader_store(),
        }
    }

    fn assert_reader_writer_parity(&self, reader: Reader, start: BlockHeight, end: BlockHeight) {
        assert_store_parity(&self.reader_store(reader), &self.writer_store(), start, end);
    }

    fn reader_epoch_manager(&self, reader: Reader) -> Arc<dyn EpochManagerAdapter> {
        match reader {
            Reader::Historical => {
                let reader_id =
                    self.historical_reader_id.as_ref().expect("no historical reader bootstrapped");
                self.env.node_for_account(reader_id).client().epoch_manager.clone()
            }
            Reader::Recent => {
                assert!(self.rpc_taken_over, "the recent reader is not started");
                let reader_id: AccountId = Self::RECENT_READER_ACCOUNT.parse().unwrap();
                self.env.node_for_account(&reader_id).client().epoch_manager.clone()
            }
        }
    }

    fn writer_block_hash(&self, height: BlockHeight) -> CryptoHash {
        self.writer_store().chain_store().get_block_hash_by_height(height).unwrap()
    }

    /// Height of the first block of the epoch that holds the writer's block at `height`.
    fn writer_epoch_start_height(&self, height: BlockHeight) -> BlockHeight {
        let epoch_manager =
            self.env.node_for_account(&self.writer_id).client().epoch_manager.clone();
        epoch_manager.get_epoch_start_height(&self.writer_block_hash(height)).unwrap()
    }

    /// `get_validator_info` at the writer's block at `height`, which backs the `validators`
    /// endpoint, returns the same on the reader as on the writer.
    fn assert_validator_info_matches_writer(&self, reader: Reader, height: BlockHeight) {
        let block_hash = self.writer_block_hash(height);
        let reader_epoch_manager = self.reader_epoch_manager(reader);
        let identifier = ValidatorInfoIdentifier::BlockHash(block_hash);
        let reader_info =
            reader_epoch_manager.get_validator_info(identifier.clone()).unwrap_or_else(|err| {
                panic!("the reader has no validator info at {block_hash}: {err}")
            });
        let writer_epoch_manager =
            self.env.node_for_account(&self.writer_id).client().epoch_manager.clone();
        let writer_info = writer_epoch_manager.get_validator_info(identifier).unwrap();
        assert_eq!(reader_info, writer_info, "validator info differs at {block_hash}");
    }

    fn store_for(&self, account_id: &AccountId) -> Store {
        self.env.node_for_account(account_id).store()
    }

    fn assert_reader_account_balance(&self, account: &AccountId, expected: Balance) {
        let reader_id =
            self.historical_reader_id.as_ref().expect("no historical reader bootstrapped");
        check_account_balance(&self.env, reader_id, account, expected);
    }

    /// Asserts the writer attached inverse state changes to the resharding gap
    /// blocks. Requires `enable_resharding`.
    fn assert_writer_inverse_deltas(&self, info: &ReshardingInfo) {
        assert_writer_inverse_deltas(&self.env, &self.writer_id, info);
    }

    /// Asserts the resharding epoch's snapshot fired despite being off-cadence.
    /// Requires `enable_resharding` and a cadence above 1.
    fn assert_resharding_epoch_snapshot_forced(&self, info: &ReshardingInfo) {
        assert_resharding_epoch_snapshot_forced(
            &self.env,
            &self.writer_id,
            info,
            self.snapshot_every_n_epochs,
        );
    }

    fn local_min_head(&self) -> BlockHeight {
        get_local_min_head(&self.env, &self.writer_id)
    }

    /// Runs one epoch of blocks from wherever the chain stands.
    fn run_one_more_epoch(&mut self) {
        self.env
            .runner_for_account(&self.writer_id)
            .run_for_number_of_blocks(self.epoch_length as usize);
    }

    fn block_batch_exists_at(&self, block_height: BlockHeight) -> bool {
        exec(get_cloud_storage(&self.env, &self.writer_id).get_block_batch_for_height(block_height))
            .is_ok()
    }

    fn gc_tail(&self) -> BlockHeight {
        self.env.archival_node().client().chain.chain_store().tail()
    }

    fn simulate_lagging_shard(&mut self, shard_id: ShardId, target_height: BlockHeight) {
        simulate_lagging_shard(&mut self.env, &self.writer_id, shard_id, target_height);
    }

    fn add_writer_node(&mut self, config: &WriterConfig) {
        add_writer_node(&mut self.env, config);
    }

    /// For each (height, expected_shards) pair, asserts that exactly those
    /// shards have data at that height (and non-listed shards do NOT).
    fn check_data(&self, checks: &[(BlockHeight, &[ShardId])]) {
        for (height, expected_shards) in checks {
            check_data_at_height_for_shards(
                &self.env,
                &self.writer_id,
                *height,
                expected_shards,
                &Self::all_shard_ids(),
            );
        }
    }

    fn default_shard_layout() -> ShardLayout {
        ShardLayout::multi_shard(3, 3)
    }

    fn all_shard_ids() -> Vec<ShardId> {
        Self::default_shard_layout().shard_ids().collect()
    }

    fn all_shard_uids() -> Vec<ShardUId> {
        let layout = Self::default_shard_layout();
        layout.shard_ids().map(|id| ShardUId::from_shard_id_and_layout(id, &layout)).collect()
    }

    fn shutdown(mut self) {
        self.env.test_loop.run_for(Duration::seconds(5));
    }
}

/// Verifies that archivization progresses without crashes.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_basic() {
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(MIN_GC_NUM_EPOCHS_TO_KEEP + 2);
    h.assert_heads_and_gc_ok();
    h.assert_snapshots_ok();
    h.shutdown();
}

/// Verifies that cloud archivization and the cold store loop both progress with cold DB
/// enabled.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_with_cold() {
    let mut h = CloudArchiveHarness::builder().cold_storage(true).build();
    h.run_until_epoch(MIN_GC_NUM_EPOCHS_TO_KEEP + 2);
    h.assert_heads_and_gc_ok();
    h.assert_snapshots_ok();
    h.shutdown();
}

/// Verifies that while the cloud writer is paused, GC stop never exceeds the first block
/// of the epoch containing the minimum among the heads (block or shards) being
/// archivized, and the writer catches up after resuming.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_resume() {
    let mut h = CloudArchiveHarness::builder().build();

    // All components (blocks, shards) archivization progresses within the first epoch.
    h.run_until(h.epoch_length);
    let min_head = h.local_min_head();
    assert!(2 < min_head && min_head + 1 < h.epoch_length);

    // Pause writer and advance enough for GC to want to collect min_head's
    // epoch. min_head is in epoch 1; GC tries to collect it once the chain
    // is MIN_GC_NUM_EPOCHS_TO_KEEP + 1 epochs ahead.
    h.pause_writer();
    let resume_height = (MIN_GC_NUM_EPOCHS_TO_KEEP + 2) * h.epoch_length + h.epoch_length / 2;
    h.run_until(resume_height);
    h.assert_heads_ok_before_gc();

    // A paused writer's loop has exited, so it archives again only after a node restart. Run far
    // enough for GC to collect blocks up to resume_height.
    h.restart_writer();
    h.run_until_epoch(2 * MIN_GC_NUM_EPOCHS_TO_KEEP + 4);
    h.assert_heads_and_gc_ok();
    h.assert_snapshots_ok();
    h.shutdown();
}

/// Verifies that a writer clearing a lag archives one batch per
/// `catch_up_throttle`, so three seconds of catch-up at a one second delay
/// archive three batches.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_catch_up_throttle_limits_batch_rate() {
    let throttle = Duration::seconds(1);
    let window = Duration::seconds(3);
    // The window holds one batch per delay.
    let expected_batches = 3;
    let batch_size = u64::from(CloudArchiveHarness::TEST_BATCH_SIZE);

    let mut h = CloudArchiveHarness::builder().catch_up_throttle(throttle).build();
    let paused_at = h.epoch_length;
    h.run_until(paused_at);

    // Pause long enough to leave the batches the window clears, plus a buffer.
    h.pause_writer();
    let lag_batches = expected_batches + 5;
    h.run_until(paused_at + lag_batches * batch_size);
    h.restart_writer();

    // The first batch after initializing is archived immediately, the delay only
    // separating later ones. Let it land before measuring, half a delay being too
    // short for the next one.
    h.env.test_loop.run_for(throttle / 2);
    let min_head_before = h.local_min_head();
    h.env.test_loop.run_for(window);

    let batches = (h.local_min_head() - min_head_before) / batch_size;
    assert_eq!(batches, expected_batches);

    h.shutdown();
}

/// Verifies that block data can be read from the cloud at multiple heights.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_read_data_at_height() {
    let all_shards = CloudArchiveHarness::all_shard_ids();
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(MIN_GC_NUM_EPOCHS_TO_KEEP + 2);
    // h=3 is the first height where every shard has a new chunk.
    h.check_data(&[(3, &all_shards), (h.epoch_length + 1, &all_shards)]);
    h.shutdown();
}

/// Archivization completes whole batches, so the height it reaches is always a batch end.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_batching_archived_height_at_batch_end() {
    assert_eq!(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH, 10);
    assert_eq!(CloudArchiveHarness::TEST_BATCH_SIZE, 4);
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(3);
    // chain head is ~30, so min_head is at a batch boundary below it.
    let min_head = h.local_min_head();
    let batch_size = CloudArchiveHarness::TEST_BATCH_SIZE as u64;
    assert!(
        min_head <= 27 && (min_head + 1).is_multiple_of(batch_size),
        "archived up to {min_head}, not a batch end"
    );
    h.shutdown();
}

/// Every batch up to the archived height has been uploaded as its own blob, and the
/// batch past it has not.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_batching_blob_per_batch() {
    assert_eq!(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH, 10);
    assert_eq!(CloudArchiveHarness::TEST_BATCH_SIZE, 4);
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(3);
    let batch_size = CloudArchiveHarness::TEST_BATCH_SIZE as u64;
    let min_head = h.local_min_head();
    // Each archived batch has a blob; one batch past min_head does not.
    // Probe at batch ends so the partial first batch (which starts above
    // its grid position) doesn't fail the "height in batch" check.
    for batch_end in (batch_size - 1..=min_head).step_by(batch_size as usize) {
        assert!(h.block_batch_exists_at(batch_end), "batch ending at {batch_end} should exist");
    }
    assert!(!h.block_batch_exists_at(min_head + 1));
    h.shutdown();
}

/// Verifies parity with genesis at height 0, where no height sits below genesis.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_genesis_at_height_zero() {
    let mut h = CloudArchiveHarness::builder().genesis_height(0).disable_gc().build();
    h.run_until_epoch(2);
    // TODO(cloud_archival): start the range at 0, once the bootstrap can anchor on genesis
    // itself instead of the block below the range.
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    h.kill_historical_reader();

    h.shutdown();
}

/// Verifies that a reader node can bootstrap from cloud storage using a
/// state snapshot and per-block state deltas.
#[test]
// TODO(cloud_archival): assert the balance against a bootstrapped block once the
// reader carries a chain head above genesis. The query resolves against that head,
// which is genesis here, so the balance comes out of genesis state.
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_use_snapshot() {
    // Reader still uses cloud: it's a fresh node with no local data.
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(3);
    h.assert_heads_ok_before_gc();
    h.assert_snapshots_ok();

    // Bootstrap reader from mid-epoch-1 to mid-epoch-2, spanning an epoch boundary.
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    h.assert_reader_account_balance(
        &CloudArchiveHarness::test_user_account(),
        CloudArchiveHarness::USER_BALANCE,
    );
    h.kill_historical_reader();

    h.shutdown();
}

/// A writer with `archive_block_data: false` and no tracked shards is misconfigured
/// and must panic during initialization.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
#[should_panic(expected = "cloud archival writer must track at least one component")]
fn test_cloud_archival_misconfigured_writer_panics() {
    let mut h =
        CloudArchiveHarness::builder().archive_block_data(false).tracked_shards(vec![]).build();
    // One epoch is sufficient — the writer panics during initialization.
    h.run_until_epoch(1);
}

/// Verifies that a writer recovers when one shard's external head lags behind.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_lagging_shard_catchup() {
    let all_shards = CloudArchiveHarness::all_shard_ids();
    let mut h = CloudArchiveHarness::builder().build();
    let lag_at_height = (MIN_GC_NUM_EPOCHS_TO_KEEP + 1) * h.epoch_length;
    let lag_blocks = 5;
    h.run_until(lag_at_height);
    h.simulate_lagging_shard(all_shards[0], lag_at_height - lag_blocks);
    // Run enough for GC to advance past the lagging height.
    h.run_until_epoch(lag_at_height / h.epoch_length + MIN_GC_NUM_EPOCHS_TO_KEEP + 1);
    h.check_data(&[
        (lag_at_height - lag_blocks, &all_shards),
        (lag_at_height - 1, &all_shards),
        (lag_at_height + h.epoch_length, &all_shards),
    ]);
    h.assert_heads_and_gc_ok();

    h.shutdown();
}

/// Verifies that the writer stops when a shard's external head is set back
/// far enough that the data has already been garbage collected.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_lagging_shard_beyond_gc() {
    let mut h = CloudArchiveHarness::builder().build();
    let lag_at_height = (MIN_GC_NUM_EPOCHS_TO_KEEP + 1) * h.epoch_length;
    h.run_until(lag_at_height);
    let min_head_before = h.local_min_head();
    // Lag to a height below gc_tail so the writer can't recover.
    let lagged_to = h.epoch_length / 2;
    assert!(lagged_to < h.gc_tail(), "lagged height should be below gc_tail");
    h.simulate_lagging_shard(CloudArchiveHarness::all_shard_ids()[0], lagged_to);
    // Advance testloop — the writer should stop (initialization fails),
    // so archivization should not advance.
    h.run_until(lag_at_height + h.epoch_length);
    assert_eq!(
        h.local_min_head(),
        min_head_before,
        "archivization should not advance when the writer stops on a lagging shard beyond GC"
    );

    h.shutdown();
}

/// Verifies that a second writer joining mid-test catches up and covers
/// additional shards. Writer_b only archives from its join height onward.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_joins_later() {
    let all_shard_uids = CloudArchiveHarness::all_shard_uids();
    let all_shard_ids = CloudArchiveHarness::all_shard_ids();
    let writer_a_shards = vec![all_shard_ids[0], all_shard_ids[1]];
    let mut h = CloudArchiveHarness::builder()
        .tracked_shards(vec![all_shard_uids[0], all_shard_uids[1]])
        .build();
    let join_height = h.epoch_length * 2;
    h.run_until(join_height);
    // Add writer_b but immediately stop its cloud archival writer so it
    // doesn't archive anything while catching up. This makes the negative
    // check deterministic — writer_b will NOT archive pre-join heights.
    let writer_b_id: AccountId = "writer_b".parse().unwrap();
    h.add_writer_node(&WriterConfig {
        id: writer_b_id.clone(),
        archive_block_data: false,
        tracked_shards: vec![all_shard_uids[1], all_shard_uids[2]],
        snapshot_every_n_epochs: 1,
    });
    get_writer_handle(&h.env, &writer_b_id).0.stop();
    // Let writer_b catch up to join_height (hot store advances) while its
    // cloud archival writer is stopped.
    run_node_until(&mut h.env, &writer_b_id, join_height);
    // Restart writer_b: the hot store is preserved across restart, so the new
    // cloud archival writer initializes at hot_final_height ≈ join_height and
    // archives from there.
    {
        let node_data = h.env.get_node_data_by_account_id(&writer_b_id);
        let node_identifier = node_data.identifier.clone();
        stop_and_restart_node(&mut h.env, &node_identifier);
    }
    // Run enough epochs past join for writer_b to catch up and GC to trigger.
    let target_epochs = join_height / h.epoch_length + MIN_GC_NUM_EPOCHS_TO_KEEP + 2;
    h.run_until_epoch(target_epochs);
    h.check_data(&[
        // Before writer_b joins: only writer_a's shards are archived.
        (h.epoch_length / 2, &writer_a_shards),
        (h.epoch_length, &writer_a_shards),
        // After writer_b catches up: all shards are archived.
        (join_height + 1, &all_shard_ids),
    ]);
    h.assert_heads_and_gc_ok();

    h.shutdown();
}

/// Verifies that two writers tracking all shards both produce valid data.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_multi_writer_same_shards() {
    let all_shard_uids = CloudArchiveHarness::all_shard_uids();
    let all_shard_ids = CloudArchiveHarness::all_shard_ids();
    let mut h = CloudArchiveHarness::builder().build();
    h.add_writer_node(&WriterConfig {
        id: "writer_b".parse().unwrap(),
        archive_block_data: true,
        tracked_shards: all_shard_uids,
        snapshot_every_n_epochs: 1,
    });
    h.run_until_epoch(MIN_GC_NUM_EPOCHS_TO_KEEP + 2);
    h.check_data(&[(3, &all_shard_ids), (h.epoch_length + 1, &all_shard_ids)]);
    h.assert_heads_and_gc_ok();

    h.shutdown();
}

/// A writer and an ordinary node tracking the same shards archive the same bytes, so one
/// node's upload can be validated against another's. Anything a node measures for itself
/// has to be dropped where the blob is built.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_two_nodes_archive_the_same_bytes() {
    // The parity walk below reads every height in its range, which gc would take. The
    // writer is compared against the RPC node, which tracks the same shards.
    let mut h = CloudArchiveHarness::builder().disable_gc().dont_take_over_rpc().build();
    h.run_until_epoch(MIN_GC_NUM_EPOCHS_TO_KEEP + 2);
    h.assert_heads_ok_before_gc();

    let end = h.local_min_head();
    assert_writer_agrees_with_rpc_node(&h.env, &h.writer_id, &h.rpc_id(), 0, end);

    h.shutdown();
}

/// The same agreement over a chain that skips blocks and drops chunks, so the rows a block
/// implies and the rows a node stored can come apart. `ChunkHashesByHeight` is derived from
/// the block rather than copied, and a wrong derivation shows here and not on a full chain.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_two_nodes_agree_across_gaps() {
    assert_eq!(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH, 10);
    let all_shard_ids = CloudArchiveHarness::all_shard_ids();
    let mut chunk_pattern = vec![true; 10];
    chunk_pattern[3] = false;
    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .disable_gc()
        .dont_take_over_rpc()
        .drop_blocks_at(&[13])
        .drop_chunks(all_shard_ids[0], chunk_pattern)
        .build();
    h.run_until_epoch(3);
    h.assert_heads_ok_before_gc();

    let end = h.local_min_head();
    assert_writer_agrees_with_rpc_node(&h.env, &h.writer_id, &h.rpc_id(), 0, end);

    h.shutdown();
}

/// The blob carries the shard's stats in the archive's form, whatever the archiving node
/// holds in its own row.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_blob_drops_node_measurements() {
    let shard_id = CloudArchiveHarness::all_shard_ids()[0];
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(2);

    // Left alone the run time is 0 or 1 ms depending on the run, so the writer's own row
    // is forced to a value the archive has to drop, and the height archived again from it.
    let height = h.epoch_length + 1;
    set_scheduler_run_time(&h.writer_store(), height, shard_id);
    h.rewind_cloud_shard_head(shard_id, height - 1);
    h.restart_writer();
    h.run_until_epoch(3);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    assert_blob_stats_are_archived(&cloud_storage, &h.writer_store(), height, shard_id);

    h.shutdown();
}

/// Verifies that two writers with disjoint shard assignments together cover
/// all shards.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_multi_writer_disjoint_shards() {
    let all_shard_uids = CloudArchiveHarness::all_shard_uids();
    let all_shard_ids = CloudArchiveHarness::all_shard_ids();
    // Primary writer only tracks shards 0,1.
    let mut h = CloudArchiveHarness::builder()
        .tracked_shards(vec![all_shard_uids[0], all_shard_uids[1]])
        // The parity walk below reads every height in its range, which gc would take.
        .disable_gc()
        // Never started as a reader, so it stays a plain RPC node following the chain.
        .dont_take_over_rpc()
        .build();
    h.add_writer_node(&WriterConfig {
        id: "writer_b".parse().unwrap(),
        archive_block_data: false,
        tracked_shards: vec![all_shard_uids[2]],
        snapshot_every_n_epochs: 1,
    });
    h.run_until_epoch(2);
    // Both writers start together: all shards are archived.
    h.check_data(&[(h.epoch_length / 2, &all_shard_ids), (h.epoch_length + 1, &all_shard_ids)]);
    h.assert_heads_ok_before_gc();

    // The two writers together cover all shards, so a reader built from the bucket holds
    // what a regular RPC node tracking all shards would hold.
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    h.bootstrap_historical_reader(start, target);
    assert_store_parity(&h.historical_reader_store(), &h.rpc_store(), start, target);
    h.kill_historical_reader();

    h.shutdown();
}

/// Verifies that a writer with `snapshot_every_n_epochs = 2` only snapshots even epochs
/// and that the discovery helper locates the nearest snapshot at or before a given height.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_custom_snapshot_cadence() {
    let mut h = CloudArchiveHarness::builder().snapshot_every_n_epochs(2).build();
    h.run_until_epoch(6);
    h.assert_snapshots_ok();

    let shard_id = CloudArchiveHarness::all_shard_ids()[0];
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);

    // Epoch 4 was snapshotted: first probe hits.
    let hit_at_45 = exec(find_snapshot_at_or_before(&cloud_storage, 45, shard_id)).unwrap();
    assert_eq!(hit_at_45, (4, epoch_id_at(&cloud_storage, 45)));

    // Epoch 3 was skipped: probe misses, walks back to epoch 2.
    let hit_at_35 = exec(find_snapshot_at_or_before(&cloud_storage, 35, shard_id)).unwrap();
    assert_eq!(hit_at_35, (2, epoch_id_at(&cloud_storage, 25)));

    h.shutdown();
}

/// `find_snapshot_at_or_before` must skip a missing slot at `epoch_start - 1`
/// when stepping to the previous epoch. The test drops the block at that
/// height; the function still locates the earlier snapshot.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_find_snapshot_with_missing_epoch_boundary() {
    // With `epoch_length = 10`, height 29 sits at `epoch_start_3 - 1`, the
    // first height the walk-back from epoch 3 probes.
    assert_eq!(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH, 10);
    let dropped_height: BlockHeight = 29;
    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .snapshot_every_n_epochs(2)
        .drop_blocks_at(&[dropped_height])
        .build();
    h.run_until_epoch(MIN_GC_NUM_EPOCHS_TO_KEEP + 3);
    h.assert_snapshots_ok();

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let batch = exec(cloud_storage.get_block_batch_for_height(dropped_height)).unwrap();
    assert!(
        batch.get_block_at_height(dropped_height).is_none(),
        "block at h={dropped_height} must be None in cloud"
    );

    let shard_id = CloudArchiveHarness::all_shard_ids()[0];
    // Probe at height 35 (epoch 3, no snapshot). The walk-back lands on
    // `epoch_start_3 - 1 = 29` which is the dropped block; the function must
    // walk further down to a present block in epoch 2 and find its snapshot.
    let hit = exec(find_snapshot_at_or_before(&cloud_storage, 35, shard_id)).unwrap();
    assert_eq!(hit, (2, epoch_id_at(&cloud_storage, 25)));

    h.shutdown();
}

/// A block at one height is lost; the batch entry there is `None` and
/// archivization advances past it. The dropped slot pushes the epoch's sync block
/// past a mid-epoch bootstrap target, so the reader reconstructs from the
/// previous epoch's snapshot and applies deltas across the gap.
#[test]
// TODO(spice-test, cloud_archival): spice uses the epoch's first block as the sync block, which
// this test does not expect.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_single_skipped_slot() {
    let dropped_height: BlockHeight = 13;
    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .drop_blocks_at(&[dropped_height])
        .disable_gc()
        .build();
    h.run_until_epoch(3);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let batch = exec(cloud_storage.get_block_batch_for_height(dropped_height)).unwrap();
    assert!(batch.get_block_at_height(dropped_height).is_none());
    assert!(h.local_min_head() > dropped_height);
    h.assert_heads_ok_before_gc();

    let (start, target) = (5, 15);
    let epoch_of = |height| epoch_id_at(&cloud_storage, height);
    // start and target straddle an epoch boundary, so reconstruction crosses it.
    assert_ne!(epoch_of(start), epoch_of(target), "start and target must be in different epochs");
    let target_epoch_data = exec(cloud_storage.get_epoch_data(epoch_of(target))).unwrap();
    // The dropped slot is in the target epoch within the bootstrap range; it
    // pushes that epoch's sync block past the target, so the reader cannot use
    // the target epoch's own snapshot and must walk back to an earlier one.
    assert!(
        target_epoch_data.epoch_start_height() <= dropped_height && dropped_height < target,
        "dropped slot {dropped_height} must be in the target epoch and the bootstrap range"
    );
    let chain_store = h.writer_store().chain_store();
    let sync_hash = chain_store
        .get_current_epoch_sync_hash(&epoch_of(target))
        .expect("sync hash is retained while the writer has not archived past that epoch");
    let sync_block_height = chain_store.get_block_header(&sync_hash).unwrap().height();
    // This test aims to test the bootstrap under these conditions.
    assert!(
        sync_block_height > target,
        "sync block {sync_block_height} must be past target {target}"
    );

    h.assert_reader_writer_parity(Reader::Recent, start, target);
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    h.kill_historical_reader();

    h.shutdown();
}

/// A writer restarted while its bucket head is a height with no block resumes archiving.
#[test]
// TODO(spice-test, cloud_archival): cloud archival does not support spice yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_restart_with_head_at_skipped_height() {
    let batch_size = BlockHeight::from(CloudArchiveHarness::TEST_BATCH_SIZE);
    let dropped_height = 4 * batch_size - 1;
    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .drop_blocks_at(&[dropped_height])
        .disable_gc()
        .build();
    // Stop after the batch ending at the dropped height is archived and before the next one is.
    h.run_until(dropped_height + batch_size + 1);
    assert_eq!(h.cloud_block_head(), dropped_height, "setup: bucket head is the dropped height");

    h.restart_writer();
    h.run_one_more_epoch();
    assert!(h.local_min_head() > dropped_height, "archiving must resume after the restart");
    h.assert_heads_ok_before_gc();

    h.shutdown();
}

/// At cadence 2, `start` (epoch 3) has no snapshot, so the reader resolves the
/// snapshot to an earlier epoch whose sync block is below the downloaded block
/// range. Reconstruction loads that snapshot from cloud state parts, so it works
/// without the sync block being local.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_bootstrap_snapshot_in_earlier_epoch() {
    let mut h = CloudArchiveHarness::builder().snapshot_every_n_epochs(2).build();
    h.run_until_epoch(5);

    // Pin the scenario: the resolved snapshot is in an earlier epoch than start.
    let (start, target) = (35, 38);
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let shard_id = CloudArchiveHarness::all_shard_ids()[0];
    let (_, snapshot_epoch_id) =
        exec(find_snapshot_at_or_before(&cloud_storage, start, shard_id)).unwrap();
    let start_epoch_id = epoch_id_at(&cloud_storage, start);
    assert_ne!(snapshot_epoch_id, start_epoch_id, "snapshot must resolve to an earlier epoch");

    h.bootstrap_historical_reader(start, target);
    h.kill_historical_reader();
    h.shutdown();
}

/// A range whose start sits below its own epoch's snapshot anchors on the epoch under it.
/// An epoch snapshots its sync block, a few heights in, so that snapshot stands at a root
/// the range's first height does not apply onto.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_bootstrap_below_its_epoch_snapshot() {
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(4);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let shard_id = CloudArchiveHarness::all_shard_ids()[0];
    let shard_uid = CloudArchiveHarness::all_shard_uids()[0];

    // Pin the corner: `start` sits below the snapshot of the epoch it falls in, so the
    // snapshot has to resolve to an earlier one.
    let (start, target) = (12, 18);
    let start_epoch_id = epoch_id_at(&cloud_storage, start);
    let own_snapshot_height = get_state_header_for_epoch(&cloud_storage, start_epoch_id, shard_id)
        .chunk_height_included()
        .unwrap();
    assert!(
        own_snapshot_height > start,
        "h={start} must sit below its epoch's snapshot at h={own_snapshot_height}"
    );
    let (_, resolved_epoch_id) =
        exec(find_snapshot_at_or_before(&cloud_storage, start, shard_id)).unwrap();
    assert_ne!(resolved_epoch_id, start_epoch_id, "the snapshot must resolve to an earlier epoch");

    // The root the range's first height applies onto, which only a walk from the earlier
    // epoch's snapshot reaches.
    let anchor_root = *cloud_storage
        .get_shard_data(start - 1, shard_id)
        .unwrap()
        .expect("the block below the range is present")
        .chunk_extra()
        .state_root();

    h.bootstrap_historical_reader(start, target);

    let tries = build_shard_tries(&h.historical_reader_store());
    assert!(
        has_state_root(&tries, shard_uid, anchor_root),
        "the root h={start} applies onto must be reachable"
    );

    h.kill_historical_reader();
    h.shutdown();
}

/// A range whose start sits above its own epoch's snapshot anchors on that snapshot, even
/// when the batch holding the start opens below it.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_bootstrap_anchors_on_the_nearest_snapshot() {
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(4);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let shard_id = CloudArchiveHarness::all_shard_ids()[0];
    let shard_uid = CloudArchiveHarness::all_shard_uids()[0];

    // Pin the corner: the batch holding `start` opens below the snapshot `start` resolves
    // to, so anchoring on the batch start would reach back an epoch further.
    let (start, target) = (14, 22);
    let batch_start =
        cloud_storage.get_shard_batch_for_height(start, shard_id).unwrap().start_height();
    let (_, near_epoch_id) =
        exec(find_snapshot_at_or_before(&cloud_storage, start, shard_id)).unwrap();
    let (_, far_epoch_id) =
        exec(find_snapshot_at_or_before(&cloud_storage, batch_start, shard_id)).unwrap();
    assert_ne!(
        near_epoch_id, far_epoch_id,
        "h={start} and its batch start h={batch_start} must resolve to different snapshots"
    );
    let far_root =
        get_state_header_for_epoch(&cloud_storage, far_epoch_id, shard_id).synced_state_root();
    let near_root =
        get_state_header_for_epoch(&cloud_storage, near_epoch_id, shard_id).synced_state_root();
    assert_ne!(far_root, near_root, "the two snapshots must stand at different roots");

    h.bootstrap_historical_reader(start, target);

    let tries = build_shard_tries(&h.historical_reader_store());
    assert!(
        has_state_root(&tries, shard_uid, near_root),
        "the snapshot at or below h={start} must be installed"
    );
    assert!(
        !has_state_root(&tries, shard_uid, far_root),
        "the earlier epoch's snapshot must not be installed"
    );

    h.kill_historical_reader();
    h.shutdown();
}

/// Every block in a batch window is lost; the batch is uploaded with `None`
/// at every height and archivization advances past the gap.
#[test]
// TODO(spice-test, cloud_archival): the reader does not rebuild the spice ProcessedReceiptIds rows.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_fully_skipped_batch() {
    // Drops every height of one batch. `[12, 13, 14, 15]` assumes batch_size 4.
    assert_eq!(CloudArchiveHarness::TEST_BATCH_SIZE, 4);
    let dropped_heights: Vec<BlockHeight> = vec![12, 13, 14, 15];
    let mut h = CloudArchiveHarness::builder()
        .validators(12)
        .drop_blocks_at(&dropped_heights)
        .disable_gc()
        .build();
    h.run_until_epoch(3);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let batch = exec(cloud_storage.get_block_batch_for_height(12)).unwrap();
    for h_drop in &dropped_heights {
        assert!(
            batch.get_block_at_height(*h_drop).is_none(),
            "batch entry at h={h_drop} must be None"
        );
    }
    assert!(h.local_min_head() > 15, "archivization must advance past the gap");
    // The gap starts where an epoch does, so the block below it ends the previous epoch
    // and the epoch above it has no block until the gap is over.
    let epoch_below = epoch_id_at(&cloud_storage, dropped_heights[0] - 1);
    let last_dropped = *dropped_heights.last().unwrap();
    let first_above_gap = (last_dropped + 1..=last_dropped + h.epoch_length)
        .find(|&height| cloud_storage.get_block_data(height).unwrap().is_some())
        .expect("a present block above the gap");
    let epoch_above = epoch_id_at(&cloud_storage, first_above_gap);
    assert_ne!(epoch_below, epoch_above, "the gap must straddle an epoch boundary");
    assert_eq!(
        exec(cloud_storage.get_epoch_data(epoch_above)).unwrap().epoch_start_height(),
        first_above_gap,
        "the epoch above the gap must start at its first present block"
    );
    h.assert_heads_ok_before_gc();

    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    // A range spanning the skipped batch: the reader writes nothing for those heights and
    // must still match the writer everywhere else.
    h.assert_reader_writer_parity(Reader::Recent, start, target);
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    h.kill_historical_reader();

    let gap_target = first_above_gap + h.epoch_length / 2;
    // The corner case the skipped batch creates, covered here: a start height with no
    // block of its own, above the last block of one epoch and below the first of the next.
    h.bootstrap_historical_reader(dropped_heights[0], gap_target);
    h.assert_reader_writer_parity(Reader::Historical, dropped_heights[0], gap_target);
    // Only the anchor install writes the block below the range, and the chain head names it
    // until the walk reaches a present height, so a query resolving against that head has to
    // find the block itself and reach it by height.
    let anchor_height = dropped_heights[0] - 1;
    let anchor_hash =
        h.writer_store().chain_store().get_block_hash_by_height(anchor_height).unwrap();
    let store = h.historical_reader_store();
    store
        .chain_store()
        .get_block(&anchor_hash)
        .expect("the anchor below the range is a block the store holds");
    assert_eq!(
        store.chain_store().get_block_hash_by_height(anchor_height).unwrap(),
        anchor_hash,
        "the anchor below the range is not reachable by its own height"
    );
    h.kill_historical_reader();

    h.shutdown();
}

/// Bootstrap a reader over a range whose start and end heights are both
/// skipped slots, with one shard's chunks also dropped mid-range. Exercises
/// the missing-block handling in `bootstrap_range` and the carried-over-chunk
/// path during state apply.
#[test]
// TODO(cloud_archival): assert the balance against a bootstrapped block once the
// reader carries a chain head above genesis. The query resolves against that head,
// which is genesis here, so the balance comes out of genesis state.
// TODO(spice-test, cloud_archival): cloud archival does not support spice yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_bootstrap_with_missing_blocks_and_chunks() {
    assert_eq!(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH, 10);
    // Drop blocks at the bootstrap range's start and end heights. The end
    // height is chosen near the end of an epoch so the target's epoch's
    // sync block (computed near the start of that epoch) is comfortably
    // inside the range, even when block/chunk drops delay finalization.
    let start = 14;
    let target = 29;
    // Drop one shard's chunks at offset 5 of every epoch (heights 16, 26, ...),
    // placing a carried-over chunk inside the range.
    let dropped_shard = CloudArchiveHarness::all_shard_ids()[0];
    let mut chunk_pattern = vec![true; 10];
    chunk_pattern[5] = false;

    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .drop_blocks_at(&[start, target])
        .drop_chunks(dropped_shard, chunk_pattern)
        .disable_gc()
        .build();
    h.run_until_epoch(target / h.epoch_length + 2);
    h.assert_heads_ok_before_gc();
    h.assert_snapshots_ok();

    // Confirm the drops actually landed in cloud storage before bootstrap.
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    for &dropped in &[start, target] {
        let batch = exec(cloud_storage.get_block_batch_for_height(dropped)).unwrap();
        assert!(
            batch.get_block_at_height(dropped).is_none(),
            "block at h={dropped} must be None in cloud"
        );
    }
    // The chunk-drop pattern is applied per epoch; assert that offset 5 of
    // the target's epoch is missing in cloud for the dropped shard.
    let target_epoch_id = epoch_id_at(&cloud_storage, 25);
    let target_epoch_start =
        exec(cloud_storage.get_epoch_data(target_epoch_id)).unwrap().epoch_start_height();
    let chunk_drop_height = target_epoch_start + 5;
    assert!(
        cloud_storage
            .get_shard_data(chunk_drop_height, dropped_shard)
            .unwrap()
            .unwrap()
            .new_chunk()
            .is_none(),
        "carried chunk at h={chunk_drop_height} must be archived with chunk=None"
    );

    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    // A correct balance proves bootstrap completed without panic, the trie
    // was reconstructed up to the last present block at or below the target,
    // and the carried-over chunk path was traversed during state apply.
    h.assert_reader_account_balance(
        &CloudArchiveHarness::test_user_account(),
        CloudArchiveHarness::USER_BALANCE,
    );
    h.kill_historical_reader();

    h.shutdown();
}

/// Bootstraps a reader over a range where one shard has no chunk at the block
/// the state snapshot is taken against, so state reconstruction must start that
/// shard at an earlier height than the others.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_anchor_below_sync_prev() {
    const EPOCH_LENGTH: BlockHeightDelta = CloudArchiveHarness::DEFAULT_EPOCH_LENGTH;
    // The drop patterns index offsets 1 to 4, and the bootstrap range reaches
    // offset 7, so both have to fit.
    assert!(EPOCH_LENGTH > 7);
    let shard_ids = CloudArchiveHarness::all_shard_ids();
    // A sync hash is recorded once every shard has had two new chunks in the
    // epoch, so a shard can take its two early and then miss the block the
    // snapshot is taken against, offset 4 here.
    let shard_missing_late_chunks = shard_ids[0];
    let shard_with_all_chunks = shard_ids[1];
    let shard_missing_early_chunks = shard_ids[2];

    let mut late_drop_pattern = vec![true; EPOCH_LENGTH as usize];
    late_drop_pattern[3] = false;
    late_drop_pattern[4] = false;
    let mut early_drop_pattern = vec![true; EPOCH_LENGTH as usize];
    early_drop_pattern[1] = false;
    early_drop_pattern[2] = false;

    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .drop_chunks(shard_missing_late_chunks, late_drop_pattern)
        .drop_chunks(shard_missing_early_chunks, early_drop_pattern)
        .build();
    h.run_until_epoch(4);

    // Any archived epoch will do, since the drop patterns repeat every epoch. Step
    // back from the archive head so the one we pick is finished and snapshotted.
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let epoch_id = epoch_id_at(&cloud_storage, h.local_min_head() - EPOCH_LENGTH);
    let epoch_data = exec(cloud_storage.get_epoch_data(epoch_id)).unwrap();
    let epoch_start = epoch_data.epoch_start_height();

    // The snapshot is taken at the first height where every shard has had two new
    // chunks in the epoch.
    let snapshot_height = epoch_start + 4;
    let bootstrap_start = snapshot_height + 1;
    let bootstrap_target = snapshot_height + 3;

    // Where reconstruction starts for each shard: the last height at or below the
    // snapshot height with a chunk for it.
    let expected_starts = [
        (shard_missing_late_chunks, snapshot_height - 2),
        (shard_with_all_chunks, snapshot_height),
        (shard_missing_early_chunks, snapshot_height),
    ];
    let reconstruction_start_of = |shard_id| {
        get_state_header_for_epoch(&cloud_storage, epoch_id, shard_id)
            .chunk_height_included()
            .unwrap()
    };
    let has_chunk_at = |height, shard_id| {
        cloud_storage.get_shard_data(height, shard_id).unwrap().unwrap().new_chunk().is_some()
    };
    for (shard_id, reconstruction_start) in expected_starts {
        assert_eq!(
            reconstruction_start_of(shard_id),
            reconstruction_start,
            "reconstruction start, shard {shard_id}"
        );
        assert!(
            has_chunk_at(reconstruction_start, shard_id),
            "shard {shard_id} must have a chunk at height {reconstruction_start}"
        );
        for height in reconstruction_start + 1..=snapshot_height {
            assert!(
                !has_chunk_at(height, shard_id),
                "shard {shard_id} must have no chunk at height {height}"
            );
        }
    }

    // The check this test exists for: reconstruction completes for all three shards.
    h.bootstrap_historical_reader(bootstrap_start, bootstrap_target);
    h.kill_historical_reader();
    h.shutdown();
}

// TODO(cloud_archival): cover epoch data publication at initialization, plus an
// upload error for a batch that crosses an epoch boundary.

/// One shard's chunk producer is offline at some heights; the offline
/// shard's batch entry must be `None` at those heights while other shards
/// remain `Some`.
#[test]
// TODO(spice-test, cloud_archival): spice applies every shard at every block, so no chunk is
// carried.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_missing_chunks_one_shard() {
    // Drop chunks at offset 0 (epoch start), 5 (mid-epoch), and 9 (epoch end)
    // of every epoch. The hard-coded offsets assume epoch length 10.
    assert_eq!(CloudArchiveHarness::DEFAULT_EPOCH_LENGTH, 10);
    let dropped_offsets = [0, 5, 9];
    let all_shard_ids = CloudArchiveHarness::all_shard_ids();
    let dropped_shard = all_shard_ids[0];
    let other_shard = all_shard_ids[1];
    let mut pattern = vec![true; 10];
    for offset in dropped_offsets {
        pattern[offset as usize] = false;
    }
    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .drop_chunks(dropped_shard, pattern)
        .disable_gc()
        .build();
    h.run_until_epoch(4);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let state_root_at = |height| -> CryptoHash {
        *cloud_storage
            .get_shard_data(height, dropped_shard)
            .unwrap()
            .unwrap()
            .chunk_extra()
            .state_root()
    };
    for epoch in [1u64, 2] {
        let probe = epoch * h.epoch_length + h.epoch_length / 2;
        let epoch_id = epoch_id_at(&cloud_storage, probe);
        let epoch_start =
            exec(cloud_storage.get_epoch_data(epoch_id)).unwrap().epoch_start_height();
        for offset in dropped_offsets {
            let height = epoch_start + offset;
            let dropped = cloud_storage.get_shard_data(height, dropped_shard).unwrap().unwrap();
            let other = cloud_storage.get_shard_data(height, other_shard).unwrap().unwrap();
            assert!(
                dropped.new_chunk().is_none(),
                "carried chunk at h={height} must have chunk=None"
            );
            assert!(other.new_chunk().is_some(), "other shard at h={height} must have a new chunk");
            // State advances at every block (bandwidth scheduler), so the
            // carried chunk's state_root must differ from both neighbors.
            let prev = height - 1;
            let next = height + 1;
            assert_ne!(
                state_root_at(height),
                state_root_at(prev),
                "state_root at h={height} (carried) must differ from h={prev}",
            );
            assert_ne!(
                state_root_at(height),
                state_root_at(next),
                "state_root at h={height} (carried) must differ from h={next}",
            );
        }
    }
    h.assert_heads_ok_before_gc();

    let start = h.epoch_length / 2;
    let target = 3 * h.epoch_length;
    h.assert_reader_writer_parity(Reader::Recent, start, target);
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    h.kill_historical_reader();

    h.shutdown();
}

/// Verifies that each archived `ShardData` carries the outcomes and
/// receipt-to-tx info for its `(block_hash, shard_id)` matching the chain
/// store entry-by-entry. Walks every still-on-chain height up to the archived height.
/// The workload produces a receipt of every source, and the walk asserts each one
/// occurred so no assertion here can pass vacuously.
/// Assumes no chunk drops in the iterated window (every shard has a new chunk).
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_outcomes_and_receipts() {
    let gas_limit = Gas::from_teragas(300);
    let mut h = CloudArchiveHarness::builder().disable_gc().gas_limit(gas_limit).build();
    let user_account = CloudArchiveHarness::test_user_account();
    let writer_store = h.writer_store();
    run_receipts_of_every_kind(&mut h.env, &h.writer_id, &user_account, gas_limit, &writer_store);

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let chain_store = writer_store.chain_store();
    let writer_chunk_store = writer_store.chunk_store();

    // Iterate a fixed mid-chain window; assert cloud has caught up past it.
    let start = h.epoch_length / 2;
    let end = 2 * h.epoch_length;
    assert!(
        h.local_min_head() >= end,
        "archived only up to {}, below end {end}",
        h.local_min_head()
    );

    let mut total_outcomes = 0usize;
    let mut total_receipt_to_tx = 0usize;
    for height in start..=end {
        let block_hash = chain_store.get_block_hash_by_height(height).unwrap();
        for shard_id in &CloudArchiveHarness::all_shard_ids() {
            let shard_data = cloud_storage.get_shard_data(height, *shard_id).unwrap().unwrap();

            // Cloud outcome_ids must equal chain's OutcomeIds; each outcome must match.
            let cloud_stored_outcomes: HashMap<CryptoHash, &ExecutionOutcomeWithProof> = shard_data
                .new_chunk()
                .unwrap()
                .transaction_result_for_block()
                .iter()
                .map(|(id, outcome)| (*id, outcome))
                .collect();
            let expected_outcome_ids: HashSet<CryptoHash> = chain_store
                .get_outcomes_by_block_hash_and_shard_id(&block_hash, *shard_id)
                .into_iter()
                .collect();
            let cloud_stored_outcome_ids: HashSet<CryptoHash> =
                cloud_stored_outcomes.keys().copied().collect();
            assert_eq!(
                cloud_stored_outcome_ids, expected_outcome_ids,
                "outcome_ids mismatch at h={height} shard={shard_id}"
            );
            for (id, cloud_stored_outcome) in &cloud_stored_outcomes {
                let chain_outcome =
                    chain_store.get_outcome_by_id_and_block_hash(id, &block_hash).unwrap();
                // `ExecutionOutcomeWithProof` has no `PartialEq`; compare via borsh.
                assert_eq!(
                    to_vec(&chain_outcome).unwrap(),
                    to_vec(*cloud_stored_outcome).unwrap(),
                    "outcome proof mismatch at h={height} shard={shard_id} outcome_id={id}"
                );
            }
            total_outcomes += cloud_stored_outcomes.len();

            let cloud_stored_receipt_to_tx: HashMap<CryptoHash, &ReceiptToTxInfo> = shard_data
                .new_chunk()
                .map(|d| d.receipt_to_tx().iter().map(|(id, info)| (*id, info)).collect())
                .unwrap_or_default();
            for (id, cloud_stored_info) in &cloud_stored_receipt_to_tx {
                assert_eq!(
                    &chain_store.get_receipt_to_tx(id).unwrap(),
                    *cloud_stored_info,
                    "receipt_to_tx info mismatch at h={height} shard={shard_id} receipt_id={id}"
                );
            }
            // Iterate chain's outgoing receipts and verify cloud carries each
            // one's ReceiptToTx when chain has it. Catches a writer that
            // skips entries chain has.
            let chain_outgoing = chain_store
                .get_outgoing_receipts(&block_hash, *shard_id)
                .map(|r| r.to_vec())
                .unwrap_or_default();
            for receipt in &chain_outgoing {
                let receipt_id = receipt.receipt_id();
                if chain_store.get_receipt_to_tx(receipt_id).is_some() {
                    assert!(
                        cloud_stored_receipt_to_tx.contains_key(receipt_id),
                        "outgoing receipt {receipt_id} at h={height} shard={shard_id}: chain has ReceiptToTx but cloud missing",
                    );
                }
            }
            // Cloud's FromTransaction count must equal the chunk's tx count.
            let cloud_stored_from_tx_count = cloud_stored_receipt_to_tx
                .values()
                .filter(|info| {
                    let ReceiptToTxInfo::V1(v1) = **info;
                    matches!(v1.origin, ReceiptOrigin::FromTransaction(_))
                })
                .count();
            let ChunkApplyStats::V1(stats) =
                writer_chunk_store.get_chunk_apply_stats(&block_hash, shard_id).unwrap()
            else {
                unreachable!("freshly written chunks must be ChunkApplyStats::V1");
            };
            assert_eq!(
                cloud_stored_from_tx_count, stats.transactions_num as usize,
                "FromTransaction count mismatch at h={height} shard={shard_id}: cloud has {cloud_stored_from_tx_count}, chunk apply processed {} transactions",
                stats.transactions_num,
            );
            total_receipt_to_tx += cloud_stored_receipt_to_tx.len();
        }
    }
    assert!(total_outcomes > 0, "no outcomes were compared");
    assert!(total_receipt_to_tx > 0, "no receipt_to_tx entries were compared");

    h.bootstrap_historical_reader(start, end);
    h.assert_reader_writer_parity(Reader::Historical, start, end);
    h.kill_historical_reader();

    h.shutdown();
}

/// Verifies that the reader's store has a row at every height in the per-block cold
/// columns the reader reconstructs from cloud data.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_reconstructs_per_block_columns() {
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(3 + MIN_GC_NUM_EPOCHS_TO_KEEP);
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    h.bootstrap_historical_reader(start, target);

    let store = h.historical_reader_store();

    for height in start..=target {
        let block_hash: CryptoHash = store
            .get_ser(DBCol::BlockHeight, &index_to_bytes(height))
            .expect("BlockHeight missing");
        assert!(
            store.exists(DBCol::BlockPerHeight, &index_to_bytes(height)),
            "BlockPerHeight missing at h={height}"
        );
        assert!(
            store.exists(DBCol::ChunkHashesByHeight, &index_to_bytes(height)),
            "ChunkHashesByHeight missing at h={height}"
        );
        let block_ordinal = store
            .chain_store()
            .get_block_merkle_tree(&block_hash)
            .expect("BlockMerkleTree missing")
            .size();
        let ordinal_block_hash: CryptoHash = store
            .get_ser(DBCol::BlockOrdinal, &index_to_bytes(block_ordinal))
            .unwrap_or_else(|| panic!("BlockOrdinal missing at h={height}"));
        assert_eq!(
            ordinal_block_hash, block_hash,
            "BlockOrdinal at h={height} names another block"
        );
        if height < target {
            assert!(
                store.exists(DBCol::NextBlockHashes, block_hash.as_ref()),
                "NextBlockHashes missing at h={height}"
            );
        }
    }

    h.kill_historical_reader();
    h.shutdown();
}

/// Verifies that the reader's store holds the epoch-keyed columns that close an epoch.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_reconstructs_epoch_columns() {
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(6);
    // Past the epochs a node writes info for while initializing from genesis, so the
    // parity walk compares rows only the blob could have supplied.
    let start = 3 * h.epoch_length + h.epoch_length / 2;
    let target = 5 * h.epoch_length;
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);

    let reader = h.historical_reader_store();
    let writer = h.writer_store();

    for col in [DBCol::EpochInfo, DBCol::EpochValidatorInfo, DBCol::EpochLightClientBlocks] {
        let mut compared = 0;
        for (key, value) in reader.iter(col) {
            let expected = writer
                .get(col, key.as_ref())
                .unwrap_or_else(|| panic!("{col} row {key:?} is not the writer's"));
            assert_eq!(value.as_ref(), expected.as_ref(), "{col} value differs for {key:?}");
            compared += 1;
        }
        assert!(compared > 0, "reader holds no {col} row");
    }

    // Each blob also writes the epoch above its own, which a node needs to resolve the
    // epoch of the block a head names, so the newest epoch pulled adds one more.
    const GENESIS_INIT_EPOCH_INFOS: usize = 2;
    let epochs_pulled = reader.iter(DBCol::EpochStart).count();
    let epoch_infos = reader.iter(DBCol::EpochInfo).count();
    assert_eq!(
        epoch_infos,
        epochs_pulled + 1 + GENESIS_INIT_EPOCH_INFOS,
        "reader holds {epoch_infos} EpochInfo rows for {epochs_pulled} epochs pulled",
    );

    h.kill_historical_reader();
    h.shutdown();
}

/// Verifies that the reader's store has a row per shard in the per-shard cold columns, at
/// every height in the range.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_reconstructs_per_shard_columns() {
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(3 + MIN_GC_NUM_EPOCHS_TO_KEEP);
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    h.bootstrap_historical_reader(start, target);

    let store = h.historical_reader_store();

    for height in start..=target {
        let block_hash: CryptoHash = store
            .get_ser(DBCol::BlockHeight, &index_to_bytes(height))
            .expect("BlockHeight missing");
        let block: Block = store.get_ser(DBCol::Block, block_hash.as_ref()).unwrap();
        for shard_uid in &CloudArchiveHarness::all_shard_uids() {
            let shard_id = shard_uid.shard_id();
            let block_shard_key = get_block_shard_id(&block_hash, shard_id);
            let block_shard_uid_key = get_block_shard_uid(&block_hash, shard_uid);
            assert!(
                store.exists(DBCol::ChunkExtra, &block_shard_uid_key),
                "ChunkExtra missing at h={height} shard={shard_id}"
            );
            assert!(
                store.exists(DBCol::ChunkApplyStats, &block_shard_key),
                "ChunkApplyStats missing at h={height} shard={shard_id}"
            );
            assert!(
                store.exists(DBCol::IncomingReceipts, &block_shard_key),
                "IncomingReceipts missing at h={height} shard={shard_id}"
            );
            assert!(
                store.exists(DBCol::OutgoingReceipts, &block_shard_key),
                "OutgoingReceipts missing at h={height} shard={shard_id}"
            );
            assert!(
                store.exists(DBCol::OutcomeIds, &block_shard_key),
                "OutcomeIds missing at h={height} shard={shard_id}"
            );
            let chunk_header = block
                .chunks()
                .iter_raw()
                .find(|c| c.shard_id() == shard_id)
                .cloned()
                .unwrap_or_else(|| panic!("chunk header missing at h={height} shard={shard_id}"));
            assert!(
                store.exists(DBCol::Chunks, chunk_header.chunk_hash().as_ref()),
                "Chunks missing at h={height} shard={shard_id}"
            );
        }
    }

    h.kill_historical_reader();
    h.shutdown();
}

/// Verifies that the reader's store has the per-shard rows that come off chunk-apply
/// activity, and that every outcome resolves to the transaction or receipt it came from.
/// The test submits a cross-shard transfer before the range to populate them.
#[test]
// TODO(spice-test, cloud_archival): cloud archival bootstrap needs a chunk in the state sync
// header, which spice headers do not carry.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_reconstructs_per_shard_data_columns() {
    let user_account = CloudArchiveHarness::test_user_account();
    let mut h = CloudArchiveHarness::builder().build();
    let tx =
        h.env.validator().tx_send_money(&user_account, &h.writer_id, Balance::from_yoctonear(100));
    h.env.validator().submit_tx(tx);
    h.run_until_epoch(3 + MIN_GC_NUM_EPOCHS_TO_KEEP);
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    h.bootstrap_historical_reader(start, target);

    let store = h.historical_reader_store();

    let mut have_transactions = false;
    let mut have_receipts = false;
    let mut have_transaction_result_for_block = false;
    let mut have_receipt_to_tx = false;
    let mut have_state_changes = false;

    for height in start..=target {
        let block_hash: CryptoHash = store
            .get_ser(DBCol::BlockHeight, &index_to_bytes(height))
            .expect("BlockHeight missing");
        let block: Block = store.get_ser(DBCol::Block, block_hash.as_ref()).unwrap();
        for shard_uid in &CloudArchiveHarness::all_shard_uids() {
            let shard_id = shard_uid.shard_id();
            let block_shard_key = get_block_shard_id(&block_hash, shard_id);
            let chunk_header =
                block.chunks().iter_raw().find(|c| c.shard_id() == shard_id).cloned().unwrap();
            let chunk: ShardChunk =
                store.get_ser(DBCol::Chunks, chunk_header.chunk_hash().as_ref()).unwrap();
            for tx in chunk.to_transactions() {
                if store.exists(DBCol::Transactions, tx.get_hash().as_ref()) {
                    have_transactions = true;
                }
            }
            for receipt in chunk.prev_outgoing_receipts() {
                if store.exists(DBCol::Receipts, receipt.receipt_id().as_ref()) {
                    have_receipts = true;
                }
            }
            let outcome_ids: Vec<CryptoHash> =
                store.get_ser(DBCol::OutcomeIds, &block_shard_key).unwrap_or_default();
            for outcome_id in &outcome_ids {
                if store.exists(
                    DBCol::TransactionResultForBlock,
                    &get_outcome_id_block_hash(outcome_id, &block_hash),
                ) {
                    have_transaction_result_for_block = true;
                }
                // What an indexer walks: every outcome names either the transaction or
                // the receipt it came from, and reads that body back.
                assert!(
                    store.exists(DBCol::Transactions, outcome_id.as_ref())
                        || store.exists(DBCol::Receipts, outcome_id.as_ref()),
                    "outcome {outcome_id} at h={height} shard={shard_id} names neither a \
                     transaction nor a receipt the reader holds",
                );
            }
            let outgoing: Vec<Receipt> =
                store.get_ser(DBCol::OutgoingReceipts, &block_shard_key).unwrap_or_default();
            for receipt in &outgoing {
                if store.exists(DBCol::ReceiptToTx, receipt.receipt_id().as_ref()) {
                    have_receipt_to_tx = true;
                }
            }
        }
        let state_changes_prefix: Vec<u8> = KeyForStateChanges::for_block(&block_hash).into();
        if store.iter_prefix(DBCol::StateChanges, &state_changes_prefix).next().is_some() {
            have_state_changes = true;
        }
    }

    assert!(have_transactions, "no transactions reconstructed");
    assert!(have_receipts, "no receipts reconstructed");
    assert!(have_transaction_result_for_block, "no transaction_result_for_block reconstructed");
    assert!(have_receipt_to_tx, "no receipt_to_tx reconstructed");
    assert!(have_state_changes, "no state_changes reconstructed");

    h.kill_historical_reader();
    h.shutdown();
}

/// Verifies that with one shard's chunk dropped at a specific height in the
/// bootstrapped range, the trie state for that shard is queryable at the
/// missing-chunk height and its immediate neighbors via the block's chunk
/// header `prev_state_root`.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_intermediate_state_through_missing_chunk() {
    let dropped_shard = CloudArchiveHarness::all_shard_ids()[0];
    let dropped_shard_uid = CloudArchiveHarness::all_shard_uids()[0];
    let epoch_length = CloudArchiveHarness::DEFAULT_EPOCH_LENGTH;
    // `drop_chunks` keys its pattern on the height within an epoch, so the offset picked
    // here becomes an absolute height only once the epoch start is known.
    let dropped_offset = epoch_length / 2 + 1;
    let mut pattern = vec![true; epoch_length as usize];
    pattern[dropped_offset as usize] = false;

    let mut h =
        CloudArchiveHarness::builder().validators(4).drop_chunks(dropped_shard, pattern).build();
    h.run_until_epoch(3 + MIN_GC_NUM_EPOCHS_TO_KEEP);
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let start = h.epoch_length / 2;
    let target = h.epoch_length + h.epoch_length / 2;
    let epoch_start = exec(cloud_storage.get_epoch_data(epoch_id_at(&cloud_storage, start)))
        .unwrap()
        .epoch_start_height();
    let dropped_height: BlockHeight = epoch_start + dropped_offset;
    assert!(
        start < dropped_height && dropped_height < target,
        "dropped height {dropped_height} must sit inside the bootstrap range"
    );
    h.bootstrap_historical_reader(start, target);

    let store = h.historical_reader_store();
    let tries = build_shard_tries(&store);

    // For each height read the block, take dropped_shard's chunk header
    // `prev_state_root` as the state at that height for that shard, and check
    // it resolves in the trie. At `dropped_height` the chunk header must be
    // a reused one.
    for h_check in [dropped_height - 1, dropped_height, dropped_height + 1] {
        let hash: CryptoHash = store
            .get_ser(DBCol::BlockHeight, &index_to_bytes(h_check))
            .expect("BlockHeight missing");
        let block: Block = store.get_ser(DBCol::Block, hash.as_ref()).unwrap();
        let chunk_header =
            block.chunks().iter_raw().find(|c| c.shard_id() == dropped_shard).cloned().unwrap();
        if h_check == dropped_height {
            assert!(
                !chunk_header.is_new_chunk(h_check),
                "chunk for shard {dropped_shard} should be missing at h={h_check}"
            );
        }
        let state_root = chunk_header.prev_state_root();
        assert!(
            has_state_root(&tries, dropped_shard_uid, state_root),
            "state unreachable for shard {dropped_shard} at h={h_check}"
        );
    }

    h.kill_historical_reader();
    h.shutdown();
}

/// The writer archives across a resharding boundary.
/// A shard the resharding removes ends its batch at the resharding block and the
/// new child shard starts the next, while the shards and blocks that survive the
/// resharding span it in one batch, so a `BatchId` never names two batches.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_resharding_batch_boundary() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().build();

    // resharding data
    let r = h.run_until_one_epoch_after_resharding();

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let shard_batch =
        |height, shard| cloud_storage.get_shard_batch_for_height(height, shard).unwrap();
    let spans_boundary = |start: BlockHeight, end: BlockHeight| {
        start <= r.resharding_block_height && end > r.resharding_block_height
    };

    assert_eq!(
        shard_batch(r.resharding_block_height, r.parent_shard).end_height(),
        r.resharding_block_height,
        "removed parent shard batch must end at the resharding block"
    );
    assert_eq!(
        shard_batch(r.resharding_block_height + 1, r.child_shard).start_height(),
        r.resharding_block_height + 1,
        "new child shard batch must start after the resharding block"
    );
    let carried_batch = shard_batch(r.resharding_block_height, r.carried_shard);
    assert!(
        spans_boundary(carried_batch.start_height(), carried_batch.end_height()),
        "carried-over shard batch must span the resharding boundary"
    );
    let block_batch =
        exec(cloud_storage.get_block_batch_for_height(r.resharding_block_height)).unwrap();
    assert!(
        spans_boundary(block_batch.start_height(), block_batch.end_height()),
        "block batch must span the resharding boundary"
    );

    let parent_local_head = h
        .writer_store()
        .cloud_archival_store()
        .writer_shard_head(r.parent_shard)
        .expect("removed parent shard head recorded");
    assert_eq!(
        parent_local_head, r.resharding_block_height,
        "removed parent's local shard head must stop at the resharding block"
    );

    // TODO(cloud_archival): once state reconstruction crosses a resharding, bootstrap from
    // the height below the resharding block to the height above it and compare against the
    // writer. Both readers take the batch clamp and the two-layout shard set from there.

    h.shutdown();
}

/// A resharding whose block is the last height of a batch leaves the whole batch
/// in the old epoch, so the writer archives every shard for the whole batch under
/// the old layout and the new child shards begin in the next batch.
#[test]
// TODO(spice-test, spice-resharding): resharding under spice is not supported yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_resharding_on_batch_boundary() {
    // batch_size 1 puts every block in its own batch, so the resharding block is
    // always the end of its batch.
    let mut h = CloudArchiveHarness::builder().enable_resharding().batch_size(1).build();

    // resharding data
    let r = h.run_until_one_epoch_after_resharding();

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let shard_batch =
        |height, shard| cloud_storage.get_shard_batch_for_height(height, shard).unwrap();

    assert_eq!(
        shard_batch(r.resharding_block_height, r.parent_shard).end_height(),
        r.resharding_block_height,
        "removed parent shard batch must end at the resharding block"
    );
    assert_eq!(
        shard_batch(r.resharding_block_height + 1, r.child_shard).start_height(),
        r.resharding_block_height + 1,
        "new child shard batch must start in the next batch, after the boundary"
    );

    // TODO(cloud_archival): once state reconstruction crosses a resharding, bootstrap over
    // the resharding block and the height above it, where both readers must leave the child
    // out of the first batch.

    h.shutdown();
}

/// The writer attaches inverse state changes to the new-layout shards inside the
/// resharding gap window. At the default batch size the gap sits in the batch
/// that straddles the resharding boundary.
#[test]
// TODO(spice-test, spice-resharding): resharding under spice is not supported yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_resharding_inverse_deltas() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().build();

    let r = h.run_until_one_epoch_after_resharding();

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let gap_batch =
        exec(cloud_storage.get_block_batch_for_height(r.new_epoch_first_height)).unwrap();
    assert!(
        gap_batch.start_height() <= r.resharding_block_height,
        "the gap block must share the batch that straddles the resharding boundary"
    );

    h.assert_writer_inverse_deltas(&r);

    h.shutdown();
}

/// The writer still attaches inverse state changes at `batch_size` 1, where the
/// resharding boundary and the first gap block fall in separate batches, and a gap block
/// archives the same bytes whether or not the epoch has recorded its sync hash.
#[test]
// TODO(spice-test, spice-resharding): resharding under spice is not supported yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_resharding_inverse_deltas_batch_size_1() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().batch_size(1).build();

    let r = h.run_until_one_epoch_after_resharding();

    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let gap_batch =
        exec(cloud_storage.get_block_batch_for_height(r.new_epoch_first_height)).unwrap();
    assert!(
        gap_batch.start_height() > r.resharding_block_height,
        "the resharding boundary and the first gap block must fall in separate batches"
    );

    h.assert_writer_inverse_deltas(&r);

    // The top of the resharding gap comes from the epoch's sync hash, which the epoch
    // records only once that block is final. A writer at the head reaches a gap block
    // before that row exists; one catching up reaches it after.
    let height = r.sync_block_height - 1;
    let archived_with_record =
        cloud_storage.get_shard_data(height, r.child_shard).unwrap().unwrap();

    // Delete the row, wind the writer back below this height, and archive it again.
    let new_epoch_id = epoch_id_at(&cloud_storage, r.new_epoch_first_height);
    let writer_store = h.writer_store();
    let mut update = writer_store.store_update();
    update.delete(DBCol::StateSyncHashes, new_epoch_id.as_ref());
    update.commit();
    h.rewind_cloud_shard_head(r.child_shard, height - 1);
    h.restart_writer();
    h.run_one_more_epoch();

    let archived_without_record =
        cloud_storage.get_shard_data(height, r.child_shard).unwrap().unwrap();
    assert_eq!(
        to_vec(&archived_without_record).unwrap(),
        to_vec(&archived_with_record).unwrap(),
        "shard {} at h={height} archived differently with and without the sync-hash row",
        r.child_shard,
    );

    h.shutdown();
}

/// A resharding epoch's state snapshot is uploaded even when the snapshot cadence
/// would otherwise skip that epoch.
#[test]
// TODO(spice-test, spice-resharding): resharding under spice is not supported yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_resharding_snapshot_forced_off_cadence() {
    // A cadence past every epoch this test reaches skips all snapshots except the
    // forced resharding one.
    let mut h =
        CloudArchiveHarness::builder().enable_resharding().snapshot_every_n_epochs(1000).build();

    let r = h.run_until_one_epoch_after_resharding();
    h.assert_resharding_epoch_snapshot_forced(&r);

    h.shutdown();
}

/// A writer whose config names a carried-over shard by that shard's own `ShardUId` restarts after
/// a dynamic split and keeps archiving the shard. The shard is the writer's only component, so
/// failing to resolve it aborts initialization.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_restart_after_resharding() {
    let base_shard_layout = CloudArchiveHarness::default_shard_layout();
    let boundary: AccountId = CloudArchiveHarness::RESHARDING_BOUNDARY_ACCOUNT.parse().unwrap();
    let split_shard_id = base_shard_layout.account_id_to_shard_id(&boundary);
    let carried_shard_uid = base_shard_layout
        .shard_uids()
        .find(|shard_uid| shard_uid.shard_id() != split_shard_id)
        .expect("layout has a shard other than the resharding parent");

    let mut h = CloudArchiveHarness::builder()
        .enable_resharding()
        .archive_block_data(false)
        .tracked_shards(vec![carried_shard_uid])
        .build();
    h.run_until_one_epoch_after_resharding();
    let new_shard_layout = h.new_shard_layout();
    // This shard has no ancestors under the new layout (the split left it alone), so the tracker
    // can only resolve it by matching its own uid, which the split carries over unchanged.
    assert!(new_shard_layout.ancestor_uids(carried_shard_uid.shard_id()).unwrap().is_empty());
    assert!(new_shard_layout.shard_uids().any(|shard_uid| shard_uid == carried_shard_uid));
    let min_head_before_restart = h.local_min_head();

    h.restart_writer();
    h.run_one_more_epoch();

    assert!(
        h.local_min_head() > min_head_before_restart,
        "archivization stalled at {min_head_before_restart} across the restart"
    );
    h.shutdown();
}

/// A writer whose config names the shard that gets split keeps archiving across a restart after
/// the split, now resolving the children of that shard.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_writer_restart_after_resharding_tracking_split_shard() {
    let boundary: AccountId = CloudArchiveHarness::RESHARDING_BOUNDARY_ACCOUNT.parse().unwrap();
    let split_shard_uid =
        CloudArchiveHarness::default_shard_layout().account_id_to_shard_uid(&boundary);

    let mut h = CloudArchiveHarness::builder()
        .enable_resharding()
        .archive_block_data(false)
        .tracked_shards(vec![split_shard_uid])
        .build();
    h.run_until_one_epoch_after_resharding();
    let new_shard_layout = h.new_shard_layout();
    assert!(!new_shard_layout.shard_ids().any(|shard_id| shard_id == split_shard_uid.shard_id()));
    let children_shard_uids = new_shard_layout
        .get_children_shards_uids(split_shard_uid.shard_id())
        .expect("the split shard has children");
    assert_eq!(children_shard_uids.len(), 2);
    let min_head_before_restart = h.local_min_head();

    h.restart_writer();
    h.run_one_more_epoch();

    assert!(
        h.local_min_head() > min_head_before_restart,
        "archivization stalled at {min_head_before_restart} across the restart"
    );
    h.shutdown();
}

/// The resharding writer matches carried-over shards by ShardUId and reads them
/// under the new layout across the boundary. That is correct only because a
/// version-stable resharding leaves a carried shard's account-to-shard mapping
/// unchanged; listing every version forces that assumption to be re-verified when
/// a new one lands.
#[test]
fn test_cloud_archival_writer_resharding_known_shard_layout_versions() {
    match CloudArchiveHarness::default_shard_layout() {
        ShardLayout::V0(_) | ShardLayout::V1(_) | ShardLayout::V2(_) | ShardLayout::V3(_) => {}
    }
}

/// Across a resharding boundary, the cloud `BlockData` captures every
/// `DBCol::ChunkProducers` row for a block, and `save_block_data` reconstructs
/// them byte-for-byte into a fresh store. The boundary block is the last block
/// of the pre-split epoch; the capture is a block-hash prefix scan, so it is
/// layout-agnostic and round-trips the rows the row writer wrote (the anchor's own
/// pre-split layout) without consulting any layout.
#[test]
// TODO(spice-test, cloud_archival): cloud archival does not support spice yet.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_reconstructs_chunk_producers() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().disable_gc().build();
    let r = h.run_until_one_epoch_after_resharding();

    let boundary_height = r.resharding_block_height;
    let writer = h.writer_store();
    let block_hash = writer.chain_store().get_block_hash_by_height(boundary_height).unwrap();

    // Writer's own ChunkProducers rows for the boundary block, keyed
    // block_hash||shard_id.
    let writer_rows: BTreeMap<Vec<u8>, Vec<u8>> = writer
        .iter_prefix(DBCol::ChunkProducers, block_hash.as_ref())
        .map(|(k, v)| (k.into_vec(), v.into_vec()))
        .collect();
    assert!(
        !writer_rows.is_empty(),
        "EarlyKickout must be active so the boundary block has written ChunkProducers rows"
    );

    // The captured shard_ids must be the boundary block's OWN (pre-split) layout's, matching
    // what the own-epoch row writer wrote; pinning inequality with the post-split set proves the
    // reshard actually changed the layout, so the round-trip below is not vacuous.
    let captured_shards: HashSet<ShardId> =
        writer_rows.keys().map(|k| get_block_shard_id_rev(k).unwrap().1).collect();
    let new_shards: HashSet<ShardId> = h.new_shard_layout().shard_ids().collect();
    let base_shards: HashSet<ShardId> = CloudArchiveHarness::all_shard_ids().into_iter().collect();
    assert_eq!(captured_shards, base_shards, "boundary rows must use the pre-split layout");
    assert_ne!(captured_shards, new_shards, "post-split layout must differ from the base layout");

    // TODO(cloud_archival): once an unignored test bootstraps a reader across a resharding
    // boundary and runs assert_reader_writer_parity over the boundary block, that covers
    // ChunkProducers and the two asserts below (blob vs writer, reconstructed vs writer)
    // become redundant; drop them then.
    // The cloud blob round-trips those rows: `build_block_data` populated
    // `chunk_producers`, borsh serialized it, and `get_block_data` deserialized it.
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let block_data = cloud_storage.get_block_data(boundary_height).unwrap().unwrap();
    let blob_rows: BTreeMap<Vec<u8>, Vec<u8>> = block_data
        .chunk_producers()
        .iter()
        .map(|(shard_id, stake)| {
            (get_block_shard_id(&block_hash, *shard_id), to_vec(stake).unwrap())
        })
        .collect();
    assert_eq!(blob_rows, writer_rows, "cloud blob rows must match the writer's rows");

    // `save_block_data` writes them back byte-for-byte into a fresh store; only
    // ChunkProducers is asserted.
    let fresh = create_test_store();
    let mut update = fresh.store_update();
    save_block_data(&mut update, &block_data);
    update.commit();
    let fresh_rows: BTreeMap<Vec<u8>, Vec<u8>> = fresh
        .iter_prefix(DBCol::ChunkProducers, block_hash.as_ref())
        .map(|(k, v)| (k.into_vec(), v.into_vec()))
        .collect();
    assert_eq!(fresh_rows, writer_rows, "reconstructed rows must match the writer byte-for-byte");

    h.shutdown();
}

/// Bootstraps a reader across a resharding boundary and asserts the reader trie
/// holds every base (old-layout) shard's state at the resharding block, and
/// every new-layout shard's state both inside the resharding gap (reached by
/// inverse walk) and at the snapshot (reached by forward replay).
#[test]
// TODO(cloud_archival): un-ignore when resharding support is implemented.
#[ignore]
fn test_cloud_archival_resharding_gap_inverse_walk() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().build();

    let r = h.run_until_one_epoch_after_resharding();
    let checkpoints: [(&str, BlockHeight, &[ShardUId]); 3] = [
        ("base (old layout)", r.resharding_block_height, r.base_shard_uids.as_slice()),
        ("new layout (gap)", r.new_epoch_first_height, r.new_shard_uids.as_slice()),
        ("new layout (snapshot)", r.sync_block_height, r.new_shard_uids.as_slice()),
    ];

    h.bootstrap_historical_reader(r.resharding_block_height, r.sync_block_height);

    let reader_tries = build_shard_tries(&h.historical_reader_store());
    // Expected state roots are the writer's own chunk extras; each must resolve
    // to a reachable root in the reader trie.
    for (label, height, shard_uids) in checkpoints {
        let block_hash = h.writer_store().chain_store().get_block_hash_by_height(height).unwrap();
        for uid in shard_uids {
            let state_root = *h
                .writer_store()
                .chunk_store()
                .get_chunk_extra(&block_hash, uid)
                .unwrap()
                .state_root();
            assert!(
                has_state_root(&reader_tries, *uid, state_root),
                "{label} shard {uid} state at h={height} unreachable in reader trie"
            );
        }
    }

    h.kill_historical_reader();
    h.shutdown();
}

/// An epoch whose blocks are the newest the chain has cannot say where its sync block is yet,
/// because that block has not been produced. Asking has to come back empty rather than fail.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_resharding_ceiling_at_the_chain_tip() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().disable_gc().build();
    let last_block_of_prev_epoch = h.run_until_resharding_epoch_starts();
    let store = h.writer_store();
    let chain_store = store.chain_store();

    let epoch_id = h.env.node_for_account(&h.writer_id).head().epoch_id;
    assert!(
        chain_store.get_current_epoch_sync_hash(&epoch_id).is_none(),
        "the epoch already recorded its sync block, so there is nothing to work out"
    );
    assert_eq!(
        derive_epoch_sync_hash(&chain_store, &last_block_of_prev_epoch).unwrap(),
        None,
        "the epoch named a sync block the chain has not produced"
    );

    h.shutdown();
}

/// A writer archives the same bytes whether it reads the epoch's sync block from its store or
/// works it out from the chain. A store that received the epoch's headers out of order never
/// records it, and it decides which blocks carry inverse state changes.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_resharding_gap_without_the_sync_hash_row() {
    let mut h = CloudArchiveHarness::builder().enable_resharding().disable_gc().build();
    let r = h.run_until_one_epoch_after_resharding();

    let store = h.writer_store();
    let chain_store = store.chain_store();
    let epoch_header = chain_store
        .get_block_header(&chain_store.get_block_hash_by_height(r.new_epoch_first_height).unwrap())
        .unwrap();
    let derived = derive_epoch_sync_hash(&chain_store, epoch_header.prev_hash()).unwrap().unwrap();
    assert_eq!(
        chain_store.get_block_height(&derived).unwrap(),
        r.sync_block_height,
        "the chain and the store disagree on where the epoch's sync block is"
    );

    // Blocks above the sync block are the ones that can differ: the sync block puts them
    // outside the gap, and a writer that cannot find it treats every block as inside.
    let shard_id = r.child_shard;
    let cloud_storage = get_cloud_storage(&h.env, &h.writer_id);
    let with_sync_hash =
        to_vec(&cloud_storage.get_shard_data(r.sync_block_height + 1, shard_id).unwrap().unwrap())
            .expect("the writer archived the height while its store held the sync block");

    // Take the sync block away and have the writer archive the same height again.
    delete_epoch_sync_hash(&store, epoch_header.epoch_id());
    h.rewind_cloud_shard_head(shard_id, r.sync_block_height);
    h.restart_writer();
    // One epoch past where `run_until_one_epoch_after_resharding` left the chain.
    h.run_until(r.new_epoch_first_height + 2 * h.epoch_length);

    let without_sync_hash =
        to_vec(&cloud_storage.get_shard_data(r.sync_block_height + 1, shard_id).unwrap().unwrap())
            .expect("the writer archived the height again with the sync block gone");
    assert_eq!(
        with_sync_hash, without_sync_hash,
        "shard {shard_id} just above the sync block archives differently once it is gone"
    );

    h.shutdown();
}

/// The recent reader points the heads a query resolves against at its own position, so a
/// query on the store it took over answers there and not at the stopped node's head.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_writes_the_chain_heads() {
    let mut h = CloudArchiveHarness::builder().dont_take_over_rpc().disable_gc().build();
    h.run_until_epoch(2);

    let stopped_node_head = h.rpc_store().chain_store().head().unwrap().last_block_hash;
    let reader = h.start_recent_reader();
    h.run_until_epoch(3);

    let store = h.recent_reader_store();
    let reader_head = store.cloud_archival_store().reader_head().expect("the reader holds a head");
    let chain_store = store.chain_store();
    // By hash rather than height, since a reader head can name a height carrying no block.
    let heads = [
        ("HEAD", chain_store.head()),
        ("FINAL_HEAD", chain_store.final_head()),
        ("HEADER_HEAD", chain_store.header_head()),
    ];
    for (name, tip) in heads {
        let tip = tip.unwrap_or_else(|error| panic!("{name} missing from the store: {error}"));
        assert_eq!(
            tip.last_block_hash, reader_head.last_present_block_hash,
            "{name} does not name the block the reader head continues from"
        );
    }
    assert_ne!(
        store.chain_store().head().unwrap().last_block_hash,
        stopped_node_head,
        "the reader left the heads where the stopped node had them"
    );

    reader.stop();
    h.shutdown();
}

/// A store bootstrapped without the trie carries the row naming each shard's state root and
/// nothing behind it, so the recent reader has to refuse it at the door rather than run and
/// fail on the first height it applies.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_refuses_a_store_without_state() {
    let mut h = CloudArchiveHarness::builder().disable_gc().dont_take_over_rpc().build();
    h.run_until_epoch(3);
    let start = h.epoch_length + 1;
    let target = h.epoch_length * 2;
    let reader_id: AccountId = "reader".parse().unwrap();
    bootstrap_historical_reader(&mut h.env, &reader_id, start, target, true);
    h.historical_reader_id = Some(reader_id.clone());

    let client = h.env.node_for_account(&reader_id).client();
    let reader = CloudArchivalRecentReader::new(
        h.env.test_loop.clock(),
        h.historical_reader_store(),
        h.open_cloud_storage(&reader_id),
        client.epoch_manager.clone(),
        client.shard_tracker.clone(),
        CloudArchiveHarness::RECENT_READER_POLLING_INTERVAL,
    );
    let Err(error) = exec(reader.cloud_archival_loop()) else {
        panic!("the reader ran on a store holding no state");
    };
    assert!(
        format!("{error:?}").contains("MissingTrieValue"),
        "refused for the wrong reason: {error:?}"
    );

    h.kill_historical_reader();
    h.shutdown();
}

/// The recent reader holds its head at a shard the bucket carries no further, even
/// though blocks and the other shards reach past it, and moves on once that shard is
/// published again.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_waits_for_a_lagging_shard() {
    let held_shard = CloudArchiveHarness::all_shard_ids()[0];
    let mut h = CloudArchiveHarness::builder().dont_take_over_rpc().disable_gc().build();
    h.run_until_epoch(2);
    let reader = h.start_recent_reader();

    // Freeze the archive where it stands, so nothing republishes the head moved below.
    h.pause_writer();
    let archived_to = h.cloud_shard_head(held_shard);
    let batch_size = BlockHeight::from(CloudArchiveHarness::TEST_BATCH_SIZE);
    // A batch end below the shard head, and a reader head a batch below that, so the
    // reader has whole batches to take and the held shard is what stops it.
    let hold_at = archived_to - batch_size;
    let reader_from = hold_at - batch_size;
    h.rewind_cloud_shard_head(held_shard, hold_at);
    h.rewind_reader_head(reader_from);

    h.run_until_epoch(3);
    let block_head = h.cloud_block_head();
    assert!(
        block_head > hold_at,
        "blocks stopped at {block_head} too, so nothing held the reader back"
    );
    assert_eq!(
        h.recent_reader_height(),
        hold_at,
        "the reader passed shard {held_shard}, which the bucket carries only to {hold_at}"
    );
    // Every other shard reaches past the hold point, so the held one is what the reader
    // is waiting on.
    for shard_id in CloudArchiveHarness::all_shard_ids() {
        let shard_head = h.cloud_shard_head(shard_id);
        if shard_id == held_shard {
            assert_eq!(shard_head, hold_at, "shard {shard_id} left the hold point");
        } else {
            assert!(
                shard_head > hold_at,
                "shard {shard_id} stops at {shard_head} too, so it could be holding the reader"
            );
        }
    }

    // The writer publishes the shard again, and the head pinned to it moves on.
    h.restart_writer();
    h.run_until_epoch(4);
    assert!(
        h.recent_reader_height() > hold_at,
        "the reader stayed at {hold_at} after shard {held_shard} caught up"
    );
    h.assert_reader_writer_parity(Reader::Recent, reader_from, h.recent_reader_height());

    reader.stop();
    h.shutdown();
}

/// The recent reader moves each shard's state forward over the heights it takes, so every
/// state root the writer recorded across the followed range resolves in the reader's trie.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_reconstructs_shard_state() {
    let mut h = CloudArchiveHarness::builder().build();
    h.run_until_epoch(2);
    let followed_to = h.recent_reader_height();
    assert!(
        followed_to > h.genesis_height() + h.epoch_length,
        "the reader followed to {followed_to}, which is under one epoch"
    );

    let reader_tries = build_shard_tries(&h.recent_reader_store());
    let writer_store = h.writer_store();
    for height in h.genesis_height() + 1..=followed_to {
        let block_hash = writer_store.chain_store().get_block_hash_by_height(height).unwrap();
        for shard_uid in CloudArchiveHarness::all_shard_uids() {
            let state_root = *writer_store
                .chunk_store()
                .get_chunk_extra(&block_hash, &shard_uid)
                .unwrap()
                .state_root();
            assert!(
                has_state_root(&reader_tries, shard_uid, state_root),
                "shard {shard_uid} state at h={height} unreachable in the reader trie"
            );
        }
    }

    h.shutdown();
}

/// An RPC node runs for a while, becomes the recent reader, and follows the
/// bucket from there. What gc took before the switch stays gone, and what the
/// reader holds afterwards is kept, because no gc runs once it has switched.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_gc_stops_at_takeover() {
    let mut h = CloudArchiveHarness::builder().dont_take_over_rpc().build();
    let gced = h.epoch_length / 2;
    // One epoch past the garbage-collection window, so the probe height is below
    // the tail by the time the node switches over.
    h.run_until_epoch(h.gc_num_epochs_to_keep + 1);
    let reader = h.start_recent_reader();
    let kept = h.recent_reader_store().chain_store().head().unwrap().height;
    // Twice as far again, so gc would have taken the block held at the switch if
    // anything still gc-ed this database.
    h.run_until_epoch(2 * (h.gc_num_epochs_to_keep + 1));

    let reader_store = h.recent_reader_store().chain_store();
    // Garbage collection never touches the height index, only the block, so
    // resolve the hash and then look for the block itself.
    let gced_hash = reader_store.get_block_hash_by_height(gced).unwrap();
    assert!(
        reader_store.get_block(&gced_hash).is_err(),
        "block {gced} was not GC-ed before the switch"
    );

    let kept_hash = reader_store.get_block_hash_by_height(kept).unwrap();
    assert!(
        reader_store.get_block(&kept_hash).is_ok(),
        "block {kept}, held at the switch, was GC-ed afterwards"
    );

    // The reader takes whole batches, so its head may trail the bucket by one.
    let head = h.recent_reader_height();
    let bucket_head = exec(get_cloud_storage(&h.env, &h.writer_id).get_cloud_block_head())
        .expect("reading the bucket's block head")
        .expect("the writer published a block head");
    assert!(head <= bucket_head, "the reader passed the bucket: {head} over {bucket_head}");
    assert!(
        head + u64::from(CloudArchiveHarness::TEST_BATCH_SIZE) >= bucket_head,
        "the reader did not catch up: head {head}, bucket head {bucket_head}"
    );

    reader.stop();
    h.shutdown();
}

/// A run of dropped heights straddles a batch edge, so one batch loses its tail and the
/// next loses its head, and the recent reader walks both.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_skipped_run_across_batch_edge() {
    assert_eq!(CloudArchiveHarness::TEST_BATCH_SIZE, 4);
    // Straddles the edge of batch [48, 51], so one batch loses its tail and the next its
    // head, and the reader has to walk over both.
    let dropped_heights: Vec<BlockHeight> = vec![50, 51, 52];
    let mut h = CloudArchiveHarness::builder()
        .validators(12)
        .drop_blocks_at(&dropped_heights)
        .dont_take_over_rpc()
        .disable_gc()
        .build();
    let first_dropped = dropped_heights[0];
    let last_dropped = *dropped_heights.last().unwrap();
    // One epoch short of the dropped run, so the reader takes over below it.
    h.run_until_epoch(first_dropped / h.epoch_length - 1);
    let reader = h.start_recent_reader();
    // Two epochs past the run, so both readers are clear of it when the chain stops.
    h.run_until_epoch(last_dropped / h.epoch_length + 2);

    let head = h.recent_reader_height();
    let reader_store = h.recent_reader_store().chain_store();
    assert!(last_dropped <= head, "the reader stopped at {head}, below the dropped run");
    for height in &dropped_heights {
        assert!(
            reader_store.get_block_hash_by_height(*height).is_err(),
            "the reader holds a block at the dropped height {height}"
        );
    }
    // The batch that lost its tail and the one that lost its head both landed whole.
    assert!(
        reader_store.get_block_hash_by_height(first_dropped - 1).is_ok(),
        "the reader is missing the block below the dropped run"
    );
    assert!(
        reader_store.get_block_hash_by_height(last_dropped + 1).is_ok(),
        "the reader is missing the block above the dropped run"
    );

    // A range spanning the dropped run, so the bootstrap walks both clipped batches.
    let start = first_dropped - h.epoch_length / 2;
    let target = last_dropped + h.epoch_length / 2;
    h.assert_reader_writer_parity(Reader::Recent, start, target);
    h.bootstrap_historical_reader(start, target);
    h.assert_reader_writer_parity(Reader::Historical, start, target);
    h.kill_historical_reader();

    reader.stop();
    h.shutdown();
}

/// A height the archive reports empty is cleared from the reader's index, so a row a
/// fork left in the handed-over store cannot answer a query for that height.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_reader_clears_forked_height() {
    let forked_height: BlockHeight = 20;
    let mut h = CloudArchiveHarness::builder()
        .validators(4)
        .drop_blocks_at(&[forked_height])
        .dont_take_over_rpc()
        .disable_gc()
        .build();
    // Just past the dropped height, so it lands above the handed-over final head, the
    // range where a node's index names its own branch.
    h.run_until(forked_height + 1);
    let reader = h.start_recent_reader();

    // Stands for what a fork leaves behind: the node handed its store over holding a
    // block at a height the finalized chain then skipped. The reader loop has not run
    // yet, so this lands before the first batch.
    let store = h.recent_reader_store();
    let final_head = store.chain_store().final_head().expect("the store must carry a final head");
    let header_head =
        store.chain_store().header_head().expect("the store must carry a header head");
    assert!(
        final_head.height < forked_height && forked_height <= header_head.height,
        "h={forked_height} must sit above the final head {} and at or below the header head {}",
        final_head.height,
        header_head.height
    );
    let mut update = store.store_update();
    update.chain_store_update().set_block_height(&final_head.last_block_hash, forked_height);
    update.commit();

    // Two epochs past the dropped height, so the reader is clear of it when the chain stops.
    h.run_until_epoch(forked_height / h.epoch_length + 2);

    let head = h.recent_reader_height();
    assert!(forked_height <= head, "the reader stopped at {head}, below the forked height");
    let batch =
        exec(get_cloud_storage(&h.env, &h.writer_id).get_block_batch_for_height(forked_height))
            .unwrap();
    assert!(
        batch.get_block_at_height(forked_height).is_none(),
        "the archive must report h={forked_height} empty"
    );
    assert!(
        store.chain_store().get_block_hash_by_height(forked_height).is_err(),
        "the reader kept a block at the forked height {forked_height}"
    );

    reader.stop();
    h.shutdown();
}

/// The recent reader builds its aggregator rows on the row the RPC node hands over, across an
/// epoch start, so `validators` matches the writer before, at and after that epoch start.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_validators_match_writer() {
    let mut h = CloudArchiveHarness::builder().dont_take_over_rpc().disable_gc().build();
    h.run_until_epoch(2);
    let takeover_height = h.rpc_store().chain_store().final_head().unwrap().height;
    let reader = h.start_recent_reader();
    // Stop two epochs past the takeover, in the middle of an epoch, so the reader's rows run
    // across an epoch start and its head is not one.
    let middle_of_epoch_4 = 4 * h.epoch_length + h.epoch_length / 2;
    h.run_until(middle_of_epoch_4);

    let reader_head = h.recent_reader_height();
    let epoch_start = h.writer_epoch_start_height(reader_head);
    // The last block of the takeover epoch, whose row the reader builds on the handed-over
    // row.
    let takeover_epoch_last = h.writer_epoch_start_height(takeover_height + h.epoch_length) - 1;
    assert_eq!(
        h.writer_epoch_start_height(takeover_epoch_last),
        h.writer_epoch_start_height(takeover_height),
        "the block is past the takeover epoch"
    );
    assert!(takeover_height < takeover_epoch_last, "the takeover is at its epoch's last block");
    // The reader took over in an earlier epoch, so its rows run across an epoch start.
    assert!(takeover_epoch_last < epoch_start, "the reader head is in the takeover epoch");
    assert!(epoch_start < reader_head, "the reader head is an epoch start");
    h.assert_validator_info_matches_writer(Reader::Recent, takeover_epoch_last);
    h.assert_validator_info_matches_writer(Reader::Recent, reader_head);
    h.assert_validator_info_matches_writer(Reader::Recent, epoch_start);

    reader.stop();
    h.shutdown();
}

/// A recent reader handed a store without aggregator rows keeps pulling, has no `validators`
/// data for the rest of that epoch, and matches the writer again from the next epoch start.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_recent_reader_resumes_validators_after_missing_rows() {
    let mut h = CloudArchiveHarness::builder().dont_take_over_rpc().disable_gc().build();
    h.run_until_epoch(2);
    let takeover_height = h.rpc_store().chain_store().final_head().unwrap().height;
    // Setup: hand over a store without aggregator rows, as a store bootstrapped mid-epoch. The
    // rows above the final head go too, so none of them can answer for a reader block.
    let mut update = h.rpc_store().store_update();
    update.delete_all(DBCol::AggregatedEpochStats);
    update.commit();
    let reader = h.start_recent_reader();
    // Stop two epochs past the takeover, in the middle of an epoch, as in the test above.
    let middle_of_epoch_4 = 4 * h.epoch_length + h.epoch_length / 2;
    h.run_until(middle_of_epoch_4);

    // Check: the rest of the takeover epoch has no rows, and the reader kept pulling.
    let takeover_epoch_last = h.writer_epoch_start_height(takeover_height + h.epoch_length) - 1;
    assert!(takeover_height < takeover_epoch_last, "the takeover is at its epoch's last block");
    let result = h.reader_epoch_manager(Reader::Recent).get_validator_info(
        ValidatorInfoIdentifier::BlockHash(h.writer_block_hash(takeover_epoch_last)),
    );
    assert_matches!(result, Err(EpochError::MissingBlock(_)));
    // Check: rows start again at the next epoch start and match the writer up to the head.
    h.assert_validator_info_matches_writer(Reader::Recent, takeover_epoch_last + 1);
    h.assert_validator_info_matches_writer(Reader::Recent, h.recent_reader_height());

    reader.stop();
    h.shutdown();
}

/// A bootstrap that starts mid-epoch has no `validators` data before the first epoch start in
/// its range, and matches the writer after it.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_bootstrap_mid_epoch_validators_match_writer() {
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(6);

    // Epoch starts depend on the genesis height, so read epoch 3's start from the writer. Epoch
    // 3 has a snapshot to bootstrap from, and the writer archives well past the range.
    let epoch_3_start = h.writer_epoch_start_height(3 * h.epoch_length + h.epoch_length / 2);
    // Start half an epoch in and end one epoch later, past the next epoch start.
    let start = epoch_3_start + h.epoch_length / 2;
    let target = start + h.epoch_length;
    let next_epoch_start = h.writer_epoch_start_height(target);
    assert!(start < next_epoch_start, "the range does not cross an epoch start");
    h.bootstrap_historical_reader(start, target);
    let result = h
        .reader_epoch_manager(Reader::Historical)
        .get_validator_info(ValidatorInfoIdentifier::BlockHash(h.writer_block_hash(start)));
    assert_matches!(result, Err(EpochError::MissingBlock(_)));
    h.assert_validator_info_matches_writer(Reader::Historical, target);

    h.kill_historical_reader();
    h.shutdown();
}

/// A second bootstrap range on the same store builds its aggregator rows on the first range's
/// rows, so `validators` matches the writer in the middle of the epoch.
#[test]
// TODO(spice-test, cloud_archival): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn test_cloud_archival_bootstrap_extended_mid_epoch_validators_match_writer() {
    let mut h = CloudArchiveHarness::builder().disable_gc().build();
    h.run_until_epoch(6);

    // Setup: a first range from epoch 3's start to a quarter epoch in. Epoch starts depend on
    // the genesis height, so read it from the writer.
    let start = h.writer_epoch_start_height(3 * h.epoch_length + h.epoch_length / 2);
    let first_target = start + h.epoch_length / 4;
    h.bootstrap_historical_reader(start, first_target);
    h.assert_validator_info_matches_writer(Reader::Historical, first_target);
    let covered_to = h
        .historical_reader_store()
        .cloud_archival_store()
        .reader_head()
        .expect("the bootstrap holds a reader head")
        .height;

    // Apply: a second range on the same store, from mid-epoch to another quarter epoch on.
    let second_start = covered_to + 1;
    let second_target = second_start + h.epoch_length / 4;
    assert_eq!(
        h.writer_epoch_start_height(second_target),
        start,
        "the second range leaves the first range's epoch"
    );
    h.extend_historical_reader(second_start, second_target);

    // Check: the rows of the second range build on the first range's rows.
    h.assert_validator_info_matches_writer(Reader::Historical, second_target);

    h.kill_historical_reader();
    h.shutdown();
}
