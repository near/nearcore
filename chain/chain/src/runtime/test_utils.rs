use super::{NightshadeRuntime, RuntimeOptions};
use bytesize::ByteSize;
use near_chain_configs::{
    DEFAULT_GC_NUM_EPOCHS_TO_KEEP, DEFAULT_STATE_PARTS_COMPRESSION_LEVEL, GenesisConfig,
    default_view_access_keys_limit,
};
use near_epoch_manager::EpochManagerHandle;
use near_parameters::RuntimeConfigStore;
use near_primitives::gas::Gas;
use near_store::{ContractCodeCache, StateSnapshotConfig, Store, TrieConfig};
use near_vm_runner::{
    ContractRuntimeCache, FilesystemContractRuntimeCache, noop_background_spawner,
};
use std::path::Path;
use std::sync::Arc;

impl NightshadeRuntime {
    pub fn test_with_runtime_config_store(
        home_dir: &Path,
        store: Store,
        compiled_contract_cache: Box<dyn ContractRuntimeCache>,
        genesis_config: &GenesisConfig,
        epoch_manager: Arc<EpochManagerHandle>,
        runtime_config_store: RuntimeConfigStore,
    ) -> Arc<Self> {
        Self::new(
            store,
            compiled_contract_cache,
            genesis_config,
            epoch_manager,
            None,
            default_view_access_keys_limit(),
            None,
            Some(runtime_config_store),
            DEFAULT_GC_NUM_EPOCHS_TO_KEEP,
            Default::default(),
            StateSnapshotConfig::enabled(home_dir.join("data")),
            DEFAULT_STATE_PARTS_COMPRESSION_LEVEL,
            RuntimeOptions::default(),
        )
    }

    pub fn test_with_trie_config(
        home_dir: &Path,
        store: Store,
        compiled_contract_cache: Box<dyn ContractRuntimeCache>,
        genesis_config: &GenesisConfig,
        epoch_manager: Arc<EpochManagerHandle>,
        runtime_config_store: Option<RuntimeConfigStore>,
        trie_config: TrieConfig,
        gc_num_epochs_to_keep: u64,
        is_cloud_archival_writer: bool,
        snapshot_every_n_epochs: u64,
        save_receipt_to_tx: bool,
        max_gas_burnt_view: Option<Gas>,
    ) -> Arc<Self> {
        let contract_code_cache = ContractCodeCache::open(
            &home_dir.join("contract.code"),
            ByteSize::gib(1).as_u64(),
            noop_background_spawner(),
        )
        .expect("contract code cache");
        Self::new(
            store,
            compiled_contract_cache,
            genesis_config,
            epoch_manager,
            None,
            default_view_access_keys_limit(),
            max_gas_burnt_view,
            runtime_config_store,
            gc_num_epochs_to_keep,
            trie_config,
            StateSnapshotConfig::enabled_with_cadence(
                home_dir.join("data"),
                snapshot_every_n_epochs,
            ),
            DEFAULT_STATE_PARTS_COMPRESSION_LEVEL,
            RuntimeOptions {
                is_cloud_archival_writer,
                save_receipt_to_tx,
                contract_code_cache,
                ..RuntimeOptions::default()
            },
        )
    }

    pub fn test(
        home_dir: &Path,
        store: Store,
        genesis_config: &GenesisConfig,
        epoch_manager: Arc<EpochManagerHandle>,
    ) -> Arc<Self> {
        Self::test_with_gc_num_epochs_to_keep(
            home_dir,
            store,
            genesis_config,
            epoch_manager,
            DEFAULT_GC_NUM_EPOCHS_TO_KEEP,
        )
    }

    pub fn test_with_gc_num_epochs_to_keep(
        home_dir: &Path,
        store: Store,
        genesis_config: &GenesisConfig,
        epoch_manager: Arc<EpochManagerHandle>,
        gc_num_epochs_to_keep: u64,
    ) -> Arc<Self> {
        Self::new(
            store,
            FilesystemContractRuntimeCache::with_memory_cache(
                home_dir,
                None::<&str>,
                "contract.cache",
                1,
                None,
                // Test runtime never evicts.
                FilesystemContractRuntimeCache::MAX_DISK_CACHE_BYTES,
                noop_background_spawner(),
            )
            .expect("filesystem contract cache")
            .handle(),
            genesis_config,
            epoch_manager,
            None,
            default_view_access_keys_limit(),
            None,
            Some(RuntimeConfigStore::test()),
            gc_num_epochs_to_keep,
            Default::default(),
            StateSnapshotConfig::enabled(home_dir.join("data")),
            DEFAULT_STATE_PARTS_COMPRESSION_LEVEL,
            RuntimeOptions::default(),
        )
    }
}
