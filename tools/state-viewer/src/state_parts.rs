use crate::epoch_info::iterate_and_filter;
use borsh::BorshSerialize;
use near_chain::state_snapshot_actor::snapshot_hash_for_sync_hash;
use near_chain::{Chain, ChainGenesis, ChainStoreAccess, DoomslugThresholdMode};
use near_chain_configs::{DEFAULT_STATE_PARTS_COMPRESSION_LEVEL, ExternalStorageLocation};
use near_client::sync::external::{
    StateFileType, StateSyncConnection, download_and_apply_state_parts_sequentially,
    external_storage_location, list_state_parts,
};
use near_epoch_manager::EpochManager;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_external_storage::S3AccessConfig;
use near_primitives::epoch_info::EpochInfo;
use near_primitives::state::PartialState;
use near_primitives::state_part::{StatePart, StatePartContents, StatePartId, StatePartIndex};
use near_primitives::state_record::StateRecord;
use near_primitives::types::{EpochId, StateRoot};
use near_primitives_core::hash::CryptoHash;
use near_primitives_core::types::{BlockHeight, EpochHeight, ShardId};
use near_store::{PartialStorage, Store, Trie};
use near_time::Clock;
use nearcore::{NearConfig, NightshadeRuntime, NightshadeRuntimeExt};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, Instant};

#[derive(clap::ValueEnum, Clone, Debug, Default)]
pub(crate) enum LoadAction {
    #[default]
    Apply,
    Print,
    Validate,
}

/// Format of the state parts to dump.
#[derive(clap::ValueEnum, Clone, Copy, Debug, Default)]
pub(crate) enum StatePartFormat {
    /// The format the protocol version of the epoch asks for, as a node creates it.
    #[default]
    Protocol,
    /// All trie nodes of the part (`StatePart::V1`).
    TrieNodes,
    /// Key-value pairs and boundary trie nodes (`StatePart::V2`).
    KeyValues,
}

#[derive(clap::Subcommand, Debug, Clone)]
pub(crate) enum StatePartsSubCommand {
    /// Load all or a single state part of a shard and perform an action over those parts.
    Load {
        /// Apply, validate or print.
        #[clap(value_enum, long)]
        action: LoadAction,
        /// If provided, this value will be used instead of looking it up in the headers.
        /// Use if those headers or blocks are not available.
        #[clap(long)]
        state_root: Option<StateRoot>,
        /// If provided, this value will be used instead of looking it up in the headers.
        /// Use if those headers or blocks are not available.
        #[clap(long)]
        sync_hash: Option<CryptoHash>,
        /// Choose a single part id.
        /// If None - affects all state parts.
        #[clap(long)]
        part_id: Option<StatePartIndex>,
        /// Select an epoch to work on.
        #[clap(subcommand)]
        epoch_selection: EpochSelection,
    },
    /// Dump all or a single state part of a shard.
    Dump {
        /// Dump part ids starting from this part.
        #[clap(long)]
        part_from: Option<StatePartIndex>,
        /// Dump part ids up to this part (exclusive).
        #[clap(long)]
        part_to: Option<StatePartIndex>,
        /// Dump state sync header.
        #[clap(long, short, action)]
        dump_header: bool,
        /// Location of a file with write permissions to the bucket.
        #[clap(long)]
        credentials_file: Option<PathBuf>,
        /// Format of the dumped parts.
        #[clap(value_enum, long, default_value_t)]
        format: StatePartFormat,
        /// Select an epoch to work on.
        #[clap(subcommand)]
        epoch_selection: EpochSelection,
    },
    /// Read State Header from the DB
    ReadStateHeader {
        /// Select an epoch to work on.
        #[clap(subcommand)]
        epoch_selection: EpochSelection,
    },
    /// Finalize state sync.
    Finalize {
        /// If provided, this value will be used instead of looking it up in the headers.
        /// Use if those headers or blocks are not available.
        #[clap(long)]
        sync_hash: CryptoHash,
    },
}

impl StatePartsSubCommand {
    pub(crate) fn run(
        self,
        shard_id: ShardId,
        root_dir: Option<PathBuf>,
        s3_bucket: Option<String>,
        s3_region: Option<String>,
        gcs_bucket: Option<String>,
        home_dir: &Path,
        near_config: NearConfig,
        store: Store,
    ) {
        let epoch_manager = EpochManager::new_arc_handle(
            store.clone(),
            &near_config.genesis.config,
            Some(home_dir),
        );
        let shard_tracker = ShardTracker::new(
            near_config.client_config.tracked_shards_config.clone(),
            epoch_manager.clone(),
            near_config.validator_signer.clone(),
        );
        let runtime = NightshadeRuntime::from_config(
            home_dir,
            store.clone(),
            &near_config,
            epoch_manager.clone(),
        )
        .expect("could not create the transaction runtime");
        let chain_genesis = ChainGenesis::new(&near_config.genesis.config);
        let mut chain = Chain::new_for_view_client(
            Clock::real(),
            epoch_manager,
            shard_tracker,
            runtime,
            &chain_genesis,
            DoomslugThresholdMode::TwoThirds,
            false,
            near_config.validator_signer.clone(),
        )
        .unwrap();
        let chain_id = &near_config.genesis.config.chain_id;
        let tokio_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime");
        tokio_runtime.block_on(async move {
            match self {
                StatePartsSubCommand::Load {
                    action,
                    state_root,
                    sync_hash,
                    part_id,
                    epoch_selection,
                } => {
                    let external = create_state_sync_connection(
                        root_dir,
                        s3_bucket,
                        s3_region,
                        gcs_bucket,
                        None,
                        Mode::ReadOnly,
                    );
                    load_state_parts(
                        action,
                        epoch_selection,
                        shard_id,
                        part_id,
                        state_root,
                        sync_hash,
                        &mut chain,
                        chain_id,
                        store,
                        &external,
                    )
                    .await
                }
                StatePartsSubCommand::Dump {
                    part_from,
                    part_to,
                    dump_header,
                    epoch_selection,
                    credentials_file,
                    format,
                } => {
                    let external = create_state_sync_connection(
                        root_dir,
                        s3_bucket,
                        s3_region,
                        gcs_bucket,
                        credentials_file,
                        Mode::ReadWrite,
                    );
                    dump_state_parts(
                        epoch_selection,
                        shard_id,
                        part_from,
                        part_to,
                        dump_header,
                        format,
                        &chain,
                        chain_id,
                        store,
                        &external,
                    )
                    .await
                }
                StatePartsSubCommand::ReadStateHeader { epoch_selection } => {
                    read_state_header(epoch_selection, shard_id, &chain, store)
                }
                StatePartsSubCommand::Finalize { sync_hash } => {
                    finalize_state_sync(sync_hash, shard_id, &mut chain)
                }
            }
            near_async::shutdown_all_actors();
        });
    }
}

enum Mode {
    ReadOnly,
    ReadWrite,
}

fn create_state_sync_connection(
    root_dir: Option<PathBuf>,
    bucket: Option<String>,
    region: Option<String>,
    gcs_bucket: Option<String>,
    credentials_file: Option<PathBuf>,
    s3_mode: Mode,
) -> StateSyncConnection {
    let location = if let Some(root_dir) = root_dir {
        ExternalStorageLocation::Filesystem { root_dir }
    } else if let (Some(bucket), Some(region)) = (bucket, region) {
        ExternalStorageLocation::S3 { bucket, region }
    } else if let Some(bucket) = gcs_bucket {
        ExternalStorageLocation::GCS { bucket }
    } else {
        panic!(
            "Please provide --root-dir, or both of --s3-bucket and --s3-region, or --gcs-bucket"
        );
    };
    let s3_access_config = S3AccessConfig {
        timeout: Duration::from_secs(5),
        is_readonly: matches!(s3_mode, Mode::ReadOnly),
    };
    StateSyncConnection::new(&location, credentials_file, s3_access_config)
}

#[derive(clap::Subcommand, Debug, Clone)]
pub(crate) enum EpochSelection {
    /// Current epoch.
    Current,
    /// Fetch the given epoch.
    EpochId { epoch_id: String },
    /// Fetch epochs at the given height.
    EpochHeight { epoch_height: EpochHeight },
    /// Fetch an epoch containing the given block hash.
    BlockHash { block_hash: String },
    /// Fetch an epoch containing the given block height.
    BlockHeight { block_height: BlockHeight },
}

impl EpochSelection {
    fn to_epoch_id(&self, store: Store, chain: &Chain) -> EpochId {
        match self {
            EpochSelection::Current => {
                chain.epoch_manager.get_epoch_id(&chain.head().unwrap().last_block_hash).unwrap()
            }
            EpochSelection::EpochId { epoch_id } => {
                EpochId(CryptoHash::from_str(epoch_id).unwrap())
            }
            EpochSelection::EpochHeight { epoch_height } => {
                // Fetch epochs at the given height.
                // There should only be one epoch at a given height. But this is a debug tool, let's check
                // if there are multiple epochs at a given height.
                let epoch_ids = iterate_and_filter(store, |epoch_info| {
                    epoch_info.epoch_height() == *epoch_height
                });
                assert_eq!(epoch_ids.len(), 1, "{:#?}", epoch_ids);
                epoch_ids[0]
            }
            EpochSelection::BlockHash { block_hash } => {
                let block_hash = CryptoHash::from_str(block_hash).unwrap();
                chain.epoch_manager.get_epoch_id(&block_hash).unwrap()
            }
            EpochSelection::BlockHeight { block_height } => {
                // Fetch an epoch containing the given block height.
                let block_hash =
                    chain.chain_store().get_block_hash_by_height(*block_height).unwrap();
                chain.epoch_manager.get_epoch_id(&block_hash).unwrap()
            }
        }
    }
}

/// Returns block hash of some block of the given `epoch_info` epoch.
fn get_any_block_hash_of_epoch(epoch_info: &EpochInfo, chain: &Chain) -> CryptoHash {
    let head = chain.chain_store().head().unwrap();
    let mut cur_block_info = chain.epoch_manager.get_block_info(&head.last_block_hash).unwrap();
    // EpochManager doesn't have an API that maps EpochId to Blocks, and this function works
    // around that limitation by iterating over the epochs.
    // This workaround is acceptable because:
    // 1) Extending EpochManager's API is a major change.
    // 2) This use case is not critical at all.
    loop {
        let cur_epoch_info = chain.epoch_manager.get_epoch_info(cur_block_info.epoch_id()).unwrap();
        let cur_epoch_height = cur_epoch_info.epoch_height();
        assert!(
            cur_epoch_height >= epoch_info.epoch_height(),
            "cur_block_info: {:#?}, epoch_info.epoch_height: {}",
            cur_block_info,
            epoch_info.epoch_height()
        );
        let epoch_first_block_info =
            chain.epoch_manager.get_block_info(cur_block_info.epoch_first_block()).unwrap();
        let prev_epoch_last_block_info =
            chain.epoch_manager.get_block_info(epoch_first_block_info.prev_hash()).unwrap();

        if cur_epoch_height == epoch_info.epoch_height() {
            return *cur_block_info.hash();
        }

        cur_block_info = prev_epoch_last_block_info;
    }
}

async fn load_state_parts(
    action: LoadAction,
    epoch_selection: EpochSelection,
    shard_id: ShardId,
    part_idx: Option<StatePartIndex>,
    maybe_state_root: Option<StateRoot>,
    maybe_sync_hash: Option<CryptoHash>,
    chain: &Chain,
    chain_id: &str,
    store: Store,
    external: &StateSyncConnection,
) {
    let epoch_id = epoch_selection.to_epoch_id(store, chain);
    let (state_root, epoch_height, epoch_id, sync_hash) =
        if let (Some(state_root), Some(sync_hash), EpochSelection::EpochHeight { epoch_height }) =
            (maybe_state_root, maybe_sync_hash, &epoch_selection)
        {
            (state_root, *epoch_height, epoch_id, sync_hash)
        } else {
            let epoch = chain.epoch_manager.get_epoch_info(&epoch_id).unwrap();

            let sync_hash = get_any_block_hash_of_epoch(&epoch, chain);
            let sync_hash = match chain.get_sync_hash(&sync_hash).unwrap() {
                Some(h) => h,
                None => {
                    tracing::warn!(target: "state-parts", ?epoch_id, "sync hash not yet known");
                    return;
                }
            };

            let state_header =
                chain.state_sync_adapter.get_state_response_header(shard_id, sync_hash).unwrap();
            let state_root = state_header.synced_state_root();

            (state_root, epoch.epoch_height(), epoch_id, sync_hash)
        };

    let num_parts =
        list_state_parts(external, chain_id, &epoch_id, epoch_height, shard_id).await.unwrap();
    let part_indices = get_part_indices(part_idx, part_idx.map(|x| x + 1), num_parts);

    match action {
        LoadAction::Apply => {
            download_and_apply_state_parts_sequentially(
                chain,
                external,
                chain_id,
                &epoch_id,
                epoch_height,
                sync_hash,
                shard_id,
                state_root,
                part_indices,
                num_parts,
            )
            .await
            .unwrap();
        }
        _ => {
            let timer = Instant::now();
            for part_idx in part_indices {
                let timer = Instant::now();
                assert!(part_idx < num_parts, "part_idx: {}, num_parts: {}", part_idx, num_parts);
                let file_type = StateFileType::StatePart { part_idx, num_parts };
                let location = external_storage_location(
                    chain_id,
                    &epoch_id,
                    epoch_height,
                    shard_id,
                    &file_type,
                );
                let bytes = external.get_file(shard_id, &location, &file_type).await.unwrap();
                let part_length = bytes.len();
                let part = StatePart::from_bytes(bytes).unwrap();

                match action {
                    LoadAction::Validate => {
                        // Accepts both formats for any epoch, as `dump --format` can write a
                        // format that the protocol version of the epoch does not use.
                        let part_id = StatePartId::new(part_idx, num_parts);
                        Trie::validate_state_part_of_any_version(&state_root, part_id, &part)
                            .unwrap();
                        tracing::info!(target: "state-parts", part_idx, part_length, elapsed_sec = timer.elapsed().as_secs_f64(), "validated a state part");
                    }
                    LoadAction::Print => {
                        let part_id = StatePartId::new(part_idx, num_parts);
                        let trie_nodes =
                            Trie::state_part_to_partial_state(&state_root, part_id, &part).unwrap();
                        print_state_part(
                            &state_root,
                            StatePartId::new(part_idx, num_parts),
                            trie_nodes,
                        )
                    }
                    LoadAction::Apply => unreachable!(),
                }
            }
            tracing::info!(target: "state-parts", total_elapsed_sec = timer.elapsed().as_secs_f64(), "loaded all requested state parts");
        }
    }
}

fn print_state_part(state_root: &StateRoot, _part_id: StatePartId, trie_nodes: PartialState) {
    let trie = Trie::from_recorded_storage(PartialStorage { nodes: trie_nodes }, *state_root);
    trie.print_recursive(
        &mut std::io::stdout().lock(),
        &state_root,
        u32::MAX,
        None,
        None,
        &None,
        &None,
    );
}

async fn dump_state_parts(
    epoch_selection: EpochSelection,
    shard_id: ShardId,
    state_part_index_from: Option<StatePartIndex>,
    state_part_index_to: Option<StatePartIndex>,
    dump_header: bool,
    format: StatePartFormat,
    chain: &Chain,
    chain_id: &str,
    store: Store,
    external: &StateSyncConnection,
) {
    let epoch_id = epoch_selection.to_epoch_id(store, chain);
    let epoch = chain.epoch_manager.get_epoch_info(&epoch_id).unwrap();
    let sync_hash = get_any_block_hash_of_epoch(&epoch, chain);
    let sync_hash = match chain.get_sync_hash(&sync_hash).unwrap() {
        Some(h) => h,
        None => {
            tracing::warn!(target: "state-parts", ?epoch_id, "sync hash not yet known");
            return;
        }
    };
    let snapshot_hash = snapshot_hash_for_sync_hash(chain.chain_store(), &sync_hash).unwrap();

    let state_header =
        chain.state_sync_adapter.compute_state_response_header(shard_id, sync_hash).unwrap();
    let state_root = state_header.synced_state_root();
    let num_parts = state_header.num_state_parts();
    let state_part_indices =
        get_part_indices(state_part_index_from, state_part_index_to, num_parts);
    let epoch_height = epoch.epoch_height();

    tracing::info!(
        target: "state-parts",
        epoch_height,
        epoch_id = ?epoch_id.0,
        %shard_id,
        num_parts,
        ?sync_hash,
        ?state_part_indices,
        ?state_root,
        "dumping state as seen at the beginning of the specified epoch",
    );

    let timer = Instant::now();

    if dump_header {
        let mut state_sync_header_buf: Vec<u8> = Vec::new();
        state_header.serialize(&mut state_sync_header_buf).unwrap();

        let file_type = StateFileType::StateHeader;
        let location =
            external_storage_location(&chain_id, &epoch_id, epoch_height, shard_id, &file_type);
        external
            .put_file(file_type, &state_sync_header_buf, shard_id, &location)
            .await
            .expect("Failed to put header into external storage.");
        tracing::info!(target: "state-parts", elapsed_sec = timer.elapsed().as_secs_f64(), "header saved to external storage");
    }

    // dump parts
    for part_idx in state_part_indices {
        let timer = Instant::now();
        let part_id = StatePartId::new(part_idx, num_parts);
        let state_part = match format {
            StatePartFormat::Protocol => chain
                .runtime_adapter
                .obtain_state_part(shard_id, &snapshot_hash, &state_root, part_id)
                .unwrap(),
            StatePartFormat::TrieNodes | StatePartFormat::KeyValues => {
                let shard_uid =
                    shard_id_to_uid(chain.epoch_manager.as_ref(), shard_id, &epoch_id).unwrap();
                let tries = chain.runtime_adapter.get_tries();
                let state_trie = tries.get_trie_with_block_hash_for_shard(
                    shard_uid,
                    state_root,
                    &snapshot_hash,
                    true,
                );
                let compression_lvl = DEFAULT_STATE_PARTS_COMPRESSION_LEVEL;
                if matches!(format, StatePartFormat::KeyValues) {
                    let key_values = tries
                        .get_state_part_key_values_from_snapshot(
                            shard_uid,
                            &state_root,
                            &snapshot_hash,
                            part_id,
                            state_trie,
                        )
                        .unwrap();
                    StatePart::from_key_values(&key_values, compression_lvl)
                } else {
                    let partial_state = tries
                        .get_trie_nodes_for_part_from_snapshot(
                            shard_uid,
                            &state_root,
                            &snapshot_hash,
                            part_id,
                            state_trie,
                        )
                        .unwrap();
                    StatePart::from_partial_state(partial_state, compression_lvl)
                }
            }
        };

        let file_type = StateFileType::StatePart { part_idx, num_parts };
        let location = external_storage_location(
            &chain_id,
            &epoch_id,
            epoch.epoch_height(),
            shard_id,
            &file_type,
        );
        let bytes = state_part.to_bytes();
        external.put_file(file_type, &bytes, shard_id, &location).await.unwrap();
        // part_storage.write(&state_part, part_id, num_parts);
        let elapsed_sec = timer.elapsed().as_secs_f64();
        let first_state_record = get_first_state_record(&state_root, &state_part);
        tracing::info!(
            target: "state-parts",
            part_idx,
            part_length = bytes.len(),
            elapsed_sec,
            first_state_record = ?first_state_record.map(|sr| format!("{}", sr)),
            "wrote a state part");
    }
    tracing::info!(target: "state-parts", total_elapsed_sec = timer.elapsed().as_secs_f64(), "wrote all requested state parts");
}

/// Returns the first `StateRecord` encountered while iterating over a sub-trie in the state part.
fn get_first_state_record(state_root: &StateRoot, state_part: &StatePart) -> Option<StateRecord> {
    let trie_nodes = match state_part.to_contents().unwrap() {
        StatePartContents::TrieNodes(trie_nodes) => trie_nodes,
        // The keys of a key-value part are in order. Rebuilding its trie nodes to iterate
        // over them takes several times longer than creating the part.
        StatePartContents::KeyValues(key_values) => {
            let (_, keys, values) = key_values.into_parts().unwrap();
            return keys.into_iter().find_map(|(key, value_index)| {
                StateRecord::from_raw_key_value(&key, values[value_index].to_vec())
            });
        }
    };
    let trie = Trie::from_recorded_storage(PartialStorage { nodes: trie_nodes }, *state_root);

    for (key, value) in trie.disk_iter().flatten() {
        if let Some(sr) = StateRecord::from_raw_key_value(&key, value) {
            return Some(sr);
        }
    }
    None
}

/// Reads `StateHeader` stored in the DB.
fn read_state_header(
    epoch_selection: EpochSelection,
    shard_id: ShardId,
    chain: &Chain,
    store: Store,
) {
    let epoch_id = epoch_selection.to_epoch_id(store, chain);
    let epoch = chain.epoch_manager.get_epoch_info(&epoch_id).unwrap();

    let sync_hash = get_any_block_hash_of_epoch(&epoch, chain);
    let sync_hash = match chain.get_sync_hash(&sync_hash).unwrap() {
        Some(h) => h,
        None => {
            tracing::warn!(target: "state-parts", ?epoch_id, "sync hash not yet known");
            return;
        }
    };

    let state_header = chain.chain_store().get_state_header(shard_id, sync_hash);
    tracing::info!(target: "state-parts", ?epoch_id, ?sync_hash, ?state_header);
}

fn finalize_state_sync(sync_hash: CryptoHash, shard_id: ShardId, chain: &mut Chain) {
    chain.set_state_finalize(shard_id, sync_hash).unwrap()
}

fn get_part_indices(
    state_part_index_from: Option<StatePartIndex>,
    state_part_index_to: Option<StatePartIndex>,
    num_parts: u64,
) -> Range<StatePartIndex> {
    state_part_index_from.unwrap_or(0)..state_part_index_to.unwrap_or(num_parts)
}
