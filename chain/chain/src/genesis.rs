use crate::types::RuntimeAdapter;
use crate::{Chain, ChainGenesis, ChainStore, ChainStoreAccess, ChainStoreUpdate};
use itertools::Itertools;
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_primitives::bandwidth_scheduler::BandwidthRequests;
use near_primitives::block::{Block, Tip};
use near_primitives::chains::{MAINNET, TESTNET};
use near_primitives::congestion_info::CongestionInfo;
use near_primitives::epoch_block_info::BlockInfo;
use near_primitives::genesis::{
    genesis_block, genesis_chunks, pinet_genesis_block, pinet_genesis_chunks, prod_genesis_block,
    prod_genesis_chunks,
};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::ShardChunk;
use near_primitives::types::chunk_extra::{ChunkExtra, ChunkExtraV2};
use near_primitives::types::{Balance, EpochId, Gas, ShardId, StateRoot};
use near_primitives::version::{
    PINET_GENESIS_PROTOCOL_VERSION, PROD_GENESIS_PROTOCOL_VERSION, ProtocolFeature,
};
use near_runtime::bootstrap_congestion_info;
use near_store::adapter::StoreUpdateAdapter;
use near_store::{ShardTries, ShardUId, Store, get_genesis_state_roots};
use std::sync::Arc;

impl Chain {
    /// Builds genesis block and chunks from the current configuration obtained through the arguments.
    pub fn make_genesis_block(
        epoch_manager: &dyn EpochManagerAdapter,
        runtime_adapter: &dyn RuntimeAdapter,
        chain_genesis: &ChainGenesis,
        state_roots: Vec<CryptoHash>,
    ) -> Result<(Block, Vec<ShardChunk>), Error> {
        if chain_genesis.protocol_version == PROD_GENESIS_PROTOCOL_VERSION {
            Self::make_prod_genesis_block(epoch_manager, chain_genesis, state_roots)
        } else if chain_genesis.protocol_version == PINET_GENESIS_PROTOCOL_VERSION {
            Self::make_pinet_genesis_block(
                epoch_manager,
                runtime_adapter,
                chain_genesis,
                state_roots,
            )
        } else {
            Self::make_latest_genesis_block(
                epoch_manager,
                runtime_adapter,
                chain_genesis,
                state_roots,
            )
        }
    }

    fn make_latest_genesis_block(
        epoch_manager: &dyn EpochManagerAdapter,
        runtime_adapter: &dyn RuntimeAdapter,
        chain_genesis: &ChainGenesis,
        state_roots: Vec<CryptoHash>,
    ) -> Result<(Block, Vec<ShardChunk>), Error> {
        let congestion_infos =
            get_genesis_congestion_infos(epoch_manager, runtime_adapter, &state_roots)?;
        let genesis_chunks = genesis_chunks(
            state_roots,
            congestion_infos,
            &epoch_manager.shard_ids(&EpochId::default())?,
            chain_genesis.gas_limit,
            chain_genesis.height,
            chain_genesis.protocol_version,
        );

        let validator_stakes =
            epoch_manager.get_epoch_block_producers_ordered(&EpochId::default())?;
        let genesis_block = genesis_block(
            chain_genesis.protocol_version,
            genesis_chunks.iter().map(|chunk| chunk.cloned_header()).collect(),
            chain_genesis.time,
            chain_genesis.height,
            chain_genesis.min_gas_price,
            chain_genesis.total_supply,
            &validator_stakes,
        );

        Ok((genesis_block, genesis_chunks))
    }

    fn make_prod_genesis_block(
        epoch_manager: &dyn EpochManagerAdapter,
        chain_genesis: &ChainGenesis,
        state_roots: Vec<CryptoHash>,
    ) -> Result<(Block, Vec<ShardChunk>), Error> {
        let genesis_chunks = prod_genesis_chunks(
            state_roots,
            &epoch_manager.shard_ids(&EpochId::default())?,
            chain_genesis.gas_limit,
            chain_genesis.height,
        );

        let validator_stakes =
            epoch_manager.get_epoch_block_producers_ordered(&EpochId::default())?;
        let genesis_block = prod_genesis_block(
            genesis_chunks.iter().map(|chunk| chunk.cloned_header()).collect(),
            chain_genesis.time,
            chain_genesis.height,
            chain_genesis.min_gas_price,
            chain_genesis.total_supply,
            &validator_stakes,
        );

        // verify that the genesis block hash matches either mainnet or testnet
        let hash = genesis_block.hash().to_string();
        if &chain_genesis.chain_id == MAINNET {
            assert_eq!(hash, "EPnLgE7iEq9s7yTkos96M3cWymH5avBAPm3qx3NXqR8H");
        }

        if &chain_genesis.chain_id == TESTNET {
            assert_eq!(hash, "FWJ9kR6KFWoyMoNjpLXXGHeuiy7tEY6GmoFeCA5yuc6b");
        }

        Ok((genesis_block, genesis_chunks))
    }

    fn make_pinet_genesis_block(
        epoch_manager: &dyn EpochManagerAdapter,
        runtime_adapter: &dyn RuntimeAdapter,
        chain_genesis: &ChainGenesis,
        state_roots: Vec<CryptoHash>,
    ) -> Result<(Block, Vec<ShardChunk>), Error> {
        let congestion_infos =
            get_genesis_congestion_infos(epoch_manager, runtime_adapter, &state_roots)?;
        let genesis_chunks = pinet_genesis_chunks(
            state_roots,
            congestion_infos,
            &epoch_manager.shard_ids(&EpochId::default())?,
            chain_genesis.gas_limit,
            chain_genesis.height,
        );

        let validator_stakes =
            epoch_manager.get_epoch_block_producers_ordered(&EpochId::default())?;
        let genesis_block = pinet_genesis_block(
            genesis_chunks.iter().map(|chunk| chunk.cloned_header()).collect(),
            chain_genesis.time,
            chain_genesis.height,
            chain_genesis.min_gas_price,
            chain_genesis.total_supply,
            &validator_stakes,
        );

        Ok((genesis_block, genesis_chunks))
    }

    pub(crate) fn save_genesis_block_and_chunks(
        epoch_manager: &dyn EpochManagerAdapter,
        runtime_adapter: &dyn RuntimeAdapter,
        chain_store: &mut ChainStore,
        genesis: &Block,
        genesis_chunks: &[ShardChunk],
    ) -> Result<(), Error> {
        let state_roots = genesis_chunks.iter().map(|chunk| chunk.prev_state_root()).collect_vec();
        let mut store_update = chain_store.store_update();
        for chunk in genesis_chunks {
            store_update.save_chunk(chunk.clone());
        }
        let genesis_protocol_version =
            epoch_manager.get_epoch_protocol_version(genesis.header().epoch_id())?;
        let block_info = BlockInfo::from_header(
            genesis.header(),
            // genesis height is considered final
            genesis.header().height(),
            genesis_protocol_version,
        );
        store_update.merge(
            epoch_manager
                .record_block_info(block_info, *genesis.header().random_value())?
                .store_update
                .into(),
        );
        store_update.save_block_header(genesis.header().clone())?;
        store_update.save_block(genesis.clone().into());
        Self::save_genesis_chunk_extras(&genesis, &state_roots, epoch_manager, &mut store_update)?;

        let block_head = Tip::from_header(genesis.header());
        let header_head = block_head.clone();
        store_update.save_head(&block_head)?;
        store_update.save_final_head(&header_head);
        if ProtocolFeature::Spice.enabled(genesis_protocol_version) {
            let mut spice_update = store_update.store().store_update();
            let mut adapter = spice_update.chain_store_update();
            adapter.set_spice_execution_head(&block_head)?;
            adapter.set_spice_final_execution_head(&block_head);
            store_update.merge(spice_update);
        }

        // Set the root block of flat state to be the genesis block. Later, when we
        // init FlatStorages, we will read the from this column in storage, so it
        // must be set here.
        let flat_storage_manager = runtime_adapter.get_flat_storage_manager();
        let genesis_epoch_id = genesis.header().epoch_id();
        let mut tmp_store_update = store_update.store().store_update();
        for shard_uid in epoch_manager.get_shard_layout(genesis_epoch_id)?.shard_uids() {
            flat_storage_manager.set_flat_storage_for_genesis(
                &mut tmp_store_update.flat_store_update(),
                shard_uid,
                genesis.hash(),
                genesis.header().height(),
            );
        }
        store_update.merge(tmp_store_update);
        store_update.commit();
        tracing::info!(target: "chain", height = %block_head.height, ?block_head.last_block_hash, ?state_roots, "genesis has been saved");
        Ok(())
    }

    fn create_genesis_chunk_extra(
        state_root: &StateRoot,
        gas_limit: Gas,
        congestion_info: Option<CongestionInfo>,
    ) -> ChunkExtra {
        ChunkExtra::new(
            state_root,
            CryptoHash::default(),
            vec![],
            Gas::ZERO,
            gas_limit,
            Balance::ZERO,
            congestion_info,
            BandwidthRequests::empty(),
            None,
        )
    }

    fn create_prod_genesis_chunk_extra(state_root: &StateRoot, gas_limit: Gas) -> ChunkExtra {
        ChunkExtra::V2(ChunkExtraV2 {
            state_root: *state_root,
            outcome_root: CryptoHash::default(),
            validator_proposals: vec![],
            gas_used: Gas::ZERO,
            gas_limit,
            balance_burnt: Balance::ZERO,
        })
    }

    pub fn genesis_chunk_extra(
        genesis: Arc<Block>,
        chain_store: &ChainStore,
        shard_layout: &ShardLayout,
        shard_id: ShardId,
    ) -> Result<ChunkExtra, Error> {
        let shard_index = shard_layout.get_shard_index(shard_id)?;
        let gas_limit = genesis
            .chunks()
            .get(shard_index)
            .ok_or_else(|| {
                Error::Other(format!(
                    "genesis chunk does not exist for shard {shard_id} shard index {shard_index}"
                ))
            })?
            .gas_limit();
        Self::build_genesis_chunk_extra(&chain_store.store(), shard_layout, shard_id, gas_limit)
    }

    pub fn build_genesis_chunk_extra(
        store: &Store,
        shard_layout: &ShardLayout,
        shard_id: ShardId,
        gas_limit: Gas,
    ) -> Result<ChunkExtra, Error> {
        let shard_index = shard_layout.get_shard_index(shard_id)?;
        let state_root = *get_genesis_state_roots(store)
            .ok_or_else(|| Error::Other("genesis state roots do not exist in the db".to_owned()))?
            .get(shard_index)
            .ok_or_else(|| {
                Error::Other(format!("genesis state root does not exist for shard id {shard_id} shard index {shard_index}"))
            })?;
        let congestion_info = *near_store::get_genesis_congestion_infos(store)
            .ok_or_else(|| Error::Other("genesis congestion infos do not exist in the db".to_owned()))?
            .get(shard_index)
            .ok_or_else(|| {
                Error::Other(format!("genesis congestion infos do not exist for shard id {shard_id} shard index {shard_index}"))
            })?;
        Ok(Self::create_genesis_chunk_extra(&state_root, gas_limit, Some(congestion_info)))
    }

    /// Saves the `[ChunkExtra]`s for all shards in the genesis block.
    pub fn save_genesis_chunk_extras(
        genesis: &Block,
        state_roots: &Vec<CryptoHash>,
        epoch_manager: &dyn EpochManagerAdapter,
        store_update: &mut ChainStoreUpdate,
    ) -> Result<(), Error> {
        let genesis_protocol_version = genesis.header().latest_protocol_version();
        for (chunk_header, state_root) in genesis.chunks().iter().zip(state_roots.iter()) {
            let chunk_extra = if genesis_protocol_version == PROD_GENESIS_PROTOCOL_VERSION {
                Self::create_prod_genesis_chunk_extra(state_root, chunk_header.gas_limit())
            } else {
                let congestion_info = genesis
                    .block_congestion_info()
                    .get(&chunk_header.shard_id())
                    .map(|info| info.congestion_info);

                Self::create_genesis_chunk_extra(
                    state_root,
                    chunk_header.gas_limit(),
                    congestion_info,
                )
            };

            store_update.save_chunk_extra(
                genesis.hash(),
                &shard_id_to_uid(epoch_manager, chunk_header.shard_id(), &EpochId::default())?,
                chunk_extra.into(),
            );
        }
        Ok(())
    }
}

/// This method returns the congestion info for the genesis chunks, one per
/// shard, in the order of the `state_roots`.
///
/// It reads them from the database if they are there. Otherwise it calculates
/// them from the genesis state, using the congestion info bootstrapping logic,
/// and saves them to the database. It returns an error when they are not in the
/// database and the genesis state is not available.
///
/// This method is just a wrapper around the
/// [`get_genesis_congestion_infos_impl`]. It logs an error if one happens.
pub fn get_genesis_congestion_infos(
    epoch_manager: &dyn EpochManagerAdapter,
    runtime: &dyn RuntimeAdapter,
    state_roots: &Vec<CryptoHash>,
) -> Result<Vec<CongestionInfo>, Error> {
    get_genesis_congestion_infos_impl(epoch_manager, runtime, state_roots).map_err(|err| {
        tracing::error!(target: "chain", ?err, "failed to get the genesis congestion infos");
        err
    })
}

fn get_genesis_congestion_infos_impl(
    epoch_manager: &dyn EpochManagerAdapter,
    runtime: &dyn RuntimeAdapter,
    state_roots: &Vec<CryptoHash>,
) -> Result<Vec<CongestionInfo>, Error> {
    let genesis_prev_hash = CryptoHash::default();
    let genesis_epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_prev_hash)?;
    let genesis_shard_layout = epoch_manager.get_shard_layout(&genesis_epoch_id)?;

    // Check we had already computed the congestion infos from the genesis state roots.
    if let Some(saved_infos) = near_store::get_genesis_congestion_infos(runtime.store()) {
        tracing::trace!(target: "chain", "reading genesis congestion infos from database");
        return Ok(saved_infos);
    }

    let mut new_infos = vec![];
    for (shard_index, &state_root) in state_roots.iter().enumerate() {
        let shard_id = genesis_shard_layout.get_shard_id(shard_index)?;
        let congestion_info =
            get_genesis_congestion_info(runtime, &genesis_prev_hash, shard_id, state_root)
                .map_err(|err| missing_genesis_congestion_info_error(shard_id, err))?;
        new_infos.push(congestion_info);
    }

    // Store it in DB so that we can read it later, instead of recomputing from genesis state roots.
    // Note that this is necessary because genesis state roots will be garbage-collected and will not
    // be available, for example, when the node restarts later.
    tracing::trace!(target: "chain", "saving genesis congestion infos to database");
    let mut store_update = runtime.store().store_update();
    near_store::set_genesis_congestion_infos(&mut store_update, &new_infos);
    store_update.commit();

    Ok(new_infos)
}

fn missing_genesis_congestion_info_error(shard_id: ShardId, err: Error) -> Error {
    Error::Other(format!(
        "cannot build the genesis block: the congestion info of the genesis chunk of shard \
         {shard_id} is not in the database and cannot be computed because the genesis state is \
         unavailable ({err}). This happens when the genesis file has only the state roots, \
         without `congestion_infos`, and the database was deleted. Restore the database that \
         came with the genesis file, or use a genesis file that has `congestion_infos`."
    ))
}

/// Computes the congestion infos of the genesis chunks from the genesis state.
/// It does not read or write the ones saved in the database.
///
/// The `state_roots` must be in the order of the shards in the `shard_layout`.
/// The result is in the same order.
pub fn compute_genesis_congestion_infos(
    tries: &ShardTries,
    shard_layout: &ShardLayout,
    state_roots: &[StateRoot],
) -> Result<Vec<CongestionInfo>, Error> {
    let mut congestion_infos = vec![];
    for (shard_index, &state_root) in state_roots.iter().enumerate() {
        let shard_id = shard_layout.get_shard_id(shard_index)?;
        let shard_uid = ShardUId::from_shard_id_and_layout(shard_id, shard_layout);
        let trie = tries.get_view_trie_for_shard(shard_uid, state_root);
        let congestion_info = bootstrap_congestion_info(&trie, shard_id)?;
        congestion_infos.push(congestion_info);
    }
    Ok(congestion_infos)
}

fn get_genesis_congestion_info(
    runtime: &dyn RuntimeAdapter,
    prev_hash: &CryptoHash,
    shard_id: ShardId,
    state_root: StateRoot,
) -> Result<CongestionInfo, Error> {
    // Get the view trie because it's possible that the chain is ahead of
    // genesis and doesn't have this block in flat state and memtrie.
    let trie = runtime.get_view_trie_for_shard(shard_id, prev_hash, state_root)?;
    let congestion_info = bootstrap_congestion_info(&trie, shard_id)?;
    tracing::trace!(target: "chain", %shard_id, ?state_root, ?congestion_info, "computed genesis congestion info");
    Ok(congestion_info)
}

#[cfg(test)]
mod test {
    use crate::runtime::NightshadeRuntime;
    use crate::{Chain, ChainGenesis};
    use near_async::time::FakeClock;
    use near_chain_configs::test_genesis::{TestEpochConfigBuilder, TestGenesisBuilder};
    use near_epoch_manager::EpochManager;
    use near_primitives::block::BlockHeader;
    use near_primitives::congestion_info::CongestionInfo;
    use near_primitives::hash::CryptoHash;
    use near_primitives::sharding::{ShardChunkHeader, ShardChunkHeaderInner};
    use near_primitives::types::{Balance, BlockHeight};
    use near_primitives::version::{PINET_GENESIS_PROTOCOL_VERSION, PROD_GENESIS_PROTOCOL_VERSION};
    use near_store::set_genesis_congestion_infos;
    use near_store::test_utils::create_test_store;
    use num_rational::Rational32;
    use std::path::Path;
    use std::str::FromStr;

    #[test]
    fn test_prod_genesis_protocol_version_block_consistency() {
        // Create a genesis that closely resembles the mainnet genesis.
        // It should have the protocol version set as PROD_GENESIS_PROTOCOL_VERSION (29)
        // It's great to have parameters like epoch_length, gas_prices, etc. to be the same as mainnet genesis.
        let genesis = TestGenesisBuilder::new()
            .protocol_version(PROD_GENESIS_PROTOCOL_VERSION)
            .genesis_height(9820210)
            .genesis_time_from_clock(&FakeClock::default().clock())
            .epoch_length(43200)
            .gas_prices(Balance::from_yoctonear(1_000_000_000), Balance::from_millinear(10))
            .gas_limit_one_petagas()
            .transaction_validity_period(86400)
            .max_inflation_rate(Rational32::new(0, 1))
            .protocol_reward_rate(Rational32::new(0, 1))
            .add_user_account_simple("alice".parse().unwrap(), Balance::from_yoctonear(1_000_000))
            .build();

        let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
            .build_store_for_genesis_protocol_version();

        let store = create_test_store();
        let epoch_manager = EpochManager::new_arc_handle_from_epoch_config_store(
            store.clone(),
            &genesis.config,
            epoch_config_store,
        );
        let runtime =
            NightshadeRuntime::test(Path::new("."), store, &genesis.config, epoch_manager.clone());

        // Create the genesis block. Use a random state root.
        let (genesis_block, _) = Chain::make_genesis_block(
            epoch_manager.as_ref(),
            runtime.as_ref(),
            &ChainGenesis::new(&genesis.config),
            vec![CryptoHash::from_str("8EhZRfDTYujfZoUZtZ3eSMB9gJyFo5zjscR12dEcaxGU").unwrap()],
        )
        .unwrap();

        // In case this test fails, please make sure the changes do not change the structure of the genesis block.
        let hash = genesis_block.hash().to_string();
        assert_eq!(hash, "3j2i6euhGGm8UG7avGhDnxiDftD2HW42kyTa14jbuKtQ");
    }

    /// pinet's genesis block was created on protocol 82. Nodes rebuild it and compare to the existing
    /// genesis block at startup, so its format must not change.
    #[test]
    fn test_pinet_genesis_protocol_version_block_consistency() {
        // The hashes that protocol 82 computes for these genesis heights.
        // The header's chunk mask depends on whether the height is 0.
        for (height, expected_hash) in [
            (0, "J2WJaC9Sr76Zn5Sdice4AYgbE7SHEroTR874jWPN4VE1"),
            (1000, "9JxV6M3uxyVpdoTgtLGh12bBVAG59eLm4aZHCJQqZiEK"),
        ] {
            check_pinet_genesis_hash(height, expected_hash);
        }
    }

    fn check_pinet_genesis_hash(genesis_height: BlockHeight, expected_hash: &str) {
        let genesis = TestGenesisBuilder::new()
            .protocol_version(PINET_GENESIS_PROTOCOL_VERSION)
            .genesis_height(genesis_height)
            .genesis_time_from_clock(&FakeClock::default().clock())
            .gas_prices(Balance::from_yoctonear(100_000_000), Balance::from_millinear(10))
            .gas_limit_one_petagas()
            .add_user_account_simple("alice".parse().unwrap(), Balance::from_yoctonear(1_000_000))
            .build();

        let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
            .build_store_for_genesis_protocol_version();

        let store = create_test_store();
        let epoch_manager = EpochManager::new_arc_handle_from_epoch_config_store(
            store.clone(),
            &genesis.config,
            epoch_config_store,
        );
        let runtime = NightshadeRuntime::test(
            Path::new("."),
            store.clone(),
            &genesis.config,
            epoch_manager.clone(),
        );

        // The state root is random, so the congestion info can't be computed
        // from the state. Store it in the database, where the chain looks first.
        let mut store_update = store.store_update();
        set_genesis_congestion_infos(&mut store_update, &[CongestionInfo::default()]);
        store_update.commit();

        let (genesis_block, genesis_chunks) = Chain::make_genesis_block(
            epoch_manager.as_ref(),
            runtime.as_ref(),
            &ChainGenesis::new(&genesis.config),
            vec![CryptoHash::from_str("8EhZRfDTYujfZoUZtZ3eSMB9gJyFo5zjscR12dEcaxGU").unwrap()],
        )
        .unwrap();

        assert!(matches!(genesis_block.header(), BlockHeader::BlockHeaderV5(_)));
        let ShardChunkHeader::V3(chunk_header) = genesis_chunks[0].cloned_header() else {
            panic!("expected ShardChunkHeader::V3");
        };
        assert!(matches!(chunk_header.inner, ShardChunkHeaderInner::V4(_)));
        assert_eq!(
            genesis_block.hash().to_string(),
            expected_hash,
            "genesis height {genesis_height}"
        );
    }
}
