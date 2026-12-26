use crate::commands::ResumeReshardingCmd;
use near_chain::resharding::flat_storage_resharder::FlatStorageResharder;
use near_chain::resharding::trie_state_resharder::{ResumeAllowed, TrieStateResharder};
use near_chain::types::RuntimeAdapter;
use near_chain_configs::ReshardingHandle;
use near_epoch_manager::EpochManager;
use near_store::adapter::StoreAdapter;
use near_store::flat::FlatStorageStatus;
use near_store::{ShardUId, StoreOpener};
use nearcore::{NearConfig, NightshadeRuntime, NightshadeRuntimeExt};
use std::path::PathBuf;

fn ensure_flat_storage_split_started(
    shard_uid: ShardUId,
    flat_status: &FlatStorageStatus,
    pending_parent: Option<ShardUId>,
) -> anyhow::Result<()> {
    if matches!(flat_status, FlatStorageStatus::Ready(_)) && pending_parent == Some(shard_uid) {
        anyhow::bail!(
            "cannot resume resharding offline for shard {shard_uid}: parent flat storage is Ready while TRIE_STATE_RESHARDING_STATUS_KEY exists (flat storage split never started). Start the node so ReshardingActor can run the flat storage split first."
        );
    }
    Ok(())
}

pub(crate) fn resume_resharding(
    cmd: &ResumeReshardingCmd,
    home_dir: &PathBuf,
    config: &NearConfig,
    opener: StoreOpener,
) -> anyhow::Result<()> {
    let node_storage = opener.open_in_mode(near_store::Mode::ReadWriteExisting).unwrap();
    let epoch_manager = EpochManager::new_arc_handle(
        node_storage.get_hot_store(),
        &config.genesis.config,
        Some(home_dir),
    );
    let runtime_adapter = NightshadeRuntime::from_config(
        home_dir,
        node_storage.get_hot_store(),
        &config,
        epoch_manager.clone(),
    )?;

    let flat_storage_resharder = FlatStorageResharder::new(
        epoch_manager,
        runtime_adapter.clone(),
        ReshardingHandle::new(),
        config.client_config.resharding_config.clone(),
    );

    let shard_uid = ShardUId::new(3, cmd.shard_id); // version is fixed at 3 in resharding V3

    let store = node_storage.get_hot_store();
    let flat_status = store.flat_store().get_flat_storage_status(shard_uid);
    let pending_parent = TrieStateResharder::load_pending_parent_shard_uid(&store);
    ensure_flat_storage_split_started(shard_uid, &flat_status, pending_parent)?;

    runtime_adapter.get_flat_storage_manager().create_flat_storage_for_shard(shard_uid)?;

    flat_storage_resharder.resume(shard_uid);

    tracing::info!(target: "resharding", "flat storage resharder completed");

    let trie_state_resharder = TrieStateResharder::new(
        runtime_adapter,
        ReshardingHandle::new(),
        config.client_config.resharding_config.clone(),
        ResumeAllowed::Yes,
    );
    trie_state_resharder.resume(shard_uid)?;

    tracing::info!(target: "resharding", "trie state resharder completed");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::ensure_flat_storage_split_started;
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::ShardLayout;
    use near_store::ShardUId;
    use near_store::flat::{
        BlockInfo, FlatStorageReadyStatus, FlatStorageReshardingStatus, FlatStorageStatus,
        ParentSplitParameters,
    };

    fn ready_status() -> FlatStorageStatus {
        FlatStorageStatus::Ready(FlatStorageReadyStatus {
            flat_head: BlockInfo {
                hash: CryptoHash::default(),
                height: 1,
                prev_hash: CryptoHash::default(),
            },
        })
    }

    #[test]
    fn refuses_ready_parent_with_pending_trie_status_for_same_shard() {
        let parent = ShardUId { version: 3, shard_id: 0 };
        let err =
            ensure_flat_storage_split_started(parent, &ready_status(), Some(parent)).unwrap_err();
        assert!(err.to_string().contains("flat storage split never started"), "{err:#}");
    }

    #[test]
    fn allows_ready_parent_without_matching_pending_trie_status() {
        let parent = ShardUId { version: 3, shard_id: 0 };
        let other = ShardUId { version: 3, shard_id: 1 };
        ensure_flat_storage_split_started(parent, &ready_status(), None).unwrap();
        ensure_flat_storage_split_started(parent, &ready_status(), Some(other)).unwrap();
    }

    #[test]
    fn allows_splitting_parent_with_pending_trie_status() {
        let parent = ShardUId { version: 3, shard_id: 0 };
        let block =
            BlockInfo { hash: CryptoHash::default(), height: 1, prev_hash: CryptoHash::default() };
        let status = FlatStorageStatus::Resharding(FlatStorageReshardingStatus::SplittingParent(
            ParentSplitParameters {
                left_child_shard: ShardUId { version: 3, shard_id: 1 },
                right_child_shard: ShardUId { version: 3, shard_id: 2 },
                shard_layout: ShardLayout::single_shard(),
                resharding_blocks: vec![block],
                flat_head: block,
            },
        ));
        ensure_flat_storage_split_started(parent, &status, Some(parent)).unwrap();
    }
}
