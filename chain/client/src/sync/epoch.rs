use crate::client_actor::{ClientActor, ShutdownReason};
use crate::sync::epoch_anchor::{load_epoch_sync_anchor, save_epoch_sync_anchor};
use crate::sync::peers::{PeerAdvertisedHead, PeerSelector};
use near_async::messaging::{CanSend, Handler};
use near_async::time::Clock;
use near_chain::types::Tip;
use near_chain::{BlockHeader, Chain, ChainStoreAccess, Error};
use near_chain_configs::EpochSyncConfig;
use near_client_primitives::types::{EpochSyncStatus, SyncStatus};
use near_crypto::Signature;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::epoch_sync::get_epoch_info_block_producers;
use near_network::client::{EpochSyncRequestMessage, EpochSyncResponseMessage};
use near_network::types::{
    NetworkRequestWithPermit, NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest,
};
use near_primitives::block::{Approval, ApprovalInner, compute_bp_hash_from_validator_stakes};
use near_primitives::epoch_block_info::BlockInfo;
use near_primitives::epoch_sync::{
    EpochSyncAnchor, EpochSyncProof, EpochSyncProofCurrentEpochData, EpochSyncProofEpochData,
    EpochSyncProofLastEpochData, EpochSyncProofV1,
};
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{Balance, BlockHeight, EpochId};
use near_primitives::utils::compression::CompressedData;
use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};

/// Maximum age of an epoch sync proof, in number of epochs.
/// Proofs older than this are rejected as too stale.
/// This is intentionally larger than the epoch sync horizon because
/// proofs are inherently ~2 epochs old by design (the target epoch
/// must be finalized before a proof can be derived).
const EPOCH_SYNC_PROOF_MAX_AGE_NUM_EPOCHS: u64 = {
    assert!(
        near_chain_configs::MIN_GC_NUM_EPOCHS_TO_KEEP == 3,
        "EPOCH_SYNC_PROOF_MAX_AGE_NUM_EPOCHS must match MIN_GC_NUM_EPOCHS_TO_KEEP"
    );
    3
};

pub struct EpochSync {
    clock: Clock,
    network_adapter: PeerManagerAdapter,
    genesis: BlockHeader,
    config: EpochSyncConfig,
    /// The anchor in the anchor file. It is saved before a data reset, and
    /// every proof the node validates afterwards has to contain it.
    saved_anchor: Option<EpochSyncAnchor>,
}

impl EpochSync {
    /// Fails if the anchor file at `config.anchor_path` cannot be read.
    pub fn new(
        clock: Clock,
        network_adapter: PeerManagerAdapter,
        genesis: BlockHeader,
        config: EpochSyncConfig,
    ) -> Result<Self, Error> {
        let saved_anchor = match &config.anchor_path {
            Some(anchor_path) => load_epoch_sync_anchor(anchor_path, genesis.hash())?,
            None => None,
        };
        if let Some(anchor) = &saved_anchor {
            tracing::info!(target: "sync", ?anchor, "loaded the epoch sync anchor");
        }
        Ok(Self { clock, network_adapter, genesis, config, saved_anchor })
    }

    /// Sends an epoch sync request to a random peer, or waits if a previous
    /// request is still in flight. Handles both initial send (NotStarted) and
    /// retry on timeout (InProgress).
    pub fn run(
        &self,
        status: &mut EpochSyncStatus,
        peers_ahead: &[PeerAdvertisedHead],
        peer_selector: &mut PeerSelector,
    ) -> Result<(), Error> {
        match status {
            EpochSyncStatus::InProgress { attempt_time, source_peer_id, .. } => {
                if *attempt_time + self.config.timeout_for_epoch_sync < self.clock.now_utc() {
                    tracing::debug!(target: "sync", %source_peer_id, "epoch sync from peer timed out, retrying");
                    peer_selector.record_failed_to_serve(source_peer_id, self.clock.now_utc());
                } else {
                    return Ok(());
                }
            }
            EpochSyncStatus::NotStarted => {}
            EpochSyncStatus::Done => return Ok(()),
        }

        let peer = peer_selector
            .pick(peers_ahead, self.clock.now_utc())
            .ok_or_else(|| Error::Other("No peers to request epoch sync from".to_string()))?;

        tracing::info!(target: "sync", peer_id=?peer.peer_info.id, "bootstrapping node via epoch sync");

        *status = EpochSyncStatus::InProgress {
            source_peer_id: peer.peer_info.id.clone(),
            source_peer_height: peer.highest_block_height,
            attempt_time: self.clock.now_utc(),
        };

        self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
            NetworkRequests::EpochSyncRequest { peer_id: peer.peer_info.id.clone() },
        ));

        Ok(())
    }

    /// Validates an epoch sync proof: checks peer identity, proof freshness,
    /// and cryptographic correctness. Does not write any data to the store.
    /// Returns `Ok(true)` if the proof is valid, `Ok(false)` if the proof
    /// should be silently ignored (wrong peer, too recent, too old, unexpected).
    fn validate_proof(
        &self,
        status: &SyncStatus,
        chain: &Chain,
        proof: &EpochSyncProofV1,
        source_peer: &PeerId,
        epoch_manager: &dyn EpochManagerAdapter,
    ) -> Result<bool, Error> {
        let SyncStatus::EpochSync(EpochSyncStatus::InProgress {
            source_peer_id,
            source_peer_height,
            ..
        }) = status
        else {
            tracing::debug!(target: "sync", %source_peer, "ignoring unexpected epoch sync proof");
            return Ok(false);
        };
        if *source_peer_id != *source_peer {
            tracing::debug!(target: "sync", %source_peer, expected_peer = %source_peer_id, "ignoring epoch sync proof from unexpected peer");
            return Ok(false);
        }
        if Self::min_peer_height_for_proof(chain, proof) > *source_peer_height {
            tracing::debug!(
                target: "sync",
                %source_peer,
                "ignoring epoch sync proof from peer that is too recent"
            );
            return Ok(false);
        }
        if proof
            .current_epoch
            .first_block_header_in_epoch
            .height()
            .saturating_add(EPOCH_SYNC_PROOF_MAX_AGE_NUM_EPOCHS * chain.epoch_length)
            < *source_peer_height
        {
            tracing::debug!(
                target: "sync",
                %source_peer,
                "ignoring epoch sync proof from peer that is too old"
            );
            return Ok(false);
        }

        self.verify_proof(proof, epoch_manager)?;
        self.verify_proof_contains_saved_anchor(proof)?;

        Ok(true)
    }

    /// The lowest height a peer can advertise and still have this proof accepted.
    /// `validate_proof` rejects a proof whose epoch starts any nearer than this.
    fn min_peer_height_for_proof(chain: &Chain, proof: &EpochSyncProofV1) -> BlockHeight {
        proof
            .current_epoch
            .first_block_header_in_epoch
            .height()
            .saturating_add(chain.epoch_length.max(chain.transaction_validity_period()))
    }

    /// Whether catching up needs a data reset. The proof decides, not the peer
    /// claim that started epoch sync.
    ///
    /// `decide_initial_phase` judges block sync against the same chain head, so a
    /// proof that fails this never sends the node back to epoch sync.
    fn proof_shows_head_beyond_horizon(
        &self,
        chain: &Chain,
        proof: &EpochSyncProofV1,
        chain_head_height: BlockHeight,
    ) -> bool {
        let horizon = self.config.epoch_sync_horizon_num_epochs * chain.epoch_length;
        chain_head_height.saturating_add(horizon) < Self::min_peer_height_for_proof(chain, proof)
    }

    /// The anchor of the chain this node has finalized: the epoch id and the
    /// block producers of the next epoch. A proof that contains the anchor
    /// continues that chain, and only such a proof may trigger a data reset.
    ///
    /// `verify_proof` ties a proof to genesis only. The block producers of an
    /// old epoch may have left long ago and stopped guarding their keys.
    /// Whoever holds those keys can sign another history from that epoch on,
    /// and a proof of that history verifies.
    ///
    /// The proof of the node's own chain always contains the anchor. A data
    /// reset is only considered for a proof that ends above the head of the
    /// node, see `MIN_EPOCH_SYNC_HORIZON_NUM_EPOCHS`.
    ///
    /// Returns `None` on a node with no final block past genesis, since it has
    /// no history of its own.
    fn final_head_anchor(&self, chain: &Chain) -> Result<Option<EpochSyncAnchor>, Error> {
        let final_head = chain.final_head()?;
        if final_head.height == self.genesis.height() {
            return Ok(None);
        }
        let final_header = chain.get_block_header(&final_head.last_block_hash)?;
        Ok(Some(EpochSyncAnchor::for_next_epoch(&final_header)))
    }

    /// Checks that `proof` continues the chain this node has finalized. Returns
    /// the anchor that shows it, for the node to save before the data reset.
    fn verify_proof_continues_local_chain(
        &self,
        chain: &Chain,
        proof: &EpochSyncProofV1,
    ) -> Result<Option<EpochSyncAnchor>, Error> {
        let anchor = self.final_head_anchor(chain)?;
        let Some(anchor) = anchor else {
            return Ok(None);
        };
        Self::verify_proof_contains_anchor(&proof.all_epochs, &anchor)?;
        Ok(Some(anchor))
    }

    /// Checks that `all_epochs` has an entry for the epoch of `anchor` and that
    /// the block producers of the entry hash to the anchor's `bp_hash`.
    ///
    /// Finding the epoch id is not enough. `verify_proof` compares epoch ids
    /// only between neighboring entries, so a forged proof can copy them from
    /// the real chain. Naming the real block producers is of no use to a forger
    /// either, because the entry needs their signatures.
    fn verify_proof_contains_anchor(
        all_epochs: &[EpochSyncProofEpochData],
        anchor: &EpochSyncAnchor,
    ) -> Result<(), Error> {
        let epoch_id = &anchor.epoch_id;
        // The last entry with this id counts, since every entry after it is
        // verified against it.
        let mut newest_first = all_epochs.iter().rev();
        let epoch = newest_first.find(|epoch| epoch.last_final_block_header.epoch_id() == epoch_id);
        let Some(epoch) = epoch else {
            return Err(Error::InvalidEpochSyncProof(format!("no entry for epoch {epoch_id:?}")));
        };
        let block_producers_match = Self::verify_block_producer_handoff(
            &epoch.block_producers,
            epoch.use_versioned_bp_hash_format,
            &anchor.bp_hash,
        );
        if !block_producers_match {
            return Err(Error::InvalidEpochSyncProof(format!(
                "block producers of epoch {epoch_id:?} differ from the expected ones"
            )));
        }
        Ok(())
    }

    /// Checks the proof against the anchor from the anchor file, if there is
    /// one. After a data reset it stands in for the chain the node had.
    fn verify_proof_contains_saved_anchor(&self, proof: &EpochSyncProofV1) -> Result<(), Error> {
        let Some(anchor) = &self.saved_anchor else {
            return Ok(());
        };
        let result = Self::verify_proof_contains_anchor(&proof.all_epochs, anchor);
        if result.is_err() {
            let anchor_path = &self.config.anchor_path;
            tracing::error!(target: "sync", ?anchor, ?anchor_path, "epoch sync proof does not continue the chain this node followed before its data reset, delete the anchor file only if that chain was abandoned");
        }
        result
    }

    /// Saves `anchor` to the anchor file, where it outlives a data reset. Does
    /// nothing without a configured anchor path.
    ///
    /// A failure is logged and does not stop the reset: the node is then as
    /// exposed after the reset as it would be without the file, and no more.
    fn save_anchor(&mut self, anchor: EpochSyncAnchor) {
        let Some(anchor_path) = &self.config.anchor_path else {
            return;
        };
        if self.saved_anchor.as_ref() == Some(&anchor) {
            return;
        }
        let genesis_hash = self.genesis.hash();
        if let Err(err) = save_epoch_sync_anchor(anchor_path, genesis_hash, &anchor) {
            tracing::error!(target: "sync", ?err, ?anchor_path, "failed to save the epoch sync anchor, the proof applied after the data reset will not be checked against it");
            return;
        }
        tracing::info!(target: "sync", ?anchor, ?anchor_path, "saved the epoch sync anchor");
        self.saved_anchor = Some(anchor);
    }

    /// Applies a previously validated epoch sync proof to the store and updates
    /// sync status. Must only be called after `validate_proof` returns `Ok(true)`.
    fn apply_validated_proof(
        &self,
        status: &mut SyncStatus,
        chain: &Chain,
        proof: EpochSyncProofV1,
        epoch_manager: &dyn EpochManagerAdapter,
    ) -> Result<(), Error> {
        let store = chain.chain_store.store();
        let mut store_update = store.store_update();

        // Store the EpochSyncProof, so that this node can derive a more recent EpochSyncProof
        // to facilitate epoch sync of other nodes.
        let proof = EpochSyncProof::V1(proof); // convert to avoid cloning
        store_update.epoch_store_update().set_epoch_sync_proof(&proof);
        let proof = proof.into_v1();

        let last_header = proof.current_epoch.first_block_header_in_epoch;

        // Save blocks and headers to the store.
        // Set the header head and final head.
        let mut chain_store_update = store.chain_store().store_update();

        for block_header in [
            &last_header,
            &proof.current_epoch.last_block_header_in_prev_epoch,
            &proof.current_epoch.second_last_block_header_in_prev_epoch,
            &proof.all_epochs.get(proof.all_epochs.len() - 2).unwrap().last_final_block_header,
        ] {
            chain_store_update.set_block_header_only(block_header);
            chain_store_update.update_block_header_hashes_by_height(block_header);
        }

        chain_store_update.set_header_head(&Tip::from_header(&last_header));
        chain_store_update.set_final_head(&Tip::from_header(&self.genesis));

        chain_store_update.commit();

        // `init_after_epoch_sync` writes the epoch infos into `store_update`, and the
        // store returns them only after the commit below. Read the current epoch's
        // info from the proof before that commit.
        let current_epoch_info = &proof.last_epoch.next_epoch_info;
        // Initialize the epoch manager with the last epoch.
        epoch_manager.init_after_epoch_sync(
            &mut store_update.epoch_store_update(),
            &proof.last_epoch.first_block_in_epoch,
            &proof.last_epoch.second_last_block_in_epoch,
            &proof.last_epoch.last_block_in_epoch,
            proof.last_epoch.last_block_in_epoch.epoch_id(),
            &proof.last_epoch.epoch_info,
            last_header.epoch_id(),
            current_epoch_info,
            last_header.next_epoch_id(),
            &proof.last_epoch.next_next_epoch_info,
        );

        // At this point store contains headers of 3 last blocks of last past epoch
        // and header of the first block of current epoch.
        // At least the third last block of last past epoch is final.
        // It means that store contains header of last final block of the first block of current epoch.
        let last_header_last_finalized_height =
            store.chain_store().get_block_header(last_header.last_final_block())?.height();
        let current_protocol_version = current_epoch_info.protocol_version();
        let mut first_block_info_in_epoch = BlockInfo::from_header(
            &last_header,
            last_header_last_finalized_height,
            current_protocol_version,
        );
        // We need to populate fields below manually, as they are set to defaults by `BlockInfo::from_header`.
        *first_block_info_in_epoch.epoch_first_block_mut() = *last_header.hash();
        *first_block_info_in_epoch.epoch_id_mut() = *last_header.epoch_id();

        store_update.epoch_store_update().set_block_info(&first_block_info_in_epoch);
        // The epoch-sync first block bypasses `record_block_info`, so write its
        // ChunkProducers rows here in the same update. The consensus reader
        // hard-errors on a missing same-epoch anchor, and this block is the
        // grandparent anchor for chunks at epoch-start + 2.
        epoch_manager.write_chunk_producer_rows_after_epoch_sync(
            &mut store_update.epoch_store_update(),
            &first_block_info_in_epoch,
            current_epoch_info,
        )?;
        // Same for its aggregator row: its children read it when they are recorded.
        epoch_manager.set_aggregated_epoch_stats_after_epoch_sync(
            &mut store_update.epoch_store_update(),
            &first_block_info_in_epoch,
            &proof.last_epoch.last_block_in_epoch,
            current_epoch_info,
        )?;
        // `record_block_info`, which epoch sync bypasses, is otherwise the only
        // block-processing writer of `EpochStart`. The early-kickout grace check no longer
        // reads this column (it walks `BlockInfo.epoch_first_block`), but other readers
        // still key on it and would error on the synced epoch without this row, e.g.
        // `get_validator_info` (RPC), `compare_epoch_id`, the epoch-sync-proof migration,
        // and `find_target_epoch_to_produce_proof_for` (serving epoch sync to other nodes).
        store_update
            .epoch_store_update()
            .set_epoch_start(last_header.epoch_id(), last_header.height());
        store_update.chain_store_update().set_block_ordinal(
            proof.current_epoch.partial_merkle_tree_for_first_block.size(),
            last_header.hash(),
        );
        store_update
            .chain_store_update()
            .set_block_height(last_header.hash(), last_header.height());
        store_update.chain_store_update().set_block_merkle_tree(
            last_header.hash(),
            &proof.current_epoch.partial_merkle_tree_for_first_block,
        );

        store_update.commit();

        *status = SyncStatus::EpochSync(EpochSyncStatus::Done);
        tracing::info!(target: "sync", epoch_id=?last_header.epoch_id(), "bootstrapped from epoch sync");

        Ok(())
    }

    pub fn verify_proof(
        &self,
        proof: &EpochSyncProofV1,
        epoch_manager: &dyn EpochManagerAdapter,
    ) -> Result<(), Error> {
        let EpochSyncProofV1 { all_epochs, last_epoch, current_epoch } = proof;
        if all_epochs.len() < 2 {
            return Err(Error::InvalidEpochSyncProof(
                "need at least two epochs in all_epochs".to_string(),
            ));
        }

        // Verify block producer handoff to the second epoch after genesis.
        let second_next_epoch_id_after_genesis = EpochId(*self.genesis.hash());
        let second_next_epoch_info_after_genesis =
            epoch_manager.get_epoch_info(&second_next_epoch_id_after_genesis)?;
        if all_epochs[0].block_producers
            != get_epoch_info_block_producers(&second_next_epoch_info_after_genesis)
        {
            return Err(Error::InvalidEpochSyncProof(
                "invalid block producers for second epoch after genesis".to_string(),
            ));
        }
        if all_epochs[0].last_final_block_header.epoch_id() != &second_next_epoch_id_after_genesis {
            return Err(Error::InvalidEpochSyncProof(format!(
                "epoch_id mismatch for all_epochs[0] last final block header: expected {:?}, got {:?}",
                second_next_epoch_id_after_genesis,
                all_epochs[0].last_final_block_header.epoch_id(),
            )));
        }
        Self::verify_final_block_endorsement(&all_epochs[0])?;

        // Verify the data of each epoch, in chronological order. When verifying each epoch,
        // we assume that the previous epoch has been verified (thereby giving correctness of all
        // epochs by induction.) For each epoch, we need to verify the following:
        //
        // - Its block producers. To verify this, we compare the previous epoch's last final block's
        //   next_bp_hash against the hash of the current epoch's block producers, taking into
        //   account the use_versioned_bp_hash_format flag.
        // - Its last final block. To verify this, we use the endorsements provided for the final
        //   block. What we verify is that more than 2/3 of the block producers of the current epoch
        //   have endorsed the final block.
        //
        // See the comments in `EpochSyncProofEpochData` for more detailed information.
        for epoch_index in 1..all_epochs.len() {
            let epoch = &all_epochs[epoch_index];
            let prev_epoch = &all_epochs[epoch_index - 1];
            if !Self::verify_block_producer_handoff(
                &epoch.block_producers,
                epoch.use_versioned_bp_hash_format,
                prev_epoch.last_final_block_header.next_bp_hash(),
            ) {
                return Err(Error::InvalidEpochSyncProof(format!(
                    "invalid block producer handoff to epoch index {}",
                    epoch_index
                )));
            }
            if epoch.last_final_block_header.epoch_id()
                != prev_epoch.last_final_block_header.next_epoch_id()
            {
                return Err(Error::InvalidEpochSyncProof(format!(
                    "epoch_id mismatch at all_epochs[{}]: expected {:?}, got {:?}",
                    epoch_index,
                    prev_epoch.last_final_block_header.next_epoch_id(),
                    epoch.last_final_block_header.epoch_id(),
                )));
            }
            Self::verify_final_block_endorsement(epoch)?;
        }

        Self::verify_epoch_sync_data_hash(&last_epoch, &current_epoch.first_block_header_in_epoch)?;

        Self::verify_current_epoch_data(
            current_epoch,
            &all_epochs.last().unwrap().last_final_block_header,
        )?;
        Ok(())
    }

    fn verify_current_epoch_data(
        current_epoch: &EpochSyncProofCurrentEpochData,
        current_epoch_final_block_header: &BlockHeader,
    ) -> Result<(), Error> {
        // Verify that first_block_header_in_epoch is in the same epoch as the
        // last final block. Without this check, an attacker could substitute the
        // first block of a previous epoch (which is also in the Merkle tree),
        // causing the node to initialize with stale epoch data.
        let first_block_header = &current_epoch.first_block_header_in_epoch;
        if first_block_header.epoch_id() != current_epoch_final_block_header.epoch_id() {
            return Err(Error::InvalidEpochSyncProof(
                "first_block_header_in_epoch is not in the expected epoch".to_string(),
            ));
        }

        // Verify first_block_header_in_epoch hash
        if !near_primitives::merkle::verify_hash(
            *current_epoch_final_block_header.block_merkle_root(),
            &current_epoch.merkle_proof_for_first_block,
            *first_block_header.hash(),
        ) {
            return Err(Error::InvalidEpochSyncProof(
                "invalid merkle_proof_for_first_block".to_string(),
            ));
        }

        // Verify partial_merkle_tree_for_first_block. The size needs to match to ensure that
        // the partial merkle tree is for the right block ordinal, and the partial tree itself
        // needs to be valid and have the correct root.
        //
        // Note that the block_ordinal in the header is 1-based, so we need to add 1 to the size.
        // Use checked_add so an attacker-controlled size of u64::MAX cannot trigger an arithmetic
        // overflow panic (which would crash a bootstrapping node) before the is_well_formed check.
        if current_epoch.partial_merkle_tree_for_first_block.size().checked_add(1)
            != Some(first_block_header.block_ordinal())
        {
            return Err(Error::InvalidEpochSyncProof(
                "invalid size in partial_merkle_tree_for_first_block".to_string(),
            ));
        }

        if !current_epoch.partial_merkle_tree_for_first_block.is_well_formed()
            || current_epoch.partial_merkle_tree_for_first_block.root()
                != *first_block_header.block_merkle_root()
        {
            return Err(Error::InvalidEpochSyncProof(
                "invalid path in partial_merkle_tree_for_first_block".to_string(),
            ));
        }

        // Verify the two headers before the first block.
        if current_epoch.last_block_header_in_prev_epoch.hash()
            != current_epoch.first_block_header_in_epoch.prev_hash()
        {
            return Err(Error::InvalidEpochSyncProof(
                "invalid last_block_header_in_prev_epoch".to_string(),
            ));
        }
        if current_epoch.second_last_block_header_in_prev_epoch.hash()
            != current_epoch.last_block_header_in_prev_epoch.prev_hash()
        {
            return Err(Error::InvalidEpochSyncProof(
                "invalid second_last_block_header_in_prev_epoch".to_string(),
            ));
        }

        Ok(())
    }

    /// Verify epoch_sync_data_hash matches current_epoch_first_block_header's epoch_sync_data_hash.
    fn verify_epoch_sync_data_hash(
        last_epoch: &EpochSyncProofLastEpochData,
        current_epoch_first_block_header: &BlockHeader,
    ) -> Result<(), Error> {
        let epoch_sync_data_hash = last_epoch.compute_epoch_sync_data_hash();
        let expected_epoch_sync_data_hash =
            current_epoch_first_block_header.epoch_sync_data_hash().ok_or_else(|| {
                Error::InvalidEpochSyncProof("missing epoch_sync_data_hash".to_string())
            })?;
        if epoch_sync_data_hash != expected_epoch_sync_data_hash {
            return Err(Error::InvalidEpochSyncProof("invalid epoch_sync_data_hash".to_string()));
        }

        Ok(())
    }

    /// Verifies that EpochSyncProofPastEpochData's block_producers is valid,
    /// returning true if it is.
    fn verify_block_producer_handoff(
        block_producers: &Vec<ValidatorStake>,
        use_versioned_bp_hash_format: bool,
        prev_epoch_next_bp_hash: &CryptoHash,
    ) -> bool {
        // The legacy format leaves out the post-quantum key hash, so any hash would pass.
        let has_pq_key_hash = block_producers.iter().any(|bp| bp.pq_key_hash().is_some());
        if !use_versioned_bp_hash_format && has_pq_key_hash {
            return false;
        }
        let bp_hash =
            compute_bp_hash_from_validator_stakes(block_producers, use_versioned_bp_hash_format);
        bp_hash == *prev_epoch_next_bp_hash
    }

    /// Verifies that the epoch's last_final_block_header is sufficiently endorsed by the current
    /// epoch's block producers.
    fn verify_final_block_endorsement(epoch: &EpochSyncProofEpochData) -> Result<(), Error> {
        Self::verify_block_endorsements(
            *(&epoch.last_final_block_header).hash(),
            (&epoch.last_final_block_header).height(),
            &epoch.block_producers,
            &epoch.this_epoch_endorsements_for_last_final_block,
        )
    }

    /// Verifies that the given block is endorsed properly, and with enough stake.
    fn verify_block_endorsements(
        prev_block_hash: CryptoHash,
        block_height: BlockHeight,
        block_producers: &[ValidatorStake],
        endorsements: &[Option<Box<Signature>>],
    ) -> Result<(), near_chain::Error> {
        if endorsements.len() != block_producers.len() {
            return Err(near_chain::Error::InvalidEpochSyncProof(format!(
                "Block {} should be provided with {} endorsements but has {}",
                block_height,
                block_producers.len(),
                endorsements.len()
            )));
        }

        // `block_height` comes from an attacker-controlled header in the proof and is not bounded
        // before this point, so use checked_add to avoid an arithmetic overflow panic (which would
        // crash a bootstrapping node) when the height is u64::MAX.
        let Some(target_height) = block_height.checked_add(1) else {
            return Err(Error::InvalidEpochSyncProof(format!(
                "block height {block_height} too large in epoch sync proof"
            )));
        };
        let message_to_sign =
            Approval::get_data_for_sig(&ApprovalInner::Endorsement(prev_block_hash), target_height);

        let mut total_stake = Balance::ZERO;
        let mut endorsed_stake = Balance::ZERO;

        for (validator, may_be_signature) in block_producers.iter().zip(endorsements.iter()) {
            if let Some(signature) = may_be_signature {
                if !signature.verify(&message_to_sign, validator.public_key()) {
                    return Err(Error::InvalidEpochSyncProof(format!(
                        "Invalid signature for block {} from validator {:?}",
                        block_height,
                        validator.account_id()
                    )));
                }
                endorsed_stake = endorsed_stake.checked_add(validator.stake()).unwrap();
            }
            total_stake = total_stake.checked_add(validator.stake()).unwrap();
        }

        let required_stake = total_stake.checked_mul(2).unwrap().checked_div(3).unwrap();
        if endorsed_stake <= required_stake {
            return Err(near_chain::Error::InvalidEpochSyncProof(format!(
                "Block {} does not have enough endorsements",
                block_height
            )));
        }

        Ok(())
    }
}

impl Handler<EpochSyncRequestMessage> for ClientActor {
    fn handle(&mut self, msg: EpochSyncRequestMessage) {
        let response_permit = msg.response_permit;
        // Return the stored compressed proof. The proof is automatically updated
        // at the beginning of each epoch via the epoch manager.
        let epoch_store = self.client.chain.chain_store.epoch_store();
        let Some(proof) = epoch_store.get_compressed_epoch_sync_proof() else {
            // This would likely only happen when the blockchain is an epoch or two around genesis.
            let chain_store = epoch_store.chain_store();
            let head = chain_store.head();
            let genesis_height = chain_store.get_genesis_height();
            tracing::debug!(target: "sync", ?head, ?genesis_height, "no epoch sync proof is stored");
            return;
        };
        self.client.network_adapter.send(NetworkRequestWithPermit {
            request: NetworkRequests::EpochSyncResponse { peer_id: msg.from_peer, proof },
            permit: response_permit,
        });
    }
}

impl ClientActor {
    /// The peer answered, but not with a proof we can use. It did not serve what
    /// it advertised, so it leaves the preferred set the way silence would. The
    /// request stands until its timeout, which paces the next attempt.
    fn note_epoch_sync_proof_unusable(&mut self, peer_id: &PeerId) {
        self.client
            .sync_handler
            .peer_selector
            .record_failed_to_serve(peer_id, self.clock.now_utc());
    }

    fn reset_data_or_choose_a_sync_phase(&mut self, proof: &EpochSyncProof, source_peer: &PeerId) {
        let proof = proof.as_v1();
        let Ok(head) = self.client.chain.head() else {
            tracing::error!(target: "sync", "failed to read head while handling epoch sync proof");
            return;
        };
        let chain = &self.client.chain;
        let epoch_sync = &self.client.sync_handler.epoch_sync;
        let beyond_horizon = epoch_sync.proof_shows_head_beyond_horizon(chain, proof, head.height);
        if beyond_horizon {
            self.reset_data(proof, source_peer, head.height);
        } else {
            self.choose_a_sync_phase(proof, head.height);
        }
    }

    /// Requests a data reset if `proof` continues the chain this node has
    /// finalized. Otherwise keeps the store and marks the proof as unusable.
    fn reset_data(
        &mut self,
        proof: &EpochSyncProofV1,
        source_peer: &PeerId,
        head_height: BlockHeight,
    ) {
        let chain = &self.client.chain;
        let epoch_sync = &self.client.sync_handler.epoch_sync;
        let continues_local_chain = epoch_sync.verify_proof_continues_local_chain(chain, proof);
        let anchor = match continues_local_chain {
            Ok(anchor) => anchor,
            Err(err) => {
                // Either the proof is of another chain, or this node
                // finalized blocks the network did not. Neither is a reason
                // to delete the store on a peer's word.
                tracing::error!(target: "sync", ?err, %source_peer, head_height, "epoch sync proof does not continue the local chain, keeping the store");
                self.note_epoch_sync_proof_unusable(source_peer);
                return;
            }
        };
        if let Some(anchor) = anchor {
            // The store is about to go, save the anchor to ensure the next
            // proof can be verified against it.
            self.client.sync_handler.epoch_sync.save_anchor(anchor);
        }
        tracing::info!(target: "sync", head_height, "stale node validated epoch sync proof, requesting data reset");
        if let Some(tx) = self.shutdown_signal.take() {
            let _ = tx.send(ShutdownReason::EpochSyncDataReset);
        }
    }

    /// Keeps the store and picks the sync phase that catches up from the head.
    fn choose_a_sync_phase(&mut self, proof: &EpochSyncProofV1, head_height: BlockHeight) {
        let min_peer_height = EpochSync::min_peer_height_for_proof(&self.client.chain, proof);
        tracing::info!(target: "sync", head_height, min_peer_height, "epoch sync proof leaves the node inside the horizon, keeping the store");
        let initial_phase =
            self.client.sync_handler.decide_initial_phase(&self.client.chain, min_peer_height);
        if let Err(err) = initial_phase {
            tracing::error!(target: "sync", ?err, "failed to choose a sync phase from the epoch sync proof");
        }
    }
}

impl Handler<EpochSyncResponseMessage> for ClientActor {
    fn handle(&mut self, msg: EpochSyncResponseMessage) {
        // Pre-check: only decode if we are expecting an epoch sync response from this peer.
        // This avoids wasting resources processing unsolicited responses.
        match &self.client.sync_handler.sync_status {
            SyncStatus::EpochSync(EpochSyncStatus::InProgress { source_peer_id, .. })
                if *source_peer_id == msg.from_peer => {}
            _ => {
                tracing::debug!(target: "sync", from_peer = %msg.from_peer, "ignoring unsolicited epoch sync response");
                return;
            }
        }
        let (proof, _) = match msg.proof.decode() {
            Ok(proof) => proof,
            Err(err) => {
                tracing::debug!(target: "sync", ?err, "failed to uncompress epoch sync proof");
                self.note_epoch_sync_proof_unusable(&msg.from_peer);
                return;
            }
        };

        // Validate the proof without writing anything to the store.
        match self.client.sync_handler.epoch_sync.validate_proof(
            &self.client.sync_handler.sync_status,
            &self.client.chain,
            proof.as_v1(),
            &msg.from_peer,
            self.client.epoch_manager.as_ref(),
        ) {
            Ok(true) => {}
            Ok(false) => {
                // Logged inside validate_proof.
                self.note_epoch_sync_proof_unusable(&msg.from_peer);
                return;
            }
            Err(err) => {
                tracing::error!(target: "sync", ?err, "failed to validate epoch sync proof");
                self.note_epoch_sync_proof_unusable(&msg.from_peer);
                return;
            }
        }

        // If the proof is valid but the node is stale (data beyond genesis), shut down for data reset immediately
        let tip_height = match self.client.chain.header_head() {
            Ok(head) => head.height,
            Err(err) => {
                tracing::error!(target: "sync", ?err, "failed to read header head while handling epoch sync proof");
                return;
            }
        };
        let genesis_height = self.client.chain.genesis().height();
        if tip_height != genesis_height {
            self.reset_data_or_choose_a_sync_phase(&proof, &msg.from_peer);
            return;
        }

        // Apply the validated proof to the store.
        if let Err(err) = self.client.sync_handler.epoch_sync.apply_validated_proof(
            &mut self.client.sync_handler.sync_status,
            &mut self.client.chain,
            proof.into_v1(),
            self.client.epoch_manager.as_ref(),
        ) {
            tracing::error!(target: "sync", ?err, "failed to apply epoch sync proof");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::EpochSync;
    use near_async::time::Utc;
    use near_chain::{BlockHeader, Error};
    use near_crypto::{KeyType, MlDsa65PublicKeyHandle, PublicKey};
    use near_primitives::block::compute_bp_hash_from_validator_stakes;
    use near_primitives::epoch_sync::{EpochSyncAnchor, EpochSyncProofEpochData};
    use near_primitives::hash::CryptoHash;
    use near_primitives::types::validator_stake::ValidatorStake;
    use near_primitives::types::{Balance, EpochId};
    use near_primitives::version::PROTOCOL_VERSION;
    use std::sync::Arc;

    fn block_producers(account_ids: &[&str]) -> Vec<ValidatorStake> {
        let mut block_producers = vec![];
        for account_id in account_ids {
            block_producers.push(ValidatorStake::test(account_id.parse().unwrap()));
        }
        block_producers
    }

    /// A proof entry for the genesis epoch, the epoch of every genesis header.
    fn genesis_epoch_data(block_producers: Vec<ValidatorStake>) -> EpochSyncProofEpochData {
        let header = BlockHeader::genesis(
            PROTOCOL_VERSION,
            0,
            CryptoHash::default(),
            CryptoHash::default(),
            CryptoHash::default(),
            CryptoHash::default(),
            CryptoHash::default(),
            1,
            Utc::UNIX_EPOCH,
            Balance::ZERO,
            Balance::ZERO,
            CryptoHash::default(),
        );
        EpochSyncProofEpochData {
            block_producers,
            use_versioned_bp_hash_format: true,
            last_final_block_header: Arc::new(header),
            this_epoch_endorsements_for_last_final_block: vec![],
        }
    }

    #[track_caller]
    fn assert_invalid_proof(result: Result<(), Error>, expected_message: &str) {
        match result {
            Err(Error::InvalidEpochSyncProof(message)) => {
                assert!(message.contains(expected_message), "unexpected message: {message}");
            }
            other => panic!("expected InvalidEpochSyncProof, got: {other:?}"),
        }
    }

    /// The anchor a node takes for `epoch_id` when `block_producers` are the
    /// ones its own chain hands over to.
    fn anchor_for(epoch_id: EpochId, block_producers: &Vec<ValidatorStake>) -> EpochSyncAnchor {
        let bp_hash = compute_bp_hash_from_validator_stakes(block_producers, true);
        EpochSyncAnchor { epoch_id, bp_hash }
    }

    #[test]
    fn verify_proof_contains_anchor_accepts_the_expected_block_producers() {
        let expected = block_producers(&["alice", "bob"]);
        let all_epochs = [genesis_epoch_data(expected.clone())];
        let anchor = anchor_for(EpochId::default(), &expected);
        EpochSync::verify_proof_contains_anchor(&all_epochs, &anchor).unwrap();
    }

    /// A forged proof can copy an epoch id of the real chain, but not the block
    /// producers the node expects for it.
    #[test]
    fn verify_proof_contains_anchor_rejects_other_block_producers() {
        let expected = block_producers(&["alice", "bob"]);
        let forged = block_producers(&["mallory"]);
        let all_epochs = [genesis_epoch_data(forged)];
        let anchor = anchor_for(EpochId::default(), &expected);
        let result = EpochSync::verify_proof_contains_anchor(&all_epochs, &anchor);
        assert_invalid_proof(result, "differ from the expected ones");
    }

    #[test]
    fn verify_proof_contains_anchor_rejects_missing_epoch() {
        let expected = block_producers(&["alice", "bob"]);
        let all_epochs = [genesis_epoch_data(expected.clone())];
        let epoch_id = EpochId(CryptoHash::hash_bytes(b"epoch missing from the proof"));
        let anchor = anchor_for(epoch_id, &expected);
        let result = EpochSync::verify_proof_contains_anchor(&all_epochs, &anchor);
        assert_invalid_proof(result, "no entry for epoch");
    }

    /// The entries after the last one with the epoch id are verified against
    /// it, so an earlier entry with the same id must not vouch for the proof.
    #[test]
    fn verify_proof_contains_anchor_reads_the_last_entry() {
        let expected = block_producers(&["alice", "bob"]);
        let forged = block_producers(&["mallory"]);
        let all_epochs = [genesis_epoch_data(expected.clone()), genesis_epoch_data(forged)];
        let anchor = anchor_for(EpochId::default(), &expected);
        let result = EpochSync::verify_proof_contains_anchor(&all_epochs, &anchor);
        assert_invalid_proof(result, "differ from the expected ones");
    }

    /// The hash covers the encoding the entry claims for its block producers,
    /// so the right block producers under the other encoding do not match.
    #[test]
    fn verify_proof_contains_anchor_rejects_other_bp_hash_format() {
        let expected = block_producers(&["alice", "bob"]);
        let mut epoch_data = genesis_epoch_data(expected.clone());
        epoch_data.use_versioned_bp_hash_format = false;
        let all_epochs = [epoch_data];
        let anchor = anchor_for(EpochId::default(), &expected);
        let result = EpochSync::verify_proof_contains_anchor(&all_epochs, &anchor);
        assert_invalid_proof(result, "differ from the expected ones");
    }

    /// Regression test: an attacker-supplied epoch sync proof may carry a block header whose height
    /// is u64::MAX. `verify_block_endorsements` computes `block_height + 1`, which would overflow
    /// and crash a bootstrapping node. It must instead be rejected as an invalid proof.
    #[test]
    fn verify_block_endorsements_rejects_max_height() {
        let err = EpochSync::verify_block_endorsements(CryptoHash::default(), u64::MAX, &[], &[])
            .unwrap_err();
        match &err {
            Error::InvalidEpochSyncProof(msg) => {
                assert!(msg.contains("too large"), "unexpected message: {msg}");
            }
            _ => panic!("expected InvalidEpochSyncProof, got: {err}"),
        }
    }

    /// The legacy bp hash format leaves out the post-quantum key hash, so a proof must not get a
    /// list with such hashes through by claiming that format.
    #[test]
    fn verify_block_producer_handoff_rejects_pq_key_hash_in_legacy_format() {
        let account_id = "test".parse().unwrap();
        let key = PublicKey::empty(KeyType::ED25519);
        let stake = Balance::from_near(1);
        let v1 = vec![ValidatorStake::new(account_id, key.clone(), stake)];
        let hash = MlDsa65PublicKeyHandle([1; 32]);
        let v2 = vec![ValidatorStake::new_v2("test".parse().unwrap(), key, hash, stake)];

        let legacy_hash = compute_bp_hash_from_validator_stakes(&v1, false);
        assert!(EpochSync::verify_block_producer_handoff(&v1, false, &legacy_hash));
        // Same legacy hash, so only the explicit check can reject this.
        assert!(!EpochSync::verify_block_producer_handoff(&v2, false, &legacy_hash));

        let versioned_hash = compute_bp_hash_from_validator_stakes(&v2, true);
        assert!(EpochSync::verify_block_producer_handoff(&v2, true, &versioned_hash));
    }
}
