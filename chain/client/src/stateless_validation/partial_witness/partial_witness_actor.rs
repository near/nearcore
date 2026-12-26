use super::encoding::CONTRACT_DEPLOYS_RATIO_DATA_PARTS;
pub use super::encoding::WITNESS_RATIO_DATA_PARTS;
use super::partial_deploys_tracker::PartialEncodedContractDeploysTracker;
use super::partial_witness_tracker::PartialEncodedStateWitnessTracker;
use crate::metrics;
use crate::stateless_validation::chunk_validation_actor::ChunkValidationSenderForPartialWitness;
use crate::stateless_validation::contracts_cache_contains_contract;
use crate::stateless_validation::state_witness_tracker::ChunkStateWitnessTracker;
use crate::stateless_validation::validate::{
    ChunkRelevance, validate_chunk_contract_accesses, validate_contract_code_request,
    validate_contract_code_response, validate_partial_encoded_contract_deploys,
    validate_partial_encoded_state_witness,
};
use itertools::Itertools;
use lru::LruCache;
use near_async::futures::{AsyncComputationSpawner, AsyncComputationSpawnerExt};
use near_async::messaging::{Actor, CanSend, Handler, Sender};
use near_async::time::Clock;
use near_async::{MultiSend, MultiSenderFrom};
use near_chain::Error;
use near_chain::types::RuntimeAdapter;
use near_chain_configs::MutableValidatorSigner;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_network::state_witness::{
    ChunkContractAccessesMessage, ChunkStateWitnessAckMessage, ContractCodeRequestMessage,
    ContractCodeResponseMessage, PartialEncodedContractDeploysMessage,
    PartialEncodedStateWitnessForwardMessage, PartialEncodedStateWitnessMessage,
};
use near_network::types::{NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest};
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::reed_solomon::{
    REED_SOLOMON_MAX_PARTS, ReedSolomonEncoder, ReedSolomonEncoderCache,
};
use near_primitives::sharding::ShardChunkHeader;
use near_primitives::stateless_validation::ChunkProductionKey;
use near_primitives::stateless_validation::contract_distribution::{
    BoundedContractCodes, ChunkContractAccesses, ChunkContractDeploys, CodeBytes, CodeHash,
    ContractCodeRequest, ContractCodeResponse, ContractUpdates, MainTransitionKey,
    PartialEncodedContractDeploys, PartialEncodedContractDeploysPart, split_contracts_for_response,
};
use near_primitives::stateless_validation::partial_witness::VersionedPartialEncodedStateWitness;
use near_primitives::stateless_validation::state_witness::{
    ChunkStateWitness, ChunkStateWitnessAck, EncodedChunkStateWitness,
};
use near_primitives::stateless_validation::stored_chunk_state_transition_data::StoredChunkStateTransitionData;
use near_primitives::types::{AccountId, EpochId, ShardId};
use near_primitives::utils::compression::CompressedData;
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::adapter::trie_store::TrieStoreAdapter;
use near_store::{DBCol, StorageError, TrieDBStorage, TrieStorage};
use near_vm_runner::ContractCode;
use parking_lot::Mutex;
use rand::Rng;
use rayon::iter::{
    IndexedParallelIterator, IntoParallelIterator, IntoParallelRefIterator, ParallelIterator,
};
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

const PROCESSED_CONTRACT_CODE_REQUESTS_CACHE_SIZE: usize = 30;

/// Wire-format version of a message that needs its wire variant gated against its epoch's
/// protocol features. Stays a small enum so a call site can `match` on it exhaustively when
/// the next migration adds another variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MessageVersion {
    V1,
    V2,
    V3,
}

/// Returns true if a message's wire version is wrong for its epoch and should be dropped:
/// a V1 message at or after `EarlyKickout`; a V2 message before `EarlyKickout` or at or
/// after `DomainSeparatedMessageSigning`; a V3 message before
/// `DomainSeparatedMessageSigning`. If we cannot resolve the version (for example during
/// header sync), returns false: this gate only rejects a known-wrong version, so an unknown
/// one is left for downstream validation to accept or drop. This matters for V2/V3, whose
/// parts are never retransmitted.
pub(super) fn version_mismatch(
    version: Option<ProtocolVersion>,
    msg_version: MessageVersion,
) -> bool {
    let Some(version) = version else {
        return false;
    };
    let early_kickout = ProtocolFeature::EarlyKickout.enabled(version);
    let domain_separated = ProtocolFeature::DomainSeparatedMessageSigning.enabled(version);
    match msg_version {
        MessageVersion::V1 => early_kickout,
        MessageVersion::V2 => !early_kickout || domain_separated,
        MessageVersion::V3 => !domain_separated,
    }
}

/// Same check as [`version_mismatch`], for a partial state witness.
pub(super) fn witness_version_mismatch(
    version: Option<ProtocolVersion>,
    witness: &VersionedPartialEncodedStateWitness,
) -> bool {
    let msg_version = match witness {
        VersionedPartialEncodedStateWitness::V1(_) => MessageVersion::V1,
        VersionedPartialEncodedStateWitness::V2(_) => MessageVersion::V2,
        VersionedPartialEncodedStateWitness::V3(_) => MessageVersion::V3,
    };
    version_mismatch(version, msg_version)
}

pub struct PartialWitnessActor {
    /// Adapter to send messages to the network.
    network_adapter: PeerManagerAdapter,
    /// Validator signer to sign the state witness. This field is mutable and optional. Use with caution!
    /// Lock the value of mutable validator signer for the duration of a request to ensure consistency.
    /// Please note that the locked value should not be stored anywhere or passed through the thread boundary.
    my_signer: MutableValidatorSigner,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    runtime: Arc<dyn RuntimeAdapter>,
    /// Tracks the parts of the state witness sent from chunk producers to chunk validators.
    partial_witness_tracker: Arc<PartialEncodedStateWitnessTracker>,
    partial_deploys_tracker: PartialEncodedContractDeploysTracker,
    /// Tracks a collection of state witnesses sent from chunk producers to chunk validators.
    state_witness_tracker: Arc<Mutex<ChunkStateWitnessTracker>>,
    /// Reed Solomon encoder for encoding state witness parts.
    /// We keep one wrapper for each length of chunk_validators to avoid re-creating the encoder.
    witness_encoders: ReedSolomonEncoderCache,
    /// Same as above for contract deploys.
    contract_deploys_encoders: ReedSolomonEncoderCache,
    compile_contracts_spawner: Arc<dyn AsyncComputationSpawner>,
    partial_witness_spawner: Arc<dyn AsyncComputationSpawner>,
    /// Spawner for witness creation tasks.
    witness_creation_spawner: Arc<dyn AsyncComputationSpawner>,
    /// AccountId in the key corresponds to the requester (chunk validator).
    processed_contract_code_requests: LruCache<(ChunkProductionKey, AccountId), ()>,
}

impl Actor for PartialWitnessActor {}

#[derive(Debug)]
pub struct DistributeStateWitnessRequest {
    pub state_witness: ChunkStateWitness,
    pub contract_updates: ContractUpdates,
    pub main_transition_shard_id: ShardId,
}

#[derive(Clone, MultiSend, MultiSenderFrom)]
pub struct PartialWitnessSenderForClient {
    pub distribute_chunk_state_witness: Sender<DistributeStateWitnessRequest>,
}

impl Handler<DistributeStateWitnessRequest> for PartialWitnessActor {
    fn handle(&mut self, msg: DistributeStateWitnessRequest) {
        if let Err(err) = self.handle_distribute_state_witness_request(msg) {
            tracing::error!(target: "client", ?err, "failed to handle distribute chunk state witness request");
        }
    }
}

impl Handler<ChunkStateWitnessAckMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: ChunkStateWitnessAckMessage) {
        self.handle_chunk_state_witness_ack(msg.0);
    }
}

impl Handler<PartialEncodedStateWitnessMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: PartialEncodedStateWitnessMessage) {
        if let Err(err) = self.handle_partial_encoded_state_witness(msg.0) {
            tracing::error!(target: "client", ?err, "failed to handle partial encoded state witness message");
        }
    }
}

impl Handler<PartialEncodedStateWitnessForwardMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: PartialEncodedStateWitnessForwardMessage) {
        if let Err(err) = self.handle_partial_encoded_state_witness_forward(msg.0) {
            tracing::error!(target: "client", ?err, "failed to handle partial encoded state witness forward message");
        }
    }
}

impl Handler<ChunkContractAccessesMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: ChunkContractAccessesMessage) {
        if let Err(err) = self.handle_chunk_contract_accesses(msg.0) {
            tracing::error!(target: "client", ?err, "failed to handle chunk contract accesses message");
        }
    }
}

impl Handler<PartialEncodedContractDeploysMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: PartialEncodedContractDeploysMessage) {
        if let Err(err) = self.handle_partial_encoded_contract_deploys(msg.0) {
            tracing::error!(target: "client", ?err, "failed to handle partial encoded contract deploys message");
        }
    }
}

impl Handler<ContractCodeRequestMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: ContractCodeRequestMessage) {
        if let Err(err) = self.handle_contract_code_request(msg.0) {
            tracing::error!(target: "client", ?err, "failed to handle contract code request message");
        }
    }
}

impl Handler<ContractCodeResponseMessage> for PartialWitnessActor {
    fn handle(&mut self, msg: ContractCodeResponseMessage) {
        if let Err(err) = self.handle_contract_code_response(msg.0) {
            tracing::error!(target: "client", ?err, "failed to handle contract code response message");
        }
    }
}

impl PartialWitnessActor {
    pub fn new(
        clock: Clock,
        network_adapter: PeerManagerAdapter,
        chunk_validation_sender: ChunkValidationSenderForPartialWitness,
        my_signer: MutableValidatorSigner,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        runtime: Arc<dyn RuntimeAdapter>,
        compile_contracts_spawner: Arc<dyn AsyncComputationSpawner>,
        partial_witness_spawner: Arc<dyn AsyncComputationSpawner>,
        witness_creation_spawner: Arc<dyn AsyncComputationSpawner>,
    ) -> Self {
        let partial_witness_tracker = Arc::new(PartialEncodedStateWitnessTracker::new(
            clock.clone(),
            chunk_validation_sender,
            epoch_manager.clone(),
            runtime.store().clone(),
        ));
        Self {
            network_adapter,
            my_signer,
            epoch_manager,
            partial_witness_tracker,
            partial_deploys_tracker: PartialEncodedContractDeploysTracker::new(),
            state_witness_tracker: Arc::new(Mutex::new(ChunkStateWitnessTracker::new(clock))),
            runtime,
            witness_encoders: ReedSolomonEncoderCache::new(WITNESS_RATIO_DATA_PARTS),
            contract_deploys_encoders: ReedSolomonEncoderCache::new(
                CONTRACT_DEPLOYS_RATIO_DATA_PARTS,
            ),
            compile_contracts_spawner,
            partial_witness_spawner,
            witness_creation_spawner,
            processed_contract_code_requests: LruCache::new(
                NonZeroUsize::new(PROCESSED_CONTRACT_CODE_REQUESTS_CACHE_SIZE).unwrap(),
            ),
        }
    }

    fn handle_distribute_state_witness_request(
        &mut self,
        msg: DistributeStateWitnessRequest,
    ) -> Result<(), Error> {
        let DistributeStateWitnessRequest {
            state_witness,
            contract_updates: ContractUpdates { contract_accesses, contract_deploys },
            main_transition_shard_id,
        } = msg;

        let _span = tracing::debug_span!(
            target: "client",
            "distribute_chunk_state_witness",
            chunk_hash=?state_witness.chunk_header().chunk_hash(),
            height=state_witness.chunk_header().height_created(),
            shard_id=%state_witness.chunk_header().shard_id(),
            tag_block_production=true,
        )
        .entered();

        // We send the state-witness and contract-updates in the following order:
        // 1. We send the hashes of the contract code accessed (if contract code is excluded from witness and any contracts are called)
        //    before the state witness in order to allow validators to check and request missing contract code, while waiting for witness parts.
        // 2. We send the state witness parts to witness-part owners.
        // 3. We send the contract deploys parts to other validators (that do not validate the witness in this turn). This is lower priority
        //    since the newly-deployed contracts will be needed by other validators in later turns.

        let signer = self.my_validator_signer()?;
        let key = state_witness.chunk_production_key();
        let chunk_validators = self
            .epoch_manager
            .get_chunk_validator_assignments(&key.epoch_id, key.shard_id, key.height_created)
            .expect("Chunk validators must be defined")
            .ordered_chunk_validators();

        let protocol_version = self.epoch_manager.get_epoch_protocol_version(&key.epoch_id)?;
        // Parent and grandparent anchor for V2 messages. The producer has already
        // processed the parent, since it built this chunk on top of it, so the anchor
        // lookup will not miss. We compute them once here and share them with the
        // contract-accesses and contract-deploys messages and the witness parts below.
        let prev_block_hash = *state_witness.chunk_header().prev_block_hash();
        let prev_prev_block_hash =
            self.epoch_manager.grandparent_anchor(&prev_block_hash)?.unwrap_or_default();

        if !contract_accesses.is_empty() {
            self.send_contract_accesses_to_chunk_validators(
                key.clone(),
                contract_accesses,
                MainTransitionKey {
                    block_hash: state_witness.main_state_transition().block_hash,
                    shard_id: main_transition_shard_id,
                },
                prev_block_hash,
                prev_prev_block_hash,
                &chunk_validators,
                protocol_version,
                &signer,
            );
        }

        // Move witness compression, encoding and distribution to the witness_creation_spawner
        // to avoid blocking the actor thread
        let encoder = self.witness_encoders.entry(chunk_validators.len());
        let network_adapter = self.network_adapter.clone();
        let state_witness_tracker = self.state_witness_tracker.clone();

        self.witness_creation_spawner.spawn("compress_and_distribute_witness", move || {
            if let Err(err) = Self::compress_and_distribute_witness(
                state_witness,
                prev_prev_block_hash,
                chunk_validators,
                (*signer).clone(),
                network_adapter,
                state_witness_tracker,
                encoder,
                protocol_version,
            ) {
                tracing::error!(target: "client", ?err, "failed to compress and distribute chunk state witness");
            }
        });

        if !contract_deploys.is_empty() {
            self.send_chunk_contract_deploys_parts(
                key,
                contract_deploys,
                prev_block_hash,
                prev_prev_block_hash,
                protocol_version,
            )?;
        }
        Ok(())
    }

    fn compress_and_distribute_witness(
        state_witness: ChunkStateWitness,
        prev_prev_block_hash: CryptoHash,
        chunk_validators: Vec<AccountId>,
        signer: ValidatorSigner,
        network_adapter: PeerManagerAdapter,
        state_witness_tracker: Arc<Mutex<ChunkStateWitnessTracker>>,
        encoder: Arc<ReedSolomonEncoder>,
        protocol_version: ProtocolVersion,
    ) -> Result<(), Error> {
        let witness_bytes = compress_witness(&state_witness)?;

        Self::send_state_witness_parts(
            encoder,
            *state_witness.epoch_id(),
            state_witness.chunk_header(),
            prev_prev_block_hash,
            witness_bytes,
            &chunk_validators,
            &signer,
            &network_adapter,
            &state_witness_tracker,
            protocol_version,
        );

        Ok(())
    }

    fn generate_contract_deploys_parts(
        &mut self,
        key: &ChunkProductionKey,
        deploys: ChunkContractDeploys,
        prev_block_hash: CryptoHash,
        prev_prev_block_hash: CryptoHash,
        protocol_version: ProtocolVersion,
    ) -> Result<Vec<(AccountId, PartialEncodedContractDeploys)>, Error> {
        let part_owners = self.ordered_contract_deploys_part_owners(key)?;
        // Note that target validators do not include the chunk producers, and thus in some case
        // (eg. tests or small networks) there may be no other validators to send the new contracts to.
        if part_owners.is_empty() {
            return Ok(vec![]);
        }

        let encoder = self.contract_deploys_encoder(part_owners.len());
        let (parts, encoded_length) = encoder.encode(&deploys);
        let signer = self.my_validator_signer()?;

        Ok(part_owners
            .into_par_iter()
            .zip_eq(parts)
            .enumerate()
            .map(|(part_ord, (validator, part))| {
                let partial_deploys = PartialEncodedContractDeploys::new(
                    key.clone(),
                    PartialEncodedContractDeploysPart {
                        part_ord,
                        data: part.unwrap(),
                        encoded_length,
                    },
                    prev_block_hash,
                    prev_prev_block_hash,
                    &signer,
                    protocol_version,
                );
                (validator, partial_deploys)
            })
            .collect())
    }

    // Break the state witness into parts and send each part to the corresponding chunk validator owner.
    // The chunk validator owner will then forward the part to all other chunk validators.
    // Each chunk validator would collect the parts and reconstruct the state witness.
    fn send_state_witness_parts(
        encoder: Arc<ReedSolomonEncoder>,
        epoch_id: EpochId,
        chunk_header: &ShardChunkHeader,
        prev_prev_block_hash: CryptoHash,
        witness_bytes: EncodedChunkStateWitness,
        chunk_validators: &[AccountId],
        signer: &ValidatorSigner,
        network_adapter: &PeerManagerAdapter,
        state_witness_tracker: &Arc<Mutex<ChunkStateWitnessTracker>>,
        protocol_version: ProtocolVersion,
    ) {
        let _span = tracing::trace_span!(
            target: "client",
            "send_state_witness_parts",
            chunk_hash = ?chunk_header.chunk_hash(),
            height = %chunk_header.height_created(),
            shard_id = %chunk_header.shard_id(),
            tag_witness_distribution = true,
        )
        .entered();

        // Capture these values first, as the sources are consumed before calling record_witness_sent.
        let chunk_hash = chunk_header.chunk_hash();
        let witness_size_in_bytes = witness_bytes.size_bytes();

        // Record time taken to encode the state witness parts.
        let shard_id_label = chunk_header.shard_id().to_string();
        let encode_timer = metrics::PARTIAL_WITNESS_ENCODE_TIME
            .with_label_values(&[shard_id_label.as_str()])
            .start_timer();
        let validator_witness_tuple = generate_state_witness_parts(
            encoder,
            epoch_id,
            chunk_header,
            prev_prev_block_hash,
            witness_bytes,
            chunk_validators,
            signer,
            protocol_version,
        );
        encode_timer.observe_duration();

        // One emit per (validator, part); all parts in a distribution share one wire version.
        if let Some((_, first)) = validator_witness_tuple.first() {
            metrics::PARTIAL_WITNESS_PART_MESSAGES_EMITTED_TOTAL
                .with_label_values(&[shard_id_label.as_str(), first.version_label()])
                .inc_by(validator_witness_tuple.len() as u64);
        }

        // Record the witness in order to match the incoming acks for measuring round-trip times.
        // See process_chunk_state_witness_ack for the handling of the ack messages.
        state_witness_tracker.lock().record_witness_sent(
            chunk_hash.clone(),
            witness_size_in_bytes,
            validator_witness_tuple.len(),
        );

        // Send the parts to the corresponding chunk validator owners.
        network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
            NetworkRequests::PartialEncodedStateWitness(validator_witness_tuple),
        ));
    }

    /// Function to handle receiving partial_encoded_state_witness message from chunk producer.
    pub(super) fn handle_partial_encoded_state_witness(
        &self,
        partial_witness: VersionedPartialEncodedStateWitness,
    ) -> Result<(), Error> {
        let _span = tracing::trace_span!(
            target: "client",
            "handle_partial_encoded_state_witness",
            height = partial_witness.chunk_production_key().height_created,
            shard_id = %partial_witness.chunk_production_key().shard_id,
            part_ord = partial_witness.part_ord(),
            tag_witness_distribution = true,
        )
        .entered();
        tracing::trace!(target: "client", ?partial_witness, "received partial encoded state witness");

        let ChunkProductionKey { shard_id, epoch_id, height_created } =
            partial_witness.chunk_production_key();

        let shard_id_label =
            metrics::shard_id_metric_label(self.epoch_manager.as_ref(), &epoch_id, shard_id);
        metrics::PARTIAL_WITNESS_PART_MESSAGES_RECEIVED_TOTAL
            .with_label_values(&[shard_id_label.as_str(), partial_witness.version_label()])
            .inc();

        let version = self.epoch_manager.get_epoch_protocol_version(&epoch_id).ok();
        if witness_version_mismatch(version, &partial_witness) {
            tracing::debug!(
                target: "client",
                ?epoch_id,
                version = partial_witness.version_label(),
                "dropping partial witness: version gate",
            );
            return Ok(());
        }

        let signer = self.my_validator_signer()?;
        let validator_account_id = signer.validator_id().clone();
        let epoch_manager = self.epoch_manager.clone();
        let runtime_adapter = self.runtime.clone();

        // V1 resolves via the epoch sampler; V2/V3 via the signed grandparent anchor, reliably
        // processed even when the part races its parent. V3 shares V2's producer-resolution path
        // (it differs only in the signing scheme). Unresolvable anchor (unprocessed, or missing
        // DB row) => drop; an unprocessed anchor means the node is 2+ blocks behind.
        let chunk_producer_info = match &partial_witness {
            VersionedPartialEncodedStateWitness::V1(_) => {
                self.epoch_manager.get_chunk_producer_info(&ChunkProductionKey {
                    epoch_id,
                    height_created,
                    shard_id,
                })
            }
            VersionedPartialEncodedStateWitness::V2(_)
            | VersionedPartialEncodedStateWitness::V3(_) => {
                self.epoch_manager.get_chunk_producer_info_anchored(
                    partial_witness.prev_prev_block_hash(),
                    &epoch_id,
                    height_created,
                    shard_id,
                )
            }
        };
        let chunk_producer = match chunk_producer_info {
            Ok(info) => info.take_account_id(),
            Err(err @ (EpochError::ChunkProducerNotInDB(_, _) | EpochError::MissingBlock(_)))
                if partial_witness.prev_prev_block_hash().is_some() =>
            {
                tracing::debug!(
                    target: "client",
                    ?err,
                    chunk_production_key = ?partial_witness.chunk_production_key(),
                    "dropping partial witness: anchor not resolvable, node is behind",
                );
                return Ok(());
            }
            Err(err) => return Err(err.into()),
        };

        let ordered_chunk_validators = self
            .epoch_manager
            .get_chunk_validator_assignments(&epoch_id, shard_id, height_created)?
            .ordered_chunk_validators();
        // `generate_state_witness_parts` assigns part `i` to `ordered_chunk_validators[i]`, so
        // this is the ordinal of the part we are the designated owner of
        let my_part_ord = ordered_chunk_validators
            .iter()
            .position(|validator| validator == &validator_account_id);
        // Forward witness part to chunk validators except the validator that produced the chunk and witness.
        let target_chunk_validators = ordered_chunk_validators
            .into_iter()
            .filter(|validator| validator != &chunk_producer)
            .collect_vec();

        let network_adapter = self.network_adapter.clone();
        let partial_witness_tracker = self.partial_witness_tracker.clone();

        self.partial_witness_spawner.spawn("handle_partial_encoded_state_witness", move || {
            // Validate the partial encoded state witness and forward the part to all the chunk validators.
            match validate_partial_encoded_state_witness(
                epoch_manager.as_ref(),
                &partial_witness,
                &validator_account_id,
                runtime_adapter.store(),
            ) {
                Ok(ChunkRelevance::Relevant) => {
                    // Only the part's designated owner re-broadcasts it. Producer-signed parts for
                    // other ordinals are still valid and worth storing, but forwarding them would
                    // let a single injected message fan out across the whole validator set.
                    if my_part_ord == Some(partial_witness.part_ord()) {
                        // Forward to other validators (excluding ourselves to avoid duplicate processing).
                        let other_validators: Vec<_> = target_chunk_validators
                            .into_iter()
                            .filter(|validator| validator != &validator_account_id)
                            .collect();

                        if !other_validators.is_empty() {
                            network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                                NetworkRequests::PartialEncodedStateWitnessForward(
                                    other_validators,
                                    partial_witness.clone(),
                                ),
                            ));
                        }
                    } else {
                        tracing::debug!(
                            target: "client",
                            chunk_production_key = ?partial_witness.chunk_production_key(),
                            part_ord = partial_witness.part_ord(),
                            ?my_part_ord,
                            "not forwarding partial witness part we do not own",
                        );
                    }
                    // Store the part locally (as part owner) to avoid need for self-forwarding.
                    if let Err(err) = partial_witness_tracker.store_partial_encoded_state_witness(partial_witness) {
                        tracing::error!(target: "client", ?err, "failed to store partial encoded state witness");
                    }
                }
                Ok(_) => {
                    tracing::debug!(
                        target: "client",
                        chunk_production_key = ?partial_witness.chunk_production_key(),
                        "received irrelevant partial encoded state witness",
                    );
                }
                // Node behind: no retransmit. The chunk recovers via the orphan-witness
                // path or the producer's endorsement quorum without us.
                Err(Error::DBNotFoundErr(_)) => {
                    tracing::debug!(
                        target: "client",
                        chunk_production_key = ?partial_witness.chunk_production_key(),
                        "dropping partial witness: chain data not yet available",
                    );
                }
                Err(err) => {
                    // TODO: ban sending peer
                    tracing::debug!(
                        target: "client",
                        chunk_production_key = ?partial_witness.chunk_production_key(),
                        ?err,
                        "received invalid partial encoded state witness"
                    );
                }
            }
        });

        Ok(())
    }

    /// Function to handle receiving partial_encoded_state_witness_forward message from chunk producer.
    pub(super) fn handle_partial_encoded_state_witness_forward(
        &self,
        partial_witness: VersionedPartialEncodedStateWitness,
    ) -> Result<(), Error> {
        let _span = tracing::trace_span!(
            target: "client",
            "handle_partial_encoded_state_witness_forward",
            height = partial_witness.chunk_production_key().height_created,
            shard_id = %partial_witness.chunk_production_key().shard_id,
            part_ord = partial_witness.part_ord(),
            tag_witness_distribution = true,
        )
        .entered();
        tracing::trace!(target: "client", ?partial_witness, "received partial encoded state witness forward message");

        {
            let ChunkProductionKey { shard_id, epoch_id, .. } =
                partial_witness.chunk_production_key();

            let shard_id_label =
                metrics::shard_id_metric_label(self.epoch_manager.as_ref(), &epoch_id, shard_id);
            metrics::PARTIAL_WITNESS_PART_MESSAGES_RECEIVED_TOTAL
                .with_label_values(&[shard_id_label.as_str(), partial_witness.version_label()])
                .inc();

            let version = self.epoch_manager.get_epoch_protocol_version(&epoch_id).ok();
            if witness_version_mismatch(version, &partial_witness) {
                tracing::debug!(
                    target: "client",
                    ?epoch_id,
                    version = partial_witness.version_label(),
                    "dropping forwarded partial witness: version gate",
                );
                return Ok(());
            }
        }

        let signer = self.my_validator_signer()?;
        let validator_account_id = signer.validator_id().clone();
        let partial_witness_tracker = self.partial_witness_tracker.clone();
        let epoch_manager = self.epoch_manager.clone();
        let runtime_adapter = self.runtime.clone();
        self.partial_witness_spawner.spawn(
            "handle_partial_encoded_state_witness_forward",
            move || {
                // Validate the partial encoded state witness and store the partial encoded state witness.
                match validate_partial_encoded_state_witness(
                    epoch_manager.as_ref(),
                    &partial_witness,
                    &validator_account_id,
                    runtime_adapter.store(),
                ) {
                    Ok(ChunkRelevance::Relevant) => {
                        if let Err(err) = partial_witness_tracker.store_partial_encoded_state_witness(partial_witness) {
                            tracing::error!(target: "client", ?err, "failed to store partial encoded state witness");
                        }
                    }
                    Ok(_) => {
                        tracing::debug!(
                            target: "client",
                            chunk_production_key = ?partial_witness.chunk_production_key(),
                            "received irrelevant partial encoded state witness",
                        );
                    }
                    // Producer or epoch data not yet available locally (node behind).
                    // No retransmit; we catch up via block sync, not witness parts.
                    Err(Error::DBNotFoundErr(_)) => {
                        tracing::debug!(
                            target: "client",
                            chunk_production_key = ?partial_witness.chunk_production_key(),
                            "dropping forwarded partial witness: chain data not yet available",
                        );
                    }
                    // A node lagging on headers cannot resolve the signed epoch, so this is
                    // indistinguishable from a forged epoch: drop either way.
                    Err(Error::EpochOutOfBounds(_))
                        if partial_witness
                            .prev_block_hash()
                            .is_some_and(|prev| epoch_manager.get_block_info(prev).is_err()) =>
                    {
                        tracing::debug!(
                            target: "client",
                            chunk_production_key = ?partial_witness.chunk_production_key(),
                            "dropping forwarded partial witness: signed epoch not resolvable",
                        );
                    }
                    Err(err) => {
                        // TODO: ban sending peer
                        tracing::debug!(
                            target: "client",
                            chunk_production_key = ?partial_witness.chunk_production_key(),
                            ?err,
                            "received invalid partial encoded state witness"
                        );
                    }
                }
            },
        );

        Ok(())
    }

    /// Handles partial contract deploy message received from a peer.
    ///
    /// This message may belong to one of two steps of distributing contract code. In the first step the code is compressed
    /// and encoded into parts using Reed Solomon encoding and each part is sent to one of the validators (part owner).
    /// See `send_chunk_contract_deploys_parts` for the code implementing this. In the second step each validator (part-owner)
    /// forwards the part it receives to other validators.
    pub(super) fn handle_partial_encoded_contract_deploys(
        &mut self,
        partial_deploys: PartialEncodedContractDeploys,
    ) -> Result<(), Error> {
        tracing::trace!(target: "client", ?partial_deploys, "received partial encoded contract deploys");
        let deploys_msg_version = match &partial_deploys {
            PartialEncodedContractDeploys::V1(_) => MessageVersion::V1,
            PartialEncodedContractDeploys::V2(_) => MessageVersion::V2,
        };
        if self.should_drop_for_version(
            &partial_deploys.chunk_production_key(),
            deploys_msg_version,
            "partial encoded contract deploys",
        ) {
            return Ok(());
        }
        match validate_partial_encoded_contract_deploys(
            self.epoch_manager.as_ref(),
            &partial_deploys,
            self.runtime.store(),
        ) {
            Ok(relevance) if relevance.is_relevant() => {}
            Ok(_) => return Ok(()),
            // The anchor is not processed yet (V2), which means this node is two or
            // more blocks behind. Drop it quietly, the same as the witness path; the
            // chunk recovers without our help.
            Err(Error::DBNotFoundErr(_)) => {
                tracing::debug!(
                    target: "client",
                    key = ?partial_deploys.chunk_production_key(),
                    "dropping partial encoded contract deploys: chain data not yet available",
                );
                return Ok(());
            }
            // A node lagging on headers cannot resolve the signed epoch when the parent
            // block is also missing, so this is node-behind, not a forged epoch (which
            // would have a known parent and still surface below). Drop quietly.
            Err(Error::EpochOutOfBounds(_))
                if partial_deploys
                    .prev_block_hash()
                    .is_some_and(|prev| self.epoch_manager.get_block_info(prev).is_err()) =>
            {
                tracing::debug!(
                    target: "client",
                    key = ?partial_deploys.chunk_production_key(),
                    "dropping partial encoded contract deploys: signed epoch not resolvable",
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        }
        if self.partial_deploys_tracker.already_processed(&partial_deploys) {
            return Ok(());
        }
        let key = partial_deploys.chunk_production_key().clone();
        let part_owners = self.ordered_contract_deploys_part_owners(&key)?;
        if part_owners.is_empty() {
            // Note that target validators do not include the chunk producers, and thus in some case
            // (eg. tests or small networks) there may be no other validators to send the new contracts to.
            // In such case, the message we are handling here should not be sent in the first place,
            // unless there is a bug or adversarial behavior that sends the message.
            debug_assert!(false, "No target validators, we must not receive this message");
            return Ok(());
        }

        // Forward to other validators if the part received is my part
        let signer = self.my_validator_signer()?;
        let my_account_id = signer.validator_id();
        let Some(my_part_ord) = part_owners.iter().position(|validator| validator == my_account_id)
        else {
            tracing::debug!(
                target: "client",
                ?key,
                "validator is not a part of contract deploys distribution"
            );
            return Ok(());
        };
        if partial_deploys.part().part_ord == my_part_ord {
            let validators = self.ordered_contract_deploys_validators(&key)?;
            let other_validators = validators
                .iter()
                .filter(|&validator| validator != my_account_id)
                .cloned()
                .collect_vec();
            if !other_validators.is_empty() {
                self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                    NetworkRequests::PartialEncodedContractDeploys(
                        other_validators,
                        partial_deploys.clone(),
                    ),
                ));
            }
        }

        // Store part
        let encoder = self.contract_deploys_encoder(part_owners.len());
        if let Some(deploys) = self
            .partial_deploys_tracker
            .store_partial_encoded_contract_deploys(partial_deploys, encoder)
        {
            let contracts = match deploys.decompress_contracts() {
                Ok(contracts) => contracts,
                Err(err) => {
                    tracing::debug!(
                        target: "client",
                        ?err,
                        ?key,
                        "failed to decompress deployed contracts"
                    );
                    return Ok(());
                }
            };
            let contract_codes = contracts.into_iter().map(|contract| contract.into()).collect();
            let runtime = self.runtime.clone();
            self.compile_contracts_spawner.spawn("precompile_deployed_contracts", move || {
                if let Err(err) = runtime.precompile_contracts(&key.epoch_id, contract_codes) {
                    tracing::debug!(
                        target: "client",
                        ?err,
                        ?key,
                        "failed to precompile deployed contracts"
                    );
                }
            });
        }

        Ok(())
    }

    /// Handles the state witness ack message from the chunk validator.
    /// It computes the round-trip time between sending the state witness and receiving
    /// the ack message and updates the corresponding metric with it.
    /// Currently we do not raise an error for handling of witness-ack messages,
    /// as it is used only for tracking some networking metrics.
    fn handle_chunk_state_witness_ack(&self, witness_ack: ChunkStateWitnessAck) {
        self.state_witness_tracker.lock().on_witness_ack_received(witness_ack);
    }

    /// Drop a contract-distribution message whose wire version is wrong for its epoch: a V2
    /// message before EarlyKickout is active, or a V1 message at or after it. Checked here
    /// because the anchored resolver ignores the anchor when the feature is off, so acceptance
    /// must be gated by protocol version, the same as the witness path. Returns whether it was
    /// dropped. `message_type` labels the log.
    fn should_drop_for_version(
        &self,
        key: &ChunkProductionKey,
        msg_version: MessageVersion,
        message_type: &str,
    ) -> bool {
        let version = self.epoch_manager.get_epoch_protocol_version(&key.epoch_id).ok();
        if version_mismatch(version, msg_version) {
            tracing::debug!(target: "client", ?key, message_type, "dropping message: version gate");
            return true;
        }
        false
    }

    /// Handles contract code accesses message from chunk producer.
    /// This is sent in parallel to a chunk state witness and contains the hashes
    /// of the contract code accessed when applying the previous chunk of the witness.
    pub(super) fn handle_chunk_contract_accesses(
        &self,
        accesses: ChunkContractAccesses,
    ) -> Result<(), Error> {
        let accesses_msg_version = match &accesses {
            ChunkContractAccesses::V1(_) => MessageVersion::V1,
            ChunkContractAccesses::V2(_) => MessageVersion::V2,
            ChunkContractAccesses::V3(_) => MessageVersion::V3,
        };
        if self.should_drop_for_version(
            &accesses.chunk_production_key(),
            accesses_msg_version,
            "chunk contract accesses",
        ) {
            return Ok(());
        }

        let signer = self.my_validator_signer()?;
        match validate_chunk_contract_accesses(
            self.epoch_manager.as_ref(),
            &accesses,
            &signer,
            self.runtime.store(),
        ) {
            Ok(relevance) if relevance.is_relevant() => {}
            Ok(_) => return Ok(()),
            // The anchor is not processed yet (V2), which means this node is two or
            // more blocks behind. Drop it quietly, the same as the witness path; the
            // chunk recovers without our help.
            Err(Error::DBNotFoundErr(_)) => {
                tracing::debug!(
                    target: "client",
                    key = ?accesses.chunk_production_key(),
                    "dropping chunk contract accesses: chain data not yet available",
                );
                return Ok(());
            }
            // A node lagging on headers cannot resolve the signed epoch when the parent
            // block is also missing, so this is node-behind, not a forged epoch (which
            // would have a known parent and still surface below). Drop quietly.
            Err(Error::EpochOutOfBounds(_))
                if accesses
                    .prev_block_hash()
                    .is_some_and(|prev| self.epoch_manager.get_block_info(prev).is_err()) =>
            {
                tracing::debug!(
                    target: "client",
                    key = ?accesses.chunk_production_key(),
                    "dropping chunk contract accesses: signed epoch not resolvable",
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        }
        let key = accesses.chunk_production_key();
        let missing_contract_hashes = self.get_missing_contract_hashes(&accesses)?;
        if missing_contract_hashes.is_empty() {
            return Ok(());
        }
        self.partial_witness_tracker.store_accessed_contract_hashes(
            key.clone(),
            accesses.prev_prev_block_hash(),
            missing_contract_hashes.clone(),
        )?;
        let random_chunk_producer = {
            let mut chunk_producers = self
                .epoch_manager
                .get_epoch_chunk_producers_for_shard(&key.epoch_id, key.shard_id)?;
            chunk_producers.swap_remove(rand::thread_rng().gen_range(0..chunk_producers.len()))
        };
        let request = ContractCodeRequest::new(
            key.clone(),
            missing_contract_hashes,
            accesses.main_transition().clone(),
            &signer,
        );
        self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
            NetworkRequests::ContractCodeRequest(random_chunk_producer, request),
        ));
        Ok(())
    }

    /// Hashes of accessed contracts missing from the compiled contract cache, checked under the
    /// runtime config of the main transition block's epoch.
    pub(super) fn get_missing_contract_hashes(
        &self,
        accesses: &ChunkContractAccesses,
    ) -> Result<HashSet<CodeHash>, Error> {
        let main_transition_block_hash = &accesses.main_transition().block_hash;
        let epoch_id = match self.epoch_manager.get_epoch_id(main_transition_block_hash) {
            Ok(epoch_id) => epoch_id,
            // A chunk validator might not have processed the main transition block yet.
            // Handle it depending on the ChunkContractAccesses version.
            Err(EpochError::MissingBlock(_)) => match accesses {
                // V1 is emitted only below EarlyKickout, where the wasm config does not change
                // across epochs, so the chunk's own epoch has the main transition's config.
                ChunkContractAccesses::V1(_) => accesses.chunk_production_key().epoch_id,
                // V2/V3 passed the anchor check, so the prev prev block is processed. An unknown
                // main transition block can then only be the chunk's parent, whose epoch we get
                // from the prev prev block. V3 shares this path (it differs only in the signing
                // scheme).
                ChunkContractAccesses::V2(_) | ChunkContractAccesses::V3(_) => {
                    let prev_block_hash = accesses.prev_block_hash().unwrap();
                    if main_transition_block_hash != prev_block_hash {
                        return Err(Error::Other(format!(
                            "main transition block {main_transition_block_hash} is unknown and not the chunk's parent {prev_block_hash}"
                        )));
                    }
                    self.epoch_manager
                        .get_epoch_id_from_prev_block(accesses.prev_prev_block_hash().unwrap())?
                }
            },
            Err(err) => return Err(err.into()),
        };
        let runtime_config = self
            .runtime
            .get_runtime_config(self.epoch_manager.get_epoch_protocol_version(&epoch_id)?);
        let contracts_cache = self.runtime.compiled_contract_cache();
        Ok(accesses
            .contracts()
            .iter()
            .filter(|&hash| {
                !contracts_cache_contains_contract(contracts_cache, hash, &runtime_config)
            })
            .cloned()
            .collect())
    }

    /// Sends the contract accesses to the same chunk validators
    /// (except for the chunk producers that track the same shard),
    /// which will receive the state witness for the new chunk.
    fn send_contract_accesses_to_chunk_validators(
        &self,
        key: ChunkProductionKey,
        contract_accesses: HashSet<CodeHash>,
        main_transition: MainTransitionKey,
        prev_block_hash: CryptoHash,
        prev_prev_block_hash: CryptoHash,
        chunk_validators: &[AccountId],
        protocol_version: ProtocolVersion,
        my_signer: &ValidatorSigner,
    ) {
        let chunk_producers: HashSet<AccountId> = self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(&key.epoch_id, key.shard_id)
            .expect("Chunk producers must be defined")
            .into_iter()
            .collect();

        // Exclude chunk producers that track the same shard from the target list, since they track the state that contains the respective code.
        let target_chunk_validators = chunk_validators
            .iter()
            .filter(|validator| !chunk_producers.contains(*validator))
            .cloned()
            .collect();
        self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
            NetworkRequests::ChunkContractAccesses(
                target_chunk_validators,
                ChunkContractAccesses::new(
                    key,
                    contract_accesses,
                    main_transition,
                    prev_block_hash,
                    prev_prev_block_hash,
                    my_signer,
                    protocol_version,
                ),
            ),
        ));
    }

    /// Retrieves the code for the given contract hashes and distributes them to validator in parts.
    ///
    /// This implements the first step of distributing contract code to validators where the contract codes
    /// are compressed and encoded into parts using Reed Solomon encoding, and then each part is sent to
    /// one of the validators (part-owner). Second step of the distribution, where each validator (part-owner)
    /// forwards the part it receives is implemented in `handle_partial_encoded_contract_deploys`.
    fn send_chunk_contract_deploys_parts(
        &mut self,
        key: ChunkProductionKey,
        contract_codes: Vec<ContractCode>,
        prev_block_hash: CryptoHash,
        prev_prev_block_hash: CryptoHash,
        protocol_version: ProtocolVersion,
    ) -> Result<(), Error> {
        let contracts = contract_codes.into_iter().map(|contract| contract.into()).collect();
        let compressed_deploys = ChunkContractDeploys::compress_contracts(&contracts)?;
        let validator_parts = self.generate_contract_deploys_parts(
            &key,
            compressed_deploys,
            prev_block_hash,
            prev_prev_block_hash,
            protocol_version,
        )?;
        for (part_owner, deploys_part) in validator_parts {
            self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                NetworkRequests::PartialEncodedContractDeploys(vec![part_owner], deploys_part),
            ));
        }
        Ok(())
    }

    /// Derives the `MainTransitionKey` for a `ChunkProductionKey` from chain state,
    /// mirroring `collect_state_transition_data()` in `state_witness.rs`:
    /// 1. Walk back from HEAD to the block at `height_created - 1` (the prev block).
    /// 2. Read the prev chunk header for the shard from that block.
    /// 3. Walk back to the block where that chunk was included, tracking shard_id
    ///    changes due to resharding.
    /// 4. Return the `MainTransitionKey` at that point.
    ///
    /// Returns `Ok(None)` when the chain data is not yet available.
    fn derive_main_transition_key(
        &self,
        key: &ChunkProductionKey,
    ) -> Result<Option<MainTransitionKey>, Error> {
        let chain_store = ChainStoreAdapter::new(self.runtime.store().clone());

        let target_height = key
            .height_created
            .checked_sub(1)
            .ok_or_else(|| Error::Other("height_created is 0".to_owned()))?;

        let Ok(head) = chain_store.head() else {
            return Ok(None);
        };
        if head.height < target_height {
            return Ok(None);
        }

        // Walk back from HEAD to the canonical block at target_height (fork-safe via prev_hash;
        // bounded by the finality gap, typically ~2-3 blocks).
        let mut current_hash = head.last_block_hash;
        loop {
            let header = chain_store.get_block_header(&current_hash)?;
            if header.height() == target_height {
                break;
            }
            if header.height() <= target_height {
                // Walked past target_height: prev block was on a non-canonical fork.
                return Ok(None);
            }
            current_hash = *header.prev_hash();
        }
        let prev_block_hash = current_hash;

        // Block body may not be available yet even when the header is.
        let Ok(prev_block) = chain_store.get_block(&prev_block_hash) else {
            return Ok(None);
        };

        let prev_chunk_header =
            self.epoch_manager.get_prev_chunk_header(&prev_block, key.shard_id)?;
        let prev_chunk_height_included = prev_chunk_header.height_included();

        // Walk back to the block where the prev chunk was included, tracking shard_id
        // changes due to resharding (mirrors collect_state_transition_data).
        let mut current_block_hash = prev_block_hash;
        let mut next_shard_id = key.shard_id;
        loop {
            let header = chain_store.get_block_header(&current_block_hash)?;
            if header.height() < prev_chunk_height_included {
                return Err(Error::Other(format!(
                    "derive_main_transition_key walked past target height {} to {}",
                    prev_chunk_height_included,
                    header.height(),
                )));
            }

            let current_shard_id = self
                .epoch_manager
                .get_prev_shard_id_from_prev_hash(&current_block_hash, next_shard_id)?
                .1;
            next_shard_id = current_shard_id;

            if header.height() == prev_chunk_height_included {
                break;
            }
            current_block_hash = *header.prev_hash();
        }

        Ok(Some(MainTransitionKey { block_hash: current_block_hash, shard_id: next_shard_id }))
    }

    /// Handles contract code requests message from chunk validators.
    /// As response to this message, sends the contract code requested to
    /// the requesting chunk validator for the given hashes of the contract code.
    fn handle_contract_code_request(&mut self, request: ContractCodeRequest) -> Result<(), Error> {
        if !validate_contract_code_request(
            self.epoch_manager.as_ref(),
            &request,
            self.runtime.store(),
        )?
        .is_relevant()
        {
            return Ok(());
        }

        let key = request.chunk_production_key();
        let processed_requests_key = (key.clone(), request.requester().clone());
        if self.processed_contract_code_requests.contains(&processed_requests_key) {
            tracing::debug!(
                target: "client",
                ?processed_requests_key,
                "contract code request from this account was already processed"
            );
            return Ok(());
        }
        self.processed_contract_code_requests.push(processed_requests_key, ());

        let _timer = near_chain::stateless_validation::metrics::PROCESS_CONTRACT_CODE_REQUEST_TIME
            .with_label_values(&[&key.shard_id.to_string()])
            .start_timer();

        let main_transition_key = match self.derive_main_transition_key(key)? {
            Some(derived) => {
                if derived != *request.main_transition() {
                    return Ok(());
                }
                derived
            }
            None => return Ok(()),
        };
        let Some(transition_data) = self.runtime.store().get_ser::<StoredChunkStateTransitionData>(
            DBCol::StateTransitionData,
            &near_primitives::utils::get_block_shard_id(
                &main_transition_key.block_hash,
                main_transition_key.shard_id,
            ),
        ) else {
            tracing::debug!(
                target: "client",
                ?key,
                ?main_transition_key,
                "missing state transition data"
            );
            return Ok(());
        };
        let valid_accesses: HashSet<CodeHash> =
            transition_data.contract_accesses().iter().cloned().collect();

        let storage = TrieDBStorage::new(
            TrieStoreAdapter::new(self.runtime.store().clone()),
            shard_id_to_uid(
                self.epoch_manager.as_ref(),
                main_transition_key.shard_id,
                &self.epoch_manager.get_epoch_id(&main_transition_key.block_hash)?,
            )?,
        );
        let mut contracts = BoundedContractCodes::default();
        for contract_hash in request.contracts() {
            if !valid_accesses.contains(contract_hash) {
                tracing::debug!(
                    target: "client",
                    ?key,
                    ?contract_hash,
                    "requested contract code was not accessed when applying the chunk"
                );
                return Ok(());
            }
            match storage.retrieve_raw_bytes(&contract_hash.0) {
                Ok(bytes) => {
                    // Bounds what one request can make us send; the requester gives up on a set
                    // past this anyway.
                    if !contracts.push(CodeBytes(bytes)) {
                        tracing::debug!(
                            target: "client",
                            ?key,
                            requester = ?request.requester(),
                            total_size = contracts.total_size(),
                            "requested contract code exceeds the per-request cap, not serving"
                        );
                        return Ok(());
                    }
                }
                Err(StorageError::MissingTrieValue(_)) => {
                    tracing::debug!(
                        target: "client",
                        ?contract_hash,
                        chunk_production_key = ?key,
                        "requested contract hash is not present in the storage"
                    );
                    return Ok(());
                }
                Err(err) => return Err(err.into()),
            }
        }
        let signer = self.my_validator_signer()?;
        // The set may not fit one response; the requester reassembles the groups.
        for group in split_contracts_for_response(contracts.into_codes()) {
            let response = ContractCodeResponse::encode(key.clone(), &group, &signer)?;
            self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                NetworkRequests::ContractCodeResponse(request.requester().clone(), response),
            ));
        }
        Ok(())
    }

    /// Handles contract code responses message from chunk producer.
    fn handle_contract_code_response(&self, response: ContractCodeResponse) -> Result<(), Error> {
        if !validate_contract_code_response(
            self.epoch_manager.as_ref(),
            &response,
            self.runtime.store(),
        )?
        .is_relevant()
        {
            return Ok(());
        }
        let key = response.chunk_production_key().clone();
        let contracts = response.decompress_contracts()?;
        self.partial_witness_tracker.store_accessed_contract_codes(key, contracts)
    }

    fn my_validator_signer(&self) -> Result<Arc<ValidatorSigner>, Error> {
        self.my_signer.get().ok_or_else(|| Error::NotAValidator("not a validator".to_owned()))
    }

    fn contract_deploys_encoder(&mut self, validators_count: usize) -> Arc<ReedSolomonEncoder> {
        self.contract_deploys_encoders.entry(validators_count)
    }

    fn ordered_contract_deploys_part_owners(
        &self,
        key: &ChunkProductionKey,
    ) -> Result<Vec<AccountId>, Error> {
        let mut validators = self.ordered_contract_deploys_validators(key)?;
        validators.truncate(REED_SOLOMON_MAX_PARTS);
        Ok(validators)
    }

    fn ordered_contract_deploys_validators(
        &self,
        key: &ChunkProductionKey,
    ) -> Result<Vec<AccountId>, Error> {
        let chunk_producers = HashSet::<AccountId>::from_iter(
            self.epoch_manager.get_epoch_chunk_producers_for_shard(&key.epoch_id, key.shard_id)?,
        );
        let mut validators = self
            .epoch_manager
            .get_epoch_all_validators(&key.epoch_id)?
            .into_iter()
            .filter(|stake| !chunk_producers.contains(stake.account_id()))
            .map(|stake| stake.account_id().clone())
            .collect::<Vec<_>>();
        validators.sort();
        Ok(validators)
    }
}

// Function to generate the parts of the state witness and return them as a tuple of chunk_validator and part.
pub fn generate_state_witness_parts(
    encoder: Arc<ReedSolomonEncoder>,
    epoch_id: EpochId,
    chunk_header: &ShardChunkHeader,
    prev_prev_block_hash: CryptoHash,
    witness_bytes: EncodedChunkStateWitness,
    chunk_validators: &[AccountId],
    signer: &ValidatorSigner,
    protocol_version: ProtocolVersion,
) -> Vec<(AccountId, VersionedPartialEncodedStateWitness)> {
    let _span = tracing::trace_span!(
        target: "client",
        "generate_state_witness_parts",
        chunk_hash = ?chunk_header.chunk_hash(),
        height = %chunk_header.height_created(),
        shard_id = %chunk_header.shard_id(),
        chunk_validators_len = chunk_validators.len(),
        tag_witness_distribution = true,
    )
    .entered();

    // Break the state witness into parts using Reed Solomon encoding.
    let (parts, encoded_length) = encoder.encode(&witness_bytes);

    chunk_validators
        .par_iter()
        .zip_eq(parts)
        .enumerate()
        .map(|(part_ord, (chunk_validator, part))| {
            // It's fine to unwrap part here as we just constructed the parts above and we expect
            // all of them to be present.
            let partial_witness = VersionedPartialEncodedStateWitness::new(
                epoch_id,
                chunk_header.clone(),
                prev_prev_block_hash,
                part_ord,
                part.unwrap().into_vec(),
                encoded_length,
                signer,
                protocol_version,
            );
            (chunk_validator.clone(), partial_witness)
        })
        .collect()
}

pub fn compress_witness(witness: &ChunkStateWitness) -> Result<EncodedChunkStateWitness, Error> {
    let _span = tracing::trace_span!(
        target: "client",
        "compress_witness",
        chunk_hash = ?witness.chunk_header().chunk_hash(),
        height = %witness.chunk_header().height_created(),
        shard_id = %witness.chunk_header().shard_id(),
        tag_witness_distribution=true,
    )
    .entered();

    let shard_id_label = witness.chunk_header().shard_id().to_string();
    let encode_timer = near_chain::stateless_validation::metrics::CHUNK_STATE_WITNESS_ENCODE_TIME
        .with_label_values(&[shard_id_label.as_str()])
        .start_timer();
    let (witness_bytes, raw_witness_size) = EncodedChunkStateWitness::encode(witness)?;
    encode_timer.observe_duration();

    near_chain::stateless_validation::metrics::record_witness_size_metrics(
        raw_witness_size,
        witness_bytes.size_bytes(),
        witness,
    );
    Ok(witness_bytes)
}
