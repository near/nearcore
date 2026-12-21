use crate::spice::data_distributor_actor::{CodeNeedChange, SpiceContractCodeNeeds};
use crate::spice::data_distributor_wire::Authenticated;
use crate::spice::data_manager::ContractAccesses;
use crate::stateless_validation::contracts_cache_contains_contract;
use lru::LruCache;
use near_async::futures::{AsyncComputationSpawner, AsyncComputationSpawnerExt as _};
use near_async::messaging::{Handler, IntoSender as _, Sender};
use near_chain::spice::activation::{SpiceMessageGate, SpiceMessageKind};
use near_chain::spice::chunk_application::applies_chunk_itself;
use near_chain::spice::chunk_validation::{
    spice_pre_validate_chunk_state_witness, spice_validate_chunk_state_witness,
};
use near_chain::spice::core::SpiceCoreReader;
use near_chain::spice::core_writer_actor::{ExecutionResultEndorsed, ProcessedBlock};
use near_chain::types::RuntimeAdapter;
use near_chain::{ApplyChunksSpawner, Block, ChainGenesis, ChainStore, ChainStoreAccess, Error};
use near_chain_configs::MutableValidatorSigner;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::client::SpiceChunkEndorsementMessage;
use near_network::recv_permit::RecvMessagePermit;
use near_network::types::{NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest};
use near_o11y::span_wrapped_msg::SpanWrapped;
use near_primitives::block_header::BlockHeader;
use near_primitives::spice::chunk_endorsement::SpiceChunkEndorsement;
use near_primitives::spice::partial_data::CodeBlob;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::stateless_validation::contract_distribution::{
    CodeBytes, CodeHash, MAX_CONTRACTS_PER_REQUEST, MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE,
};
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{AccountId, BlockHeight, EpochId};
use near_primitives::types::{BlockExecutionResults, SpiceChunkId};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::PROTOCOL_VERSION;
use near_store::Store;
use near_store::adapter::StoreAdapter as _;
use pending_chunks::{Admission, PendingChunks, WaitingWitnesses};
use std::collections::{HashMap, HashSet};
use std::iter::repeat_n;
use std::mem;
use std::num::NonZeroUsize;
use std::sync::Arc;

mod boundary;
mod pending_chunks;

// Each pending chunk stores its uncompressed witness candidates plus uncompressed contracts.
// A chunk holds at most one candidate per producer of its shard, each bounded by
// MAX_UNCOMPRESSED_STATE_WITNESS_SIZE (64 MiB). The contract accesses list and each candidate take
// at most MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE (256 MiB) of contracts each, so a chunk
// with k candidates holds at most (k + 1) * 256 MiB of them. With honest producers, whose lists
// agree, one candidate per chunk, MAX_PENDING_CHUNKS * 320 MiB ≈ 7.5 GiB.
// On the other hand if the validator follows 8 shards this means 3 pending chunks per shard on
// average, so we do not want to drop below that.
// TODO(spice): add test covering the relationship between constants.
// TODO(spice-data-distribution): bound the bytes held, not the chunks.
pub(crate) const MAX_PENDING_CHUNKS: usize = 24;

pub struct SpiceChunkValidatorActor {
    chain_store: ChainStore,
    runtime_adapter: Arc<dyn RuntimeAdapter>,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    network_adapter: PeerManagerAdapter,

    validator_signer: MutableValidatorSigner,
    core_reader: SpiceCoreReader,
    core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
    contract_code_needs_sender: Sender<SpiceContractCodeNeeds>,
    myself_sender: Sender<SpiceChunkEndorsedByUs>,

    validation_spawner: Arc<dyn AsyncComputationSpawner>,

    /// Chunks this node may still endorse. A witness delivered to this node opens an entry, and so
    /// do accesses for a chunk this node is a designated validator of and does not apply itself.
    /// An entry leaves when its chunk is reported certified by a processed block, on our
    /// endorsement, once the final head passes it on a fork, or on LRU eviction. A chunk whose
    /// entry leaves no longer needs code.
    pending: PendingChunks,
    /// Chunks we endorsed, including those whose endorsement the core writer has not stored yet.
    endorsed: LruCache<SpiceChunkId, ()>,

    spice_gate: SpiceMessageGate,
}

/// A chunk's witness candidates and the contract code they need.
pub(super) struct PartialChunkData {
    /// The chunk's first accesses message; later ones are ignored.
    accesses: Accesses,
    /// Code received so far, delivered or taken from another pending chunk.
    code: HashMap<CodeHash, CodeBytes>,
    /// Candidates ready for validation, waiting for contract code.
    candidates: Vec<WitnessCandidate>,
}

/// The code a chunk's first accesses message lists.
enum Accesses {
    NotReceived,
    Listed(CodeList),
    /// The listed code went past its cap; none of it is wanted any more.
    Dropped,
}

/// Code one source of a chunk's needs lists and the compiled contract cache lacks, with the bytes
/// stored for it, at most `MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE`.
struct CodeList {
    listed: HashSet<CodeHash>,
    bytes_stored: u64,
}

impl CodeList {
    fn new(listed: HashSet<CodeHash>) -> Self {
        Self { listed, bytes_stored: 0 }
    }

    /// Counts `length` bytes of listed code toward the cap; `false`, counting nothing, if they
    /// would take the list past it.
    fn take(&mut self, length: u64) -> bool {
        let Some(total) = self
            .bytes_stored
            .checked_add(length)
            .filter(|total| *total <= MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE)
        else {
            return false;
        };
        self.bytes_stored = total;
        true
    }
}

/// A witness waiting for the contract code its own accesses list names.
struct WitnessCandidate {
    witness: SpiceChunkStateWitness,
    code: CodeList,
}

impl PartialChunkData {
    pub(super) fn new() -> Self {
        Self { accesses: Accesses::NotReceived, code: HashMap::new(), candidates: Vec::new() }
    }

    /// Pending data whose first accesses list names `listed`.
    #[cfg(test)]
    pub(super) fn accessing(listed: HashSet<CodeHash>) -> Self {
        Self { accesses: Accesses::Listed(CodeList::new(listed)), ..Self::new() }
    }

    /// Whether the chunk's first accesses message arrived, including one whose list was dropped.
    pub(super) fn accesses_received(&self) -> bool {
        !matches!(self.accesses, Accesses::NotReceived)
    }

    /// The code the chunk's lists name and it has not received.
    pub(super) fn missing(&self) -> HashSet<CodeHash> {
        let accessed = match &self.accesses {
            Accesses::Listed(list) => Some(list),
            Accesses::NotReceived | Accesses::Dropped => None,
        };
        accessed
            .into_iter()
            .chain(self.candidates.iter().map(|candidate| &candidate.code))
            .flat_map(|list| &list.listed)
            .filter(|hash| !self.code.contains_key(*hash))
            .cloned()
            .collect()
    }

    /// Stores `bytes` if the chunk misses `hash` and some list naming it has room left under its
    /// cap. A list naming `hash` without room is dropped. Returns whether the code was stored.
    pub(super) fn store_code(&mut self, hash: &CodeHash, bytes: &CodeBytes) -> bool {
        if self.code.contains_key(hash) {
            return false;
        }
        let length = bytes.0.len() as u64;
        let mut stored = false;
        if let Accesses::Listed(list) = &mut self.accesses
            && list.listed.contains(hash)
        {
            if list.take(length) {
                stored = true;
            } else {
                tracing::debug!(target: "spice_chunk_validator", ?hash, "contract code exceeds what is left of the accesses list's cap; dropping the list");
                self.accesses = Accesses::Dropped;
            }
        }
        self.candidates.retain_mut(|candidate| {
            if !candidate.code.listed.contains(hash) {
                return true;
            }
            if candidate.code.take(length) {
                stored = true;
                return true;
            }
            tracing::debug!(target: "spice_chunk_validator", ?hash, "contract code exceeds what is left of a candidate's cap; dropping the candidate");
            false
        });
        if stored {
            self.code.insert(hash.clone(), bytes.clone());
        }
        stored
    }

    /// Records the chunk's first accesses list, naming the `listed` code, then stores the `held`
    /// code it misses, as if delivered. Returns the code the chunk newly misses.
    pub(super) fn add_accesses(
        &mut self,
        listed: HashSet<CodeHash>,
        held: &HashMap<CodeHash, CodeBytes>,
    ) -> HashSet<CodeHash> {
        self.add_list(held, |data| data.accesses = Accesses::Listed(CodeList::new(listed)))
    }

    /// Adds `witness` as a candidate, its accesses list naming the `listed` code, then stores the
    /// `held` code it misses, as if delivered. Returns the code the chunk newly misses.
    pub(super) fn add_candidate(
        &mut self,
        witness: SpiceChunkStateWitness,
        listed: HashSet<CodeHash>,
        held: &HashMap<CodeHash, CodeBytes>,
    ) -> HashSet<CodeHash> {
        self.add_list(held, |data| {
            data.candidates.push(WitnessCandidate { witness, code: CodeList::new(listed) })
        })
    }

    fn add_list(
        &mut self,
        held: &HashMap<CodeHash, CodeBytes>,
        add: impl FnOnce(&mut Self),
    ) -> HashSet<CodeHash> {
        let before = self.missing();
        add(self);
        for (hash, bytes) in held {
            self.store_code(hash, bytes);
        }
        self.missing().into_iter().filter(|hash| !before.contains(hash)).collect()
    }

    /// Whether every code `candidate` lists is here.
    fn has_code_of(&self, candidate: &WitnessCandidate) -> bool {
        candidate.code.listed.iter().all(|hash| self.code.contains_key(hash))
    }
}

#[derive(Debug, PartialEq)]
pub struct SpiceChunkStateWitnessMessage {
    pub witness: SpiceChunkStateWitness,
}

/// Contract accesses from a producer of their chunk, whose block is known.
#[derive(Debug, PartialEq)]
pub struct SpiceContractAccessesReceived(pub(crate) Authenticated<ContractAccesses>);

/// Contract code the data distributor fetched for a hash it needs.
#[derive(Debug, PartialEq)]
pub struct SpiceContractCodeDelivered {
    pub code: CodeBlob,
}

/// Chunks a processed block certifies. After this message the validator receives no witness for
/// these chunks, and no contract accesses it would accept.
#[derive(Debug, PartialEq)]
pub struct SpiceChunksCertified {
    pub chunks: Vec<SpiceChunkId>,
}

/// Our endorsement of the chunk was produced.
#[derive(Debug, PartialEq)]
pub struct SpiceChunkEndorsedByUs {
    pub chunk_id: SpiceChunkId,
}

impl near_async::messaging::Actor for SpiceChunkValidatorActor {}

impl SpiceChunkValidatorActor {
    pub fn new(
        store: Store,
        genesis: &ChainGenesis,
        runtime_adapter: Arc<dyn RuntimeAdapter>,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        shard_tracker: ShardTracker,
        network_adapter: PeerManagerAdapter,
        validator_signer: MutableValidatorSigner,
        core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
        contract_code_needs_sender: Sender<SpiceContractCodeNeeds>,
        myself_sender: Sender<SpiceChunkEndorsedByUs>,
        validation_spawner: ApplyChunksSpawner,
    ) -> Self {
        let core_reader =
            SpiceCoreReader::new(store.chain_store(), epoch_manager.clone(), genesis.gas_limit);
        // TODO(spice): Assess if this limit still makes sense for spice.
        // See ChunkValidator::new in c/c/s/s/chunk_validator/mod.rs for rationale used currently.
        let validation_thread_limit =
            runtime_adapter.get_shard_limit(PROTOCOL_VERSION) as usize * 3;
        let pending =
            PendingChunks::new(store.chain_store(), NonZeroUsize::new(MAX_PENDING_CHUNKS).unwrap());
        Self {
            chain_store: ChainStore::new(store, true, genesis.transaction_validity_period),
            runtime_adapter,
            epoch_manager,
            shard_tracker,
            network_adapter,
            validator_signer,
            core_reader,
            core_writer_sender,
            contract_code_needs_sender,
            myself_sender,
            validation_spawner: validation_spawner.into_spawner(validation_thread_limit),
            pending,
            endorsed: LruCache::new(NonZeroUsize::new(MAX_PENDING_CHUNKS).unwrap()),
            spice_gate: SpiceMessageGate::default(),
        }
    }

    /// How many spice messages of `kind` this actor dropped because spice is not active.
    #[cfg(feature = "test_features")]
    pub fn spice_dropped_count(&self, kind: SpiceMessageKind) -> u64 {
        self.spice_gate.dropped_count(kind)
    }

    /// The code the pending chunk misses; `None` for a chunk not pending.
    #[cfg(test)]
    pub(super) fn missing_code(&self, chunk_id: &SpiceChunkId) -> Option<HashSet<CodeHash>> {
        self.pending.peek(chunk_id).map(PartialChunkData::missing)
    }

    /// The chunks this node holds an entry or a waiting witness for.
    #[cfg(any(test, feature = "test_features"))]
    pub fn pending_chunks(&self) -> Vec<SpiceChunkId> {
        self.pending.chunks()
    }
}

// The data distributor delivers witnesses only for processed blocks, so no witness waits for its
// block: a waiting witness waits for execution results, and `ExecutionResultEndorsed` releases it.
impl Handler<ProcessedBlock> for SpiceChunkValidatorActor {
    fn handle(&mut self, ProcessedBlock { block_hash }: ProcessedBlock) {
        match self.pending.drop_final_forks() {
            Ok(dropped) => {
                for chunk_id in dropped {
                    send_code_no_longer_needed(&self.contract_code_needs_sender, chunk_id);
                }
            }
            Err(err) => {
                tracing::error!(target: "spice_chunk_validator", %block_hash, ?err, "failed to drop the chunks of forks below the final head");
            }
        }
    }
}

impl Handler<ExecutionResultEndorsed> for SpiceChunkValidatorActor {
    fn handle(&mut self, ExecutionResultEndorsed { block_hash }: ExecutionResultEndorsed) {
        if let Some(signer) = self.validator_signer.get() {
            let next_block_hashes = self.chain_store.get_all_next_block_hashes(&block_hash);
            for next_block_hash in next_block_hashes {
                let next_block = self.chain_store.get_block(&next_block_hash).expect(
                    "block added to next blocks only after it's processed so it should be in store",
                );
                if let Err(err) =
                    self.process_witnesses_awaiting_parent_results(next_block, signer.clone())
                {
                    tracing::error!(target: "spice_chunk_validator", %next_block_hash, %block_hash, ?err, "failed to process witnesses awaiting their parent's execution results");
                }
            }
        }
    }
}

impl Handler<SpiceContractAccessesReceived> for SpiceChunkValidatorActor {
    fn handle(&mut self, msg: SpiceContractAccessesReceived) {
        let SpiceContractAccessesReceived(accesses) = msg;
        if let Err(err) = self.handle_spice_contract_accesses(accesses) {
            tracing::error!(target: "spice_chunk_validator", ?err, "error handling contract accesses");
        }
    }
}

impl Handler<SpiceContractCodeDelivered> for SpiceChunkValidatorActor {
    fn handle(&mut self, msg: SpiceContractCodeDelivered) {
        let SpiceContractCodeDelivered { code } = msg;
        let code_hash = code.code_hash().clone();
        let code = CodeBytes(code.into_bytes().into());
        self.handle_contract_code_delivered(code_hash, code);
    }
}

impl Handler<SpiceChunksCertified> for SpiceChunkValidatorActor {
    fn handle(&mut self, msg: SpiceChunksCertified) {
        let SpiceChunksCertified { chunks } = msg;
        for chunk_id in &chunks {
            self.forget(chunk_id);
        }
    }
}

impl Handler<SpiceChunkEndorsedByUs> for SpiceChunkValidatorActor {
    fn handle(&mut self, msg: SpiceChunkEndorsedByUs) {
        let SpiceChunkEndorsedByUs { chunk_id } = msg;
        self.endorsed.put(chunk_id.clone(), ());
        self.forget(&chunk_id);
    }
}

impl Handler<SpanWrapped<SpiceChunkStateWitnessMessage>> for SpiceChunkValidatorActor {
    fn handle(&mut self, msg: SpanWrapped<SpiceChunkStateWitnessMessage>) {
        let msg = msg.span_unwrap();
        if !self.spice_gate.should_process(
            &self.chain_store,
            self.epoch_manager.as_ref(),
            SpiceMessageKind::StateWitness,
            &msg.witness.chunk_id().block_hash,
        ) {
            return;
        }
        let Some(signer) = self.validator_signer.get() else {
            tracing::debug!(target: "spice_chunk_validator", chunk_id = ?msg.witness.chunk_id(), "received a chunk state witness but this is not a validator node");
            return;
        };
        if let Err(err) = self.process_chunk_state_witness(msg, signer) {
            tracing::error!(target: "spice_chunk_validator", ?err, "error processing chunk state witness");
        }
    }
}

impl SpiceChunkValidatorActor {
    fn process_chunk_state_witness(
        &mut self,
        msg: SpiceChunkStateWitnessMessage,
        signer: Arc<ValidatorSigner>,
    ) -> Result<(), Error> {
        let chunk_id = msg.witness.chunk_id().clone();
        tracing::debug!(
            target: "spice_chunk_validator",
            ?chunk_id,
            "process_chunk_state_witness",
        );
        // TODO(spice): Implementing saving latest witness based on configuration.

        // The data distributor delivers only the witnesses of processed blocks.
        let header = self.chain_store.get_block_header(&chunk_id.block_hash)?;
        match self.witness_processing_readiness(&msg.witness)? {
            WitnessProcessingReadiness::NotReady => {
                // TODO(spice-data-distribution): bound the bytes the waiting witnesses hold.
                self.wait_for_parent_results(header.height(), msg)
            }
            WitnessProcessingReadiness::Ready(_) => self.add_candidate(msg, signer),
        }
    }

    fn witness_processing_readiness(
        &self,
        witness: &SpiceChunkStateWitness,
    ) -> Result<WitnessProcessingReadiness, Error> {
        let chunk_id = witness.chunk_id();
        let block_hash = chunk_id.block_hash;
        let shard_id = chunk_id.shard_id;
        let block = self.chain_store.get_block(&block_hash)?;
        if !block.is_spice_block() {
            let context = self.boundary_witness_validation_context(block)?;
            return Ok(WitnessProcessingReadiness::Ready(context));
        }
        let prev_block = self.chain_store.get_block(block.header().prev_hash())?;

        let Some(prev_block_execution_results) =
            self.core_reader.get_block_execution_results(prev_block.header())?
        else {
            tracing::debug!(
                target: "spice_chunk_validator",
                ?chunk_id,
                prev_block_hash=?prev_block.header().hash(),
                "witness for block isn't ready for processing; missing previous execution results required for chunk validation");
            return Ok(WitnessProcessingReadiness::NotReady);
        };

        let prev_validator_proposals = match self
            .core_reader
            .prev_validator_proposals(prev_block.hash(), shard_id)
        {
            Ok(proposals) => proposals,
            Err(err) => {
                tracing::debug!(
                        target: "spice_chunk_validator",
                        ?chunk_id,
                        prev_block_hash = ?prev_block.hash(),
                        ?err,
                        "witness for block isn't ready for processing; missing execution results for validator proposals");
                return Ok(WitnessProcessingReadiness::NotReady);
            }
        };

        Ok(WitnessProcessingReadiness::Ready(WitnessValidationContext {
            block,
            prev_block,
            prev_block_execution_results,
            prev_validator_proposals,
        }))
    }

    fn process_witnesses_awaiting_parent_results(
        &mut self,
        block: Arc<Block>,
        signer: Arc<ValidatorSigner>,
    ) -> Result<(), Error> {
        let block_hash = *block.header().hash();

        let Some(mut waiting) = self.pending.take_waiting(&block_hash) else {
            return Ok(());
        };

        let prev_hash = *block.header().prev_hash();
        let prev_block = self.chain_store.get_block(&prev_hash)?;
        if block.is_spice_block()
            && self.core_reader.get_block_execution_results(prev_block.header())?.is_none()
        {
            tracing::debug!(
                target: "spice_chunk_validator",
                ?prev_hash,
                "process_witnesses_awaiting_parent_results: new block is available, but some of the prev block execution results are still missing");
            self.requeue(waiting);
            return Ok(());
        };

        for msg in std::mem::take(&mut waiting.witnesses) {
            let shard_id = msg.witness.chunk_id().shard_id;
            if block.is_spice_block() {
                match self.core_reader.prev_validator_proposals(prev_block.hash(), shard_id) {
                    Ok(_) => {}
                    Err(err) => {
                        tracing::debug!(
                            target: "spice_chunk_validator",
                            ?prev_hash,
                            chunk_id=?msg.witness.chunk_id(),
                            ?err,
                            "witness not ready; missing execution results for validator proposals");
                        waiting.witnesses.push(msg);
                        continue;
                    }
                };
            }
            let chunk_id = msg.witness.chunk_id().clone();
            tracing::debug!(
                target: "spice_chunk_validator",
                ?prev_hash,
                ?chunk_id,
                "processing ready pending state witness");
            if let Err(err) = self.add_candidate(msg, signer.clone()) {
                tracing::error!(
                    target: "spice_chunk_validator",
                    ?chunk_id,
                    ?err,
                    "dropping witness: the node's database may be inconsistent"
                );
            }
        }

        self.requeue(waiting);
        Ok(())
    }

    /// Keeps the witnesses of `waiting` until the execution results of their block's parent are
    /// stored, unless their block is off the canonical chain at or below the final head.
    fn requeue(&mut self, waiting: WaitingWitnesses) {
        let chunk_ids: Vec<SpiceChunkId> =
            waiting.witnesses.iter().map(|msg| msg.witness.chunk_id().clone()).collect();
        match self.pending.requeue(waiting) {
            Ok(Admission::Admitted(())) => {}
            Ok(Admission::FinalFork) => {
                tracing::debug!(target: "spice_chunk_validator", ?chunk_ids, "dropping waiting witnesses of a fork at or below the final head");
            }
            Err(err) => {
                tracing::error!(target: "spice_chunk_validator", ?err, ?chunk_ids, "dropping waiting witnesses: failed to read the canonical chain");
            }
        }
    }

    /// Keeps `witness`, whose block is at `height`, until the execution results of its block's
    /// parent are stored, unless its block is off the canonical chain at or below the final head.
    fn wait_for_parent_results(
        &mut self,
        height: BlockHeight,
        witness: SpiceChunkStateWitnessMessage,
    ) -> Result<(), Error> {
        let chunk_id = witness.witness.chunk_id().clone();
        match self.pending.wait_for_parent_results(height, witness)? {
            Admission::Admitted(()) => {}
            Admission::FinalFork => {
                tracing::debug!(target: "spice_chunk_validator", ?chunk_id, "dropping a witness of a fork at or below the final head");
            }
        }
        Ok(())
    }

    fn validate_state_witness_and_send_endorsements(
        &self,
        WitnessValidationContext {
            block,
            prev_block,
            prev_block_execution_results,
            prev_validator_proposals,
        }: &WitnessValidationContext,
        witness: SpiceChunkStateWitness,
        signer: Arc<ValidatorSigner>,
    ) -> Result<(), Error> {
        let chunk_id = witness.chunk_id().clone();
        let block_hash = chunk_id.block_hash;
        assert_eq!(&block_hash, block.header().hash());

        let pre_validation_result = spice_pre_validate_chunk_state_witness(
            &witness,
            &block,
            &prev_block,
            &prev_block_execution_results,
            self.epoch_manager.as_ref(),
            &self.chain_store,
            prev_validator_proposals.clone(),
        )?;

        let epoch_manager = self.epoch_manager.clone();
        let runtime_adapter = self.runtime_adapter.clone();
        let network_sender = self.network_adapter.clone().into_sender();
        let block_height = block.header().height();
        let core_writer_sender = self.core_writer_sender.clone();
        let myself_sender = self.myself_sender.clone();
        // TODO(spice-data-distribution): candidates of all shards share this pool; bound each
        // shard's share, so a shard's fake witnesses cannot delay validation of other shards.
        self.validation_spawner.spawn("spice_stateless_validation", move || {
            // TODO(spice): Implement saving of invalid witnesses.
            let chunk_execution_result = match spice_validate_chunk_state_witness(
                witness,
                pre_validation_result,
                epoch_manager.as_ref(),
                runtime_adapter.as_ref(),
            ) {
                Ok(execution_result) => execution_result,
                Err(err) => {
                    near_chain::stateless_validation::metrics::CHUNK_WITNESS_VALIDATION_FAILED_TOTAL
                        .with_label_values(&[chunk_id.shard_id.to_string().as_str(), err.prometheus_label_value()])
                        .inc();
                    tracing::error!(
                        target: "spice_chunk_validator",
                        ?err,
                        ?chunk_id,
                        ?block_height,
                        "failed to validate chunk"
                    );
                    return;
                }
            };

            let endorsement = SpiceChunkEndorsement::new(
                chunk_id.clone(),
                chunk_execution_result,
                &signer,
            );
            send_spice_chunk_endorsement(
                endorsement.clone(),
                epoch_manager.as_ref(),
                &network_sender,
                &signer,
            );
            core_writer_sender.send(SpiceChunkEndorsementMessage(endorsement, RecvMessagePermit::none()));
            myself_sender.send(SpiceChunkEndorsedByUs { chunk_id });
        });
        Ok(())
    }

    /// Handles a chunk producer's contract accesses, before any witness arrives. The first one
    /// for a chunk lists the code the chunk misses; code another pending chunk holds is taken
    /// from it rather than requested.
    fn handle_spice_contract_accesses(
        &mut self,
        accesses: Authenticated<ContractAccesses>,
    ) -> Result<(), Error> {
        let chunk_id = accesses.payload().chunk.clone();
        let Some(signer) = self.validator_signer.get() else {
            tracing::debug!(target: "spice_chunk_validator", ?chunk_id, "received contract accesses but this is not a validator node");
            return Ok(());
        };
        if self.pending.peek(&chunk_id).is_some_and(PartialChunkData::accesses_received) {
            return Ok(());
        }
        let header = self.chain_store.get_block_header(&chunk_id.block_hash)?;
        if !self.validates_from_accesses(&header, &chunk_id, signer.validator_id())? {
            tracing::debug!(target: "spice_chunk_validator", ?chunk_id, "contract accesses for a chunk this node does not validate from them");
            return Ok(());
        }
        if self.forget_if_endorsed(&chunk_id, signer.validator_id()) {
            return Ok(());
        }
        let uncached = self.uncached_contracts(header.epoch_id(), &accesses.payload().hashes)?;
        let held = self.held_code(&uncached);
        let Some(entry) = self.partial_chunk_data_entry(&chunk_id, header.height())? else {
            return Ok(());
        };
        let hashes = entry.add_accesses(uncached, &held);
        self.send_needed_code(chunk_id, hashes);
        Ok(())
    }

    /// Whether accesses for `chunk_id` may open its entry: `me` is a designated validator of the
    /// chunk that does not apply its shard itself.
    fn validates_from_accesses(
        &self,
        header: &BlockHeader,
        chunk_id: &SpiceChunkId,
        me: &AccountId,
    ) -> Result<bool, Error> {
        let designated = self
            .epoch_manager
            .get_chunk_validator_assignments(header.epoch_id(), chunk_id.shard_id, header.height())?
            .contains(me);
        Ok(designated && !applies_chunk_itself(&self.shard_tracker, header, chunk_id.shard_id))
    }

    /// Handles contract code the data distributor fetched. Stores it for every pending chunk
    /// that misses it.
    fn handle_contract_code_delivered(&mut self, code_hash: CodeHash, code: CodeBytes) {
        let mut maybe_ready: Vec<SpiceChunkId> = Vec::new();
        for (chunk_id, entry) in self.pending.iter_mut() {
            if entry.store_code(&code_hash, &code) {
                maybe_ready.push(chunk_id.clone());
            }
        }
        if maybe_ready.is_empty() {
            return;
        }
        let Some(signer) = self.validator_signer.get() else {
            tracing::debug!(target: "spice_chunk_validator", "not a validator, skipping validation of chunks made ready by delivered code");
            return;
        };
        for chunk_id in maybe_ready {
            self.validate_ready_candidates(&chunk_id, signer.clone());
        }
    }

    /// Adds a witness ready for validation as a candidate of its chunk, unless our endorsement
    /// exists. Takes listed code another pending chunk holds, sends the code the chunk newly
    /// misses, then submits its ready candidates.
    fn add_candidate(
        &mut self,
        msg: SpiceChunkStateWitnessMessage,
        signer: Arc<ValidatorSigner>,
    ) -> Result<(), Error> {
        let SpiceChunkStateWitnessMessage { witness } = msg;
        let chunk_id = witness.chunk_id().clone();
        if self.forget_if_endorsed(&chunk_id, signer.validator_id()) {
            return Ok(());
        }
        // A chunk cannot access that many contracts, so the witness is not one to validate.
        if witness.contract_accesses().len() > MAX_CONTRACTS_PER_REQUEST {
            tracing::debug!(
                target: "spice_chunk_validator",
                ?chunk_id,
                num_contracts = witness.contract_accesses().len(),
                "witness lists more contracts than a chunk can access"
            );
            return Ok(());
        }
        let header = self.chain_store.get_block_header(&chunk_id.block_hash)?;
        let epoch_id = *header.epoch_id();
        let uncached = self.uncached_contracts(&epoch_id, witness.contract_accesses())?;
        let held = self.held_code(&uncached);
        let Some(entry) = self.partial_chunk_data_entry(&chunk_id, header.height())? else {
            return Ok(());
        };
        let hashes = entry.add_candidate(witness, uncached, &held);
        self.send_needed_code(chunk_id.clone(), hashes);
        debug_assert!(
            self.epoch_manager
                .get_epoch_chunk_producers_for_shard(&epoch_id, chunk_id.shard_id)
                .map_or(true, |producers| {
                    let entry = self.pending.peek(&chunk_id);
                    entry.map_or(0, |entry| entry.candidates.len()) <= producers.len()
                }),
            "the data manager delivers one witness per decoded commitment",
        );
        self.validate_ready_candidates(&chunk_id, signer);
        Ok(())
    }

    /// The pending data of `chunk_id`, whose block is at `height`, inserted if absent; `None` for a
    /// chunk whose block is off the canonical chain at or below the final head. A chunk the insert
    /// evicts no longer needs code.
    fn partial_chunk_data_entry(
        &mut self,
        chunk_id: &SpiceChunkId,
        height: BlockHeight,
    ) -> Result<Option<&mut PartialChunkData>, Error> {
        match self.pending.entry(chunk_id, height)? {
            Admission::Admitted((entry, evicted)) => {
                if let Some(evicted) = evicted {
                    send_code_no_longer_needed(&self.contract_code_needs_sender, evicted);
                }
                Ok(Some(entry))
            }
            Admission::FinalFork => {
                tracing::debug!(target: "spice_chunk_validator", ?chunk_id, "dropping a chunk of a fork at or below the final head");
                Ok(None)
            }
        }
    }

    /// Sends that `chunk_id` misses `hashes` too, unless there are none.
    fn send_needed_code(&self, chunk_id: SpiceChunkId, hashes: HashSet<CodeHash>) {
        if hashes.is_empty() {
            return;
        }
        let change = CodeNeedChange::Needed { hashes };
        self.contract_code_needs_sender.send(SpiceContractCodeNeeds { chunk: chunk_id, change });
    }

    /// Submits for validation each candidate of the chunk whose code is all here. Once our
    /// endorsement exists, drops the chunk instead.
    fn validate_ready_candidates(&mut self, chunk_id: &SpiceChunkId, signer: Arc<ValidatorSigner>) {
        if self.forget_if_endorsed(chunk_id, signer.validator_id()) {
            return;
        }
        let Some((height, entry)) = self.pending.get_mut(chunk_id) else {
            return;
        };
        let (ready, waiting): (Vec<_>, Vec<_>) = mem::take(&mut entry.candidates)
            .into_iter()
            .partition(|candidate| entry.has_code_of(candidate));
        entry.candidates = waiting;
        let ready: Vec<(SpiceChunkStateWitness, Vec<CodeBytes>)> = ready
            .into_iter()
            .map(|WitnessCandidate { witness, .. }| {
                let code = witness
                    .contract_accesses()
                    .iter()
                    .filter_map(|hash| entry.code.get(hash).cloned())
                    .collect();
                (witness, code)
            })
            .collect();
        for (mut witness, code) in ready {
            // A candidate not ready for validation, or whose readiness cannot be read, waits for
            // its parent's execution results again; it is not submitted and its code is not
            // merged.
            let ctx = match self.witness_processing_readiness(&witness) {
                Ok(WitnessProcessingReadiness::Ready(ctx)) => ctx,
                readiness => {
                    if let Err(err) = readiness {
                        tracing::error!(target: "spice_chunk_validator", ?err, ?chunk_id, "failed to check witness readiness");
                    }
                    if let Err(err) = self
                        .wait_for_parent_results(height, SpiceChunkStateWitnessMessage { witness })
                    {
                        tracing::error!(target: "spice_chunk_validator", ?err, ?chunk_id, "dropping a candidate: failed to read the canonical chain");
                    }
                    continue;
                }
            };
            witness.merge_contracts(code);
            // A failed candidate must not keep the others from validation.
            if let Err(err) =
                self.validate_state_witness_and_send_endorsements(&ctx, witness, signer.clone())
            {
                tracing::debug!(target: "spice_chunk_validator", ?err, ?chunk_id, "witness candidate failed pre-validation");
            }
        }
    }

    /// Whether our endorsement of the chunk exists. If it does, drops every witness held for
    /// the chunk.
    fn forget_if_endorsed(&mut self, chunk_id: &SpiceChunkId, me: &AccountId) -> bool {
        if !self.endorsed.contains(chunk_id)
            && !self.core_reader.endorsement_exists(&chunk_id.block_hash, chunk_id.shard_id, me)
        {
            return false;
        }
        self.forget(chunk_id);
        true
    }

    /// Drops every witness held for the chunk and releases its code.
    fn forget(&mut self, chunk_id: &SpiceChunkId) {
        if self.pending.remove(chunk_id) {
            send_code_no_longer_needed(&self.contract_code_needs_sender, chunk_id.clone());
        }
    }

    /// The code any pending chunk holds for `hashes`.
    fn held_code(&self, hashes: &HashSet<CodeHash>) -> HashMap<CodeHash, CodeBytes> {
        let mut held = HashMap::new();
        for (_, entry) in self.pending.iter() {
            for hash in hashes {
                if let Some(bytes) = entry.code.get(hash) {
                    held.entry(hash.clone()).or_insert_with(|| bytes.clone());
                }
            }
        }
        held
    }

    /// The contracts in `contracts` not in the compiled contract cache of `epoch_id`.
    fn uncached_contracts<'a>(
        &self,
        epoch_id: &EpochId,
        contracts: impl IntoIterator<Item = &'a CodeHash>,
    ) -> Result<HashSet<CodeHash>, Error> {
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(epoch_id)?;
        let runtime_config = self.runtime_adapter.get_runtime_config(protocol_version);
        let cache = self.runtime_adapter.compiled_contract_cache();
        Ok(contracts
            .into_iter()
            .filter(|hash| !contracts_cache_contains_contract(cache, hash, runtime_config))
            .cloned()
            .collect())
    }
}

pub fn send_spice_chunk_endorsement(
    endorsement: SpiceChunkEndorsement,
    epoch_manager: &dyn EpochManagerAdapter,
    network_sender: &Sender<PeerManagerMessageRequest>,
    signer: &ValidatorSigner,
) {
    let block_hash = endorsement.block_hash();
    let epoch_id = epoch_manager.get_epoch_id(block_hash).unwrap();
    let next_epoch_id = epoch_manager.get_next_epoch_id(block_hash).unwrap();

    // Everyone should be aware of all core statements to make sure that execution can proceed
    // without waiting on endorsements appearing in consensus.
    let validators = epoch_manager
        .get_epoch_info(&epoch_id)
        .unwrap()
        .validators_iter()
        // A potential optimization here is to send only to the first few block producers
        // of the next epoch (instead of to everyone). This may reduce amount of data sent if validator
        // set changes drastically, but may cause execution delays on epoch boundaries.
        .chain(epoch_manager.get_epoch_info(&next_epoch_id).unwrap().validators_iter())
        .map(|stake| stake.take_account_id())
        .collect::<HashSet<_>>();

    let endorsements = repeat_n(endorsement, validators.len());
    for (account, endorsement) in validators.into_iter().zip(endorsements) {
        if &account == signer.validator_id() {
            continue;
        }
        network_sender.send(PeerManagerMessageRequest::NetworkRequests(
            NetworkRequests::SpiceChunkEndorsement(account, endorsement),
        ));
    }
}

enum WitnessProcessingReadiness {
    NotReady,
    Ready(WitnessValidationContext),
}

struct WitnessValidationContext {
    block: Arc<Block>,
    prev_block: Arc<Block>,
    prev_block_execution_results: BlockExecutionResults,
    prev_validator_proposals: Vec<ValidatorStake>,
}

/// Sends that `chunk_id` no longer needs code.
fn send_code_no_longer_needed(sender: &Sender<SpiceContractCodeNeeds>, chunk_id: SpiceChunkId) {
    let change = CodeNeedChange::NoLongerNeeded;
    sender.send(SpiceContractCodeNeeds { chunk: chunk_id, change });
}
