use crate::spice::data_distributor_actor::{CodeNeedChange, SpiceContractCodeNeeds};
use crate::spice::data_distributor_wire::Authenticated;
use crate::spice::data_manager::ContractAccesses;
use crate::stateless_validation::contracts_cache_contains_contract;
use lru::LruCache;
use near_async::futures::{AsyncComputationSpawner, AsyncComputationSpawnerExt as _};
use near_async::messaging::{Handler, IntoSender as _, Sender};
use near_chain::spice::activation::{
    SpiceMessageGate, SpiceMessageKind, is_spice_or_last_pre_spice_block,
};
use near_chain::spice::chunk_validation::{
    spice_pre_validate_chunk_state_witness, spice_validate_chunk_state_witness,
};
use near_chain::spice::core::SpiceCoreReader;
use near_chain::spice::core_writer_actor::{ExecutionResultEndorsed, ProcessedBlock};
use near_chain::types::RuntimeAdapter;
use near_chain::{ApplyChunksSpawner, Block, ChainGenesis, ChainStore, ChainStoreAccess, Error};
use near_chain_configs::MutableValidatorSigner;
use near_epoch_manager::EpochManagerAdapter;
use near_network::client::SpiceChunkEndorsementMessage;
use near_network::recv_permit::RecvMessagePermit;
use near_network::types::{NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest};
use near_o11y::span_wrapped_msg::SpanWrapped;
use near_primitives::hash::CryptoHash;
use near_primitives::spice::chunk_endorsement::SpiceChunkEndorsement;
use near_primitives::spice::partial_data::CodeBlob;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::stateless_validation::contract_distribution::{
    CodeBytes, CodeHash, MAX_CONTRACTS_PER_REQUEST, MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE,
};
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{AccountId, EpochId};
use near_primitives::types::{BlockExecutionResults, SpiceChunkId};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::PROTOCOL_VERSION;
use near_store::Store;
use near_store::adapter::StoreAdapter as _;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::iter::repeat_n;
use std::mem;
use std::num::NonZeroUsize;
use std::sync::Arc;

mod boundary;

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
    network_adapter: PeerManagerAdapter,

    validator_signer: MutableValidatorSigner,
    core_reader: SpiceCoreReader,
    core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
    contract_code_needs_sender: Sender<SpiceContractCodeNeeds>,
    myself_sender: Sender<SpiceChunkEndorsedByUs>,

    /// Witnesses we cannot process yet because the referenced block, or the execution
    /// results it depends on, are not in the store.
    waiting_for_block: HashMap<CryptoHash, Vec<SpiceChunkStateWitnessMessage>>,
    validation_spawner: Arc<dyn AsyncComputationSpawner>,

    /// Per-chunk witness candidates and contract code, until our endorsement exists. A chunk
    /// dropped from it no longer needs code.
    partial_chunk_data: LruCache<SpiceChunkId, PartialChunkData>,

    spice_gate: SpiceMessageGate,
}

/// A chunk's witness candidates and the contract code they need.
pub(super) struct PartialChunkData {
    /// The chunk's first accesses message; later ones are ignored.
    accesses: Accesses,
    /// Code received so far, delivered or taken from another pending chunk.
    code: HashMap<CodeHash, CodeBytes>,
    /// Candidates whose block is ready, waiting for contract code.
    candidates: Vec<WitnessCandidate>,
}

/// The code a chunk's first accesses message makes it want.
enum Accesses {
    NotReceived,
    /// The listed code this node misses.
    Wanting(CodeWanter),
    /// The listed code went past its cap; none of it is wanted any more.
    Dropped,
}

/// Code one source of a chunk's needs lists and misses, with the bytes stored for it, at most
/// `MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE`.
#[derive(Default)]
struct CodeWanter {
    missing: HashSet<CodeHash>,
    bytes_stored: u64,
}

/// What a wanter did with offered code.
enum Offer {
    NotListed,
    Taken,
    /// The code would take it past its cap.
    OverCap,
}

impl CodeWanter {
    fn new(missing: HashSet<CodeHash>) -> Self {
        Self { missing, bytes_stored: 0 }
    }

    fn offer(&mut self, hash: &CodeHash, length: u64) -> Offer {
        if !self.missing.contains(hash) {
            return Offer::NotListed;
        }
        let Some(total) = self
            .bytes_stored
            .checked_add(length)
            .filter(|total| *total <= MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE)
        else {
            return Offer::OverCap;
        };
        self.bytes_stored = total;
        self.missing.remove(hash);
        Offer::Taken
    }
}

/// What offered code did to a chunk's pending data.
pub(super) struct StoredCode {
    pub(super) stored: bool,
    /// A wanter listing the code went past its cap and was dropped.
    pub(super) wanter_dropped: bool,
}

/// A new source of a chunk's needs.
pub(super) enum NeedSource {
    /// The chunk's first accesses message.
    Accesses,
    Candidate(Box<SpiceChunkStateWitness>),
}

/// A witness waiting for the contract code its own accesses list names.
struct WitnessCandidate {
    witness: SpiceChunkStateWitness,
    /// Listed code neither cached nor received yet.
    wanter: CodeWanter,
}

impl PartialChunkData {
    pub(super) fn new() -> Self {
        Self { accesses: Accesses::NotReceived, code: HashMap::new(), candidates: Vec::new() }
    }

    /// Pending data whose first accesses list misses `missing`.
    #[cfg(test)]
    pub(super) fn accessing(missing: HashSet<CodeHash>) -> Self {
        Self { accesses: Accesses::Wanting(CodeWanter::new(missing)), ..Self::new() }
    }

    /// Whether the chunk's first accesses message arrived, including one whose list was dropped.
    pub(super) fn accesses_received(&self) -> bool {
        !matches!(self.accesses, Accesses::NotReceived)
    }

    /// The code the chunk still misses.
    pub(super) fn missing(&self) -> HashSet<CodeHash> {
        let accessed = match &self.accesses {
            Accesses::Wanting(wanter) => Some(wanter),
            Accesses::NotReceived | Accesses::Dropped => None,
        };
        accessed
            .into_iter()
            .chain(self.candidates.iter().map(|candidate| &candidate.wanter))
            .flat_map(|wanter| wanter.missing.iter().cloned())
            .collect()
    }

    /// Stores `bytes` if some wanter misses `hash` and has room left under its cap. A wanter
    /// listing `hash` without room is dropped, and its code leaves the chunk's missing code.
    pub(super) fn store_code(&mut self, hash: &CodeHash, bytes: &CodeBytes) -> StoredCode {
        let mut outcome = StoredCode { stored: false, wanter_dropped: false };
        if self.code.contains_key(hash) {
            return outcome;
        }
        let length = bytes.0.len() as u64;
        if let Accesses::Wanting(wanter) = &mut self.accesses {
            match wanter.offer(hash, length) {
                Offer::Taken => outcome.stored = true,
                Offer::OverCap => {
                    tracing::debug!(target: "spice_chunk_validator", ?hash, "contract code exceeds what is left of the accesses list's cap; dropping the list");
                    self.accesses = Accesses::Dropped;
                    outcome.wanter_dropped = true;
                }
                Offer::NotListed => {}
            }
        }
        self.candidates.retain_mut(|candidate| match candidate.wanter.offer(hash, length) {
            Offer::Taken => {
                outcome.stored = true;
                true
            }
            Offer::OverCap => {
                tracing::debug!(target: "spice_chunk_validator", ?hash, "contract code exceeds what is left of a candidate's cap; dropping the candidate");
                outcome.wanter_dropped = true;
                false
            }
            Offer::NotListed => true,
        });
        if outcome.stored {
            self.code.insert(hash.clone(), bytes.clone());
        }
        outcome
    }

    /// Adds `source`, wanting the `uncached` code the chunk has not received, then stores the
    /// `held` code its wanters miss, as if delivered. Returns the code the chunk misses if that
    /// changed.
    pub(super) fn add_wanter(
        &mut self,
        source: NeedSource,
        uncached: HashSet<CodeHash>,
        held: &HashMap<CodeHash, CodeBytes>,
    ) -> Option<HashSet<CodeHash>> {
        let before = self.missing();
        let missing = uncached.into_iter().filter(|hash| !self.code.contains_key(hash)).collect();
        let wanter = CodeWanter::new(missing);
        match source {
            NeedSource::Accesses => self.accesses = Accesses::Wanting(wanter),
            NeedSource::Candidate(witness) => {
                self.candidates.push(WitnessCandidate { witness: *witness, wanter })
            }
        }
        for (hash, bytes) in held {
            self.store_code(hash, bytes);
        }
        let after = self.missing();
        (after != before).then_some(after)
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
        Self {
            waiting_for_block: HashMap::new(),
            chain_store: ChainStore::new(store, true, genesis.transaction_validity_period),
            runtime_adapter,
            epoch_manager,
            network_adapter,
            validator_signer,
            core_reader,
            core_writer_sender,
            contract_code_needs_sender,
            myself_sender,
            validation_spawner: validation_spawner.into_spawner(validation_thread_limit),
            partial_chunk_data: LruCache::new(NonZeroUsize::new(MAX_PENDING_CHUNKS).unwrap()),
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
        self.partial_chunk_data.peek(chunk_id).map(PartialChunkData::missing)
    }
}

// TODO(spice): Since data distributor makes sure block is available before witness is sent to the
// chunk validator actor we don't need to handle possibility of missing blocks in this actor.
impl Handler<ProcessedBlock> for SpiceChunkValidatorActor {
    fn handle(&mut self, ProcessedBlock { block_hash }: ProcessedBlock) {
        // Pre-spice chunks are validated as part of block processing; no witness
        // can be waiting on a pre-spice block — except a last pre-spice block, whose
        // boundary witness can arrive before the block itself.
        match is_spice_or_last_pre_spice_block(
            &self.chain_store,
            self.epoch_manager.as_ref(),
            &block_hash,
        ) {
            Ok(true) => {}
            Ok(false) => return,
            Err(err) => {
                tracing::error!(target: "spice_chunk_validator", %block_hash, ?err, "failed to get block header");
                return;
            }
        }
        let block = match self.chain_store.get_block(&block_hash) {
            Ok(block) => block,
            Err(err) => {
                tracing::error!(target: "spice_chunk_validator", %block_hash, ?err, "failed to get block");
                return;
            }
        };

        if let Some(signer) = self.validator_signer.get() {
            if let Err(err) = self.process_waiting_for_block(block, signer) {
                tracing::error!(target: "spice_chunk_validator", %block_hash, ?err, "failed to process data waiting for block");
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
                if let Err(err) = self.process_waiting_for_block(next_block, signer.clone()) {
                    tracing::error!(target: "spice_chunk_validator", %next_block_hash, %block_hash, ?err, "failed to process data waiting for block");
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
        if let Err(err) = self.handle_contract_code_delivered(code_hash, code) {
            tracing::error!(target: "spice_chunk_validator", ?err, "error handling delivered contract code");
        }
    }
}

impl Handler<SpiceChunkEndorsedByUs> for SpiceChunkValidatorActor {
    fn handle(&mut self, msg: SpiceChunkEndorsedByUs) {
        let SpiceChunkEndorsedByUs { chunk_id } = msg;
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
            tracing::error!(target: "spice_chunk_validator", witness = ?msg.witness, "received a chunk state witness but this is not a validator node");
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

        match self.witness_processing_readiness(&msg.witness)? {
            WitnessProcessingReadiness::NotReady => {
                // Block not ready: store for block arrival notification.
                // TODO(spice): Implement additional checks (size limit, distance to head) before adding witness to `waiting_for_block`. See non-spice handle_orphan_witness().
                self.waiting_for_block.entry(chunk_id.block_hash).or_default().push(msg);
                Ok(())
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
        let block = match self.chain_store.get_block(&block_hash) {
            Ok(block) => block,
            Err(Error::DBNotFoundErr(err)) => {
                tracing::debug!(
                    target: "spice_chunk_validator",
                    ?chunk_id,
                    ?err,
                    "witness for block isn't ready for processing; block is missing");
                return Ok(WitnessProcessingReadiness::NotReady);
            }
            Err(err) => return Err(err),
        };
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

    fn process_waiting_for_block(
        &mut self,
        block: Arc<Block>,
        signer: Arc<ValidatorSigner>,
    ) -> Result<(), Error> {
        let block_hash = *block.header().hash();

        let Some(witnesses) = self.waiting_for_block.remove(&block_hash) else {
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
                "process_waiting_for_block: new block is available, but some of the prev block execution results are still missing");
            self.waiting_for_block.insert(block_hash, witnesses);
            return Ok(());
        };

        let mut unready_witnesses = Vec::new();
        for msg in witnesses {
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
                        unready_witnesses.push(msg);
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

        self.requeue_waiting_witnesses(&block_hash, unready_witnesses);
        Ok(())
    }

    fn requeue_waiting_witnesses(
        &mut self,
        block_hash: &CryptoHash,
        witnesses: Vec<SpiceChunkStateWitnessMessage>,
    ) {
        if !witnesses.is_empty() {
            self.waiting_for_block.entry(*block_hash).or_default().extend(witnesses);
        }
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
        let epoch_id = self.epoch_manager.get_epoch_id(&chunk_id.block_hash)?;
        let signer = self
            .validator_signer
            .get()
            .ok_or_else(|| Error::NotAValidator("no signer".to_owned()))?;
        if self.forget_if_endorsed(&chunk_id, signer.validator_id()) {
            return Ok(());
        }
        if self.partial_chunk_data.peek(&chunk_id).is_some_and(PartialChunkData::accesses_received)
        {
            return Ok(());
        }
        let uncached = self.uncached_contracts(&epoch_id, &accesses.payload().hashes)?;
        let held = self.held_code(&uncached);
        let entry = self.partial_chunk_data_entry(&chunk_id);
        if let Some(hashes) = entry.add_wanter(NeedSource::Accesses, uncached, &held) {
            self.send_missing_code(chunk_id, hashes);
        }
        Ok(())
    }

    /// Handles contract code the data distributor fetched. Stores it for every pending chunk
    /// that misses it and confirms the delivery with the needs of every chunk it changed.
    fn handle_contract_code_delivered(
        &mut self,
        code_hash: CodeHash,
        code: CodeBytes,
    ) -> Result<(), Error> {
        let mut maybe_ready: Vec<SpiceChunkId> = Vec::new();
        let mut needs: Vec<(SpiceChunkId, HashSet<CodeHash>)> = Vec::new();
        for (chunk_id, entry) in &mut self.partial_chunk_data {
            let StoredCode { stored, wanter_dropped } = entry.store_code(&code_hash, &code);
            if stored {
                maybe_ready.push(chunk_id.clone());
            }
            if stored || wanter_dropped {
                needs.push((chunk_id.clone(), entry.missing()));
            }
        }
        self.contract_code_needs_sender.send(SpiceContractCodeNeeds::Stored { code_hash, needs });
        if maybe_ready.is_empty() {
            return Ok(());
        }
        let signer = self
            .validator_signer
            .get()
            .ok_or_else(|| Error::NotAValidator("no signer".to_owned()))?;
        for chunk_id in maybe_ready {
            self.validate_ready_candidates(&chunk_id, signer.clone());
        }
        Ok(())
    }

    /// Adds a witness whose block is ready as a candidate of its chunk, unless our endorsement
    /// exists. Takes listed code another pending chunk holds, sends the chunk's missing code if
    /// that changed, then submits its ready candidates.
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
        let epoch_id = self.epoch_manager.get_epoch_id(&chunk_id.block_hash)?;
        let uncached = self.uncached_contracts(&epoch_id, witness.contract_accesses())?;
        let held = self.held_code(&uncached);
        let entry = self.partial_chunk_data_entry(&chunk_id);
        if let Some(hashes) =
            entry.add_wanter(NeedSource::Candidate(Box::new(witness)), uncached, &held)
        {
            self.send_missing_code(chunk_id.clone(), hashes);
        }
        self.validate_ready_candidates(&chunk_id, signer);
        Ok(())
    }

    /// The pending data of `chunk_id`, inserted if absent. A chunk the insert evicts is no longer
    /// needed.
    fn partial_chunk_data_entry(&mut self, chunk_id: &SpiceChunkId) -> &mut PartialChunkData {
        if !self.partial_chunk_data.contains(chunk_id) {
            let evicted = self.partial_chunk_data.push(chunk_id.clone(), PartialChunkData::new());
            if let Some((evicted, _)) = evicted {
                self.send_code_no_longer_needed(evicted);
            }
        }
        self.partial_chunk_data.get_mut(chunk_id).expect("inserted above")
    }

    /// Sends that `chunk_id` misses exactly `hashes`.
    fn send_missing_code(&self, chunk_id: SpiceChunkId, hashes: HashSet<CodeHash>) {
        let change = CodeNeedChange::Missing { hashes };
        self.contract_code_needs_sender
            .send(SpiceContractCodeNeeds::Changed { chunk: chunk_id, change });
    }

    fn send_code_no_longer_needed(&self, chunk_id: SpiceChunkId) {
        let change = CodeNeedChange::NoLongerNeeded;
        self.contract_code_needs_sender
            .send(SpiceContractCodeNeeds::Changed { chunk: chunk_id, change });
    }

    /// Submits for validation each candidate of the chunk whose code is all here. Once our
    /// endorsement exists, drops the chunk instead.
    fn validate_ready_candidates(&mut self, chunk_id: &SpiceChunkId, signer: Arc<ValidatorSigner>) {
        if self.forget_if_endorsed(chunk_id, signer.validator_id()) {
            return;
        }
        let Some(entry) = self.partial_chunk_data.get_mut(chunk_id) else {
            return;
        };
        let (ready, waiting): (Vec<_>, Vec<_>) = mem::take(&mut entry.candidates)
            .into_iter()
            .partition(|candidate| candidate.wanter.missing.is_empty());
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
            // A candidate whose block is not ready, or whose readiness cannot be read, waits for
            // the block again; it is not submitted and its code is not merged.
            let ctx = match self.witness_processing_readiness(&witness) {
                Ok(WitnessProcessingReadiness::Ready(ctx)) => ctx,
                readiness => {
                    if let Err(err) = readiness {
                        tracing::error!(target: "spice_chunk_validator", ?err, ?chunk_id, "failed to check witness readiness");
                    }
                    let msg = SpiceChunkStateWitnessMessage { witness };
                    self.waiting_for_block.entry(chunk_id.block_hash).or_default().push(msg);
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
        if !self.core_reader.endorsement_exists(&chunk_id.block_hash, chunk_id.shard_id, me) {
            return false;
        }
        self.forget(chunk_id);
        true
    }

    /// Drops every witness held for the chunk and releases its code.
    fn forget(&mut self, chunk_id: &SpiceChunkId) {
        if self.partial_chunk_data.pop(chunk_id).is_some() {
            self.send_code_no_longer_needed(chunk_id.clone());
        }
        if let Entry::Occupied(mut waiting) = self.waiting_for_block.entry(chunk_id.block_hash) {
            waiting.get_mut().retain(|msg| msg.witness.chunk_id() != chunk_id);
            if waiting.get().is_empty() {
                waiting.remove();
            }
        }
    }

    /// The code any pending chunk holds for `hashes`.
    fn held_code(&self, hashes: &HashSet<CodeHash>) -> HashMap<CodeHash, CodeBytes> {
        let mut held = HashMap::new();
        for (_, entry) in &self.partial_chunk_data {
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
