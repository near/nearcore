use crate::spice::chunk_validator_actor::{
    MAX_PENDING_CHUNKS, NeedSource, PartialChunkData, SpiceChunkEndorsedByUs,
    SpiceChunkStateWitnessMessage, SpiceChunkValidatorActor, SpiceContractAccessesReceived,
    SpiceContractCodeDelivered, StoredCode,
};
use crate::spice::data_distributor_actor::{CodeNeedChange, SpiceContractCodeNeeds};
use crate::spice::data_distributor_wire::WireVerifier;
use assert_matches::assert_matches;
use near_async::futures::AsyncComputationSpawner;
use near_async::messaging::{Handler, IntoAsyncSender, IntoSender, Sender, noop};
use near_async::time::Clock;
use near_chain::spice::core::SpiceCoreReader;
use near_chain::spice::core_writer_actor::{
    ExecutionResultEndorsed, ProcessedBlock, SpiceCoreWriterActor,
};
use near_chain::test_utils::{
    get_chain_with_genesis, get_fake_next_block_chunk_headers, process_block_sync,
};
use near_chain::types::{
    ApplyChunkShardContext, MaybePinnedMemtrieRoot, RuntimeStorageConfig, StorageDataSource,
};
use near_chain::{
    ApplyChunksSpawner, Block, BlockProcessingArtifact, Chain, ChainGenesis, Provenance,
};
use near_chain_configs::INITIAL_GAS_LIMIT;
use near_chain_configs::test_genesis::{TestGenesisBuilder, ValidatorsSpec};
use near_chain_configs::{Genesis, MutableConfigValue, TrackedShardsConfig};
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::client::SpiceChunkEndorsementMessage;
use near_network::recv_permit::RecvMessagePermit;
use near_network::types::{
    NetworkRequestWithPermit, NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest,
};
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt as _;
use near_o11y::testonly::init_test_logger;
use near_parameters::{ActionCosts, RuntimeConfigStore};
use near_primitives::apply::ApplyChunkReason;
use near_primitives::bandwidth_scheduler::BandwidthRequests;
use near_primitives::congestion_info::CongestionInfo;
use near_primitives::gas::Gas;
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::receipt::Receipt;
use near_primitives::shard_layout::ShardUId;
use near_primitives::sharding::ReceiptProof;
use near_primitives::spice::chunk_endorsement::SpiceChunkEndorsement;
use near_primitives::spice::partial_data::CodeBlob;
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::state::PartialState;
use near_primitives::stateless_validation::contract_distribution::{
    CodeBytes, MAX_CONTRACTS_PER_REQUEST, MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE,
};
use near_primitives::stateless_validation::{
    ChunkProductionKey,
    contract_distribution::{CodeHash, SpiceChunkContractAccesses},
};
use near_primitives::test_utils::{TestBlockBuilder, create_test_signer};
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::types::{Balance, ChunkExecutionResult, ShardId, SpiceChunkId};
use near_primitives::utils::get_execution_results_key;
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::PROTOCOL_VERSION;
use near_runtime::SignedValidPeriodTransactions;
use near_store::DBCol;
use near_store::adapter::StoreAdapter as _;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::get_genesis_state_roots;
use parking_lot::RwLock;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

const TEST_RECEIPTS: Vec<Receipt> = Vec::new();
const GAS_LIMIT: Gas = Gas::from_teragas(300);

/// Look up the chunk producer account name for the first shard in the given block.
fn chunk_producer_for_block(actor: &TestActor, block: &Block) -> String {
    let key = ChunkProductionKey {
        epoch_id: *block.header().epoch_id(),
        shard_id: block.chunks()[0].shard_id(),
        height_created: block.header().height(),
    };
    actor.epoch_manager.get_chunk_producer_info(&key).unwrap().account_id().to_string()
}

/// Send an empty contract accesses message for a block, signaling no contracts are needed.
fn send_empty_contract_accesses(actor: &mut TestActor, block: &Block) {
    let producer = chunk_producer_for_block(actor, block);
    let accesses = make_contract_accesses_with_signer(block, HashSet::new(), &producer);
    actor.send_accesses(accesses);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_valid_witness_adds_endorsement_to_core_state() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    let (_, post_state_root) =
        simulate_chunk_application(&actor, &block, &prev_block, &starting_state_root);

    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());
    send_empty_contract_accesses(&mut actor, &block);
    actor.handle(witness_message.span_wrap());

    let block_execution_results =
        actor.core_reader.get_block_execution_results(block.header()).unwrap().unwrap();
    assert_eq!(block_execution_results.0.len(), 1);
    let shard_id = block.chunks()[0].shard_id();
    assert_eq!(
        block_execution_results.0.get(&shard_id).unwrap().chunk_extra.state_root(),
        &post_state_root
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_valid_witness_sends_endorsements() {
    let mut actor = {
        let genesis = TestGenesisBuilder::new()
            .validators_spec(ValidatorsSpec::desired_roles(
                &["test-validator-1", "test-validator-2"],
                &[],
            ))
            .build();
        setup_with_genesis(genesis, Arc::new(create_test_signer("test-validator-1")))
    };
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    let (_, post_state_root) =
        simulate_chunk_application(&actor, &block, &prev_block, &starting_state_root);

    assert_matches!(actor.network_rc.try_recv(), Err(TryRecvError::Empty));
    send_empty_contract_accesses(&mut actor, &block);
    actor.handle(witness_message.span_wrap());
    let msg = actor.network_rc.try_recv().unwrap();
    // Since we shouldn't send endorsement to ourselves we should only send one endorsement.
    assert_matches!(actor.network_rc.try_recv(), Err(TryRecvError::Empty));
    let PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SpiceChunkEndorsement(
        account,
        endorsement,
    )) = msg
    else {
        panic!();
    };
    assert_eq!(account.as_str(), "test-validator-2");
    let receipts_root = test_receipt_proofs_root(&actor, &block);
    assert_eq!(
        endorsement,
        test_chunk_endorsement("test-validator-1", &block, receipts_root, post_state_root,)
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_invalid_witness_does_not_send_endorsements() {
    let mut actor = {
        let genesis = TestGenesisBuilder::new()
            .validators_spec(ValidatorsSpec::desired_roles(
                &["test-validator-1", "test-validator-2"],
                &[],
            ))
            .build();
        setup_with_genesis(genesis, Arc::new(create_test_signer("test-validator-1")))
    };
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message =
        invalid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    actor.handle(witness_message.span_wrap());
    assert_matches!(actor.network_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_invalid_witness_does_not_record_endorsement_in_core() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message =
        invalid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    actor.handle(witness_message.span_wrap());
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_arriving_before_block_without_accesses_message() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let prev_block = actor.chain_store.get_block(&head.last_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let block = build_block(&actor.chain, &prev_block);
    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    actor.handle(witness_message.span_wrap());
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());

    process_block_sync(
        &mut actor.chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    assert_no_code_needs(&mut actor.needs_rc);
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_arriving_before_execution_results_for_parent() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    send_empty_contract_accesses(&mut actor, &block);
    actor.handle(witness_message.span_wrap());
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());

    record_execution_results(&actor, &prev_block, starting_state_root);
    actor.handle(ExecutionResultEndorsed { block_hash: *prev_block.hash() });
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_arriving_before_block_and_execution_results() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let prev_block = actor.chain_store.get_block(&head.last_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);

    let block = build_block(&actor.chain, &prev_block);
    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    actor.handle(witness_message.span_wrap());
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());

    process_block_sync(
        &mut actor.chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    send_empty_contract_accesses(&mut actor, &block);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());

    record_execution_results(&actor, &prev_block, starting_state_root);
    actor.handle(ExecutionResultEndorsed { block_hash: *prev_block.hash() });
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
}

struct FakeSpawner {
    sc: UnboundedSender<Box<dyn FnOnce() + Send>>,
}

impl FakeSpawner {
    fn new() -> (FakeSpawner, UnboundedReceiver<Box<dyn FnOnce() + Send>>) {
        let (sc, rc) = unbounded_channel();
        (Self { sc }, rc)
    }
}

impl AsyncComputationSpawner for FakeSpawner {
    fn spawn_boxed(&self, _name: &str, f: Box<dyn FnOnce() + Send>) {
        self.sc.send(f).unwrap();
    }
}

struct TestActor {
    actor: SpiceChunkValidatorActor,
    tasks_rc: UnboundedReceiver<Box<dyn FnOnce() + Send>>,
    endorsed_rc: UnboundedReceiver<SpiceChunkEndorsedByUs>,
    network_rc: UnboundedReceiver<PeerManagerMessageRequest>,
    needs_rc: UnboundedReceiver<SpiceContractCodeNeeds>,
    chain: Chain,

    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    core_reader: SpiceCoreReader,
    core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
}

impl TestActor {
    /// Hands `accesses` to the actor as the data distributor does: only once the wire module
    /// verified them.
    fn send_accesses(&mut self, accesses: SpiceChunkContractAccesses) {
        let wire = WireVerifier::new(self.chain_store.clone(), self.epoch_manager.clone());
        if let Ok(accesses) = wire.verify_contract_accesses(accesses) {
            self.handle(SpiceContractAccessesReceived(accesses));
        }
    }
}

impl<M> Handler<M> for TestActor
where
    M: Send + 'static,
    SpiceChunkValidatorActor: Handler<M>,
{
    fn handle(&mut self, msg: M) {
        self.actor.handle(msg);
        loop {
            if let Ok(task) = self.tasks_rc.try_recv() {
                task();
            } else if let Ok(endorsed) = self.endorsed_rc.try_recv() {
                Handler::<SpiceChunkEndorsedByUs>::handle(&mut self.actor, endorsed);
            } else {
                break;
            }
        }
    }
}

fn build_block(chain: &Chain, prev_block: &Block) -> Arc<Block> {
    let block_producer = chain
        .epoch_manager
        .get_block_producer_info(prev_block.header().epoch_id(), prev_block.header().height() + 1)
        .unwrap();
    let signer = Arc::new(create_test_signer(block_producer.account_id().as_str()));
    TestBlockBuilder::from_prev_block(Clock::real(), prev_block, signer)
        .chunks(get_fake_next_block_chunk_headers(&prev_block, chain.epoch_manager.as_ref()))
        .spice_core_statements(vec![])
        .build()
}

fn setup_with_genesis(genesis: Genesis, signer: Arc<ValidatorSigner>) -> TestActor {
    init_test_logger();
    let chain = get_chain_with_genesis(Clock::real(), genesis.clone());
    let epoch_manager = chain.epoch_manager.clone();
    let runtime = chain.runtime_adapter.clone();

    let core_reader = SpiceCoreReader::new(
        runtime.store().chain_store(),
        epoch_manager.clone(),
        genesis.config.gas_limit,
    );

    let (network_sc, network_rc) = unbounded_channel();
    let network_adapter = PeerManagerAdapter {
        async_request_sender: noop().into_async_sender(),
        set_chain_info_sender: noop().into_sender(),
        request_sender: Sender::from_fn({
            let network_sc = network_sc.clone();
            move |event: PeerManagerMessageRequest| {
                network_sc.send(event).unwrap();
            }
        }),
        request_with_permit_sender: Sender::from_fn({
            move |event: NetworkRequestWithPermit| {
                // ignore the permit in tests
                network_sc.send(PeerManagerMessageRequest::NetworkRequests(event.request)).unwrap();
            }
        }),
    };

    let (spawner, tasks_rc) = FakeSpawner::new();
    let (needs_sc, needs_rc) = unbounded_channel();
    let (endorsed_sc, endorsed_rc) = unbounded_channel();

    let validator_signer = MutableConfigValue::new(Some(signer), "validator_signer");
    let core_writer_actor = Arc::new(RwLock::new(SpiceCoreWriterActor::new(
        runtime.store().chain_store(),
        epoch_manager.clone(),
        ShardTracker::new(
            TrackedShardsConfig::AllShards,
            epoch_manager.clone(),
            validator_signer.clone(),
        ),
        validator_signer.clone(),
        core_reader.clone(),
        noop().into_sender(),
        noop().into_sender(),
    )));
    let core_writer_sender =
        Sender::from_fn(move |message| core_writer_actor.write().handle(message));
    let mut actor = TestActor {
        actor: SpiceChunkValidatorActor::new(
            runtime.store().clone(),
            &ChainGenesis::new(&genesis.config),
            runtime.clone(),
            epoch_manager.clone(),
            network_adapter,
            validator_signer,
            core_writer_sender.clone(),
            Sender::from_fn(move |needs| needs_sc.send(needs).unwrap()),
            Sender::from_fn(move |endorsed| endorsed_sc.send(endorsed).unwrap()),
            ApplyChunksSpawner::Custom(Arc::new(spawner)),
        ),
        tasks_rc,
        endorsed_rc,
        network_rc,
        needs_rc,
        chain_store: runtime.store().chain_store(),
        epoch_manager,
        core_reader,
        core_writer_sender,
        chain,
    };

    let mut prev_block = actor.chain.genesis_block();
    for _ in 0..3 {
        let block = build_block(&actor.chain, &prev_block);
        process_block_sync(
            &mut actor.chain,
            block.clone().into(),
            Provenance::PRODUCED,
            &mut BlockProcessingArtifact::default(),
        )
        .unwrap();
        prev_block = block;
    }

    actor
}

fn setup() -> TestActor {
    let validator = "test-validator";
    let genesis = TestGenesisBuilder::new()
        .validators_spec(ValidatorsSpec::desired_roles(&[validator], &[]))
        .build();
    setup_with_genesis(genesis, Arc::new(create_test_signer(&validator)))
}

fn test_chunk_endorsement(
    validator: &str,
    block: &Block,
    outgoing_receipts_root: CryptoHash,
    state_root: CryptoHash,
) -> SpiceChunkEndorsement {
    assert_eq!(block.chunks().len(), 1);
    SpiceChunkEndorsement::new(
        SpiceChunkId { block_hash: *block.hash(), shard_id: block.chunks()[0].shard_id() },
        ChunkExecutionResult {
            chunk_extra: ChunkExtra::new(
                &state_root,
                CryptoHash::default(),
                vec![],
                Gas::ZERO,
                GAS_LIMIT,
                Balance::ZERO,
                Some(CongestionInfo::default()),
                BandwidthRequests::empty(),
                None,
            ),
            outgoing_receipts_root,
        },
        &create_test_signer(&validator),
    )
}

fn test_receipt_proofs_root(actor: &TestActor, block: &Block) -> CryptoHash {
    let epoch_id = block.header().epoch_id();
    let shard_layout = actor.epoch_manager.get_shard_layout(epoch_id).unwrap();
    let shard_ids: Vec<_> = shard_layout.shard_ids().collect();
    assert_eq!(shard_ids.len(), 1);
    let (root, _) = Chain::create_receipts_proofs_from_outgoing_receipts(
        &shard_layout,
        shard_ids[0],
        TEST_RECEIPTS,
    )
    .unwrap();
    root
}

fn test_receipt_proofs(actor: &TestActor, block: &Block) -> HashMap<ShardId, ReceiptProof> {
    let epoch_id = block.header().epoch_id();
    let chunks = block.chunks();
    assert_eq!(chunks.len(), 1);
    let chunk_header = &chunks[0];
    let shard_layout = actor.epoch_manager.get_shard_layout(epoch_id).unwrap();
    let (_, mut proofs) = Chain::create_receipts_proofs_from_outgoing_receipts(
        &shard_layout,
        chunk_header.shard_id(),
        TEST_RECEIPTS,
    )
    .unwrap();
    assert_eq!(proofs.len(), 1);
    HashMap::from([(chunk_header.shard_id(), proofs.remove(0))])
}

fn record_execution_results(actor: &TestActor, block: &Block, state_root: CryptoHash) {
    let epoch_id = block.header().epoch_id();
    let chunks = block.chunks();
    assert_eq!(chunks.len(), 1);
    let chunk_header = &chunks[0];
    let receipts_root = test_receipt_proofs_root(&actor, block);
    let chunk_validator_assignments = actor
        .epoch_manager
        .get_chunk_validator_assignments(
            epoch_id,
            chunk_header.shard_id(),
            chunk_header.height_created(),
        )
        .unwrap();
    for (account, _) in chunk_validator_assignments.assignments() {
        let endorsement =
            test_chunk_endorsement(account.as_str(), &block, receipts_root, state_root);
        actor
            .core_writer_sender
            .send(SpiceChunkEndorsementMessage(endorsement, RecvMessagePermit::none()));
    }
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
}

fn test_starting_state_root(actor: &TestActor) -> CryptoHash {
    get_genesis_state_roots(&actor.chain_store.store()).unwrap()[0]
}

fn simulate_chunk_application(
    actor: &TestActor,
    block: &Block,
    prev_block: &Block,
    starting_state_root: &CryptoHash,
) -> (PartialState, CryptoHash) {
    let chunks = block.chunks();
    assert_eq!(chunks.len(), 1);
    let chunk_header = &chunks[0];
    let transactions = SignedValidPeriodTransactions::empty();
    let shard_layout = actor.epoch_manager.get_shard_layout(block.header().epoch_id()).unwrap();
    let shard_uid = ShardUId::from_shard_id_and_layout(chunk_header.shard_id(), &shard_layout);
    let apply_result = actor
        .chain
        .runtime_adapter
        .apply_chunk(
            RuntimeStorageConfig {
                state_root: *starting_state_root,
                source: StorageDataSource::Db,
                state_patch: near_primitives::sandbox::state_patch::SandboxStatePatch::default(),
            },
            ApplyChunkReason::UpdateTrackedShard,
            ApplyChunkShardContext {
                shard_uid,
                last_validator_proposals: chunk_header.prev_validator_proposals(),
                gas_limit: GAS_LIMIT,
                is_new_chunk: true,
                on_post_state_ready: None,
                memtrie_pin: MaybePinnedMemtrieRoot::no_memtries(),
            },
            {
                let is_new_chunk = true;
                Chain::get_apply_chunk_block_context(&block, prev_block.header(), is_new_chunk)
            },
            &TEST_RECEIPTS,
            transactions,
        )
        .unwrap();

    (apply_result.proof.unwrap().nodes, apply_result.new_root)
}

fn test_witness_message(
    block: &Block,
    pre_state: PartialState,
    receipt_proofs: HashMap<ShardId, ReceiptProof>,
    receipts_hash: CryptoHash,
    contract_accesses: BTreeSet<CodeHash>,
) -> SpiceChunkStateWitnessMessage {
    let chunks = block.chunks();
    assert_eq!(chunks.len(), 1);
    let chunk_header = &chunks[0];
    let transactions = vec![];
    let witness = SpiceChunkStateWitness::new(
        SpiceChunkId { block_hash: *block.hash(), shard_id: chunk_header.shard_id() },
        pre_state,
        receipt_proofs,
        receipts_hash,
        transactions,
        contract_accesses,
        None,
    );
    SpiceChunkStateWitnessMessage { witness }
}

fn valid_witness_message(
    actor: &TestActor,
    block: &Block,
    prev_block: &Block,
    starting_state_root: &CryptoHash,
) -> SpiceChunkStateWitnessMessage {
    valid_witness_message_with_accesses(
        actor,
        block,
        prev_block,
        starting_state_root,
        &HashSet::new(),
    )
}

fn valid_witness_message_with_accesses(
    actor: &TestActor,
    block: &Block,
    prev_block: &Block,
    starting_state_root: &CryptoHash,
    contract_accesses: &HashSet<CodeHash>,
) -> SpiceChunkStateWitnessMessage {
    let (state_transition, _post_state_root) =
        simulate_chunk_application(&actor, &block, &prev_block, &starting_state_root);
    let receipt_proofs = test_receipt_proofs(&actor, &prev_block);
    let receipts_hash = hash(&borsh::to_vec(&TEST_RECEIPTS).unwrap());
    test_witness_message(
        &block,
        state_transition,
        receipt_proofs,
        receipts_hash,
        contract_accesses.iter().cloned().collect(),
    )
}

fn make_contract_accesses(block: &Block, hashes: HashSet<CodeHash>) -> SpiceChunkContractAccesses {
    make_contract_accesses_with_signer(block, hashes, "test-validator")
}

fn make_contract_accesses_with_signer(
    block: &Block,
    hashes: HashSet<CodeHash>,
    signer_name: &str,
) -> SpiceChunkContractAccesses {
    let signer = create_test_signer(signer_name);
    let chunk_id =
        SpiceChunkId { block_hash: *block.hash(), shard_id: block.chunks()[0].shard_id() };
    SpiceChunkContractAccesses::new(chunk_id, hashes, &signer)
}

/// The hashes of every `Missing` sent, in order.
fn drain_code_needs(
    needs_rc: &mut UnboundedReceiver<SpiceContractCodeNeeds>,
) -> Vec<HashSet<CodeHash>> {
    drain_all_code_needs(needs_rc)
        .into_iter()
        .filter_map(|need| match need {
            SpiceContractCodeNeeds::Changed {
                change: CodeNeedChange::Missing { hashes }, ..
            } => Some(hashes),
            SpiceContractCodeNeeds::Changed { change: CodeNeedChange::NoLongerNeeded, .. }
            | SpiceContractCodeNeeds::Stored { .. } => None,
        })
        .collect()
}

/// Every delivery confirmation sent, in order, with the needs it carries by chunk.
fn drain_stored(
    needs_rc: &mut UnboundedReceiver<SpiceContractCodeNeeds>,
) -> Vec<(CodeHash, HashMap<SpiceChunkId, HashSet<CodeHash>>)> {
    drain_all_code_needs(needs_rc)
        .into_iter()
        .filter_map(|need| match need {
            SpiceContractCodeNeeds::Stored { code_hash, needs } => {
                Some((code_hash, needs.into_iter().collect()))
            }
            SpiceContractCodeNeeds::Changed { .. } => None,
        })
        .collect()
}

fn drain_all_code_needs(
    needs_rc: &mut UnboundedReceiver<SpiceContractCodeNeeds>,
) -> Vec<SpiceContractCodeNeeds> {
    let mut needs = Vec::new();
    while let Ok(need) = needs_rc.try_recv() {
        needs.push(need);
    }
    needs
}

fn assert_no_code_needs(needs_rc: &mut UnboundedReceiver<SpiceContractCodeNeeds>) {
    assert_matches!(drain_code_needs(needs_rc).as_slice(), []);
}

fn invalid_witness_message(
    actor: &TestActor,
    block: &Block,
    prev_block: &Block,
    starting_state_root: &CryptoHash,
) -> SpiceChunkStateWitnessMessage {
    invalid_witness_message_with_accesses(
        actor,
        block,
        prev_block,
        starting_state_root,
        &HashSet::new(),
    )
}

fn invalid_witness_message_with_accesses(
    actor: &TestActor,
    block: &Block,
    prev_block: &Block,
    starting_state_root: &CryptoHash,
    contract_accesses: &HashSet<CodeHash>,
) -> SpiceChunkStateWitnessMessage {
    let (state_transition, _post_state_root) =
        simulate_chunk_application(&actor, &block, &prev_block, &starting_state_root);
    let receipt_proofs = test_receipt_proofs(&actor, &prev_block);
    // Wrong applied-receipts hash makes pre-validation reject the witness.
    let receipts_hash = CryptoHash::default();
    test_witness_message(
        &block,
        state_transition,
        receipt_proofs,
        receipts_hash,
        contract_accesses.iter().cloned().collect(),
    )
}

/// Contract code whose hash the witness lists, as a producer would send it.
fn test_contract(name: &[u8]) -> (CodeHash, CodeBytes) {
    let code = CodeBytes(Arc::from(name));
    (CodeHash(hash(&code.0)), code)
}

/// Four contracts of a quarter of a wanter's cap each, and a one-byte contract.
fn quarter_cap_blobs_and_one_byte() -> (Vec<CodeBlob>, CodeBlob) {
    let quarter = MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE as usize / 4;
    let quarter_blobs =
        (0..4u8).map(|byte| CodeBlob::new(vec![byte; quarter].into_boxed_slice())).collect();
    (quarter_blobs, CodeBlob::new(Box::new([4u8])))
}

fn send_contract_code(actor: &mut TestActor, contracts: Vec<CodeBytes>) {
    for code in contracts {
        actor.handle(SpiceContractCodeDelivered { code: CodeBlob::new(code.0.as_ref().into()) });
    }
}

/// Empty accesses message signals no contracts needed — witness should finalize immediately.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_empty_contract_accesses_finalizes_witness() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    // Send empty accesses then witness.
    let accesses = make_contract_accesses(&block, HashSet::new());
    actor.send_accesses(accesses);
    actor.handle(witness_message.span_wrap());

    // No contract requests should be sent.
    assert_matches!(drain_code_needs(&mut actor.needs_rc).as_slice(), []);

    // Witness should be finalized (endorsement recorded).
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_before_empty_accesses() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    actor.handle(witness_message.span_wrap());
    assert_no_code_needs(&mut actor.needs_rc);
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());

    let accesses = make_contract_accesses(&block, HashSet::new());
    actor.send_accesses(accesses);
    assert_no_code_needs(&mut actor.needs_rc);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_without_accesses_message_requests_its_missing_contracts() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let hash_a: CodeHash = hash(b"contract_a").into();
    let hash_b: CodeHash = hash(b"contract_b").into();
    let contracts = HashSet::from([hash_a, hash_b]);
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &contracts,
    );
    actor.handle(witness_message.span_wrap());

    let requests = drain_code_needs(&mut actor.needs_rc);
    assert_eq!(requests, vec![contracts.clone()]);
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_none());

    let accesses = make_contract_accesses(&block, contracts);
    actor.send_accesses(accesses);
    assert_no_code_needs(&mut actor.needs_rc);

    // A message that disagrees with the witness does not displace the witness's own accesses.
    let hash_c: CodeHash = hash(b"contract_c").into();
    let disagreeing = make_contract_accesses(&block, HashSet::from([hash_c]));
    actor.send_accesses(disagreeing);
    assert_no_code_needs(&mut actor.needs_rc);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_sends_request_for_missing() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();

    let hash_a: CodeHash = hash(b"contract_a").into();
    let hash_b: CodeHash = hash(b"contract_b").into();
    let accesses = make_contract_accesses(&block, HashSet::from([hash_a.clone(), hash_b.clone()]));
    actor.send_accesses(accesses);

    let requests = drain_code_needs(&mut actor.needs_rc);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0], HashSet::from([hash_a, hash_b]));
}

fn setup_two_validators() -> TestActor {
    let genesis = TestGenesisBuilder::new()
        .validators_spec(ValidatorsSpec::desired_roles(
            &["test-validator-1", "test-validator-2"],
            &[],
        ))
        .build();
    setup_with_genesis(genesis, Arc::new(create_test_signer("test-validator-1")))
}

/// Drain all SpiceChunkEndorsement messages from network_rc.
fn drain_endorsements(
    network_rc: &mut UnboundedReceiver<PeerManagerMessageRequest>,
) -> Vec<SpiceChunkEndorsement> {
    let mut endorsements = Vec::new();
    while let Ok(msg) = network_rc.try_recv() {
        if let PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SpiceChunkEndorsement(
            _,
            endorsement,
        )) = msg
        {
            endorsements.push(endorsement);
        }
    }
    endorsements
}

/// A later accesses message starts no fetch, so a wrong one arriving second changes nothing.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn later_accesses_message_starts_no_fetch() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    // Witness expects empty contract accesses.
    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    // Correct accesses (empty set) from validator-1.
    let correct_accesses =
        make_contract_accesses_with_signer(&block, HashSet::new(), "test-validator-1");
    actor.send_accesses(correct_accesses);

    // Malicious accesses (bogus hashes) from validator-2.
    let bogus_hash: CodeHash = hash(b"bogus_contract").into();
    let malicious_accesses =
        make_contract_accesses_with_signer(&block, HashSet::from([bogus_hash]), "test-validator-2");
    actor.send_accesses(malicious_accesses);
    assert_no_code_needs(&mut actor.needs_rc);

    // Send witness — should finalize using the correct (first) accesses.
    // Endorsement is sent over the network (core needs >1 endorsement with 2 validators).
    actor.handle(witness_message.span_wrap());
    assert!(!drain_endorsements(&mut actor.network_rc).is_empty());
}

/// Only the first accesses message of a chunk sends its need: a later one has no new hash to add.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_later_accesses_message_sends_no_need() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let (code_hash, _) = test_contract(b"contract");
    for sender in ["test-validator-1", "test-validator-2"] {
        let accesses =
            make_contract_accesses_with_signer(&block, HashSet::from([code_hash.clone()]), sender);
        actor.send_accesses(accesses);
    }

    let needs = drain_all_code_needs(&mut actor.needs_rc);

    assert_eq!(needs.len(), 1);
    assert_matches!(
        &needs[0],
        SpiceContractCodeNeeds::Changed { change: CodeNeedChange::Missing { hashes }, .. }
            if hashes == &HashSet::from([code_hash])
    );
}

/// A wrong first accesses message only starts a useless fetch: the witness's own list asks for
/// the code it needs, and the witness validates once that code arrives.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn wrong_accesses_message_does_not_stop_a_witness_whose_code_arrives() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let bogus_hash: CodeHash = hash(b"bogus_contract").into();
    let wrong_accesses = make_contract_accesses_with_signer(
        &block,
        HashSet::from([bogus_hash.clone()]),
        "test-validator-2",
    );
    actor.send_accesses(wrong_accesses);
    drain_code_needs(&mut actor.needs_rc);

    let (code_hash, code) = test_contract(b"contract_a");
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([code_hash.clone()]),
    );
    actor.handle(witness_message.span_wrap());
    assert_eq!(drain_code_needs(&mut actor.needs_rc), vec![HashSet::from([bogus_hash, code_hash])]);

    send_contract_code(&mut actor, vec![code]);
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
}

/// A later witness for the chunk never replaces an earlier one: whichever order a fake and the
/// honest witness arrive in, both wait for their code and the honest one is endorsed.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn honest_witness_is_endorsed_whatever_order_a_fake_arrives_in() {
    for fake_first in [true, false] {
        let mut actor = setup_two_validators();
        let head = actor.chain_store.head().unwrap();
        let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
        let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
        let starting_state_root = test_starting_state_root(&actor);
        record_execution_results(&actor, &prev_block, starting_state_root);

        let (code_hash, code) = test_contract(b"contract_a");
        let contracts = HashSet::from([code_hash]);
        let honest = valid_witness_message_with_accesses(
            &actor,
            &block,
            &prev_block,
            &starting_state_root,
            &contracts,
        );
        let fake = invalid_witness_message_with_accesses(
            &actor,
            &block,
            &prev_block,
            &starting_state_root,
            &contracts,
        );
        let (first, second) = if fake_first { (fake, honest) } else { (honest, fake) };
        actor.handle(first.span_wrap());
        actor.handle(second.span_wrap());
        assert!(drain_endorsements(&mut actor.network_rc).is_empty());

        send_contract_code(&mut actor, vec![code]);
        assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1, "fake_first: {fake_first}");
    }
}

/// A witness is validated once its own code arrives, while another witness of the chunk still
/// waits for different code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn witness_is_validated_once_its_own_code_arrives_while_another_waits() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (hash_a, code_a) = test_contract(b"contract_a");
    let (hash_b, code_b) = test_contract(b"contract_b");
    let accesses_sender = "test-validator-2";
    let accesses = make_contract_accesses_with_signer(
        &block,
        HashSet::from([hash_b.clone()]),
        accesses_sender,
    );
    actor.send_accesses(accesses);
    for code_hash in [hash_a.clone(), hash_b.clone()] {
        let witness_message = valid_witness_message_with_accesses(
            &actor,
            &block,
            &prev_block,
            &starting_state_root,
            &HashSet::from([code_hash]),
        );
        actor.handle(witness_message.span_wrap());
    }
    let needs = drain_all_code_needs(&mut actor.needs_rc);
    let last = needs.last().expect("the chunk sent its needs");
    assert_matches!(
        last,
        SpiceContractCodeNeeds::Changed { change: CodeNeedChange::Missing { hashes }, .. }
            if hashes == &HashSet::from([hash_a, hash_b])
    );

    send_contract_code(&mut actor, vec![code_a]);
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
    // Endorsing the chunk dropped the witness waiting for B.
    send_contract_code(&mut actor, vec![code_b]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());
}

/// A delivery that drops an accesses list over its cap is confirmed with the code the chunk
/// still misses: what its witness lists, without the list's code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_delivery_that_drops_a_wanter_over_its_cap_confirms_its_needs_without_its_hashes() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (quarter_blobs, byte_blob) = quarter_cap_blobs_and_one_byte();
    let listed: Vec<CodeHash> =
        quarter_blobs.iter().chain([&byte_blob]).map(|blob| blob.code_hash().clone()).collect();
    let accesses = make_contract_accesses_with_signer(
        &block,
        listed.iter().cloned().collect(),
        "test-validator-2",
    );
    actor.send_accesses(accesses);
    let (witness_hash, _) = test_contract(b"contract_a");
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([witness_hash.clone()]),
    );
    actor.handle(witness_message.span_wrap());
    drain_code_needs(&mut actor.needs_rc);
    for code in quarter_blobs {
        actor.handle(SpiceContractCodeDelivered { code });
    }
    drain_code_needs(&mut actor.needs_rc);
    let byte_hash = byte_blob.code_hash().clone();

    actor.handle(SpiceContractCodeDelivered { code: byte_blob });

    let needs = HashMap::from([(shard_chunk(&block), HashSet::from([witness_hash]))]);
    assert_eq!(drain_stored(&mut actor.needs_rc), vec![(byte_hash, needs)]);
}

/// One delivery serves every pending chunk that misses the code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn one_delivery_serves_every_chunk_that_misses_the_code() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let (code_hash, code) = test_contract(b"contract");
    for needing in [&block, &prev_block] {
        let accesses = make_contract_accesses_with_signer(
            needing,
            HashSet::from([code_hash.clone()]),
            "test-validator-2",
        );
        actor.send_accesses(accesses);
    }
    assert_eq!(drain_code_needs(&mut actor.needs_rc).len(), 2);

    let chunk_ids: Vec<SpiceChunkId> = [&block, &prev_block]
        .iter()
        .map(|needing| SpiceChunkId {
            block_hash: *needing.hash(),
            shard_id: needing.chunks()[0].shard_id(),
        })
        .collect();

    send_contract_code(&mut actor, vec![code]);

    for chunk_id in &chunk_ids {
        assert_eq!(actor.actor.missing_code(chunk_id), Some(HashSet::new()));
    }
}

/// A delivery is confirmed once, with the needs of each chunk it changed and no other chunk.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_delivery_is_confirmed_with_the_needs_of_each_chunk_it_changed() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let child = process_child_block(&mut actor, &block);
    let (code_hash, code) = test_contract(b"contract");
    let (other_hash, _) = test_contract(b"other");
    let listed = [
        (&prev_block, HashSet::from([code_hash.clone()])),
        (&block, HashSet::from([code_hash.clone(), other_hash.clone()])),
        (&child, HashSet::from([other_hash.clone()])),
    ];
    for (needing, hashes) in listed {
        let accesses = make_contract_accesses_with_signer(needing, hashes, "test-validator-2");
        actor.send_accesses(accesses);
    }
    drain_code_needs(&mut actor.needs_rc);

    send_contract_code(&mut actor, vec![code]);

    let needs = HashMap::from([
        (shard_chunk(&prev_block), HashSet::new()),
        (shard_chunk(&block), HashSet::from([other_hash])),
    ]);
    assert_eq!(drain_stored(&mut actor.needs_rc), vec![(code_hash, needs)]);
}

/// A delivery no pending chunk wants is still confirmed, with no needs.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_delivery_no_chunk_wanted_is_confirmed_empty() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let (listed_hash, _) = test_contract(b"listed");
    let (unwanted_hash, unwanted) = test_contract(b"unwanted");
    let accesses = make_contract_accesses_with_signer(
        &block,
        HashSet::from([listed_hash]),
        "test-validator-2",
    );
    actor.send_accesses(accesses);
    drain_code_needs(&mut actor.needs_rc);

    send_contract_code(&mut actor, vec![unwanted]);

    assert_eq!(drain_stored(&mut actor.needs_rc), vec![(unwanted_hash, HashMap::new())]);
}

fn shard_chunk(block: &Block) -> SpiceChunkId {
    SpiceChunkId { block_hash: *block.hash(), shard_id: block.chunks()[0].shard_id() }
}

/// A processed child of `parent`, whose chunk no one has endorsed.
fn process_child_block(actor: &mut TestActor, parent: &Block) -> Arc<Block> {
    let child = build_block(&actor.chain, parent);
    process_block_sync(
        &mut actor.chain,
        child.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    child
}

/// Code another pending chunk already holds is taken from it: an accesses message listing it
/// requests none of it.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_listing_code_another_pending_chunk_holds_request_none_of_it() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let (code_hash, code) = test_contract(b"contract");
    let holding = make_contract_accesses_with_signer(
        &prev_block,
        HashSet::from([code_hash.clone()]),
        "test-validator-2",
    );
    actor.send_accesses(holding);
    drain_code_needs(&mut actor.needs_rc);
    send_contract_code(&mut actor, vec![code]);

    let taking =
        make_contract_accesses_with_signer(&block, HashSet::from([code_hash]), "test-validator-2");
    actor.send_accesses(taking);

    assert_no_code_needs(&mut actor.needs_rc);
    assert_eq!(actor.actor.missing_code(&shard_chunk(&block)), Some(HashSet::new()));
}

/// A witness listing only code another pending chunk holds is validated at once, without a
/// request.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_witness_listing_code_another_pending_chunk_holds_is_endorsed_without_a_request() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);
    // Our endorsement of the previous block's chunk exists, so a later chunk holds the code.
    let holder = process_child_block(&mut actor, &block);
    let (code_hash, code) = test_contract(b"contract");
    let holding = make_contract_accesses_with_signer(
        &holder,
        HashSet::from([code_hash.clone()]),
        "test-validator-2",
    );
    actor.send_accesses(holding);
    drain_code_needs(&mut actor.needs_rc);
    send_contract_code(&mut actor, vec![code]);

    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([code_hash]),
    );
    actor.handle(witness_message.span_wrap());

    assert_no_code_needs(&mut actor.needs_rc);
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
}

/// Code taken from another chunk is the chunk's own copy: it stays after that chunk is
/// released.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_taken_from_another_chunk_stays_after_that_chunk_is_released() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);
    // Our endorsement of the previous block's chunk exists, so a later chunk holds the code.
    let holder = process_child_block(&mut actor, &block);
    let (code_hash, code) = test_contract(b"contract");
    let holding = make_contract_accesses_with_signer(
        &holder,
        HashSet::from([code_hash.clone()]),
        "test-validator-2",
    );
    actor.send_accesses(holding);
    send_contract_code(&mut actor, vec![code]);
    let taking = make_contract_accesses_with_signer(
        &block,
        HashSet::from([code_hash.clone()]),
        "test-validator-2",
    );
    actor.send_accesses(taking);
    drain_code_needs(&mut actor.needs_rc);

    actor.handle(SpiceChunkEndorsedByUs { chunk_id: shard_chunk(&holder) });
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([code_hash]),
    );
    actor.handle(witness_message.span_wrap());

    assert_no_code_needs(&mut actor.needs_rc);
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
}

/// Code taken from another chunk counts against the taking wanter's cap as if it were
/// delivered.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn code_taken_from_another_chunk_counts_against_the_wanters_cap() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let (quarter_blobs, byte_blob) = quarter_cap_blobs_and_one_byte();
    let quarter_hashes: HashSet<CodeHash> =
        quarter_blobs.iter().map(|blob| blob.code_hash().clone()).collect();
    let byte_hash = byte_blob.code_hash().clone();
    let holding =
        make_contract_accesses_with_signer(&prev_block, quarter_hashes.clone(), "test-validator-2");
    actor.send_accesses(holding);
    for code in quarter_blobs {
        actor.handle(SpiceContractCodeDelivered { code });
    }
    drain_code_needs(&mut actor.needs_rc);

    let mut listed = quarter_hashes;
    listed.insert(byte_hash.clone());
    actor.send_accesses(make_contract_accesses_with_signer(&block, listed, "test-validator-2"));
    assert_eq!(drain_code_needs(&mut actor.needs_rc), vec![HashSet::from([byte_hash.clone()])]);

    actor.handle(SpiceContractCodeDelivered { code: byte_blob });

    let needs = HashMap::from([(shard_chunk(&block), HashSet::new())]);
    assert_eq!(drain_stored(&mut actor.needs_rc), vec![(byte_hash, needs)]);
}

/// A chunk evicted from the pending chunks releases its code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn an_evicted_chunk_releases_its_code() {
    let mut actor = setup_two_validators();
    let (code_hash, _) = test_contract(b"contract");
    let mut prev_block =
        actor.chain_store.get_block(&actor.chain_store.head().unwrap().last_block_hash).unwrap();
    let mut chunks = Vec::new();
    for _ in 0..=MAX_PENDING_CHUNKS {
        let block = build_block(&actor.chain, &prev_block);
        process_block_sync(
            &mut actor.chain,
            block.clone().into(),
            Provenance::PRODUCED,
            &mut BlockProcessingArtifact::default(),
        )
        .unwrap();
        let accesses = make_contract_accesses_with_signer(
            &block,
            HashSet::from([code_hash.clone()]),
            "test-validator-2",
        );
        chunks.push(accesses.chunk_id().clone());
        actor.send_accesses(accesses);
        prev_block = block;
    }

    let released: Vec<SpiceChunkId> = drain_all_code_needs(&mut actor.needs_rc)
        .into_iter()
        .filter_map(|need| match need {
            SpiceContractCodeNeeds::Changed { chunk, change: CodeNeedChange::NoLongerNeeded } => {
                Some(chunk)
            }
            _ => None,
        })
        .collect();

    assert_eq!(released, vec![chunks[0].clone()]);
}

/// No witness starts validating once our endorsement exists: neither one held before the
/// endorsement nor one arriving after it.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn no_witness_starts_validating_once_our_endorsement_exists() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (held_hash, held_code) = test_contract(b"contract_a");
    let held = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([held_hash]),
    );
    actor.handle(held.span_wrap());
    drain_code_needs(&mut actor.needs_rc);
    let endorsed = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    actor.handle(endorsed.span_wrap());
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
    // Endorsing the chunk drops it and releases its code.
    let chunk_id =
        SpiceChunkId { block_hash: *block.hash(), shard_id: block.chunks()[0].shard_id() };
    assert_eq!(
        drain_all_code_needs(&mut actor.needs_rc).last(),
        Some(&SpiceContractCodeNeeds::Changed {
            chunk: chunk_id,
            change: CodeNeedChange::NoLongerNeeded
        })
    );
    send_contract_code(&mut actor, vec![held_code]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());

    let (late_hash, late_code) = test_contract(b"contract_b");
    let late = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([late_hash]),
    );
    actor.handle(late.span_wrap());
    assert_no_code_needs(&mut actor.needs_rc);
    send_contract_code(&mut actor, vec![late_code]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());
}

/// Endorsing a chunk releases the code its accesses listed, even code nobody delivers.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn endorsing_a_chunk_releases_code_its_accesses_listed_and_nobody_delivered() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (never_delivered, _) = test_contract(b"never_delivered");
    let accesses = make_contract_accesses_with_signer(
        &block,
        HashSet::from([never_delivered]),
        "test-validator-2",
    );
    actor.send_accesses(accesses);
    drain_code_needs(&mut actor.needs_rc);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    actor.handle(witness_message.span_wrap());
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);

    let chunk_id =
        SpiceChunkId { block_hash: *block.hash(), shard_id: block.chunks()[0].shard_id() };
    assert_eq!(
        drain_all_code_needs(&mut actor.needs_rc).last(),
        Some(&SpiceContractCodeNeeds::Changed {
            chunk: chunk_id,
            change: CodeNeedChange::NoLongerNeeded
        })
    );
}

/// An accesses message arriving once our endorsement exists requests no code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn accesses_message_after_our_endorsement_requests_no_code() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);
    actor.handle(witness_message.span_wrap());
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);

    let (code_hash, _) = test_contract(b"contract_a");
    let accesses =
        make_contract_accesses_with_signer(&block, HashSet::from([code_hash]), "test-validator-1");
    actor.send_accesses(accesses);
    assert_no_code_needs(&mut actor.needs_rc);
}

/// A candidate witness that is not ready when its code arrives waits for its block again, and is
/// validated once the block is ready.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn candidate_witness_not_ready_when_its_code_arrives_is_validated_later() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (code_hash, code) = test_contract(b"contract_a");
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([code_hash]),
    );
    actor.handle(witness_message.span_wrap());

    let shard_id = prev_block.chunks()[0].shard_id();
    let mut store_update = actor.chain_store.store().store_update();
    store_update.delete(
        DBCol::execution_results(),
        &get_execution_results_key(prev_block.hash(), shard_id),
    );
    store_update.commit();
    send_contract_code(&mut actor, vec![code]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());

    record_execution_results(&actor, &prev_block, starting_state_root);
    actor.handle(ExecutionResultEndorsed { block_hash: *prev_block.hash() });
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
}

/// Code past what is left of the accesses list's cap is not stored, and the list is dropped: its
/// hashes are no longer needed.
#[test]
fn a_wanter_past_its_cap_is_dropped_and_its_hashes_are_no_longer_needed() {
    let quarter = MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE / 4;
    let quarter_code = CodeBytes(Arc::from(vec![0u8; quarter as usize]));
    let byte_code = CodeBytes(Arc::from(vec![0u8]));
    // Hashes are made up: storing does not check them against the bytes.
    let code_hash = |index: u8| CodeHash(hash(&[index]));
    let accessed: Vec<CodeHash> = (0..6).map(code_hash).collect();

    let mut entry = PartialChunkData::accessing(accessed.iter().cloned().collect());
    for hash in &accessed[..4] {
        assert!(entry.store_code(hash, &quarter_code).stored);
    }
    assert_eq!(entry.missing(), HashSet::from([accessed[4].clone(), accessed[5].clone()]));

    let StoredCode { stored, wanter_dropped } = entry.store_code(&accessed[4], &byte_code);
    assert!(!stored && wanter_dropped);
    assert!(entry.missing().is_empty());
    let StoredCode { stored, wanter_dropped } = entry.store_code(&accessed[5], &byte_code);
    assert!(!stored && !wanter_dropped);
    // A dropped list still counts as received, so a later accesses message cannot recreate it.
    assert!(entry.accesses_received());
}

/// Held code a new wanter takes is stored for every wanter of the chunk that misses it, and the
/// change is reported even when the new wanter adds nothing to the chunk's missing code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn held_code_a_new_wanter_takes_reports_every_wanter_it_satisfies() {
    let actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let code_hash: CodeHash = hash(b"contract_a").into();
    let listed = HashSet::from([code_hash.clone()]);
    let witness = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &test_starting_state_root(&actor),
        &listed,
    )
    .witness;

    let mut entry = PartialChunkData::new();
    assert_eq!(
        entry.add_wanter(NeedSource::Accesses, listed.clone(), &HashMap::new()),
        Some(listed.clone())
    );
    let held = HashMap::from([(code_hash, CodeBytes(Arc::from(vec![0u8])))]);
    assert_eq!(
        entry.add_wanter(NeedSource::Candidate(Box::new(witness)), listed, &held),
        Some(HashSet::new())
    );
}

/// A new wanter dropped past its cap by the held code it takes leaves the chunk's missing code as
/// it was, so nothing is reported.
#[test]
fn a_new_wanter_dropped_over_its_cap_by_held_code_changes_no_need() {
    let quarter = MAX_UNCOMPRESSED_CONTRACT_CODE_PER_REQUEST_SIZE / 4;
    let quarter_code = CodeBytes(Arc::from(vec![0u8; quarter as usize]));
    // Hashes are made up: storing does not check them against the bytes.
    let accessed: Vec<CodeHash> = (0..5u8).map(|index| CodeHash(hash(&[index]))).collect();
    let mut held: HashMap<CodeHash, CodeBytes> =
        accessed[..4].iter().map(|hash| (hash.clone(), quarter_code.clone())).collect();
    held.insert(accessed[4].clone(), CodeBytes(Arc::from(vec![0u8])));

    let mut entry = PartialChunkData::new();
    let need = entry.add_wanter(NeedSource::Accesses, accessed.into_iter().collect(), &held);

    assert_eq!(need, None);
    assert!(entry.accesses_received());
}

/// A witness candidate whose code goes past its cap is dropped: it is never validated, and the
/// delivery's confirmation carries the chunk's missing code without the candidate's code.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_delivery_that_drops_a_candidate_over_its_cap_confirms_needs_without_its_hashes() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (accessed_hash, _) = test_contract(b"contract_a");
    let accesses = make_contract_accesses_with_signer(
        &block,
        HashSet::from([accessed_hash.clone()]),
        "test-validator-2",
    );
    actor.send_accesses(accesses);
    let (quarter_blobs, byte_blob) = quarter_cap_blobs_and_one_byte();
    let hashes: Vec<CodeHash> =
        quarter_blobs.iter().chain([&byte_blob]).map(|blob| blob.code_hash().clone()).collect();
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &hashes.iter().cloned().collect(),
    );
    actor.handle(witness_message.span_wrap());
    drain_code_needs(&mut actor.needs_rc);
    for code in quarter_blobs {
        actor.handle(SpiceContractCodeDelivered { code });
    }
    drain_code_needs(&mut actor.needs_rc);
    let byte_hash = byte_blob.code_hash().clone();

    actor.handle(SpiceContractCodeDelivered { code: byte_blob });

    assert!(drain_endorsements(&mut actor.network_rc).is_empty());
    let needs = HashMap::from([(shard_chunk(&block), HashSet::from([accessed_hash]))]);
    assert_eq!(drain_stored(&mut actor.needs_rc), vec![(byte_hash, needs)]);
}

/// Code received for a fake witness serves the honest one that follows, with no new fetch.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn honest_witness_after_a_failed_fake_uses_the_code_already_received() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (code_hash, code) = test_contract(b"contract_a");
    let contracts = HashSet::from([code_hash]);
    let fake = invalid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &contracts,
    );
    actor.handle(fake.span_wrap());
    drain_code_needs(&mut actor.needs_rc);
    send_contract_code(&mut actor, vec![code]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());

    let honest = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &contracts,
    );
    actor.handle(honest.span_wrap());
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
}

/// A witness that waited for its block is dropped without requesting code once our
/// endorsement exists.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn witness_waiting_for_its_block_requests_no_code_once_our_endorsement_exists() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let prev_block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let block = build_block(&actor.chain, &prev_block);
    let (code_hash, _) = test_contract(b"contract_a");
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([code_hash]),
    );
    actor.handle(witness_message.span_wrap());

    process_block_sync(
        &mut actor.chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
    record_execution_results(&actor, &block, starting_state_root);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    assert_no_code_needs(&mut actor.needs_rc);
}

/// Validates that MAX_CONTRACTS_PER_REQUEST is large enough to cover the maximum
/// number of unique contracts that can be called in a single chunk.
#[test]
fn max_contracts_per_request_covers_chunk_gas_limit() {
    let store = RuntimeConfigStore::new();
    let config = store.get_config(PROTOCOL_VERSION);
    let function_call_base = config.fees.fee(ActionCosts::function_call_base).exec_fee();
    let max_calls_per_chunk = INITIAL_GAS_LIMIT.as_gas() / function_call_base.gas.as_gas();
    // We do not want this limit to be smaller than the number of contracts we can theoretically
    // stuff into a chunk, on the other hand we want it to be as small as reasonably possible to
    // limit the blast radius of attack using the bogus contract hashes in `contract_accesses`.
    assert!(
        MAX_CONTRACTS_PER_REQUEST as u64 >= max_calls_per_chunk,
        "MAX_CONTRACTS_PER_REQUEST ({}) must be >= chunk_gas_limit / function_call_base ({} / {} = {})",
        MAX_CONTRACTS_PER_REQUEST,
        INITIAL_GAS_LIMIT,
        function_call_base.gas,
        max_calls_per_chunk,
    );
}
