use crate::spice::chunk_validator_actor::{
    MAX_BLOCKS_WITH_PENDING_CONTRACT_ACCESSES, MAX_PENDING_CHUNKS, PartialChunkData,
    SpiceChunkStateWitnessMessage, SpiceChunkValidatorActor, SpiceContractCodeDelivered,
};
use crate::spice::data_distributor_actor::{CodeNeedChange, SpiceContractCodeNeeds};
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
use near_network::spice::data_distribution::SpiceChunkContractAccessesMessage;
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
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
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
fn test_witness_arriving_before_block() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let prev_block = actor.chain_store.get_block(&head.last_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let block = build_block(&actor.chain, &prev_block);

    send_empty_contract_accesses(&mut actor, &block);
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
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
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

#[derive(Clone)]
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
    network_rc: UnboundedReceiver<PeerManagerMessageRequest>,
    needs_rc: UnboundedReceiver<SpiceContractCodeNeeds>,
    chain: Chain,

    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    core_reader: SpiceCoreReader,
    core_writer_sender: Sender<SpiceChunkEndorsementMessage>,
}

impl<M> Handler<M> for TestActor
where
    M: Send + 'static,
    SpiceChunkValidatorActor: Handler<M>,
{
    fn handle(&mut self, msg: M) {
        self.actor.handle(msg);
        while let Ok(task) = self.tasks_rc.try_recv() {
            task();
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
            ApplyChunksSpawner::Custom(Arc::new(spawner.clone())),
            Arc::new(spawner),
        ),
        tasks_rc,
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

/// The hashes of every `Needed` sent, in order.
fn drain_code_needs(
    needs_rc: &mut UnboundedReceiver<SpiceContractCodeNeeds>,
) -> Vec<HashSet<CodeHash>> {
    drain_all_code_needs(needs_rc)
        .into_iter()
        .filter_map(|SpiceContractCodeNeeds { change, .. }| match change {
            CodeNeedChange::Needed { hashes, .. } => Some(hashes),
            CodeNeedChange::NoLongerNeeded => None,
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

fn send_contract_code(actor: &mut TestActor, contracts: Vec<CodeBytes>) {
    for code in contracts {
        actor.handle(SpiceContractCodeDelivered { code_hash: CodeHash(hash(&code.0)), code });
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
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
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
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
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

    let accesses = make_contract_accesses(&block, contracts.clone());
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    assert_eq!(drain_code_needs(&mut actor.needs_rc), vec![contracts]);

    // A message that disagrees with the witness does not displace the witness's own accesses.
    let hash_c: CodeHash = hash(b"contract_c").into();
    let disagreeing = make_contract_accesses(&block, HashSet::from([hash_c]));
    actor.handle(SpiceChunkContractAccessesMessage(disagreeing, RecvMessagePermit::none()));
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
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));

    let requests = drain_code_needs(&mut actor.needs_rc);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0], HashSet::from([hash_a, hash_b]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_invalid_signature_rejected() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();

    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let witness_message = valid_witness_message(&actor, &block, &prev_block, &starting_state_root);

    // Sign accesses with a key that does not belong to the chunk producer.
    let hash_a: CodeHash = hash(b"contract_a").into();
    let accesses =
        make_contract_accesses_with_signer(&block, HashSet::from([hash_a]), "not-a-chunk-producer");
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    actor.handle(witness_message.span_wrap());

    assert!(drain_code_needs(&mut actor.needs_rc).is_empty());
    assert!(actor.core_reader.get_block_execution_results(block.header()).unwrap().is_some());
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
    actor.handle(SpiceChunkContractAccessesMessage(correct_accesses, RecvMessagePermit::none()));

    // Malicious accesses (bogus hashes) from validator-2.
    let bogus_hash: CodeHash = hash(b"bogus_contract").into();
    let malicious_accesses =
        make_contract_accesses_with_signer(&block, HashSet::from([bogus_hash]), "test-validator-2");
    actor.handle(SpiceChunkContractAccessesMessage(malicious_accesses, RecvMessagePermit::none()));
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
        actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    }

    let needs = drain_all_code_needs(&mut actor.needs_rc);

    assert_eq!(needs.len(), 1);
    assert_matches!(
        &needs[0].change,
        CodeNeedChange::Needed { hashes } if hashes == &HashSet::from([code_hash])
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
    actor.handle(SpiceChunkContractAccessesMessage(wrong_accesses, RecvMessagePermit::none()));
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
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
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
        &last.change,
        CodeNeedChange::Needed { hashes } if hashes == &HashSet::from([hash_a, hash_b])
    );

    send_contract_code(&mut actor, vec![code_a]);
    assert_eq!(drain_endorsements(&mut actor.network_rc).len(), 1);
    // Our endorsement exists now, so the witness waiting for B is dropped once B arrives.
    send_contract_code(&mut actor, vec![code_b]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());
}

/// Each processed block re-sends exactly the code a pending chunk still misses.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_processed_block_resends_exactly_the_code_a_chunk_still_misses() {
    let mut actor = setup_two_validators();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let prev_block = actor.chain_store.get_block(&head.prev_block_hash).unwrap();
    let starting_state_root = test_starting_state_root(&actor);
    record_execution_results(&actor, &prev_block, starting_state_root);

    let (hash_a, code_a) = test_contract(b"contract_a");
    let (hash_b, _) = test_contract(b"contract_b");
    let witness_message = valid_witness_message_with_accesses(
        &actor,
        &block,
        &prev_block,
        &starting_state_root,
        &HashSet::from([hash_a, hash_b.clone()]),
    );
    actor.handle(witness_message.span_wrap());
    send_contract_code(&mut actor, vec![code_a]);
    drain_code_needs(&mut actor.needs_rc);

    actor.handle(ProcessedBlock { block_hash: *block.hash() });

    assert_eq!(drain_code_needs(&mut actor.needs_rc), vec![HashSet::from([hash_b])]);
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
        actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    }
    assert_eq!(drain_code_needs(&mut actor.needs_rc).len(), 2);

    send_contract_code(&mut actor, vec![code]);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });

    assert_no_code_needs(&mut actor.needs_rc);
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
        actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
        prev_block = block;
    }

    let released: Vec<SpiceChunkId> = drain_all_code_needs(&mut actor.needs_rc)
        .into_iter()
        .filter(|need| matches!(need.change, CodeNeedChange::NoLongerNeeded))
        .map(|need| need.chunk)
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
    drain_code_needs(&mut actor.needs_rc);
    send_contract_code(&mut actor, vec![held_code]);
    assert!(drain_endorsements(&mut actor.network_rc).is_empty());
    // Dropping the endorsed chunk releases its code.
    let chunk_id =
        SpiceChunkId { block_hash: *block.hash(), shard_id: block.chunks()[0].shard_id() };
    assert_eq!(
        drain_all_code_needs(&mut actor.needs_rc),
        vec![SpiceContractCodeNeeds { chunk: chunk_id, change: CodeNeedChange::NoLongerNeeded }]
    );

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
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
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
        assert!(entry.store_code(hash, &quarter_code));
    }
    assert_eq!(entry.missing(), HashSet::from([accessed[4].clone(), accessed[5].clone()]));

    assert!(!entry.store_code(&accessed[4], &byte_code));
    assert!(entry.missing().is_empty());
    assert!(!entry.store_code(&accessed[5], &byte_code));
    // A dropped list still counts as received, so a later accesses message cannot recreate it.
    assert!(entry.accesses_received());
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

/// Contract accesses for a block we do not have are buffered only when signed by a chunk
/// producer, and only once per sender.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_for_unknown_block_require_producer_signature() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let prev_block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let block = build_block(&actor.chain, &prev_block);
    let hash_a: CodeHash = hash(b"contract_a").into();

    let forged =
        make_contract_accesses_with_signer(&block, HashSet::from([hash_a]), "not-a-chunk-producer");
    actor.handle(SpiceChunkContractAccessesMessage(forged, RecvMessagePermit::none()));
    assert_eq!(actor.actor.num_pending_contract_accesses(), 0);

    for _ in 0..2 {
        send_empty_contract_accesses(&mut actor, &block);
    }
    assert_eq!(actor.actor.num_pending_contract_accesses(), 1);
}

/// A chunk producer naming blocks that never arrive cannot grow the buffer past its cap.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_for_unknown_blocks_are_capped() {
    let mut actor = setup();
    let head = actor.chain_store.head().unwrap();
    let block = actor.chain_store.get_block(&head.last_block_hash).unwrap();
    let signer = create_test_signer("test-validator");
    let shard_id = block.chunks()[0].shard_id();

    for i in 0..MAX_BLOCKS_WITH_PENDING_CONTRACT_ACCESSES + 5 {
        let chunk_id = SpiceChunkId { block_hash: hash(&i.to_le_bytes()), shard_id };
        let accesses = SpiceChunkContractAccesses::new(chunk_id, HashSet::new(), &signer);
        actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    }
    assert_eq!(
        actor.actor.num_pending_contract_accesses(),
        MAX_BLOCKS_WITH_PENDING_CONTRACT_ACCESSES
    );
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
