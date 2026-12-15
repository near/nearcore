use crate::spice::chunk_executor_actor::{
    ExecutorIncomingUnverifiedReceipts, save_receipt_proof, save_witness_and_contract_accesses,
};
use crate::spice::chunk_validator_actor::{
    SpiceChunkStateWitnessMessage, SpiceContractAccessesReceived,
};
use crate::spice::data_distributor_actor::{
    CodeNeedChange, NeedChange, ReceiveError, SpiceContractCodeNeeds, SpiceDataDistributorActor,
    SpiceDistributorOutgoingReceipts, SpiceDistributorStateWitness, SpiceReceiptProofNeeds,
};
use crate::spice::data_distributor_wire::Rejected;
use crate::spice::data_manager::{
    AssembledDataError, CodedId, DATA_PARTS_RATIO, DataId, SenderFault,
};
use crate::spice::tests::{
    build_pre_spice_block, build_to_last_pre_spice_block, coded_wire_id,
    pre_spice_boundary_genesis, save_and_record_block, store_code,
};
use assert_matches::assert_matches;
use itertools::Itertools as _;
use near_async::messaging::Actor;
use near_async::messaging::{Handler, IntoAsyncSender, IntoSender, Sender, noop};
use near_async::test_utils::FakeDelayedActionRunner;
use near_async::time::{Clock, FakeClock};
use near_chain::Block;
use near_chain::ChainStoreAccess;
use near_chain::spice::activation::SpiceMessageKind;
use near_chain::spice::all_stake_fallback::{
    SPICE_FALLBACK_CERTIFICATION_DELAY, fallback_endorsers, is_fallback_only_chunk,
};
use near_chain::spice::boundary::is_last_pre_spice_block;
use near_chain::spice::core::SpiceCoreReader;
use near_chain::spice::core_writer_actor::{ProcessedBlock, SpiceCoreWriterActor};
use near_chain::test_utils::{
    SpiceKeyRotationSetup, get_chain_with_genesis, get_fake_next_block_chunk_headers,
    process_block_sync, produce_spice_block_certifying_nothing,
    produce_spice_block_certifying_parent, setup_spice_key_rotation,
};
use near_chain::types::Tip;
use near_chain::{BlockProcessingArtifact, Chain, Provenance};
use near_chain_configs::test_genesis::{TestGenesisBuilder, ValidatorsSpec};
use near_chain_configs::{Genesis, MutableConfigValue, TrackedShardsConfig};
use near_chain_primitives::ApplyChunksMode;
use near_crypto::{KeyType, Signature};
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::client::SpiceChunkEndorsementMessage;
use near_network::recv_permit::RecvMessagePermit;
use near_network::spice::data_distribution::{
    SpiceChunkContractAccessesMessage, SpiceContractCodeRequestMessage, SpiceDataRequestMessage,
    SpiceIncomingPartialData,
};
use near_network::types::{
    NetworkRequestWithPermit, NetworkRequests, PeerManagerAdapter, PeerManagerMessageRequest,
};
use near_o11y::span_wrapped_msg::SpanWrapped;
use near_o11y::testonly::init_test_logger;
use near_primitives::block_body::SpiceCoreStatement;
use near_primitives::epoch_block_info::BlockInfo;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::hash::hash;
use near_primitives::merkle::{Direction, MerklePathItem};
use near_primitives::reed_solomon::reed_solomon_num_data_parts;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::sharding::ReceiptProof;
use near_primitives::sharding::ShardChunkHeader;
use near_primitives::sharding::ShardProof;
use near_primitives::spice::chunk_endorsement::{
    SpiceChunkEndorsement, SpiceEndorsementSignedData, testonly_create_endorsement_core_statement,
};
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{
    SpiceCodeId, SpiceCodedDataIdentifier, SpiceDataCommitment, SpiceDataContent,
    SpiceDataIdentifier, SpiceDataPart, SpicePartialData, SpiceVerifiedPartialData,
    testonly_create_spice_partial_data,
};
use near_primitives::spice::state_witness::SpiceChunkStateWitness;
use near_primitives::state::{PartialState, TrieValue};
use near_primitives::stateless_validation::chunk_endorsements_bitmap::ChunkEndorsementsBitmap;
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, SpiceChunkContractAccesses, SpiceContractCodeRequest,
};
use near_primitives::stateless_validation::state_witness::MAX_UNCOMPRESSED_STATE_WITNESS_SIZE;
use near_primitives::test_utils::{
    TestBlockBuilder, create_test_signer, pre_spice_protocol_version,
};
use near_primitives::types::AccountId;
use near_primitives::types::Balance;
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::types::{BlockHeight, ChunkExecutionResult};
use near_primitives::types::{ShardId, SpiceChunkId, SpiceUncertifiedChunkInfo};
use near_primitives::utils::get_contract_accesses_key;
use near_primitives::utils::get_execution_results_key;
use near_primitives::validator_signer::InMemoryValidatorSigner;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_store::adapter::StoreAdapter;
use near_store::adapter::StoreUpdateAdapter;
use near_store::adapter::trie_store::TrieStoreAdapter;
use near_store::{DBCol, ShardUId};
use num_rational::Rational32;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZero;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

fn build_block(epoch_manager: &dyn EpochManagerAdapter, prev_block: &Block) -> Arc<Block> {
    build_block_with_core_statements(epoch_manager, prev_block, vec![])
}

fn build_block_with_core_statements(
    epoch_manager: &dyn EpochManagerAdapter,
    prev_block: &Block,
    spice_core_statements: Vec<SpiceCoreStatement>,
) -> Arc<Block> {
    let block_producer = epoch_manager
        .get_block_producer_info(prev_block.header().epoch_id(), prev_block.header().height() + 1)
        .unwrap();
    let signer = Arc::new(create_test_signer(block_producer.account_id().as_str()));
    TestBlockBuilder::from_prev_block(Clock::real(), prev_block, signer)
        .chunks(get_fake_next_block_chunk_headers(&prev_block, epoch_manager))
        .spice_core_statements(spice_core_statements)
        .build()
}

fn produce_block(chain: &mut Chain, prev_block: &Block) -> Arc<Block> {
    let block = build_block(chain.epoch_manager.as_ref(), &prev_block);
    process_block(chain, &block);
    block
}

fn produce_blocks_until_final(chain: &mut Chain, block: &Block) -> Arc<Block> {
    let mut head = produce_block(chain, block);
    while chain.chain_store.final_head().unwrap().height < block.header().height() {
        head = produce_block(chain, &head);
    }
    head
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
enum OutgoingMessage {
    NetworkRequests { request: NetworkRequests },
    ExecutorIncomingUnverifiedReceipts(ExecutorIncomingUnverifiedReceipts),
    ChunkStateWitnessMessage(SpiceChunkStateWitnessMessage),
    ContractAccessesReceived(SpiceContractAccessesReceived),
}

fn latest_block(chain: &Chain) -> Arc<Block> {
    let head = chain.chain_store.head().unwrap();
    let block_hash = &head.last_block_hash;
    chain.chain_store.get_block(block_hash).unwrap()
}

fn new_test_receipt_proof(block: &Block) -> ReceiptProof {
    let chunks = block.chunks();
    let from_shard_id = chunks[0].shard_id();
    let to_shard_id = chunks[1].shard_id();
    ReceiptProof(vec![], ShardProof { from_shard_id, to_shard_id, proof: vec![] })
}

fn new_test_witness_for_chunk(
    block: &Block,
    chunk_header: &ShardChunkHeader,
) -> SpiceChunkStateWitness {
    let pre_state = PartialState::TrieValues(vec![]);
    let receipt_proofs = HashMap::new();
    let receipts_hash = CryptoHash::default();
    let transactions = vec![];
    SpiceChunkStateWitness::new(
        near_primitives::types::SpiceChunkId {
            block_hash: *block.hash(),
            shard_id: chunk_header.shard_id(),
        },
        pre_state,
        receipt_proofs,
        receipts_hash,
        transactions,
        BTreeSet::new(),
        None,
    )
}

fn witness_shard_id(block: &Block) -> ShardId {
    let chunks = block.chunks();
    let chunk_header = &chunks[0];
    chunk_header.shard_id()
}

fn new_test_witness(block: &Block) -> SpiceChunkStateWitness {
    let chunks = block.chunks();
    let chunk_header = &chunks[0];
    new_test_witness_for_chunk(block, chunk_header)
}

fn setup(num_chunk_producers: usize, num_validators: usize) -> (Genesis, Chain) {
    setup_with_shard_layout(num_chunk_producers, num_validators, ShardLayout::multi_shard(2, 0))
}

fn setup_with_shard_layout(
    num_chunk_producers: usize,
    num_validators: usize,
    shard_layout: ShardLayout,
) -> (Genesis, Chain) {
    init_test_logger();

    let block_and_chunk_producers =
        (0..num_chunk_producers).map(|i| format!("test-producer-{i}")).collect_vec();
    let chunk_validators_only =
        (0..num_validators).map(|i| format!("test-validator-{i}")).collect_vec();
    let validators_spec = ValidatorsSpec::desired_roles(
        &block_and_chunk_producers.iter().map(String::as_str).collect_vec(),
        &chunk_validators_only.iter().map(String::as_str).collect_vec(),
    );

    let genesis = TestGenesisBuilder::new()
        .shard_layout(shard_layout)
        .validators_spec(validators_spec)
        .build();

    let mut chain = get_chain_with_genesis(Clock::real(), genesis.clone());
    let epoch_manager = chain.epoch_manager.as_ref();
    let genesis_block = chain.genesis_block();
    let first_block = build_block(epoch_manager, &genesis_block);
    let second_block = build_block(epoch_manager, &first_block);
    for block in [first_block, second_block] {
        process_block(&mut chain, &block);
    }
    (genesis, chain)
}

#[track_caller]
fn process_block(chain: &mut Chain, block: &Arc<Block>) {
    process_block_sync(
        chain,
        block.clone().into(),
        Provenance::PRODUCED,
        &mut BlockProcessingArtifact::default(),
    )
    .unwrap();
}

fn new_chain(chain: &Chain, genesis: &Genesis) -> Chain {
    let mut cloned_chain = get_chain_with_genesis(Clock::real(), genesis.clone());
    let mut blocks = Vec::new();
    let head = chain.chain_store.head().unwrap();
    let mut last_block = chain.chain_store.get_block(&head.last_block_hash).unwrap();
    while !last_block.header().is_genesis() {
        blocks.push(last_block.clone());
        last_block = chain.chain_store.get_block(last_block.header().prev_hash()).unwrap();
    }
    for block in blocks.into_iter().rev() {
        process_block(&mut cloned_chain, &block);
    }
    cloned_chain
}

struct ActorBuilder {
    validator: Option<AccountId>,
    tracked_shards_config: TrackedShardsConfig,
    clock: Clock,
}

impl ActorBuilder {
    fn new(validator: Option<AccountId>) -> Self {
        Self {
            validator,
            tracked_shards_config: TrackedShardsConfig::NoShards,
            clock: Clock::real(),
        }
    }

    fn tracked_shards_config(mut self, config: TrackedShardsConfig) -> Self {
        self.tracked_shards_config = config;
        self
    }

    fn clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    fn build(
        self,
        outgoing_sc: UnboundedSender<OutgoingMessage>,
        chain: &Chain,
    ) -> SpiceDataDistributorActor {
        let signer =
            self.validator.map(|account_id| Arc::new(create_test_signer(account_id.as_str())));
        let validator_signer = MutableConfigValue::new(signer, "validator_signer");
        let epoch_manager = chain.epoch_manager.clone();
        let shard_tracker = ShardTracker::new(
            self.tracked_shards_config,
            chain.epoch_manager.clone(),
            validator_signer.clone(),
        );

        let network_adapter = PeerManagerAdapter {
            async_request_sender: noop().into_async_sender(),
            set_chain_info_sender: noop().into_sender(),
            request_sender: Sender::from_fn({
                let outgoing_sc = outgoing_sc.clone();
                move |message: PeerManagerMessageRequest| {
                    let PeerManagerMessageRequest::NetworkRequests(request) = message else {
                        unreachable!()
                    };
                    outgoing_sc.send(OutgoingMessage::NetworkRequests { request }).unwrap();
                }
            }),
            request_with_permit_sender: Sender::from_fn({
                let outgoing_sc = outgoing_sc.clone();
                move |message: NetworkRequestWithPermit| {
                    // ignore the permit in tests
                    outgoing_sc
                        .send(OutgoingMessage::NetworkRequests { request: message.request })
                        .unwrap();
                }
            }),
        };
        SpiceDataDistributorActor::new(
            self.clock,
            epoch_manager.clone(),
            chain.chain_store.store().chain_store(),
            validator_signer,
            shard_tracker,
            core_reader(chain),
            network_adapter,
            Sender::from_fn({
                let outgoing_sc = outgoing_sc.clone();
                move |message| {
                    outgoing_sc
                        .send(OutgoingMessage::ExecutorIncomingUnverifiedReceipts(message))
                        .unwrap();
                }
            }),
            Sender::from_fn({
                let outgoing_sc = outgoing_sc.clone();
                move |message: SpanWrapped<SpiceChunkStateWitnessMessage>| {
                    outgoing_sc
                        .send(OutgoingMessage::ChunkStateWitnessMessage(message.span_unwrap()))
                        .unwrap();
                }
            }),
            Sender::from_fn(move |message| {
                outgoing_sc.send(OutgoingMessage::ContractAccessesReceived(message)).unwrap();
            }),
            Sender::from_fn(|_| {}),
        )
    }
}

fn core_reader(chain: &Chain) -> SpiceCoreReader {
    SpiceCoreReader::new(
        chain.chain_store.store().chain_store(),
        chain.epoch_manager.clone(),
        Gas::from_teragas(100),
    )
}

fn new_actor_for_account(
    outgoing_sc: UnboundedSender<OutgoingMessage>,
    chain: &Chain,
    account_id: &AccountId,
) -> SpiceDataDistributorActor {
    ActorBuilder::new(Some(account_id.clone())).build(outgoing_sc, chain)
}

fn witness_producer_accounts(
    chain: &Chain,
    block: &Block,
    witness: &SpiceChunkStateWitness,
) -> Vec<AccountId> {
    let chunk_id = witness.chunk_id();
    chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), chunk_id.shard_id)
        .unwrap()
}

fn witness_chunk_height_created(block: &Block, witness: &SpiceChunkStateWitness) -> BlockHeight {
    block
        .chunks()
        .iter_raw()
        .find(|chunk| chunk.shard_id() == witness.chunk_id().shard_id)
        .unwrap()
        .height_created()
}

fn witness_validators(
    chain: &Chain,
    block: &Block,
    witness: &SpiceChunkStateWitness,
) -> Vec<AccountId> {
    let chunk_id = witness.chunk_id();
    let height_created = witness_chunk_height_created(block, witness);
    let validator_assignment = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            block.header().epoch_id(),
            chunk_id.shard_id,
            height_created,
        )
        .unwrap();
    validator_assignment.assignments().iter().map(|(id, _)| id).cloned().collect()
}

fn witness_validator_account(chain: &Chain) -> AccountId {
    let block = latest_block(chain);
    let witness = new_test_witness(&block);
    witness_validators(chain, &block, &witness).into_iter().next().unwrap()
}

fn non_producer_witness_validator_account(chain: &Chain) -> AccountId {
    let block = latest_block(chain);
    let witness = new_test_witness(&block);
    let producers: HashSet<_> =
        witness_producer_accounts(chain, &block, &witness).into_iter().collect();
    witness_validators(chain, &block, &witness)
        .into_iter()
        .find(|validator| !producers.contains(validator))
        .unwrap()
}

fn test_receipt_proof_data_id(block: &Block) -> DataId {
    let proof = new_test_receipt_proof(block);
    DataId::receipt_proof(*block.hash(), proof.1.from_shard_id, proof.1.to_shard_id)
}

fn producers_of_receipt_proof(
    chain: &Chain,
    block: &Block,
    receipt_proof: &ReceiptProof,
) -> Vec<AccountId> {
    let from_shard_id = receipt_proof.1.from_shard_id;
    chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), from_shard_id)
        .unwrap()
}

/// A chunk producer of the block's epoch that does not produce `from_shard_id`.
fn non_producer_of_shard(chain: &Chain, block: &Block, from_shard_id: ShardId) -> AccountId {
    let epoch_id = block.header().epoch_id();
    let shard_producers =
        chain.epoch_manager.get_epoch_chunk_producers_for_shard(epoch_id, from_shard_id).unwrap();
    chain
        .epoch_manager
        .get_epoch_chunk_producers(epoch_id)
        .unwrap()
        .into_iter()
        .map(|stake| stake.take_account_id())
        .find(|account| !shard_producers.contains(account))
        .unwrap()
}

fn recipients_of_receipt_proof(
    chain: &Chain,
    block: &Block,
    receipt_proof: &ReceiptProof,
) -> Vec<AccountId> {
    let to_shard_id = receipt_proof.1.to_shard_id;
    chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), to_shard_id)
        .unwrap()
}

fn chunk_producer_for_shard(chain: &Chain, shard_id: ShardId) -> AccountId {
    let block = latest_block(chain);
    chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), shard_id)
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
}

fn save_final_execution_head(chain: &Chain, block: &Block) {
    let store = chain.chain_store.store();
    let mut store_update = store.store_update();
    store_update
        .chain_store_update()
        .set_spice_final_execution_head(&Tip::from_header(block.header()));
    store_update.commit();
}

struct SpicePartialDataBuilder {
    id: SpiceDataIdentifier,
    commitment: SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
    sender: AccountId,
}

macro_rules! builder_setter {
    ($field: ident, $type: ty) => {
        fn $field(mut self, value: $type) -> Self {
            self.$field = value;
            self
        }
    };
}

impl SpicePartialDataBuilder {
    builder_setter!(id, SpiceDataIdentifier);
    builder_setter!(commitment, SpiceDataCommitment);
    builder_setter!(parts, Vec<SpiceDataPart>);
    builder_setter!(sender, AccountId);

    /// The fields of `data`, whose signature is checked against its sender's test key.
    fn from_default(data: SpicePartialData) -> Self {
        let signer = create_test_signer(data.sender().as_str());
        let Ok(SpiceVerifiedPartialData::Coded(verified)) =
            data.into_verified(&[signer.public_key()])
        else {
            panic!("the builder starts from coded data signed with the sender's test key");
        };
        let (id, commitment, parts, sender) = verified.into_parts();
        Self { id: id.into(), commitment, parts, sender }
    }

    fn build(self) -> SpicePartialData {
        let signer = create_test_signer(self.sender.as_str());
        let SpiceDataIdentifier::Coded(id) = self.id else {
            panic!("the builder builds coded data")
        };
        let content =
            SpiceDataContent::Coded { id, commitment: self.commitment, parts: self.parts };
        SpicePartialData::new(content, &signer)
    }

    fn build_with_signature(self, signature: Signature) -> SpicePartialData {
        let SpiceDataIdentifier::Coded(id) = self.id else {
            panic!("the builder builds coded data")
        };
        let content =
            SpiceDataContent::Coded { id, commitment: self.commitment, parts: self.parts };
        testonly_create_spice_partial_data(content, signature, self.sender)
    }
}

fn test_witness_can_be_reconstructed_impl(num_chunk_producers: usize, num_validators: usize) {
    let (genesis, chain) = setup(num_chunk_producers, num_validators);

    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);

    let producer_accounts = &witness_producer_accounts(&chain, &block, &state_witness);
    let validator_accounts = witness_validators(&chain, &block, &state_witness);
    let mut recipient_accounts: HashSet<AccountId> =
        HashSet::from_iter(validator_accounts.into_iter());
    for producer in producer_accounts {
        recipient_accounts.remove(producer);
    }

    let (producers_messages_sc, mut producers_messages_rc) = unbounded_channel();
    let mut producers = producer_accounts
        .iter()
        .map(|producer| new_actor_for_account(producers_messages_sc.clone(), &chain, producer))
        .collect_vec();
    for producer in &mut producers {
        producer.handle(SpiceDistributorStateWitness {
            contract_accesses: HashSet::new(),
            state_witness: state_witness.clone(),
        })
    }

    let (receiver_messages_sc, mut receiver_messages_rc) = unbounded_channel();
    let validator = recipient_accounts.iter().next().unwrap();

    // Separate chain makes sure that receiver doesn't share storage with producers.
    let receiver_chain = new_chain(&chain, &genesis);
    let mut receiver = new_actor_for_account(receiver_messages_sc, &receiver_chain, validator);
    receiver.handle(ProcessedBlock { block_hash: *block.hash() });
    while let Ok(message) = producers_messages_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpicePartialData { partial_data, recipients },
        } = message
        else {
            // allowed non-partial-data messages that can be received before the witness is fully reconstructed
            assert_matches!(
                message,
                OutgoingMessage::NetworkRequests {
                    request: NetworkRequests::SpiceChunkContractAccesses { .. }
                } | OutgoingMessage::NetworkRequests {
                    request: NetworkRequests::SpiceContractCodeResponse { .. }
                },
                "unexpected message type before witness is reconstructed: {message:?}"
            );

            continue;
        };
        assert!(recipients.contains(validator));
        receiver.handle(SpiceIncomingPartialData {
            data: partial_data,
            recv_permit: RecvMessagePermit::none(),
        });
    }
    assert_eq!(drain_delivered_witnesses(&mut receiver_messages_rc), vec![state_witness]);
}

/// The witnesses delivered to the validator so far; other messages are dropped.
fn drain_delivered_witnesses(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> Vec<SpiceChunkStateWitness> {
    let mut witnesses = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        if let OutgoingMessage::ChunkStateWitnessMessage(SpiceChunkStateWitnessMessage {
            witness,
            ..
        }) = message
        {
            witnesses.push(witness);
        }
    }
    witnesses
}

/// Drops every message sent so far.
fn drain_all(outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>) {
    while outgoing_rc.try_recv().is_ok() {}
}

fn test_witness_is_distributed_to_all_validators_impl(
    num_chunk_producers: usize,
    num_validators: usize,
) {
    let (_genesis, chain) = setup(num_chunk_producers, num_validators);

    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);

    let producer_accounts = &witness_producer_accounts(&chain, &block, &state_witness);
    let validator_accounts = witness_validators(&chain, &block, &state_witness);
    let mut recipient_accounts: HashSet<AccountId> =
        HashSet::from_iter(validator_accounts.into_iter());
    for producer in producer_accounts {
        recipient_accounts.remove(producer);
    }

    let (producers_messages_sc, mut producers_messages_rc) = unbounded_channel();
    let mut producers = producer_accounts
        .iter()
        .map(|producer| new_actor_for_account(producers_messages_sc.clone(), &chain, producer))
        .collect_vec();
    for producer in &mut producers {
        producer.handle(SpiceDistributorStateWitness {
            contract_accesses: HashSet::new(),
            state_witness: state_witness.clone(),
        })
    }

    while let Ok(message) = producers_messages_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpicePartialData { recipients: message_recipients, .. },
            ..
        } = message
        else {
            // allowed non-partial-data messages that can be received before the witness is fully reconstructed
            assert_matches!(
                message,
                OutgoingMessage::NetworkRequests {
                    request: NetworkRequests::SpiceChunkContractAccesses { .. }
                } | OutgoingMessage::NetworkRequests {
                    request: NetworkRequests::SpiceContractCodeResponse { .. }
                },
                "Unexpected message type before witness is reconstructed: {message:?}"
            );

            continue;
        };
        assert_eq!(message_recipients.len(), recipient_accounts.len());
        let message_recipients = HashSet::from_iter(message_recipients.into_iter());
        assert_eq!(message_recipients, recipient_accounts);
    }
}

macro_rules! test_witness_distribution {
    ($($name:ident ( $num_producers:literal, $num_validators:literal ))+) => {
        mod test_witness_can_be_reconstructed {
            $(
                #[test]
                #[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
                fn $name() {
                    super::test_witness_can_be_reconstructed_impl($num_producers, $num_validators);
                }
            )+
        }
        mod test_witness_is_distributed_to_all_validators {
            $(
                #[test]
                #[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
                fn $name() {
                    super::test_witness_is_distributed_to_all_validators_impl($num_producers, $num_validators);
                }
            )+
        }
    }
}

test_witness_distribution! {
    with_1_producer_1_validator(1, 1)
    with_1_producer_10_validators(1, 10)
    with_1_producer_100_validators(1, 100)
    with_1_producer_1000_validators(1, 1000)
    with_1_producer_9999_validators(1, 9999)
    with_10_producers_1_validator(10, 1)
    with_10_producers_10_validators(10, 10)
    with_10_producers_100_validators(10, 100)
    with_10_producers_1000_validators(10, 1000)
    with_100_producers_1_validator(100, 1)
    with_100_producers_10_validators(100, 10)
    with_100_producers_100_validators(100, 100)
    with_100_producers_1000_validators(100, 1000)
}

fn test_receipts_can_be_reconstructed_impl(num_chunk_producers: usize) {
    let (genesis, chain) = setup(num_chunk_producers, 0);

    let block = latest_block(&chain);
    let receipt_proof = new_test_receipt_proof(&block);

    let producer_accounts = &producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let recipient_accounts = &recipients_of_receipt_proof(&chain, &block, &receipt_proof);

    let (producers_messages_sc, mut producers_messages_rc) = unbounded_channel();
    let mut producers = producer_accounts
        .iter()
        .map(|producer| new_actor_for_account(producers_messages_sc.clone(), &chain, producer))
        .collect_vec();
    for producer in &mut producers {
        producer.handle(SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![receipt_proof.clone()],
        })
    }

    let (receiver_messages_sc, mut receiver_messages_rc) = unbounded_channel();
    let receiver_account = &recipient_accounts[0];

    // Separate chain makes sure that receiver doesn't share storage with producers.
    let receiver_chain = new_chain(&chain, &genesis);
    let mut receiver =
        new_actor_for_account(receiver_messages_sc, &receiver_chain, receiver_account);
    process_block_dropping_witness_pulls(
        &mut receiver,
        &mut receiver_messages_rc,
        receiver_account,
        &block,
    );
    while let Ok(message) = producers_messages_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpicePartialData { partial_data, recipients },
        } = message
        else {
            panic!()
        };
        assert!(recipients.contains(receiver_account));
        receiver.handle(SpiceIncomingPartialData {
            data: partial_data,
            recv_permit: RecvMessagePermit::none(),
        });
    }
    let message = receiver_messages_rc.try_recv().unwrap();
    assert_matches!(receiver_messages_rc.try_recv(), Err(TryRecvError::Empty));
    let OutgoingMessage::ExecutorIncomingUnverifiedReceipts(ExecutorIncomingUnverifiedReceipts {
        id: delivered_id,
        receipt_proof: reconstructed_receipt_proof,
    }) = message
    else {
        panic!();
    };
    assert_eq!(
        DataId::Coded(CodedId::ReceiptProof(delivered_id)),
        DataId::receipt_proof(
            *block.hash(),
            receipt_proof.1.from_shard_id,
            receipt_proof.1.to_shard_id,
        )
    );
    assert_eq!(reconstructed_receipt_proof, receipt_proof);
}

fn test_receipts_are_distributed_to_all_validators_impl(num_chunk_producers: usize) {
    let (_genesis, chain) = setup(num_chunk_producers, 0);

    let block = latest_block(&chain);
    let receipt_proof = new_test_receipt_proof(&block);

    let producer_accounts = &producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let recipient_accounts = &recipients_of_receipt_proof(&chain, &block, &receipt_proof);

    let (producers_messages_sc, mut producers_messages_rc) = unbounded_channel();
    let mut producers = producer_accounts
        .iter()
        .map(|producer| new_actor_for_account(producers_messages_sc.clone(), &chain, producer))
        .collect_vec();
    for producer in &mut producers {
        producer.handle(SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![receipt_proof.clone()],
        })
    }

    let recipients: HashSet<AccountId> = HashSet::from_iter(recipient_accounts.iter().cloned());
    while let Ok(message) = producers_messages_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpicePartialData { recipients: message_recipients, .. },
            ..
        } = message
        else {
            panic!()
        };
        assert_eq!(message_recipients.len(), recipient_accounts.len());
        let message_recipients = HashSet::from_iter(message_recipients.into_iter());
        assert_eq!(message_recipients, recipients);
    }
}

macro_rules! test_receipts_distribution {
    ($($name:ident ( $num_producers:literal ))+) => {
        mod test_receipts_can_be_reconstructed {
            $(
                #[test]
                #[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
                fn $name() {
                    super::test_receipts_can_be_reconstructed_impl($num_producers);
                }
            )+
        }
        mod test_receipts_are_distributed_to_all_validators {
            $(
                #[test]
                #[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
                fn $name() {
                    super::test_receipts_are_distributed_to_all_validators_impl($num_producers);
                }
            )+
        }
    }
}

test_receipts_distribution! {
    with_2_producers(2)
    with_5_producers(5)
    with_10_producers(10)
    with_20_producers(20)
    with_50_producers(50)
    with_100_producers(100)
}

fn drain_outgoing_partial_data(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> Vec<(SpicePartialData, HashSet<AccountId>)> {
    let mut requests = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpicePartialData { partial_data, recipients },
        } = message
        else {
            continue;
        };
        requests.push((partial_data, recipients));
    }
    requests
}

fn drain_outgoing_delivered_receipts(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> Vec<DataId> {
    let mut delivered = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        if let OutgoingMessage::ExecutorIncomingUnverifiedReceipts(
            ExecutorIncomingUnverifiedReceipts { id, .. },
        ) = message
        {
            delivered.push(DataId::Coded(CodedId::ReceiptProof(id)));
        }
    }
    delivered
}

/// Flattens each request into its `(data_id, requester)` pairs.
fn drain_outgoing_data_requests(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> Vec<(SpiceCodedDataIdentifier, AccountId)> {
    let mut requests = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceDataRequest { request, producer: _ },
        } = message
        else {
            continue;
        };
        let requester = request.requester();
        requests.extend(request.wants().keys().map(|data_id| (data_id.clone(), requester.clone())));
    }
    requests
}

/// The receipt proofs asked for in the requests sent so far, with the producer asked.
fn requested_receipt_proofs(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> Vec<(AccountId, SpiceCodedDataIdentifier)> {
    let mut requested = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceDataRequest { request, producer },
        } = message
        else {
            continue;
        };
        requested.extend(
            request
                .wants()
                .keys()
                .filter(|id| matches!(id, SpiceCodedDataIdentifier::ReceiptProof { .. }))
                .map(|id| (producer.clone(), id.clone())),
        );
    }
    requested
}

/// Asks for every part of `data_id`, as the actor's own requests do.
fn want_all_parts(
    data_id: SpiceCodedDataIdentifier,
    total_parts: usize,
) -> BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>> {
    BTreeMap::from([(data_id, (0..total_parts as u64).collect())])
}

/// Whether `actor` tracks the witness of any chunk of `block`.
fn tracks_witness_of(actor: &SpiceDataDistributorActor, chain: &Chain, block: &Block) -> bool {
    let shard_layout = chain.epoch_manager.get_shard_layout(block.header().epoch_id()).unwrap();
    shard_layout.shard_ids().any(|shard_id| {
        actor.is_tracking(&DataId::Coded(CodedId::Witness(SpiceChunkId {
            block_hash: *block.hash(),
            shard_id,
        })))
    })
}

fn get_incoming_data<T>(
    producer: &AccountId,
    chain: &Chain,
    message: T,
) -> (SpiceIncomingPartialData, Option<AccountId>)
where
    T: Send + 'static,
    SpiceDataDistributorActor: Handler<T>,
{
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, chain, producer);
    actor.handle(message);
    let (partial_data, recipients) = drain_outgoing_partial_data(&mut outgoing_rc).swap_remove(0);
    let recipient = recipients.into_iter().next();
    (
        SpiceIncomingPartialData { data: partial_data, recv_permit: RecvMessagePermit::none() },
        recipient,
    )
}

fn receipt_proof_incoming_data(
    chain: &Chain,
    block: &Block,
) -> (SpiceIncomingPartialData, AccountId) {
    let receipt_proof = new_test_receipt_proof(block);
    let producer = producers_of_receipt_proof(chain, block, &receipt_proof).swap_remove(0);
    let (data, recipient) = get_incoming_data(
        &producer,
        chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![receipt_proof],
        },
    );
    (data, recipient.unwrap())
}

fn witness_incoming_data(chain: &Chain, block: &Block) -> (SpiceIncomingPartialData, AccountId) {
    witness_incoming_data_from(chain, block, 0)
}

/// The push of the producer at `producer_index` of `block`'s test witness, and one recipient.
fn witness_incoming_data_from(
    chain: &Chain,
    block: &Block,
    producer_index: usize,
) -> (SpiceIncomingPartialData, AccountId) {
    let state_witness = new_test_witness(&block);
    let producer =
        witness_producer_accounts(chain, block, &state_witness).swap_remove(producer_index);
    let (data, recipient) = get_incoming_data(
        &producer,
        chain,
        SpiceDistributorStateWitness { contract_accesses: HashSet::new(), state_witness },
    );
    (data, recipient.unwrap())
}

macro_rules! test_invalid_incoming_partial_data {
    ($($name:ident ( $result:pat,  $partial_data_func:ident, $default:ident , $build_block:block ) )+) => {
        mod test_invalid_incoming_partial_data {
            use super::*;
            $(
                #[test]
                #[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
                fn $name() {
                    let (_genesis, chain) = setup(2, 0);
                    let block = latest_block(&chain);

                    let (incoming_data, recipient) = $partial_data_func(&chain, &block);

                    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
                    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
                    actor.handle(ProcessedBlock { block_hash: *block.hash() });
                    drain_all(&mut outgoing_rc);
                    {
                        let $default =
                            SpicePartialDataBuilder::from_default(incoming_data.data.clone());
                        let partial_data = $build_block;
                        assert!(chain.chain_store.block_exists(partial_data.block_hash()));
                        let result = actor.receive_data(partial_data);
                        assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
                        assert_matches!(result, $result);
                    }
                    actor.handle(incoming_data);
                    assert_matches!(outgoing_rc.try_recv(), Ok(_));
                }
            )+
        }
    }
}

test_invalid_incoming_partial_data! {
    invalid_receipt_proof_from_shard_id(Ok(()), receipt_proof_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
            from_shard_id: _,
            block_hash,
            to_shard_id,
        }) = default.id
        else {
            panic!();
        };
        let from_shard_id = ShardId::new(42);
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
                from_shard_id,
                block_hash,
                to_shard_id,
            }))
            .build()
    })
    invalid_receipt_proof_to_shard_id(Ok(()), receipt_proof_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
            from_shard_id,
            block_hash,
            to_shard_id: _,
        }) = default.id
        else {
            panic!();
        };
        let to_shard_id = ShardId::new(42);
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
                from_shard_id,
                block_hash,
                to_shard_id,
            }))
            .build()
    })
    invalid_witness_shard_id(Ok(()), witness_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness {
            shard_id: _,
            block_hash,
        }) = default.id else {
            panic!();
        };
        let shard_id = ShardId::new(42);
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness {
                block_hash,
                shard_id,
            }))
            .build()
    })
    sender_is_not_validator(Err(ReceiveError::Rejected(Rejected::UnknownSender)), receipt_proof_incoming_data, default, {
        default
            .sender(AccountId::from_str("invalid-sender").unwrap())
            .build()
    })
    node_is_not_recipient(Ok(()), receipt_proof_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
            from_shard_id,
            to_shard_id: _,
            block_hash,
        }) = default.id
        else {
                panic!();
        };
        let to_shard_id = from_shard_id;
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
                from_shard_id,
                block_hash,
                to_shard_id,
            }))
            .build()
    })
    merkle_path_does_not_match_commitment_root(Err(ReceiveError::SenderFault(SenderFault::InvalidMerkleProof)), receipt_proof_incoming_data, default, {
        let mut commitment = default.commitment.clone();
        commitment.root = CryptoHash::default();
        default.commitment(commitment).build()
    })
    empty_parts(Err(ReceiveError::Rejected(Rejected::SizeOutOfBounds)), receipt_proof_incoming_data, default, {
        default.parts(vec![]).build()
    })
    invalid_part_ord(Err(ReceiveError::SenderFault(SenderFault::InvalidMerkleProof)), receipt_proof_incoming_data, default, {
        let mut parts = default.parts.clone();
        parts[0].part_ord = 42;
        default.parts(parts).build()
    })
    invalid_signature(Err(ReceiveError::Rejected(Rejected::InvalidSignature)), receipt_proof_incoming_data, default, {
        default
            .build_with_signature(Signature::default())
    })
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_receipt_proof_from_a_non_producer_of_its_source_shard_is_its_senders_fault() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    let default = SpicePartialDataBuilder::from_default(incoming_data.data.clone());
    let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
        from_shard_id, ..
    }) = default.id
    else {
        panic!()
    };
    let non_producer = non_producer_of_shard(&chain, &block, from_shard_id);
    let from_non_producer = default.sender(non_producer).build();

    let result = actor.receive_data(from_non_producer);

    assert_matches!(result, Err(ReceiveError::SenderFault(SenderFault::NotAProducer)));
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    actor.handle(incoming_data);
    assert_matches!(outgoing_rc.try_recv(), Ok(_));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_garbage_decode_delivers_nothing_and_the_item_keeps_collecting() {
    // Two producers per shard, so each producer's own part decodes on its own.
    let (_genesis, chain) = setup(4, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    let default = SpicePartialDataBuilder::from_default(incoming_data.data);
    let honest_proof = new_test_receipt_proof(&block);
    let producers = producers_of_receipt_proof(&chain, &block, &honest_proof);
    assert_eq!(producers.len(), 2);
    let honest_producer = producers.into_iter().find(|p| p != &default.sender).unwrap();
    let mut commitment = default.commitment.clone();
    commitment.hash = CryptoHash::default();
    let data = default.commitment(commitment).build();

    let result = actor.receive_data(data.clone());

    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_matches!(
        result,
        Err(ReceiveError::SenderFault(SenderFault::GarbageCommitment(
            AssembledDataError::HashMismatch
        )))
    );
    assert_matches!(actor.receive_data(data), Ok(()));

    let (honest_data, _) = get_incoming_data(
        &honest_producer,
        &chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![honest_proof],
        },
    );
    actor.handle(honest_data);
    assert_matches!(
        outgoing_rc.try_recv(),
        Ok(OutgoingMessage::ExecutorIncomingUnverifiedReceipts(_))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_two_candidates_for_one_id_both_reach_the_executor() {
    // Two producers per shard, so each producer's own part decodes on its own.
    let (_genesis, chain) = setup(4, 0);
    let block = latest_block(&chain);
    let first_proof = new_test_receipt_proof(&block);
    let mut second_proof = first_proof.clone();
    second_proof.1.proof =
        vec![MerklePathItem { hash: CryptoHash::default(), direction: Direction::Left }];
    let mut producers = producers_of_receipt_proof(&chain, &block, &first_proof);
    assert_eq!(producers.len(), 2);
    let second_producer = producers.pop().unwrap();
    let first_producer = producers.pop().unwrap();
    // Both pushes go to every to-shard producer; any one of them sees both candidates.
    let recipient = recipients_of_receipt_proof(&chain, &block, &first_proof).swap_remove(0);
    let (first_data, _) = get_incoming_data(
        &first_producer,
        &chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![first_proof.clone()],
        },
    );
    let (second_data, _) = get_incoming_data(
        &second_producer,
        &chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![second_proof.clone()],
        },
    );
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    let data_id = test_receipt_proof_data_id(&block);

    actor.handle(first_data);
    actor.handle(second_data);

    for expected in [first_proof, second_proof] {
        let OutgoingMessage::ExecutorIncomingUnverifiedReceipts(
            ExecutorIncomingUnverifiedReceipts { id: delivered_id, receipt_proof },
        ) = outgoing_rc.try_recv().unwrap()
        else {
            panic!();
        };
        assert_eq!(DataId::Coded(CodedId::ReceiptProof(delivered_id)), data_id);
        assert_eq!(receipt_proof, expected);
    }
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_partial_data_for_already_known_receipts() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let receipt_proof = new_test_receipt_proof(&block);
    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(&mut store_update, block.hash(), &receipt_proof);
    store_update.commit();
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    let SpiceIncomingPartialData { data, .. } = incoming_data;
    let result = actor.receive_data(data);
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_matches!(result, Ok(()));
}

fn test_execution_result() -> ChunkExecutionResult {
    ChunkExecutionResult {
        chunk_extra: ChunkExtra::new_with_only_state_root(&CryptoHash::default()),
        outgoing_receipts_root: CryptoHash::default(),
    }
}

fn record_endorsement(chain: &Chain, chunk_id: SpiceChunkId, validator: &AccountId) {
    let signer = create_test_signer(validator.as_str());
    let execution_result = test_execution_result();
    let mut core_writer_actor = SpiceCoreWriterActor::new(
        chain.runtime_adapter.store().chain_store(),
        chain.epoch_manager.clone(),
        chain.shard_tracker.clone(),
        MutableConfigValue::new(None, "validator_signer"),
        core_reader(chain),
        noop().into_sender(),
        noop().into_sender(),
    );
    core_writer_actor.handle(SpiceChunkEndorsementMessage(
        SpiceChunkEndorsement::new(chunk_id, execution_result, &signer),
        RecvMessagePermit::none(),
    ));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_partial_data_for_already_endorsed_witness() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let (incoming_data, recipient) = witness_incoming_data(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let witness = new_test_witness(&block);
    record_endorsement(&chain, witness.chunk_id().clone(), &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);

    let SpiceIncomingPartialData { data, .. } = incoming_data;
    let result = actor.receive_data(data);
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_matches!(result, Ok(()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_partial_data_for_witness_with_receipt_id() {
    let (_genesis, chain) = setup(4, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);
    {
        let (witness_partial_data, _) = witness_incoming_data(&chain, &block);
        let witness_partial_data = SpicePartialDataBuilder::from_default(witness_partial_data.data);

        let data = SpicePartialDataBuilder::from_default(incoming_data.data)
            .commitment(witness_partial_data.commitment)
            .parts(witness_partial_data.parts)
            .build();
        let result = actor.receive_data(data);
        assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
        assert_matches!(
            result,
            Err(ReceiveError::SenderFault(SenderFault::GarbageCommitment(
                AssembledDataError::IdAndDataMismatch
            )))
        );
    }
    // The mismatch banned the commitment and bound its sender to it, so recovery has to
    // come from another producer.
    let honest_proof = new_test_receipt_proof(&block);
    let other_producer = producers_of_receipt_proof(&chain, &block, &honest_proof).swap_remove(1);
    let (honest_data, _) = get_incoming_data(
        &other_producer,
        &chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![honest_proof],
        },
    );
    actor.handle(honest_data);
    assert_matches!(outgoing_rc.try_recv(), Ok(_));
}

/// A garbage witness commitment binds its sender, so each test below recovers the witness from
/// the shard's second producer.
fn assert_witness_delivered_from_another_producer(
    chain: &Chain,
    block: &Block,
    actor: &mut SpiceDataDistributorActor,
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) {
    let (honest_data, _) = witness_incoming_data_from(chain, block, 1);
    actor.handle(honest_data);
    assert_eq!(drain_delivered_witnesses(outgoing_rc), vec![new_test_witness(block)]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_partial_data_for_receipt_with_witness_id() {
    let (_genesis, chain) = setup(4, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = witness_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);
    {
        let (receipt_partial_data, _) = receipt_proof_incoming_data(&chain, &block);
        let receipt_partial_data = SpicePartialDataBuilder::from_default(receipt_partial_data.data);

        let data = SpicePartialDataBuilder::from_default(incoming_data.data)
            .commitment(receipt_partial_data.commitment)
            .parts(receipt_partial_data.parts)
            .build();
        let result = actor.receive_data(data);
        assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
        assert_matches!(
            result,
            Err(ReceiveError::SenderFault(SenderFault::GarbageCommitment(
                AssembledDataError::IdAndDataMismatch
            )))
        );
    }
    assert_witness_delivered_from_another_producer(&chain, &block, &mut actor, &mut outgoing_rc);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_partial_data_for_witness_with_wrong_shard_id() {
    let (_genesis, chain) = setup(4, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = witness_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);
    {
        let state_witness = new_test_witness(&block);
        let different_chunk_header = block
            .chunks()
            .iter_raw()
            .find(|chunk| chunk.shard_id() != state_witness.chunk_id().shard_id)
            .cloned()
            .unwrap();
        let witness_with_different_shard =
            new_test_witness_for_chunk(&block, &different_chunk_header);
        let producer =
            witness_producer_accounts(&chain, &block, &witness_with_different_shard).swap_remove(0);
        let (incoming_data_for_different_witness, _recipient) = get_incoming_data(
            &producer,
            &chain,
            SpiceDistributorStateWitness {
                contract_accesses: HashSet::new(),
                state_witness: witness_with_different_shard,
            },
        );
        let incoming_data_for_different_witness =
            SpicePartialDataBuilder::from_default(incoming_data_for_different_witness.data);
        let data = SpicePartialDataBuilder::from_default(incoming_data.data)
            .commitment(incoming_data_for_different_witness.commitment)
            .parts(incoming_data_for_different_witness.parts)
            .build();
        let result = actor.receive_data(data);
        assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
        assert_matches!(
            result,
            Err(ReceiveError::SenderFault(SenderFault::GarbageCommitment(
                AssembledDataError::InvalidWitnessChunkId
            )))
        );
    }
    assert_witness_delivered_from_another_producer(&chain, &block, &mut actor, &mut outgoing_rc);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_partial_data_for_witness_with_wrong_block_hash() {
    let (_genesis, chain) = setup(4, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = witness_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);
    {
        let prev_block = chain.chain_store.get_block(block.header().prev_hash()).unwrap();
        let (incoming_data_for_different_witness, _recipient) =
            witness_incoming_data(&chain, &prev_block);
        let incoming_data_for_different_witness =
            SpicePartialDataBuilder::from_default(incoming_data_for_different_witness.data);
        let data = SpicePartialDataBuilder::from_default(incoming_data.data)
            .commitment(incoming_data_for_different_witness.commitment)
            .parts(incoming_data_for_different_witness.parts)
            .build();
        let result = actor.receive_data(data);
        assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
        assert_matches!(
            result,
            Err(ReceiveError::SenderFault(SenderFault::GarbageCommitment(
                AssembledDataError::InvalidWitnessChunkId
            )))
        );
    }
    assert_witness_delivered_from_another_producer(&chain, &block, &mut actor, &mut outgoing_rc);
}

macro_rules! test_invalid_incoming_partial_data_without_block {
    ($($name:ident ( $result:pat, $partial_data_func:ident, $default:ident , $build_block:block ) )+) => {
        mod test_invalid_incoming_partial_data_without_block {
            use super::*;
            $(
                #[test]
                #[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
                fn $name() {
                    let (genesis, mut chain) = setup(2, 0);
                    let block = latest_block(&chain);

                    let receiver_chain = new_chain(&chain, &genesis);

                    // We use next_block to get starting incoming data calling into data
                    // distribution.
                    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
                    process_block(&mut chain, &next_block);
                    let (incoming_data, recipient) = $partial_data_func(&chain, &next_block);

                    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
                    let mut actor = new_actor_for_account(outgoing_sc, &receiver_chain, &recipient);
                    {
                        let $default =
                            SpicePartialDataBuilder::from_default(incoming_data.data.clone());
                        let partial_data = $build_block;
                        assert!(!receiver_chain.chain_store.block_exists(partial_data.block_hash()));
                        let result = actor.receive_data(partial_data);
                        assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
                        assert_matches!(result, $result);
                    }
                }
            )+
        }
    }
}

test_invalid_incoming_partial_data_without_block! {
    invalid_sender_of_receipts(Err(ReceiveError::Rejected(Rejected::UnknownSender)), receipt_proof_incoming_data, default, {
        default
            .sender(AccountId::from_str("invalid-sender").unwrap())
            .build()
    })
    invalid_sender_of_witness(Err(ReceiveError::Rejected(Rejected::UnknownSender)), witness_incoming_data, default, {
        default
            .sender(AccountId::from_str("invalid-sender").unwrap())
            .build()
    })
    sender_is_not_producer(Ok(()), receipt_proof_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
            from_shard_id: _,
            block_hash,
            to_shard_id,
        }) = default.id
        else {
            panic!();
        };
        let from_shard_id = to_shard_id;
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
                from_shard_id,
                block_hash,
                to_shard_id,
            }))
            .build()
    })
    unknown_receipts_from_shard(Ok(()), receipt_proof_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
            from_shard_id: _,
            block_hash,
            to_shard_id,
        }) = default.id
        else {
                panic!();
        };
        let from_shard_id = ShardId::new(42);
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
                from_shard_id,
                block_hash,
                to_shard_id,
            }))
            .build()
    })
    unknown_witness_shard_id(Ok(()), witness_incoming_data, default, {
        let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness {
            shard_id: _,
            block_hash,
        }) = default.id
        else {
            panic!();
        };
        let shard_id = ShardId::new(42);
        default
            .id(SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness {
                block_hash,
                shard_id,
            }))
            .build()
    })
    invalid_signature(Err(ReceiveError::Rejected(Rejected::InvalidSignature)), receipt_proof_incoming_data, default, {
        default
            .build_with_signature(Signature::default())
    })
    empty_parts(Err(ReceiveError::Rejected(Rejected::SizeOutOfBounds)), receipt_proof_incoming_data, default, {
        default.parts(vec![]).build()
    })
}

/// Witness parts for a block the node has not stored are parked whoever the node is: without
/// the block the node cannot tell whom the witness is for.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_parts_for_a_block_not_stored_are_parked_on_any_node() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);

    let receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);
    let (incoming_data, _recipient) = witness_incoming_data(&chain, &next_block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(
        outgoing_sc,
        &receiver_chain,
        &AccountId::from_str("non-validator").unwrap(),
    );
    assert!(!receiver_chain.chain_store.block_exists(next_block.hash()));
    let result = actor.receive_data(incoming_data.data);
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_matches!(result, Ok(()));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_incoming_data_is_processed_with_block_arriving_late() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);

    let mut receiver_chain = new_chain(&chain, &genesis);

    // We use next_block to get starting incoming data calling into data
    // distribution.
    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &next_block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &receiver_chain, &recipient);

    actor.handle(incoming_data);
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));

    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });
    assert_matches!(outgoing_rc.try_recv(), Ok(_));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_receipt_proof_for_a_stored_unprocessed_block_from_a_non_producer_is_not_parked() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let default = SpicePartialDataBuilder::from_default(incoming_data.data.clone());
    let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::ReceiptProof {
        from_shard_id, ..
    }) = default.id
    else {
        panic!()
    };
    let non_producer = non_producer_of_shard(&chain, &block, from_shard_id);
    let from_non_producer = default.sender(non_producer).build();

    let result = actor.receive_data(from_non_producer);

    assert_matches!(result, Err(ReceiveError::SenderFault(SenderFault::NotAProducer)));
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    actor.handle(incoming_data);
    assert_matches!(
        outgoing_rc.try_recv(),
        Ok(OutgoingMessage::ExecutorIncomingUnverifiedReceipts(_))
    );
}

/// The startup walk counts the blocks it visits as processed, so data for them is not held for
/// a trigger that already happened before the restart.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_receipt_proof_for_a_block_walked_on_startup_is_delivered_without_a_trigger() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);

    actor.handle(incoming_data);

    assert_eq!(
        drain_outgoing_delivered_receipts(&mut outgoing_rc),
        vec![test_receipt_proof_data_id(&block)]
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_receipt_proof_not_needed_for_a_block_walked_on_startup_is_irrelevant() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let (_, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    // The proof in the other direction targets a shard the recipient does not track.
    let ShardProof { from_shard_id, to_shard_id, .. } = new_test_receipt_proof(&block).1;
    let receipt_proof = ReceiptProof(
        vec![],
        ShardProof { from_shard_id: to_shard_id, to_shard_id: from_shard_id, proof: vec![] },
    );
    let producer = producers_of_receipt_proof(&chain, &block, &receipt_proof).swap_remove(0);
    let (not_needed, _) = get_incoming_data(
        &producer,
        &chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![receipt_proof],
        },
    );

    let result = actor.receive_data(not_needed.data);

    assert_matches!(result, Ok(()));
}

/// The startup walk starts at the cut-off, which follows certification on a node that applies
/// no shard: the uncertified block at the final execution head is tracked too.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_tracking_witnesses_from_forks_on_start() {
    let (_genesis, mut chain) = setup_with_shard_layout(1, 1, ShardLayout::single_shard());
    let block = latest_block(&chain);
    let validator = non_producer_witness_validator_account(&chain);

    let next_block = produce_block(&mut chain, &block);
    let next_next_block = produce_block(&mut chain, &next_block);
    let fork_block = produce_block(&mut chain, &block);

    save_final_execution_head(&chain, &block);

    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &validator);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);

    for block in [&block, &next_block, &next_next_block, &fork_block] {
        assert!(tracks_witness_of(&actor, &chain, block), "{:?}", block.hash());
    }
}

fn save_heads(chain: &mut Chain, head: &Block, final_head: &Block) {
    let mut store_update = chain.mut_chain_store().store_update();
    store_update.save_head(&Tip::from_header(head.header())).unwrap();
    store_update.save_final_head(&Tip::from_header(final_head.header()));
    store_update.commit();
}

/// Whether `validator`'s distributor, started on `chain`, tracks the witness of each of
/// `blocks`.
fn witnesses_tracked_on_start(
    chain: &Chain,
    validator: &AccountId,
    blocks: &[&Block],
) -> Vec<bool> {
    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, chain, validator);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    blocks.iter().map(|block| tracks_witness_of(&actor, chain, block)).collect()
}

/// With a pre-spice head on startup, the node tracks the boundary witnesses of every
/// last pre-spice block past the final head, not only the head's. Here the head is a
/// sibling of another last pre-spice block, at the same height.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_tracking_boundary_witnesses_from_forks_on_start() {
    init_test_logger();
    let signer = Arc::new(create_test_signer("test-producer-0"));
    // A chunk validator that applies no shard itself, so it needs every witness.
    let validator = AccountId::from_str("test-validator-0").unwrap();
    let genesis = pre_spice_boundary_genesis(
        &["test-producer-0"],
        &["test-validator-0"],
        ShardLayout::multi_shard(2, 0),
    );
    let mut chain = get_chain_with_genesis(Clock::real(), genesis);
    let last_pre_spice = build_to_last_pre_spice_block(&mut chain, &signer);
    let fork_point = chain.get_block(last_pre_spice.header().prev_hash()).unwrap();
    let sibling =
        build_pre_spice_block(&mut chain, &fork_point, last_pre_spice.header().height(), &signer);
    assert_ne!(sibling.hash(), last_pre_spice.hash());
    assert!(is_last_pre_spice_block(chain.epoch_manager.as_ref(), sibling.hash()).unwrap());
    save_heads(&mut chain, &sibling, &fork_point);

    assert_eq!(
        witnesses_tracked_on_start(&chain, &validator, &[&last_pre_spice, &sibling, &fork_point]),
        vec![true, true, false]
    );
}

/// A last pre-spice block whose body cannot be read must not stop the node tracking the
/// witnesses of the other last pre-spice blocks on startup.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_tracking_boundary_witnesses_skips_a_block_it_cannot_read_on_start() {
    init_test_logger();
    let signer = Arc::new(create_test_signer("test-producer-0"));
    // A chunk validator that applies no shard itself, so it needs every witness.
    let validator = AccountId::from_str("test-validator-0").unwrap();
    let genesis = pre_spice_boundary_genesis(
        &["test-producer-0"],
        &["test-validator-0"],
        ShardLayout::multi_shard(2, 0),
    );
    let mut chain = get_chain_with_genesis(Clock::real(), genesis);
    let last_pre_spice = build_to_last_pre_spice_block(&mut chain, &signer);
    let fork_point = chain.get_block(last_pre_spice.header().prev_hash()).unwrap();
    let sibling =
        build_pre_spice_block(&mut chain, &fork_point, last_pre_spice.header().height(), &signer);
    assert_ne!(sibling.hash(), last_pre_spice.hash());
    save_heads(&mut chain, &sibling, &fork_point);
    // The walk takes blocks at one height in hash order. Drop the body of the first one,
    // keeping its header, so that waiting on its data fails.
    let (unreadable, readable) = if last_pre_spice.hash() < sibling.hash() {
        (&last_pre_spice, &sibling)
    } else {
        (&sibling, &last_pre_spice)
    };
    let mut store_update = chain.chain_store().store().store_update();
    store_update.delete(DBCol::Block, unreadable.hash().as_ref());
    store_update.commit();
    assert!(chain.get_block(unreadable.hash()).is_err());

    assert_eq!(
        witnesses_tracked_on_start(&chain, &validator, &[unreadable, readable]),
        vec![false, true]
    );
}

/// Activation seeds the spice final execution head to a pre-spice block, and
/// `all_next_block_hashes` links no pre-spice block to its children. On startup the node
/// must still reach the last pre-spice block, and the spice block past it.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_tracking_boundary_witnesses_from_pre_spice_final_execution_head_on_start() {
    init_test_logger();
    let signer = Arc::new(create_test_signer("test-producer-0"));
    // A chunk validator that applies no shard itself, so it needs every witness.
    let validator = AccountId::from_str("test-validator-0").unwrap();
    let genesis = pre_spice_boundary_genesis(
        &["test-producer-0"],
        &["test-validator-0"],
        ShardLayout::multi_shard(2, 0),
    );
    let mut chain = get_chain_with_genesis(Clock::real(), genesis);
    let last_pre_spice = build_to_last_pre_spice_block(&mut chain, &signer);
    let epoch_manager = chain.epoch_manager.clone();
    let first_spice = TestBlockBuilder::from_prev_block(Clock::real(), &last_pre_spice, signer)
        .chunks(get_fake_next_block_chunk_headers(&last_pre_spice, epoch_manager.as_ref()))
        .epoch_id(epoch_manager.get_epoch_id_from_prev_block(last_pre_spice.hash()).unwrap())
        .next_epoch_id(
            epoch_manager.get_next_epoch_id_from_prev_block(last_pre_spice.hash()).unwrap(),
        )
        .protocol_version(ProtocolFeature::Spice.protocol_version())
        .build();
    assert!(first_spice.is_spice_block());
    save_and_record_block(&mut chain, &first_spice);
    // A processed spice block always has its uncertified chunks recorded.
    let mut store_update = chain.chain_store.store().store_update();
    store_update.insert_ser(
        DBCol::uncertified_chunks(),
        first_spice.hash().as_ref(),
        &Vec::<SpiceUncertifiedChunkInfo>::new(),
    );
    store_update.commit();
    let final_execution_head = chain.get_block(last_pre_spice.header().prev_hash()).unwrap();
    save_heads(&mut chain, &first_spice, &final_execution_head);
    save_final_execution_head(&chain, &final_execution_head);

    assert_eq!(
        witnesses_tracked_on_start(
            &chain,
            &validator,
            &[&final_execution_head, &last_pre_spice, &first_spice]
        ),
        vec![false, true, true]
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_tracking_witnesses_we_already_endorsed_on_start() {
    let (_genesis, mut chain) = setup(1, 1);
    let block = latest_block(&chain);
    let shard_id = witness_shard_id(&block);
    let validator = witness_validator_account(&chain);

    let next_block = produce_block(&mut chain, &block);

    save_final_execution_head(&chain, &block);
    let chunk_id = SpiceChunkId { block_hash: *next_block.hash(), shard_id };
    record_endorsement(&chain, chunk_id.clone(), &validator);

    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &validator);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);

    assert!(!actor.is_tracking(&DataId::Coded(CodedId::Witness(chunk_id))));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_tracking_witnesses_we_produce_on_start() {
    let (_genesis, mut chain) = setup(1, 1);
    let block = latest_block(&chain);
    let shard_id = witness_shard_id(&block);
    let producer = chunk_producer_for_shard(&chain, shard_id);

    let next_block = produce_block(&mut chain, &block);

    save_final_execution_head(&chain, &block);

    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);

    let chunk_id = SpiceChunkId { block_hash: *next_block.hash(), shard_id };
    assert!(!actor.is_tracking(&DataId::Coded(CodedId::Witness(chunk_id))));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_waiting_on_receipts_without_final_execution_head_on_start() {
    let (genesis, chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    let recipient = chunk_producer_for_shard(&chain, to_shard_id);

    let mut last_block = latest_block(&chain);
    let mut blocks = HashSet::new();
    while !last_block.header().is_genesis() {
        blocks.insert(*last_block.hash());
        last_block = chain.get_block(last_block.header().prev_hash()).unwrap();
    }

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);

    for block_hash in &blocks {
        assert!(actor.is_tracking(&DataId::receipt_proof(*block_hash, from_shard_id, to_shard_id)));
    }
    // No block certifies a proof's source chunk, so the processed head pulls none of them.
    actor.handle(ProcessedBlock { block_hash: *latest_block(&chain).hash() });
    assert_eq!(requested_receipt_proofs(&mut outgoing_rc), vec![]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_waiting_on_receipts_from_forks_on_start() {
    let (genesis, mut chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    let recipient = chunk_producer_for_shard(&chain, to_shard_id);

    let block = latest_block(&chain);
    let next_block = produce_block(&mut chain, &block);
    let next_next_block = produce_block(&mut chain, &next_block);
    let fork_block = produce_block(&mut chain, &block);

    save_final_execution_head(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);

    let id_at =
        |block_hash: CryptoHash| DataId::receipt_proof(block_hash, from_shard_id, to_shard_id);
    for block_hash in [*next_block.hash(), *next_next_block.hash(), *fork_block.hash()] {
        assert!(actor.is_tracking(&id_at(block_hash)));
    }
    // The chunk executor declares the head block's proofs if the block after it misses them. The
    // walk tracks them too when certification is behind the head.
    // No block certifies a proof's source chunk, so the processed head pulls none of them.
    actor.handle(ProcessedBlock { block_hash: *next_next_block.hash() });
    assert_eq!(requested_receipt_proofs(&mut outgoing_rc), vec![]);
}

/// The source chunk was certified before a restart, and no later block certifies it again.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_proof_certified_before_a_restart_is_pulled_after_it() {
    let (genesis, mut chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    let recipient = chunk_producer_for_shard(&chain, to_shard_id);
    let block = latest_block(&chain);
    let certifying_block = produce_block_certifying_uncertified_chunks(&mut chain, &block);
    let later_block = produce_block(&mut chain, &certifying_block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);
    actor.handle(ProcessedBlock { block_hash: *later_block.hash() });

    let data_id = coded_wire_id(&DataId::receipt_proof(*block.hash(), from_shard_id, to_shard_id));
    let requested = requested_receipt_proofs(&mut outgoing_rc);
    let producers = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), from_shard_id)
        .unwrap();
    for producer in producers {
        assert!(
            requested.contains(&(producer.clone(), data_id.clone())),
            "{producer} was not asked for the proof: {requested:?}"
        );
    }
}

/// Stores an execution result for `chunk_id`, as the core writer does once it is certified.
fn save_execution_result(chain: &Chain, chunk_id: &SpiceChunkId) {
    let mut store_update = chain.chain_store.store().store_update();
    store_update.insert_ser(
        DBCol::execution_results(),
        &get_execution_results_key(&chunk_id.block_hash, chunk_id.shard_id),
        &test_execution_result(),
    );
    store_update.commit();
}

/// A node applying a shard whose chunks it does not produce is pushed nothing for it, so it tracks
/// the proofs into the shard only once the chunk executor misses them, and pulls them at once.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_receipt_proof_the_chunk_executor_misses_is_tracked_and_pulled_at_once() {
    let (genesis, chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    let me = AccountId::from_str("not-validator").unwrap();
    let block = latest_block(&chain);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(me))
        .tracked_shards_config(TrackedShardsConfig::AllShards)
        .build(outgoing_sc, &chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);
    let id = DataId::receipt_proof(*block.hash(), from_shard_id, to_shard_id);
    assert!(!actor.is_tracking(&id));

    let source = SpiceChunkId { block_hash: *block.hash(), shard_id: from_shard_id };
    save_execution_result(&chain, &source);
    actor.handle(SpiceReceiptProofNeeds {
        to_shard: to_shard_id,
        change: NeedChange::Needed(vec![source]),
    });

    assert!(actor.is_tracking(&id));
    let requested = requested_receipt_proofs(&mut outgoing_rc);
    let producers = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), from_shard_id)
        .unwrap();
    for producer in producers {
        assert!(
            requested.contains(&(producer.clone(), coded_wire_id(&id))),
            "{producer} was not asked for the proof: {requested:?}"
        );
    }

    actor.handle(SpiceReceiptProofNeeds {
        to_shard: to_shard_id,
        change: NeedChange::NoLongerNeeded,
    });
    assert!(!actor.is_tracking(&id));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_waiting_on_receipts_we_already_have_on_start() {
    let (genesis, mut chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    let recipient = chunk_producer_for_shard(&chain, to_shard_id);

    let block = latest_block(&chain);
    let next_block = produce_block(&mut chain, &block);

    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(
        &mut store_update,
        next_block.hash(),
        &ReceiptProof(vec![], ShardProof { from_shard_id, to_shard_id, proof: vec![] }),
    );
    store_update.commit();

    save_final_execution_head(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);

    assert!(!actor.is_tracking(&DataId::receipt_proof(
        *next_block.hash(),
        from_shard_id,
        to_shard_id
    )));
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(
        !requests.iter().any(|(id, _)| matches!(id, SpiceCodedDataIdentifier::ReceiptProof { .. }))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_waiting_on_receipts_we_produce_on_start() {
    let (genesis, mut chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    let producer = chunk_producer_for_shard(&chain, from_shard_id);

    let block = latest_block(&chain);
    let next_block = produce_block(&mut chain, &block);

    save_final_execution_head(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);

    assert!(!actor.is_tracking(&DataId::receipt_proof(
        *next_block.hash(),
        from_shard_id,
        to_shard_id
    )));
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(
        !requests.iter().any(|(id, _)| matches!(id, SpiceCodedDataIdentifier::ReceiptProof { .. }))
    );
}

/// A new block's witness is tracked but not pulled: the push has a block to arrive first.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_tracking_witness_for_new_block_when_validator() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (incoming_witness_data, witness_recipient) = witness_incoming_data(&chain, &next_block);
    let data_id = SpicePartialDataBuilder::from_default(incoming_witness_data.data).id;

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &receiver_chain, &witness_recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    let SpiceDataIdentifier::Coded(coded_id) = &data_id else {
        panic!("a witness id is coded");
    };
    assert!(actor.is_tracking(&DataId::Coded(CodedId::from(coded_id))));
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(!requests.into_iter().map(|(id, _)| SpiceDataIdentifier::Coded(id)).contains(&data_id));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_tracking_witness_for_new_block_when_not_validator() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(
        outgoing_sc,
        &receiver_chain,
        &AccountId::from_str("not-validator").unwrap(),
    );
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    assert!(!tracks_witness_of(&actor, &receiver_chain, &next_block));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_tracking_witness_for_new_block_without_signer() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(None).build(outgoing_sc, &receiver_chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    assert!(!tracks_witness_of(&actor, &receiver_chain, &next_block));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_waiting_on_receipts_we_do_not_produce_for_new_block() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (_, receipts_recipient) = receipt_proof_incoming_data(&chain, &next_block);
    let data_id = test_receipt_proof_data_id(&next_block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &receiver_chain, &receipts_recipient);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    fake_runner.run_queued_actions(&mut actor);
    assert!(actor.is_tracking(&data_id));
    // The proof's source chunk is not certified as of its own block, so it is not pulled yet.
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(
        !requests.iter().any(|(id, _)| matches!(id, SpiceCodedDataIdentifier::ReceiptProof { .. }))
    );
}

/// Every data request queued, by the producer it goes to; drops every other message.
fn drain_outgoing_pull_requests(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
    requester: &AccountId,
) -> BTreeMap<AccountId, BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>> {
    let mut requests = BTreeMap::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceDataRequest { request, producer },
        } = message
        else {
            continue;
        };
        let key = create_test_signer(requester.as_str()).public_key();
        let (wants, _codes, sender) = request
            .into_verified(&producer, &[key])
            .expect("a built request is signed by the node for the producer it goes to");
        assert_eq!(&sender, requester);
        assert!(requests.insert(producer, wants).is_none(), "two requests to one producer");
    }
    requests
}

/// Processes `block` at `requester`'s actor and drops the witness pulls it sends. The actor never
/// processed `block`'s ancestors, so their uncertified designated witnesses are tracked and pulled
/// at `block`'s opening.
fn process_block_dropping_witness_pulls(
    actor: &mut SpiceDataDistributorActor,
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
    requester: &AccountId,
    block: &Block,
) {
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    let key = create_test_signer(requester.as_str()).public_key();
    while let Ok(message) = outgoing_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceDataRequest { request, producer },
        } = message
        else {
            panic!("not a pull request");
        };
        let (wants, _codes, _requester) =
            request.into_verified(&producer, std::slice::from_ref(&key)).unwrap();
        assert!(wants.keys().all(|id| matches!(id, SpiceCodedDataIdentifier::Witness { .. })));
    }
}

/// The receipt proof of `block` and the recipient whose node pulls it: a producer of the
/// destination shard that does not produce the source shard. Asserts one pushed part
/// cannot decode the proof on its own.
fn receipt_proof_pull_setup(
    chain: &Chain,
    block: &Block,
) -> (ReceiptProof, Vec<AccountId>, AccountId) {
    let receipt_proof = new_test_receipt_proof(block);
    let producers = producers_of_receipt_proof(chain, block, &receipt_proof);
    assert!(
        reed_solomon_num_data_parts(producers.len(), DATA_PARTS_RATIO) >= 2,
        "one part alone must not decode"
    );
    let recipient = recipients_of_receipt_proof(chain, block, &receipt_proof)
        .into_iter()
        .find(|account| !producers.contains(account))
        .unwrap();
    (receipt_proof, producers, recipient)
}

/// `producer`'s pushed part of `receipt_proof`, as its recipients receive it.
fn pushed_receipt_proof_part(
    chain: &Chain,
    block: &Block,
    producer: &AccountId,
    receipt_proof: ReceiptProof,
) -> SpiceIncomingPartialData {
    let (data, _) = get_incoming_data(
        producer,
        chain,
        SpiceDistributorOutgoingReceipts {
            block_hash: *block.hash(),
            receipt_proofs: vec![receipt_proof],
        },
    );
    data
}

/// Once the source chunk is certified, the processed block pulls a receipt proof one
/// pushed part short: the pushing producer is asked for the commitment's gaps and every
/// silent producer for its own ordinal, in one request each.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_processed_block_pulls_a_certified_receipt_proof_from_its_producers() {
    let (_genesis, mut chain) = setup(8, 0);
    let block = latest_block(&chain);
    let (receipt_proof, producers, recipient) = receipt_proof_pull_setup(&chain, &block);
    let pushed = pushed_receipt_proof_part(&chain, &block, &producers[0], receipt_proof);
    let data_id = coded_wire_id(&test_receipt_proof_data_id(&block));
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);

    // As of its own block the source chunk is not certified, so nothing is pulled yet.
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    actor.handle(pushed);
    assert!(drain_outgoing_pull_requests(&mut outgoing_rc, &recipient).is_empty());

    let certifying_block = produce_block_certifying_uncertified_chunks(&mut chain, &block);
    actor.handle(ProcessedBlock { block_hash: *certifying_block.hash() });

    let requests = drain_outgoing_pull_requests(&mut outgoing_rc, &recipient);
    let mut expected = BTreeMap::new();
    let gaps: BTreeSet<u64> = (1..producers.len() as u64).collect();
    expected.insert(producers[0].clone(), BTreeMap::from([(data_id.clone(), gaps)]));
    for (ordinal, producer) in producers.iter().enumerate().skip(1) {
        let own = BTreeSet::from([ordinal as u64]);
        expected.insert(producer.clone(), BTreeMap::from([(data_id.clone(), own)]));
    }
    assert_eq!(requests, expected);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_waiting_on_receipts_we_produce_for_new_block() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (_, receipts_recipient) = receipt_proof_incoming_data(&chain, &next_block);
    let data_id = test_receipt_proof_data_id(&next_block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(receipts_recipient))
        .tracked_shards_config(TrackedShardsConfig::AllShards)
        .build(outgoing_sc, &receiver_chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    fake_runner.run_queued_actions(&mut actor);
    assert!(!actor.is_tracking(&data_id));
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(
        !requests.iter().any(|(id, _)| matches!(id, SpiceCodedDataIdentifier::ReceiptProof { .. }))
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_tracking_witnesses_of_shards_we_apply_for_new_block() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (_, recipient) = witness_incoming_data(&chain, &next_block);

    let (outgoing_sc, _outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(recipient))
        .tracked_shards_config(TrackedShardsConfig::AllShards)
        .build(outgoing_sc, &receiver_chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    assert!(!tracks_witness_of(&actor, &receiver_chain, &next_block));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_requesting_data_we_already_received() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &next_block);
    let data_id = SpicePartialDataBuilder::from_default(incoming_data.data.clone()).id;

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(recipient)).build(outgoing_sc, &receiver_chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });
    actor.handle(incoming_data);

    fake_runner.run_queued_actions(&mut actor);
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(!requests.into_iter().map(|(id, _)| SpiceDataIdentifier::Coded(id)).contains(&data_id));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_not_requesting_data_we_already_received_before_block() {
    let (genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);
    let mut receiver_chain = new_chain(&chain, &genesis);

    let next_block = build_block(chain.epoch_manager.as_ref(), &block);
    process_block(&mut chain, &next_block);

    let (incoming_data, recipient) = receipt_proof_incoming_data(&chain, &next_block);
    let data_id = SpicePartialDataBuilder::from_default(incoming_data.data.clone()).id;

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(recipient)).build(outgoing_sc, &receiver_chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    actor.handle(incoming_data);
    process_block(&mut receiver_chain, &next_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    fake_runner.run_queued_actions(&mut actor);
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(!requests.into_iter().map(|(id, _)| SpiceDataIdentifier::Coded(id)).contains(&data_id));
}

/// Sends a validator the witness of the first block of the epoch in which the producer's key
/// rotates, before the validator knows that block, signed with the producer's key from before
/// the rotation or after it. Returns whether the validator reconstructs the witness once the block
/// arrives.
fn reconstructs_pending_witness_across_key_rotation(sign_with_new_key: bool) -> bool {
    let SpiceKeyRotationSetup {
        genesis,
        mut chain,
        producer,
        new_signer,
        rotation_epoch_id,
        first_rotated_block: block,
    } = setup_spice_key_rotation();
    let mut receiver_chain = new_chain(&chain, &genesis);
    // Data for a block not stored is checked against the keys of the header head's epoch and the
    // next, which is where the block is.
    assert_eq!(receiver_chain.chain_store.header_head().unwrap().next_epoch_id, rotation_epoch_id);
    process_block(&mut chain, &block);

    // The producer's actor signs with the key from before the rotation.
    let (producer_sc, mut producer_rc) = unbounded_channel();
    let mut producer_actor = new_actor_for_account(producer_sc, &chain, &producer);
    producer_actor.handle(SpiceDistributorStateWitness {
        contract_accesses: HashSet::new(),
        state_witness: new_test_witness(&block),
    });
    let old_keys = [create_test_signer(producer.as_str()).public_key()];

    let validator: AccountId = "test-validator-0".parse().unwrap();
    let (receiver_sc, mut receiver_rc) = unbounded_channel();
    let mut receiver = new_actor_for_account(receiver_sc, &receiver_chain, &validator);
    for (data, recipients) in drain_outgoing_partial_data(&mut producer_rc) {
        assert!(recipients.contains(&validator));
        let data = if sign_with_new_key {
            let Ok(SpiceVerifiedPartialData::Coded(verified)) = data.into_verified(&old_keys)
            else {
                panic!("the producer pushes coded data signed with its old key");
            };
            let (id, commitment, parts, _) = verified.into_parts();
            SpicePartialData::new(SpiceDataContent::Coded { id, commitment, parts }, &new_signer)
        } else {
            data
        };
        // Ok means the data passed the check without its block and is kept as pending.
        assert_matches!(receiver.receive_data(data), Ok(()));
    }
    assert_matches!(receiver_rc.try_recv(), Err(TryRecvError::Empty));

    process_block(&mut receiver_chain, &block);
    receiver.handle(ProcessedBlock { block_hash: *block.hash() });
    let mut reconstructed = false;
    while let Ok(message) = receiver_rc.try_recv() {
        reconstructed |= matches!(message, OutgoingMessage::ChunkStateWitnessMessage(_));
    }
    reconstructed
}

/// Data for a block not stored is checked against the sender's keys of the header head's epoch
/// and the next, so data signed with the key a rotation in the next epoch brings in is used.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_pending_data_signed_with_the_key_rotated_in_by_the_next_epoch_is_used() {
    assert!(reconstructs_pending_witness_across_key_rotation(true));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_pending_data_signed_with_the_key_before_a_rotation_in_the_next_epoch_is_used() {
    assert!(reconstructs_pending_witness_across_key_rotation(false));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_data_request_with_receipts_in_store() {
    let (genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let recipient_chain = new_chain(&chain, &genesis);

    let receipt_proof = new_test_receipt_proof(&block);
    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(&mut store_update, block.hash(), &receipt_proof);
    store_update.commit();
    let mut producers = producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let (_incoming_data, recipient) = receipt_proof_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    let data_id = SpiceCodedDataIdentifier::ReceiptProof {
        block_hash: *block.hash(),
        from_shard_id: receipt_proof.1.from_shard_id,
        to_shard_id: receipt_proof.1.to_shard_id,
    };
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(want_all_parts(data_id, total_parts), &recipient, &producer),
        recv_permit: RecvMessagePermit::none(),
    });
    let (partial_data, recipients) = drain_outgoing_partial_data(&mut outgoing_rc).swap_remove(0);
    assert_eq!(recipients, HashSet::from([recipient.clone()]));

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &recipient_chain, &recipient);
    process_block_dropping_witness_pulls(&mut actor, &mut outgoing_rc, &recipient, &block);
    actor.handle(SpiceIncomingPartialData {
        data: partial_data,
        recv_permit: RecvMessagePermit::none(),
    });

    let message = outgoing_rc.try_recv().unwrap();
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    let OutgoingMessage::ExecutorIncomingUnverifiedReceipts(ExecutorIncomingUnverifiedReceipts {
        receipt_proof: reconstructed_receipt_proof,
        ..
    }) = message
    else {
        panic!();
    };
    assert_eq!(reconstructed_receipt_proof, receipt_proof);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_data_request_with_witness_in_store() {
    let (genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let recipient_chain = new_chain(&chain, &genesis);

    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );

    let mut producers = witness_producer_accounts(&chain, &block, &state_witness);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let (_incoming_data, recipient) = witness_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    let data_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(want_all_parts(data_id, total_parts), &recipient, &producer),
        recv_permit: RecvMessagePermit::none(),
    });
    let (partial_data, recipients) = drain_outgoing_partial_data(&mut outgoing_rc).swap_remove(0);
    assert_eq!(recipients, HashSet::from([recipient.clone()]));

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &recipient_chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    actor.handle(SpiceIncomingPartialData {
        data: partial_data,
        recv_permit: RecvMessagePermit::none(),
    });

    assert_eq!(drain_delivered_witnesses(&mut outgoing_rc), vec![state_witness]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_data_request_answers_with_the_code_of_the_named_chunk() {
    let (_genesis, mut chain) = setup(2, 0);
    let block = build_block(chain.epoch_manager.as_ref(), &latest_block(&chain));
    process_block(&mut chain, &block);
    let chunk = SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(0) };
    let code: &[u8] = b"contract code";
    let code_hash = CodeHash(hash(code));
    store_code(&chain, &chunk, &[code], &[code]);

    let producers = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), chunk.shard_id)
        .unwrap();
    let producer = producers[0].clone();
    let requester = chain
        .epoch_manager
        .get_chunk_validator_assignments(
            block.header().epoch_id(),
            chunk.shard_id,
            block.header().height(),
        )
        .unwrap()
        .ordered_chunk_validators()
        .into_iter()
        .find(|validator| *validator != producer)
        .expect("a designated validator other than the producer");
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    let code_id = SpiceCodeId {
        block_hash: chunk.block_hash,
        shard_id: chunk.shard_id,
        code_hash: code_hash.clone(),
    };
    let signer = create_test_signer(requester.as_str());
    actor.handle(SpiceDataRequestMessage {
        request: SpiceDataRequest::new(
            BTreeMap::new(),
            BTreeSet::from([code_id.clone()]),
            &producer,
            &signer,
        ),
        recv_permit: RecvMessagePermit::none(),
    });

    let mut sent = drain_outgoing_partial_data(&mut outgoing_rc);
    assert_eq!(sent.len(), 1);
    let (partial_data, recipients) = sent.swap_remove(0);
    assert_eq!(recipients, HashSet::from([requester]));
    assert_matches!(
        partial_data.content(),
        SpiceDataContent::ContractCode { id, bytes } if *id == code_id && &**bytes == code
    );
    let signer = create_test_signer(producer.as_str());
    let Ok(SpiceVerifiedPartialData::Blob(blob)) =
        partial_data.into_verified(&[signer.public_key()])
    else {
        panic!("the code verifies under the producer's key");
    };
    let (verified_id, verified_code, sender) = blob.into_parts();
    assert_eq!((verified_id, verified_code.code_hash(), sender), (code_id, &code_hash, producer));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_batched_data_request() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let receipt_proof = new_test_receipt_proof(&block);
    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(&mut store_update, block.hash(), &receipt_proof);
    store_update.commit();

    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );

    // The witness shard is the receipt proof's source shard, so one producer holds both.
    let receipts_producers = producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let witness_producers = witness_producer_accounts(&chain, &block, &state_witness);
    let producer = receipts_producers[0].clone();
    assert!(witness_producers.contains(&producer));

    let witness_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    let receipts_id = SpiceCodedDataIdentifier::ReceiptProof {
        block_hash: *block.hash(),
        from_shard_id: receipt_proof.1.from_shard_id,
        to_shard_id: receipt_proof.1.to_shard_id,
    };
    let (_incoming_data, requester) = receipt_proof_incoming_data(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(
            BTreeMap::from([
                (witness_id.clone(), (0..witness_producers.len() as u64).collect()),
                (receipts_id.clone(), (0..receipts_producers.len() as u64).collect()),
            ]),
            &requester,
            &producer,
        ),
        recv_permit: RecvMessagePermit::none(),
    });

    let served: HashSet<_> = drain_outgoing_partial_data(&mut outgoing_rc)
        .into_iter()
        .map(|(partial_data, recipients)| {
            assert_eq!(recipients, HashSet::from([requester.clone()]));
            SpicePartialDataBuilder::from_default(partial_data).id
        })
        .collect();
    let expected = [witness_id, receipts_id].map(SpiceDataIdentifier::Coded);
    assert_eq!(served, HashSet::from(expected));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_batched_data_request_serves_available_entries() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    // Never saved, so this entry has nothing to serve while the witness entry does.
    let receipt_proof = new_test_receipt_proof(&block);

    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );

    let receipts_producers = producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let witness_producers = witness_producer_accounts(&chain, &block, &state_witness);
    let producer = receipts_producers[0].clone();
    assert!(witness_producers.contains(&producer));

    let witness_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    let receipts_id = SpiceCodedDataIdentifier::ReceiptProof {
        block_hash: *block.hash(),
        from_shard_id: receipt_proof.1.from_shard_id,
        to_shard_id: receipt_proof.1.to_shard_id,
    };
    let (_incoming_data, requester) = receipt_proof_incoming_data(&chain, &block);
    // Entries are served in key order, so the one with nothing to serve has to come first for the
    // served witness to show the batch continued past it.
    assert!(receipts_id < witness_id);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(
            BTreeMap::from([
                (witness_id.clone(), (0..witness_producers.len() as u64).collect()),
                (receipts_id, (0..receipts_producers.len() as u64).collect()),
            ]),
            &requester,
            &producer,
        ),
        recv_permit: RecvMessagePermit::none(),
    });

    let served: HashSet<_> = drain_outgoing_partial_data(&mut outgoing_rc)
        .into_iter()
        .map(|(partial_data, _recipients)| SpicePartialDataBuilder::from_default(partial_data).id)
        .collect();
    assert_eq!(served, HashSet::from([SpiceDataIdentifier::Coded(witness_id)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_batched_data_request_continues_after_failing_entry() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let receipt_proof = new_test_receipt_proof(&block);
    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(&mut store_update, block.hash(), &receipt_proof);
    store_update.commit();

    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );

    let receipts_producers = producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let witness_producers = witness_producer_accounts(&chain, &block, &state_witness);
    let producer = receipts_producers[0].clone();
    assert!(witness_producers.contains(&producer));

    let witness_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    let receipts_id = SpiceCodedDataIdentifier::ReceiptProof {
        block_hash: *block.hash(),
        from_shard_id: receipt_proof.1.from_shard_id,
        to_shard_id: receipt_proof.1.to_shard_id,
    };
    let (_incoming_data, requester) = receipt_proof_incoming_data(&chain, &block);
    // Entries are served in key order, so the failing one has to come first for the witness to
    // prove the error did not end the batch.
    assert!(receipts_id < witness_id);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(
            BTreeMap::from([
                (witness_id.clone(), (0..witness_producers.len() as u64).collect()),
                // Outside the producer set, so serving this entry errors.
                (receipts_id, BTreeSet::from([receipts_producers.len() as u64])),
            ]),
            &requester,
            &producer,
        ),
        recv_permit: RecvMessagePermit::none(),
    });

    let served: HashSet<_> = drain_outgoing_partial_data(&mut outgoing_rc)
        .into_iter()
        .map(|(partial_data, _recipients)| SpicePartialDataBuilder::from_default(partial_data).id)
        .collect();
    assert_eq!(served, HashSet::from([SpiceDataIdentifier::Coded(witness_id)]));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn a_forged_data_request_sends_no_parts_and_counts_as_an_invalid_signature() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );
    let mut producers = witness_producer_accounts(&chain, &block, &state_witness);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let (_incoming_data, victim) = witness_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    let data_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    let attacker = InMemoryValidatorSigner::from_seed(victim, KeyType::ED25519, "attacker");

    actor.handle(SpiceDataRequestMessage {
        request: SpiceDataRequest::new(
            want_all_parts(data_id, total_parts),
            BTreeSet::new(),
            &producer,
            &attacker,
        ),
        recv_permit: RecvMessagePermit::none(),
    });

    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(actor.rejected_count(SpiceMessageKind::DataRequest, Rejected::InvalidSignature), 1);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_data_request_with_no_entries() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );
    let producer = witness_producer_accounts(&chain, &block, &state_witness).swap_remove(0);
    let (_incoming_data, requester) = witness_incoming_data(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(BTreeMap::new(), &requester, &producer),
        recv_permit: RecvMessagePermit::none(),
    });
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(actor.rejected_count(SpiceMessageKind::DataRequest, Rejected::NoEntries), 1);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_requesting_receipts_when_not_validator() {
    let (genesis, chain) = setup(2, 1);
    let requester_chain = new_chain(&chain, &genesis);

    let block = latest_block(&chain);
    let receipt_proof = new_test_receipt_proof(&block);
    let mut store_update = chain.chain_store.store().store_update();
    save_receipt_proof(&mut store_update, block.hash(), &receipt_proof);
    store_update.commit();

    let mut producers = producers_of_receipt_proof(&chain, &block, &receipt_proof);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let data_id = SpiceCodedDataIdentifier::ReceiptProof {
        block_hash: *block.hash(),
        from_shard_id: receipt_proof.1.from_shard_id,
        to_shard_id: receipt_proof.1.to_shard_id,
    };
    let to_shard_id = receipt_proof.1.to_shard_id;

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    let requester = AccountId::from_str("not-validator").unwrap();
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(want_all_parts(data_id, total_parts), &requester, &producer),
        recv_permit: RecvMessagePermit::none(),
    });
    let (partial_data, recipients) = drain_outgoing_partial_data(&mut outgoing_rc).swap_remove(0);
    assert_eq!(recipients, HashSet::from([requester.clone()]));

    let to_shard_uid = {
        let shard_layout = chain.epoch_manager.get_shard_layout(block.header().epoch_id()).unwrap();
        ShardUId::from_shard_id_and_layout(to_shard_id, &shard_layout)
    };

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(requester))
        .tracked_shards_config(TrackedShardsConfig::Shards(vec![to_shard_uid]))
        .build(outgoing_sc, &requester_chain);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    // The chunk executor misses the proof: nothing pushes it to a node producing no chunk.
    let source =
        SpiceChunkId { block_hash: *block.hash(), shard_id: receipt_proof.1.from_shard_id };
    save_execution_result(&requester_chain, &source);
    actor.handle(SpiceReceiptProofNeeds {
        to_shard: to_shard_id,
        change: NeedChange::Needed(vec![source]),
    });
    assert!(!drain_outgoing_data_requests(&mut outgoing_rc).is_empty());
    actor.handle(SpiceIncomingPartialData {
        data: partial_data,
        recv_permit: RecvMessagePermit::none(),
    });

    let message = outgoing_rc.try_recv().unwrap();
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    let OutgoingMessage::ExecutorIncomingUnverifiedReceipts(ExecutorIncomingUnverifiedReceipts {
        id: delivered_id,
        receipt_proof: reconstructed_receipt_proof,
    }) = message
    else {
        panic!();
    };
    assert_eq!(
        DataId::Coded(CodedId::ReceiptProof(delivered_id)),
        DataId::receipt_proof(
            *block.hash(),
            receipt_proof.1.from_shard_id,
            receipt_proof.1.to_shard_id,
        )
    );
    assert_eq!(receipt_proof, reconstructed_receipt_proof);
}

/// Verifies that contract accesses are served from the persistent store during catch-up
/// when the in-memory LRU cache has been evicted.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_served_from_store_on_catchup() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let state_witness = new_test_witness(&block);

    // Persist witness and contract accesses to the store (simulating what the executor does),
    // but do NOT send them through the actor (so the in-memory cache stays empty).
    let contract_accesses: HashSet<CodeHash> =
        HashSet::from([CodeHash(hash(&[1])), CodeHash(hash(&[2]))]);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &contract_accesses,
    );

    let mut producers = witness_producer_accounts(&chain, &block, &state_witness);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let (_incoming_data, recipient) = witness_incoming_data(&chain, &block);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    // Create a fresh actor — its cache is empty, so accesses must come from the store.
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    let data_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(want_all_parts(data_id, total_parts), &recipient, &producer),
        recv_permit: RecvMessagePermit::none(),
    });

    // Collect all outgoing messages and find the contract accesses message.
    let mut found_accesses = false;
    while let Ok(message) = outgoing_rc.try_recv() {
        if let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceChunkContractAccesses(targets, accesses_msg),
        } = message
        {
            assert_eq!(targets, vec![recipient.clone()]);
            let received: HashSet<CodeHash> = accesses_msg.contracts().iter().cloned().collect();
            assert_eq!(received, contract_accesses);
            found_accesses = true;
        }
    }
    assert!(found_accesses, "expected contract accesses message to be sent from store fallback");
}

/// Witness GC can delete the contract accesses after the witness was read for a request. The
/// request is then dropped instead of panicking.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_data_request_with_contract_accesses_garbage_collected() {
    let (_genesis, chain) = setup(2, 0);
    let block = latest_block(&chain);

    let state_witness = new_test_witness(&block);
    let shard_id = state_witness.chunk_id().shard_id;
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        shard_id,
        &state_witness,
        &HashSet::new(),
    );
    let mut store_update = chain.chain_store().store().store_update();
    store_update
        .delete(DBCol::contract_accesses(), &get_contract_accesses_key(block.hash(), shard_id));
    store_update.commit();

    let mut producers = witness_producer_accounts(&chain, &block, &state_witness);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let (_incoming_data, recipient) = witness_incoming_data(&chain, &block);
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    let data_id = SpiceCodedDataIdentifier::Witness { block_hash: *block.hash(), shard_id };
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(want_all_parts(data_id, total_parts), &recipient, &producer),
        recv_permit: RecvMessagePermit::none(),
    });
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_duplicate_contract_code_request_is_dropped() {
    let (_genesis, chain) = setup(1, 1);
    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);
    let chunk_id = state_witness.chunk_id().clone();
    let shard_id = chunk_id.shard_id;

    // Save witness and empty contract accesses so the request passes the access check.
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        shard_id,
        &state_witness,
        &HashSet::new(),
    );

    let producer = witness_producer_accounts(&chain, &block, &state_witness).swap_remove(0);
    let validator = witness_validators(&chain, &block, &state_witness)
        .into_iter()
        .find(|v| v != &producer)
        .unwrap();
    let validator_signer = create_test_signer(validator.as_str());

    let request = SpiceContractCodeRequest::new(chunk_id, HashSet::new(), &validator_signer);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    // First request should produce a response.
    actor.handle(SpiceContractCodeRequestMessage(request.clone(), RecvMessagePermit::none()));
    assert_matches!(
        outgoing_rc.try_recv(),
        Ok(OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceContractCodeResponse(_, _),
        })
    );
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));

    // Second identical request should be deduplicated — no response.
    actor.handle(SpiceContractCodeRequestMessage(request, RecvMessagePermit::none()));
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_code_request_invalid_signature_rejected() {
    let (_genesis, chain) = setup(1, 1);
    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);
    let chunk_id = state_witness.chunk_id().clone();

    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        chunk_id.shard_id,
        &state_witness,
        &HashSet::new(),
    );

    let producer = witness_producer_accounts(&chain, &block, &state_witness).swap_remove(0);
    let validator = witness_validators(&chain, &block, &state_witness)
        .into_iter()
        .find(|v| v != &producer)
        .unwrap();

    // Sign with a wrong key so signature verification fails.
    // Use the correct validator account ID but a different seed to produce a wrong key.
    let wrong_signer =
        InMemoryValidatorSigner::from_seed(validator, KeyType::ED25519, "wrong_seed");
    let tampered_request = SpiceContractCodeRequest::new(chunk_id, HashSet::new(), &wrong_signer);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    actor.handle(SpiceContractCodeRequestMessage(tampered_request, RecvMessagePermit::none()));
    // Invalid signature — no response should be sent.
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_code_request_invalid_contract_hash_rejected() {
    let (_genesis, chain) = setup(1, 1);
    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);
    let chunk_id = state_witness.chunk_id().clone();

    // Save witness and contract accesses with only hash_a.
    let hash_a = CodeHash(hash(&[1]));
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        chunk_id.shard_id,
        &state_witness,
        &HashSet::from([hash_a.clone()]),
    );

    let producer = witness_producer_accounts(&chain, &block, &state_witness).swap_remove(0);
    let validator = witness_validators(&chain, &block, &state_witness)
        .into_iter()
        .find(|v| v != &producer)
        .unwrap();
    let validator_signer = create_test_signer(validator.as_str());

    // Request a contract hash that was NOT accessed in the chunk.
    let hash_b = CodeHash(hash(&[2]));
    let request = SpiceContractCodeRequest::new(
        chunk_id.clone(),
        HashSet::from([hash_b.clone()]),
        &validator_signer,
    );

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    actor.handle(SpiceContractCodeRequestMessage(request, RecvMessagePermit::none()));
    // Contract not in valid accesses — no response should be sent.
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));

    // Request both hash_a (valid) and hash_b (invalid) ()using a fresh actor to
    // bypass dedup). Should still be rejected.
    let request =
        SpiceContractCodeRequest::new(chunk_id, HashSet::from([hash_a, hash_b]), &validator_signer);
    let (outgoing_sc2, mut outgoing_rc2) = unbounded_channel();
    let mut actor2 = new_actor_for_account(outgoing_sc2, &chain, &producer);
    actor2.handle(SpiceContractCodeRequestMessage(request, RecvMessagePermit::none()));
    assert_matches!(outgoing_rc2.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_code_request_with_repeated_hash_is_not_served() {
    let (_genesis, chain) = setup(1, 1);
    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);
    let chunk_id = state_witness.chunk_id().clone();

    let contract_bytes = b"fake-contract-wasm-bytes";
    let contract_hash = CodeHash(hash(contract_bytes));

    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        chunk_id.shard_id,
        &state_witness,
        &HashSet::from([contract_hash.clone()]),
    );

    let epoch_id = block.header().epoch_id();
    let shard_layout = chain.epoch_manager.get_shard_layout(epoch_id).unwrap();
    let shard_uid = ShardUId::from_shard_id_and_layout(chunk_id.shard_id, &shard_layout);
    let trie_store = TrieStoreAdapter::new(chain.chain_store.store());
    {
        let mut update = trie_store.store_update();
        update.increment_refcount_by(
            shard_uid,
            &contract_hash.0,
            contract_bytes,
            NonZero::new(1).unwrap(),
        );
        update.commit();
    }

    let producer = witness_producer_accounts(&chain, &block, &state_witness).swap_remove(0);
    let validator = witness_validators(&chain, &block, &state_witness)
        .into_iter()
        .find(|v| v != &producer)
        .unwrap();
    let validator_signer = create_test_signer(validator.as_str());

    // The hash is admissible; only the repeat makes the request invalid.
    let repeats = 8;
    let request = SpiceContractCodeRequest::new_with_contract_list(
        chunk_id,
        vec![contract_hash; repeats],
        &validator_signer,
    );

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    actor.handle(SpiceContractCodeRequestMessage(request, RecvMessagePermit::none()));

    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_code_request_happy_path() {
    let (_genesis, chain) = setup(1, 1);
    let block = latest_block(&chain);
    let state_witness = new_test_witness(&block);
    let chunk_id = state_witness.chunk_id().clone();

    let contract_bytes = b"fake-contract-wasm-bytes";
    let contract_hash = CodeHash(hash(contract_bytes));

    // Save witness and the contract hash as an accessed contract for this chunk.
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        chunk_id.shard_id,
        &state_witness,
        &HashSet::from([contract_hash.clone()]),
    );

    // Store the contract bytes in trie storage so TrieDBStorage can find them.
    let epoch_id = block.header().epoch_id();
    let shard_layout = chain.epoch_manager.get_shard_layout(epoch_id).unwrap();
    let shard_uid = ShardUId::from_shard_id_and_layout(chunk_id.shard_id, &shard_layout);
    let trie_store = TrieStoreAdapter::new(chain.chain_store.store());
    {
        let mut update = trie_store.store_update();
        update.increment_refcount_by(
            shard_uid,
            &contract_hash.0,
            contract_bytes,
            NonZero::new(1).unwrap(),
        );
        update.commit();
    }

    let producer = witness_producer_accounts(&chain, &block, &state_witness).swap_remove(0);
    let validator = witness_validators(&chain, &block, &state_witness)
        .into_iter()
        .find(|v| v != &producer)
        .unwrap();
    let validator_signer = create_test_signer(validator.as_str());

    let request = SpiceContractCodeRequest::new(
        chunk_id.clone(),
        HashSet::from([contract_hash]),
        &validator_signer,
    );

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);

    actor.handle(SpiceContractCodeRequestMessage(request, RecvMessagePermit::none()));

    let message = outgoing_rc.try_recv().unwrap();
    let OutgoingMessage::NetworkRequests {
        request: NetworkRequests::SpiceContractCodeResponse(target, response),
    } = message
    else {
        panic!("expected SpiceContractCodeResponse, got {message:?}");
    };
    assert_eq!(target, validator);
    assert_eq!(response.chunk_id(), &chunk_id);
    let decoded_contracts = response.decompress_contracts().unwrap();
    assert_eq!(decoded_contracts.len(), 1);
    assert_eq!(&*decoded_contracts[0].0, contract_bytes.as_slice());
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
}

fn grow_chain_until_fallback_opens(chain: &mut Chain, shard_id: ShardId) -> SpiceChunkId {
    grow_chain_toward_fallback_opening(chain, shard_id, 0)
}

/// Grows the chain until the all-stake fallback is `blocks_short` blocks away from opening for a
/// chunk of `shard_id`, and returns it. Takes the shard's first uncertified chunk, the oldest one,
/// since every block appends its own.
fn grow_chain_toward_fallback_opening(
    chain: &mut Chain,
    shard_id: ShardId,
    blocks_short: BlockHeight,
) -> SpiceChunkId {
    let head = chain.chain_store.head().unwrap();
    let chunk_info = chain
        .spice_core_reader
        .get_uncertified_chunks(&head.last_block_hash)
        .unwrap()
        .into_iter()
        .find(|chunk_info| chunk_info.chunk_id.shard_id == shard_id)
        .expect("no uncertified chunk for the shard");
    let certifiable_since =
        chunk_info.certifiable_since_height.expect("the oldest chunk is not certifiable yet");

    while chain.chain_store.head().unwrap().height + 1 + blocks_short
        < certifiable_since + SPICE_FALLBACK_CERTIFICATION_DELAY
    {
        produce_block(chain, &latest_block(chain));
    }
    chunk_info.chunk_id
}

fn broadcast_endorsement_chunk_ids(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> HashSet<SpiceChunkId> {
    let mut chunk_ids = HashSet::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceChunkEndorsement(_target, endorsement),
        } = message
        else {
            continue;
        };
        chunk_ids.insert(SpiceChunkId {
            block_hash: *endorsement.block_hash(),
            shard_id: endorsement.shard_id(),
        });
    }
    chunk_ids
}

/// Produces a block whose core statements carry `validator`'s stored endorsement of `chunk_id`.
fn produce_block_carrying_endorsement(
    chain: &mut Chain,
    prev_block: &Block,
    chunk_id: &SpiceChunkId,
    validator: &AccountId,
) -> Arc<Block> {
    let stored = chain
        .spice_core_reader
        .get_endorsement(&chunk_id.block_hash, chunk_id.shard_id, validator)
        .unwrap();
    let core_statement =
        SpiceCoreStatement::Endorsement(testonly_create_endorsement_core_statement(
            validator.clone(),
            stored.signature.clone(),
            SpiceEndorsementSignedData {
                execution_result_hash: stored.execution_result_hash,
                chunk_id: chunk_id.clone(),
            },
        ));
    let block = build_block_with_core_statements(
        chain.epoch_manager.as_ref(),
        prev_block,
        vec![core_statement],
    );
    process_block(chain, &block);
    block
}

fn endorsement_core_statement(chunk_id: &SpiceChunkId, endorser: AccountId) -> SpiceCoreStatement {
    let signer = create_test_signer(endorser.as_str());
    SpiceChunkEndorsement::new(chunk_id.clone(), test_execution_result(), &signer)
        .into_verified(&[signer.public_key()])
        .unwrap()
        .to_stored()
        .into_core_statement(chunk_id.clone(), endorser)
}

/// Endorsements of `chunk_id` by every validator that may endorse it on chain: the designated
/// set, or all of the epoch's validators for a fallback-only chunk.
fn certifying_endorsements(chain: &Chain, chunk_id: &SpiceChunkId) -> Vec<SpiceCoreStatement> {
    let epoch_manager = chain.epoch_manager.as_ref();
    let chunk_block_header = chain.chain_store.get_block_header(&chunk_id.block_hash).unwrap();
    let epoch_id = chunk_block_header.epoch_id();
    if is_fallback_only_chunk(epoch_manager, &chunk_block_header, chunk_id.shard_id).unwrap() {
        epoch_manager
            .get_epoch_info(epoch_id)
            .unwrap()
            .validators_iter()
            .map(|validator| endorsement_core_statement(chunk_id, validator.take_account_id()))
            .collect()
    } else {
        epoch_manager
            .get_chunk_validator_assignments(
                epoch_id,
                chunk_id.shard_id,
                chunk_block_header.height(),
            )
            .unwrap()
            .ordered_chunk_validators()
            .into_iter()
            .map(|endorser| endorsement_core_statement(chunk_id, endorser))
            .collect()
    }
}

/// Produces a block whose core statements certify every chunk still uncertified as of
/// `prev_block`: enough endorsements and the execution result for each of them.
fn produce_block_certifying_uncertified_chunks(
    chain: &mut Chain,
    prev_block: &Block,
) -> Arc<Block> {
    let mut core_statements = Vec::new();
    for chunk_info in chain.spice_core_reader.get_uncertified_chunks(prev_block.hash()).unwrap() {
        let chunk_id = chunk_info.chunk_id;
        core_statements.extend(certifying_endorsements(chain, &chunk_id));
        core_statements.push(SpiceCoreStatement::ChunkExecutionResult {
            chunk_id,
            execution_result: test_execution_result(),
        });
    }
    let block =
        build_block_with_core_statements(chain.epoch_manager.as_ref(), prev_block, core_statements);
    process_block(chain, &block);
    block
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fork_data_below_the_final_head_is_dropped() {
    let (genesis, mut chain) = setup(2, 0);
    let (from_shard_id, to_shard_id) =
        genesis.config.shard_layout.shard_ids().collect_tuple().unwrap();
    // Tracks only its shard, so it waits on the other shard's witness and receipt proofs.
    let recipient = chunk_producer_for_shard(&chain, to_shard_id);
    let block = latest_block(&chain);
    let next_block = produce_block(&mut chain, &block);
    let fork_block = produce_block(&mut chain, &block);
    // A block on the fork certifies the fork's chunks, so the fork's proof is pullable. That
    // certification also drops the fork's witness, so the witness is checked on a second fork that
    // nothing certifies.
    produce_block_certifying_uncertified_chunks(&mut chain, &fork_block);
    let uncertified_fork_block = produce_block(&mut chain, &block);
    save_final_execution_head(&chain, &block);
    let proof_id = |block: &Block| DataId::receipt_proof(*block.hash(), from_shard_id, to_shard_id);
    // The blocks whose witnesses and whose receipt proofs were requested, in that order.
    let requested_blocks = |outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>| {
        let mut witness_blocks = HashSet::new();
        let mut proof_blocks = HashSet::new();
        for (data_id, _requester) in drain_outgoing_data_requests(outgoing_rc) {
            match data_id {
                SpiceCodedDataIdentifier::Witness { block_hash, .. } => {
                    witness_blocks.insert(block_hash)
                }
                SpiceCodedDataIdentifier::ReceiptProof { block_hash, .. } => {
                    proof_blocks.insert(block_hash)
                }
            };
        }
        (witness_blocks, proof_blocks)
    };

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let clock = FakeClock::default();
    let mut actor =
        ActorBuilder::new(Some(recipient)).clock(clock.clock()).build(outgoing_sc, &chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    assert!(tracks_witness_of(&actor, &chain, &uncertified_fork_block));
    assert!(actor.is_tracking(&proof_id(&fork_block)));
    assert!(tracks_witness_of(&actor, &chain, &next_block));
    assert!(actor.is_tracking(&proof_id(&next_block)));
    drain_outgoing_data_requests(&mut outgoing_rc);

    let head = produce_blocks_until_final(&mut chain, &next_block);

    actor.handle(ProcessedBlock { block_hash: *head.hash() });
    // The dead fork's witness and certified proof are dropped at the final head, and are not
    // asked for. The canonical block's witness and proof stay.
    assert!(!tracks_witness_of(&actor, &chain, &uncertified_fork_block));
    assert!(tracks_witness_of(&actor, &chain, &next_block));
    assert!(actor.is_tracking(&proof_id(&next_block)));
    assert!(!actor.is_tracking(&proof_id(&fork_block)));
    let (witness_blocks, proof_blocks) = requested_blocks(&mut outgoing_rc);
    assert!(!witness_blocks.contains(uncertified_fork_block.hash()));
    assert!(!proof_blocks.contains(fork_block.hash()));

    // The canonical block's proof is pushed to this node, so it expires once the final execution
    // head passes its height, whatever the chunk executor releases.
    actor.handle(SpiceReceiptProofNeeds {
        to_shard: to_shard_id,
        change: NeedChange::NoLongerNeededBelow(head.header().height()),
    });
    assert!(actor.is_tracking(&proof_id(&next_block)));
    save_final_execution_head(&chain, &head);
    actor.handle(ProcessedBlock { block_hash: *head.hash() });
    assert!(!actor.is_tracking(&proof_id(&next_block)));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_endorsement_is_broadcast_on_every_block_until_it_is_on_chain() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_until_fallback_opens(&mut chain, shard_id);

    let chunk_block = chain.chain_store.get_block(&chunk_id.block_hash).unwrap();
    let validator = fallback_endorsers(
        chain.epoch_manager.as_ref(),
        chunk_block.header().epoch_id(),
        chunk_id.shard_id,
        chunk_block.header().height(),
    )
    .unwrap()
    .into_iter()
    .next()
    .expect("no non-designated validator; increase the validator count");
    record_endorsement(&chain, chunk_id.clone(), &validator);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &validator);

    let mut block = latest_block(&chain);
    for _ in 0..3 {
        actor.handle(ProcessedBlock { block_hash: *block.hash() });
        assert!(broadcast_endorsement_chunk_ids(&mut outgoing_rc).contains(&chunk_id));
        block = produce_block(&mut chain, &block);
    }

    let carrying_block =
        produce_block_carrying_endorsement(&mut chain, &block, &chunk_id, &validator);
    actor.handle(ProcessedBlock { block_hash: *carrying_block.hash() });
    assert!(!broadcast_endorsement_chunk_ids(&mut outgoing_rc).contains(&chunk_id));
}

fn save_test_witness_for_chunk(chain: &Chain, chunk_id: &SpiceChunkId) -> SpiceChunkStateWitness {
    let block = chain.chain_store.get_block(&chunk_id.block_hash).unwrap();
    let chunks = block.chunks();
    let chunk_header =
        chunks.iter_raw().find(|chunk| chunk.shard_id() == chunk_id.shard_id).unwrap();
    let witness = new_test_witness_for_chunk(&block, chunk_header);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        chunk_id.shard_id,
        &witness,
        &HashSet::new(),
    );
    witness
}

/// The chain's first chunk that the schedule marks fallback-only.
fn grow_chain_to_fallback_only_chunk(chain: &mut Chain) -> SpiceChunkId {
    for _ in 0..100 {
        let block = produce_block(chain, &latest_block(chain));
        let chunks = block.chunks();
        let fallback_only = chunks.iter_raw().find(|chunk| {
            is_fallback_only_chunk(chain.epoch_manager.as_ref(), block.header(), chunk.shard_id())
                .unwrap()
        });
        if let Some(chunk) = fallback_only {
            return SpiceChunkId { block_hash: *block.hash(), shard_id: chunk.shard_id() };
        }
    }
    panic!("no fallback-only chunk within 100 blocks");
}

/// What the push targets: the fallback endorsers of `chunk_id`, less its producers, who already
/// hold the witness.
fn fallback_witness_recipients(chain: &Chain, chunk_id: &SpiceChunkId) -> HashSet<AccountId> {
    let block = chain.chain_store.get_block(&chunk_id.block_hash).unwrap();
    let epoch_id = block.header().epoch_id();
    let producers: HashSet<AccountId> = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(epoch_id, chunk_id.shard_id)
        .unwrap()
        .into_iter()
        .collect();
    fallback_endorsers(
        chain.epoch_manager.as_ref(),
        epoch_id,
        chunk_id.shard_id,
        block.header().height(),
    )
    .unwrap()
    .into_iter()
    .filter(|account_id| !producers.contains(account_id))
    .collect()
}

fn requested_witness_chunk_ids(
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
) -> HashSet<SpiceChunkId> {
    drain_outgoing_data_requests(outgoing_rc)
        .into_iter()
        .filter_map(|(data_id, _requester)| match data_id {
            SpiceCodedDataIdentifier::Witness { block_hash, shard_id } => {
                Some(SpiceChunkId { block_hash, shard_id })
            }
            SpiceCodedDataIdentifier::ReceiptProof { .. } => None,
        })
        .collect()
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_is_pushed_when_fallback_opens() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_until_fallback_opens(&mut chain, shard_id);
    let witness = save_test_witness_for_chunk(&chain, &chunk_id);

    let head_block = latest_block(&chain);
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(head_block.header().epoch_id(), shard_id)
        .unwrap()
        .swap_remove(0);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(ProcessedBlock { block_hash: *head_block.hash() });

    let mut pushes = drain_outgoing_partial_data(&mut outgoing_rc);
    assert_eq!(pushes.len(), 1);
    let (partial_data, recipients) = pushes.swap_remove(0);
    assert_eq!(partial_data.block_hash(), &witness.chunk_id().block_hash);
    assert_eq!(recipients, fallback_witness_recipients(&chain, &chunk_id));
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_is_pushed_only_once() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_until_fallback_opens(&mut chain, shard_id);
    save_test_witness_for_chunk(&chain, &chunk_id);

    let head_block = latest_block(&chain);
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(head_block.header().epoch_id(), shard_id)
        .unwrap()
        .swap_remove(0);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(ProcessedBlock { block_hash: *head_block.hash() });
    assert_eq!(drain_outgoing_partial_data(&mut outgoing_rc).len(), 1);

    let next_block = produce_block(&mut chain, &head_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });
    assert!(drain_outgoing_partial_data(&mut outgoing_rc).is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_witness_over_the_cap_is_not_retried_for_the_fallback_on_later_blocks() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_until_fallback_opens(&mut chain, shard_id);
    let oversized_value: TrieValue = vec![0; MAX_UNCOMPRESSED_STATE_WITNESS_SIZE as usize].into();
    let oversized_witness = SpiceChunkStateWitness::new(
        chunk_id.clone(),
        PartialState::TrieValues(vec![oversized_value]),
        HashMap::new(),
        CryptoHash::default(),
        vec![],
        BTreeSet::new(),
        None,
    );
    save_witness_and_contract_accesses(
        &chain.chain_store,
        &chunk_id.block_hash,
        shard_id,
        &oversized_witness,
        &HashSet::new(),
    );

    let head_block = latest_block(&chain);
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(head_block.header().epoch_id(), shard_id)
        .unwrap()
        .swap_remove(0);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(ProcessedBlock { block_hash: *head_block.hash() });
    assert!(drain_outgoing_partial_data(&mut outgoing_rc).is_empty());

    // A witness that fits would be pushed if the chunk were retried.
    save_test_witness_for_chunk(&chain, &chunk_id);
    let next_block = produce_block(&mut chain, &head_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });
    assert!(drain_outgoing_partial_data(&mut outgoing_rc).is_empty());
}

/// Witness GC can delete the contract accesses after the witness was read for the push. The chunk
/// is then skipped instead of panicking.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_witness_is_not_pushed_with_contract_accesses_garbage_collected() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_until_fallback_opens(&mut chain, shard_id);
    save_test_witness_for_chunk(&chain, &chunk_id);
    let mut store_update = chain.chain_store().store().store_update();
    store_update.delete(
        DBCol::contract_accesses(),
        &get_contract_accesses_key(&chunk_id.block_hash, shard_id),
    );
    store_update.commit();

    let head_block = latest_block(&chain);
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(head_block.header().epoch_id(), shard_id)
        .unwrap()
        .swap_remove(0);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(ProcessedBlock { block_hash: *head_block.hash() });
    assert!(drain_outgoing_partial_data(&mut outgoing_rc).is_empty());
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_only_witness_is_pushed_on_the_block_after_the_witness_is_saved() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let chunk_id = grow_chain_to_fallback_only_chunk(&mut chain);

    let chunk_block = latest_block(&chain);
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(chunk_block.header().epoch_id(), chunk_id.shard_id)
        .unwrap()
        .swap_remove(0);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    // A fallback-only chunk is eligible on its own block, but its witness only exists once the
    // producer applies the chunk, which needs the previous block certified.
    actor.handle(ProcessedBlock { block_hash: *chunk_block.hash() });
    assert!(drain_outgoing_partial_data(&mut outgoing_rc).is_empty());

    let witness = save_test_witness_for_chunk(&chain, &chunk_id);
    let next_block = produce_block(&mut chain, &chunk_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });

    let mut pushes = drain_outgoing_partial_data(&mut outgoing_rc);
    assert_eq!(pushes.len(), 1, "the push was not retried once the witness was saved");
    let (partial_data, recipients) = pushes.swap_remove(0);
    assert_eq!(partial_data.block_hash(), &witness.chunk_id().block_hash);
    assert_eq!(recipients, fallback_witness_recipients(&chain, &chunk_id));
}

/// Producers push at the block whose child opens the fallback for the chunk; the receiver pulls
/// from the next block on.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_fallback_witness_is_requested_from_the_block_after_the_push() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_until_fallback_opens(&mut chain, shard_id);

    let head_block = latest_block(&chain);
    save_final_execution_head(&chain, &head_block);
    let validator =
        fallback_witness_recipients(&chain, &chunk_id).into_iter().sorted().next().unwrap();

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &validator);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    actor.handle(ProcessedBlock { block_hash: *head_block.hash() });
    assert!(!actor.is_tracking(&DataId::Coded(CodedId::Witness(chunk_id.clone()))));
    assert!(!requested_witness_chunk_ids(&mut outgoing_rc).contains(&chunk_id));

    let next_block = produce_block(&mut chain, &head_block);
    actor.handle(ProcessedBlock { block_hash: *next_block.hash() });
    assert!(requested_witness_chunk_ids(&mut outgoing_rc).contains(&chunk_id));
}

/// A producer's own part of `chunk_id`'s witness, the same content a fallback push carries.
fn pushed_witness_data(chain: &Chain, chunk_id: &SpiceChunkId) -> SpicePartialData {
    let block = chain.chain_store.get_block(&chunk_id.block_hash).unwrap();
    let chunks = block.chunks();
    let chunk_header =
        chunks.iter_raw().find(|chunk| chunk.shard_id() == chunk_id.shard_id).unwrap();
    let state_witness = new_test_witness_for_chunk(&block, chunk_header);
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), chunk_id.shard_id)
        .unwrap()
        .swap_remove(0);
    let (incoming, _) = get_incoming_data(
        &producer,
        chain,
        SpiceDistributorStateWitness { contract_accesses: HashSet::new(), state_witness },
    );
    incoming.data
}

/// Processes into `chain` every block of `source` up to and including `target`.
fn catch_up_to(chain: &mut Chain, source: &Chain, target: &Block) {
    let mut blocks = Vec::new();
    let mut block = source.chain_store.get_block(target.hash()).unwrap();
    while !chain.chain_store.block_exists(block.hash()) {
        blocks.push(block.clone());
        block = source.chain_store.get_block(block.header().prev_hash()).unwrap();
    }
    for block in blocks.into_iter().rev() {
        process_block(chain, &block);
    }
}

/// The non-designated validator the fallback push for `chunk_id` targets.
fn fallback_witness_recipient(chain: &Chain, chunk_id: &SpiceChunkId) -> AccountId {
    fallback_witness_recipients(chain, chunk_id)
        .into_iter()
        .sorted()
        .next()
        .expect("no non-designated validator; increase the validator count")
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_pushed_fallback_only_witness_waits_for_its_block_to_arrive() {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (genesis, mut chain) = setup(2, 100);
    // Cloned before the chunk block exists, so this receiver lags behind the push below.
    let mut receiver_chain = new_chain(&chain, &genesis);

    let chunk_id = grow_chain_to_fallback_only_chunk(&mut chain);
    let data = pushed_witness_data(&chain, &chunk_id);
    let validator = fallback_witness_recipient(&chain, &chunk_id);

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &receiver_chain, &validator);

    // A fallback-only chunk is eligible on its own block, so the push can reach a receiver that
    // does not have that block yet. The parts wait for it rather than being refused.
    actor.handle(SpiceIncomingPartialData { data, recv_permit: RecvMessagePermit::none() });
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));

    let chunk_block = chain.chain_store.get_block(&chunk_id.block_hash).unwrap();
    catch_up_to(&mut receiver_chain, &chain, &chunk_block);
    actor.handle(ProcessedBlock { block_hash: *chunk_block.hash() });

    let witnesses = drain_delivered_witnesses(&mut outgoing_rc);
    assert_eq!(witnesses.iter().map(|witness| witness.chunk_id()).collect_vec(), vec![&chunk_id]);
}

/// A validator outside the chunk's designated set starts the actor two blocks before the fallback
/// opens, receives a fallback push of the chunk's witness, and processes the next two blocks.
/// Returns the witnesses it delivered before the block opening the fallback, and at it. With
/// `certified_on_another_fork`, the chunk's execution result is stored first, as when a block on
/// another fork certified it.
fn deliver_fallback_push_before_opening(
    certified_on_another_fork: bool,
) -> (Vec<SpiceChunkId>, Vec<SpiceChunkId>) {
    // More validators than mandates per shard, so some are outside every chunk's designated set.
    let (_genesis, mut chain) = setup(2, 100);
    let shard_id = witness_shard_id(&latest_block(&chain));
    let chunk_id = grow_chain_toward_fallback_opening(&mut chain, shard_id, 1);
    let data = pushed_witness_data(&chain, &chunk_id);
    let validator = fallback_witness_recipient(&chain, &chunk_id);
    if certified_on_another_fork {
        save_execution_result(&chain, &chunk_id);
    }
    let delivered = |outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>| {
        drain_delivered_witnesses(outgoing_rc)
            .iter()
            .map(|witness| witness.chunk_id().clone())
            .collect_vec()
    };

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &validator);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    drain_all(&mut outgoing_rc);
    actor.handle(SpiceIncomingPartialData { data, recv_permit: RecvMessagePermit::none() });
    let head_block = latest_block(&chain);
    let pushing_block = produce_block(&mut chain, &head_block);
    actor.handle(ProcessedBlock { block_hash: *pushing_block.hash() });
    let before_opening = delivered(&mut outgoing_rc);
    let opening_block = produce_block(&mut chain, &pushing_block);
    actor.handle(ProcessedBlock { block_hash: *opening_block.hash() });

    (before_opening, delivered(&mut outgoing_rc))
}

/// A validator outside the designated set keeps a fallback push that arrives before it sees the
/// fallback open, and delivers it only at the opening, so a producer cannot make it validate a
/// witness earlier.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_pushed_fallback_witness_is_delivered_at_the_fallback_opening_and_not_before() {
    let (before_opening, at_opening) = deliver_fallback_push_before_opening(false);
    assert_eq!(before_opening, vec![]);
    assert_eq!(at_opening.len(), 1);
}

/// A chunk certified on another fork has a stored execution result. A validator outside the
/// designated set does not track its witness at the fallback opening on this fork.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_witness_certified_on_another_fork_is_not_delivered_at_the_fallback_opening() {
    let (before_opening, at_opening) = deliver_fallback_push_before_opening(true);
    assert_eq!(before_opening, vec![]);
    assert_eq!(at_opening, vec![]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_handling_batched_data_request_gates_entries_separately() {
    let (_genesis, mut chain) = setup(2, 0);
    let block = latest_block(&chain);

    let state_witness = new_test_witness(&block);
    save_witness_and_contract_accesses(
        &chain.chain_store,
        block.hash(),
        state_witness.chunk_id().shard_id,
        &state_witness,
        &HashSet::new(),
    );

    // A pre-spice header, taken from a pre-spice genesis, plus an epoch record for its hash
    // as the next block after the head. The gate reads both to rule out the last pre-spice
    // block, and the epoch manager records blocks by hash and height without reading the
    // header, so the record can be a stub. Only the header is saved.
    let pre_spice_header = {
        let pre_spice_genesis = TestGenesisBuilder::new()
            .protocol_version(pre_spice_protocol_version())
            .validators_spec(ValidatorsSpec::desired_roles(&["test-producer-0"], &[]))
            .build();
        let pre_spice_chain = get_chain_with_genesis(Clock::real(), pre_spice_genesis);
        pre_spice_chain.genesis_block().header().clone()
    };
    assert!(!pre_spice_header.is_spice());
    let pre_spice_block_hash = *pre_spice_header.hash();
    let pre_spice_block_info = BlockInfo::new(
        pre_spice_block_hash,
        block.header().height() + 1,
        block.header().height(),
        *block.hash(),
        *block.hash(),
        vec![],
        vec![],
        Balance::ZERO,
        PROTOCOL_VERSION,
        0,
        ChunkEndorsementsBitmap::new(0),
        None,
    );
    let epoch_manager_update =
        chain.epoch_manager.record_block_info(pre_spice_block_info, CryptoHash::default()).unwrap();
    let mut store_update = chain.mut_chain_store().store_update();
    store_update.save_block_header(pre_spice_header).unwrap();
    store_update.merge(epoch_manager_update.store_update.into());
    store_update.commit();

    let mut producers = witness_producer_accounts(&chain, &block, &state_witness);
    let total_parts = producers.len();
    let producer = producers.swap_remove(0);
    let (_incoming_data, requester) = witness_incoming_data(&chain, &block);

    let witness_id = SpiceCodedDataIdentifier::Witness {
        block_hash: *block.hash(),
        shard_id: state_witness.chunk_id().shard_id,
    };
    let pre_spice_id = SpiceCodedDataIdentifier::Witness {
        block_hash: pre_spice_block_hash,
        shard_id: state_witness.chunk_id().shard_id,
    };

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &producer);
    actor.handle(SpiceDataRequestMessage {
        request: signed_request(
            BTreeMap::from([
                (witness_id.clone(), (0..total_parts as u64).collect()),
                (pre_spice_id, (0..total_parts as u64).collect()),
            ]),
            &requester,
            &producer,
        ),
        recv_permit: RecvMessagePermit::none(),
    });

    let served: HashSet<_> = drain_outgoing_partial_data(&mut outgoing_rc)
        .into_iter()
        .map(|(partial_data, _recipients)| SpicePartialDataBuilder::from_default(partial_data).id)
        .collect();
    assert_eq!(served, HashSet::from([SpiceDataIdentifier::Coded(witness_id)]));
    assert_eq!(actor.spice_dropped_count(SpiceMessageKind::DataRequest), 1);
}

/// A designated chunk validator catching up a shard it tracks from next epoch fetches the shard's
/// witnesses for every block of the epoch: it never applies the shard in the epoch's first block,
/// and its executor applies the later ones only once the catchup is finished.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_requesting_witnesses_of_a_shard_being_caught_up() {
    init_test_logger();
    let genesis = TestGenesisBuilder::new()
        .shard_layout(ShardLayout::multi_shard(2, 0))
        .epoch_length(5)
        // Leaves the total supply unchanged at epoch boundaries, which test blocks don't account
        // for.
        .max_inflation_rate(Rational32::from_integer(0))
        .validators_spec(ValidatorsSpec::desired_roles(
            &["test-producer-0", "test-producer-1"],
            &["test-validator"],
        ))
        .build();
    let mut chain = get_chain_with_genesis(Clock::real(), genesis.clone());
    let shard_id = genesis.config.shard_layout.shard_ids().last().unwrap();
    let me = AccountId::from_str("test-validator").unwrap();
    // Tracked one epoch in three, so some epoch tracks it next but neither now nor before.
    let tracked_shards_config = TrackedShardsConfig::Schedule(vec![vec![], vec![], vec![shard_id]]);
    let shard_tracker = ShardTracker::new(
        tracked_shards_config.clone(),
        chain.epoch_manager.clone(),
        MutableConfigValue::new(None, "validator_signer"),
    );
    let genesis_block = chain.genesis_block();
    let mut block = produce_spice_block_certifying_parent(&mut chain, &genesis_block);
    while !shard_tracker.should_apply_chunk(
        ApplyChunksMode::OnlyCatchupShards,
        block.hash(),
        shard_id,
    ) {
        assert!(block.header().height() < 4 * genesis.config.epoch_length, "never catching up");
        block = produce_spice_block_certifying_parent(&mut chain, &block);
    }

    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = ActorBuilder::new(Some(me.clone()))
        .tracked_shards_config(tracked_shards_config)
        .build(outgoing_sc, &chain);
    let mut fake_runner = FakeDelayedActionRunner::default();
    actor.start_actor(&mut fake_runner);
    fake_runner.run_queued_actions(&mut actor);
    drain_outgoing_data_requests(&mut outgoing_rc);

    // The epoch's first block, where the shard is synced, and a block after it.
    let sync_block = produce_spice_block_certifying_parent(&mut chain, &block);
    assert!(chain.epoch_manager.is_next_block_epoch_start(block.hash()).unwrap());
    // Leaves the sync block's chunks uncertified, so their witnesses are still needed.
    let after_sync = produce_spice_block_certifying_nothing(&mut chain, &sync_block);
    assert_eq!(after_sync.header().epoch_id(), sync_block.header().epoch_id());
    for block in [&sync_block, &after_sync] {
        let assignments = chain
            .epoch_manager
            .get_chunk_validator_assignments(
                block.header().epoch_id(),
                shard_id,
                block.header().height(),
            )
            .unwrap();
        assert!(assignments.contains(&me));
        actor.handle(ProcessedBlock { block_hash: *block.hash() });
        fake_runner.run_queued_actions(&mut actor);
        let chunk_id = SpiceChunkId { block_hash: *block.hash(), shard_id };
        assert!(actor.is_tracking(&DataId::Coded(CodedId::Witness(chunk_id))));
    }
    // A witness is pulled once the next block is processed.
    let sync_witness =
        SpiceCodedDataIdentifier::Witness { block_hash: *sync_block.hash(), shard_id };
    let requests = drain_outgoing_data_requests(&mut outgoing_rc);
    assert!(requests.contains(&(sync_witness, me)), "{requests:?}");
}

/// A request for `wants` from `requester` to `producer`, signed with the requester's test key.
fn signed_request(
    wants: BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>,
    requester: &AccountId,
    producer: &AccountId,
) -> SpiceDataRequest {
    let signer = create_test_signer(requester.as_str());
    SpiceDataRequest::new(wants, BTreeSet::new(), producer, &signer)
}

/// The producers the pull requests in `outgoing_rc` go to, draining it.
fn drain_pulled_producers(outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>) -> Vec<AccountId> {
    let mut producers = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        if let OutgoingMessage::NetworkRequests {
            request: NetworkRequests::SpiceDataRequest { producer, .. },
        } = message
        {
            producers.push(producer);
        }
    }
    producers
}

/// The actor of a validator that produces nothing, with a chunk and one of its producers.
struct ContractAccessesSetup {
    actor: SpiceDataDistributorActor,
    outgoing_rc: UnboundedReceiver<OutgoingMessage>,
    /// The chunk of shard 0 in the latest block.
    chunk: SpiceChunkId,
    /// One of `chunk`'s producers.
    producer: AccountId,
}

fn contract_accesses_setup() -> ContractAccessesSetup {
    let (_genesis, chain) = setup(2, 1);
    let block = latest_block(&chain);
    let recipient: AccountId = "test-validator-0".parse().unwrap();
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);
    let chunk = SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(0) };
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), chunk.shard_id)
        .unwrap()
        .swap_remove(0);
    ContractAccessesSetup { actor, outgoing_rc, chunk, producer }
}

/// The pulls `actor` sends when the chunk validator needs `code_hash` for `chunk`.
fn pulled_producers_on_need(
    actor: &mut SpiceDataDistributorActor,
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
    chunk: &SpiceChunkId,
    code_hash: CodeHash,
) -> Vec<AccountId> {
    let change = CodeNeedChange::Missing { hashes: HashSet::from([code_hash]) };
    actor.handle(SpiceContractCodeNeeds::Changed { chunk: chunk.clone(), change });
    drain_pulled_producers(outgoing_rc)
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_with_a_bad_signature_reach_neither_the_data_manager_nor_the_validator() {
    let ContractAccessesSetup { mut actor, mut outgoing_rc, chunk, producer } =
        contract_accesses_setup();
    let code_hash = CodeHash(hash(b"code"));
    let forged_signer = InMemoryValidatorSigner::from_seed(producer, KeyType::ED25519, "forged");
    let forged = SpiceChunkContractAccesses::new(
        chunk.clone(),
        HashSet::from([code_hash.clone()]),
        &forged_signer,
    );

    actor.handle(SpiceChunkContractAccessesMessage(forged, RecvMessagePermit::none()));

    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert!(pulled_producers_on_need(&mut actor, &mut outgoing_rc, &chunk, code_hash).is_empty());
    assert_eq!(
        actor.rejected_count(SpiceMessageKind::ContractAccesses, Rejected::InvalidSignature),
        1
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_from_an_account_without_a_key_are_rejected_as_unknown_sender() {
    let ContractAccessesSetup { mut actor, mut outgoing_rc, chunk, .. } = contract_accesses_setup();
    let accesses = SpiceChunkContractAccesses::new(
        chunk,
        HashSet::from([CodeHash(hash(b"code"))]),
        &create_test_signer("not-a-chunk-producer"),
    );

    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));

    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(
        actor.rejected_count(SpiceMessageKind::ContractAccesses, Rejected::UnknownSender),
        1
    );
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_one_verified_contract_accesses_message_reaches_the_data_manager_and_the_validator() {
    let ContractAccessesSetup { mut actor, mut outgoing_rc, chunk, producer } =
        contract_accesses_setup();
    let code_hash = CodeHash(hash(b"code"));
    let accesses = SpiceChunkContractAccesses::new(
        chunk.clone(),
        HashSet::from([code_hash.clone()]),
        &create_test_signer(producer.as_str()),
    );

    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));

    let Ok(OutgoingMessage::ContractAccessesReceived(SpiceContractAccessesReceived(received))) =
        outgoing_rc.try_recv()
    else {
        panic!("the validator should receive the accesses");
    };
    assert_eq!(received.sender(), &producer);
    assert_eq!(received.payload().chunk, chunk);
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));
    let pulled = pulled_producers_on_need(&mut actor, &mut outgoing_rc, &chunk, code_hash);
    assert_eq!(pulled, vec![producer]);
}

/// The holders' contract accesses for `chunk`, listing `code_hash`, and the pulls they cause.
fn pulled_producers_on_accesses(
    actor: &mut SpiceDataDistributorActor,
    outgoing_rc: &mut UnboundedReceiver<OutgoingMessage>,
    chunk: &SpiceChunkId,
    code_hash: &CodeHash,
    holder: &AccountId,
) -> Vec<AccountId> {
    let accesses = SpiceChunkContractAccesses::new(
        chunk.clone(),
        HashSet::from([code_hash.clone()]),
        &create_test_signer(holder.as_str()),
    );
    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    drain_pulled_producers(outgoing_rc)
}

/// A delivery confirmation reaches the data manager, and the pulls it returns go out.
#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_delivery_confirmation_reaches_the_data_manager_and_its_pulls_go_out() {
    let ContractAccessesSetup { mut actor, mut outgoing_rc, chunk, producer } =
        contract_accesses_setup();
    let delivered = CodeHash(hash(b"delivered"));
    let still_missing = CodeHash(hash(b"still missing"));
    pulled_producers_on_accesses(&mut actor, &mut outgoing_rc, &chunk, &delivered, &producer);
    let pulled = pulled_producers_on_need(&mut actor, &mut outgoing_rc, &chunk, delivered.clone());
    assert_eq!(pulled, vec![producer.clone()]);

    let needs = vec![(chunk.clone(), HashSet::from([still_missing.clone()]))];
    actor.handle(SpiceContractCodeNeeds::Stored { code_hash: delivered.clone(), needs });

    let code_id = |code_hash| DataId::ContractCode { chunk: chunk.clone(), code_hash };
    assert!(!actor.is_tracking(&code_id(delivered)));
    assert!(actor.is_tracking(&code_id(still_missing)));
    assert_eq!(drain_pulled_producers(&mut outgoing_rc), vec![producer]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_a_sender_of_bad_code_bytes_is_not_asked_again_after_the_code_item_is_recreated() {
    let (_genesis, chain) = setup(4, 1);
    let block = latest_block(&chain);
    let recipient: AccountId = "test-validator-0".parse().unwrap();
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    drain_all(&mut outgoing_rc);
    let chunk = SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(0) };
    let producers = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), chunk.shard_id)
        .unwrap();
    let [liar, honest, ..] = producers.as_slice() else {
        panic!("the chunk has two producers: {producers:?}");
    };
    let (liar, honest) = (liar.clone(), honest.clone());
    let code_hash = CodeHash(hash(b"code"));
    pulled_producers_on_accesses(&mut actor, &mut outgoing_rc, &chunk, &code_hash, &liar);
    let pulled = pulled_producers_on_need(&mut actor, &mut outgoing_rc, &chunk, code_hash.clone());
    assert_eq!(pulled, vec![liar.clone()]);
    let id = SpiceCodeId {
        block_hash: chunk.block_hash,
        shard_id: chunk.shard_id,
        code_hash: code_hash.clone(),
    };
    let content = SpiceDataContent::ContractCode { id, bytes: b"other bytes".as_slice().into() };
    let bad = SpicePartialData::new(content, &create_test_signer(liar.as_str()));
    assert_matches!(
        actor.receive_data(bad),
        Err(ReceiveError::SenderFault(SenderFault::CodeHashMismatch))
    );
    let change = CodeNeedChange::NoLongerNeeded;
    actor.handle(SpiceContractCodeNeeds::Changed { chunk: chunk.clone(), change });
    let code_id = DataId::ContractCode { chunk: chunk.clone(), code_hash: code_hash.clone() };
    assert!(!actor.is_tracking(&code_id));

    let pulled = pulled_producers_on_need(&mut actor, &mut outgoing_rc, &chunk, code_hash.clone());
    assert!(pulled.is_empty(), "the recreated item has no holder yet: {pulled:?}");
    let pulled_on_liar =
        pulled_producers_on_accesses(&mut actor, &mut outgoing_rc, &chunk, &code_hash, &liar);
    let pulled_on_honest =
        pulled_producers_on_accesses(&mut actor, &mut outgoing_rc, &chunk, &code_hash, &honest);

    assert!(pulled_on_liar.is_empty(), "{pulled_on_liar:?}");
    assert_eq!(pulled_on_honest, vec![honest]);
}

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_contract_accesses_for_a_block_not_known_yet_reach_the_validator_once_it_is_processed() {
    let (_genesis, mut chain) = setup(2, 1);
    let prev_block = latest_block(&chain);
    let recipient: AccountId = "test-validator-0".parse().unwrap();
    let (outgoing_sc, mut outgoing_rc) = unbounded_channel();
    let mut actor = new_actor_for_account(outgoing_sc, &chain, &recipient);
    actor.handle(ProcessedBlock { block_hash: *prev_block.hash() });
    drain_all(&mut outgoing_rc);
    let block = build_block(chain.epoch_manager.as_ref(), &prev_block);
    let chunk = SpiceChunkId { block_hash: *block.hash(), shard_id: ShardId::new(0) };
    let producer = chain
        .epoch_manager
        .get_epoch_chunk_producers_for_shard(block.header().epoch_id(), chunk.shard_id)
        .unwrap()
        .swap_remove(0);
    let accesses = SpiceChunkContractAccesses::new(
        chunk.clone(),
        HashSet::from([CodeHash(hash(b"code"))]),
        &create_test_signer(producer.as_str()),
    );

    actor.handle(SpiceChunkContractAccessesMessage(accesses, RecvMessagePermit::none()));
    assert_matches!(outgoing_rc.try_recv(), Err(TryRecvError::Empty));

    process_block(&mut chain, &block);
    actor.handle(ProcessedBlock { block_hash: *block.hash() });
    let mut received = Vec::new();
    while let Ok(message) = outgoing_rc.try_recv() {
        if let OutgoingMessage::ContractAccessesReceived(SpiceContractAccessesReceived(accesses)) =
            message
        {
            received.push((accesses.sender().clone(), accesses.payload().chunk.clone()));
        }
    }
    assert_eq!(received, vec![(producer, chunk)]);
}
