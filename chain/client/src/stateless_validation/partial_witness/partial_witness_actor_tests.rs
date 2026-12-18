use super::partial_witness_actor::{
    MessageVersion, PartialWitnessActor, version_mismatch, witness_version_mismatch,
};
use crate::stateless_validation::chunk_validation_actor::ChunkValidationSenderForPartialWitness;
use assert_matches::assert_matches;
use itertools::Itertools;
use near_async::futures::AsyncComputationSpawner;
use near_async::messaging::{IntoAsyncSender, IntoSender, noop};
use near_async::time::Clock;
use near_chain::runtime::NightshadeRuntime;
use near_chain::test_utils::{setup, setup_with_tx_validity_period_at_version};
use near_chain::types::RuntimeAdapter;
use near_chain::{Chain, Error};
use near_chain_configs::Genesis;
use near_chain_configs::{MutableConfigValue, MutableValidatorSigner};
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::EpochManagerHandle;
use near_network::types::PeerManagerAdapter;
use near_o11y::metrics;
use near_parameters::RuntimeConfigStore;
use near_primitives::bandwidth_scheduler::BandwidthRequests;
use near_primitives::congestion_info::CongestionInfo;
use near_primitives::hash::CryptoHash;
use near_primitives::sharding::{ShardChunkHeader, ShardChunkHeaderV3};
use near_primitives::stateless_validation::ChunkProductionKey;
use near_primitives::stateless_validation::contract_distribution::{
    ChunkContractAccesses, CodeHash, MainTransitionKey, PartialEncodedContractDeploys,
    PartialEncodedContractDeploysPart,
};
use near_primitives::stateless_validation::partial_witness::{
    PartialEncodedStateWitnessV2, VersionedPartialEncodedStateWitness,
};
use near_primitives::test_utils::{create_test_signer, test_chunk_header};
use near_primitives::types::{Balance, BlockHeight, EpochId, Gas, ShardId};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_vm_runner::{ContractCode, MockContractRuntimeCache};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;

fn post_kickout_version() -> ProtocolVersion {
    ProtocolFeature::EarlyKickout.protocol_version()
}

fn pre_kickout_version() -> ProtocolVersion {
    ProtocolFeature::EarlyKickout.protocol_version().checked_sub(1).unwrap()
}

fn post_domain_sep_version() -> ProtocolVersion {
    ProtocolFeature::DomainSeparatedMessageSigning.protocol_version()
}

/// A chain whose genesis epoch sits one version below `EarlyKickout`, so the receiver
/// version gate expects V1. Only the genesis epoch is exercised, so no vote lifts the
/// chain past the pinned version.
fn setup_before_early_kickout()
-> (Chain, Arc<EpochManagerHandle>, Arc<dyn RuntimeAdapter>, Arc<ValidatorSigner>) {
    let (chain, epoch_manager, runtime, signer) =
        setup_with_tx_validity_period_at_version(Clock::real(), 100, 1000, pre_kickout_version());
    (chain, epoch_manager, runtime, signer)
}

fn make_witness(
    signer: &ValidatorSigner,
    prev_block_hash: CryptoHash,
    protocol_version: ProtocolVersion,
) -> VersionedPartialEncodedStateWitness {
    let chunk_header = test_chunk_header(prev_block_hash, signer);
    VersionedPartialEncodedStateWitness::new(
        EpochId(CryptoHash::default()),
        chunk_header,
        CryptoHash::hash_bytes(b"prev_prev_block"),
        0,
        b"payload".to_vec(),
        7,
        signer,
        protocol_version,
    )
}

/// V1 witnesses never carry `prev_block_hash` or the grandparent anchor.
#[test]
fn anchor_hashes_absent_for_v1_present_for_v2() {
    let signer = create_test_signer("test_account");
    let block = CryptoHash::hash_bytes(b"block");
    let v1 = make_witness(&signer, block, pre_kickout_version());
    assert!(v1.prev_block_hash().is_none(), "V1 witness must not carry prev_block_hash");
    assert!(v1.prev_prev_block_hash().is_none(), "V1 witness must not carry prev_prev_block_hash");
    let v2 = make_witness(&signer, block, post_kickout_version());
    assert_eq!(v2.prev_block_hash(), Some(&block));
    assert_eq!(v2.prev_prev_block_hash(), Some(&CryptoHash::hash_bytes(b"prev_prev_block")));
}

// The version gate is a pure function: test the drop boundary without standing up an actor.

fn v1_witness(signer: &ValidatorSigner) -> VersionedPartialEncodedStateWitness {
    make_witness(signer, CryptoHash::hash_bytes(b"v1_block"), pre_kickout_version())
}

fn v2_witness(signer: &ValidatorSigner) -> VersionedPartialEncodedStateWitness {
    make_witness(signer, CryptoHash::hash_bytes(b"v2_block"), post_kickout_version())
}

#[test]
fn witness_version_mismatch_pre_kickout_drops_v2_proceeds_v1() {
    let signer = create_test_signer("test_account");
    assert!(!witness_version_mismatch(Some(pre_kickout_version()), &v1_witness(&signer)));
    assert!(witness_version_mismatch(Some(pre_kickout_version()), &v2_witness(&signer)));
}

#[test]
fn witness_version_mismatch_post_kickout_drops_v1_proceeds_v2() {
    let signer = create_test_signer("test_account");
    assert!(witness_version_mismatch(Some(post_kickout_version()), &v1_witness(&signer)));
    assert!(!witness_version_mismatch(Some(post_kickout_version()), &v2_witness(&signer)));
}

/// Unknown epoch (header-sync lag) must not drop either variant: V2 traffic never retransmits.
#[test]
fn witness_version_mismatch_unknown_epoch_proceeds_both_variants() {
    let signer = create_test_signer("test_account");
    assert!(!witness_version_mismatch(None, &v1_witness(&signer)));
    assert!(!witness_version_mismatch(None, &v2_witness(&signer)));
}

/// The shared version gate, used by witnesses and contract-distribution messages: drop
/// a V2 message before activation, drop a V1 message at or after it, and drop neither
/// when we do not know the epoch's version.
#[test]
fn version_mismatch_boundary() {
    // V1 message
    assert!(!version_mismatch(Some(pre_kickout_version()), MessageVersion::V1));
    assert!(version_mismatch(Some(post_kickout_version()), MessageVersion::V1));
    // V2 message
    assert!(version_mismatch(Some(pre_kickout_version()), MessageVersion::V2));
    assert!(!version_mismatch(Some(post_kickout_version()), MessageVersion::V2));
    // Unknown epoch: never drop.
    assert!(!version_mismatch(None, MessageVersion::V1));
    assert!(!version_mismatch(None, MessageVersion::V2));
}

/// V3 is dropped before `DomainSeparatedMessageSigning` activation; V2 is dropped at or
/// after it. V1 stays dropped at or after `EarlyKickout`, independent of the new boundary.
#[test]
fn version_mismatch_domain_separation_boundary() {
    let pre_domain_sep =
        ProtocolFeature::DomainSeparatedMessageSigning.protocol_version().checked_sub(1).unwrap();
    let post_domain_sep = post_domain_sep_version();

    // Before activation: V3 is wrong, V2 is right.
    assert!(version_mismatch(Some(pre_domain_sep), MessageVersion::V3));
    assert!(!version_mismatch(Some(pre_domain_sep), MessageVersion::V2));

    // At or after activation: V2 is now stale, V3 takes over, V1 stays wrong.
    assert!(!version_mismatch(Some(post_domain_sep), MessageVersion::V3));
    assert!(version_mismatch(Some(post_domain_sep), MessageVersion::V2));
    assert!(version_mismatch(Some(post_domain_sep), MessageVersion::V1));

    // Unknown epoch: V3 is also not dropped.
    assert!(!version_mismatch(None, MessageVersion::V3));
}

fn build_v2_witness(
    signer: &ValidatorSigner,
    epoch_id: EpochId,
    prev_block_hash: CryptoHash,
    prev_prev_block_hash: CryptoHash,
    height_created: BlockHeight,
    shard_id: ShardId,
) -> VersionedPartialEncodedStateWitness {
    let chunk_header = ShardChunkHeader::V3(ShardChunkHeaderV3::new(
        prev_block_hash,
        CryptoHash::default(),
        CryptoHash::default(),
        CryptoHash::default(),
        0,
        height_created,
        shard_id,
        Gas::ZERO,
        Gas::ZERO,
        Balance::ZERO,
        CryptoHash::default(),
        CryptoHash::default(),
        vec![],
        CongestionInfo::default(),
        BandwidthRequests::empty(),
        None,
        signer,
    ));
    VersionedPartialEncodedStateWitness::V2(PartialEncodedStateWitnessV2::new(
        epoch_id,
        chunk_header,
        prev_prev_block_hash,
        0,
        b"payload".to_vec(),
        7,
        signer,
    ))
}

fn mutable_signer(signer: Arc<ValidatorSigner>) -> MutableValidatorSigner {
    MutableConfigValue::new(Some(signer), "validator_signer")
}

/// Counts spawns, doesn't run the closure.
struct CountingSpawner {
    count: Arc<AtomicUsize>,
}

impl AsyncComputationSpawner for CountingSpawner {
    fn spawn_boxed(&self, _name: &str, _f: Box<dyn FnOnce() + Send>) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}

/// `PartialWitnessActor` with noop senders + `spawner` in all 3 spawn slots.
fn build_test_actor(
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    runtime: Arc<dyn RuntimeAdapter>,
    signer: Arc<ValidatorSigner>,
    spawner: Arc<dyn AsyncComputationSpawner>,
) -> PartialWitnessActor {
    let network_adapter = PeerManagerAdapter {
        async_request_sender: noop().into_async_sender(),
        request_sender: noop().into_sender(),
        request_with_permit_sender: noop().into_sender(),
        set_chain_info_sender: noop().into_sender(),
    };
    let chunk_validation_sender =
        ChunkValidationSenderForPartialWitness { chunk_state_witness: noop().into_sender() };
    PartialWitnessActor::new(
        Clock::real(),
        network_adapter,
        chunk_validation_sender,
        mutable_signer(signer),
        epoch_manager,
        runtime,
        spawner.clone(),
        spawner.clone(),
        spawner,
    )
}

/// A forwarded witness with the wrong version for its epoch is dropped before we spawn
/// any work. The genesis epoch has EarlyKickout enabled, so the wrong version is V1.
#[test]
fn forward_drops_kicked_witness_before_spawn() {
    let (chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let genesis_hash = *chain.genesis().hash();
    let witness = make_witness(signer.as_ref(), genesis_hash, pre_kickout_version());

    let spawn_count = Arc::new(AtomicUsize::new(0));
    let spawner = Arc::new(CountingSpawner { count: spawn_count.clone() });
    let actor = build_test_actor(epoch_manager, runtime, signer, spawner);
    actor.handle_partial_encoded_state_witness_forward(witness).unwrap();

    assert_eq!(
        spawn_count.load(Ordering::SeqCst),
        0,
        "kicked forward must be dropped by the gate before spawning validate+store",
    );
}

/// Runs the spawned closure inline so the test sees its side effects.
struct InlineSpawner;

impl AsyncComputationSpawner for InlineSpawner {
    fn spawn_boxed(&self, _name: &str, f: Box<dyn FnOnce() + Send>) {
        f();
    }
}

/// P2-7 regression: a forwarded V2 part for an unsynced epoch (`EpochOutOfBounds`) is dropped quietly.
#[test]
fn forward_drops_v2_on_unknown_epoch_unsynced_prev() {
    let (_chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let bogus_epoch = EpochId(CryptoHash::hash_bytes(b"bogus_epoch"));
    let unknown_prev = CryptoHash::hash_bytes(b"unknown_prev_block");
    let unknown_prev_prev = CryptoHash::hash_bytes(b"unknown_prev_prev_block");
    let witness = build_v2_witness(
        signer.as_ref(),
        bogus_epoch,
        unknown_prev,
        unknown_prev_prev,
        1,
        ShardId::new(0),
    );

    let actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_partial_encoded_state_witness_forward(witness).unwrap();
}

/// A V2 part whose anchor is not processed yet (this node is two or more blocks behind)
/// is dropped quietly, with no work spawned.
#[test]
fn init_emit_drops_v2_on_unprocessed_anchor_without_spawn() {
    let (chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let unknown_prev = CryptoHash::hash_bytes(b"unknown_prev_block");
    let unknown_anchor = CryptoHash::hash_bytes(b"unknown_anchor_block");
    let witness = build_v2_witness(
        signer.as_ref(),
        epoch_id,
        unknown_prev,
        unknown_anchor,
        2,
        ShardId::new(0),
    );

    let spawn_count = Arc::new(AtomicUsize::new(0));
    let spawner = Arc::new(CountingSpawner { count: spawn_count.clone() });
    let actor = build_test_actor(epoch_manager, runtime, signer, spawner);
    actor.handle_partial_encoded_state_witness(witness).unwrap();

    assert_eq!(
        spawn_count.load(Ordering::SeqCst),
        0,
        "unresolvable anchor must drop before spawning validate+store",
    );
}

fn build_accesses(
    signer: &ValidatorSigner,
    epoch_id: EpochId,
    prev_block_hash: CryptoHash,
    prev_prev_block_hash: CryptoHash,
    height_created: BlockHeight,
    shard_id: ShardId,
    protocol_version: ProtocolVersion,
) -> ChunkContractAccesses {
    ChunkContractAccesses::new(
        ChunkProductionKey { shard_id, epoch_id, height_created },
        HashSet::new(),
        MainTransitionKey { block_hash: prev_block_hash, shard_id },
        prev_block_hash,
        prev_prev_block_hash,
        signer,
        protocol_version,
    )
}

/// The version gate drops a V2 accesses message that arrives before EarlyKickout is
/// active, before it reaches validation. We sign it with a non-producer key so that
/// without the gate the bad signature would come back as `Err`; with the gate it is a
/// quiet `Ok` drop instead.
#[test]
fn accesses_receiver_gate_drops_v2_pre_kickout() {
    let (chain, epoch_manager, runtime, signer) = setup_before_early_kickout();
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let wrong = create_test_signer("not_the_producer");
    let accesses = build_accesses(
        &wrong,
        epoch_id,
        genesis_hash,
        CryptoHash::default(),
        chain.genesis().height() + 1,
        ShardId::new(0),
        post_kickout_version(),
    );
    assert!(matches!(accesses, ChunkContractAccesses::V2(_)));

    let actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_chunk_contract_accesses(accesses).unwrap();
}

/// The version gate drops a V1 accesses message that arrives at or after EarlyKickout is
/// active, before it reaches validation. This is the mirror of the V2-before-activation
/// case above.
#[test]
fn accesses_receiver_gate_drops_v1_post_kickout() {
    let (chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let wrong = create_test_signer("not_the_producer");
    let accesses = build_accesses(
        &wrong,
        epoch_id,
        genesis_hash,
        CryptoHash::default(),
        chain.genesis().height() + 1,
        ShardId::new(0),
        pre_kickout_version(),
    );
    assert!(matches!(accesses, ChunkContractAccesses::V1(_)));

    let actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_chunk_contract_accesses(accesses).unwrap();
}

/// A V2 accesses message whose anchor is not processed yet (this node is two or more
/// blocks behind) is dropped quietly. The `DBNotFoundErr` from the anchored lookup
/// becomes a quiet `Ok`, not an error out of the handler.
#[test]
fn accesses_v2_unprocessed_anchor_soft_drops() {
    let (chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let unknown_parent = CryptoHash::hash_bytes(b"unknown_parent_block");
    let unknown_anchor = CryptoHash::hash_bytes(b"unknown_anchor_block");
    let accesses = build_accesses(
        signer.as_ref(),
        epoch_id,
        unknown_parent,
        unknown_anchor,
        chain.genesis().height() + 2,
        ShardId::new(0),
        post_kickout_version(),
    );

    let actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_chunk_contract_accesses(accesses).unwrap();
}

/// Accesses for a chunk at genesis + 2 whose parent is not processed, so only the
/// genesis anchor is known. One accessed contract is precompiled under the genesis epoch's
/// config, the other is not compiled at all.
struct UnprocessedParentAccesses {
    actor: PartialWitnessActor,
    _home_dir: TempDir,
    signer: Arc<ValidatorSigner>,
    genesis_hash: CryptoHash,
    genesis_height: BlockHeight,
    epoch_id: EpochId,
    unknown_parent: CryptoHash,
    cached: CodeHash,
    uncached: CodeHash,
}

impl UnprocessedParentAccesses {
    fn new() -> Self {
        let (chain, epoch_manager, chain_runtime, signer) = setup(Clock::real());
        let genesis_hash = *chain.genesis().hash();
        let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
        // The runtime from `setup` keeps its contract cache in a directory it has already
        // deleted, so nothing it compiles stays cached.
        let home_dir = tempfile::tempdir().unwrap();
        let runtime = NightshadeRuntime::test_with_runtime_config_store(
            home_dir.path(),
            chain_runtime.store().clone(),
            Box::new(MockContractRuntimeCache::default()),
            &Genesis::test(vec![signer.validator_id().clone()], 1).config,
            epoch_manager.clone(),
            RuntimeConfigStore::new(),
        );
        // A compile error is cached too, so any bytes make the contract count as cached.
        let code = ContractCode::new(b"not wasm".to_vec(), None);
        let cached = CodeHash(*code.hash());
        runtime.precompile_contracts(&epoch_id, vec![code]).unwrap();
        Self {
            actor: build_test_actor(
                epoch_manager,
                runtime,
                signer.clone(),
                Arc::new(InlineSpawner),
            ),
            _home_dir: home_dir,
            signer,
            genesis_hash,
            genesis_height: chain.genesis().height(),
            epoch_id,
            unknown_parent: CryptoHash::hash_bytes(b"unknown_parent_block"),
            cached,
            uncached: CodeHash(CryptoHash::hash_bytes(b"uncached_contract")),
        }
    }

    fn accesses(&self, main_transition_block_hash: CryptoHash) -> ChunkContractAccesses {
        let shard_id = ShardId::new(0);
        ChunkContractAccesses::new(
            ChunkProductionKey {
                shard_id,
                epoch_id: self.epoch_id,
                height_created: self.genesis_height + 2,
            },
            HashSet::from([self.cached.clone(), self.uncached.clone()]),
            MainTransitionKey { block_hash: main_transition_block_hash, shard_id },
            self.unknown_parent,
            self.genesis_hash,
            self.signer.as_ref(),
            post_kickout_version(),
        )
    }
}

#[test]
fn get_missing_contract_hashes_with_unprocessed_parent_skips_contracts_cached_under_its_epoch() {
    let setup = UnprocessedParentAccesses::new();
    let accesses = setup.accesses(setup.unknown_parent);
    assert_eq!(
        setup.actor.get_missing_contract_hashes(&accesses).unwrap(),
        HashSet::from([setup.uncached]),
    );
}

#[test]
fn get_missing_contract_hashes_rejects_unknown_main_transition_block_other_than_parent() {
    let setup = UnprocessedParentAccesses::new();
    let accesses = setup.accesses(CryptoHash::hash_bytes(b"not_an_ancestor"));
    assert_matches!(setup.actor.get_missing_contract_hashes(&accesses), Err(Error::Other(_)));
}

fn build_deploys(
    signer: &ValidatorSigner,
    epoch_id: EpochId,
    prev_block_hash: CryptoHash,
    prev_prev_block_hash: CryptoHash,
    height_created: BlockHeight,
    shard_id: ShardId,
    protocol_version: ProtocolVersion,
) -> PartialEncodedContractDeploys {
    PartialEncodedContractDeploys::new(
        ChunkProductionKey { shard_id, epoch_id, height_created },
        PartialEncodedContractDeploysPart {
            part_ord: 0,
            data: vec![1u8].into_boxed_slice(),
            encoded_length: 1,
        },
        prev_block_hash,
        prev_prev_block_hash,
        signer,
        protocol_version,
    )
}

/// Receiver gate: a V2 deploys message before EarlyKickout activation is dropped
/// before validation. Signed by a non-producer so that, without the gate, the
/// invalid signature would surface as `Err` instead of the quiet `Ok` drop.
#[test]
fn deploys_receiver_gate_drops_v2_pre_kickout() {
    let (chain, epoch_manager, runtime, signer) = setup_before_early_kickout();
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let wrong = create_test_signer("not_the_producer");
    let deploys = build_deploys(
        &wrong,
        epoch_id,
        genesis_hash,
        CryptoHash::default(),
        chain.genesis().height() + 1,
        ShardId::new(0),
        post_kickout_version(),
    );
    assert!(matches!(deploys, PartialEncodedContractDeploys::V2(_)));

    let mut actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_partial_encoded_contract_deploys(deploys).unwrap();
}

/// Receiver gate: a V1 deploys message at/after EarlyKickout activation is dropped
/// before validation (symmetric to the V2-pre-activation case).
#[test]
fn deploys_receiver_gate_drops_v1_post_kickout() {
    let (chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let wrong = create_test_signer("not_the_producer");
    let deploys = build_deploys(
        &wrong,
        epoch_id,
        genesis_hash,
        CryptoHash::default(),
        chain.genesis().height() + 1,
        ShardId::new(0),
        pre_kickout_version(),
    );
    assert!(matches!(deploys, PartialEncodedContractDeploys::V1(_)));

    let mut actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_partial_encoded_contract_deploys(deploys).unwrap();
}

/// A V2 deploys message whose grandparent anchor is unprocessed (node 2+ blocks
/// behind) is soft-dropped: the `DBNotFoundErr` from the anchored lookup maps to a
/// quiet `Ok`, not an error out of the handler.
#[test]
fn deploys_v2_unprocessed_anchor_soft_drops() {
    let (chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let genesis_hash = *chain.genesis().hash();
    let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&genesis_hash).unwrap();
    let unknown_parent = CryptoHash::hash_bytes(b"unknown_parent_block");
    let unknown_anchor = CryptoHash::hash_bytes(b"unknown_anchor_block");
    let deploys = build_deploys(
        signer.as_ref(),
        epoch_id,
        unknown_parent,
        unknown_anchor,
        chain.genesis().height() + 2,
        ShardId::new(0),
        post_kickout_version(),
    );

    let mut actor = build_test_actor(epoch_manager, runtime, signer, Arc::new(InlineSpawner));
    actor.handle_partial_encoded_contract_deploys(deploys).unwrap();
}

/// A peer that varies `shard_id` freely must not be able to mint a new metric label per
/// message: the receive counters are bumped before any shard validation, and Prometheus
/// children are never evicted, so an unbounded label would grow the registry without limit.
#[test]
fn out_of_layout_shard_ids_share_one_metric_label() {
    let (_chain, epoch_manager, runtime, signer) = setup(Clock::real());
    let bogus_epoch = EpochId(CryptoHash::hash_bytes(b"bogus_epoch"));
    let unknown_prev = CryptoHash::hash_bytes(b"unknown_prev_block");
    let unknown_prev_prev = CryptoHash::hash_bytes(b"unknown_prev_prev_block");
    let actor = build_test_actor(epoch_manager, runtime, signer.clone(), Arc::new(InlineSpawner));

    const FIRST_SHARD_ID: u64 = u64::MAX / 2;
    const COUNT: u64 = 100;
    for i in 0..COUNT {
        let witness = build_v2_witness(
            signer.as_ref(),
            bogus_epoch,
            unknown_prev,
            unknown_prev_prev,
            1,
            ShardId::new(FIRST_SHARD_ID + i),
        );
        // Both receive paths count before validating, so both need the bucketed label.
        let _ = actor.handle_partial_encoded_state_witness_forward(witness.clone());
        let _ = actor.handle_partial_encoded_state_witness(witness);
    }

    // The registry is process-global and shared with the other tests in this binary, so
    // look at the label values rather than the child count.
    let shard_labels: HashSet<String> = metrics::gather()
        .into_iter()
        .find(|family| family.name() == "near_partial_witness_part_messages_received_total")
        .expect("counter must have been registered")
        .get_metric()
        .iter()
        .flat_map(|metric| metric.get_label())
        .filter(|label| label.name() == "shard_id")
        .map(|label| label.value().to_owned())
        .collect();

    let leaked = (0..COUNT)
        .map(|i| (FIRST_SHARD_ID + i).to_string())
        .filter(|shard_id| shard_labels.contains(shard_id))
        .collect_vec();
    assert!(leaked.is_empty(), "peer-supplied shard ids reached the registry: {leaked:?}");
    assert!(shard_labels.contains("unknown"), "expected the bucketed label, got {shard_labels:?}");
}
