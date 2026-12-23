use super::*;
use crate::bandwidth_scheduler::run_bandwidth_scheduler;
use crate::config::exec_fee;
use crate::congestion_control::{DelayedReceiptQueueWrapper, ReceiptSink};
use crate::contract_compilation_status::{
    try_admit_contract_compilation, update_contract_compilation_status,
};
use crate::pipelining::PreparationSubmission;
use crate::{ApplyProcessingReceiptState, ApplyProcessingState, ProcessingResult};
use near_primitives::receipt::VersionedReceiptEnum;
use near_primitives::transaction::check_external_calls_in_chunk;
use near_primitives::types::ContractCompilationStatus;
use near_store::trie::receipts_column_helper::DelayedReceiptQueue;
use near_store::{ContractCompilationAdmission, TrieUpdate, get};
use near_test_contracts::wat_contract;
use near_vm_runner::{ContractPrecompilatonResult, precompile_contract};
use std::mem::replace;

struct Fixture {
    runtime: Runtime,
    tries: ShardTries,
    root: CryptoHash,
    shard_uid: ShardUId,
    state: ApplyState,
    signers: Vec<Arc<Signer>>,
    epochs: MockEpochInfoProvider,
}

fn setup() -> Fixture {
    setup_with_shard_layout(ShardLayout::single_shard())
}

fn setup_with_shard_layout(shard_layout: ShardLayout) -> Fixture {
    let shard_uid = shard_layout.account_id_to_shard_uid(&alice_account());
    let accounts = [alice_account(), bob_account(), carol_account()]
        .into_iter()
        .map(|account_id| {
            let signer = Arc::new(InMemorySigner::test_signer(&account_id));
            (account_id, vec![signer])
        })
        .collect();
    let (runtime, tries, root, mut state, signers) = setup_runtime_for_shard(
        accounts,
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
        shard_uid,
        &shard_layout,
    );
    let epochs = MockEpochInfoProvider::new(shard_layout);
    state.current_protocol_version = ProtocolFeature::ContractCompilationStatus.protocol_version();
    let configs = RuntimeConfigStore::new();
    let config = configs.get_config(state.current_protocol_version).clone();
    set_config(&mut state, config);
    state.vm_generation = configs.vm_generation(state.current_protocol_version);
    Fixture { runtime, tries, root, shard_uid, state, signers, epochs }
}

impl Fixture {
    fn receipt(&self, account: usize, actions: Vec<Action>) -> Receipt {
        let signer = &self.signers[account];
        create_receipt_with_actions(signer.get_account_id(), signer.clone(), actions)
    }

    fn apply(&mut self, receipts: &[Receipt]) -> ApplyResult {
        self.apply_with_eccs(receipts, vec![])
    }

    fn apply_with_eccs(&mut self, receipts: &[Receipt], eccs: Vec<EccTransaction>) -> ApplyResult {
        let transactions: Vec<_> = eccs.into_iter().map(TransactionEnvelope::from).collect();
        check_external_calls_in_chunk(&self.state.config, &transactions).unwrap();
        self.apply_with_transactions(receipts, transactions)
    }

    fn apply_with_transactions(
        &mut self,
        receipts: &[Receipt],
        transactions: Vec<TransactionEnvelope>,
    ) -> ApplyResult {
        let valid = vec![true; transactions.len()];
        let result = self
            .runtime
            .apply(
                self.tries
                    .get_trie_for_shard(self.shard_uid, self.root)
                    .recording_reads_new_recorder(),
                &None,
                &self.state,
                receipts,
                SignedValidPeriodTransactions::new(transactions, valid),
                &self.epochs,
                Default::default(),
            )
            .unwrap();
        let mut update = self.tries.store_update();
        self.root = self.tries.apply_all(&result.trie_changes, self.shard_uid, &mut update);
        update.commit();
        if let Some(info) = &result.congestion_info {
            self.state
                .congestion_info
                .insert(self.state.shard_id, ExtendedCongestionInfo::new(*info, 0));
        }
        result
    }

    /// Execute without persisting, so completed and deferred attempts can share a pre-state.
    fn process_receipt_for_compute(
        &self,
        receipt: &Receipt,
    ) -> (ProcessingResult<()>, ApplyProcessingReceiptState<'_>) {
        let trie = self.tries.get_trie_for_shard(self.shard_uid, self.root);
        let mut processing = ApplyProcessingState::new(&self.state, trie, &self.epochs);
        let delayed = DelayedReceiptQueueWrapper::new(
            DelayedReceiptQueue::load(&processing.state_update).unwrap(),
            self.epochs.shard_layout(&self.state.epoch_id).unwrap(),
            self.state.shard_id,
        );
        let bandwidth = run_bandwidth_scheduler(
            &self.state,
            &mut processing.state_update,
            &self.epochs,
            &mut processing.stats.bandwidth_scheduler,
        )
        .unwrap();
        let mut processing = processing.into_processing_receipt_state(&[], delayed);
        let congestion = self.state.own_congestion_info(&processing.state_update).unwrap();
        let mut sink = ReceiptSink::new(
            &processing.state_update.trie,
            &self.state,
            congestion,
            bandwidth,
            &self.epochs,
        )
        .unwrap();
        let result = self
            .runtime
            .process_receipt_with_metrics(receipt, &mut processing, &mut sink, &mut Vec::new())
            .unwrap();
        (result, processing)
    }

    fn compilation_status(&self, code: &[u8]) -> Option<ContractCompilationStatus> {
        let state = self.tries.new_trie_update(self.shard_uid, self.root);
        get(&state, &TrieKey::ContractCompilationStatus { code_hash: hash(code) }).unwrap()
    }

    fn assert_cached(&self, code: &[u8]) {
        assert_eq!(
            self.compilation_status(code),
            Some(ContractCompilationStatus::Cached { vm_generation: self.state.vm_generation })
        );
    }

    fn assert_precompiled(&self, code: &[u8]) {
        let code = ContractCode::new(code.to_vec(), None);
        assert_matches!(
            precompile_contract(
                &code,
                Arc::clone(&self.state.config.wasm_config),
                self.state.cache.as_deref(),
            ),
            Ok(Ok(ContractPrecompilatonResult::ContractAlreadyInCache))
        );
    }

    // Simulate code deployed before activation: no implicit warmness for old code.
    fn install_cold(&mut self, receipts: &[Receipt]) {
        self.state.current_protocol_version -= 1;
        let result = self.apply(receipts);
        assert_eq!(result.cold_contract_bytes, 0);
        assert!(
            result
                .outcomes
                .iter()
                .all(|o| !matches!(o.outcome.status, ExecutionStatus::Failure(_)))
        );
        self.state.current_protocol_version += 1;
    }
}

fn deploy(code: &[u8]) -> Action {
    Action::DeployContract(DeployContractAction { code: code.to_vec() })
}

fn call(method: &str) -> Action {
    Action::function_call(method, vec![], Gas::from_teragas(30))
}

fn use_global(id: GlobalContractIdentifier) -> Action {
    Action::UseGlobalContract(Box::new(UseGlobalContractAction { contract_identifier: id }))
}

fn distribute(id: GlobalContractIdentifier, code: &[u8]) -> Receipt {
    Receipt::new_global_contract_distribution(
        alice_account(),
        GlobalContractDistributionReceipt::new(
            id,
            ShardId::new(0),
            vec![],
            code.to_vec().into(),
            0,
        ),
    )
}

#[test]
fn status_proof_is_recorded_before_finalization_and_survives_rollback() {
    let mut f = setup();
    let code = near_test_contracts::trivial_contract();
    let install = f.receipt(0, vec![deploy(code)]);
    f.apply(&[install]);

    // Exercise both an existing status and an absent status in a populated subtree.
    for (code_hash, expected_cold_bytes) in [(hash(code), 0), (hash(b"cold code"), 9)] {
        let trie = f
            .tries
            .get_trie_for_shard(ShardUId::single_shard(), f.root)
            .recording_reads_new_recorder();
        let mut update = TrieUpdate::new(trie);
        let before = update.trie.recorded_storage_size_upper_bound();
        let processing_result =
            try_admit_contract_compilation(&mut update, &f.state, code_hash, 9).unwrap();
        assert!(matches!(processing_result, ContractCompilationAdmission::Admitted));

        let after = update.trie.recorded_storage_size_upper_bound();
        assert!(after > before, "status proof must be recorded during execution");

        // Repeated reads do not grow the proof or double-count cold bytes.
        let processing_result =
            try_admit_contract_compilation(&mut update, &f.state, code_hash, 9).unwrap();
        assert!(matches!(processing_result, ContractCompilationAdmission::Admitted));
        assert_eq!(update.trie.recorded_storage_size_upper_bound(), after);
        update.rollback();
        assert_eq!(
            update_contract_compilation_status(&mut update, &f.state).unwrap(),
            expected_cold_bytes
        );
        assert_eq!(update.trie.recorded_storage_size_upper_bound(), after);
        let key = TrieKey::ContractCompilationStatus { code_hash };
        assert_eq!(
            get(&update, &key).unwrap(),
            Some(ContractCompilationStatus::Cached { vm_generation: f.state.vm_generation })
        );
    }
}

#[test]
fn deduplicates_across_accounts_and_survives_cache_eviction() {
    let mut f = setup();
    let code = near_test_contracts::trivial_contract();
    let installs = [f.receipt(0, vec![deploy(code)]), f.receipt(1, vec![deploy(code)])];
    f.install_cold(&installs);
    assert_eq!(f.compilation_status(code), None);
    let calls = [f.receipt(0, vec![call("main"), call("main")]), f.receipt(1, vec![call("main")])];
    let pre_root = f.root;
    let pre_congestion = f.state.congestion_info.clone();
    let result = f.apply(&calls);
    assert_eq!(result.cold_contract_bytes, code.len() as u64);
    f.assert_cached(code);

    // Validation records the same protocol warmness even though it does not
    // populate the producer's contract-distribution tracker.
    f.state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    let next_congestion = replace(&mut f.state.congestion_info, pre_congestion);
    let replay = f
        .runtime
        .apply(
            Trie::from_recorded_storage(result.proof.unwrap(), pre_root),
            &None,
            &f.state,
            &calls,
            SignedValidPeriodTransactions::empty(),
            &f.epochs,
            Default::default(),
        )
        .unwrap();
    assert_eq!(replay.state_root, result.state_root);
    assert_eq!(replay.cold_contract_bytes, result.cold_contract_bytes);
    f.state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
    f.state.congestion_info = next_congestion;

    f.state.cache = Some(Box::new(NoContractRuntimeCache));
    assert_eq!(f.apply(&calls).cold_contract_bytes, 0);
    // A new VM generation replaces the stale value at the same code-hash key.
    let old_generation = f.state.vm_generation;
    f.state.vm_generation.0 += 1;
    assert_eq!(
        f.compilation_status(code),
        Some(ContractCompilationStatus::Cached { vm_generation: old_generation })
    );
    assert_eq!(f.apply(&calls).cold_contract_bytes, code.len() as u64);
    f.assert_cached(code);
    assert_eq!(f.apply(&calls).cold_contract_bytes, 0);
    // The old generation is no longer retained, so switching back is cold, too.
    f.state.vm_generation = old_generation;
    assert_eq!(f.apply(&calls).cold_contract_bytes, code.len() as u64);
    f.assert_cached(code);
}

#[test]
fn counts_all_global_switches_and_local_code_in_one_receipt() {
    let mut f = setup();
    let local = near_test_contracts::trivial_contract();
    let global = near_test_contracts::rs_contract();
    let by_hash = GlobalContractIdentifier::CodeHash(hash(global));
    let by_account = GlobalContractIdentifier::AccountId(bob_account());
    let installs = [
        f.receipt(0, vec![deploy(local)]),
        distribute(by_hash.clone(), global),
        distribute(by_account.clone(), local),
    ];
    f.install_cold(&installs);
    let receipt = f.receipt(
        0,
        vec![
            call("main"),
            use_global(by_hash.clone()),
            call("log_something"),
            use_global(by_account),
            call("main"),
            use_global(by_hash),
            call("log_something"),
        ],
    );
    let result = f.apply(&[receipt]);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(result.cold_contract_bytes, (local.len() + global.len()) as u64);
    f.assert_cached(local);
    f.assert_cached(global);
}

/// Three distinct, small contracts keep budget tests fast while exercising the
/// same admission boundary as the production 4 MiB limit.
fn budget_contracts() -> [Vec<u8>; 3] {
    ["", "nop", "nop nop"]
        .map(|body| wat_contract(&format!("(module (func (export \"main\") {body}))")))
}

#[test]
fn ecc_compilation_budget_skips_cold_code_and_deduplicates() {
    let mut f = setup();
    let first = ecc_contract("nop");
    let second = ecc_contract("nop nop");
    // Alice and Carol share code, so Carol's call needs no additional compilation budget.
    f.install_cold(&[
        f.receipt(0, vec![deploy(&first)]),
        f.receipt(1, vec![deploy(&second)]),
        f.receipt(2, vec![deploy(&first)]),
    ]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = second.len() as u64;
    let eccs = vec![
        EccTransaction::new(alice_account(), vec![0]),
        EccTransaction::new(bob_account(), vec![1]),
        EccTransaction::new(carol_account(), vec![2]),
    ];
    let pre_root = f.root;
    let pre_congestion = f.state.congestion_info.clone();
    let skipped_account = bob_ecc_state(&f.tries, pre_root);
    let result = f.apply_with_eccs(&[], eccs.clone());
    assert_eq!(bob_ecc_state(&f.tries, f.root), skipped_account);
    assert_eq!(result.cold_contract_bytes, first.len() as u64);
    assert_eq!(result.outcomes.len(), 2);
    for (outcome, ecc) in result.outcomes.iter().zip([&eccs[0], &eccs[2]]) {
        assert_eq!(outcome.id, create_ecc_outcome_id(ecc.hash(), f.state.block_height));
        assert_matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_));
    }
    assert_eq!(result.delayed_receipts_count, 0, "skipped eccs must not be queued");

    // Admission and skips must replay identically using only the recorded witness.
    f.state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    f.state.trie_access_tracker_state = Default::default();
    let next_congestion = replace(&mut f.state.congestion_info, pre_congestion);
    let replay = f
        .runtime
        .apply(
            Trie::from_recorded_storage(result.proof.clone().unwrap(), pre_root)
                .recording_reads_new_recorder(),
            &None,
            &f.state,
            &[],
            SignedValidPeriodTransactions::new(
                eccs.iter().cloned().map(TransactionEnvelope::from).collect(),
                vec![true; eccs.len()],
            ),
            &f.epochs,
            Default::default(),
        )
        .unwrap();
    assert_eq!(replay.state_root, result.state_root);
    assert_eq!(replay.outcomes, result.outcomes);
    assert_eq!(replay.cold_contract_bytes, result.cold_contract_bytes);
    f.state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
    f.state.congestion_info = next_congestion;
    f.assert_cached(&first);
    assert_eq!(f.compilation_status(&second), None);

    // A skipped ECC can be submitted again in a later chunk.
    let retry = f.apply_with_eccs(&[], vec![eccs[1].clone()]);
    assert_eq!(retry.cold_contract_bytes, second.len() as u64);
    assert_eq!(retry.outcomes.len(), 1);
    assert_matches!(retry.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    f.assert_cached(&second);

    // Consensus-warm code does not need any remaining compilation budget.
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = 0;
    let warm = f.apply_with_eccs(&[], eccs);
    assert_eq!(warm.cold_contract_bytes, 0);
    assert_eq!(warm.outcomes.len(), 3);
    assert!(
        warm.outcomes
            .iter()
            .all(|outcome| matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_)))
    );
}

#[test]
fn ecc_and_receipts_share_compilation_budget() {
    let mut f = setup();
    let first = ecc_contract("nop");
    let second = ecc_contract("nop nop");
    f.install_cold(&[f.receipt(0, vec![deploy(&first)]), f.receipt(1, vec![deploy(&second)])]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = second.len() as u64;
    let same_code = f.receipt(0, vec![call("cb")]);
    let receipt = f.receipt(1, vec![call("cb")]);
    let result = f.apply_with_eccs(
        &[same_code.clone(), receipt.clone()],
        vec![EccTransaction::new(alice_account(), vec![])],
    );
    assert_eq!(result.cold_contract_bytes, first.len() as u64);
    assert_eq!(result.outcomes.len(), 2);
    assert_eq!(result.outcomes[1].id, *same_code.receipt_id());
    assert_matches!(result.outcomes[1].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(result.delayed_receipts_count, 1);
    f.assert_cached(&first);
    assert_eq!(f.compilation_status(&second), None);

    let retry = f.apply(&[]);
    assert_eq!(retry.cold_contract_bytes, second.len() as u64);
    assert_eq!(retry.delayed_receipts_count, 0);
    assert_eq!(retry.outcomes.len(), 1);
    assert_eq!(retry.outcomes[0].id, *receipt.receipt_id());
    assert_matches!(retry.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
}

#[test]
fn refused_ecc_retains_compilation_admission() {
    let mut f = setup();
    let refused = ecc_contract("unreachable");
    let other = ecc_contract("nop nop");
    f.install_cold(&[f.receipt(0, vec![deploy(&refused)]), f.receipt(1, vec![deploy(&other)])]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = other.len() as u64;
    let result = f.apply_with_eccs(
        &[],
        vec![
            EccTransaction::new(alice_account(), vec![0]),
            EccTransaction::new(bob_account(), vec![1]),
        ],
    );
    assert_eq!(result.cold_contract_bytes, refused.len() as u64);
    assert_eq!(result.outcomes.len(), 1);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
    assert_eq!(result.outcomes[0].outcome.gas_burnt, Gas::ZERO);
    f.assert_cached(&refused);
    assert_eq!(f.compilation_status(&other), None);
}

/// A receipt that an ECC creates is sent out, not run, while the chunk's ECCs run, so it admits
/// no code then: the ECCs after it get the same compilation budget as in the producer's dry runs,
/// which never run receipts.
#[test]
fn ecc_receipt_does_not_use_compilation_budget_of_later_eccs() {
    let mut f = setup();
    let calling_carol = ecc_contract(&ecc_body_calling_carol("who"));
    let later = ecc_contract("nop");
    let carol = wat_contract(r#"(module (func (export "who")) (func (export "unused")))"#);
    f.install_cold(&[
        f.receipt(0, vec![deploy(&calling_carol)]),
        f.receipt(1, vec![deploy(&later)]),
        f.receipt(2, vec![deploy(&carol)]),
    ]);
    // Room for the two ECCs' code, but not for carol's as well.
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk =
        (calling_carol.len() + later.len()) as u64;
    let result = f.apply_with_eccs(
        &[],
        vec![
            EccTransaction::new(alice_account(), vec![0]),
            EccTransaction::new(bob_account(), vec![1]),
        ],
    );
    assert_eq!(result.outcomes.len(), 2);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
    assert_matches!(result.outcomes[1].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(result.cold_contract_bytes, (calling_carol.len() + later.len()) as u64);
    assert!(
        result.outgoing_receipts.iter().any(|receipt| receipt.receiver_id() == &carol_account()),
        "the receipt to carol is sent out: {:?}",
        result.outgoing_receipts
    );
    f.assert_cached(&calling_carol);
    f.assert_cached(&later);
    assert_eq!(f.compilation_status(&carol), None);
}

/// The lookup of an ECC's compilation status comes before the call's recording budget is set,
/// so it is not counted against the budget, which a state init may have left almost none of.
/// Counted, it would fail as a storage error that stops the chunk, rather than refuse the call.
#[test]
fn ecc_compilation_status_lookup_is_outside_the_recording_budget() {
    let mut f = setup();
    // Another code's status in the state, so the lookup reads trie nodes that nothing in the
    // chunk recorded before it.
    let other = budget_contracts()[0].clone();
    f.apply(&[f.receipt(0, vec![deploy(&other)])]);
    f.assert_cached(&other);
    let code = ecc_contract("nop");
    f.install_cold(&[f.receipt(1, vec![deploy(&code)])]);
    // With no budget at all, only the lookup could go past it: a run of `nop` reads nothing.
    Arc::make_mut(&mut f.state.config).external_calls_config.max_call_recorded_size = 0;

    let eccs = vec![EccTransaction::new(bob_account(), vec![0])];
    let pre_root = f.root;
    let pre_congestion = f.state.congestion_info.clone();
    let result = f.apply_with_eccs(&[], eccs.clone());
    assert_eq!(result.outcomes.len(), 1);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(result.cold_contract_bytes, code.len() as u64);

    // The lookup is in the storage proof, so validators replay the chunk from it alone.
    f.state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    f.state.trie_access_tracker_state = Default::default();
    let next_congestion = replace(&mut f.state.congestion_info, pre_congestion);
    let replay = f
        .runtime
        .apply(
            Trie::from_recorded_storage(result.proof.clone().unwrap(), pre_root)
                .recording_reads_new_recorder(),
            &None,
            &f.state,
            &[],
            SignedValidPeriodTransactions::new(
                eccs.into_iter().map(TransactionEnvelope::from).collect(),
                vec![true],
            ),
            &f.epochs,
            Default::default(),
        )
        .unwrap();
    assert_eq!(replay.state_root, result.state_root);
    assert_eq!(replay.outcomes, result.outcomes);
    f.state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
    f.state.congestion_info = next_congestion;
    f.assert_cached(&code);
}

#[test]
fn ecc_compilation_budget_is_protocol_gated() {
    let mut f = setup();
    let code = ecc_contract("nop");
    f.install_cold(&[f.receipt(0, vec![deploy(&code)])]);
    f.state.current_protocol_version -= 1;
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = 0;
    let result = f.apply_with_eccs(&[], vec![EccTransaction::new(alice_account(), vec![])]);
    assert_eq!(result.cold_contract_bytes, 0);
    assert_eq!(result.outcomes.len(), 1);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(f.compilation_status(&code), None);
}

#[test]
fn pipeline_submission_limit_falls_back_to_demand_preparation() {
    let mut f = setup();
    let [first, second, _] = budget_contracts();
    f.apply(&[f.receipt(0, vec![deploy(&first)]), f.receipt(1, vec![deploy(&second)])]);
    // Keep consensus admission out of the way: only speculative preparation is limited.
    f.assert_cached(&first);
    f.assert_cached(&second);
    // Either contract fits alone, but their combined size exceeds the pipeline cap.
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk =
        first.len().max(second.len()) as u64;
    let receipts = [f.receipt(0, vec![call("main")]), f.receipt(1, vec![call("main")])];

    let trie = f.tries.get_trie_for_shard(ShardUId::single_shard(), f.root);
    let mut processing = ApplyProcessingState::new(&f.state, trie, &f.epochs);
    let delayed = DelayedReceiptQueueWrapper::new(
        DelayedReceiptQueue::load(&processing.state_update).unwrap(),
        f.epochs.shard_layout(&f.state.epoch_id).unwrap(),
        f.state.shard_id,
    );
    let bandwidth = run_bandwidth_scheduler(
        &f.state,
        &mut processing.state_update,
        &f.epochs,
        &mut processing.stats.bandwidth_scheduler,
    )
    .unwrap();
    let mut processing = processing.into_processing_receipt_state(&receipts, delayed);
    let congestion = f.state.own_congestion_info(&processing.state_update).unwrap();
    let mut sink =
        ReceiptSink::new(&processing.state_update.trie, &f.state, congestion, bandwidth, &f.epochs)
            .unwrap();

    assert_eq!(
        processing.pipeline_manager.submit(&receipts[0], &processing.state_update),
        PreparationSubmission::Submitted
    );
    assert_eq!(
        processing.pipeline_manager.submit(&receipts[1], &processing.state_update),
        PreparationSubmission::BudgetBlocked
    );
    for receipt in &receipts {
        assert_matches!(
            f.runtime.process_receipt_with_metrics(
                receipt,
                &mut processing,
                &mut sink,
                &mut Vec::new(),
            ),
            Ok(ProcessingResult::Processed(()))
        );
    }
    assert_eq!(processing.outcomes.len(), receipts.len());
    for (outcome, receipt) in processing.outcomes.iter().zip(&receipts) {
        assert_eq!(outcome.id, *receipt.receipt_id());
        assert_eq!(outcome.outcome.status, ExecutionStatus::SuccessValue(vec![]));
    }
    assert!(!processing.state_update.contract_compilation_limit_reached());
    assert_eq!(
        update_contract_compilation_status(&mut processing.state_update, &f.state).unwrap(),
        0
    );
}

#[test]
fn multi_contract_receipt_compiles_across_chunks_and_preserves_fifo() {
    let mut f = setup();
    assert_eq!(f.state.config.max_cold_contract_bytes_per_chunk, 4 * 1024 * 1024);
    // Every deployable contract fits individually, so a cold receipt can always
    // make progress in an otherwise empty chunk.
    assert!(
        f.state.config.wasm_config.limit_config.max_contract_size
            <= f.state.config.max_cold_contract_bytes_per_chunk
    );
    let codes = budget_contracts();
    let ids = codes.each_ref().map(|code| GlobalContractIdentifier::CodeHash(hash(code)));
    f.install_cold(&[
        f.receipt(0, vec![deploy(&codes[0])]),
        distribute(ids[1].clone(), &codes[1]),
        distribute(ids[2].clone(), &codes[2]),
    ]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = codes[2].len() as u64;
    let receipt = f.receipt(
        0,
        vec![
            call("main"),
            call("main"), // Same-chunk duplicates do not consume budget.
            use_global(ids[1].clone()),
            call("main"),
            use_global(ids[2].clone()),
            call("main"),
        ],
    );
    let tail = f.receipt(0, vec![call("main")]);
    for chunk in 0..3 {
        let incoming = if chunk == 0 { vec![receipt.clone(), tail.clone()] } else { vec![] };
        let pre_root = f.root;
        let pre_congestion = f.state.congestion_info.clone();
        let result = f.apply(&incoming);
        let expected_bytes = match chunk {
            0 => codes[0].len(),
            1 => codes[1].len() + codes[2].len(), // One regular admission and one head overrun.
            _ => 0,
        };
        assert_eq!(result.cold_contract_bytes, expected_bytes as u64);
        for (index, code) in codes.iter().enumerate() {
            if index == 0 || chunk > 0 {
                f.assert_cached(code);
            } else {
                assert_eq!(f.compilation_status(code), None);
            }
        }
        if chunk == 0 {
            assert!(result.outcomes.is_empty());
            assert!(result.outgoing_receipts.is_empty());
            assert_eq!(result.delayed_receipts_count, 2);
            let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
            assert_eq!(
                get_account(&state, &alice_account()).unwrap().unwrap().local_contract_hash(),
                Some(hash(&codes[0])),
                "actions must not execute while compilation progress persists"
            );
        } else {
            let (expected, remaining) = if chunk == 1 { (&receipt, 1) } else { (&tail, 0) };
            assert_eq!(result.delayed_receipts_count, remaining);
            assert_eq!(result.outcomes.len(), 1);
            assert_eq!(result.outcomes[0].id, *expected.receipt_id());
            assert!(
                result.outcomes.iter().all(|outcome| matches!(
                    outcome.outcome.status,
                    ExecutionStatus::SuccessValue(_)
                ))
            );
        }

        // A validator with only the recorded witness reaches the same partial
        // compilation statuses, queue contents and eventual receipt outcomes.
        f.state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
        let next_congestion = replace(&mut f.state.congestion_info, pre_congestion);
        let replay = f
            .runtime
            .apply(
                Trie::from_recorded_storage(result.proof.unwrap(), pre_root),
                &None,
                &f.state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &f.epochs,
                Default::default(),
            )
            .unwrap();
        assert_eq!(replay.state_root, result.state_root);
        assert_eq!(replay.cold_contract_bytes, result.cold_contract_bytes);
        f.state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
        f.state.congestion_info = next_congestion;
    }
}

#[test]
fn delayed_head_makes_progress_when_an_earlier_ecc_uses_its_budget() {
    let mut f = setup();
    let ecc_code = ecc_contract("nop");
    f.install_cold(&[f.receipt(1, vec![deploy(&ecc_code)])]);
    let [code, tail_code, _] = budget_contracts();
    let head = f.receipt(0, vec![deploy(&code)]);
    let tail = f.receipt(0, vec![deploy(&tail_code)]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = 0;
    assert_eq!(f.apply(&[head.clone(), tail.clone()]).delayed_receipts_count, 2);

    // Both contracts fit individually. The ECC fits without tripping the limit,
    // but leaves too little for the delayed head.
    let limit = code.len().max(ecc_code.len()) as u64;
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = limit;
    let result = f.apply_with_eccs(&[], vec![EccTransaction::new(bob_account(), vec![0])]);
    assert_eq!(result.cold_contract_bytes, (ecc_code.len() + code.len()) as u64);
    assert_eq!(result.delayed_receipts_count, 1);
    assert_eq!(result.outcomes.len(), 2);
    assert_eq!(result.outcomes[1].id, *head.receipt_id());
    assert_eq!(f.compilation_status(&tail_code), None);
    assert_eq!(f.apply(&[]).outcomes[0].id, *tail.receipt_id());
}

#[test]
fn delayed_head_can_overrun_once_even_after_ecc_hits_the_limit() {
    let mut f = setup();
    let ecc_code = ecc_contract("nop");
    f.install_cold(&[f.receipt(1, vec![deploy(&ecc_code)])]);
    let [first, second, _] = budget_contracts();
    let head = f.receipt(0, vec![deploy(&first), deploy(&second)]);
    let tail = f.receipt(0, vec![call("main")]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = 0;
    assert_eq!(f.apply(&[head.clone(), tail.clone()]).delayed_receipts_count, 2);

    let ecc = EccTransaction::new(bob_account(), vec![0]);
    let fee = ecc_cost(&f.state.config, &ecc, f.state.gas_price).unwrap();
    let partial = f.apply_with_eccs(&[], vec![ecc.clone()]);
    assert_eq!(partial.metrics.unwrap().tx_gas_and_compute(), (0, fee.compute_burnt));
    assert_eq!(partial.cold_contract_bytes, first.len() as u64);
    assert_eq!(partial.delayed_receipts_count, 2);
    assert!(partial.outcomes.is_empty());
    f.assert_cached(&first);
    assert_eq!(f.compilation_status(&second), None);

    let done = f.apply_with_eccs(&[], vec![ecc]);
    assert_eq!(done.cold_contract_bytes, second.len() as u64);
    assert_eq!(done.delayed_receipts_count, 1);
    assert_eq!(done.outcomes[0].id, *head.receipt_id());
    assert_eq!(f.apply(&[]).outcomes[0].id, *tail.receipt_id());
}

/// An ECC whose code does not fit the budget is skipped, but doesn't stop the chunk's receipts:
/// they run as long as their code is compiled or fits what is left. The first receipt that does
/// not fit still stops the ones after it.
#[test]
fn skipped_ecc_does_not_stop_receipts() {
    let mut f = setup();
    let ecc_code = ecc_contract("nop");
    let [warm, cold, _] = budget_contracts();
    f.apply(&[f.receipt(0, vec![deploy(&warm)])]);
    f.assert_cached(&warm);
    f.install_cold(&[f.receipt(1, vec![deploy(&ecc_code)]), f.receipt(2, vec![deploy(&cold)])]);
    // Room for carol's code, but not for bob's.
    assert!(cold.len() < ecc_code.len());
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = cold.len() as u64;

    let ecc = EccTransaction::new(bob_account(), vec![0]);
    let fee = ecc_cost(&f.state.config, &ecc, f.state.gas_price).unwrap();
    let warm_call = f.receipt(0, vec![call("main")]);
    let cold_call = f.receipt(2, vec![call("main")]);
    let too_big = f.receipt(1, vec![call("cb")]);
    let after_too_big = f.receipt(0, vec![call("main")]);
    let result = f.apply_with_eccs(
        &[warm_call.clone(), cold_call.clone(), too_big.clone(), after_too_big.clone()],
        vec![ecc],
    );

    // The skipped ECC gets no outcome and counts only its fee compute.
    assert_eq!(result.metrics.unwrap().tx_gas_and_compute(), (0, fee.compute_burnt));
    let ran = result.outcomes.iter().map(|outcome| outcome.id).collect_vec();
    assert_eq!(ran, vec![*warm_call.receipt_id(), *cold_call.receipt_id()]);
    for outcome in &result.outcomes {
        assert_matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_));
    }
    assert_eq!(result.cold_contract_bytes, cold.len() as u64);
    f.assert_cached(&cold);
    assert_eq!(f.compilation_status(&ecc_code), None);
    // Bob's code does not fit, so his receipt waits, and the one after it waits too.
    assert_eq!(result.delayed_receipts_count, 2);

    // With room for bob's code, both run, in order.
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = ecc_code.len() as u64;
    let retry = f.apply(&[]);
    let ran = retry.outcomes.iter().map(|outcome| outcome.id).collect_vec();
    assert_eq!(ran, vec![*too_big.receipt_id(), *after_too_big.receipt_id()]);
    assert_eq!(retry.delayed_receipts_count, 0);
    f.assert_cached(&ecc_code);
}

#[test]
fn local_receipt_defers_after_transaction_acceptance_and_executes_on_retry() {
    let mut f = setup();
    let code = &budget_contracts()[0];
    f.install_cold(&[f.receipt(0, vec![deploy(code)])]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = 0;
    let tx = SignedTransaction::from_actions(
        1,
        alice_account(),
        alice_account(),
        f.signers[0].as_ref(),
        vec![call("main")],
        CryptoHash::default(),
    );
    let tx_hash = tx.get_hash();
    let result = f.apply_with_transactions(&[], vec![tx.into()]);
    assert_eq!(result.outcomes.len(), 1, "only the transaction should have an outcome");
    assert_eq!(result.outcomes[0].id, tx_hash);
    let receipt_id = assert_matches!(
        result.outcomes[0].outcome.status,
        ExecutionStatus::SuccessReceiptId(receipt_id) => receipt_id
    );
    assert_eq!(result.outcomes[0].outcome.receipt_ids, vec![receipt_id]);
    assert_eq!(result.delayed_receipts_count, 1);
    assert_eq!(result.cold_contract_bytes, 0);
    assert!(result.outgoing_receipts.is_empty());
    assert!(!result.processed_receipts.iter().any(|r| *r.receipt.receipt_id() == receipt_id));
    assert_eq!(f.compilation_status(code), None);

    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = code.len() as u64;
    let retry = f.apply(&[]);
    assert_eq!(retry.outcomes.len(), 1);
    assert_eq!(retry.outcomes[0].id, receipt_id);
    assert_matches!(retry.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(retry.delayed_receipts_count, 0);
    assert_eq!(retry.cold_contract_bytes, code.len() as u64);
    f.assert_cached(code);
}

#[test]
fn preflight_defers_without_executing_actions_or_charging_loading_compute() {
    let mut f = setup();
    let codes = budget_contracts();
    let id = GlobalContractIdentifier::CodeHash(hash(&codes[1]));
    f.install_cold(&[f.receipt(0, vec![deploy(&codes[0])]), distribute(id.clone(), &codes[1])]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = codes[1].len() as u64;

    // The prefix alone executes, but must not execute speculatively when a
    // later contract prevents admission of the complete receipt.
    let prefix = f.receipt(0, vec![call("main")]);
    let (result, completed) = f.process_receipt_for_compute(&prefix);
    assert_matches!(result, ProcessingResult::Processed(()));
    let prefix_compute = completed.total.compute;
    assert!(prefix_compute > 0);
    assert!(completed.total.gas > 0);
    drop(completed);

    let switch = use_global(id);
    let deferred_call = call("main");
    let receipt = f.receipt(0, vec![call("main"), switch, deferred_call]);
    let (result, deferred) = f.process_receipt_for_compute(&receipt);
    assert_matches!(result, ProcessingResult::Deferred);
    assert_eq!(deferred.total.compute, 0);
    assert_eq!(deferred.total.gas, 0);
    assert!(deferred.outcomes.is_empty());
    assert_eq!(
        get_account(&deferred.state_update, &alice_account())
            .unwrap()
            .unwrap()
            .local_contract_hash(),
        Some(hash(&codes[0])),
    );
    drop(deferred);

    // A later deployment also gates execution of the entire receipt.
    let deferred_deploy = deploy(&codes[1]);
    let receipt = f.receipt(0, vec![call("main"), deferred_deploy]);
    let (result, deferred) = f.process_receipt_for_compute(&receipt);
    assert_matches!(result, ProcessingResult::Deferred);
    assert_eq!(deferred.total.compute, 0);
    assert_eq!(deferred.total.gas, 0);
    assert!(deferred.outcomes.is_empty());
}

#[test]
fn deployments_defer_without_committing_actions() {
    let mut f = setup();
    let codes = budget_contracts();
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = codes[2].len() as u64;
    let receipt = f.receipt(0, vec![deploy(&codes[0]), deploy(&codes[1]), call("main")]);
    let first = f.apply(&[receipt]);
    assert!(first.outcomes.is_empty());
    assert_eq!(first.cold_contract_bytes, codes[0].len() as u64);
    f.assert_cached(&codes[0]);
    f.assert_precompiled(&codes[0]);
    assert_eq!(f.compilation_status(&codes[1]), None);
    let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
    assert!(get_account(&state, &alice_account()).unwrap().unwrap().contract().is_none());
    let second = f.apply(&[]);
    assert_eq!(second.cold_contract_bytes, codes[1].len() as u64);
    assert_eq!(second.outcomes.len(), 1);
    assert_matches!(second.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(second.delayed_receipts_count, 0);
}

#[test]
fn calls_before_and_after_deployment_use_different_contracts() {
    let mut f = setup();
    let codes = budget_contracts();
    f.install_cold(&[f.receipt(0, vec![deploy(&codes[0])])]);
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = codes[1].len() as u64;
    let receipt = f.receipt(0, vec![call("main"), deploy(&codes[1]), call("main")]);
    let first = f.apply(&[receipt]);
    assert!(first.outcomes.is_empty());
    assert_eq!(first.cold_contract_bytes, codes[0].len() as u64);
    let second = f.apply(&[]);
    assert_eq!(second.cold_contract_bytes, codes[1].len() as u64);
    assert_matches!(second.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
    assert_eq!(
        get_account(&state, &alice_account()).unwrap().unwrap().local_contract_hash(),
        Some(hash(&codes[1]))
    );
}

#[test]
fn state_initialization_contracts_are_admitted_before_creating_accounts() {
    for universal in [false, true] {
        let mut f = setup();
        let codes = budget_contracts();
        let id = GlobalContractIdentifier::CodeHash(hash(&codes[0]));
        f.install_cold(&[distribute(id.clone(), &codes[0])]);
        Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk =
            codes[1].len() as u64;
        let (receiver, init) = if universal {
            let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
                code: Some(id),
                data: BTreeMap::new(),
                access_keys: BTreeSet::new(),
            });
            (
                state_init.derive_account_id(),
                Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                    state_init: state_init.to_raw(),
                    deposit: Balance::from_near(1),
                })),
            )
        } else {
            let state_init = DeterministicAccountStateInit::V1(DeterministicAccountStateInitV1 {
                code: id,
                data: BTreeMap::new(),
            });
            (
                derive_near_deterministic_account_id(&state_init),
                Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                    state_init,
                    deposit: Balance::from_near(1),
                })),
            )
        };
        let receipt = create_receipt_with_actions(
            receiver.clone(),
            f.signers[0].clone(),
            vec![init.clone(), init, call("main")],
        );
        let first = f.apply(&[f.receipt(0, vec![deploy(&codes[1])]), receipt]);
        assert_eq!(first.delayed_receipts_count, 1);
        assert_eq!(f.compilation_status(&codes[0]), None);
        let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
        assert!(get_account(&state, &receiver).unwrap().is_none());
        let second = f.apply(&[]);
        assert_eq!(second.delayed_receipts_count, 0);
        assert_eq!(second.cold_contract_bytes, codes[0].len() as u64);
        assert_matches!(second.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
        let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
        assert_eq!(
            get_account(&state, &receiver).unwrap().unwrap().contract().as_ref(),
            &AccountContract::Global(hash(&codes[0]))
        );
    }
}

#[test]
fn missing_global_remains_an_action_error() {
    let mut f = setup();
    let receipt = f.receipt(
        0,
        vec![use_global(GlobalContractIdentifier::AccountId(bob_account())), call("main")],
    );
    let result = f.apply(&[receipt]);
    assert_eq!(result.cold_contract_bytes, 0);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
}

#[test]
fn global_distribution_obeys_compilation_budget() {
    // Both fixture accounts live in one shard. Distribution must also forward to the other.
    let mut f =
        setup_with_shard_layout(ShardLayout::multi_shard_custom(vec!["zoo".parse().unwrap()], 3));
    let local_shard = f.state.shard_id;
    let other_shard = f.epochs.shard_layout.shard_ids().find(|id| *id != local_shard).unwrap();
    let [old, new, _] = budget_contracts();
    let id = GlobalContractIdentifier::AccountId(alice_account());
    let distribution = |code: &[u8], nonce| {
        Receipt::new_global_contract_distribution(
            alice_account(),
            GlobalContractDistributionReceipt::new(
                id.clone(),
                local_shard,
                vec![],
                code.to_vec().into(),
                nonce,
            ),
        )
    };
    f.install_cold(&[distribution(&old, 1)]);
    let code_key = TrieKey::GlobalContractCode { identifier: id.clone().into() };
    let nonce_key = TrieKey::GlobalContractNonce { identifier: id.clone().into() };

    for deferred in [true, false] {
        Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk =
            if deferred { 0 } else { new.len() as u64 };
        let incoming = if deferred { vec![distribution(&new, 2)] } else { vec![] };
        let pre_root = f.root;
        let pre_congestion = f.state.congestion_info.clone();
        let result = f.apply(&incoming);
        let state = f.tries.new_trie_update(f.shard_uid, f.root);
        if deferred {
            assert_eq!(result.cold_contract_bytes, 0);
            assert_eq!(result.delayed_receipts_count, 1);
            assert!(result.outgoing_receipts.is_empty());
            assert_eq!(state.get(&code_key, AccessOptions::DEFAULT).unwrap(), Some(old.clone()));
            assert_eq!(
                state.get(&nonce_key, AccessOptions::DEFAULT).unwrap(),
                Some(1u64.to_le_bytes().to_vec())
            );
            assert_eq!(f.compilation_status(&new), None);
            assert_eq!(
                ShardsOutgoingReceiptBuffer::load(&state)
                    .unwrap()
                    .buffer_len(other_shard)
                    .unwrap_or(0),
                0,
                "deferred distribution must not buffer a forwarded receipt",
            );
        } else {
            assert_eq!(result.cold_contract_bytes, new.len() as u64);
            assert_eq!(result.delayed_receipts_count, 0);
            assert_eq!(state.get(&code_key, AccessOptions::DEFAULT).unwrap(), Some(new.clone()));
            assert_eq!(
                state.get(&nonce_key, AccessOptions::DEFAULT).unwrap(),
                Some(2u64.to_le_bytes().to_vec())
            );
            f.assert_cached(&new);
            assert_eq!(result.outgoing_receipts.len(), 1);
            let forwarded = assert_matches!(
                result.outgoing_receipts[0].versioned_receipt(),
                VersionedReceiptEnum::GlobalContractDistribution(data) => data
            );
            assert_eq!(forwarded.id(), &id);
            assert_eq!(forwarded.nonce(), 2);
            assert_eq!(forwarded.code().as_ref(), new.as_slice());
            assert_eq!(forwarded.target_shard(), other_shard);
            assert_eq!(forwarded.already_delivered_shards(), &[local_shard]);
        }

        // Both rollback and successful forwarding must replay from the recorded witness.
        f.state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
        let next_congestion = replace(&mut f.state.congestion_info, pre_congestion);
        let replay = f
            .runtime
            .apply(
                Trie::from_recorded_storage(result.proof.unwrap(), pre_root),
                &None,
                &f.state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &f.epochs,
                Default::default(),
            )
            .unwrap();
        assert_eq!(replay.state_root, result.state_root);
        assert_eq!(replay.cold_contract_bytes, result.cold_contract_bytes);
        assert_eq!(replay.outgoing_receipts, result.outgoing_receipts);
        assert_eq!(replay.delayed_receipts_count, result.delayed_receipts_count);
        f.state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
        f.state.congestion_info = next_congestion;
    }
}

#[test]
fn failed_receipt_conservatively_warms_unreachable_code() {
    let mut f = setup();
    let first = near_test_contracts::trivial_contract();
    let later = near_test_contracts::rs_contract();
    let id = GlobalContractIdentifier::CodeHash(hash(later));
    let installs = [f.receipt(0, vec![deploy(first)]), distribute(id.clone(), later)];
    f.install_cold(&installs);
    let receipt = f.receipt(0, vec![call("missing_method"), use_global(id), call("log_something")]);
    let result = f.apply(&[receipt]);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
    assert_eq!(result.cold_contract_bytes, first.len().checked_add(later.len()).unwrap() as u64);
    f.assert_cached(first);
    f.assert_cached(later);
}

#[test]
fn deployments_survive_rollback_and_count_every_code() {
    let mut f = setup();
    let first = near_test_contracts::trivial_contract();
    let second = near_test_contracts::rs_contract();
    let receipt = f.receipt(0, vec![deploy(first), deploy(second), call("missing_method")]);
    let result = f.apply(&[receipt]);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
    assert_eq!(result.cold_contract_bytes, first.len().checked_add(second.len()).unwrap() as u64);
    f.assert_cached(first);
    f.assert_cached(second);
    let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
    assert!(get_account(&state, &alice_account()).unwrap().unwrap().contract().is_none());
}

#[test]
fn global_distribution_and_compilation_errors_are_warm() {
    let mut f = setup();
    let invalid = b"not wasm";
    let distribution = distribute(GlobalContractIdentifier::CodeHash(hash(invalid)), invalid);
    assert_eq!(f.apply(&[distribution]).cold_contract_bytes, invalid.len() as u64);
    f.assert_cached(invalid);
    let receipt = f.receipt(
        0,
        vec![use_global(GlobalContractIdentifier::CodeHash(hash(invalid))), call("main")],
    );
    let result = f.apply(&[receipt]);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
    assert_eq!(result.cold_contract_bytes, 0);
}

#[test]
fn preflight_skips_loading_abort_but_still_admits_later_deployment() {
    let mut f = setup();
    let first = near_test_contracts::trivial_contract();
    let second = near_test_contracts::rs_contract();
    f.install_cold(&[f.receipt(0, vec![deploy(first)])]);
    let receipt =
        f.receipt(0, vec![Action::function_call("main", vec![], Gas::from_gas(1)), deploy(second)]);
    let result = f.apply(&[receipt]);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
    assert_eq!(result.cold_contract_bytes, second.len() as u64);
    assert_eq!(f.compilation_status(first), None);
    f.assert_cached(second);
}

#[test]
fn preflight_loading_affordability_controls_admission() {
    let code = budget_contracts()[0].clone();
    let config = setup().state.config;
    let costs = &config.wasm_config.ext_costs;
    let base = costs.gas_cost(ExtCosts::contract_loading_base);
    let bytes =
        costs.gas_cost(ExtCosts::contract_loading_bytes).checked_mul(code.len() as u64).unwrap();
    let loading = base.checked_add(bytes).unwrap();

    for global in [false, true] {
        for (method, gas, admitted) in [
            ("", Gas::from_teragas(30), false),
            ("main", Gas::from_gas(1), false),
            ("main", base, false),
            ("main", loading.checked_sub(Gas::from_gas(1)).unwrap(), false),
            ("main", loading, true),
        ] {
            let mut f = setup();
            let id = GlobalContractIdentifier::CodeHash(hash(&code));
            if global {
                f.install_cold(&[
                    distribute(id.clone(), &code),
                    f.receipt(0, vec![use_global(id)]),
                ]);
            } else {
                f.install_cold(&[f.receipt(0, vec![deploy(&code)])]);
            }
            // An aborting call must execute (and fail), not defer, even with no budget.
            Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk =
                if admitted { code.len() as u64 } else { 0 };
            let receipt = f.receipt(0, vec![Action::function_call(method, vec![], gas)]);
            let result = f.apply(&[receipt]);
            assert_eq!(result.outcomes.len(), 1);
            assert_eq!(result.delayed_receipts_count, 0);
            assert_eq!(result.cold_contract_bytes, if admitted { code.len() as u64 } else { 0 });
            if admitted {
                f.assert_cached(&code);
            } else {
                assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
                assert_eq!(f.compilation_status(&code), None);
            }
        }
    }
}

#[test]
fn receipt_compilation_budget_and_unconditional_deployment_charge_are_protocol_gated() {
    let mut f = setup();
    f.state.current_protocol_version -= 1;
    Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = 0;
    let [first, second, later] = budget_contracts();

    // Before activation, even a zero budget must not defer cold deployments or calls.
    let installs = [f.receipt(0, vec![deploy(&first)]), f.receipt(1, vec![deploy(&second)])];
    let result = f.apply(&installs);
    assert_eq!(result.outcomes.len(), 2);
    assert_eq!(result.delayed_receipts_count, 0);
    assert_eq!(result.cold_contract_bytes, 0);
    assert!(
        result
            .outcomes
            .iter()
            .all(|o| matches!(o.outcome.status, ExecutionStatus::SuccessValue(_)))
    );
    let calls = [f.receipt(0, vec![call("main")]), f.receipt(1, vec![call("main")])];
    let result = f.apply(&calls);
    assert_eq!(result.outcomes.len(), 2);
    assert_eq!(result.delayed_receipts_count, 0);
    assert_eq!(result.cold_contract_bytes, 0);
    assert!(
        result
            .outcomes
            .iter()
            .all(|o| matches!(o.outcome.status, ExecutionStatus::SuccessValue(_)))
    );

    // A deployment after a failed action retains the old behavior: no execution charge.
    let baseline = f.receipt(0, vec![call("missing_method")]);
    let with_deployment = f.receipt(0, vec![call("missing_method"), deploy(&later)]);
    let result = f.apply(&[baseline, with_deployment]);
    assert_eq!(result.outcomes.len(), 2);
    assert_eq!(result.delayed_receipts_count, 0);
    assert_eq!(result.cold_contract_bytes, 0);
    assert!(
        result.outcomes.iter().all(|o| matches!(o.outcome.status, ExecutionStatus::Failure(_)))
    );
    assert_eq!(result.outcomes[0].outcome.gas_burnt, result.outcomes[1].outcome.gas_burnt);
    for code in [&first, &second, &later] {
        assert_eq!(f.compilation_status(code), None);
    }
    let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
    assert_eq!(
        get_account(&state, &alice_account()).unwrap().unwrap().local_contract_hash(),
        Some(hash(&first)),
    );
}

#[test]
fn admitted_deployment_is_charged_when_an_earlier_action_fails() {
    let current = near_test_contracts::trivial_contract();
    let later = near_test_contracts::rs_contract();

    let mut baseline = setup();
    baseline.install_cold(&[baseline.receipt(0, vec![deploy(current)])]);
    let result = baseline.apply(&[baseline.receipt(0, vec![call("missing_method")])]);
    assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
    let baseline_gas = result.outcomes[0].outcome.gas_burnt;

    for warm in [false, true] {
        let mut with_deployment = setup();
        with_deployment.install_cold(&[with_deployment.receipt(0, vec![deploy(current)])]);
        if warm {
            let result = with_deployment.apply(&[with_deployment.receipt(1, vec![deploy(later)])]);
            assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
            with_deployment.assert_cached(later);
        }

        let deployment = deploy(later);
        let deployment_gas =
            exec_fee(&with_deployment.state.config, &deployment, &alice_account()).unwrap().gas;
        let receipt = with_deployment.receipt(0, vec![call("missing_method"), deployment]);
        let result = with_deployment.apply(&[receipt]);
        assert_matches!(result.outcomes[0].outcome.status, ExecutionStatus::Failure(_));
        assert_eq!(
            result.outcomes[0].outcome.gas_burnt,
            baseline_gas.checked_add(deployment_gas).unwrap()
        );
    }
}

#[test]
fn postponed_receipt_counts_only_when_data_arrives() {
    check_data_dependency(false, false);
}

#[test]
fn yielded_receipt_counts_only_when_resumed() {
    check_data_dependency(true, false);
}

#[test]
fn postponed_receipt_keeps_inputs_when_compilation_defers() {
    check_data_dependency(false, true);
}

#[test]
fn yielded_receipt_keeps_inputs_when_compilation_defers() {
    check_data_dependency(true, true);
}

fn check_data_dependency(yielded: bool, defer: bool) {
    let mut f = setup();
    let code = near_test_contracts::trivial_contract();
    let later = budget_contracts()[1].clone();
    let id = GlobalContractIdentifier::CodeHash(hash(&later));
    f.install_cold(&[f.receipt(0, vec![deploy(code)]), distribute(id.clone(), &later)]);
    if defer {
        Arc::make_mut(&mut f.state.config).max_cold_contract_bytes_per_chunk = later.len() as u64;
    }
    let data_id = hash(b"dependency");
    let action = ActionReceipt {
        signer_id: alice_account(),
        signer_public_key: f.signers[0].public_key(),
        gas_price: GAS_PRICE,
        output_data_receivers: vec![],
        input_data_ids: vec![data_id],
        actions: if defer {
            vec![call("main"), use_global(id), call("main")]
        } else {
            vec![call("main")]
        },
    };
    let receipt = Receipt::V0(ReceiptV0 {
        predecessor_id: alice_account(),
        receiver_id: alice_account(),
        receipt_id: hash(b"postponed"),
        receipt: if yielded {
            ReceiptEnum::PromiseYield(action)
        } else {
            ReceiptEnum::Action(action)
        },
    });
    assert_eq!(f.apply(&[receipt]).cold_contract_bytes, 0);
    assert_eq!(f.compilation_status(code), None);
    let data = DataReceipt { data_id, data: Some(vec![]) };
    let data = Receipt::V0(ReceiptV0 {
        predecessor_id: alice_account(),
        receiver_id: alice_account(),
        receipt_id: hash(b"data"),
        receipt: if yielded { ReceiptEnum::PromiseResume(data) } else { ReceiptEnum::Data(data) },
    });
    let result = f.apply(&[data]);
    assert_eq!(result.cold_contract_bytes, code.len() as u64);
    f.assert_cached(code);
    if defer {
        assert!(result.outcomes.is_empty());
        assert_eq!(result.delayed_receipts_count, 1);
        assert_eq!(f.compilation_status(&later), None);
        let retry = f.apply(&[]);
        assert_eq!(retry.cold_contract_bytes, later.len() as u64);
        assert_eq!(retry.delayed_receipts_count, 0);
        assert_eq!(retry.outcomes.len(), 1);
        assert_eq!(retry.outcomes[0].id, hash(b"postponed"));
        assert_matches!(retry.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
        f.assert_cached(&later);
        let state = f.tries.new_trie_update(ShardUId::single_shard(), f.root);
        assert!(get_received_data(&state, &alice_account(), data_id).unwrap().is_none());
    }
}
