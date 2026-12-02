use crate::cache_warming::{cache_keys_differ, spawn_lazy_cache_warming};
use crate::contract_code::RuntimeContractIdentifier;
use crate::contract_preparation::{
    ContractPreparation, prepare_contract_metadata, prepare_function_call,
};
use crate::ext::RuntimeContractExt;
use crate::metrics::{
    PIPELINING_ACTIONS_FOUND_PREPARED, PIPELINING_ACTIONS_MAIN_THREAD_WORKING_TIME,
    PIPELINING_ACTIONS_NOT_SUBMITTED, PIPELINING_ACTIONS_PREPARED_IN_MAIN_THREAD,
    PIPELINING_ACTIONS_SUBMITTED, PIPELINING_ACTIONS_TASK_DELAY_TIME,
    PIPELINING_ACTIONS_TASK_WORKING_TIME, PIPELINING_ACTIONS_WAITING_TIME,
};
use near_async::thread_pool::contract_compilation_pool;
use near_parameters::RuntimeConfig;
use near_parameters::vm::Config as VmConfig;
use near_primitives::account::{Account, AccountContract};
use near_primitives::action::{Action, FunctionCallAction, GlobalContractIdentifier};
use near_primitives::errors::StorageError;
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::{Receipt, ReceiptEnum};
use near_primitives::trie_key::TrieKey;
use near_primitives::types::{AccountId, ProtocolVersion, ShardId};
use near_store::contract::ContractStorage;
use near_store::trie::AccessOptions;
use near_store::{TrieUpdate, get_pure};
use near_vm_runner::logic::{ExecutionMode, PreparedContractGasCounter};
use near_vm_runner::{CompilePriority, ContractRuntimeCache, PreparedContract};
use parking_lot::{Condvar, Mutex};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Instant;

pub(crate) struct ReceiptPreparationPipeline {
    /// Mapping from a Receipt's ID to a parallel "task" to prepare the receipt's data.
    ///
    /// The task itself may be run in the current thread, a separate thread or forced in any other
    /// way.
    map: BTreeMap<PrepareTaskKey, Arc<PrepareTask>>,

    /// Best-effort cap on unique code bytes submitted to the pipeline during this chunk.
    /// This is local scheduling policy, not consensus admission.
    pipeline_submission_budget: PipelineSubmissionBudget,

    /// List of Receipt receiver IDs that must not be prepared for this chunk.
    ///
    /// This solves an issue wherein the pipelining implementation only has access to the committed
    /// storage (read: data as a result of applying the previous chunk,) and not the state that has
    /// been built up as a result of processing the current chunk. One notable thing that may have
    /// occurred there is a contract deployment. Once that happens, we can no longer get the
    /// "current" contract code for the account.
    ///
    /// However, even if we had access to the transaction of the current chunk and were able to
    /// access the new code, there's a risk of a race between when the deployment is executed
    /// and when a parallel preparation may occur, leading back to needing to hold prefetching of
    /// that account's contracts until the deployment is executed.
    ///
    /// As deployments are a relatively rare event, it is probably just fine to entirely disable
    /// pipelining for the account in question for that particular block. This field implements
    /// exactly that.
    ///
    /// In the future, however, it may make sense to either move the responsibility of executing
    /// deployment actions to this pipelining thingy OR, even better, modify the protocol such that
    /// contract deployments in block N only take effect in the block N+1 as that, among other
    /// things, would give the runtime more time to compile the contract.
    block_accounts: BTreeSet<AccountId>,

    /// List of global contract identifiers that must not be prepared in this chunk.
    /// This solves the same issue as `block_accounts` but for global contract deployments.
    block_global_contracts: HashSet<GlobalContractIdentifier>,

    /// The Runtime config for these pipelining  requests.
    config: Arc<RuntimeConfig>,

    /// If `Some`, the next epoch's `wasm_config` differs from `config.wasm_config`
    /// in ways that would invalidate the compiled-contract cache. For each function call
    /// receipt processed by this pipeline we additionally spawn a background compile
    /// under this config to pre-warm the on-disk cache.
    next_wasm_config: Option<Arc<VmConfig>>,

    /// The contract cache.
    contract_cache: Option<Box<dyn ContractRuntimeCache>>,

    /// Storage for WASM code.
    storage: ContractStorage,

    chain_id: String,

    /// Shard ID for metric labels, formatted at report time.
    shard_id: ShardId,

    /// Priority for compilations triggered by this pipeline's preparations.
    priority: CompilePriority,

    current_protocol_version: ProtocolVersion,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PreparationSubmission {
    Skipped,
    Submitted,
    BudgetBlocked,
}

#[derive(Default)]
struct PipelineSubmissionBudget {
    submitted_hashes: HashSet<CryptoHash>,
    submitted_bytes: u64,
    submission_limit: u64,
    // Stop on the first rejection, even if a later, smaller contract might fit.
    // This bounds budget-induced lookahead across all receipt queues in an apply.
    lookahead_stopped: bool,
}

impl PipelineSubmissionBudget {
    fn try_submit(&mut self, hash: CryptoHash, code_len: u64) -> bool {
        if self.lookahead_stopped {
            return false;
        }
        if self.submitted_hashes.contains(&hash) {
            return true;
        }
        if code_len > self.submission_limit.saturating_sub(self.submitted_bytes) {
            self.lookahead_stopped = true;
            return false;
        }
        self.submitted_hashes.insert(hash);
        self.submitted_bytes = self.submitted_bytes.saturating_add(code_len);
        true
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct PrepareTaskKey {
    receipt_id: CryptoHash,
    action_index: usize,
}

struct PrepareTask {
    status: Mutex<PrepareTaskStatus>,
    condvar: Condvar,
    created: Instant,
    /// Contract identifier the receiver resolved to at submit time.
    ///
    /// `get_contract` uses the task only for a call that resolves to the same
    /// identifier. Equal code hashes are not enough. The pool thread reads
    /// the code by hash as soon as the task is submitted. If the receiver
    /// switches within the chunk to another identifier, and a deploy later
    /// in the chunk puts the same bytes under it, the hashes match but the
    /// read ran before the deploy. A chunk validator has that code only from
    /// the deploy: `record_contract_call` announces no code that the
    /// pre-chunk trie lacks under the call's identifier. So on a validator
    /// whose compiled contract cache lacks the code, the read fails, and the
    /// failure is stored in the task. Rejecting the task prepares the call
    /// inline, after the deploy.
    identifier: RuntimeContractIdentifier,
}

enum PrepareTaskStatus {
    Pending,
    Working,
    Prepared(Box<dyn PreparedContract>),
    Finished,
}

impl ReceiptPreparationPipeline {
    /// `next_wasm_config` is expected to be `Some` only when its cache-key
    /// signature already differs from `config.wasm_config`
    pub(crate) fn new(
        config: Arc<RuntimeConfig>,
        next_wasm_config: Option<Arc<VmConfig>>,
        contract_cache: Option<Box<dyn ContractRuntimeCache>>,
        storage: ContractStorage,
        chain_id: String,
        shard_id: ShardId,
        priority: CompilePriority,
        current_protocol_version: ProtocolVersion,
    ) -> Self {
        debug_assert!(
            next_wasm_config.as_ref().is_none_or(|next| cache_keys_differ(
                Arc::clone(&config.wasm_config),
                Arc::clone(next)
            )),
            "next_wasm_config must differ from config.wasm_config; \
             caller should pass None when signatures match"
        );
        Self {
            map: Default::default(),
            block_accounts: Default::default(),
            block_global_contracts: Default::default(),
            pipeline_submission_budget: PipelineSubmissionBudget {
                // This local submission cap is separate from consensus
                // admission and we could choose a completely different number
                // here. But we use the same value as
                // `max_cold_contract_bytes_per_chunk` here, aiming for a
                // worst-case 1:2 ratio for used:unused pipeline work.
                // TODO(async-compilation): measure lookahead and tune the
                // number. especially since it includes hot contract code
                submission_limit: config.max_cold_contract_bytes_per_chunk,
                ..Default::default()
            },
            config,
            next_wasm_config,
            contract_cache,
            storage,
            chain_id,
            shard_id,
            priority,
            current_protocol_version,
        }
    }

    /// Submit a receipt to the "pipeline" for preparation of likely eventual execution.
    ///
    /// Note that not all receipts submitted here must be actually handled in some way. That said,
    /// while it is perfectly fine to not use the results of submitted work (e.g. because a
    /// applying a chunk ran out of gas or compute cost,) this work would eventually get lost, so
    /// for the most part it is best to submit work with limited look-ahead.
    ///
    /// Returns `Submitted` if pipelining acted on the receipt, including blocking an account
    /// whose code identity may change. `Skipped` allows lookahead to continue. `BudgetBlocked`
    /// stops all further speculative lookahead for this apply. Demand preparation is unaffected.
    ///
    /// This uses non-view gas accounting. View calls bypass this pipeline entirely.
    pub(crate) fn submit(
        &mut self,
        receipt: &Receipt,
        state_update: &TrieUpdate,
    ) -> PreparationSubmission {
        if self.lookahead_stopped() {
            return PreparationSubmission::BudgetBlocked;
        }
        let account_id = receipt.receiver_id();
        if self.block_accounts.contains(account_id) {
            return PreparationSubmission::Skipped;
        }
        let actions = match receipt.receipt() {
            ReceiptEnum::Action(a) | ReceiptEnum::PromiseYield(a) => &a.actions,
            ReceiptEnum::ActionV2(a) | ReceiptEnum::PromiseYieldV2(a) => &a.actions,
            ReceiptEnum::ActionV3(a) | ReceiptEnum::PromiseYieldV3(a) => &a.actions,
            ReceiptEnum::GlobalContractDistribution(global_contract_data) => {
                self.block_global_contracts.insert(global_contract_data.id().clone());
                return PreparationSubmission::Skipped;
            }
            ReceiptEnum::Data(_) | ReceiptEnum::PromiseResume(_) => {
                return PreparationSubmission::Skipped;
            }
        };
        let mut any_function_calls = false;
        let mut account = None;
        for (action_index, action) in actions.iter().enumerate() {
            let account_id = account_id.clone();
            match action {
                Action::DeployContract(_)
                | Action::UseGlobalContract(_)
                | Action::DeterministicStateInit(_)
                | Action::UniversalStateInit(_)
                | Action::CreateAccount(_)
                | Action::DeleteAccount(_) => {
                    // Any action that can change the account's executable-code identity within
                    // this chunk must block preparation for the receiver. Otherwise a later
                    // function call could be prepared against the account's current contract
                    // and then executed under a freshly created or recreated account with
                    // different (or no) code.
                    //
                    // FIXME: instead of blocking these accounts, move the handling of
                    // code-identity-changing actions into here, so that the necessary data
                    // dependencies can be established.
                    self.block_accounts.insert(account_id);
                    return PreparationSubmission::Submitted;
                }
                Action::FunctionCall(function_call) => {
                    let account = if let Some(account) = &account {
                        account
                    } else {
                        let key = TrieKey::Account { account_id: account_id.clone() };
                        let Ok(Some(receiver)) = get_pure::<Account>(state_update, &key) else {
                            // Most likely reason this can happen is because the receipt is for
                            // an account that does not yet exist. This is a routine occurrence
                            // as accounts are created by sending some NEAR to a name that's
                            // about to be created.
                            continue;
                        };
                        account.insert(receiver)
                    };
                    // Check if the account's global contract has been blocked
                    // in this chunk (due to a global contract deployment).
                    match account.contract().as_ref() {
                        AccountContract::None => continue,
                        AccountContract::Global(h) => {
                            if self
                                .block_global_contracts
                                .contains(&GlobalContractIdentifier::CodeHash(*h))
                            {
                                continue;
                            }
                        }
                        AccountContract::GlobalByAccount(id) => {
                            if self
                                .block_global_contracts
                                .contains(&GlobalContractIdentifier::AccountId(id.clone()))
                            {
                                continue;
                            }
                        }
                        AccountContract::Local(_) => {}
                    }
                    let key = PrepareTaskKey { receipt_id: receipt.get_hash(), action_index };
                    if self.map.contains_key(&key) {
                        continue;
                    }
                    let Ok(ContractPreparation::Ready { contract: code_ext, gas_counter }) = self
                        .prepare_contract_metadata(
                            &account_id,
                            account,
                            state_update,
                            function_call,
                            AccessOptions::NO_SIDE_EFFECTS,
                            self.current_protocol_version,
                        )
                    else {
                        // Storage failures and early aborts are handled by demand preparation.
                        continue;
                    };
                    // Reuse successfully prepared metadata for optional next-epoch warming.
                    // Loading-gas affordability filters scheduling, warming itself is not
                    // charged to the receipt and does not affect its execution outcome.
                    // Warming does not need the code length, which a chunk
                    // validator that tracks no shard may be unable to look up.
                    if let (Some(next_config), Some(cache_for_warming)) =
                        (self.next_wasm_config.as_ref(), self.contract_cache.as_ref())
                    {
                        spawn_lazy_cache_warming(
                            self.storage.clone(),
                            code_ext.identifier.clone(),
                            Arc::clone(next_config),
                            cache_for_warming.handle(),
                        );
                    }
                    let Ok(code_len) = code_ext.identifier.resolve_code_len(
                        state_update,
                        AccessOptions::NO_SIDE_EFFECTS,
                        &self.chain_id,
                        self.current_protocol_version,
                    ) else {
                        // Demand preparation handles storage failures.
                        continue;
                    };
                    // Count all submitted code conservatively, even local cache hits. Never
                    // refund completed work or mutate consensus admission during lookahead.
                    if !self
                        .pipeline_submission_budget
                        .try_submit(code_ext.identifier.hash(), code_len.unwrap_or(0))
                    {
                        return PreparationSubmission::BudgetBlocked;
                    }
                    let config = Arc::clone(&self.config.wasm_config);
                    let cache = self.contract_cache.as_ref().map(|c| c.handle());
                    let method_name = function_call.method_name.clone();
                    let status = Mutex::new(PrepareTaskStatus::Pending);
                    let created = Instant::now();
                    let task = Arc::new(PrepareTask {
                        status,
                        condvar: Condvar::new(),
                        created,
                        identifier: code_ext.identifier.clone(),
                    });
                    self.map.insert(key, Arc::clone(&task));
                    PIPELINING_ACTIONS_SUBMITTED.inc_by(1);
                    let shard_id = self.shard_id;
                    let priority = self.priority;
                    contract_compilation_pool().spawn_boxed(Box::new(move || {
                        {
                            // Only claim a task nobody has started. Overwriting any other status
                            // would lose a result or a wakeup of the thread waiting for it.
                            let mut status = task.status.lock();
                            let PrepareTaskStatus::Pending = *status else {
                                return;
                            };
                            *status = PrepareTaskStatus::Working;
                        }
                        PIPELINING_ACTIONS_TASK_DELAY_TIME
                            .inc_by(task.created.elapsed().as_secs_f64());
                        let start = Instant::now();
                        let contract = prepare_function_call(
                            &code_ext,
                            cache.as_deref(),
                            config,
                            gas_counter,
                            &method_name,
                            priority,
                        );
                        near_vm_runner::report_metrics(shard_id, "pipelining");
                        let mut status = task.status.lock();
                        *status = PrepareTaskStatus::Prepared(contract);
                        PIPELINING_ACTIONS_TASK_WORKING_TIME.inc_by(start.elapsed().as_secs_f64());
                        task.condvar.notify_all();
                    }));
                    any_function_calls = true;
                }
                // No need to handle this receipt as it only generates other new receipts.
                Action::Delegate(_) | Action::DelegateV2(_) => {}
                // No handling for these.
                Action::Transfer(_)
                | Action::Stake(_)
                | Action::AddKey(_)
                | Action::DeleteKey(_)
                | Action::DeployGlobalContract(_)
                | Action::TransferToGasKey(_)
                | Action::WithdrawFromGasKey(_) => {}
            }
        }
        if any_function_calls {
            PreparationSubmission::Submitted
        } else {
            PreparationSubmission::Skipped
        }
    }

    pub(crate) fn lookahead_stopped(&self) -> bool {
        self.pipeline_submission_budget.lookahead_stopped
    }

    /// Prepare contract metadata using this pipeline's configuration and storage.
    pub(crate) fn prepare_contract_metadata(
        &self,
        account_id: &AccountId,
        account: &Account,
        state_update: &TrieUpdate,
        function_call: &FunctionCallAction,
        access: AccessOptions,
        protocol_version: ProtocolVersion,
    ) -> Result<ContractPreparation, StorageError> {
        prepare_contract_metadata(
            &self.config,
            &self.storage,
            &self.chain_id,
            account_id,
            account,
            state_update,
            &function_call.method_name,
            function_call.gas,
            // TODO(ecc): Make speculative preparation work for ECC
            &ExecutionMode::Internal,
            access,
            protocol_version,
        )
    }

    /// Obtain the prepared contract for the provided receipt.
    ///
    /// If the contract is currently being prepared this function will block waiting for the
    /// preparation to complete.
    ///
    /// If the preparation hasn't been started yet (either because it hasn't been scheduled for any
    /// reason, or because the pipeline didn't make it in time), this function will prepare the
    /// contract in the calling thread.
    pub(crate) fn get_contract(
        &self,
        receipt: &Receipt,
        code_ext: RuntimeContractExt,
        gas_counter: Box<PreparedContractGasCounter>,
        action_index: usize,
    ) -> Box<dyn PreparedContract> {
        let account_id = receipt.receiver_id();
        let action = match receipt.receipt() {
            ReceiptEnum::Action(r) | ReceiptEnum::PromiseYield(r) => r
                .actions
                .get(action_index)
                .expect("indexing receipt actions by an action_index failed!"),
            ReceiptEnum::ActionV2(r) | ReceiptEnum::PromiseYieldV2(r) => r
                .actions
                .get(action_index)
                .expect("indexing receipt actions by an action_index failed!"),
            ReceiptEnum::ActionV3(r) | ReceiptEnum::PromiseYieldV3(r) => r
                .actions
                .get(action_index)
                .expect("indexing receipt actions by an action_index failed!"),
            ReceiptEnum::GlobalContractDistribution(_)
            | ReceiptEnum::Data(_)
            | ReceiptEnum::PromiseResume(_) => {
                panic!("attempting to get_contract with a non-action receipt!?")
            }
        };
        let Action::FunctionCall(function_call) = action else {
            panic!("referenced receipt action is not a function call!");
        };
        let key = PrepareTaskKey { receipt_id: receipt.get_hash(), action_index };
        // The receipt hash and action index already identify the prepaid gas budget.
        // The caller handles early aborts, including absent code, before this path.
        let Some(task) = self.map.get(&key).filter(|t| t.identifier == code_ext.identifier) else {
            let start = Instant::now();
            if !self.block_accounts.contains(account_id) {
                tracing::debug!(
                    target: "runtime::pipelining",
                    message="function call task was not submitted for preparation",
                    receipt=%receipt.get_hash(),
                    action_index,
                );
            }
            let result = prepare_function_call(
                &code_ext,
                self.contract_cache.as_deref(),
                Arc::clone(&self.config.wasm_config),
                gas_counter,
                &function_call.method_name,
                self.priority,
            );
            near_vm_runner::report_metrics(self.shard_id, "pipelining");
            PIPELINING_ACTIONS_NOT_SUBMITTED.inc_by(1);
            PIPELINING_ACTIONS_MAIN_THREAD_WORKING_TIME.inc_by(start.elapsed().as_secs_f64());
            return result;
        };
        let mut status_guard = task.status.lock();
        loop {
            let current = std::mem::replace(&mut *status_guard, PrepareTaskStatus::Working);
            match current {
                PrepareTaskStatus::Pending => {
                    *status_guard = PrepareTaskStatus::Finished;
                    drop(status_guard);
                    PIPELINING_ACTIONS_TASK_DELAY_TIME.inc_by(task.created.elapsed().as_secs_f64());
                    let start = Instant::now();
                    tracing::trace!(
                        target: "runtime::pipelining",
                        message="function call preparation on the main thread",
                        receipt=%receipt.get_hash(),
                        action_index
                    );
                    let cache = self.contract_cache.as_ref().map(|c| c.handle());
                    let method_name = function_call.method_name.clone();
                    let contract = prepare_function_call(
                        &code_ext,
                        cache.as_deref(),
                        Arc::clone(&self.config.wasm_config),
                        gas_counter,
                        &method_name,
                        self.priority,
                    );
                    near_vm_runner::report_metrics(self.shard_id, "pipelining");
                    PIPELINING_ACTIONS_PREPARED_IN_MAIN_THREAD.inc_by(1);
                    PIPELINING_ACTIONS_MAIN_THREAD_WORKING_TIME
                        .inc_by(start.elapsed().as_secs_f64());
                    return contract;
                }
                PrepareTaskStatus::Working => {
                    let start = Instant::now();
                    task.condvar.wait(&mut status_guard);
                    PIPELINING_ACTIONS_WAITING_TIME.inc_by(start.elapsed().as_secs_f64());
                    continue;
                }
                PrepareTaskStatus::Prepared(c) => {
                    PIPELINING_ACTIONS_FOUND_PREPARED.inc_by(1);
                    *status_guard = PrepareTaskStatus::Finished;
                    return c;
                }
                PrepareTaskStatus::Finished => {
                    *status_guard = PrepareTaskStatus::Finished;
                    panic!("attempting to get_contract that has already been taken");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::PipelineSubmissionBudget;
    use near_primitives::hash::CryptoHash;

    #[test]
    fn pipeline_submission_budget_counts_unique_code_and_rejects_without_reserving() {
        let mut budget = PipelineSubmissionBudget { submission_limit: 10, ..Default::default() };
        let first = CryptoHash([1; 32]);
        let second = CryptoHash([2; 32]);
        let third = CryptoHash([3; 32]);
        assert!(budget.try_submit(first, 6), "first receipt must be admitted");
        assert!(budget.try_submit(first, 6), "duplicate admission should not be rejected");
        assert!(!budget.try_submit(second, 5), "breached budget must be rejected");
        assert_eq!(budget.submitted_bytes, 6);
        assert!(!budget.submitted_hashes.contains(&second));
        assert!(!budget.try_submit(third, 4), "lookahead must remain stopped after rejection");
        assert_eq!(budget.submitted_bytes, 6);
        assert!(!budget.try_submit(first, 6), "duplicates after rejection must be denied");
        assert!(!budget.try_submit(second, 5), "later submissions must remain rejected");
        assert!(budget.lookahead_stopped);
    }

    #[test]
    fn pipeline_submission_budget_handles_zero_and_max_limits() {
        let first = CryptoHash([1; 32]);
        let second = CryptoHash([2; 32]);
        let mut budget = PipelineSubmissionBudget::default();
        assert!(!budget.try_submit(first, 1));
        assert!(!budget.try_submit(second, 0));

        let mut budget =
            PipelineSubmissionBudget { submission_limit: u64::MAX, ..Default::default() };
        assert!(budget.try_submit(first, u64::MAX));
        assert!(!budget.try_submit(second, 1));
        assert_eq!(budget.submitted_bytes, u64::MAX);
    }
}
