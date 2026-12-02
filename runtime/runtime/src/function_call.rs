use crate::config::safe_add_compute;
use crate::contract_code::RuntimeContractIdentifier;
use crate::contract_compilation_status::contract_compilation_is_admitted;
use crate::contract_preparation::ContractPreparation;
use crate::ext::{ExternalError, RuntimeExt};
use crate::pipelining::ReceiptPreparationPipeline;
use crate::receipt_manager::ReceiptManager;
use crate::{ActionResult, ApplyState, metrics, read_key_before_write, safe_add_balance};
use near_parameters::RuntimeConfig;
use near_primitives::account::Account;
use near_primitives::apply::ApplyChunkReason;
use near_primitives::errors::{ActionError, ActionErrorKind, RuntimeError};
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::{
    AuthorizationContext, DataReceipt, Receipt, ReceiptEnum, ReceiptV0, VersionedActionReceipt,
};
use near_primitives::transaction::FunctionCallAction;
use near_primitives::trie_key::{SmallKeyVec, TrieKey};
use near_primitives::types::{AccountId, Balance, EpochInfoProvider};
use near_primitives::version::ProtocolFeature;
use near_store::trie::AccessOptions;
use near_store::{
    KeyLookupMode, MissingTrieValue, MissingTrieValueContext, StorageError, TrieUpdate,
    enqueue_promise_yield_timeout, get_promise_yield_indices, set_promise_yield_indices,
};
use near_vm_runner::PreparedContract;
use near_vm_runner::logic::errors::{
    CompilationError, FunctionCallError, InconsistentStateError, VMRunnerError,
};
use near_vm_runner::logic::types::PromiseResult;
use near_vm_runner::logic::{ExecutionMode, VMContext, VMOutcome};
use std::borrow::Cow;
use std::rc::Rc;
use std::sync::Arc;

/// Who signs and pays for the receipts a contract run creates.
pub(crate) struct NewReceiptSigner<'a> {
    pub signer_id: &'a AccountId,
    pub authorization_context: Cow<'a, AuthorizationContext>,
    pub gas_price: Balance,
}

/// Turns the promises of a successful contract run into receipts without ids.
pub(crate) fn new_receipts(
    state_update: &mut TrieUpdate,
    apply_state: &ApplyState,
    account_id: &AccountId,
    receipt_manager: ReceiptManager,
    signer: &NewReceiptSigner,
) -> Result<Vec<Receipt>, StorageError> {
    let config = &apply_state.config;
    // Fetch metadata for PromiseYield timeout queue
    let mut promise_yield_indices = get_promise_yield_indices(state_update)?;
    let initial_promise_yield_indices = promise_yield_indices.clone();

    let read_queue_keys_before_push =
        ProtocolFeature::ReadQueueKeysBeforePush.enabled(apply_state.current_protocol_version);
    let mut new_receipts = receipt_manager
        .action_receipts
        .into_iter()
        .map(|receipt| {
            // If the newly created receipt is a PromiseYield, enqueue a timeout for it
            if receipt.is_promise_yield {
                if read_queue_keys_before_push {
                    read_key_before_write(
                        state_update,
                        &TrieKey::PromiseYieldTimeout {
                            index: promise_yield_indices.next_available_index,
                        },
                    )?;
                }
                enqueue_promise_yield_timeout(
                    state_update,
                    &mut promise_yield_indices,
                    account_id.clone(),
                    receipt.input_data_ids[0],
                    apply_state.block_height
                        + config.wasm_config.limit_config.yield_timeout_length_in_blocks,
                );
            }

            let authorization_context = signer.authorization_context.as_ref().clone();
            let new_receipt = ReceiptEnum::new_action_receipt_from_promise(
                apply_state.current_protocol_version,
                signer.signer_id.clone(),
                receipt.refund_to,
                authorization_context,
                signer.gas_price,
                receipt.output_data_receivers,
                receipt.input_data_ids,
                receipt.actions,
                receipt.is_promise_yield,
            );

            Ok(Receipt::V0(ReceiptV0 {
                predecessor_id: account_id.clone(),
                receiver_id: receipt.receiver_id,
                // The caller sets the actual receipt ID: apply_action_receipt in its
                // "Generating receipt IDs" section, or set_ecc_receipt_ids for an external call
                receipt_id: CryptoHash::default(),
                receipt: new_receipt,
            }))
        })
        .collect::<Result<Vec<_>, StorageError>>()?;

    // Create data receipts for resumed yields
    new_receipts.extend(receipt_manager.data_receipts.into_iter().map(|receipt| {
        let new_data_receipt = DataReceipt { data_id: receipt.data_id, data: receipt.data };

        Receipt::V0(ReceiptV0 {
            predecessor_id: account_id.clone(),
            receiver_id: account_id.clone(),
            // The caller sets the actual receipt ID: apply_action_receipt in its
            // "Generating receipt IDs" section, or set_ecc_receipt_ids for an external call
            receipt_id: CryptoHash::default(),
            receipt: if receipt.is_promise_resume {
                ReceiptEnum::PromiseResume(new_data_receipt)
            } else {
                ReceiptEnum::Data(new_data_receipt)
            },
        })
    }));

    // Commit metadata for yielded promises queue
    if promise_yield_indices != initial_promise_yield_indices {
        set_promise_yield_indices(state_update, &promise_yield_indices);
    }
    Ok(new_receipts)
}

pub(crate) fn action_function_call(
    state_update: &mut TrieUpdate,
    apply_state: &ApplyState,
    account: &mut Account,
    receipt: &Receipt,
    action_receipt: &VersionedActionReceipt,
    promise_results: Arc<[near_vm_runner::logic::types::PromiseResult]>,
    result: &mut ActionResult,
    account_id: &AccountId,
    function_call: &FunctionCallAction,
    action_hash: &CryptoHash,
    config: &RuntimeConfig,
    is_last_action: bool,
    epoch_info_provider: &dyn EpochInfoProvider,
    preparation: ContractPreparation,
    preparation_pipeline: &ReceiptPreparationPipeline,
    action_index: usize,
    storage_proof_size_before_receipt: Option<usize>,
) -> Result<(), RuntimeError> {
    if account.amount().checked_add(function_call.deposit).is_none() {
        return Err(StorageError::StorageInconsistentState(
            "Account balance integer overflow during function call deposit".to_string(),
        )
        .into());
    }

    let mut receipt_manager = ReceiptManager::default();
    let mut runtime_ext = RuntimeExt::new(
        state_update,
        &mut receipt_manager,
        account_id.clone(),
        account.clone(),
        *action_hash,
        apply_state.epoch_id,
        apply_state.block_height,
        epoch_info_provider,
        apply_state.current_protocol_version,
        Arc::clone(&apply_state.trie_access_tracker_state),
        storage_proof_size_before_receipt,
    );
    let context = function_call_context(
        apply_state,
        &runtime_ext,
        receipt.predecessor_id(),
        action_receipt,
        promise_results,
        function_call,
        action_hash,
        is_last_action,
        ExecutionMode::Internal,
    );

    // Witness-size tests expect garbage injection to work even when contract preparation aborts.
    #[cfg(feature = "test_features")]
    apply_recorded_storage_garbage(function_call, runtime_ext.trie_update);

    let outcome = match preparation {
        ContractPreparation::Ready { contract: code_ext, gas_counter } => {
            let contract_id = code_ext.identifier.clone();
            record_contract_call(runtime_ext.trie_update, &contract_id, &apply_state.apply_reason)?;
            if ProtocolFeature::ContractCompilationStatus
                .enabled(apply_state.current_protocol_version)
            {
                // Action-receipt preflight made the admission decision.
                // Execution only verifies that the contract was admitted or already cached.
                if contract_id
                    .resolve_code_len(
                        runtime_ext.trie_update,
                        AccessOptions::DEFAULT,
                        &epoch_info_provider.chain_id(),
                        apply_state.current_protocol_version,
                    )?
                    .is_some()
                {
                    assert!(
                        contract_compilation_is_admitted(
                            runtime_ext.trie_update,
                            apply_state,
                            contract_id.hash(),
                        )?,
                        "receipt preflight missed a function call contract"
                    );
                }
            }

            let contract =
                preparation_pipeline.get_contract(receipt, code_ext, gas_counter, action_index);
            execute_function_call(
                contract,
                &contract_id,
                apply_state,
                &mut runtime_ext,
                &context,
                config,
            )?
        }
        ContractPreparation::Aborted(abort) => {
            abort.into_outcome(&context, Arc::clone(&config.wasm_config))
        }
    };

    match &outcome.aborted {
        None => {
            metrics::FUNCTION_CALL_PROCESSED.with_label_values(&["ok"]).inc();
        }
        Some(err) => {
            metrics::FUNCTION_CALL_PROCESSED.with_label_values::<&str>(&[err.into()]).inc();
        }
    }

    let execution_succeeded = outcome.aborted.is_none();
    if let Some(err) = outcome.aborted {
        // collect metrics for failed function calls
        metrics::FUNCTION_CALL_PROCESSED_FUNCTION_CALL_ERRORS
            .with_label_values::<&str>(&[(&err).into()])
            .inc();
        match &err {
            FunctionCallError::CompilationError(err) => {
                metrics::FUNCTION_CALL_PROCESSED_COMPILATION_ERRORS
                    .with_label_values::<&str>(&[err.into()])
                    .inc();
            }
            FunctionCallError::LinkError { .. } => {
                metrics::FUNCTION_CALL_PROCESSED_LINK_ERRORS.inc();
            }
            FunctionCallError::LoadingError { .. } => {
                metrics::FUNCTION_CALL_PROCESSED_LOADING_ERRORS.inc();
            }
            FunctionCallError::MethodResolveError(err) => {
                metrics::FUNCTION_CALL_PROCESSED_METHOD_RESOLVE_ERRORS
                    .with_label_values::<&str>(&[err.into()])
                    .inc();
            }
            FunctionCallError::WasmTrap(inner_err) => {
                metrics::FUNCTION_CALL_PROCESSED_WASM_TRAP_ERRORS
                    .with_label_values::<&str>(&[inner_err.into()])
                    .inc();
            }
            FunctionCallError::HostError(inner_err) => {
                metrics::FUNCTION_CALL_PROCESSED_HOST_ERRORS
                    .with_label_values::<&str>(&[inner_err.into()])
                    .inc();
            }
        }
        // Update action result with the abort error converted to the
        // transaction runtime's format of errors.
        let action_err: ActionError =
            ActionErrorKind::FunctionCallError(crate::conversions::Convert::convert(err)).into();
        result.result = Err(action_err);
    }
    result.gas_burnt = result.gas_burnt.checked_add_result(outcome.burnt_gas)?;
    result.gas_burnt_for_function_call =
        result.gas_burnt_for_function_call.checked_add_result(outcome.burnt_gas)?;
    // Runtime in `generate_refund_receipts` takes care of using proper value for refunds.
    // It uses `gas_used` for success and `gas_burnt` for failures. So it's not an issue to
    // return a real `gas_used` instead of the `gas_burnt` into `ActionResult` even for
    // `FunctionCall`s error.
    result.gas_used = result.gas_used.checked_add_result(outcome.used_gas)?;
    result.compute_usage = safe_add_compute(result.compute_usage, outcome.compute_usage)?;
    result.logs.extend(outcome.logs);
    result.profile.merge(&outcome.profile);
    if execution_succeeded {
        let signer = NewReceiptSigner {
            signer_id: action_receipt.signer_id(),
            authorization_context: action_receipt.authorization_context(),
            gas_price: action_receipt.gas_price(),
        };
        let new_receipts =
            new_receipts(state_update, apply_state, account_id, receipt_manager, &signer)?;
        account.set_amount(outcome.balance);
        account.set_storage_usage(outcome.storage_usage);
        result.subsidized_amount =
            safe_add_balance(result.subsidized_amount, outcome.subsidized_amount)?;
        result.result = Ok(outcome.return_data);
        result.new_receipts.extend(new_receipts);
    }

    Ok(())
}

/// Build the context shared by ready execution and early-abort finalization.
pub(crate) fn function_call_context(
    apply_state: &ApplyState,
    runtime_ext: &RuntimeExt,
    predecessor_id: &AccountId,
    action_receipt: &VersionedActionReceipt,
    promise_results: Arc<[PromiseResult]>,
    function_call: &FunctionCallAction,
    action_hash: &CryptoHash,
    is_last_action: bool,
    execution_mode: ExecutionMode,
) -> VMContext {
    // Output data receipts are ignored if the function call is not the last action in the batch.
    let output_data_receivers: Vec<_> = if is_last_action {
        action_receipt.output_data_receivers().iter().map(|r| r.receiver_id.clone()).collect()
    } else {
        vec![]
    };
    let random_seed =
        near_primitives::utils::create_random_seed(*action_hash, apply_state.random_seed);
    VMContext {
        current_account_id: runtime_ext.account_id().clone(),
        signer_account_id: action_receipt.signer_id().clone(),
        signer_account_pk: action_receipt.signer_public_key().map(|signer_public_key| {
            borsh::to_vec(signer_public_key).expect("Failed to serialize")
        }),
        predecessor_account_id: predecessor_id.clone(),
        refund_to_account_id: action_receipt.refund_to().as_ref().unwrap_or(predecessor_id).clone(),
        input: Rc::from(function_call.args.clone()),
        promise_results,
        block_height: apply_state.block_height,
        block_timestamp: apply_state.block_timestamp,
        epoch_height: apply_state.epoch_height,
        account_balance: runtime_ext.account().amount(),
        account_locked_balance: runtime_ext.account().locked(),
        storage_usage: runtime_ext.account().storage_usage(),
        account_contract: runtime_ext.account().contract().into_owned(),
        attached_deposit: function_call.deposit,
        prepaid_gas: function_call.gas,
        random_seed,
        execution_mode,
        output_data_receivers,
    }
}

/// Runs given function call with given context / apply state.
pub(crate) fn execute_function_call(
    contract: Box<dyn PreparedContract>,
    contract_id: &RuntimeContractIdentifier,
    apply_state: &ApplyState,
    runtime_ext: &mut RuntimeExt,
    context: &VMContext,
    config: &RuntimeConfig,
) -> Result<VMOutcome, RuntimeError> {
    let account_id = runtime_ext.account_id().clone();
    tracing::debug!(target: "runtime", %account_id, "calling the contract");
    near_vm_runner::reset_metrics();
    let result = near_vm_runner::run(contract, runtime_ext, context, Arc::clone(&config.fees));
    near_vm_runner::report_metrics(apply_state.shard_id, &apply_state.apply_reason.to_string());

    // Most VM runner errors translate to `RuntimeError` and propagate to the
    // caller. Unknown compilation errors panic on the state-transition path so
    // a validator cannot commit a potentially nondeterministic result. View
    // calls instead return an aborted outcome because they do not change state.
    // User-code errors are stored in `outcome.aborted` and do not reach these
    // match arms.
    //
    // TODO(spice): check this behavior is still acceptable.
    let mut outcome = match result {
        Err(VMRunnerError::ContractCodeNotPresent) => {
            if config.wasm_config.fix_contract_loading_cost {
                // Legitimate absence was handled at the runtime metadata boundary.
                // Reaching the VM with no source body now means storage/witness
                // incompleteness, not a deterministic contract failure.
                debug_assert!(
                    apply_state.apply_reason != ApplyChunkReason::UpdateTrackedShard,
                    "inconsistent state: contract code is missing from the trie, but metadata exists"
                );
                return Err(StorageError::MissingTrieValue(MissingTrieValue {
                    context: MissingTrieValueContext::TrieMemoryPartialStorage,
                    hash: contract_id.hash(),
                })
                .into());
            }
            // Legacy handling of `ContractCodeNotPresent`.
            // TODO: remove it when versions before `fix_contract_loading_cost`
            // are no longer supported.
            let error = FunctionCallError::CompilationError(CompilationError::CodeDoesNotExist {
                account_id: account_id.as_str().into(),
            });
            if ProtocolFeature::FailCallToMissingGlobalContract
                .enabled(apply_state.current_protocol_version)
                && global_contract_is_missing(runtime_ext.trie_update, contract_id)?
            {
                // The account points at a global contract that was never deployed
                // on this chain. ETH implicit accounts get their wallet contract
                // hash hardcoded at creation without an existence check, so this
                // is a legitimate state rather than an inconsistency. The lookup
                // above is recorded in the state witness, so chunk validators see
                // the same proof of absence and reach the same outcome.
                return Ok(VMOutcome::nop_outcome(error));
            }
            if runtime_ext.account().contract().is_some() {
                debug_assert!(
                    apply_state.apply_reason != ApplyChunkReason::UpdateTrackedShard,
                    "inconsistent state: contract code is missing from the trie, but the account has a non-empty contract"
                );

                // A missing body for an account that commits to a code hash is
                // witness incompleteness, not an execution result. Fail like any
                // other missing witness value rather than treating it as no-op.
                if apply_state.apply_reason == ApplyChunkReason::ValidateChunkStateWitness {
                    return Err(StorageError::MissingTrieValue(MissingTrieValue {
                        context: MissingTrieValueContext::TrieMemoryPartialStorage,
                        hash: contract_id.hash(),
                    })
                    .into());
                }
            }
            return Ok(VMOutcome::nop_outcome(error));
        }
        Err(VMRunnerError::ExternalError(any_err)) => {
            let err: ExternalError =
                any_err.downcast().expect("Downcasting AnyError should not fail");
            return Err(match err {
                ExternalError::StorageError(err) => err.into(),
                ExternalError::ValidatorError(err) => RuntimeError::ValidatorError(err),
            });
        }
        Err(VMRunnerError::InconsistentStateError(
            err @ InconsistentStateError::IntegerOverflow,
        )) => return Err(StorageError::StorageInconsistentState(err.to_string()).into()),
        Err(VMRunnerError::CacheError(err)) => {
            metrics::FUNCTION_CALL_PROCESSED_CACHE_ERRORS
                .with_label_values::<&str>(&[(&err).into()])
                .inc();
            return Err(StorageError::StorageInconsistentState(err.to_string()).into());
        }
        Err(VMRunnerError::LoadingError(msg)) => {
            return Ok(VMOutcome::nop_outcome(FunctionCallError::LoadingError { msg }));
        }
        Err(VMRunnerError::Nondeterministic(msg)) => {
            panic!("Contract runner returned non-deterministic error '{}', aborting", msg)
        }
        Err(VMRunnerError::WasmUnknownError { debug_message }) => {
            panic!("Wasmer returned unknown message: {}", debug_message)
        }
        Err(VMRunnerError::WasmCompilationUnknownError { debug_message }) => {
            // A view call of the external call method runs as an external call, not in view mode.
            let is_view =
                context.is_view() || apply_state.apply_reason == ApplyChunkReason::ViewTrackedShard;
            if !is_view {
                // Internal and external calls change state. Do not commit a
                // potentially nondeterministic error on chain.
                panic!("wasm compilation unknown error: {debug_message}");
            } else {
                // A view call does not change state, so returning the local
                // compilation failure is safe and avoids crashing the node.
                return Ok(VMOutcome::nop_outcome(FunctionCallError::CompilationError(
                    CompilationError::WasmtimeCompileError { msg: debug_message },
                )));
            }
        }
        Ok(r) => r,
    };

    match context.execution_mode {
        ExecutionMode::Internal => {
            let unused_gas = context.prepaid_gas.saturating_sub(outcome.used_gas);
            let distributed = runtime_ext.receipt_manager.distribute_gas(unused_gas)?;
            outcome.used_gas = outcome.used_gas.checked_add_result(distributed)?;
        }
        // An external call has no prepaid gas to distribute: promises get
        // exactly the gas they were created with, which the contract pays for
        // after the run. Gas weights have no effect.
        ExecutionMode::External { .. } => {}
        // View calls cannot create promises.
        ExecutionMode::View(_) => {}
    }

    Ok(outcome)
}

/// Records an access to the contract code due to a function call.
///
/// Marks the code as recently used in the contract code cache, whatever the
/// apply reason.
///
/// For local and global contracts, verifies the contract exists in the trie
/// and records its code hash for distribution to validators. Built-in wallet
/// contracts and absent contracts are skipped.
pub(crate) fn record_contract_call(
    state_update: &TrieUpdate,
    contract_id: &RuntimeContractIdentifier,
    apply_reason: &ApplyChunkReason,
) -> Result<(), StorageError> {
    if contract_id.hash() != CryptoHash::default() {
        state_update.contract_storage().touch(contract_id.hash());
    }

    // Recording is only needed for distributing contracts to validators when
    // updating the tracked shard.
    if *apply_reason != ApplyChunkReason::UpdateTrackedShard {
        return Ok(());
    }

    let (code_hash, trie_key) = match contract_id {
        RuntimeContractIdentifier::None => {
            return Ok(());
        }
        RuntimeContractIdentifier::AccountLocal { code_hash, account_id } => {
            (*code_hash, TrieKey::ContractCode { account_id: account_id.clone() })
        }
        RuntimeContractIdentifier::Global { code_hash, identifier } => {
            (*code_hash, TrieKey::GlobalContractCode { identifier: identifier.clone().into() })
        }
    };

    // Only record the call if the trie contains the contract (with the given hash).
    // This avoids recording contracts that do not exist or are newly-deployed.
    // The lookup has no side effects (not charging gas or recording trie nodes).
    let mut key = SmallKeyVec::new_const();
    trie_key.append_into(&mut key);
    let contract_ref = state_update
        .trie
        .get_optimized_ref(&key, KeyLookupMode::MemOrFlatOrTrie, AccessOptions::NO_SIDE_EFFECTS)
        .or_else(|err| {
            if matches!(err, StorageError::MissingTrieValue(_)) { Ok(None) } else { Err(err) }
        })?;
    if contract_ref.is_some_and(|value_ref| value_ref.value_hash() == code_hash) {
        state_update.contract_storage().record_call(code_hash);
    }
    Ok(())
}

/// Returns true if `contract_id` refers to a global contract that is not in the
/// trie, i.e. it was never deployed on this chain. The lookup is a regular
/// state access, so its trie nodes are recorded in the state witness and
/// validators can verify the absence.
fn global_contract_is_missing(
    state_update: &TrieUpdate,
    contract_id: &RuntimeContractIdentifier,
) -> Result<bool, StorageError> {
    let RuntimeContractIdentifier::Global { identifier, .. } = contract_id else {
        return Ok(false);
    };
    let key = TrieKey::GlobalContractCode { identifier: identifier.clone().into() };
    Ok(!state_update.contains_key(&key, AccessOptions::DEFAULT)?)
}

/// See #11703 for more details
#[cfg(feature = "test_features")]
fn apply_recorded_storage_garbage(function_call: &FunctionCallAction, state_update: &TrieUpdate) {
    if let Some(garbage_size_mbs) = function_call
        .method_name
        .strip_prefix("internal_record_storage_garbage_")
        .and_then(|suf| suf.parse::<usize>().ok())
    {
        if state_update.trie.record_storage_garbage(garbage_size_mbs) {
            tracing::warn!(target: "runtime", %garbage_size_mbs, "generated storage proof garbage");
        }
    }
}
