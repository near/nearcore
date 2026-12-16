use crate::Error;
use crate::near_chain_primitives::error::QueryError;
use crate::runtime::ecc_thread::{EccRun, EccThread};
use crate::runtime::metrics::{
    DYNAMIC_RESHARDING_FIND_SPLIT_ERRORS, DYNAMIC_RESHARDING_MAX_NUMBER_OF_SHARDS,
    DYNAMIC_RESHARDING_MEMORY_USAGE_THRESHOLD, DYNAMIC_RESHARDING_MIN_CHILD_MEMORY_USAGE,
    DYNAMIC_RESHARDING_SHARD_MEMORY_USAGE, set_proposed_split_metrics,
};
use crate::runtime::signer_overlay::SignerOverlay;
use crate::spice::chunk_application::read_receipt_groups;
use crate::types::{
    ApplyChunkBlockContext, ApplyChunkResult, ApplyChunkShardContext, ParentPostStateNodes,
    PendingTxCheckResult, PrepareTransactionsBlockContext, PrepareTransactionsLimit,
    PrepareTransactionsTimeLimits, PreparedTransactions, RuntimeAdapter, RuntimeStorageConfig,
    SkippedTransactions, StatePartValidationResult, StateRootNodeValidationResult,
    StorageDataSource, Tip,
};
use errors::FromStateViewerErrors;
use near_async::thread_pool::{
    background_contract_compilation_pool, background_runtime_tasks, contract_compilation_pool,
};
use near_async::time::{Duration, Instant};
use near_chain_configs::{GenesisConfig, MIN_GC_NUM_EPOCHS_TO_KEEP, ProtocolConfig};
use near_crypto::{PublicKey, PublicKeyHandle};
use near_epoch_manager::shard_assignment::account_id_to_shard_id;
use near_epoch_manager::{EpochManager, EpochManagerAdapter, EpochManagerHandle};
use near_parameters::{RuntimeConfig, RuntimeConfigStore};
use near_pool::types::{EccGroup, TransactionGroupIterator};
use near_primitives::account::{AccessKey, Account};
use near_primitives::action::GlobalContractIdentifier;
use near_primitives::apply::ApplyChunkReason;
use near_primitives::congestion_info::{
    CongestionControl, ExtendedCongestionInfo, RejectTransactionReason, ShardAcceptsTransactions,
};
use near_primitives::epoch_manager::{DynamicReshardingConfig, EpochConfig};
use near_primitives::errors::{
    ActionsValidationError, EpochError, InvalidTxError, RuntimeError, StorageError,
    TxExecutionError,
};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::receipt::Receipt;
use near_primitives::sandbox::state_patch::SandboxStatePatch;
use near_primitives::shard_layout::{ShardLayout, ShardUId};
use near_primitives::state_part::{StatePart, StatePartId};
use near_primitives::transaction::{
    ECC_METHOD_NAME, EccTransaction, ExternalCallsValidity, NonceMode, SignedTransaction,
    TransactionEnvelope, ValidatedEcc, ValidatedTransaction, ValidatedTransactionEnvelope,
};
use near_primitives::trie_split::TrieSplit;
use near_primitives::types::{
    AccountId, Balance, BlockHeight, EpochHeight, EpochId, EpochInfoProvider, Gas, MerkleHash,
    Nonce, NumShards, ShardId, StateRoot, StateRootNode,
};
use near_primitives::version::{
    ProtocolFeature, ProtocolVersion, clamp_to_supported_protocol_version,
};
use near_primitives::views::{
    AccessKeyInfoView, AccessKeyList, CallResult, ContractCodeView, GasKeyNoncesView, QueryRequest,
    QueryResponse, QueryResponseKind, StateInitView, ViewStateResult,
};
use near_runtime::adapter::ViewRuntimeAdapter;
use near_runtime::cache_warming::cache_keys_differ;
use near_runtime::config::tx_cost;
use near_runtime::state_viewer::{TrieViewer, ViewApplyState};
use near_runtime::{
    ApplyState, EccDryRun, EccDryRunContext, ExternalCallsInChunk, PendingConstraints,
    PostStateNodes, PrevBlockContext, Runtime, SignedValidPeriodTransactions, TxAuthorizationRef,
    TxVerdict, ValidatorAccountsUpdate, call_can_run_at_account, dry_run_external_call,
    dry_run_external_call_with_output, ecc_cost_for_account, get_signer_and_authorization,
    validate_envelope, verify_and_charge_tx_ephemeral, verify_ecc_ephemeral,
};
use near_store::adapter::{StoreAdapter, StoreUpdateAdapter};
use near_store::db::metadata::DbKind;
use near_store::flat::FlatStorageManager;
use near_store::trie::{FindSplitError, SnapshotError, find_trie_split, total_mem_usage};
use near_store::{
    ApplyStatePartResult, COLD_HEAD_KEY, DBCol, ShardTries, StateSnapshotConfig, Store, Trie,
    TrieAccess, TrieConfig, TrieUpdate, WrappedTrieChanges, get_access_key, get_account,
    get_gas_key_nonce,
};
use near_vm_runner::ContractCode;
use near_vm_runner::{
    CompilePriority, ContractRuntimeCache, compiler_daemon, precompile_contract_with_priority,
};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::time::{Duration as StdDuration, SystemTime, UNIX_EPOCH};
use tracing::instrument;
use trie_update_wrapper::TrieUpdateWitnessSizeWrapper;

mod ecc_thread;
mod external_call_cache;
#[cfg(feature = "test_features")]
pub use ecc_thread::TestHeldEccs;
pub use external_call_cache::{EXTERNAL_CALL_REPEAT_WINDOW, ExternalCallCache};
pub mod errors;
mod metrics;
mod signer_overlay;
pub mod test_utils;
#[cfg(test)]
mod tests;
mod trie_update_wrapper;

/// Max transactions taken from one group per visit when selecting a chunk batch.
const MAX_TXS_PER_GROUP_PER_VISIT: usize = 256;

/// Defines Nightshade state transition and validator rotation.
/// TODO: this possibly should be merged with the runtime cargo or at least reconciled on the interfaces.
pub struct NightshadeRuntime {
    genesis_config: GenesisConfig,
    runtime_config_store: Arc<RuntimeConfigStore>,
    store: Store,
    compiled_contract_cache: Box<dyn ContractRuntimeCache>,
    tries: ShardTries,
    trie_viewer: TrieViewer,
    pub runtime: Runtime,
    epoch_manager: Arc<EpochManagerHandle>,
    gc_num_epochs_to_keep: u64,
    state_parts_compression_lvl: i32,
    is_cloud_archival_writer: bool,
    save_receipt_to_tx: bool,
    /// Runs the ECCs that the chunk producer packs into chunks, one at a time, for all shards.
    ecc_thread: EccThread,
    /// The external calls this node applied, shared with a view runtime over the same chain.
    external_call_cache: ExternalCallCache,
    /// Holds up the runs of the ECCs that tests choose, to make them late.
    #[cfg(feature = "test_features")]
    pub test_held_eccs: TestHeldEccs,
}

/// Knobs threaded through to [`NightshadeRuntime::new`].
#[derive(Clone)]
pub struct RuntimeOptions {
    /// True on nodes that mirror archival state to cloud storage.
    pub is_cloud_archival_writer: bool,
    /// Persist receipt-to-transaction origin mappings to disk.
    pub save_receipt_to_tx: bool,
    /// The cache of applied external calls to share. A runtime without one starts its own.
    pub external_call_cache: Option<ExternalCallCache>,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            is_cloud_archival_writer: false,
            save_receipt_to_tx: true,
            external_call_cache: None,
        }
    }
}

impl NightshadeRuntime {
    pub fn new(
        store: Store,
        compiled_contract_cache: Box<dyn ContractRuntimeCache>,
        genesis_config: &GenesisConfig,
        epoch_manager: Arc<EpochManagerHandle>,
        trie_viewer_state_size_limit: Option<u64>,
        view_access_keys_limit: u32,
        max_gas_burnt_view: Option<Gas>,
        runtime_config_store: Option<RuntimeConfigStore>,
        gc_num_epochs_to_keep: u64,
        trie_config: TrieConfig,
        state_snapshot_config: StateSnapshotConfig,
        state_parts_compression_lvl: i32,
        options: RuntimeOptions,
    ) -> Arc<Self> {
        let RuntimeOptions { is_cloud_archival_writer, save_receipt_to_tx, external_call_cache } =
            options;
        let external_call_cache =
            external_call_cache.unwrap_or_else(|| ExternalCallCache::new(store.clone()));
        let runtime_config_store = match runtime_config_store {
            Some(store) => store,
            None => RuntimeConfigStore::for_chain_id(&genesis_config.chain_id),
        };

        let runtime = Runtime::new();
        let trie_viewer = TrieViewer::new(
            runtime_config_store.clone(),
            trie_viewer_state_size_limit,
            view_access_keys_limit,
            max_gas_burnt_view,
        );
        let flat_storage_manager = FlatStorageManager::new(store.flat_store());
        let tries = ShardTries::new(
            store.trie_store(),
            trie_config,
            flat_storage_manager,
            state_snapshot_config,
        );
        if let Err(err) = tries.maybe_open_state_snapshot(|prev_block_hash: CryptoHash| {
            let epoch_manager = epoch_manager.read();
            let epoch_id = epoch_manager.get_epoch_id(&prev_block_hash)?;
            let shard_layout = epoch_manager.get_shard_layout(&epoch_id)?;
            Ok(shard_layout.shard_uids().enumerate().collect())
        }) {
            tracing::debug!(target: "runtime", ?err, "the state snapshot is not available");
        }

        Arc::new(NightshadeRuntime {
            genesis_config: genesis_config.clone(),
            compiled_contract_cache,
            runtime_config_store: Arc::new(runtime_config_store),
            store,
            tries,
            runtime,
            trie_viewer,
            epoch_manager,
            gc_num_epochs_to_keep: gc_num_epochs_to_keep.max(MIN_GC_NUM_EPOCHS_TO_KEEP),
            state_parts_compression_lvl,
            is_cloud_archival_writer,
            save_receipt_to_tx,
            ecc_thread: EccThread::new(),
            external_call_cache,
            #[cfg(feature = "test_features")]
            test_held_eccs: TestHeldEccs::default(),
        })
    }

    /// Runs the ECCs of the pool and packs the ones their contracts accept, one ECC per contract.
    ///
    /// Each ECC runs on the thread for ECCs, on top of the state that apply of the chunk starts
    /// from (see `first_ecc_run` for early preparation). An accepted ECC's writes go on to the
    /// ECCs after it, as in apply, and a refused one's are thrown away, and so are its reads. An
    /// accepted ECC charges the contract's account in `signer_overlay`. A refused one is dropped.
    ///
    /// ECCs get the time that the signed transactions left, up to `time_limit`, and a run that is
    /// not done by then is left out, and goes on in the background. The ECC stays in the pool
    /// unless it had the whole `time_limit` to itself: that one would not be done next time
    /// either, and the thread takes no other ECC until it is.
    fn pack_eccs(&self, packing: EccPacking<'_>) -> Result<EccPackingResult, Error> {
        let EccPacking {
            state_update,
            signer_overlay,
            transaction_groups,
            skip_tx_hashes,
            runtime_config,
            prev_block,
            shard_id,
            epoch_id,
            protocol_version,
            mut size_left,
            deadline,
            storage_proof_size_limit,
            time_limit,
            mut parent_nodes,
            cancel,
        } = packing;
        let mut result = EccPackingResult::default();
        let (mut ecc_deadline, mut full_eccs_share_available) = ecc_time(deadline, time_limit);
        let shard_label = shard_id.to_string();
        // The rules on the chunk's ECCs taken together, which a chunk that breaks is invalid, and
        // the chunk's shares of compute and storage proof that the runs count toward, as they do
        // in apply.
        let mut external_calls = ExternalCallsValidity::new(runtime_config);
        let mut shares = ExternalCallsInChunk::new(runtime_config, Some(prev_block.gas_limit));
        // The state the runs go on top of. It is made for the first run, goes to the thread with a
        // call, and comes back with what the run read.
        let mut run_state: Option<TrieUpdate> = None;
        let mut num_runs = 0;

        while let Some(group) = transaction_groups.next_ecc() {
            if cancel.is_some_and(|cancel| cancel.load(Ordering::Relaxed)) {
                result.limited_by = Some(PrepareTransactionsLimit::Cancelled);
                break;
            }
            // The chunk has as many ECCs as it may hold, or the ECCs used up a share of it. The
            // ones left stay in the pool for the next chunks. This is not a limit on what else
            // the chunk takes, so it is not in `limited_by`.
            if !external_calls.has_room() || !shares.has_room() {
                break;
            }
            // The thread is still running a call that was late, in an earlier chunk or in another
            // shard, so no call can start now. The ECCs stay in the pool until the run is over.
            if self.ecc_thread.is_busy() {
                break;
            }
            if Instant::now() >= ecc_deadline {
                result.limited_by = Some(PrepareTransactionsLimit::Time);
                break;
            }
            if state_update.recorded_storage_size() as u64 > storage_proof_size_limit {
                result.limited_by = Some(PrepareTransactionsLimit::StorageProofSize);
                break;
            }
            let visit = take_ecc_from_group(
                group,
                state_update,
                skip_tx_hashes,
                &|call_hash| self.external_call_cache.is_repeat(call_hash),
                &mut external_calls,
                self.epoch_manager.as_ref(),
                runtime_config,
                &self.genesis_config.protocol_treasury_account,
                &epoch_id,
                prev_block,
                size_left,
                Some(ecc_deadline),
            )?;
            result.skipped.extend(visit.skipped);
            result.num_rejected_due_to_congestion += visit.num_rejected_due_to_congestion;
            result.num_rejected_without_contract += visit.num_rejected_without_contract;
            if let Some(limit) = visit.limited_by {
                result.limited_by = Some(limit);
                break;
            }
            let Some(ecc) = visit.packed else { continue };

            // Set only if a signed transaction of the contract was packed, when apply has the
            // account loaded. Otherwise the run reads the account, as apply does, even if
            // preparation loaded it to reject a transaction.
            let loaded_account =
                signer_overlay.packed_account_mut(ecc.contract_id()).map(|account| account.clone());
            let context = self.ecc_dry_run_context(
                shard_id,
                epoch_id,
                protocol_version,
                runtime_config,
                prev_block,
                ApplyChunkReason::UpdateTrackedShard,
            );
            if run_state.is_none() {
                let waits_for_nodes = parent_nodes.is_some();
                let wait_start = Instant::now();
                let first_run = self.first_ecc_run(
                    state_update,
                    parent_nodes.take(),
                    deadline,
                    ecc_deadline,
                    time_limit,
                    cancel,
                );
                if waits_for_nodes {
                    let result =
                        first_run.as_ref().err().map_or("ready", |no_state| no_state.label());
                    metrics::ECC_STATE_WAIT_TIME
                        .with_label_values(&[shard_label.as_str(), result])
                        .observe(wait_start.elapsed().as_secs_f64());
                }
                match first_run {
                    Ok(FirstRunState { state, restarted_time }) => {
                        if let Some(time) = restarted_time {
                            (ecc_deadline, full_eccs_share_available) = time;
                        }
                        run_state = Some(state);
                    }
                    Err(no_state) => {
                        metrics::ECC_DRY_RUNS
                            .with_label_values(&[shard_label.as_str(), no_state.label()])
                            .inc();
                        tracing::debug!(target: "runtime", ?no_state, "no state to run ECCs on, they stay in the pool");
                        // The ECC goes back to the pool, ahead of the ones behind it.
                        result.skipped.push(ecc);
                        result.limited_by = no_state.limit();
                        break;
                    }
                }
            }
            let state = run_state.take().expect("the state of the first run is made above");
            // The compilations admitted before the run. A refused call is not in the chunk, so
            // apply never admits its code: the admission of its run is forgotten, or the calls
            // after it would see less of the chunk's compilation budget than apply gives them.
            let compilations = state.contract_compilation_checkpoint();
            // The absolute maximum time a single run can get.
            let run_has_whole_time = full_eccs_share_available && num_runs == 0;
            num_runs += 1;
            let run_start = Instant::now();
            let run = self.dry_run_ecc(
                state,
                context,
                shares.clone(),
                loaded_account,
                ecc.to_ecc(),
                ecc_deadline,
            );
            metrics::ECC_DRY_RUN_TIME
                .with_label_values(&[shard_label.as_str()])
                .observe(run_start.elapsed().as_secs_f64());

            let EccRunOutput { dry_run, mut state, shares: counted_shares } = match run {
                EccRun::Done(run) => run.map_err(ecc_run_error)?,
                EccRun::Late => {
                    metrics::ECC_DRY_RUNS.with_label_values(&[shard_label.as_str(), "late"]).inc();
                    if !run_has_whole_time {
                        result.skipped.push(ecc);
                    }
                    result.limited_by = Some(PrepareTransactionsLimit::Time);
                    break;
                }
                EccRun::Busy => {
                    metrics::ECC_DRY_RUNS.with_label_values(&[shard_label.as_str(), "busy"]).inc();
                    result.skipped.push(ecc);
                    break;
                }
            };
            match dry_run {
                EccDryRun::Accepted { account: charged, installed_state_init, .. } => {
                    metrics::ECC_DRY_RUNS
                        .with_label_values(&[shard_label.as_str(), "accepted"])
                        .inc();
                    // Only the reads of an accepted call go to the storage proof. A refused call
                    // is not in the chunk, so a later call must not get its nodes for free.
                    state_update.trie_update.trie.merge_recorded(&state.trie);
                    if let Some(account) = signer_overlay.packed_account_mut(ecc.contract_id()) {
                        *account = charged;
                    }
                    // A state init the account ignored is stripped, so the chunk carries fewer
                    // bytes. The call's unique id leaves the state init out, so it stays the same.
                    let ignored_state_init =
                        ecc.to_ecc().state_init().is_some() && !installed_state_init;
                    let ecc = if ignored_state_init { ecc.without_state_init() } else { ecc };
                    // The call is in the chunk, so it counts toward the chunk's rules and shares.
                    // A refused one does not, as apply never sees it.
                    external_calls
                        .add(ecc.to_ecc())
                        .expect("take_ecc_from_group checked that the ECC fits");
                    shares = counted_shares;
                    size_left = size_left.saturating_sub(ecc.get_size());
                    result.packed.push(ecc);
                }
                EccDryRun::Refused(error) => {
                    metrics::ECC_DRY_RUNS
                        .with_label_values(&[shard_label.as_str(), "refused"])
                        .inc();
                    tracing::trace!(target: "runtime", tx=?ecc.get_hash(), ?error, "discarding ECC that its contract refuses");
                    result.num_refused += 1;
                    state.restore_contract_compilations(compilations);
                }
                // Apply would skip the call, so it stays in the pool for a later chunk. Like a
                // refused call, it is not in the chunk and counts toward nothing.
                EccDryRun::Deferred => {
                    metrics::ECC_DRY_RUNS
                        .with_label_values(&[shard_label.as_str(), "deferred"])
                        .inc();
                    tracing::trace!(target: "runtime", tx=?ecc.get_hash(), "skipping ECC whose code exceeds the chunk's compilation budget");
                    result.skipped.push(ecc);
                }
            }
            state.trie = state.trie.recording_reads_new_recorder();
            run_state = Some(state);
        }
        Ok(result)
    }

    /// The state that the first run of ECCs goes on top of.
    ///
    /// Without `parent_nodes`, the state of the preparation is the one that apply of the next chunk
    /// starts from, so the runs go on a copy of it. With them, the state of the preparation is the
    /// post state of the parent chunk before its changes are in a trie: its reads of the parent's
    /// writes come from memory and record nothing, which apply's reads from the trie do. Then the
    /// runs wait for the parent's apply to send the nodes it added, until `deadline`, the end of
    /// the preparation, or `ecc_deadline` if the preparation has no end. They go on a trie at the
    /// parent's new state root that has the nodes, so they read and record what apply does.
    ///
    /// The time that ECCs get starts when the nodes are there, so the result has the new end of it.
    /// `None` of it means the state came at once, and the end is the one the preparation started
    /// with.
    fn first_ecc_run(
        &self,
        state_update: &TrieUpdateWitnessSizeWrapper,
        parent_nodes: Option<ParentPostStateNodes>,
        deadline: Option<Instant>,
        ecc_deadline: Instant,
        time_limit: Duration,
        cancel: Option<&AtomicBool>,
    ) -> Result<FirstRunState, NoState> {
        let Some(ParentPostStateNodes { shard_uid, receiver }) = parent_nodes else {
            let state = state_update.trie_update.clone_for_tx_preparation();
            return Ok(FirstRunState { state, restarted_time: None });
        };
        let wait_deadline = deadline.unwrap_or(ecc_deadline);
        let PostStateNodes { state_root, nodes } =
            wait_for_new_nodes(&receiver, wait_deadline, cancel)?;
        let restarted_time = ecc_time(deadline, time_limit);
        // A run that starts at the end of its time would only keep the thread for ECCs busy.
        if Instant::now() >= restarted_time.0 {
            return Err(NoState::TimedOut);
        }
        let trie = self.tries.get_trie_with_new_nodes(shard_uid, state_root, nodes);
        let state = TrieUpdate::new(trie.recording_reads_new_recorder());
        Ok(FirstRunState { state, restarted_time: Some(restarted_time) })
    }

    /// Runs `ecc` on the thread for ECCs until `deadline`, counting it toward `shares`.
    /// `loaded_account` is the contract's account if the chunk's signed transactions loaded it.
    /// `state` comes back with what the run read, unless the run is late.
    fn dry_run_ecc(
        &self,
        state: TrieUpdate,
        context: EccDryRunContext,
        shares: ExternalCallsInChunk,
        loaded_account: Option<Account>,
        ecc: &EccTransaction,
        deadline: Instant,
    ) -> EccRun<Result<EccRunOutput, RuntimeError>> {
        let epoch_manager = Arc::clone(&self.epoch_manager);
        let ecc = ecc.clone();
        #[cfg(feature = "test_features")]
        let test_hold_gate = self.test_held_eccs.get_gate(ecc.hash());
        let job = move || {
            #[cfg(feature = "test_features")]
            if let Some(gate) = test_hold_gate {
                gate.wait();
            }
            let (mut state, mut shares) = (state, shares);
            let dry_run = dry_run_external_call(
                &mut state,
                context,
                epoch_manager.as_ref(),
                &mut shares,
                loaded_account,
                &ecc,
            )?;
            Ok(EccRunOutput { dry_run, state, shares })
        };
        self.ecc_thread.run(job, deadline)
    }

    /// Checks that the contract of `ecc` can pay for it and run it, in the state of `trie`.
    fn check_ecc_at_state(
        &self,
        trie: &Trie,
        ecc: &EccTransaction,
        gas_price: Balance,
        current_protocol_version: ProtocolVersion,
    ) -> Result<(), InvalidTxError> {
        let runtime_config = self.runtime_config_store.get_config(current_protocol_version);
        let contract_id = ecc.contract_id();
        let account = get_account(trie, contract_id)?;
        let cost = ecc_cost_for_account(runtime_config, ecc, account.as_ref(), gas_price)?;
        verify_ecc_ephemeral(account.as_ref(), ecc, &cost)?;
        if !call_can_run_at_account(trie, ecc)? {
            return Err(InvalidTxError::ContractNotFound { contract_id: contract_id.clone() });
        }
        Ok(())
    }

    /// What the dry run of an ECC sees in the chunk of `epoch_id` built on top of `prev_block`.
    fn ecc_dry_run_context(
        &self,
        shard_id: ShardId,
        epoch_id: EpochId,
        protocol_version: ProtocolVersion,
        runtime_config: &Arc<RuntimeConfig>,
        prev_block: &PrepareTransactionsBlockContext,
        apply_reason: ApplyChunkReason,
    ) -> EccDryRunContext {
        EccDryRunContext {
            shard_id,
            epoch_id,
            protocol_version,
            config: Arc::clone(runtime_config),
            config_store: Arc::clone(&self.runtime_config_store),
            vm_generation: self.runtime_config_store.vm_generation(protocol_version),
            gas_price: prev_block.next_gas_price,
            prev_block: PrevBlockContext {
                // A run does not read the hash, and an optimistic block has none.
                hash: CryptoHash::default(),
                height: prev_block.height,
                epoch_id: prev_block.epoch_id,
                epoch_height: prev_block.epoch_height,
                timestamp: prev_block.timestamp,
            },
            cache: Some(self.compiled_contract_cache.handle()),
            apply_reason,
        }
    }

    /// Runs the external call a view call describes as the producer of the chunk after
    /// `block_hash` would run it first in the chunk, and keeps nothing the run writes.
    ///
    /// If the chunk is for the first block of an epoch, the producer holds back calls to an
    /// account that apply's update of the validators' accounts changes, and apply runs that
    /// update first. The view call does not, so for such an account it answers from the state
    /// before the update.
    fn view_external_call(
        &self,
        shard_uid: ShardUId,
        state_root: StateRoot,
        block_hash: &CryptoHash,
        epoch_id: &EpochId,
        protocol_version: ProtocolVersion,
        contract_id: &AccountId,
        payload: &[u8],
        state_init: Option<&StateInitView>,
    ) -> Result<CallResult, ViewExternalCallError> {
        let state_init = match state_init {
            None => None,
            Some(StateInitView::Universal(state_init)) => Some(state_init.clone()),
            // An external call carries only a universal state init.
            Some(StateInitView::Deterministic { .. }) => {
                let error = ActionsValidationError::UnsupportedProtocolFeature {
                    protocol_feature: "deterministic state init in an external call".to_string(),
                    version: protocol_version,
                };
                return Err(ViewExternalCallError::InvalidStateInit(error));
            }
        };
        let ecc =
            EccTransaction::new_with_state_init(contract_id.clone(), payload.to_vec(), state_init);
        let shard_layout = self.epoch_manager.get_shard_layout(epoch_id)?;
        let validated_ecc =
            match self.validate_tx(&shard_layout, ecc.into(), protocol_version, None) {
                Ok(ValidatedTransactionEnvelope::Unsigned(validated_ecc)) => validated_ecc,
                Ok(ValidatedTransactionEnvelope::Signed(_)) => {
                    let error = "an external call validated as a signed transaction";
                    return Err(Error::Other(error.to_string()).into());
                }
                Err((error, _)) => return Err(ViewExternalCallError::refused_before_run(error)),
            };
        let chain_store = self.store.chain_store();
        let block = chain_store.get_block(block_hash)?;
        let chunk_extra = chain_store.chunk_store().get_chunk_extra(block_hash, &shard_uid)?;
        // A dry run reads no congestion info.
        let prev_block = PrepareTransactionsBlockContext::new(
            &block,
            self.epoch_manager.as_ref(),
            Default::default(),
            chunk_extra.gas_limit(),
        )?;
        let gas_price = prev_block.next_gas_price;
        // A view reads through the view trie, which keeps it off the state that apply uses.
        let view_trie = self.tries.get_view_trie_for_shard(shard_uid, state_root);
        self.check_ecc_at_state(&view_trie, validated_ecc.to_ecc(), gas_price, protocol_version)
            .map_err(ViewExternalCallError::refused_before_run)?;

        let runtime_config = self.runtime_config_store.get_config(protocol_version);
        // A node whose view limit is below an external call's gas refuses these view calls, so
        // that a view call either answers as the chain would or not at all.
        let view_limit = self.trie_viewer.max_gas_burnt_view(protocol_version);
        if view_limit < runtime_config.wasm_config.limit_config.max_gas_burnt_external {
            let error = "view calls of the external call method are disabled on this node";
            return Err(Error::Other(error.to_string()).into());
        }
        let context = self.ecc_dry_run_context(
            shard_uid.shard_id(),
            prev_block.next_epoch_id,
            protocol_version,
            runtime_config,
            &prev_block,
            ApplyChunkReason::ViewTrackedShard,
        );
        let mut shares = ExternalCallsInChunk::new(runtime_config, Some(prev_block.gas_limit));
        // The run records its reads, as the producer's does, so that the cap on what one call
        // may record stops it at the same read.
        let mut state_update = TrieUpdate::new(view_trie.recording_reads_new_recorder());
        let output = dry_run_external_call_with_output(
            &mut state_update,
            context,
            self.epoch_manager.as_ref(),
            &mut shares,
            None,
            validated_ecc.to_ecc(),
        )
        .map_err(ecc_run_error)?;
        match output.dry_run {
            EccDryRun::Accepted { .. } => {
                Ok(CallResult { result: output.return_value, logs: output.logs })
            }
            EccDryRun::Refused(error) => {
                Err(ViewExternalCallError::Refused(Box::new(error), output.logs))
            }
            EccDryRun::Deferred => {
                let error = "the contract's code exceeds the compilation budget of a chunk";
                Err(ViewExternalCallError::Internal(Error::Other(error.to_string())))
            }
        }
    }

    fn get_shard_uid_from_prev_hash(
        &self,
        shard_id: ShardId,
        prev_hash: &CryptoHash,
    ) -> Result<ShardUId, Error> {
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(prev_hash)?;
        let shard_version = self.epoch_manager.get_shard_layout(&epoch_id)?.version();
        Ok(ShardUId::new(shard_version, shard_id))
    }

    fn get_shard_uid_from_epoch_id(
        &self,
        shard_id: ShardId,
        epoch_id: &EpochId,
    ) -> Result<ShardUId, Error> {
        let epoch_manager = self.epoch_manager.read();
        let shard_version = epoch_manager.get_shard_layout(epoch_id)?.version();
        Ok(ShardUId::new(shard_version, shard_id))
    }

    /// Processes state update.
    #[instrument(target = "runtime", level = "debug", "process_state_update", skip_all)]
    fn process_state_update(
        &self,
        trie: Trie,
        apply_reason: ApplyChunkReason,
        chunk: ApplyChunkShardContext,
        block: ApplyChunkBlockContext,
        receipts: &[Receipt],
        transactions: SignedValidPeriodTransactions,
        state_patch: SandboxStatePatch,
    ) -> Result<ApplyChunkResult, Error> {
        let ApplyChunkBlockContext {
            block_type,
            height: block_height,
            ref prev_block_hash,
            prev_block_height,
            prev_block_timestamp,
            block_timestamp,
            gas_price,
            random_seed,
            congestion_info,
            bandwidth_requests,
        } = block;
        let ApplyChunkShardContext {
            shard_uid,
            last_validator_proposals,
            gas_limit,
            is_new_chunk,
            on_post_state_ready,
            // Held until end of fn so the memtrie root stays alive.
            memtrie_pin: _memtrie_pin,
        } = chunk;
        let shard_id = shard_uid.shard_id();
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(prev_block_hash)?;
        let validator_accounts_update = {
            let epoch_manager = self.epoch_manager.read();
            let shard_layout = epoch_manager.get_shard_layout(&epoch_id)?;
            tracing::debug!(
                target: "runtime",
                next_block_epoch_start = epoch_manager.is_next_block_epoch_start(prev_block_hash).unwrap()
            );

            if epoch_manager.is_next_block_epoch_start(prev_block_hash)? {
                let (stake_info, validator_reward) =
                    epoch_manager.compute_stake_return_info(prev_block_hash)?;
                let stake_info = stake_info
                    .into_iter()
                    .filter(|(account_id, _)| {
                        shard_layout.account_id_to_shard_id(account_id) == shard_id
                    })
                    .collect();
                let validator_rewards = validator_reward
                    .into_iter()
                    .filter(|(account_id, _)| {
                        shard_layout.account_id_to_shard_id(account_id) == shard_id
                    })
                    .collect();
                let last_proposals = last_validator_proposals
                    .filter(|v| shard_layout.account_id_to_shard_id(v.account_id()) == shard_id)
                    .fold(HashMap::new(), |mut acc, v| {
                        let (account_id, stake) = v.account_and_stake();
                        acc.insert(account_id, stake);
                        acc
                    });
                Some(ValidatorAccountsUpdate {
                    stake_info,
                    validator_rewards,
                    last_proposals,
                    protocol_treasury_account_id: Some(
                        self.genesis_config.protocol_treasury_account.clone(),
                    )
                    .filter(|account_id| {
                        shard_layout.account_id_to_shard_id(account_id) == shard_id
                    }),
                })
            } else {
                None
            }
        };

        let epoch_height = self.epoch_manager.get_epoch_height_from_prev_block(prev_block_hash)?;
        let prev_block_epoch_id = self.epoch_manager.get_epoch_id(prev_block_hash)?;
        let prev_block_epoch_info = self.epoch_manager.get_epoch_info(&prev_block_epoch_id)?;
        let prev_block = PrevBlockContext {
            hash: *prev_block_hash,
            height: prev_block_height,
            epoch_id: prev_block_epoch_id,
            epoch_height: prev_block_epoch_info.epoch_height(),
            timestamp: prev_block_timestamp,
        };
        let current_protocol_version = self.epoch_manager.get_epoch_protocol_version(&epoch_id)?;
        let prev_block_protocol_version = prev_block_epoch_info.protocol_version();
        let is_first_block_of_version = current_protocol_version != prev_block_protocol_version;

        let config = self.runtime_config_store.get_config(current_protocol_version);
        let epoch_config = self.epoch_manager.get_epoch_config(&epoch_id)?;
        let proposed_split = self.compute_proposed_split(
            &trie,
            shard_id,
            &epoch_id,
            &epoch_config,
            block_height,
            prev_block_hash,
        )?;
        if apply_reason == ApplyChunkReason::UpdateTrackedShard {
            set_proposed_split_metrics(shard_uid, proposed_split.as_ref());
        }

        tracing::debug!(
            target: "runtime",
            epoch_height,
            ?epoch_id,
            current_protocol_version,
            is_first_block_of_version
        );

        let save_receipt_to_tx =
            self.save_receipt_to_tx && apply_reason == ApplyChunkReason::UpdateTrackedShard;
        // Detect an upcoming protocol upgrade that would invalidate the
        // compiled-contract cache, and surface the next epoch's wasm_config.
        let next_wasm_config = self
            .epoch_manager
            .get_next_epoch_protocol_version_from_prev_block(prev_block_hash)
            .ok()
            .filter(|next_pv| *next_pv != current_protocol_version)
            .and_then(|next_pv| {
                let next = Arc::clone(&self.runtime_config_store.get_config(next_pv).wasm_config);
                cache_keys_differ(Arc::clone(&config.wasm_config), Arc::clone(&next))
                    .then_some(next)
            });
        let apply_state = ApplyState {
            apply_reason,
            block_height,
            shard_id,
            epoch_id,
            epoch_height,
            gas_price,
            block_timestamp,
            gas_limit: Some(gas_limit),
            random_seed,
            prev_block,
            current_protocol_version,
            config: config.clone(),
            config_store: Arc::clone(&self.runtime_config_store),
            next_wasm_config,
            vm_generation: self.runtime_config_store.vm_generation(current_protocol_version),
            cache: Some(self.compiled_contract_cache.handle()),
            is_new_chunk,
            save_receipt_to_tx,
            congestion_info,
            bandwidth_requests,
            trie_access_tracker_state: Default::default(),
            on_post_state_ready,
        };

        let instant = Instant::now();
        let apply_result = self
            .runtime
            .apply(
                trie,
                &validator_accounts_update,
                &apply_state,
                receipts,
                transactions,
                self.epoch_manager.as_ref(),
                state_patch,
            )
            .map_err(|e| match e {
                RuntimeError::InvalidTxError(err) => {
                    tracing::warn!(?err, "invalid tx");
                    Error::InvalidTransactions
                }
                // An optimistic apply may run on receipts from a chunk that nobody has validated, so
                // a forged receipt can break any invariant of the application. Its result is dropped on
                // error and the block is applied again, which aborts if the state is really corrupted.
                RuntimeError::UnexpectedIntegerOverflow(reason) if block_type.is_optimistic() => {
                    Error::InvalidReceipt(format!("unexpected integer overflow: {reason}"))
                }
                RuntimeError::StorageError(StorageError::StorageInconsistentState(reason))
                    if block_type.is_optimistic() =>
                {
                    Error::InvalidReceipt(format!("inconsistent state: {reason}"))
                }
                RuntimeError::ExecutionInvariantBroken(reason) if block_type.is_optimistic() => {
                    Error::InvalidReceipt(format!("execution invariant broken: {reason}"))
                }
                // TODO(#2152): process gracefully
                RuntimeError::UnexpectedIntegerOverflow(reason) => {
                    panic!("RuntimeError::UnexpectedIntegerOverflow {reason}")
                }
                RuntimeError::ExecutionInvariantBroken(reason) => {
                    panic!("RuntimeError::ExecutionInvariantBroken {reason}")
                }
                RuntimeError::StorageError(e) => Error::StorageError(e),
                // Incoming receipts are not validated by the nodes that don't track the source
                // shard, so a malicious chunk producer can get an invalid one here.
                RuntimeError::ReceiptValidationError(e) => Error::InvalidReceipt(e.to_string()),
                RuntimeError::ValidatorError(e) => e.into(),
                RuntimeError::ExternalCallWithoutRecorder => {
                    Error::Other("external call run on a trie that doesn't record".to_string())
                }
            })?;
        let elapsed = instant.elapsed();

        let total_gas_burnt = apply_result
            .outcomes
            .iter()
            .fold(Gas::ZERO, |a, tx_result| a.checked_add(tx_result.outcome.gas_burnt).unwrap());
        metrics::APPLY_CHUNK_DELAY
            .with_label_values(&[&format_total_gas_burnt(total_gas_burnt)])
            .observe(elapsed.as_secs_f64());
        let shard_label = shard_id.to_string();
        metrics::DELAYED_RECEIPTS_COUNT
            .with_label_values(&[shard_label.as_str()])
            .set(apply_result.delayed_receipts_count as i64);
        if let Some(mut metrics) = apply_result.metrics {
            metrics.report(&shard_label);
        }

        let burnt = apply_result
            .stats
            .balance
            .tx_burnt_amount
            .checked_add(apply_result.stats.balance.other_burnt_amount)
            .and_then(|r| r.checked_add(apply_result.stats.balance.slashed_burnt_amount))
            .ok_or_else(|| {
                Error::Other("Integer overflow during burnt balance summation".to_string())
            })?;

        // Theoretically this may become negative but the subsidized amount is many orders
        // of magnitude lower than the burned amount for each promise, so it should not
        // happen.
        let total_balance_burnt =
            burnt.checked_sub(apply_result.stats.balance.subsidized_amount).ok_or_else(|| {
                Error::Other("subsidized amount exceeds total burnt balance".to_string())
            })?;

        let shard_uid = self.get_shard_uid_from_prev_hash(shard_id, prev_block_hash)?;

        let result = ApplyChunkResult {
            trie_changes: WrappedTrieChanges::new(
                self.get_tries(),
                shard_uid,
                apply_result.trie_changes,
                apply_result.state_changes,
                apply_state.block_height,
            ),
            new_root: apply_result.state_root,
            outcomes: apply_result.outcomes,
            outgoing_receipts: apply_result.outgoing_receipts,
            validator_proposals: apply_result.validator_proposals,
            total_gas_burnt,
            total_balance_burnt,
            proof: apply_result.proof,
            processed_receipts: apply_result.processed_receipts,
            processed_yield_timeouts: apply_result.processed_yield_timeouts,
            applied_receipts_hash: hash(&borsh::to_vec(receipts).unwrap()),
            congestion_info: apply_result.congestion_info,
            bandwidth_requests: apply_result.bandwidth_requests,
            bandwidth_scheduler_state_hash: apply_result.bandwidth_scheduler_state_hash,
            contract_updates: apply_result.contract_updates,
            stats: apply_result.stats,
            proposed_split,
            receipt_to_tx: apply_result.receipt_to_tx,
            external_calls: apply_result.external_calls,
        };

        Ok(result)
    }

    fn get_gc_stop_height_impl(&self, block_hash: &CryptoHash) -> Result<BlockHeight, Error> {
        let epoch_manager = self.epoch_manager.read();
        // an epoch must have a first block.
        let epoch_first_block = *epoch_manager.get_block_info(block_hash)?.epoch_first_block();
        let epoch_first_block_info = epoch_manager.get_block_info(&epoch_first_block)?;
        // maintain pointers to avoid cloning.
        let mut last_block_in_prev_epoch = *epoch_first_block_info.prev_hash();
        let mut epoch_start_height = epoch_first_block_info.height();
        for _ in 0..self.gc_num_epochs_to_keep - 1 {
            let epoch_first_block =
                *epoch_manager.get_block_info(&last_block_in_prev_epoch)?.epoch_first_block();
            let epoch_first_block_info = epoch_manager.get_block_info(&epoch_first_block)?;
            epoch_start_height = epoch_first_block_info.height();
            last_block_in_prev_epoch = *epoch_first_block_info.prev_hash();
        }
        let mut gc_stop_height = epoch_start_height;

        // An archival node with split storage should perform garbage collection
        // on the hot storage but not beyond the COLD_HEAD. In order to determine
        // if split storage is enabled *and* that the migration to split storage
        // is finished we can check the store kind. It's only set to hot after the
        // migration is finished. If the migration has not finished yet, we expect
        // the GC not to run regardless of what we return here.
        let kind = self.store.get_db_kind();
        if let Some(DbKind::Hot) = kind {
            let Some(cold_head_epoch_start_height) =
                get_epoch_start_height_from_cold_head(&self.store, &epoch_manager)?
            else {
                // If kind is DbKind::Hot but cold_head is not set, it means the initial cold storage
                // migration has not finished yet, in which case we should not garbage collect anything.
                return Ok(self.genesis_config.genesis_height);
            };
            gc_stop_height = gc_stop_height.min(cold_head_epoch_start_height);
        }

        // Analogous to split storage cold DB: if the cloud archival writer is enabled, we check the
        // latest fully-archived epoch and update `gc_stop_height` to the minimum.
        if self.is_cloud_archival_writer {
            let Some(cloud_head_epoch_start_height) =
                get_epoch_start_height_from_cloud_head_prev_epoch(&self.store, &epoch_manager)?
            else {
                return Err(Error::DBNotFoundErr(
                    "Cloud archival writer is configured, but CLOUD_WRITER_PREV_EPOCH_END is missing"
                        .into(),
                ));
            };
            gc_stop_height = gc_stop_height.min(cloud_head_epoch_start_height);
        }

        Ok(gc_stop_height)
    }

    fn obtain_state_part_impl(
        &self,
        shard_id: ShardId,
        prev_hash: &CryptoHash,
        state_root: &StateRoot,
        part_id: StatePartId,
    ) -> Result<StatePart, Error> {
        let _span = tracing::debug_span!(
            target: "runtime",
            "obtain_state_part",
            part_idx = part_id.index,
            %shard_id,
            %prev_hash,
            num_parts = part_id.total)
        .entered();
        tracing::debug!(target: "state-parts", %shard_id, ?prev_hash, ?state_root, ?part_id, "obtain_state_part");

        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(prev_hash)?;
        let shard_uid = self.get_shard_uid_from_epoch_id(shard_id, &epoch_id)?;

        let trie_with_state =
            self.tries.get_trie_with_block_hash_for_shard(shard_uid, *state_root, &prev_hash, true);

        let trie_nodes = self.tries.get_trie_nodes_for_part_from_snapshot(
            shard_uid,
            state_root,
            &prev_hash,
            part_id,
            trie_with_state,
        );
        let partial_state = match trie_nodes {
            Ok(partial_state) => partial_state,
            // Expected while a snapshot is being created; the caller retries.
            Err(err @ SnapshotError::LockWouldBlock) => {
                tracing::debug!(target: "runtime", %shard_id, part_id.index, part_id.total, %prev_hash, %state_root, "state snapshot is locked, will retry");
                return Err(StorageError::from(err).into());
            }
            Err(err) => {
                tracing::error!(target: "runtime", ?err, part_id.index, part_id.total, %prev_hash, %state_root, %shard_id, "can't get trie nodes for state part");
                return Err(StorageError::from(err).into());
            }
        };
        let state_part =
            StatePart::from_partial_state(partial_state, self.state_parts_compression_lvl);
        Ok(state_part)
    }

    fn validate_state_part_impl(
        &self,
        state_root: &StateRoot,
        part_id: StatePartId,
        part: &StatePart,
    ) -> StatePartValidationResult {
        let partial_state = match part.to_partial_state() {
            Ok(partial_state) => partial_state,
            Err(err) => {
                // Deserialization error means we've got the data from malicious peer
                tracing::error!(target: "state-parts", ?err, "state part deserialization error");
                return StatePartValidationResult::Invalid;
            }
        };
        match Trie::validate_state_part(state_root, part_id, partial_state) {
            Ok(_) => StatePartValidationResult::Valid,
            // Storage error should not happen
            Err(err) => {
                tracing::error!(target: "state-parts", ?err, "state part storage error");
                StatePartValidationResult::Invalid
            }
        }
    }

    fn query_view_global_contract_code(
        &self,
        identifier: GlobalContractIdentifier,
        shard_uid: ShardUId,
        state_root: &StateRoot,
        block_height: BlockHeight,
        block_hash: &CryptoHash,
    ) -> Result<QueryResponse, crate::near_chain_primitives::error::QueryError> {
        let contract_code =
            self.view_global_contract_code(&shard_uid, *state_root, identifier).map_err(|err| {
                crate::near_chain_primitives::error::QueryError::from_view_contract_code_error(
                    err,
                    block_height,
                    *block_hash,
                )
            })?;
        let hash = *contract_code.hash();
        let contract_code_view = ContractCodeView { hash, code: contract_code.into_code() };
        Ok(QueryResponse {
            kind: QueryResponseKind::ViewCode(contract_code_view),
            block_height,
            block_hash: *block_hash,
        })
    }

    /// Check if dynamic resharding should be scheduled for the given shard and compute the trie
    /// split. Returns `Some(TrieSplit)` if the shard should be split, `None` otherwise.
    /// Called during `apply_transactions` for every chunk application.
    fn compute_proposed_split(
        &self,
        shard_trie: &Trie,
        shard_id: ShardId,
        epoch_id: &EpochId,
        epoch_config: &EpochConfig,
        height: BlockHeight,
        prev_block_hash: &CryptoHash,
    ) -> Result<Option<TrieSplit>, Error> {
        let Some(config) = epoch_config.dynamic_resharding_config() else {
            return Ok(None);
        };

        // Under spice the epoch's last block takes the proposals from the certified results of the
        // epoch's first block, so only that block's chunks propose. The cooldown is left to the last
        // block: `can_reshard` on the first block's prev would answer for the epoch before.
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(epoch_id)?;
        if ProtocolFeature::Spice.enabled(protocol_version) {
            if !self.epoch_manager.is_next_block_epoch_start(prev_block_hash)? {
                return Ok(None);
            }
        } else {
            if !self.epoch_manager.is_next_block_possibly_last_in_epoch(height, prev_block_hash)? {
                return Ok(None);
            }
            if !self
                .epoch_manager
                .can_reshard(prev_block_hash, config.min_epochs_between_resharding)?
            {
                return Ok(None);
            }
        }

        let shard_layout = self.epoch_manager.get_shard_layout(epoch_id)?;
        let shard_uid = ShardUId::from_shard_id_and_layout(shard_id, &shard_layout);
        match check_dynamic_resharding(shard_trie, shard_id, shard_layout, config) {
            Err(FindSplitError::Storage(err)) => Err(err)?,
            Err(err) => {
                DYNAMIC_RESHARDING_FIND_SPLIT_ERRORS
                    .with_label_values(&[&shard_uid.to_string()])
                    .inc();
                tracing::error!(target: "runtime", ?shard_id, ?err, "dynamic resharding check failed");
                Ok(None)
            }
            Ok(split) => Ok(split),
        }
    }

    fn query_epoch_info(
        &self,
        epoch_id: &EpochId,
        block_height: BlockHeight,
        block_hash: CryptoHash,
    ) -> Result<(EpochHeight, ProtocolVersion), crate::near_chain_primitives::error::QueryError>
    {
        let epoch_manager = self.epoch_manager.read();
        let epoch_info = epoch_manager.get_epoch_info(epoch_id).map_err(|err| {
            crate::near_chain_primitives::error::QueryError::from_epoch_error(
                err,
                block_height,
                block_hash,
            )
        })?;
        Ok((epoch_info.epoch_height(), epoch_info.protocol_version()))
    }
}

fn get_epoch_start_height_from_cold_head(
    store: &Store,
    epoch_manager: &EpochManager,
) -> Result<Option<BlockHeight>, Error> {
    let Some(cold_head) = store.get_ser::<Tip>(DBCol::BlockMisc, COLD_HEAD_KEY) else {
        return Ok(None);
    };
    let epoch_start_height = epoch_manager.get_epoch_start_height(&cold_head.last_block_hash)?;
    Ok(Some(epoch_start_height))
}

fn get_epoch_start_height_from_cloud_head_prev_epoch(
    store: &Store,
    epoch_manager: &EpochManager,
) -> Result<Option<BlockHeight>, Error> {
    let Some(prev_epoch_end) = store.cloud_archival_store().writer_prev_epoch_end() else {
        return Ok(None);
    };
    let epoch_start_height = epoch_manager.get_epoch_start_height(&prev_epoch_end)?;
    Ok(Some(epoch_start_height))
}

fn format_total_gas_burnt(gas: Gas) -> String {
    // Rounds up the amount of teragas to hundreds of Tgas.
    // For example 123 Tgas gets rounded up to "200".
    format!("{:.0}", ((gas.as_gas() as f64) / 1e14).ceil() * 100.0)
}

impl RuntimeAdapter for NightshadeRuntime {
    fn store(&self) -> &Store {
        &self.store
    }

    fn get_tries(&self) -> ShardTries {
        self.tries.clone()
    }

    fn get_trie_for_shard(
        &self,
        shard_id: ShardId,
        prev_hash: &CryptoHash,
        state_root: StateRoot,
        use_flat_storage: bool,
    ) -> Result<Trie, Error> {
        let shard_uid = self.get_shard_uid_from_prev_hash(shard_id, prev_hash)?;
        if use_flat_storage {
            Ok(self
                .tries
                .get_trie_with_block_hash_for_shard(shard_uid, state_root, prev_hash, false))
        } else {
            Ok(self.tries.get_trie_for_shard(shard_uid, state_root))
        }
    }

    fn get_view_trie_for_shard(
        &self,
        shard_id: ShardId,
        prev_hash: &CryptoHash,
        state_root: StateRoot,
    ) -> Result<Trie, Error> {
        let shard_uid = self.get_shard_uid_from_prev_hash(shard_id, prev_hash)?;
        Ok(self.tries.get_view_trie_for_shard(shard_uid, state_root))
    }

    fn get_flat_storage_manager(&self) -> FlatStorageManager {
        self.tries.get_flat_storage_manager()
    }

    fn get_shard_limit(&self, protocol_version: ProtocolVersion) -> NumShards {
        self.epoch_manager.read().get_epoch_config(protocol_version).max_num_shards()
    }

    fn validate_tx(
        &self,
        shard_layout: &ShardLayout,
        tx: TransactionEnvelope,
        current_protocol_version: ProtocolVersion,
        receiver_congestion_info: Option<ExtendedCongestionInfo>,
    ) -> Result<ValidatedTransactionEnvelope, (InvalidTxError, TransactionEnvelope)> {
        let runtime_config = self.runtime_config_store.get_config(current_protocol_version);

        if let Some(congestion_info) = receiver_congestion_info {
            let congestion_control = CongestionControl::new(
                runtime_config.congestion_control_config,
                congestion_info.congestion_info,
                congestion_info.missed_chunks_count,
            );
            if let ShardAcceptsTransactions::No(reason) =
                congestion_control.shard_accepts_transactions()
            {
                let shard_id = shard_layout.account_id_to_shard_id(tx.receiver_id()).into();
                let err = match reason {
                    RejectTransactionReason::IncomingCongestion { congestion_level }
                    | RejectTransactionReason::OutgoingCongestion { congestion_level }
                    | RejectTransactionReason::MemoryCongestion { congestion_level } => {
                        InvalidTxError::ShardCongested { shard_id, congestion_level }
                    }
                    RejectTransactionReason::MissedChunks { missed_chunks } => {
                        InvalidTxError::ShardStuck { shard_id, missed_chunks }
                    }
                };
                return Err((err, tx));
            }
        }

        validate_envelope(runtime_config, tx, current_protocol_version)
    }

    fn can_accept_ecc(
        &self,
        shard_layout: &ShardLayout,
        gas_price: Balance,
        state_root: StateRoot,
        validated_ecc: &ValidatedEcc,
        current_protocol_version: ProtocolVersion,
    ) -> Result<(), InvalidTxError> {
        let ecc = validated_ecc.to_ecc();
        let shard_uid = shard_layout.account_id_to_shard_uid(ecc.contract_id());
        let trie = self.tries.get_trie_for_shard(shard_uid, state_root);
        self.check_ecc_at_state(&trie, ecc, gas_price, current_protocol_version)
    }

    fn external_call_cache(&self) -> &ExternalCallCache {
        &self.external_call_cache
    }

    fn can_verify_and_charge_tx(
        &self,
        shard_layout: &ShardLayout,
        gas_price: Balance,
        state_root: StateRoot,
        validated_tx: &ValidatedTransaction,
        current_protocol_version: ProtocolVersion,
        pending_constraints: &PendingConstraints,
    ) -> Result<(), InvalidTxError> {
        let runtime_config = self.runtime_config_store.get_config(current_protocol_version);
        let tx = validated_tx.to_tx();
        let cost = tx_cost(runtime_config, &tx, gas_price)?;
        let shard_uid = shard_layout
            .account_id_to_shard_uid(validated_tx.to_signed_tx().transaction.signer_id());
        let trie = self.tries.get_trie_for_shard(shard_uid, state_root);
        let (signer, authorization) = get_signer_and_authorization(&trie, &validated_tx)?;
        // Here we do not know which block the transaction will be included and
        // therefore use `None` as `block_height` to skip the check on the nonce
        // upper bound.
        let block_height: Option<BlockHeight> = None;

        let gas_key_nonce =
            |nonce_index| get_gas_key_nonce(&trie, tx.signer_id(), tx.public_key(), nonce_index);
        let verdict = verify_and_charge_tx_ephemeral(
            runtime_config,
            &signer,
            authorization.as_tx_authorization_ref(),
            &tx,
            &cost,
            block_height,
            pending_constraints,
            gas_key_nonce,
        )?;

        match verdict {
            TxVerdict::Success(_) => Ok(()),
            TxVerdict::DepositFailed { error, .. } | TxVerdict::Failed(error) => Err(error),
        }
    }

    #[instrument(
        target = "runtime",
        level = "debug",
        "runtime_prepare_transactions",
        skip_all,
        fields(
            height = prev_block.height + 1,
            shard_id = %shard_id,
            tag_block_production = true
        )
    )]
    fn prepare_transactions(
        &self,
        storage_config: RuntimeStorageConfig,
        shard_id: ShardId,
        prev_block: PrepareTransactionsBlockContext,
        transaction_groups: &mut dyn TransactionGroupIterator,
        chain_validate: &dyn Fn(&SignedTransaction) -> bool,
        validate_tx_ttl: &dyn Fn(&SignedTransaction) -> bool,
        time_limits: PrepareTransactionsTimeLimits,
    ) -> Result<(PreparedTransactions, SkippedTransactions), Error> {
        let shard_uid = self.get_shard_uid_from_epoch_id(shard_id, &prev_block.next_epoch_id)?;

        let mut trie = match storage_config.source {
            StorageDataSource::Db => {
                self.tries.get_trie_for_shard(shard_uid, storage_config.state_root)
            }
            StorageDataSource::DbTrieOnly => {
                // If there is no flat storage on disk, use trie but simulate costs with enabled
                // flat storage by not charging gas for trie nodes.
                // WARNING: should never be used in production! Consider this option only for debugging or replaying blocks.
                self.tries.get_trie_for_shard(shard_uid, storage_config.state_root)
            }
            StorageDataSource::Recorded(storage) => {
                Trie::from_recorded_storage(storage, storage_config.state_root)
            }
        };

        // Start recording trie reads to enforce storage proof size limits and potentially provide a
        // proof that the prepared transactions are valid.
        trie = trie.recording_reads_new_recorder();
        let state_update = TrieUpdate::new(trie);

        self.prepare_transactions_extra(
            state_update,
            shard_id,
            prev_block,
            transaction_groups,
            chain_validate,
            validate_tx_ttl,
            HashSet::new(),
            &mut PendingTxCheckResult::always_admit(),
            time_limits,
            None,
            None,
        ) // skip_tx_hashes is empty, so only ECCs that did not run are skipped
    }

    #[instrument(
        target = "runtime",
        level = "debug",
        "runtime_prepare_transactions_extra",
        skip_all,
        fields(
            height = prev_block.height + 1,
            shard_id = %shard_id,
            prepared_transactions_num = tracing::field::Empty,
            skipped_transactions_num = tracing::field::Empty,
            total_gas_burnt = tracing::field::Empty,
            total_size = tracing::field::Empty,
            recorded_storage_size = tracing::field::Empty,
            tag_block_production = true
        )
    )]
    fn prepare_transactions_extra(
        &self,
        storage: TrieUpdate,
        shard_id: ShardId,
        prev_block: PrepareTransactionsBlockContext,
        transaction_groups: &mut dyn TransactionGroupIterator,
        chain_validate: &dyn Fn(&SignedTransaction) -> bool,
        validate_tx_ttl: &dyn Fn(&SignedTransaction) -> bool,
        skip_tx_hashes: HashSet<CryptoHash>,
        check_pending: &mut dyn FnMut(&SignedTransaction) -> PendingTxCheckResult,
        time_limits: PrepareTransactionsTimeLimits,
        cancel: Option<Arc<AtomicBool>>,
        parent_nodes: Option<ParentPostStateNodes>,
    ) -> Result<(PreparedTransactions, SkippedTransactions), Error> {
        let span = tracing::Span::current();
        let start_time = std::time::Instant::now();
        let time_limit = time_limits.total;

        let epoch_id = prev_block.next_epoch_id;
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(&epoch_id)?;
        let runtime_config = self.runtime_config_store.get_config(protocol_version);

        // While the height of the next block that includes the chunk might not be prev_height + 1,
        // using it will result in a more conservative check and will not accidentally allow
        // invalid transactions to be included.
        let next_block_height = prev_block.height + 1;

        // Interim updates for accounts and nonces are written to signer_overlay,
        // not back to the state_update.
        let state_update = TrieUpdateWitnessSizeWrapper::new(storage);
        let mut signer_overlay = SignerOverlay::new();

        // Total amount of gas burnt for converting transactions towards receipts.
        let mut total_gas_burnt = Gas::ZERO;
        let mut total_size = 0u64;

        let transactions_gas_limit = chunk_tx_gas_limit(runtime_config, &prev_block, shard_id);

        let mut prepared_transactions = PreparedTransactions::new();
        let mut skipped_transactions: Vec<ValidatedTransactionEnvelope> = Vec::new();
        let mut num_checked_transactions = 0;

        let deadline = time_limit.map(|limit| start_time + limit);

        let size_limit = runtime_config.witness_config.combined_transactions_size_limit as u64;
        // for metrics only
        let mut rejected_due_to_congestion = 0;
        let mut rejected_invalid_tx = 0;
        let mut rejected_invalid_for_chain = 0;

        // Add signed transactions to the result until some limit is hit or the transactions run
        // out. ECCs come after them, and get the time they leave.
        'add_txs_loop: while let Some(transaction_group_iter) = transaction_groups.next_signed() {
            if total_gas_burnt >= transactions_gas_limit {
                prepared_transactions.limited_by = PrepareTransactionsLimit::Gas;
                break;
            }
            if total_size >= size_limit {
                prepared_transactions.limited_by = PrepareTransactionsLimit::Size;
                break;
            }

            if let Some(time_limit) = &time_limit {
                if start_time.elapsed() >= *time_limit {
                    prepared_transactions.limited_by = PrepareTransactionsLimit::Time;
                    break;
                }
            }

            if state_update.recorded_storage_size() as u64
                > runtime_config.witness_config.new_transactions_validation_state_size_soft_limit
            {
                prepared_transactions.limited_by = PrepareTransactionsLimit::StorageProofSize;
                break;
            }

            if let Some(cancel) = &cancel {
                if cancel.load(Ordering::Relaxed) {
                    prepared_transactions.limited_by = PrepareTransactionsLimit::Cancelled;
                    break;
                }
            }

            // Transactions taken from this group so far this visit.
            let mut examined_from_group = 0usize;

            // Take transactions from this transaction group.
            while let Some(tx_peek) = transaction_group_iter.peek_next() {
                examined_from_group += 1;
                if MAX_TXS_PER_GROUP_PER_VISIT < examined_from_group {
                    break;
                }

                // The time limit has to be checked here and not only between
                // groups. Everything below is work per *peeked* transaction, and a
                // transaction that ends up rejected pays for none of it: it burns
                // no gas and never advances `total_size`, so it is invisible to
                // both budgets above. `MAX_TXS_PER_GROUP_PER_VISIT` bounds the
                // iterations, not the work, since the cost of a peek scales with
                // the transaction's payload.
                if let Some(time_limit) = &time_limit
                    && start_time.elapsed() >= *time_limit
                {
                    prepared_transactions.limited_by = PrepareTransactionsLimit::Time;
                    break 'add_txs_loop;
                }

                // Stop adding transactions if the size limit would be exceeded
                if total_size.saturating_add(tx_peek.size_for_limits()) > size_limit as u64 {
                    prepared_transactions.limited_by = PrepareTransactionsLimit::Size;
                    break 'add_txs_loop;
                }

                // Nonce gap check: if the tx requires sequential nonces and
                // there is a gap, leave it in the pool for a future block
                // rather than popping and discarding it.
                let current_nonce =
                    gap_check_nonce(&state_update.trie_update.trie, &signer_overlay, tx_peek)?;
                if let Some(current_nonce) = current_nonce
                    && tx_peek.nonce().nonce() > current_nonce.saturating_add(1)
                {
                    if !validate_tx_ttl(tx_peek.to_signed_tx()) {
                        transaction_group_iter.next();
                        continue;
                    }
                    break;
                }

                // Take the transaction out of the pool. Please take note that
                // the transaction may still be rejected in which case it will
                // not be returned to the pool. Most notably this may happen
                // under congestion.
                let validated_tx = transaction_group_iter
                    .next()
                    .expect("peek_next() returned Some, so next() should return Some as well");
                num_checked_transactions += 1;

                if skip_tx_hashes.contains(&validated_tx.get_hash()) {
                    skipped_transactions.push(validated_tx.into());
                    continue;
                }

                if !congestion_control_accepts_transaction(
                    self.epoch_manager.as_ref(),
                    &runtime_config,
                    &epoch_id,
                    &prev_block,
                    validated_tx.receiver_id(),
                )? {
                    tracing::trace!(target: "runtime", tx=?validated_tx.get_hash(), "discarding transaction due to congestion");
                    rejected_due_to_congestion += 1;
                    continue;
                }

                // Verifying the transaction is on the same chain and hasn't expired yet.
                if !chain_validate(&validated_tx.to_signed_tx()) {
                    tracing::trace!(target: "runtime", tx=?validated_tx.get_hash(), "discarding transaction that failed chain validation");
                    rejected_invalid_for_chain += 1;
                    continue;
                }

                let nonce_index = validated_tx.nonce().nonce_index();
                let Some((account, key_entry)) = signer_overlay.get_or_load_entry_mut(
                    &state_update,
                    validated_tx.signer_id(),
                    validated_tx.public_key(),
                    nonce_index,
                )?
                else {
                    tracing::trace!(target: "runtime", tx=?validated_tx.get_hash(), "discarding transaction whose signer state is missing");
                    rejected_invalid_tx += 1;
                    continue;
                };

                // Check pending transaction queue constraints.
                let pending_constraints = match check_pending(validated_tx.to_signed_tx()) {
                    PendingTxCheckResult::Admit(constraints) => constraints,
                    PendingTxCheckResult::Skip => {
                        skipped_transactions.push(validated_tx.into());
                        continue;
                    }
                };

                let cost = match tx_cost(
                    runtime_config,
                    &validated_tx.to_tx(),
                    prev_block.next_gas_price,
                ) {
                    Ok(cost) => cost,
                    Err(e) => {
                        tracing::trace!(target: "runtime", tx=?validated_tx.get_hash(), ?e, "discarding transaction that failed cost computation");
                        rejected_invalid_tx += 1;
                        continue;
                    }
                };

                let authorization =
                    TxAuthorizationRef::new(key_entry.access_key.as_ref(), nonce_index);
                let gas_key_nonce = |nonce_index| {
                    let nonce = *key_entry
                        .gas_key_nonces
                        .get(&nonce_index)
                        .expect("loaded by get_or_load_entry_mut");
                    Ok::<_, Infallible>(Some(nonce))
                };
                let Ok(verdict) = verify_and_charge_tx_ephemeral(
                    runtime_config,
                    account,
                    authorization,
                    validated_tx.to_tx(),
                    &cost,
                    Some(next_block_height),
                    &pending_constraints,
                    gas_key_nonce,
                );
                match verdict {
                    TxVerdict::Success(result) => {
                        // Update account, access key, and gas key nonce (if relevant) in the overlay.
                        result.apply(account, key_entry.access_key.as_mut())?;
                        if let Some((idx, nonce)) = result.gas_key_nonce_update() {
                            key_entry.gas_key_nonces.insert(idx, nonce);
                        }
                        signer_overlay.mark_packed(validated_tx.signer_id());
                        tracing::trace!(target: "runtime", tx=?validated_tx.get_hash(), "including transaction that passed validation and verification");
                        total_gas_burnt = total_gas_burnt.checked_add(result.gas_burnt).unwrap();
                        total_size += validated_tx.size_for_limits();
                        prepared_transactions.transactions.push(validated_tx.into());
                        // Take one transaction from this group, no more.
                        break;
                    }
                    TxVerdict::DepositFailed { error, .. } | TxVerdict::Failed(error) => {
                        tracing::trace!(target: "runtime", tx=?validated_tx.get_hash(), ?error, "discarding transaction that failed validation or verification");
                        rejected_invalid_tx += 1;
                    }
                }
            }
        }

        // ECCs go after the signed transactions, and only once there is a feature for them.
        // The gas and the size of the chunk leave room for them, as they have limits of their own.
        // Running out of time, of room in the storage proof, or being cancelled leaves none.
        // TODO(spice): pack ECCs under Spice as well.
        let eccs_allowed = ProtocolFeature::ExternalContractCalls.enabled(protocol_version)
            && !ProtocolFeature::Spice.enabled(protocol_version);
        let room_for_eccs = match prepared_transactions.limited_by {
            PrepareTransactionsLimit::NoMoreTxsInPool
            | PrepareTransactionsLimit::Gas
            | PrepareTransactionsLimit::Size => true,
            PrepareTransactionsLimit::Time
            | PrepareTransactionsLimit::StorageProofSize
            | PrepareTransactionsLimit::Cancelled => false,
        };
        let mut num_eccs_packed = 0;
        let mut num_eccs_refused = 0;
        if eccs_allowed && room_for_eccs && time_limits.ecc.is_positive() {
            let packing = self.pack_eccs(EccPacking {
                state_update: &state_update,
                signer_overlay: &mut signer_overlay,
                transaction_groups,
                skip_tx_hashes: &skip_tx_hashes,
                runtime_config,
                prev_block: &prev_block,
                shard_id,
                epoch_id,
                protocol_version,
                size_left: size_limit.saturating_sub(total_size),
                deadline,
                storage_proof_size_limit: runtime_config
                    .witness_config
                    .new_transactions_validation_state_size_soft_limit,
                time_limit: time_limits.ecc,
                parent_nodes,
                cancel: cancel.as_deref(),
            })?;
            num_eccs_packed = packing.packed.len();
            num_eccs_refused = packing.num_refused;
            total_size += packing.packed.iter().map(|ecc| ecc.get_size()).sum::<u64>();
            prepared_transactions.transactions.extend(packing.packed.into_iter().map(Into::into));
            skipped_transactions.extend(packing.skipped.into_iter().map(Into::into));
            rejected_due_to_congestion += packing.num_rejected_due_to_congestion;
            rejected_invalid_tx += packing.num_rejected_without_contract;
            if let Some(limit) = packing.limited_by {
                prepared_transactions.limited_by = limit;
            }
        }

        #[cfg(feature = "test_features")]
        {
            prepared_transactions.recorded_storage_size = state_update.recorded_storage_size();
        }
        span.record(
            "prepared_transactions_num",
            tracing::field::display(prepared_transactions.transactions.len()),
        );
        span.record(
            "skipped_transactions_num",
            tracing::field::display(skipped_transactions.len()),
        );
        span.record("total_gas_burnt", tracing::field::display(total_gas_burnt));
        span.record("total_size", tracing::field::display(total_size));
        span.record(
            "recorded_storage_size",
            tracing::field::display(state_update.recorded_storage_size()),
        );
        tracing::debug!(target: "runtime", limited_by = ?prepared_transactions.limited_by, valid_count = %prepared_transactions.transactions.len(), %num_checked_transactions, num_eccs_packed, num_eccs_refused, "transaction filtering results");
        let shard_label = shard_id.to_string();
        metrics::PREPARE_TX_SIZE
            .with_label_values(&[shard_label.as_str()])
            .observe(total_size as f64);
        metrics::PREPARE_TX_REJECTED
            .with_label_values(&[shard_label.as_str(), "congestion"])
            .observe(rejected_due_to_congestion as f64);
        metrics::PREPARE_TX_REJECTED
            .with_label_values(&[shard_label.as_str(), "invalid_tx"])
            .observe(rejected_invalid_tx as f64);
        metrics::PREPARE_TX_REJECTED
            .with_label_values(&[shard_label.as_str(), "invalid_block_hash"])
            .observe(rejected_invalid_for_chain as f64);
        metrics::PREPARE_TX_GAS
            .with_label_values(&[shard_label.as_str()])
            .observe(total_gas_burnt.as_gas() as f64);
        metrics::CONGESTION_PREPARE_TX_GAS_LIMIT
            .with_label_values(&[shard_label.as_str()])
            .set(i64::try_from(transactions_gas_limit.as_gas()).unwrap_or(i64::MAX));
        Ok((prepared_transactions, SkippedTransactions(skipped_transactions)))
    }

    fn get_gc_stop_height(&self, block_hash: &CryptoHash) -> BlockHeight {
        static LAST_LOG_TIME: AtomicU64 = AtomicU64::new(0);
        const LOG_THROTTLE_INTERVAL: u64 = 10;

        let result = self.get_gc_stop_height_impl(block_hash);
        match result {
            Ok(gc_stop_height) => gc_stop_height,
            Err(error) => {
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();

                // Only log if LOG_THROTTLE_INTERVAL has passed since the last log
                let last_log = LAST_LOG_TIME.load(Ordering::Relaxed);
                if now - last_log >= LOG_THROTTLE_INTERVAL {
                    LAST_LOG_TIME.store(now, Ordering::Relaxed);

                    tracing::debug!(target: "runtime", ?error, "error when getting the gc stop height, this error may naturally occur after the gc_num_epochs_to_keep config is increased, it should disappear as soon as the node builds up all epochs it wants");
                }

                self.genesis_config.genesis_height
            }
        }
    }

    #[instrument(target = "runtime", level = "info", skip_all, fields(height = block.height, shard_id = %chunk.shard_uid.shard_id()))]
    fn apply_chunk(
        &self,
        storage_config: RuntimeStorageConfig,
        apply_reason: ApplyChunkReason,
        chunk: ApplyChunkShardContext,
        block: ApplyChunkBlockContext,
        receipts: &[Receipt],
        transactions: SignedValidPeriodTransactions,
    ) -> Result<ApplyChunkResult, Error> {
        let shard_id = chunk.shard_uid.shard_id();
        let _timer = metrics::APPLYING_CHUNKS_TIME
            .with_label_values(&[&apply_reason.to_string(), &shard_id.to_string()])
            .start_timer();

        if storage_config.source.requires_memtrie_pin() {
            chunk.memtrie_pin.assert_pinned(
                &self.tries,
                chunk.shard_uid,
                &storage_config.state_root,
            );
        }

        let mut trie = match storage_config.source {
            StorageDataSource::Db => self.get_trie_for_shard(
                shard_id,
                &block.prev_block_hash,
                storage_config.state_root,
                true,
            )?,
            StorageDataSource::DbTrieOnly => {
                // If there is no flat storage on disk, use trie but simulate costs with enabled
                // flat storage by not charging gas for trie nodes.
                // WARNING: should never be used in production! Consider this option only for debugging or replaying blocks.
                self.get_trie_for_shard(
                    shard_id,
                    &block.prev_block_hash,
                    storage_config.state_root,
                    false,
                )?
            }
            StorageDataSource::Recorded(storage) => {
                Trie::from_recorded_storage(storage, storage_config.state_root)
            }
        };

        // StateWitnessSizeLimit: We need to start recording reads if the stateless validation is
        // enabled in the next epoch. We need to save the state transition data in the current epoch
        // to be able to produce the state witness in the next epoch.
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&block.prev_block_hash)?;
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(&epoch_id)?;
        let config = self.runtime_config_store.get_config(protocol_version);

        let proof_limit = config.witness_config.main_storage_proof_size_soft_limit;
        trie = trie.recording_reads_with_proof_size_limit(proof_limit);
        // Under SPICE, `split_children_congestion_info` reads the parent's receipt groups from what
        // the apply of its last chunk before a split records. The apply knows only the prev block,
        // so every apply in the epoch before the split reads them.
        if ProtocolFeature::Spice.enabled(protocol_version) {
            let next_epoch_id =
                self.epoch_manager.get_next_epoch_id_from_prev_block(&block.prev_block_hash)?;
            let next_shard_layout = self.epoch_manager.get_shard_layout(&next_epoch_id)?;
            if let Some([_, _]) = next_shard_layout.get_children_shards_uids(shard_id).as_deref() {
                read_receipt_groups(&trie, &self.epoch_manager.get_shard_layout(&epoch_id)?)?;
            }
        }

        match self.process_state_update(
            trie,
            apply_reason,
            chunk,
            block,
            receipts,
            transactions,
            storage_config.state_patch,
        ) {
            Ok(result) => Ok(result),
            Err(e) => match e {
                Error::StorageError(err) => match &err {
                    StorageError::FlatStorageBlockNotSupported(_)
                    | StorageError::MissingTrieValue(..) => Err(err.into()),
                    _ => panic!("{err}"),
                },
                _ => Err(e),
            },
        }
    }

    fn query(
        &self,
        shard_uid: ShardUId,
        state_root: &StateRoot,
        block_height: BlockHeight,
        block_timestamp: u64,
        prev_block_hash: &CryptoHash,
        block_hash: &CryptoHash,
        epoch_id: &EpochId,
        request: &QueryRequest,
    ) -> Result<QueryResponse, crate::near_chain_primitives::error::QueryError> {
        match request {
            QueryRequest::ViewAccount { account_id } => {
                let account =
                    self.view_account(&shard_uid, *state_root, account_id).map_err(|err| {
                        crate::near_chain_primitives::error::QueryError::from_view_account_error(
                            err,
                            block_height,
                            *block_hash,
                        )
                    })?;
                Ok(QueryResponse {
                    kind: QueryResponseKind::ViewAccount(account.into()),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::ViewCode { account_id } => {
                let (_, current_protocol_version) =
                    self.query_epoch_info(epoch_id, block_height, *block_hash)?;
                let contract_code = self
                    .view_contract_code(&shard_uid, *state_root, account_id, current_protocol_version)
                    .map_err(|err| crate::near_chain_primitives::error::QueryError::from_view_contract_code_error(err, block_height, *block_hash))?;
                let hash = *contract_code.hash();
                let contract_code_view = ContractCodeView { hash, code: contract_code.into_code() };
                Ok(QueryResponse {
                    kind: QueryResponseKind::ViewCode(contract_code_view),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::CallFunction { account_id, method_name, args, state_init } => {
                let mut logs = vec![];
                let (epoch_height, current_protocol_version) =
                    self.query_epoch_info(epoch_id, block_height, *block_hash)?;
                if method_name == ECC_METHOD_NAME {
                    // The call runs as in the next chunk, whose epoch may run a newer version.
                    let epoch_error =
                        |err| QueryError::from_epoch_error(err, block_height, *block_hash);
                    let next_epoch_id = self
                        .epoch_manager
                        .get_epoch_id_from_prev_block(block_hash)
                        .map_err(epoch_error)?;
                    let next_protocol_version = self
                        .epoch_manager
                        .get_epoch_protocol_version(&next_epoch_id)
                        .map_err(epoch_error)?;
                    if ProtocolFeature::ExternalContractCalls.enabled(next_protocol_version) {
                        let call_result = self
                            .view_external_call(
                                shard_uid,
                                *state_root,
                                block_hash,
                                epoch_id,
                                next_protocol_version,
                                account_id,
                                args.as_ref(),
                                state_init.as_ref(),
                            )
                            .map_err(|err| err.into_query_error(block_height, *block_hash))?;
                        return Ok(QueryResponse {
                            kind: QueryResponseKind::CallResult(call_result),
                            block_height,
                            block_hash: *block_hash,
                        });
                    }
                }

                let call_function_result = self
                    .call_function(
                        &shard_uid,
                        *state_root,
                        block_height,
                        block_timestamp,
                        prev_block_hash,
                        epoch_height,
                        epoch_id,
                        account_id,
                        method_name,
                        args.as_ref(),
                        state_init.as_ref(),
                        &mut logs,
                        self.epoch_manager.as_ref(),
                        current_protocol_version,
                    )
                    .map_err(|err| {
                        crate::near_chain_primitives::error::QueryError::from_call_function_error(
                            err,
                            block_height,
                            *block_hash,
                        )
                    })?;
                Ok(QueryResponse {
                    kind: QueryResponseKind::CallResult(CallResult {
                        result: call_function_result,
                        logs,
                    }),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::ViewState { account_id, prefix, after_key, limit, include_proof } => {
                let view_state_result = self
                    .view_state(
                        &shard_uid,
                        *state_root,
                        account_id,
                        prefix.as_ref(),
                        after_key.as_ref().map(|k| k.as_ref()),
                        *limit,
                        *include_proof,
                    )
                    .map_err(|err| {
                        crate::near_chain_primitives::error::QueryError::from_view_state_error(
                            err,
                            block_height,
                            *block_hash,
                        )
                    })?;
                Ok(QueryResponse {
                    kind: QueryResponseKind::ViewState(view_state_result),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::ViewAccessKeyList { account_id, after_key, limit } => {
                let (access_key_list, last_key) = self
                    .view_access_keys(
                        &shard_uid,
                        *state_root,
                        account_id,
                        after_key.as_ref(),
                        *limit,
                    )
                    .map_err(|err| {
                        crate::near_chain_primitives::error::QueryError::from_view_access_key_error(
                            err,
                            block_height,
                            *block_hash,
                        )
                    })?;
                let keys = access_key_list
                    .into_iter()
                    .map(|(public_key, access_key)| {
                        AccessKeyInfoView::new(public_key, access_key.into())
                    })
                    .collect();
                Ok(QueryResponse {
                    kind: QueryResponseKind::AccessKeyList(AccessKeyList { keys, last_key }),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::ViewAccessKey { account_id, public_key } => {
                let access_key = self
                    .view_access_key(&shard_uid, *state_root, account_id, public_key)
                    .map_err(|err| {
                        crate::near_chain_primitives::error::QueryError::from_view_access_key_error(
                            err,
                            block_height,
                            *block_hash,
                        )
                    })?;
                Ok(QueryResponse {
                    kind: QueryResponseKind::AccessKey(access_key.into()),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::ViewGasKeyNonces { account_id, public_key } => {
                let gas_key_nonces = self
                    .view_gas_key_nonces(&shard_uid, *state_root, account_id, public_key)
                    .map_err(|err| {
                        crate::near_chain_primitives::error::QueryError::from_view_gas_key_nonces_error(
                            err,
                            block_height,
                            *block_hash,
                        )
                    })?;
                Ok(QueryResponse {
                    kind: QueryResponseKind::GasKeyNonces(GasKeyNoncesView {
                        nonces: gas_key_nonces,
                    }),
                    block_height,
                    block_hash: *block_hash,
                })
            }
            QueryRequest::ViewGlobalContractCode { code_hash } => self
                .query_view_global_contract_code(
                    GlobalContractIdentifier::CodeHash(*code_hash),
                    shard_uid,
                    state_root,
                    block_height,
                    block_hash,
                ),
            QueryRequest::ViewGlobalContractCodeByAccountId { account_id } => self
                .query_view_global_contract_code(
                    GlobalContractIdentifier::AccountId(account_id.clone()),
                    shard_uid,
                    state_root,
                    block_height,
                    block_hash,
                ),
        }
    }

    // Wrapper to get the metrics.
    fn obtain_state_part(
        &self,
        shard_id: ShardId,
        prev_hash: &CryptoHash,
        state_root: &StateRoot,
        part_id: StatePartId,
    ) -> Result<StatePart, Error> {
        let _span = tracing::debug_span!(
            target: "runtime",
            "obtain_state_part",
            part_idx = part_id.index,
            %shard_id,
            %prev_hash,
            ?state_root,
            num_parts = part_id.total)
        .entered();
        let instant = Instant::now();
        let res = self.obtain_state_part_impl(shard_id, prev_hash, state_root, part_id);
        let elapsed = instant.elapsed();
        let is_ok = if res.is_ok() { "ok" } else { "error" };
        metrics::STATE_SYNC_OBTAIN_PART_DELAY
            .with_label_values(&[shard_id.to_string().as_str(), is_ok])
            .observe(elapsed.as_secs_f64());
        res
    }

    fn validate_state_part(
        &self,
        shard_id: ShardId,
        state_root: &StateRoot,
        part_id: StatePartId,
        part: &StatePart,
    ) -> StatePartValidationResult {
        let instant = Instant::now();
        let res = self.validate_state_part_impl(state_root, part_id, part);
        let elapsed = instant.elapsed();
        let is_ok = match res {
            StatePartValidationResult::Valid => "ok",
            StatePartValidationResult::Invalid => "error",
        };
        metrics::STATE_SYNC_VALIDATE_PART_DELAY
            .with_label_values(&[shard_id.to_string().as_str(), is_ok])
            .observe(elapsed.as_secs_f64());
        res
    }

    fn apply_state_part(
        &self,
        shard_id: ShardId,
        state_root: &StateRoot,
        part_id: StatePartId,
        part: &StatePart,
        epoch_id: &EpochId,
    ) -> Result<(), Error> {
        let _timer = metrics::STATE_SYNC_APPLY_PART_DELAY
            .with_label_values(&[&shard_id.to_string()])
            .start_timer();

        let part = part
            .to_partial_state()
            .expect("Part was already validated earlier, so could never fail here");
        let ApplyStatePartResult { trie_changes, flat_state_delta, contract_codes } =
            Trie::apply_state_part(state_root, part_id, part);
        let tries = self.get_tries();
        let shard_uid = self.get_shard_uid_from_epoch_id(shard_id, epoch_id)?;
        let mut store_update = tries.store_update();
        tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        tracing::trace!(target: "chain", %shard_id, values_count = %flat_state_delta.len(), "inserting values to flat storage");
        // TODO: `apply_to_flat_state` inserts values with random writes, which can be time consuming.
        //       Optimize taking into account that flat state values always correspond to a consecutive range of keys.
        flat_state_delta.apply_to_flat_state(&mut store_update.flat_store_update(), shard_uid);
        self.precompile_contracts(epoch_id, contract_codes)?;
        store_update.commit();
        Ok(())
    }

    /// `block_hash` is a block whose `prev_state_root` is `state_root`
    fn get_state_root_node(
        &self,
        shard_id: ShardId,
        block_hash: &CryptoHash,
        state_root: &StateRoot,
    ) -> Result<StateRootNode, Error> {
        let epoch_id = self.epoch_manager.get_epoch_id(block_hash)?;
        let shard_uid = self.get_shard_uid_from_epoch_id(shard_id, &epoch_id)?;
        self.tries
            .get_view_trie_for_shard(shard_uid, *state_root)
            .retrieve_root_node()
            .map_err(Into::into)
    }

    fn validate_state_root_node(
        &self,
        state_root_node: &StateRootNode,
        state_root: &StateRoot,
    ) -> StateRootNodeValidationResult {
        if state_root == &Trie::EMPTY_ROOT {
            return if state_root_node == &StateRootNode::empty() {
                StateRootNodeValidationResult::Valid
            } else {
                StateRootNodeValidationResult::Invalid
            };
        }
        if hash(&state_root_node.data) != *state_root {
            return StateRootNodeValidationResult::Invalid;
        }
        match Trie::get_memory_usage_from_serialized(&state_root_node.data) {
            Ok(memory_usage) => {
                if memory_usage == state_root_node.memory_usage {
                    StateRootNodeValidationResult::Valid
                } else {
                    StateRootNodeValidationResult::Invalid
                }
            }
            Err(_) => StateRootNodeValidationResult::Invalid, // Invalid state_root_node
        }
    }

    fn get_runtime_config(&self, protocol_version: ProtocolVersion) -> &RuntimeConfig {
        self.runtime_config_store.get_config(protocol_version)
    }

    fn get_protocol_config(&self, epoch_id: &EpochId) -> Result<ProtocolConfig, Error> {
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(epoch_id)?;
        let shard_layout = self.epoch_manager.get_shard_layout(epoch_id)?;
        let mut genesis_config = self.genesis_config.clone();
        genesis_config.protocol_version = protocol_version;

        let epoch_config = self.epoch_manager.get_epoch_config(epoch_id)?;
        genesis_config.epoch_length = epoch_config.epoch_length;
        genesis_config.num_block_producer_seats = epoch_config.num_block_producer_seats;
        genesis_config.block_producer_kickout_threshold =
            epoch_config.block_producer_kickout_threshold;
        genesis_config.chunk_producer_kickout_threshold =
            epoch_config.chunk_producer_kickout_threshold;
        genesis_config.chunk_validator_only_kickout_threshold =
            epoch_config.chunk_validator_only_kickout_threshold;
        genesis_config.target_validator_mandates_per_shard =
            epoch_config.target_validator_mandates_per_shard;
        genesis_config.max_kickout_stake_perc = epoch_config.validator_max_kickout_stake_perc;
        genesis_config.online_min_threshold = epoch_config.online_min_threshold;
        genesis_config.online_max_threshold = epoch_config.online_max_threshold;
        genesis_config.fishermen_threshold = epoch_config.fishermen_threshold;
        genesis_config.minimum_stake_divisor = epoch_config.minimum_stake_divisor;
        genesis_config.protocol_upgrade_stake_threshold =
            epoch_config.protocol_upgrade_stake_threshold;
        genesis_config.shard_layout = shard_layout;
        genesis_config.minimum_validators_per_shard = epoch_config.minimum_validators_per_shard;
        genesis_config.minimum_stake_ratio = epoch_config.minimum_stake_ratio;
        genesis_config.shuffle_shard_assignment_for_chunk_producers =
            epoch_config.shuffle_shard_assignment_for_chunk_producers;
        genesis_config.max_inflation_rate = epoch_config.max_inflation_rate;

        let runtime_config =
            self.runtime_config_store.get_config(protocol_version).as_ref().clone();
        Ok(ProtocolConfig { genesis_config, runtime_config })
    }

    fn will_shard_layout_change_next_epoch(&self, parent_hash: &CryptoHash) -> Result<bool, Error> {
        Ok(self.epoch_manager.will_shard_layout_change(parent_hash)?)
    }

    fn compiled_contract_cache(&self) -> &dyn ContractRuntimeCache {
        self.compiled_contract_cache.as_ref()
    }

    fn on_protocol_version_update(&self, new_protocol_version: ProtocolVersion) {
        let cache = self.compiled_contract_cache.handle();
        let job = move || cache.on_protocol_version_update(new_protocol_version);
        background_runtime_tasks().spawn_boxed(Box::new(job));
    }

    fn precompile_contracts(
        &self,
        epoch_id: &EpochId,
        contract_codes: Vec<ContractCode>,
    ) -> Result<(), Error> {
        let _span = tracing::debug_span!(
            target: "runtime",
            "precompile_contracts",
            num_contracts = contract_codes.len())
        .entered();
        if contract_codes.is_empty() {
            return Ok(());
        }
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(epoch_id)?;
        let runtime_config = self.runtime_config_store.get_config(protocol_version);
        let compilation_pool = if compiler_daemon::is_daemon_configured() {
            background_contract_compilation_pool()
        } else {
            contract_compilation_pool()
        };
        let (tx, rx) = std::sync::mpsc::channel();
        for code in contract_codes {
            let tx = tx.clone();
            let config = Arc::clone(&runtime_config.wasm_config);
            let cache = self.compiled_contract_cache.handle();
            compilation_pool.spawn_boxed(Box::new(move || {
                precompile_contract_with_priority(
                    &code,
                    config,
                    Some(&*cache),
                    CompilePriority::Background,
                )
                .ok();
                let _ = tx.send(());
            }));
        }
        drop(tx);
        while rx.recv().is_ok() {}
        Ok(())
    }
}

/// The current nonce for a transaction that requires strict nonce ordering, or
/// `Ok(None)` when no such check applies to it.
///
/// Against that nonce the caller sorts the transaction into one of three
/// outcomes: `tx_nonce <= current` is left to full validation to reject,
/// `tx_nonce == current + 1` is accepted, and `tx_nonce > current + 1` is kept
/// in the pool for a later chunk rather than popped and discarded, so that a
/// sequential sender does not lose the rest of its queue.
///
/// Strict ordering is required by a transaction declaring `NonceMode::Strict`,
/// and by a self-signed state init, which is charged with strict semantics
/// whatever it declared (see `verify_and_charge_bootstrap_tx_ephemeral`) and so
/// takes part even as a V0 transaction, which cannot declare a mode at all.
///
/// Prefers the overlay, which already carries this chunk's updates; otherwise
/// reads through a throwaway trie recorder, so a transaction that will not be
/// included does not inflate the recorded witness size. Caches nothing.
/// `Ok(None)` for a nonce that is not in state, leaving that rejection to full
/// validation.
fn gap_check_nonce(
    trie: &Trie,
    signer_overlay: &SignerOverlay,
    tx: &ValidatedTransaction,
) -> Result<Option<Nonce>, StorageError> {
    let account_id = tx.signer_id();
    // A bootstrap's nonce sits on the account rather than on a key, and only
    // while the account is uninitialized. Reading it for anything else would
    // hold a junk transaction until its TTL expires, since that nonce can
    // authorize nothing but the bootstrap itself.
    if tx.to_tx().is_state_init_bootstrap() {
        if let Some(nonce) = signer_overlay.cached_bootstrap_nonce(account_id) {
            return Ok(Some(nonce));
        }
        let throwaway_trie = trie.recording_reads_new_recorder();
        if let Some(account) = get_account(&throwaway_trie, account_id)?
            && let Some(nonce) = account.bootstrap_nonce()
        {
            return Ok(Some(nonce));
        }
        // The account is already initialized, so this is an ordinary
        // transaction against its keys, under the mode it declared itself.
    }

    if tx.nonce_mode() != NonceMode::Strict {
        return Ok(None);
    }
    let public_key = tx.public_key();
    let nonce_index = tx.nonce().nonce_index();
    if let Some(nonce) = signer_overlay.cached_nonce(account_id, public_key, nonce_index) {
        return Ok(Some(nonce));
    }
    let throwaway_trie = trie.recording_reads_new_recorder();
    if let Some(idx) = nonce_index {
        return get_gas_key_nonce(&throwaway_trie, account_id, public_key, idx);
    }
    Ok(get_access_key(&throwaway_trie, account_id, public_key)?.map(|access_key| access_key.nonce))
}

/// How much gas of the next chunk we want to spend on converting new
/// transactions to receipts.
fn chunk_tx_gas_limit(
    runtime_config: &RuntimeConfig,
    prev_block: &PrepareTransactionsBlockContext,
    shard_id: ShardId,
) -> Gas {
    // The own congestion may be None when a new shard is created, or when the
    // feature is just being enabled. Using the default (no congestion) is a
    // reasonable choice in this case.
    let own_congestion = prev_block.congestion_info.get(&shard_id).cloned();
    let own_congestion = own_congestion.unwrap_or_default();

    let congestion_control = CongestionControl::new(
        runtime_config.congestion_control_config,
        own_congestion.congestion_info,
        own_congestion.missed_chunks_count,
    );
    congestion_control.process_tx_limit()
}

/// What the producer gives `NightshadeRuntime::pack_eccs`.
struct EccPacking<'a> {
    state_update: &'a TrieUpdateWitnessSizeWrapper,
    signer_overlay: &'a mut SignerOverlay,
    transaction_groups: &'a mut dyn TransactionGroupIterator,
    skip_tx_hashes: &'a HashSet<CryptoHash>,
    runtime_config: &'a Arc<RuntimeConfig>,
    prev_block: &'a PrepareTransactionsBlockContext,
    shard_id: ShardId,
    /// The epoch of the block the chunk is for.
    epoch_id: EpochId,
    protocol_version: ProtocolVersion,
    /// How many more bytes the chunk takes.
    size_left: u64,
    /// When the preparation of the chunk as a whole is over, if it is limited.
    deadline: Option<Instant>,
    /// No more ECCs go into the chunk once the state read by the preparation is larger than this.
    storage_proof_size_limit: u64,
    /// The most time that ECCs may take.
    time_limit: Duration,
    /// Set when the state of the preparation is the post state of the parent chunk before its
    /// changes are in a trie, as in early preparation. The parent's apply sends the nodes it added
    /// here, and ECCs run on a trie that has them.
    parent_nodes: Option<ParentPostStateNodes>,
    cancel: Option<&'a AtomicBool>,
}

/// What the first run of ECCs goes on top of, see `NightshadeRuntime::first_ecc_run`. Without it
/// no ECC runs, and the one that was about to run stays in the pool.
struct FirstRunState {
    state: TrieUpdate,
    /// When the time for ECCs ends now, and whether they have the whole of it. Set if the
    /// preparation waited for the state, as the time for ECCs starts when it is there.
    restarted_time: Option<(Instant, bool)>,
}

/// Why there is no state for ECCs to run on.
#[derive(Debug, Clone, Copy)]
enum NoState {
    /// The nodes of the parent chunk did not come in time.
    TimedOut,
    Cancelled,
    /// The apply of the parent chunk ended without sending the nodes.
    Lost,
}

impl NoState {
    /// What stopped the preparation, if anything did: not the loss of the nodes, which leaves the
    /// signed transactions as they are.
    fn limit(self) -> Option<PrepareTransactionsLimit> {
        match self {
            Self::TimedOut => Some(PrepareTransactionsLimit::Time),
            Self::Cancelled => Some(PrepareTransactionsLimit::Cancelled),
            Self::Lost => None,
        }
    }

    /// The `result` label of `ECC_DRY_RUNS`.
    fn label(self) -> &'static str {
        match self {
            Self::TimedOut => "state_timed_out",
            Self::Cancelled => "state_cancelled",
            Self::Lost => "state_lost",
        }
    }
}

/// How often the wait for the nodes of the parent chunk looks at the deadline and at `cancel`.
const NEW_NODES_POLL_INTERVAL: StdDuration = StdDuration::from_millis(5);

/// Waits for the parent chunk's apply to send the nodes it added, until `deadline`.
fn wait_for_new_nodes(
    receiver: &Receiver<PostStateNodes>,
    deadline: Instant,
    cancel: Option<&AtomicBool>,
) -> Result<PostStateNodes, NoState> {
    loop {
        if cancel.is_some_and(|cancel| cancel.load(Ordering::Relaxed)) {
            return Err(NoState::Cancelled);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            // They may have come while the clock was read.
            return match receiver.try_recv() {
                Ok(nodes) => Ok(nodes),
                Err(TryRecvError::Empty) => Err(NoState::TimedOut),
                Err(TryRecvError::Disconnected) => Err(NoState::Lost),
            };
        }
        match receiver.recv_timeout(left.min(NEW_NODES_POLL_INTERVAL)) {
            Ok(nodes) => return Ok(nodes),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Err(NoState::Lost),
        }
    }
}

/// When the time for ECCs ends, and whether they have the whole `time_limit`: they don't if the
/// time limit of the whole preparation, `deadline`, comes first.
fn ecc_time(deadline: Option<Instant>, time_limit: Duration) -> (Instant, bool) {
    let share_end = Instant::now() + time_limit;
    match deadline {
        Some(deadline) if deadline < share_end => (deadline, false),
        _ => (share_end, true),
    }
}

/// What the run of an ECC on the thread for ECCs hands back.
struct EccRunOutput {
    dry_run: EccDryRun,
    /// The state the run went on top of, with what the run read.
    state: TrieUpdate,
    /// The chunk's shares with the call counted, whatever came of it.
    shares: ExternalCallsInChunk,
}

/// What `NightshadeRuntime::pack_eccs` came to.
#[derive(Default)]
struct EccPackingResult {
    /// The ECCs that their contracts accept, in the order of their runs.
    packed: Vec<ValidatedEcc>,
    /// ECCs to put back into the pool: the ones that went into the previous chunk, which is not
    /// in a block yet, and the ones that were late.
    skipped: Vec<ValidatedEcc>,
    /// Set when the packing has to stop altogether.
    limited_by: Option<PrepareTransactionsLimit>,
    num_rejected_due_to_congestion: usize,
    num_rejected_without_contract: usize,
    /// ECCs dropped because their contracts refuse them.
    num_refused: usize,
}

/// The error for a run of an ECC that fails with an error of the runtime. As in apply, an
/// invalid transaction is the only error that refuses a call. A run never produces one, so every
/// error fails the preparation. The others are not the fault of the call: they come from the node,
/// or from a state that should not be.
fn ecc_run_error(err: RuntimeError) -> Error {
    match err {
        RuntimeError::StorageError(err) => Error::StorageError(err),
        RuntimeError::ValidatorError(err) => err.into(),
        err @ (RuntimeError::InvalidTxError(_)
        | RuntimeError::UnexpectedIntegerOverflow(_)
        | RuntimeError::ReceiptValidationError(_)
        | RuntimeError::ExecutionInvariantBroken(_)
        | RuntimeError::ExternalCallWithoutRecorder) => {
            Error::Other(format!("failed to run an ECC: {err}"))
        }
    }
}

/// What visiting a group of ECCs to one contract came to.
#[derive(Default)]
struct EccGroupVisit {
    /// The first ECC of the group that fits into the chunk. A contract gets one ECC per chunk.
    packed: Option<ValidatedEcc>,
    /// ECCs to put back into the pool, as they are in `skip_tx_hashes`: they went into the
    /// previous chunk, which is not in a block yet.
    skipped: Vec<ValidatedEcc>,
    /// Set when the packing has to stop altogether, as the time is up.
    limited_by: Option<PrepareTransactionsLimit>,
    /// ECCs dropped because the contract's shard is congested.
    num_rejected_due_to_congestion: usize,
    /// ECCs dropped because the account has no contract.
    num_rejected_without_contract: usize,
}

/// Goes through a group of ECCs to one contract, in the order they came, and takes the first one
/// that can go into the chunk. The ones before it are dropped if nobody can run them or they
/// repeat a call that ran, or put aside if they are in `skip_tx_hashes`. The ones after it stay in the group, and so does one
/// that does not fit in `size_left`, the room left in the chunk, or would break the rules on
/// the chunk's ECCs taken together (`external_calls`). Takes nothing if the chunk holds an ECC
/// to the contract already, or if the chunk is for the first block of an epoch and the contract
/// is an account that apply's update of the validators' accounts changes (see
/// `is_updated_at_epoch_start`): apply runs the update first, and the dry run does not, so it
/// could reach another verdict. The calls wait in the group for the next chunk. The ECC it takes
/// is not added to `external_calls`: the caller adds it once it is packed, which may not happen,
/// as the contract may refuse it.
fn take_ecc_from_group(
    group: &mut EccGroup,
    state_update: &dyn TrieAccess,
    skip_tx_hashes: &HashSet<CryptoHash>,
    is_recent_repeat: &dyn Fn(&CryptoHash) -> bool,
    external_calls: &mut ExternalCallsValidity,
    epoch_manager: &dyn EpochManagerAdapter,
    runtime_config: &RuntimeConfig,
    protocol_treasury_account: &AccountId,
    epoch_id: &EpochId,
    prev_block: &PrepareTransactionsBlockContext,
    size_left: u64,
    deadline: Option<Instant>,
) -> Result<EccGroupVisit, Error> {
    let mut visit = EccGroupVisit::default();
    // All of the group is for the same contract.
    let Some(contract_id) = group.peek_next().map(|ecc| ecc.contract_id()) else {
        return Ok(visit);
    };
    if external_calls.has_call_to(contract_id) {
        return Ok(visit);
    }
    let contract_id = contract_id.clone();
    if prev_block.starts_new_epoch
        && is_updated_at_epoch_start(state_update, &contract_id, protocol_treasury_account)?
    {
        tracing::trace!(target: "runtime", %contract_id, "holding back ECCs to an account that the epoch start updates");
        return Ok(visit);
    }

    // Congestion control gives one answer for the whole group, so it is asked once, at the first
    // call that needs it.
    let mut group_accepted_by_congestion_control: Option<bool> = None;
    let mut num_examined = 0;
    while let Some(ecc) = group.peek_next() {
        num_examined += 1;
        if MAX_TXS_PER_GROUP_PER_VISIT < num_examined {
            break;
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            visit.limited_by = Some(PrepareTransactionsLimit::Time);
            break;
        }
        if skip_tx_hashes.contains(ecc.hash_without_state_init()) {
            visit.skipped.extend(group.next());
            continue;
        }
        // A repeat of a call that already ran leaves the pool unpacked.
        if is_recent_repeat(ecc.hash_without_state_init()) {
            let ecc =
                group.next().expect("peek_next() returned Some, so next() should return Some");
            tracing::trace!(target: "runtime", tx=?ecc.get_hash(), "discarding a repeat of an ECC that ran");
            continue;
        }
        // Only the chunk that has room for it takes it. The others in the group wait behind it.
        if ecc.get_size() > size_left {
            break;
        }
        if external_calls.reserve(ecc.to_ecc()).is_err() {
            break;
        }
        // Not between popping the ECC and putting it somewhere: an error must not lose it.
        let accepted_by_congestion_control = match group_accepted_by_congestion_control {
            Some(accepted) => accepted,
            None => {
                let accepted = congestion_control_accepts_transaction(
                    epoch_manager,
                    runtime_config,
                    epoch_id,
                    prev_block,
                    &contract_id,
                )?;
                *group_accepted_by_congestion_control.insert(accepted)
            }
        };
        if !accepted_by_congestion_control {
            let ecc =
                group.next().expect("peek_next() returned Some, so next() should return Some");
            tracing::trace!(target: "runtime", tx=?ecc.get_hash(), "discarding ECC due to congestion");
            visit.num_rejected_due_to_congestion += 1;
            continue;
        }
        // Check each call, not once per group: one call to an account may carry its state init
        // and the next one may not.
        let can_run = call_can_run_at_account(state_update, ecc.to_ecc())?;
        let ecc = group.next().expect("peek_next() returned Some, so next() should return Some");
        if !can_run {
            tracing::trace!(target: "runtime", tx=?ecc.get_hash(), "discarding ECC to an account with no contract");
            visit.num_rejected_without_contract += 1;
            continue;
        }
        visit.packed = Some(ecc);
        break;
    }
    Ok(visit)
}

/// Whether an update of the validators' accounts at the start of an epoch may change the
/// account. True iff the account is treasury or locked balance is above zero.
fn is_updated_at_epoch_start(
    state_update: &dyn TrieAccess,
    account_id: &AccountId,
    protocol_treasury_account: &AccountId,
) -> Result<bool, StorageError> {
    if account_id == protocol_treasury_account {
        return Ok(true);
    }
    let account = get_account(state_update, account_id)?;
    Ok(account.is_some_and(|account| account.locked() > Balance::ZERO))
}

/// Returns true if the transaction passes the congestion control checks. The
/// transaction will be accepted if the receiving shard is not congested or its
/// congestion level is below the threshold.
fn congestion_control_accepts_transaction(
    epoch_manager: &dyn EpochManagerAdapter,
    runtime_config: &RuntimeConfig,
    epoch_id: &EpochId,
    prev_block: &PrepareTransactionsBlockContext,
    receiver_id: &AccountId,
) -> Result<bool, Error> {
    let receiving_shard = account_id_to_shard_id(epoch_manager, receiver_id, &epoch_id)?;
    let congestion_info = prev_block.congestion_info.get(&receiving_shard);
    let Some(congestion_info) = congestion_info else {
        return Ok(true);
    };

    let congestion_control = CongestionControl::new(
        runtime_config.congestion_control_config,
        congestion_info.congestion_info,
        congestion_info.missed_chunks_count,
    );
    let shard_accepts_transactions = congestion_control.shard_accepts_transactions();
    Ok(shard_accepts_transactions.is_yes())
}

/// Check if the given shard should be split based on `DynamicReshardingConfig` thresholds.
/// Checks (in priority order): max shard count, force-split list, block-split list,
/// memory threshold, and minimum child size. Returns `Some(TrieSplit)` on approval.
fn check_dynamic_resharding(
    shard_trie: &Trie,
    shard_id: ShardId,
    shard_layout: ShardLayout,
    config: &DynamicReshardingConfig,
) -> Result<Option<TrieSplit>, FindSplitError> {
    let shard_uid = ShardUId::from_shard_id_and_layout(shard_id, &shard_layout);
    let mem_usage = total_mem_usage(shard_trie)?;

    DYNAMIC_RESHARDING_SHARD_MEMORY_USAGE
        .with_label_values(&[&shard_uid.to_string()])
        .set(mem_usage as i64);
    DYNAMIC_RESHARDING_MEMORY_USAGE_THRESHOLD.set(config.memory_usage_threshold as i64);
    DYNAMIC_RESHARDING_MIN_CHILD_MEMORY_USAGE.set(config.min_child_memory_usage as i64);
    DYNAMIC_RESHARDING_MAX_NUMBER_OF_SHARDS.set(config.max_number_of_shards as i64);

    if shard_layout.num_shards() >= config.max_number_of_shards {
        return Ok(None);
    }
    // maximum number of shards takes precedence over force-split – DO NOT REORDER
    if config.force_split_shards.contains(&shard_id) {
        return Ok(Some(find_trie_split(shard_trie)?));
    }
    if config.block_split_shards.contains(&shard_id) {
        return Ok(None);
    }

    if mem_usage < config.memory_usage_threshold {
        return Ok(None);
    }
    let trie_split = find_trie_split(shard_trie)?;
    if trie_split.left_memory < config.min_child_memory_usage {
        return Ok(None);
    }
    if trie_split.right_memory < config.min_child_memory_usage {
        return Ok(None);
    }
    Ok(Some(trie_split))
}

impl near_runtime::adapter::ViewRuntimeAdapter for NightshadeRuntime {
    fn view_account(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
    ) -> Result<Account, near_runtime::state_viewer::errors::ViewAccountError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        self.trie_viewer.view_account(&state_update, account_id)
    }

    fn view_contract_code(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        current_protocol_version: ProtocolVersion,
    ) -> Result<ContractCode, near_runtime::state_viewer::errors::ViewContractCodeError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        self.trie_viewer.view_account_contract_code(
            &state_update,
            account_id,
            clamp_to_supported_protocol_version(current_protocol_version),
            &self.genesis_config.chain_id,
        )
    }

    fn call_function(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        height: BlockHeight,
        block_timestamp: u64,
        prev_block_hash: &CryptoHash,
        epoch_height: EpochHeight,
        epoch_id: &EpochId,
        contract_id: &AccountId,
        method_name: &str,
        args: &[u8],
        state_init: Option<&StateInitView>,
        logs: &mut Vec<String>,
        epoch_info_provider: &dyn EpochInfoProvider,
        current_protocol_version: ProtocolVersion,
    ) -> Result<Vec<u8>, near_runtime::state_viewer::errors::CallFunctionError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        let view_state = ViewApplyState {
            shard_id: shard_uid.shard_id(),
            block_height: height,
            prev_block_hash: *prev_block_hash,
            epoch_id: *epoch_id,
            epoch_height,
            block_timestamp,
            current_protocol_version: clamp_to_supported_protocol_version(current_protocol_version),
            cache: Some(self.compiled_contract_cache.handle()),
        };
        self.trie_viewer.call_function(
            state_update,
            view_state,
            contract_id,
            method_name,
            args,
            state_init,
            logs,
            epoch_info_provider,
        )
    }

    fn view_access_key(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        public_key: &PublicKey,
    ) -> Result<AccessKey, near_runtime::state_viewer::errors::ViewAccessKeyError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        self.trie_viewer.view_access_key(&state_update, account_id, public_key)
    }

    fn view_access_keys(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        after: Option<&PublicKeyHandle>,
        limit: Option<NonZeroU32>,
    ) -> Result<
        (Vec<(PublicKeyHandle, AccessKey)>, Option<PublicKeyHandle>),
        near_runtime::state_viewer::errors::ViewAccessKeyError,
    > {
        let trie = self.tries.get_view_trie_for_shard(*shard_uid, state_root);
        self.trie_viewer.view_access_keys(&trie, account_id, after, limit)
    }

    fn view_gas_key_nonces(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        public_key: &PublicKey,
    ) -> Result<Vec<Nonce>, near_runtime::state_viewer::errors::ViewGasKeyNoncesError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        self.trie_viewer.view_gas_key_nonces(&state_update, account_id, public_key)
    }

    fn view_state(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        limit: Option<NonZeroU32>,
        include_proof: bool,
    ) -> Result<ViewStateResult, near_runtime::state_viewer::errors::ViewStateError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        self.trie_viewer.view_state(
            &state_update,
            account_id,
            prefix,
            after_key,
            limit,
            include_proof,
        )
    }

    fn view_global_contract_code(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        identifier: GlobalContractIdentifier,
    ) -> Result<ContractCode, near_runtime::state_viewer::errors::ViewContractCodeError> {
        let state_update = self.tries.new_trie_update_view(*shard_uid, state_root);
        self.trie_viewer.view_global_contract_code(&state_update, identifier)
    }
}

/// Why a view call of the external call method returned no result.
enum ViewExternalCallError {
    /// The contract refused the call, with the logs of its run.
    Refused(Box<TxExecutionError>, Vec<String>),
    InvalidStateInit(ActionsValidationError),
    Internal(Error),
}

impl ViewExternalCallError {
    /// A call refused before its run, which logs nothing. A storage error is the node's own
    /// failure, not a refusal.
    fn refused_before_run(error: InvalidTxError) -> Self {
        match error {
            InvalidTxError::StorageError(error) => Self::Internal(error.into()),
            error => Self::Refused(Box::new(error.into()), vec![]),
        }
    }

    fn into_query_error(self, block_height: BlockHeight, block_hash: CryptoHash) -> QueryError {
        match self {
            Self::Refused(error, logs) => {
                QueryError::ExternalCallRefused { error, logs, block_height, block_hash }
            }
            Self::InvalidStateInit(error) => {
                QueryError::InvalidStateInit { error: Box::new(error), block_height, block_hash }
            }
            Self::Internal(error) => QueryError::InternalError {
                error_message: error.to_string(),
                block_height,
                block_hash,
            },
        }
    }
}

impl From<Error> for ViewExternalCallError {
    fn from(error: Error) -> Self {
        Self::Internal(error)
    }
}

impl From<EpochError> for ViewExternalCallError {
    fn from(error: EpochError) -> Self {
        Self::Internal(error.into())
    }
}
