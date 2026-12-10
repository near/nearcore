// cspell:ignore contractregistry

pub use crate::access_keys::initial_nonce_value;
use crate::access_keys::{
    action_add_key, action_delete_key, action_transfer_to_gas_key, action_withdraw_from_gas_key,
};
use crate::actions::*;
use crate::config::{
    safe_add_balance, safe_add_compute, safe_gas_to_balance, total_deposit,
    total_prepaid_exec_fees, total_prepaid_gas,
};
use crate::congestion_control::{DelayedReceiptQueueWrapper, IteratedReceipt};
use crate::contract_compilation_status::contract_compilation_is_admitted;
pub use crate::external_call::{
    EccDryRun, EccDryRunContext, EccDryRunOutput, ExternalCallsInChunk, ProcessedExternalCall,
    dry_run_external_call, dry_run_external_call_with_output,
};
use crate::external_call::{ExternalCallResult, process_external_call};
use crate::function_call::action_function_call;
use crate::prefetch::TriePrefetcher;
use crate::receipt_compilation::preflight_receipt_contracts;
pub use crate::types::SignedValidPeriodTransactions;
use crate::verifier::{
    StorageStakingError, check_storage_stake, validate_receipt, validate_transaction_envelope,
};
pub use crate::verifier::{
    TxAuthorization, TxAuthorizationRef, ZERO_BALANCE_ACCOUNT_STORAGE_LIMIT,
    call_can_run_at_account, ecc_cost_for_account, get_signer_and_authorization, is_bootstrap,
    set_tx_state_changes, validate_envelope, validate_transaction,
    verify_and_charge_access_key_tx_ephemeral, verify_and_charge_tx_ephemeral,
    verify_ecc_ephemeral,
};
use ahash::RandomState as AHashRandomState;
use bandwidth_scheduler::{BandwidthSchedulerOutput, run_bandwidth_scheduler};
use config::{total_prepaid_send_fees, tx_cost};
use congestion_control::ReceiptSink;
pub use congestion_control::bootstrap_congestion_info;
use global_contracts::{
    action_deploy_global_contract, action_use_global_contract,
    apply_global_contract_distribution_receipt,
};
use itertools::Itertools;
use metrics::ApplyMetrics;
pub use near_crypto;
use near_crypto::PublicKey;
use near_parameters::vm::Config as VmConfig;
use near_parameters::{ActionCosts, RuntimeConfig, RuntimeConfigStore};
pub use near_primitives;
use near_primitives::account::{AccessKey, Account, AccountContract};
use near_primitives::bandwidth_scheduler::{BandwidthRequests, BlockBandwidthRequests};
use near_primitives::chunk_apply_stats::ChunkApplyStatsV1;
use near_primitives::congestion_info::{BlockCongestionInfo, CongestionInfo};
use near_primitives::errors::{
    ActionError, ActionErrorKind, EpochError, IntegerOverflowError, InvalidAccessKeyError,
    InvalidTxError, RuntimeError, TxExecutionError,
};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::receipt::{
    DataReceipt, ProcessedReceipt, PromiseYieldIndices, PromiseYieldTimeout, Receipt, ReceiptEnum,
    ReceiptOrigin, ReceiptOriginReceipt, ReceiptOriginTransaction, ReceiptSource, ReceiptToTxInfo,
    ReceiptToTxInfoV1, ReceiptV0, ReceivedData, StateStoredReceipt, VersionedActionReceipt,
    VersionedReceiptEnum,
};
use near_primitives::sandbox::state_patch::SandboxStatePatch;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::state_record::StateRecord;
use near_primitives::stateless_validation::contract_distribution::ContractUpdates;
use near_primitives::transaction::{
    Action, ECC_METHOD_NAME, EccTransaction, ExecutionMetadata, ExecutionMetadataV4,
    ExecutionOutcome, ExecutionOutcomeWithId, ExecutionStatus, LogEntry, TransactionEnvelope,
    TransferAction,
};
use near_primitives::trie_key::TrieKey;
use near_primitives::types::PromiseYieldStatus;
use near_primitives::types::{
    AccountId, Balance, BlockHeight, Compute, EpochHeight, EpochId, EpochInfoProvider, Gas, Nonce,
    NonceIndex, RawStateChangesWithTrieKey, ShardId, StateChangeCause, StateRoot, VmGeneration,
    validator_stake::ValidatorStake,
};
use near_primitives::utils::{
    create_action_hash_from_receipt_id, create_receipt_id_from_receipt_id,
    create_receipt_id_from_transaction,
};
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_primitives_core::apply::ApplyChunkReason;
use near_store::trie::receipts_column_helper::DelayedReceiptQueue;
use near_store::trie::update::TrieUpdateResult;
use near_store::trie::{AccessOptions, NewTrieNodes};
use near_store::{
    ContractCompilationAdmission, PartialStorage, StorageError, Trie, TrieAccess, TrieChanges,
    TrieUpdate, get, get_access_key, get_account, get_gas_key_nonce, get_postponed_receipt,
    get_promise_yield_receipt, get_promise_yield_status, get_pure, get_received_data,
    get_received_data_size, get_yield_id_for_data_id, has_received_data, remove_postponed_receipt,
    remove_promise_yield_receipt, remove_promise_yield_status, remove_yield_id_mappings, set,
    set_access_key, set_access_key_by_handle, set_account, set_gas_key_nonce,
    set_postponed_receipt, set_promise_yield_receipt, set_received_data,
};
use near_vm_runner::CompilePriority;
use near_vm_runner::ContractCode;
use near_vm_runner::ContractRuntimeCache;
use near_vm_runner::ProfileDataV3;
use near_vm_runner::logic::ReturnData;
use near_vm_runner::logic::types::PromiseResult;
pub use near_vm_runner::with_ext_cost_counter;
use pipelining::{PreparationSubmission, ReceiptPreparationPipeline};
use rayon::prelude::*;
use receipt_runtime_configs::ReceiptRuntimeConfigs;
use std::cmp::max;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use tracing::instrument;
use verifier::ValidateReceiptMode;

mod access_keys;
mod action_validation;
mod actions;
#[cfg(test)]
mod actions_test_utils;
pub mod adapter;
mod bandwidth_scheduler;
pub mod cache_warming;
pub mod config;
mod congestion_control;
mod contract_code;
mod contract_compilation_status;
mod contract_preparation;
mod conversions;
mod deterministic_account_id;
pub mod ext;
mod external_call;
mod function_call;
mod global_contracts;
pub mod metrics;
mod pipelining;
mod prefetch;
mod receipt_compilation;
pub mod receipt_manager;
mod receipt_runtime_configs;
pub mod state_viewer;
#[cfg(test)]
mod tests;
mod types;
mod universal_account_id;
mod verifier;
mod wallet_contract;

const EXPECT_ACCOUNT_EXISTS: &str = "account exists, checked above";

pub struct PostState {
    pub trie_update: TrieUpdate,
    /// The nodes that the apply of the chunk added to the trie, which it sends once it has
    /// finalized the changes in `trie_update`, later than it calls the callback with the post
    /// state. The sender is dropped without sending if the apply fails.
    pub new_nodes: Receiver<PostStateNodes>,
}

/// What the apply of a chunk added to the trie, with the state root it led to.
#[derive(Debug)]
pub struct PostStateNodes {
    pub state_root: StateRoot,
    pub nodes: NewTrieNodes,
}

impl Debug for PostState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PostState {{ trie_update: committed: {}, prospective: {} }}",
            self.trie_update.committed_len(),
            self.trie_update.prospective_len()
        )
    }
}

// Wrapper for the callback to implement Debug
pub struct PostStateReadyCallback {
    callback: Box<dyn Fn(PostState) + Send + Sync>,
}

impl Debug for PostStateReadyCallback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PostStateReadyCallback{{ callback: ... }}")
    }
}

impl PostStateReadyCallback {
    pub fn new<F>(callback: F) -> Self
    where
        F: Fn(PostState) + Send + Sync + 'static,
    {
        Self { callback: Box::new(callback) }
    }
}

/// The chunk's parent block, on top of which the chunk producer built the chunk. The producer
/// checks the chunk's transactions against this block before the block the chunk goes into
/// exists, so the checks see it here too: a signed transaction's signature check, and the run
/// of an external call, which takes the place of that check.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrevBlockContext {
    pub hash: CryptoHash,
    pub height: BlockHeight,
    pub epoch_id: EpochId,
    pub epoch_height: EpochHeight,
    /// The number of non-leap-nanoseconds since January 1, 1970 0:00:00 UTC.
    pub timestamp: u64,
}

#[derive(Debug)]
pub struct ApplyState {
    /// Points to a phase of the chain lifecycle that we want to run apply for.
    pub apply_reason: ApplyChunkReason,
    /// Currently building block height.
    pub block_height: BlockHeight,
    /// To which shard the applied chunk belongs.
    pub shard_id: ShardId,
    /// Current epoch id
    pub epoch_id: EpochId,
    /// Current epoch height
    pub epoch_height: EpochHeight,
    /// Price for the gas.
    pub gas_price: Balance,
    /// The current block timestamp (number of non-leap-nanoseconds since January 1, 1970 0:00:00 UTC).
    pub block_timestamp: u64,
    /// Gas limit for a given chunk.
    /// If None is given, assumes there is no gas limit, and no limit of the ECCs in the chunk.
    pub gas_limit: Option<Gas>,
    /// Current random seed (from current block vrf output).
    pub random_seed: CryptoHash,
    /// The chunk's parent block.
    pub prev_block: PrevBlockContext,
    /// Current Protocol version when we apply the state transition
    pub current_protocol_version: ProtocolVersion,
    /// The Runtime config to use for the current transition.
    pub config: Arc<RuntimeConfig>,
    /// The Runtime configs of all protocol versions. Receipts created at an older protocol version
    /// pay their static fees with the config of that version, see `ReceiptRuntimeConfigs`.
    /// `config` must be its config of `current_protocol_version`.
    pub config_store: Arc<RuntimeConfigStore>,
    /// If `Some`, the next epoch's `wasm_config` differs from the current one
    /// in ways that would invalidate the compiled-contract cache (e.g., a VM-kind
    /// upgrade is scheduled for the next epoch boundary). Hooks throughout the
    /// runtime use this to pre-warm the cache for the upcoming VM, so the boundary
    /// doesn't trigger a re-compile avalanche. `None` in steady state.
    pub next_wasm_config: Option<Arc<VmConfig>>,
    /// Consensus VM generation from `RuntimeConfigStore::vm_generation`.
    pub vm_generation: VmGeneration,
    /// Cache for compiled contracts.
    pub cache: Option<Box<dyn ContractRuntimeCache>>,
    /// Cache for trie node accesses.
    pub trie_access_tracker_state: Arc<ext::AccountingState>,
    /// Whether the chunk being applied is new.
    pub is_new_chunk: bool,
    /// Whether to record receipt-to-transaction origin mappings.
    pub save_receipt_to_tx: bool,
    /// Congestion level on each shard based on the latest known chunk header of each shard.
    ///
    /// The map must be empty if congestion control is disabled in the previous
    /// chunk. If the next chunks is the first with congestion control enabled,
    /// the congestion info needs to be computed while applying receipts.
    /// TODO(congestion_info) - verify performance of initialization when congested
    pub congestion_info: BlockCongestionInfo,
    /// Bandwidth requests from all shards, generated at the previous height.
    /// Each shard requests some bandwidth to other shards and then the bandwidth scheduler
    /// decides how much each shard is allowed to send.
    pub bandwidth_requests: BlockBandwidthRequests,
    /// Callback to be called when the post-state is ready.
    pub on_post_state_ready: Option<PostStateReadyCallback>,
}

impl ApplyState {
    /// The state the chunk producer runs an ECC with before packing it. See `EccDryRunContext`.
    pub(crate) fn for_ecc_dry_run(context: EccDryRunContext) -> Self {
        let EccDryRunContext {
            shard_id,
            epoch_id,
            protocol_version,
            config,
            config_store,
            vm_generation,
            gas_price,
            prev_block,
            cache,
            apply_reason,
        } = context;
        Self {
            apply_reason,
            block_height: prev_block.height + 1,
            shard_id,
            epoch_id,
            epoch_height: prev_block.epoch_height,
            gas_price,
            block_timestamp: prev_block.timestamp,
            gas_limit: None,
            random_seed: CryptoHash::default(),
            prev_block,
            current_protocol_version: protocol_version,
            config,
            config_store,
            next_wasm_config: None,
            vm_generation,
            cache,
            trie_access_tracker_state: Default::default(),
            is_new_chunk: true,
            save_receipt_to_tx: false,
            congestion_info: BlockCongestionInfo::default(),
            bandwidth_requests: BlockBandwidthRequests::empty(),
            on_post_state_ready: None,
        }
    }

    pub fn create_receipt_id(
        &self,
        parent_receipt_id: &CryptoHash,
        receipt_index: usize,
    ) -> CryptoHash {
        create_receipt_id_from_receipt_id(parent_receipt_id, self.block_height, receipt_index)
    }
}

/// Contains information to update validators accounts at the first block of a new epoch.
#[derive(Debug)]
pub struct ValidatorAccountsUpdate {
    /// Maximum stake across last 3 epochs.
    pub stake_info: HashMap<AccountId, Balance>,
    /// Rewards to distribute to validators.
    pub validator_rewards: HashMap<AccountId, Balance>,
    /// Stake proposals from the last chunk.
    pub last_proposals: HashMap<AccountId, Balance>,
    /// The ID of the protocol treasury account if it belongs to the current shard.
    pub protocol_treasury_account_id: Option<AccountId>,
}

/// Constraints from pending (included-but-not-yet-certified) transactions
/// for balance and nonce validation during chunk production.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingConstraints {
    /// Total balance already committed by this account's pending access key
    /// transactions (total_cost) plus pending gas key deposit costs.
    pub paid_from_balance: Balance,
    /// Total gas key cost already committed by pending gas key transactions
    /// signed with this key, plus any pending WithdrawFromGasKey amounts
    /// targeting this key.
    pub paid_from_gas_key: Balance,
    /// Maximum nonce seen among pending transactions for this (account, key,
    /// nonce_index) combination.
    pub max_nonce: Nonce,
    /// Maximum nonce seen among pending self-signed universal state inits from
    /// this account. Their nonce lives on the account rather than on a key, so
    /// it is tracked apart from `max_nonce` and read only while the account is
    /// still uninitialized, where it is the only nonce there is.
    pub max_bootstrap_nonce: Nonce,
}

impl Default for PendingConstraints {
    fn default() -> Self {
        Self {
            paid_from_balance: Balance::ZERO,
            paid_from_gas_key: Balance::ZERO,
            max_nonce: 0,
            max_bootstrap_nonce: 0,
        }
    }
}

/// Outcome of transaction verification and charging.
///
/// Returned by both `verify_and_charge_access_key_tx_ephemeral` and
/// `verify_and_charge_gas_key_tx_ephemeral`. Neither function mutates state;
/// callers apply changes based on the variant:
/// - `Success`: apply all state changes via `VerificationResult::apply`.
/// - `DepositFailed`: apply gas-only state changes via `VerificationResult::apply`
///   (only returned by gas key path).
/// - `Failed`: no state changes.
#[derive(Debug)]
pub enum TxVerdict {
    /// All checks passed.
    Success(VerificationResult),
    /// Gas key valid with sufficient gas balance, but account can't cover deposit.
    /// Gas key balance is deducted, account balance unchanged.
    DepositFailed { result: VerificationResult, error: InvalidTxError },
    /// Hard failure (bad key, bad nonce, insufficient balance). No state changes.
    Failed(InvalidTxError),
}

#[derive(Debug)]
pub struct VerificationResult {
    /// The amount gas that was burnt to convert the transaction into a receipt and send it.
    pub gas_burnt: Gas,
    /// Total amount of the compute budget of a chunk used by converting this
    /// transaction into a receipt.
    pub compute_burnt: Compute,
    /// The remaining amount of gas in the receipt.
    pub gas_remaining: Gas,
    /// The gas price at which the gas was purchased in the receipt.
    pub receipt_gas_price: Balance,
    /// The balance that was burnt to convert the transaction into a receipt and send it.
    pub burnt_amount: Balance,
    /// New account balance after deducting costs.
    pub new_account_amount: Balance,
    /// Describes how to update the access key.
    pub access_key_update: AccessKeyUpdate,
}

/// Describes how to update the access key after a verified transaction.
#[derive(Debug, Clone, PartialEq)]
pub enum AccessKeyUpdate {
    /// Regular tx: set access_key.nonce, update allowance if specified.
    Regular { nonce: Nonce, new_allowance: Option<Balance> },
    /// Gas key tx: set gas_key_info.balance and persist external nonce.
    GasKey { new_balance: Balance, nonce_index: NonceIndex, nonce: Nonce },
    /// Self-signed universal-account state init: there is no access key yet, so
    /// the nonce lives on the account until the state init installs the keys.
    Bootstrap { nonce: Nonce },
}

impl VerificationResult {
    /// Apply the state changes described by this result.
    ///
    /// `access_key` must be present for every update except `Bootstrap`, which
    /// requires an uninitialized account instead. Each verifier returns only the
    /// variant matching what its caller loaded, so a mismatch means the two have
    /// drifted apart; it is reported rather than panicked on, because this runs
    /// while a chunk is being applied and a panic there stops the node instead of
    /// the transaction.
    pub fn apply(
        &self,
        account: &mut Account,
        access_key: Option<&mut AccessKey>,
    ) -> Result<(), StorageError> {
        let inconsistent = |what: &str| {
            StorageError::StorageInconsistentState(format!(
                "{what} for {:?}",
                self.access_key_update
            ))
        };
        account.set_amount(self.new_account_amount);
        match &self.access_key_update {
            AccessKeyUpdate::Regular { nonce, new_allowance } => {
                let access_key = access_key.ok_or_else(|| inconsistent("no access key"))?;
                access_key.nonce = *nonce;
                if let Some(a) = new_allowance {
                    let permission = access_key
                        .permission
                        .function_call_permission_mut()
                        .ok_or_else(|| inconsistent("no function call permission"))?;
                    permission.allowance = Some(*a);
                }
            }
            AccessKeyUpdate::GasKey { new_balance, .. } => {
                let access_key = access_key.ok_or_else(|| inconsistent("no access key"))?;
                let gas_key_info =
                    access_key.gas_key_info_mut().ok_or_else(|| inconsistent("no gas key"))?;
                gas_key_info.balance = *new_balance;
            }
            AccessKeyUpdate::Bootstrap { nonce } => {
                // Consumed on the account, so the same signed bytes cannot be
                // replayed even if the state init that follows them fails.
                account
                    .set_bootstrap_nonce(*nonce)
                    .map_err(|_| inconsistent("account is already initialized"))?;
            }
        }
        Ok(())
    }

    /// Extract the gas key nonce update, if this is a gas key transaction.
    pub fn gas_key_nonce_update(&self) -> Option<(NonceIndex, Nonce)> {
        match &self.access_key_update {
            AccessKeyUpdate::GasKey { nonce_index, nonce, .. } => Some((*nonce_index, *nonce)),
            AccessKeyUpdate::Regular { .. } | AccessKeyUpdate::Bootstrap { .. } => None,
        }
    }
}

#[derive(Debug)]
pub struct ApplyResult {
    pub state_root: StateRoot,
    pub trie_changes: TrieChanges,
    pub validator_proposals: Vec<ValidatorStake>,
    pub outgoing_receipts: Vec<Receipt>,
    pub outcomes: Vec<ExecutionOutcomeWithId>,
    pub state_changes: Vec<RawStateChangesWithTrieKey>,
    pub stats: ChunkApplyStatsV1,
    pub processed_receipts: Vec<ProcessedReceipt>,
    /// The incoming receipts the chunk processed, in order. Incoming receipts it delayed are not
    /// here; they appear in `processed_receipts` as `Delayed` once processed.
    pub processed_incoming_receipts: Vec<Receipt>,
    pub processed_yield_timeouts: Vec<PromiseYieldTimeout>,
    pub proof: Option<PartialStorage>,
    pub delayed_receipts_count: u64,
    /// Protocol-level-cold code bytes that were compiled for deployments and fn calls.
    pub cold_contract_bytes: u64,
    pub metrics: Option<metrics::ApplyMetrics>,
    pub congestion_info: Option<CongestionInfo>,
    pub bandwidth_requests: BandwidthRequests,
    /// Used only for a sanity check.
    pub bandwidth_scheduler_state_hash: CryptoHash,
    /// Contracts accessed and deployed while applying the chunk.
    pub contract_updates: ContractUpdates,
    /// Mapping from receipt_id to its origin (parent receipt or originating transaction).
    pub receipt_to_tx: Vec<(CryptoHash, ReceiptToTxInfo)>,
    /// Each external call that the chunk included.
    pub external_calls: Vec<ExternalCallInclusion>,
}

/// One inclusion of an external call in a chunk. A call can be included more than once.
#[derive(Debug, Clone)]
pub struct ExternalCallInclusion {
    /// The id of this inclusion, which is its outcome id.
    pub unique_id: CryptoHash,
    /// The hash of the call as included, its key in the transactions column.
    pub hash: CryptoHash,
    /// The call's hash without its state init, the same with and without a state init.
    pub hash_without_state_init: CryptoHash,
    /// Whether the contract accepted and paid for the call.
    pub accepted: bool,
}

#[derive(Debug)]
pub struct ActionResult {
    pub gas_burnt: Gas,
    pub gas_burnt_for_function_call: Gas,
    pub gas_used: Gas,
    pub compute_usage: Compute,
    pub result: Result<ReturnData, ActionError>,
    pub logs: Vec<LogEntry>,
    pub new_receipts: Vec<Receipt>,
    pub validator_proposals: Vec<ValidatorStake>,
    pub profile: Box<ProfileDataV3>,
    /// Contract on the receiver account as observed at the start of this
    /// action, before any state changes from the action are applied. Captured
    /// for every action kind (`AccountContract::None` when the account does
    /// not yet exist). Aggregated into [`ActionReceiptResult::current_contracts`]
    /// on merge and surfaced via `ExecutionMetadata::V4`.
    pub current_contract: AccountContract,
    pub tokens_burnt: Balance,
    pub subsidized_amount: Balance,
    pub gas_key_nonces_removed: u64,
}

impl Default for ActionResult {
    fn default() -> Self {
        Self {
            gas_burnt: Gas::ZERO,
            gas_burnt_for_function_call: Gas::ZERO,
            gas_used: Gas::ZERO,
            compute_usage: 0,
            result: Ok(ReturnData::None),
            logs: vec![],
            new_receipts: vec![],
            validator_proposals: vec![],
            profile: Default::default(),
            current_contract: AccountContract::None,
            tokens_burnt: Balance::ZERO,
            subsidized_amount: Balance::ZERO,
            gas_key_nonces_removed: 0,
        }
    }
}

/// Receipt-level aggregate built up by folding per-action [`ActionResult`]s
/// through [`ActionReceiptResult::merge`].
#[derive(Debug)]
pub struct ActionReceiptResult {
    pub gas_burnt: Gas,
    pub gas_burnt_for_function_call: Gas,
    pub gas_used: Gas,
    pub compute_usage: Compute,
    pub result: Result<ReturnData, ActionError>,
    pub logs: Vec<LogEntry>,
    pub new_receipts: Vec<Receipt>,
    pub validator_proposals: Vec<ValidatorStake>,
    pub profile: Box<ProfileDataV3>,
    pub current_contracts: Vec<AccountContract>,
    pub tokens_burnt: Balance,
    pub subsidized_amount: Balance,
    pub gas_key_nonces_removed: u64,
}

impl ActionReceiptResult {
    pub fn new() -> Self {
        Self {
            gas_burnt: Gas::ZERO,
            gas_burnt_for_function_call: Gas::ZERO,
            gas_used: Gas::ZERO,
            compute_usage: 0,
            result: Ok(ReturnData::None),
            logs: vec![],
            new_receipts: vec![],
            validator_proposals: vec![],
            profile: Default::default(),
            current_contracts: vec![],
            tokens_burnt: Balance::ZERO,
            subsidized_amount: Balance::ZERO,
            gas_key_nonces_removed: 0,
        }
    }

    pub fn merge(&mut self, mut next_result: ActionResult) -> Result<(), RuntimeError> {
        assert!(next_result.gas_burnt_for_function_call <= next_result.gas_burnt);
        assert!(
            next_result.gas_burnt <= next_result.gas_used,
            "Gas burnt {} <= Gas used {}",
            next_result.gas_burnt,
            next_result.gas_used
        );
        self.gas_burnt = self.gas_burnt.checked_add_result(next_result.gas_burnt)?;
        self.gas_burnt_for_function_call = self
            .gas_burnt_for_function_call
            .checked_add(next_result.gas_burnt_for_function_call)
            .ok_or(IntegerOverflowError)?;
        self.gas_used = self.gas_used.checked_add_result(next_result.gas_used)?;
        self.compute_usage = safe_add_compute(self.compute_usage, next_result.compute_usage)?;
        self.gas_key_nonces_removed =
            self.gas_key_nonces_removed.saturating_add(next_result.gas_key_nonces_removed);
        // Profile aggregates by summing; each per-action `ActionResult`
        // contributes exactly one entry to the receipt-level contract list.
        self.profile.merge(&next_result.profile);
        self.current_contracts.push(next_result.current_contract);
        self.logs.append(&mut next_result.logs);
        match next_result.result {
            Ok(mut ret_data) => {
                if let ReturnData::ReceiptIndex(ref mut receipt_index) = ret_data {
                    // Shifting local receipt index to be global receipt index.
                    *receipt_index += self.new_receipts.len() as u64;
                }
                self.result = Ok(ret_data);
                self.new_receipts.append(&mut next_result.new_receipts);
                self.validator_proposals.append(&mut next_result.validator_proposals);
                self.tokens_burnt = self
                    .tokens_burnt
                    .checked_add(next_result.tokens_burnt)
                    .ok_or(IntegerOverflowError)?;
                self.subsidized_amount = self
                    .subsidized_amount
                    .checked_add(next_result.subsidized_amount)
                    .ok_or(IntegerOverflowError)?;
            }
            Err(err) => self.set_error(err),
        }
        Ok(())
    }

    /// Marks the receipt as failed: records the error and discards any
    /// receipt-scoped state that would otherwise leak across the failure
    /// boundary (queued receipts, proposed validators, burnt/subsidized
    /// balances). Profile, gas counters, logs and `current_contracts` are
    /// kept — they reflect work already done.
    pub fn set_error(&mut self, err: ActionError) {
        self.result = Err(err);
        self.new_receipts.clear();
        self.validator_proposals.clear();
        self.tokens_burnt = Balance::ZERO;
        self.subsidized_amount = Balance::ZERO;
    }
}

/// Lists the balance differences between
#[derive(Debug, Default)]
pub struct GasRefundResult {
    /// The deficit due to increased gas prices since receipt creation.
    pub price_deficit: Balance,
    /// The surplus due to decreased gas prices since receipt creation.
    pub price_surplus: Balance,
    /// The penalty paid for left over gas
    pub refund_penalty: Balance,
    /// Additional charge for creating a new account, subtracted from the refund
    create_account_charge: Balance,
}

#[must_use]
#[derive(Debug)]
pub(crate) enum ProcessingResult<T> {
    Processed(T),
    /// The receipt was deferred before execution and its state changes were rolled back.
    Deferred,
}

impl<T> ProcessingResult<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> ProcessingResult<U> {
        match self {
            Self::Processed(value) => ProcessingResult::Processed(f(value)),
            Self::Deferred => ProcessingResult::Deferred,
        }
    }
}

pub struct Runtime {}

impl Runtime {
    pub fn new() -> Self {
        Self {}
    }

    fn print_log(log: &[LogEntry]) {
        if log.is_empty() {
            return;
        }
        tracing::trace!(target: "runtime", logs = %log.join("\n"));
    }

    fn apply_action(
        &self,
        action: &Action,
        state_update: &mut TrieUpdate,
        apply_state: &ApplyState,
        preparation_pipeline: &ReceiptPreparationPipeline,
        account: &mut Option<Account>,
        actor_id: &mut AccountId,
        receipt: &Receipt,
        action_receipt: &VersionedActionReceipt,
        receipt_runtime_configs: &ReceiptRuntimeConfigs,
        promise_results: Arc<[PromiseResult]>,
        action_hash: &CryptoHash,
        action_index: usize,
        actions: &[Action],
        epoch_info_provider: &dyn EpochInfoProvider,
        storage_proof_size_before_receipt: Option<usize>,
    ) -> Result<ActionResult, RuntimeError> {
        let mut result = ActionResult::default();
        // Deployment execution fees are charged during receipt preflight because
        // compilation happens there even when an earlier action later fails.
        if !ProtocolFeature::ContractCompilationStatus.enabled(apply_state.current_protocol_version)
            || !matches!(action, Action::DeployContract(_))
        {
            let exec_fees = receipt_runtime_configs.exec_fee(action, receipt.receiver_id())?;
            result.gas_used = exec_fees.gas;
            result.gas_burnt = exec_fees.gas;
            result.compute_usage = exec_fees.compute;
        }
        result.current_contract =
            account.as_ref().map(|a| a.contract().into_owned()).unwrap_or(AccountContract::None);
        let account_id = receipt.receiver_id();
        let is_refund = receipt.predecessor_id().is_system();
        let receipt_shape = ReceiptShape { is_refund, is_the_only_action: actions.len() == 1 };

        // Account validation
        if let Err(e) =
            check_account_existence(action, account, account_id, &apply_state.config, receipt_shape)
        {
            result.result = Err(e);
            return Ok(result);
        }
        // Permission validation
        if let Err(e) = check_actor_permissions(action, account, actor_id, account_id) {
            result.result = Err(e);
            return Ok(result);
        }
        match action {
            Action::CreateAccount(_) => {
                metrics::ACTION_CALLED_COUNT.create_account.inc();
                action_create_account(
                    &apply_state.config.fees,
                    &apply_state.config.account_creation_config,
                    account,
                    actor_id,
                    receipt.receiver_id(),
                    receipt.predecessor_id(),
                    &mut result,
                );
            }
            Action::DeployContract(deploy_contract) => {
                metrics::ACTION_CALLED_COUNT.deploy_contract.inc();
                if ProtocolFeature::ContractCompilationStatus
                    .enabled(apply_state.current_protocol_version)
                {
                    // Action-receipt preflight made the admission decision.
                    // Execution only verifies that it was admitted or cached.
                    assert!(
                        contract_compilation_is_admitted(
                            state_update,
                            apply_state,
                            hash(&deploy_contract.code),
                        )?,
                        "receipt preflight missed a deployment"
                    );
                }
                action_deploy_contract(
                    state_update,
                    account.as_mut().expect(EXPECT_ACCOUNT_EXISTS),
                    account_id,
                    deploy_contract,
                    Arc::clone(&apply_state.config.wasm_config),
                    apply_state.next_wasm_config.clone(),
                    apply_state.cache.as_deref(),
                )?;
                near_vm_runner::report_metrics(apply_state.shard_id, "deploy");
            }
            Action::DeployGlobalContract(deploy_global_contract) => {
                metrics::ACTION_CALLED_COUNT.deploy_global_contract.inc();
                let account = account.as_mut().expect(EXPECT_ACCOUNT_EXISTS);
                action_deploy_global_contract(
                    state_update,
                    account,
                    account_id,
                    apply_state,
                    deploy_global_contract,
                    &mut result,
                )?;
            }
            Action::UseGlobalContract(use_global_contract) => {
                metrics::ACTION_CALLED_COUNT.use_global_contract.inc();
                let account = account.as_mut().expect(EXPECT_ACCOUNT_EXISTS);
                action_use_global_contract(
                    state_update,
                    account_id,
                    account,
                    use_global_contract,
                    &mut result,
                )?;
            }
            Action::DeterministicStateInit(deterministic_state_init_action) => {
                metrics::ACTION_CALLED_COUNT.deterministic_state_init.inc();
                deterministic_account_id::action_deterministic_state_init(
                    state_update,
                    apply_state,
                    account,
                    account_id,
                    receipt,
                    deterministic_state_init_action,
                    &mut result,
                )?;
            }
            Action::UniversalStateInit(universal_state_init_action) => {
                metrics::ACTION_CALLED_COUNT.universal_state_init.inc();
                universal_account_id::action_universal_state_init(
                    state_update,
                    apply_state,
                    account,
                    account_id,
                    receipt,
                    universal_state_init_action,
                    &mut result,
                )?;
            }
            Action::FunctionCall(function_call) => {
                metrics::ACTION_CALLED_COUNT.function_call.inc();
                // The ECC method only runs in an external call (which must not be executed
                // through `apply_action`) or in a view call.
                if ProtocolFeature::ExternalContractCalls
                    .enabled(apply_state.current_protocol_version)
                    && function_call.method_name == ECC_METHOD_NAME
                {
                    result.result = Err(ActionErrorKind::ReservedMethodName {
                        method_name: function_call.method_name.clone(),
                    }
                    .into());
                    return Ok(result);
                }
                let account = account.as_mut().expect(EXPECT_ACCOUNT_EXISTS);
                let preparation = preparation_pipeline.prepare_contract_metadata(
                    account_id,
                    account,
                    &state_update,
                    function_call,
                    AccessOptions::DEFAULT,
                    apply_state.current_protocol_version,
                )?;
                let is_last_action = action_index + 1 == actions.len();
                action_function_call(
                    state_update,
                    apply_state,
                    account,
                    receipt,
                    action_receipt,
                    promise_results,
                    &mut result,
                    account_id,
                    function_call,
                    action_hash,
                    &apply_state.config,
                    is_last_action,
                    epoch_info_provider,
                    preparation,
                    preparation_pipeline,
                    action_index,
                    storage_proof_size_before_receipt,
                )?;
            }
            Action::Transfer(TransferAction { deposit }) => {
                metrics::ACTION_CALLED_COUNT.transfer.inc();
                action_transfer_or_implicit_account_creation(
                    account,
                    *deposit,
                    is_refund,
                    action_receipt,
                    receipt,
                    state_update,
                    apply_state,
                    epoch_info_provider,
                )?;
            }
            Action::Stake(stake) => {
                metrics::ACTION_CALLED_COUNT.stake.inc();
                action_stake(
                    account.as_mut().expect(EXPECT_ACCOUNT_EXISTS),
                    &mut result,
                    account_id,
                    stake,
                    &apply_state.prev_block.hash,
                    epoch_info_provider,
                )?;
            }
            Action::AddKey(add_key) => {
                metrics::ACTION_CALLED_COUNT.add_key.inc();
                action_add_key(
                    apply_state,
                    state_update,
                    account.as_mut().expect(EXPECT_ACCOUNT_EXISTS),
                    &mut result,
                    account_id,
                    add_key,
                )?;
            }
            Action::DeleteKey(delete_key) => {
                metrics::ACTION_CALLED_COUNT.delete_key.inc();
                action_delete_key(
                    &apply_state.config,
                    state_update,
                    account.as_mut().expect(EXPECT_ACCOUNT_EXISTS),
                    &mut result,
                    account_id,
                    delete_key,
                    apply_state.current_protocol_version,
                )?;
            }
            Action::DeleteAccount(delete_account) => {
                metrics::ACTION_CALLED_COUNT.delete_account.inc();
                action_delete_account(
                    state_update,
                    account,
                    actor_id,
                    receipt,
                    &mut result,
                    account_id,
                    delete_account,
                    &apply_state.config,
                    apply_state.current_protocol_version,
                )?;
            }
            Action::Delegate(signed_delegate_action) => {
                metrics::ACTION_CALLED_COUNT.delegate.inc();
                apply_delegate_action(
                    state_update,
                    apply_state,
                    action_receipt,
                    receipt_runtime_configs,
                    account_id,
                    signed_delegate_action.as_ref().into(),
                    &mut result,
                )?;
            }
            Action::DelegateV2(signed_delegate_action) => {
                metrics::ACTION_CALLED_COUNT.delegate.inc();
                apply_delegate_action(
                    state_update,
                    apply_state,
                    action_receipt,
                    receipt_runtime_configs,
                    account_id,
                    signed_delegate_action.as_ref().into(),
                    &mut result,
                )?;
            }
            Action::TransferToGasKey(transfer_to_gas_key) => {
                metrics::ACTION_CALLED_COUNT.transfer_to_gas_key.inc();
                action_transfer_to_gas_key(
                    state_update,
                    &mut result,
                    account_id,
                    transfer_to_gas_key,
                )?;
            }
            Action::WithdrawFromGasKey(withdraw_from_gas_key) => {
                metrics::ACTION_CALLED_COUNT.withdraw_from_gas_key.inc();
                action_withdraw_from_gas_key(
                    state_update,
                    account.as_mut().expect(EXPECT_ACCOUNT_EXISTS),
                    &mut result,
                    account_id,
                    withdraw_from_gas_key,
                )?;
            }
        };
        Ok(result)
    }

    // Executes when all Receipt `input_data_ids` are in the state
    fn apply_action_receipt(
        &self,
        state_update: &mut TrieUpdate,
        apply_state: &ApplyState,
        preparation_pipeline: &ReceiptPreparationPipeline,
        receipt: &Receipt,
        receipt_sink: &mut ReceiptSink,
        instant_receipts: &mut VecDeque<Receipt>,
        validator_proposals: &mut Vec<ValidatorStake>,
        stats: &mut ChunkApplyStatsV1,
        epoch_info_provider: &dyn EpochInfoProvider,
        receipt_to_tx: &mut Vec<(CryptoHash, ReceiptToTxInfo)>,
        executed_receipt_ids: &mut HashSet<CryptoHash>,
    ) -> Result<ProcessingResult<ExecutionOutcomeWithId>, RuntimeError> {
        let action_receipt: VersionedActionReceipt = match receipt.versioned_receipt() {
            VersionedReceiptEnum::Action(action_receipt)
            | VersionedReceiptEnum::PromiseYield(action_receipt) => action_receipt,
            _ => unreachable!("given receipt should be an action receipt"),
        };
        let account_id = receipt.receiver_id();

        // Honest receipt ids are unique, but a malicious chunk producer chooses the ids of the
        // receipts it signs. Executing two receipts with the same id would also make them share
        // the prepared contract, see `pipelining::PrepareTaskKey`.
        if !executed_receipt_ids.insert(*receipt.receipt_id()) {
            // An optimistic apply turns this into a rejected chunk. A normal apply panics, which
            // is safe, because an endorsed chunk can't contain repeated receipt ids.
            // (see `NightshadeRuntime::process_state_update`)
            return Err(RuntimeError::ExecutionInvariantBroken(format!(
                "receipt {} is executed more than once",
                receipt.receipt_id()
            )));
        }

        let input_size_limit =
            apply_state.config.wasm_config.limit_config.max_receipt_total_input_size;
        let enforce_input_size_limit = ProtocolFeature::ReceiptPromiseInputSizeLimit
            .enabled(apply_state.current_protocol_version);
        let mut total_input_size: u64 = 0;
        if enforce_input_size_limit {
            for data_id in action_receipt.input_data_ids() {
                if let Some(size) = get_received_data_size(state_update, account_id, *data_id)? {
                    total_input_size = total_input_size.saturating_add(u64::from(size));
                }
            }
        }
        let input_size_exceeded = enforce_input_size_limit && total_input_size > input_size_limit;

        let storage_proof_size_before_receipt = if ProtocolFeature::ContractCompilationStatus
            .enabled(apply_state.current_protocol_version)
        {
            Some(state_update.trie.recorded_storage_size_upper_bound())
        } else {
            None
        };

        // Gate the whole receipt before consuming inputs or executing any action.
        // Roll back upstream Data/PromiseResume bookkeeping too on deferral so
        // the triggering receipt remains retryable; compilation progress survives.
        if !input_size_exceeded
            && ProtocolFeature::ContractCompilationStatus
                .enabled(apply_state.current_protocol_version)
            && preflight_receipt_contracts(
                state_update,
                apply_state,
                account_id,
                action_receipt.actions(),
                &epoch_info_provider.chain_id(),
            )? == ContractCompilationAdmission::Deferred
        {
            state_update.rollback();
            return Ok(ProcessingResult::Deferred);
        }

        // Collecting input data and removing it from the state.
        let promise_results = if input_size_exceeded {
            for data_id in action_receipt.input_data_ids() {
                state_update.remove(TrieKey::ReceivedData {
                    receiver_id: account_id.clone(),
                    data_id: *data_id,
                });
            }
            Arc::from([])
        } else {
            action_receipt
                .input_data_ids()
                .iter()
                .map(|data_id| {
                    let ReceivedData { data } =
                        get_received_data(state_update, account_id, *data_id)?.ok_or_else(
                            || {
                                StorageError::StorageInconsistentState(
                                    "received data should be in the state".to_string(),
                                )
                            },
                        )?;
                    state_update.remove(TrieKey::ReceivedData {
                        receiver_id: account_id.clone(),
                        data_id: *data_id,
                    });
                    match data {
                        // TODO: Going from Vec<u8> to Rc<[u8]> shrinks the
                        // allocated buffer to fit, which may re-allocate if the
                        // capacity > len.
                        // Most likely, capacity == len holds here anyway but it
                        // would be better to use `Rc<u8>` already in `ReceivedData`
                        // and `DataReceipt`.
                        Some(value) => Ok(PromiseResult::Successful(Rc::from(value))),
                        None => Ok(PromiseResult::Failed),
                    }
                })
                .collect::<Result<Arc<[PromiseResult]>, RuntimeError>>()?
        };

        // state_update might already have some updates so we need to make sure we commit it before
        // executing the actual receipt
        state_update.commit(StateChangeCause::ActionReceiptProcessingStarted {
            receipt_hash: receipt.get_hash(),
        });

        let mut account = get_account(state_update, account_id)?;
        let account_did_not_exist = account.is_none();
        let mut actor_id = receipt.predecessor_id().clone();
        let mut result = ActionReceiptResult::new();
        let receipt_runtime_configs = ReceiptRuntimeConfigs::new(apply_state, &action_receipt);
        let exec_fees = receipt_runtime_configs.new_action_receipt_exec_fee();
        result.gas_used = exec_fees.gas;
        result.gas_burnt = exec_fees.gas;
        result.compute_usage = exec_fees.compute;

        if !input_size_exceeded
            && ProtocolFeature::ContractCompilationStatus
                .enabled(apply_state.current_protocol_version)
        {
            // Preflight has admitted every deployment in the receipt and may
            // already have compiled its code. Charge that work even if an
            // earlier action fails and the deployment itself is never executed.
            for action in action_receipt.actions() {
                if matches!(action, Action::DeployContract(_)) {
                    let deploy_fees =
                        receipt_runtime_configs.exec_fee(action, receipt.receiver_id())?;
                    result.gas_used = result.gas_used.checked_add_result(deploy_fees.gas)?;
                    result.gas_burnt = result.gas_burnt.checked_add_result(deploy_fees.gas)?;
                    result.compute_usage =
                        safe_add_compute(result.compute_usage, deploy_fees.compute)?;
                }
            }
        }

        if input_size_exceeded {
            result.set_error(
                ActionErrorKind::TotalPromiseInputSizeExceeded {
                    size: total_input_size,
                    limit: input_size_limit,
                }
                .into(),
            );
        } else {
            let storage_proof_size_before_receipt =
                if ProtocolFeature::EnforcePerReceiptStorageProofLimit
                    .enabled(apply_state.current_protocol_version)
                {
                    Some(
                        storage_proof_size_before_receipt.unwrap_or_else(|| {
                            state_update.trie.recorded_storage_size_upper_bound()
                        }),
                    )
                } else {
                    None
                };
            // The in-VM `RecordedStorageCounter` only bounds `FunctionCall` actions.
            let storage_proof_limit_for_all_actions =
                ProtocolFeature::EnforceStorageProofLimitForAllActions
                    .enabled(apply_state.current_protocol_version)
                    .then(|| {
                        apply_state
                            .config
                            .wasm_config
                            .limit_config
                            .per_receipt_storage_proof_size_limit
                    });
            let max_gas_key_nonces_removed_per_receipt =
                apply_state.config.wasm_config.limit_config.max_gas_key_nonces_removed_per_receipt;

            // Executing actions one by one
            for (action_index, action) in action_receipt.actions().iter().enumerate() {
                let action_hash = create_action_hash_from_receipt_id(
                    receipt.receipt_id(),
                    apply_state.block_height,
                    action_index,
                );
                let mut new_result = self.apply_action(
                    action,
                    state_update,
                    apply_state,
                    preparation_pipeline,
                    &mut account,
                    &mut actor_id,
                    receipt,
                    &action_receipt,
                    &receipt_runtime_configs,
                    Arc::clone(&promise_results),
                    &action_hash,
                    action_index,
                    &action_receipt.actions(),
                    epoch_info_provider,
                    storage_proof_size_before_receipt,
                )?;
                if new_result.result.is_ok() {
                    if let Err(e) = new_result.new_receipts.iter().try_for_each(|receipt| {
                        validate_receipt(
                            &apply_state.config.wasm_config.limit_config,
                            receipt,
                            apply_state.current_protocol_version,
                            ValidateReceiptMode::NewReceipt,
                        )
                    }) {
                        new_result.result =
                            Err(ActionErrorKind::NewReceiptValidationError(e).into());
                    }
                }
                result.merge(new_result)?;
                if let (true, Some(size_before), Some(limit)) = (
                    result.result.is_ok(),
                    storage_proof_size_before_receipt,
                    storage_proof_limit_for_all_actions,
                ) {
                    let recorded_by_receipt = state_update
                        .trie
                        .recorded_storage_size_upper_bound()
                        .saturating_sub(size_before);
                    if recorded_by_receipt > limit {
                        result.set_error(
                            ActionErrorKind::ReceiptStorageProofSizeExceeded {
                                limit: limit as u64,
                            }
                            .into(),
                        );
                    }
                }
                if result.result.is_ok()
                    && result.gas_key_nonces_removed > max_gas_key_nonces_removed_per_receipt
                {
                    result.set_error(
                        ActionErrorKind::TotalNumberOfGasKeyNoncesRemovedExceeded {
                            number_of_nonces: result.gas_key_nonces_removed,
                            limit: max_gas_key_nonces_removed_per_receipt,
                        }
                        .into(),
                    );
                }
                // TODO storage error
                if let Err(ref mut res) = result.result {
                    res.index = Some(action_index as u64);
                    break;
                }
            }
        }

        // Going to check balance covers account's storage.
        if result.result.is_ok() {
            if let Some(ref account) = account {
                match check_storage_stake(account, account.amount(), &apply_state.config) {
                    Ok(()) => {
                        set_account(state_update, account_id.clone(), account);
                    }
                    Err(StorageStakingError::LackBalanceForStorageStaking(amount)) => {
                        result.set_error(ActionError {
                            index: None,
                            kind: ActionErrorKind::LackBalanceForState {
                                account_id: account_id.clone(),
                                amount,
                            },
                        });
                    }
                    Err(StorageStakingError::StorageError(err)) => {
                        return Err(RuntimeError::StorageError(
                            StorageError::StorageInconsistentState(err),
                        ));
                    }
                }
            }
        }

        // The price at which the gas attached to this receipt was purchased.
        let gas_purchase_price = action_receipt.gas_price();

        // The price at which gas was burnt while applying this receipt. Can be different from the price at
        // which the gas was purchased.
        // Should always be <= gas_purchase_price, otherwise receiver_reward might underflow
        // or mint new tokens.
        let gas_burn_price = std::cmp::min(gas_purchase_price, apply_state.gas_price);

        let gas_refund_result = if receipt.predecessor_id().is_system() {
            // If the refund fails tokens are burned.
            if result.result.is_err() {
                stats.balance.other_burnt_amount = safe_add_balance(
                    stats.balance.other_burnt_amount,
                    total_deposit(&action_receipt.actions())?,
                )?
            }
            GasRefundResult::default()
        } else {
            let created_new_account =
                account_did_not_exist && account.is_some() && result.result.is_ok();

            // Calculating and generating refunds
            self.refund_unspent_gas_and_deposits(
                gas_burn_price,
                gas_purchase_price,
                receipt,
                &action_receipt,
                &mut result,
                &receipt_runtime_configs,
                created_new_account,
                apply_state.current_protocol_version,
            )?
        };
        stats.balance.gas_deficit_amount =
            safe_add_balance(stats.balance.gas_deficit_amount, gas_refund_result.price_deficit)?;

        // Moving validator proposals
        validator_proposals.append(&mut result.validator_proposals);

        // Committing or rolling back state.
        match &result.result {
            Ok(_) => {
                state_update.commit(StateChangeCause::ReceiptProcessing {
                    receipt_hash: receipt.get_hash(),
                });
            }
            Err(_) => {
                state_update.rollback();
            }
        };
        // If the receipt is a refund, then we consider it free without burnt gas.
        let gas_burnt: Gas =
            if receipt.predecessor_id().is_system() { Gas::ZERO } else { result.gas_burnt };
        // `price_deficit` is strictly less than `gas_burn_price * gas_burnt`.
        let mut tx_burnt_amount = safe_gas_to_balance(gas_burn_price, gas_burnt)?
            .checked_sub(gas_refund_result.price_deficit)
            .unwrap();
        tx_burnt_amount = safe_add_balance(tx_burnt_amount, gas_refund_result.refund_penalty)?;
        tx_burnt_amount =
            safe_add_balance(tx_burnt_amount, gas_refund_result.create_account_charge)?;
        tx_burnt_amount = safe_add_balance(tx_burnt_amount, result.tokens_burnt)?;
        // The amount of tokens burnt for the execution of this receipt. It's used in the execution
        // outcome.
        let tokens_burnt = tx_burnt_amount;

        // Adding burnt gas reward for function calls if the account exists.
        let receiver_gas_reward = result
            .gas_burnt_for_function_call
            .checked_mul(*apply_state.config.fees.burnt_gas_reward.numer() as u64)
            .unwrap()
            .checked_div(*apply_state.config.fees.burnt_gas_reward.denom() as u64)
            .unwrap();
        // The balance that the current account should receive as a reward for function call
        // execution.
        let receiver_reward = safe_gas_to_balance(gas_burn_price, receiver_gas_reward)?;

        if receiver_reward > Balance::ZERO {
            let mut account = get_account(state_update, account_id)?;
            if let Some(ref mut account) = account {
                // Validators receive the remaining execution reward that was not given to the
                // account holder. If the account doesn't exist by the end of the execution, the
                // validators receive the full reward.
                // Forged `system` FunctionCall receipts underflow here until RemoveGasRewards (87).
                tx_burnt_amount = tx_burnt_amount.checked_sub(receiver_reward).unwrap();
                account.set_amount(safe_add_balance(account.amount(), receiver_reward)?);
                set_account(state_update, account_id.clone(), account);
                state_update.commit(StateChangeCause::ActionReceiptGasReward {
                    receipt_hash: receipt.get_hash(),
                });
            }
        }

        stats.balance.tx_burnt_amount =
            safe_add_balance(stats.balance.tx_burnt_amount, tx_burnt_amount)?;
        stats.balance.subsidized_amount =
            safe_add_balance(stats.balance.subsidized_amount, result.subsidized_amount)?;

        // Generating outgoing data
        // A {
        // B().then(C())}  B--data receipt->C

        // A {
        // B(); 42}
        if !action_receipt.output_data_receivers().is_empty() {
            if let Ok(ReturnData::ReceiptIndex(receipt_index)) = result.result {
                // Modifying a new receipt instead of sending data
                match result
                    .new_receipts
                    .get_mut(receipt_index as usize)
                    .expect("the receipt for the given receipt index should exist")
                    .receipt_mut()
                {
                    ReceiptEnum::Action(new_action_receipt)
                    | ReceiptEnum::PromiseYield(new_action_receipt) => new_action_receipt
                        .output_data_receivers
                        .extend_from_slice(&action_receipt.output_data_receivers()),
                    ReceiptEnum::ActionV2(new_action_receipt)
                    | ReceiptEnum::PromiseYieldV2(new_action_receipt) => new_action_receipt
                        .output_data_receivers
                        .extend_from_slice(&action_receipt.output_data_receivers()),
                    ReceiptEnum::ActionV3(new_action_receipt)
                    | ReceiptEnum::PromiseYieldV3(new_action_receipt) => new_action_receipt
                        .output_data_receivers
                        .extend_from_slice(&action_receipt.output_data_receivers()),
                    _ => unreachable!("the receipt should be an action receipt"),
                }
            } else {
                let data = match result.result {
                    Ok(ReturnData::Value(ref data)) => Some(data.clone()),
                    Ok(_) => Some(vec![]),
                    Err(_) => None,
                };
                result.new_receipts.extend(action_receipt.output_data_receivers().iter().map(
                    |data_receiver| {
                        Receipt::V0(ReceiptV0 {
                            predecessor_id: account_id.clone(),
                            receiver_id: data_receiver.receiver_id.clone(),
                            receipt_id: CryptoHash::default(),
                            receipt: ReceiptEnum::Data(DataReceipt {
                                data_id: data_receiver.data_id,
                                data: data.clone(),
                            }),
                        })
                    },
                ));
            };
        }

        // Generating receipt IDs
        let receipt_ids = result
            .new_receipts
            .into_iter()
            .enumerate()
            .filter_map(|(receipt_index, mut new_receipt)| {
                let receipt_id = apply_state.create_receipt_id(receipt.receipt_id(), receipt_index);
                new_receipt.set_receipt_id(receipt_id);
                if apply_state.save_receipt_to_tx {
                    receipt_to_tx.push((
                        receipt_id,
                        ReceiptToTxInfo::V1(ReceiptToTxInfoV1 {
                            origin: ReceiptOrigin::FromReceipt(ReceiptOriginReceipt {
                                parent_receipt_id: *receipt.receipt_id(),
                                parent_predecessor_id: receipt.predecessor_id().clone(),
                            }),
                            receiver_account_id: new_receipt.receiver_id().clone(),
                            shard_id: apply_state.shard_id,
                        }),
                    ));
                }
                let is_action = matches!(
                    new_receipt.receipt(),
                    ReceiptEnum::Action(_)
                        | ReceiptEnum::PromiseYield(_)
                        | ReceiptEnum::ActionV2(_)
                        | ReceiptEnum::PromiseYieldV2(_)
                        | ReceiptEnum::ActionV3(_)
                        | ReceiptEnum::PromiseYieldV3(_)
                );

                if new_receipt.is_instant_receipt(apply_state.current_protocol_version) {
                    // Instant receipts are not sent as outgoing receipts, they will be processed immediately.
                    instant_receipts.push_back(new_receipt);
                } else {
                    // Send out the receipt as an outgoing receipt.
                    if let Err(e) = receipt_sink.forward_or_buffer_receipt(
                        new_receipt,
                        apply_state,
                        state_update,
                    ) {
                        return Some(Err(e));
                    }
                }

                if is_action { Some(Ok(receipt_id)) } else { None }
            })
            .collect::<Result<_, _>>()?;

        let status = match result.result {
            Ok(ReturnData::ReceiptIndex(receipt_index)) => ExecutionStatus::SuccessReceiptId(
                apply_state.create_receipt_id(receipt.receipt_id(), receipt_index as usize),
            ),
            Ok(ReturnData::Value(data)) => ExecutionStatus::SuccessValue(data),
            Ok(ReturnData::None) => ExecutionStatus::SuccessValue(vec![]),
            Err(e) => ExecutionStatus::Failure(TxExecutionError::ActionError(e)),
        };

        Self::print_log(&result.logs);

        let profile = conversions::Convert::convert(*result.profile);
        let mut contracts = result.current_contracts;
        contracts.resize(action_receipt.actions().len(), AccountContract::None);
        let metadata = ExecutionMetadata::V4(Box::new(ExecutionMetadataV4 { profile, contracts }));

        Ok(ProcessingResult::Processed(ExecutionOutcomeWithId {
            id: *receipt.receipt_id(),
            outcome: ExecutionOutcome {
                status,
                logs: result.logs,
                receipt_ids,
                gas_burnt: result.gas_burnt,
                compute_usage: Some(result.compute_usage),
                tokens_burnt,
                executor_id: account_id.clone(),
                metadata,
            },
        }))
    }

    /// How we handle refunds since NEP-536.
    ///
    /// In this model, the user purchases gas at one price. This price stays the
    /// same for the entire execution of the transaction, even if the blockchain
    /// price changes.
    ///
    /// In this configuration, gas price changes do not affect refunds, either.
    /// Thus, we only create refunds for unspent gas and for deposits.
    ///
    /// The refund is computed with the creation config of
    /// `receipt_runtime_configs`, which priced the static fees of the receipt
    /// when it was created. Then the prepaid gas is the gas purchased for the
    /// receipt, and the refund never exceeds it. The refund receipts are
    /// created at `current_protocol_version`.
    fn refund_unspent_gas_and_deposits(
        &self,
        gas_burn_price: Balance,
        gas_purchase_price: Balance,
        receipt: &Receipt,
        action_receipt: &VersionedActionReceipt,
        result: &mut ActionReceiptResult,
        receipt_runtime_configs: &ReceiptRuntimeConfigs,
        created_account: bool,
        current_protocol_version: ProtocolVersion,
    ) -> Result<GasRefundResult, RuntimeError> {
        let config = receipt_runtime_configs.creation_config();
        let total_deposit = total_deposit(&action_receipt.actions())?;
        let prepaid_gas = total_prepaid_gas(&action_receipt.actions())?
            .checked_add(total_prepaid_send_fees(config, &action_receipt.actions())?.gas)
            .ok_or(IntegerOverflowError)?;
        let prepaid_exec_gas =
            total_prepaid_exec_fees(config, &action_receipt.actions(), receipt.receiver_id())?
                .checked_add(config.fees.fee(ActionCosts::new_action_receipt).exec_fee())
                .ok_or(IntegerOverflowError)?;
        let deposit_refund = if result.result.is_err() { total_deposit } else { Balance::ZERO };
        let gross_gas_refund = if result.result.is_err() {
            prepaid_gas
                .checked_add(prepaid_exec_gas.gas)
                .ok_or(IntegerOverflowError)?
                .checked_sub(result.gas_burnt)
                .unwrap()
        } else {
            prepaid_gas
                .checked_add(prepaid_exec_gas.gas)
                .ok_or(IntegerOverflowError)?
                .checked_sub(result.gas_used)
                .unwrap()
        };

        // NEP-536 also adds a penalty to gas refund.
        let refund_penalty: Gas = config.fees.gas_penalty_for_gas_refund(gross_gas_refund);
        let refund_penalty_amount = safe_gas_to_balance(gas_burn_price, refund_penalty)?;

        // Refund for the leftover gas that was not used by this receipt.
        let unused_gas_balance_refund = safe_gas_to_balance(gas_purchase_price, gross_gas_refund)?
            .saturating_sub(refund_penalty_amount);

        let mut gas_refund_result = GasRefundResult {
            price_deficit: Balance::ZERO,
            price_surplus: Balance::ZERO,
            refund_penalty: refund_penalty_amount,
            create_account_charge: Balance::ZERO,
        };

        if gas_burn_price > gas_purchase_price {
            // price increased, burning resulted in a deficit
            gas_refund_result.price_deficit = safe_gas_to_balance(
                gas_burn_price.checked_sub(gas_purchase_price).unwrap(),
                result.gas_burnt,
            )?;
        } else {
            // price decreased, burning resulted in a surplus
            gas_refund_result.price_surplus = safe_gas_to_balance(
                gas_purchase_price.checked_sub(gas_burn_price).unwrap(),
                result.gas_burnt,
            )?;
        };

        // Refund for the price difference between gas_purchase_price and gas_burn_price of the gas burned in this receipt.
        let mut burned_gas_refund = gas_refund_result.price_surplus;

        // If an account was created, charge more to cover its cost.
        if created_account {
            // This is how much creating an account should cost
            let desired_cost = config.account_creation_charge;

            let create_account_gas_cost =
                config.fees.fee(ActionCosts::create_account).exec_fee().gas;
            // The cost of the gas that was burned already
            let burned_cost = safe_gas_to_balance(gas_burn_price, create_account_gas_cost)?;

            // We would like to charge as much as needed to reach desired_cost
            let amount_to_charge = desired_cost.saturating_sub(burned_cost);

            // We can't charge more than `burned_gas_refund`.
            let amount_actually_charged = std::cmp::min(amount_to_charge, burned_gas_refund);

            // sanity check: purchasing gas at `min_gas_purchase_price` should be enough to cover
            // the cost of creating an account.
            debug_assert!(
                safe_gas_to_balance(config.min_gas_purchase_price, create_account_gas_cost)
                    .unwrap()
                    >= desired_cost
            );

            // sanity check: as long as the purchase price is high enough, there should always be
            // enough refund balance to cover the cost of creating an account. Only when the
            // creation config is the current one: under another creation config, a transfer
            // priced as a plain transfer can create an account, e.g. when `universal_accounts`
            // was turned on in between.
            let creation_config = receipt_runtime_configs.creation_config();
            let current_config = receipt_runtime_configs.current_config();
            if gas_purchase_price >= config.min_gas_purchase_price
                && creation_config == current_config
            {
                debug_assert!(burned_gas_refund >= amount_to_charge);
            }

            // Subtract `amount_actually_charged` from the refund.
            gas_refund_result.create_account_charge = amount_actually_charged;
            burned_gas_refund = burned_gas_refund
                .checked_sub(amount_actually_charged)
                .expect("burned_gas_refund >= amount_actually_charged checked above");
        }

        let gas_balance_refund = safe_add_balance(unused_gas_balance_refund, burned_gas_refund)?;

        if deposit_refund > Balance::ZERO {
            let receipt = Receipt::new_balance_refund(
                receipt.balance_refund_receiver(),
                deposit_refund,
                current_protocol_version,
            );
            result.new_receipts.push(receipt);
        }
        if gas_balance_refund > Balance::ZERO {
            // Gas refunds refund the allowance of the access key, so if the key exists on the
            // account it will increase the allowance by the refund amount.
            result.new_receipts.push(Receipt::new_gas_refund(
                &action_receipt.signer_id(),
                gas_balance_refund,
                action_receipt.authorization_context().into_owned(),
                current_protocol_version,
            ));
        }

        Ok(gas_refund_result)
    }

    fn process_receipt(
        &self,
        processing_state: &mut ApplyProcessingReceiptState,
        receipt: &Receipt,
        receipt_sink: &mut ReceiptSink,
        validator_proposals: &mut Vec<ValidatorStake>,
    ) -> Result<ProcessingResult<Option<ExecutionOutcomeWithId>>, RuntimeError> {
        // Preserve queue changes and earlier receipts if this receipt is deferred.
        // Changes made while processing this receipt remain prospective until
        // compilation admission is complete. Pending changes at this point are
        // delayed queue bookkeeping (pops and pushes of deferred receipts).
        if ProtocolFeature::ContractCompilationStatus
            .enabled(processing_state.apply_state.current_protocol_version)
        {
            processing_state.state_update.commit(StateChangeCause::UpdatedDelayedReceipts);
        }

        let ApplyProcessingReceiptState {
            ref mut state_update,
            apply_state,
            epoch_info_provider,
            ref pipeline_manager,
            ref mut stats,
            ref mut instant_receipts,
            ref mut receipt_to_tx,
            ref mut executed_receipt_ids,
            ..
        } = *processing_state;
        let account_id = receipt.receiver_id();
        let read_keys_before_write = ProtocolFeature::ReadDataDependencyKeysBeforeWrite
            .enabled(apply_state.current_protocol_version);
        match receipt.versioned_receipt() {
            VersionedReceiptEnum::Data(data_receipt) => {
                // Received a new data receipt.
                // Saving the data into the state keyed by the data_id.
                if read_keys_before_write {
                    read_key_before_write(
                        state_update,
                        &TrieKey::ReceivedData {
                            receiver_id: account_id.clone(),
                            data_id: data_receipt.data_id,
                        },
                    )?;
                }
                set_received_data(
                    state_update,
                    account_id.clone(),
                    data_receipt.data_id,
                    &ReceivedData { data: data_receipt.data.clone() },
                );
                // Check if there is already a receipt that was postponed and was awaiting for the
                // given data_id.
                // If we don't have a postponed receipt yet, we don't need to do anything for now.
                if let Some(receipt_id) = get(
                    state_update,
                    &TrieKey::PostponedReceiptId {
                        receiver_id: account_id.clone(),
                        data_id: data_receipt.data_id,
                    },
                )? {
                    // There is already a receipt that is awaiting for the just received data.
                    // Removing this pending data_id for the receipt from the state.
                    state_update.remove(TrieKey::PostponedReceiptId {
                        receiver_id: account_id.clone(),
                        data_id: data_receipt.data_id,
                    });
                    // Checking how many input data items is pending for the receipt.
                    let pending_data_count: u32 = get(
                        state_update,
                        &TrieKey::PendingDataCount { receiver_id: account_id.clone(), receipt_id },
                    )?
                    .ok_or_else(|| {
                        StorageError::StorageInconsistentState(
                            "pending data count should be in the state".to_string(),
                        )
                    })?;
                    if pending_data_count == 1 {
                        // It was the last input data pending for this receipt. We'll cleanup
                        // some receipt related fields from the state and execute the receipt.

                        // Removing pending data count from the state.
                        state_update.remove(TrieKey::PendingDataCount {
                            receiver_id: account_id.clone(),
                            receipt_id,
                        });
                        // Fetching the receipt itself.
                        let ready_receipt =
                            get_postponed_receipt(state_update, account_id, receipt_id)?
                                .ok_or_else(|| {
                                    StorageError::StorageInconsistentState(
                                        "pending receipt should be in the state".to_string(),
                                    )
                                })?;
                        // Removing the receipt from the state.
                        remove_postponed_receipt(state_update, account_id, receipt_id);
                        // Executing the receipt. It will read all the input data and clean it up
                        // from the state.
                        return self
                            .apply_action_receipt(
                                state_update,
                                apply_state,
                                pipeline_manager,
                                &ready_receipt,
                                receipt_sink,
                                instant_receipts,
                                validator_proposals,
                                stats,
                                epoch_info_provider,
                                receipt_to_tx,
                                executed_receipt_ids,
                            )
                            .map(|result| result.map(Some));
                    } else {
                        // There is still some pending data for the receipt, so we update the
                        // pending data count in the state.
                        set(
                            state_update,
                            TrieKey::PendingDataCount {
                                receiver_id: account_id.clone(),
                                receipt_id,
                            },
                            &(pending_data_count.checked_sub(1).ok_or_else(|| {
                                StorageError::StorageInconsistentState(
                                    "pending data count is 0, but there is a new DataReceipt"
                                        .to_string(),
                                )
                            })?),
                        );
                    }
                }
            }
            VersionedReceiptEnum::Action(action_receipt) => {
                let executed = self.process_action_receipt(
                    receipt,
                    receipt_sink,
                    instant_receipts,
                    validator_proposals,
                    state_update,
                    apply_state,
                    epoch_info_provider,
                    pipeline_manager,
                    stats,
                    account_id,
                    action_receipt,
                    receipt_to_tx,
                    executed_receipt_ids,
                )?;

                // handle receipts that need to wait for contract compilation
                match executed {
                    ProcessingResult::Processed(Some(outcome)) => {
                        return Ok(ProcessingResult::Processed(Some(outcome)));
                    }
                    ProcessingResult::Processed(None) => {}
                    ProcessingResult::Deferred => {
                        return Ok(ProcessingResult::Deferred);
                    }
                }
            }
            VersionedReceiptEnum::PromiseYield(action_receipt) => {
                // Received a new PromiseYield receipt. We simply store it and await
                // the corresponding PromiseResume receipt.
                let &[data_id] = action_receipt.input_data_ids() else {
                    return Err(RuntimeError::ExecutionInvariantBroken(format!(
                        "a PromiseYield receipt must have exactly one input data id, got {}",
                        action_receipt.input_data_ids().len()
                    )));
                };
                if read_keys_before_write {
                    read_key_before_write(
                        state_update,
                        &TrieKey::PromiseYieldReceipt { receiver_id: account_id.clone(), data_id },
                    )?;
                }
                set_promise_yield_receipt(state_update, receipt, data_id);
            }
            VersionedReceiptEnum::PromiseResume(data_receipt) => {
                if data_receipt.data.is_none() {
                    // This is a timeout resume. Check the status to see if the receipt has been resumed.
                    let status =
                        get_promise_yield_status(state_update, account_id, data_receipt.data_id)?;
                    if status == Some(PromiseYieldStatus::ResumeInitiated) {
                        // A non-timeout resume receipt has been sent, cancel the timeout.
                        return Ok(ProcessingResult::Processed(None));
                    }
                }

                // Received a new PromiseResume receipt delivering input data for a PromiseYield.
                // It is guaranteed that the PromiseYield has exactly one input data dependency
                // and that it arrives first, so we can simply find and execute it.
                if let Some(yield_receipt) =
                    get_promise_yield_receipt(state_update, account_id, data_receipt.data_id)?
                {
                    // Remove the receipt from the state
                    remove_promise_yield_receipt(state_update, account_id, data_receipt.data_id);

                    // Clear the PromiseYield status
                    remove_promise_yield_status(state_update, account_id, data_receipt.data_id);

                    // Clean up yield_id <-> data_id mappings if this was created by yield_create_with_id
                    if let Some(yield_id) =
                        get_yield_id_for_data_id(state_update, account_id, data_receipt.data_id)?
                    {
                        remove_yield_id_mappings(
                            state_update,
                            account_id,
                            yield_id,
                            data_receipt.data_id,
                        );
                    }

                    // Save the data into the state keyed by the data_id
                    if read_keys_before_write {
                        read_key_before_write(
                            state_update,
                            &TrieKey::ReceivedData {
                                receiver_id: account_id.clone(),
                                data_id: data_receipt.data_id,
                            },
                        )?;
                    }
                    set_received_data(
                        state_update,
                        account_id.clone(),
                        data_receipt.data_id,
                        &ReceivedData { data: data_receipt.data.clone() },
                    );

                    // Execute the PromiseYield receipt. It will read the input data and clean it
                    // up from the state.
                    return self
                        .apply_action_receipt(
                            state_update,
                            apply_state,
                            pipeline_manager,
                            &yield_receipt,
                            receipt_sink,
                            instant_receipts,
                            validator_proposals,
                            stats,
                            epoch_info_provider,
                            receipt_to_tx,
                            executed_receipt_ids,
                        )
                        .map(|result| result.map(Some));
                } else {
                    // If the user happens to call `promise_yield_resume` multiple times, it may so
                    // happen that multiple PromiseResume receipts are delivered. We can safely
                    // ignore all but the first.
                    return Ok(ProcessingResult::Processed(None));
                }
            }
            VersionedReceiptEnum::GlobalContractDistribution(_) => {
                let compute = apply_global_contract_distribution_receipt(
                    receipt,
                    apply_state,
                    epoch_info_provider,
                    state_update,
                    receipt_sink,
                    receipt_to_tx,
                )?;
                let compute = match compute {
                    ProcessingResult::Processed(compute) => compute,
                    ProcessingResult::Deferred => {
                        return Ok(ProcessingResult::Deferred);
                    }
                };
                processing_state.total.add(0, compute)?;
                return Ok(ProcessingResult::Processed(None));
            }
        };
        // We didn't trigger execution, so we need to commit the state.
        state_update
            .commit(StateChangeCause::PostponedReceipt { receipt_hash: receipt.get_hash() });
        Ok(ProcessingResult::Processed(None))
    }

    /// Received a new action receipt. We'll first check how many input data items
    /// were already received before and saved in the state.
    /// And if we have all input data, then we can immediately execute the receipt.
    /// If not, then we will postpone this receipt for later.
    fn process_action_receipt(
        &self,
        receipt: &Receipt,
        receipt_sink: &mut ReceiptSink,
        instant_receipts: &mut VecDeque<Receipt>,
        validator_proposals: &mut Vec<ValidatorStake>,
        state_update: &mut TrieUpdate,
        apply_state: &ApplyState,
        epoch_info_provider: &dyn EpochInfoProvider,
        pipeline_manager: &ReceiptPreparationPipeline,
        stats: &mut ChunkApplyStatsV1,
        account_id: &AccountId,
        action_receipt: VersionedActionReceipt<'_>,
        receipt_to_tx: &mut Vec<(CryptoHash, ReceiptToTxInfo)>,
        executed_receipt_ids: &mut HashSet<CryptoHash>,
    ) -> Result<ProcessingResult<Option<ExecutionOutcomeWithId>>, RuntimeError> {
        let read_keys_before_write = ProtocolFeature::ReadDataDependencyKeysBeforeWrite
            .enabled(apply_state.current_protocol_version);
        let mut pending_data_count: u32 = 0;
        for data_id in action_receipt.input_data_ids() {
            if !has_received_data(state_update, account_id, *data_id)? {
                pending_data_count += 1;
                // The data for a given data_id is not available, so we save a link to this
                // receipt_id for the pending data_id into the state.
                let key = TrieKey::PostponedReceiptId {
                    receiver_id: account_id.clone(),
                    data_id: *data_id,
                };
                if read_keys_before_write {
                    read_key_before_write(state_update, &key)?;
                }
                set(state_update, key, receipt.receipt_id());
            }
        }

        if pending_data_count == 0 {
            // All input data is available. Executing the receipt. It will cleanup
            // input data from the state.
            return self
                .apply_action_receipt(
                    state_update,
                    apply_state,
                    pipeline_manager,
                    receipt,
                    receipt_sink,
                    instant_receipts,
                    validator_proposals,
                    stats,
                    epoch_info_provider,
                    receipt_to_tx,
                    executed_receipt_ids,
                )
                .map(|result| result.map(Some));
        } else {
            // Not all input data is available now.
            // Save the counter for the number of pending input data items into the state.
            let count_key = TrieKey::PendingDataCount {
                receiver_id: account_id.clone(),
                receipt_id: *receipt.receipt_id(),
            };
            let receipt_key = TrieKey::PostponedReceipt {
                receiver_id: account_id.clone(),
                receipt_id: *receipt.receipt_id(),
            };
            if read_keys_before_write {
                read_key_before_write(state_update, &count_key)?;
                read_key_before_write(state_update, &receipt_key)?;
            }
            set(state_update, count_key, &pending_data_count);
            // Save the receipt itself into the state.
            set_postponed_receipt(state_update, receipt);
        }

        Ok(ProcessingResult::Processed(None))
    }

    /// Iterates over the validators in the current shard and updates their accounts to return stake
    /// and allocate rewards. Also updates protocol treasury account if it belongs to the current
    /// shard.
    fn update_validator_accounts(
        &self,
        state_update: &mut TrieUpdate,
        validator_accounts_update: &ValidatorAccountsUpdate,
    ) -> Result<(), RuntimeError> {
        for (account_id, max_of_stakes) in &validator_accounts_update.stake_info {
            let account = get_account(state_update, account_id)?;
            // An uninitialized account has no `locked` field, so none of this applies
            // and it is skipped. The only way it could appear in stake_info is when a
            // validator deletes their account and re-creates in an uninitialized state.
            // None of the checked values could be positive in such case. The check is
            // defense in depth, so that minted tokens do not leak from the supply if
            // this path ever becomes reachable.
            if account.as_ref().is_some_and(|account| !account.is_initialized()) {
                let rewards = &validator_accounts_update.validator_rewards;
                let reward = *rewards.get(account_id).unwrap_or(&Balance::ZERO);
                let proposals = &validator_accounts_update.last_proposals;
                let last_proposal = *proposals.get(account_id).unwrap_or(&Balance::ZERO);
                if *max_of_stakes > Balance::ZERO
                    || reward > Balance::ZERO
                    || last_proposal > Balance::ZERO
                {
                    return Err(StorageError::StorageInconsistentState(format!(
                        "FATAL: staking invariant does not hold. Uninitialized account \
                         {account_id} can hold no locked balance: max of stakes \
                         {max_of_stakes}, reward {reward}, last proposal {last_proposal}"
                    ))
                    .into());
                }
                continue;
            }
            if let Some(mut account) = account {
                if let Some(reward) = validator_accounts_update.validator_rewards.get(account_id) {
                    tracing::trace!(target: "runtime", %account_id, %reward, locked = %account.locked(), "account adding reward to stake");
                    let locked = account.locked().checked_add(*reward).ok_or_else(|| {
                        RuntimeError::UnexpectedIntegerOverflow("update_validator_accounts".into())
                    })?;
                    account.set_locked(locked).or_inconsistent_state(account_id)?;
                }

                tracing::trace!(target: "runtime",
                       %account_id, locked = %account.locked(), %max_of_stakes,
                       "account stake and max of stakes"
                );
                if account.locked() < *max_of_stakes {
                    return Err(StorageError::StorageInconsistentState(format!(
                        "FATAL: staking invariant does not hold. \
                         Account stake {} is less than maximum of stakes {} in the past three epochs",
                        account.locked(),
                        max_of_stakes)).into());
                }
                let last_proposal = *validator_accounts_update
                    .last_proposals
                    .get(account_id)
                    .unwrap_or(&Balance::ZERO);
                let return_stake = account
                    .locked()
                    .checked_sub(max(*max_of_stakes, last_proposal))
                    .ok_or_else(|| {
                        RuntimeError::UnexpectedIntegerOverflow(
                            "update_validator_accounts - return stake".into(),
                        )
                    })?;
                tracing::trace!(target: "runtime", %account_id, %return_stake, "account return stake");
                let locked = account.locked().checked_sub(return_stake).ok_or_else(|| {
                    RuntimeError::UnexpectedIntegerOverflow(
                        "update_validator_accounts - set_locked".into(),
                    )
                })?;
                account.set_locked(locked).or_inconsistent_state(account_id)?;
                account.set_amount(account.amount().checked_add(return_stake).ok_or_else(
                    || {
                        RuntimeError::UnexpectedIntegerOverflow(
                            "update_validator_accounts - set_amount".into(),
                        )
                    },
                )?);

                set_account(state_update, account_id.clone(), &account);
            } else if *max_of_stakes > Balance::ZERO {
                // if max_of_stakes > 0, it means that the account must have locked balance
                // and therefore must exist
                return Err(StorageError::StorageInconsistentState(format!(
                    "Account {} with max of stakes {} is not found",
                    account_id, max_of_stakes
                ))
                .into());
            }
        }

        if let Some(account_id) = &validator_accounts_update.protocol_treasury_account_id {
            // If protocol treasury stakes, then the rewards was already distributed above.
            if !validator_accounts_update.stake_info.contains_key(account_id) {
                let mut account = get_account(state_update, account_id)?.ok_or_else(|| {
                    StorageError::StorageInconsistentState(format!(
                        "Protocol treasury account {} is not found",
                        account_id
                    ))
                })?;
                let treasury_reward = *validator_accounts_update
                    .validator_rewards
                    .get(account_id)
                    .ok_or_else(|| {
                        StorageError::StorageInconsistentState(format!(
                            "Validator reward for the protocol treasury account {} is not found",
                            account_id
                        ))
                    })?;
                account.set_amount(account.amount().checked_add(treasury_reward).ok_or_else(
                    || {
                        RuntimeError::UnexpectedIntegerOverflow(
                            "update_validator_accounts - treasure_reward".into(),
                        )
                    },
                )?);
                set_account(state_update, account_id.clone(), &account);
            }
        }
        state_update.commit(StateChangeCause::ValidatorAccountsUpdate);

        Ok(())
    }

    /// Applies new signed transactions and incoming receipts for some chunk/shard on top of
    /// given trie and the given state root.
    ///
    /// If the validator accounts update is provided, updates validators accounts.
    ///
    /// Returns an `ApplyResult` that contains the new state root, trie changes,
    /// new outgoing receipts, execution outcomes for all transactions, local action receipts
    /// (generated from transactions with signer == receivers) and incoming action receipts.
    ///
    /// Invalid transactions should have been filtered out by the chunk producer, but if a chunk
    /// containing invalid transactions does make it to here, these transactions are skipped. This
    /// does pollute the chain with junk data, but it also allows the protocol to make progress, as
    /// the only alternative way to handle these transactions is to make the entire chunk invalid.
    #[instrument(target = "runtime", level = "trace", "apply", skip_all, fields(
        protocol_version = apply_state.current_protocol_version,
        num_transactions = signed_txs.len(),
        gas_burnt = tracing::field::Empty,
        compute_usage = tracing::field::Empty,
        tag_block_production = true
    ))]
    pub fn apply(
        &self,
        trie: Trie,
        validator_accounts_update: &Option<ValidatorAccountsUpdate>,
        apply_state: &ApplyState,
        incoming_receipts: &[Receipt],
        signed_txs: SignedValidPeriodTransactions,
        epoch_info_provider: &dyn EpochInfoProvider,
        state_patch: SandboxStatePatch,
    ) -> Result<ApplyResult, RuntimeError> {
        metrics::TRANSACTION_APPLIED_TOTAL.inc_by(signed_txs.len() as u64);

        // state_patch must be empty unless this is sandbox build.  Thanks to
        // conditional compilation this always resolves to true so technically
        // the check is not necessary.  It’s defense in depth to make sure any
        // future refactoring won’t break the condition.
        assert!(cfg!(feature = "sandbox") || state_patch.is_empty());

        // What this function does can be broken down conceptually into the following steps:
        // 1. Update validator accounts.
        // 2. Process transactions.
        // 3. Process receipts.
        // 4. Validate and apply the state update.
        let mut processing_state =
            ApplyProcessingState::new(&apply_state, trie, epoch_info_provider);
        processing_state.stats.transactions_num = signed_txs.len().try_into().unwrap();
        processing_state.stats.incoming_receipts_num = incoming_receipts.len().try_into().unwrap();
        processing_state.stats.is_new_chunk = apply_state.is_new_chunk;

        if let Some(prefetcher) = &mut processing_state.prefetcher {
            // Prefetcher is allowed to fail
            _ = prefetcher.prefetch_transactions_data(&signed_txs);
        }

        // Step 1: update validator accounts.
        if let Some(validator_accounts_update) = validator_accounts_update {
            self.update_validator_accounts(
                &mut processing_state.state_update,
                validator_accounts_update,
            )?;
        }

        let delayed_receipts = DelayedReceiptQueueWrapper::new(
            DelayedReceiptQueue::load(&processing_state.state_update)?,
            epoch_info_provider,
            apply_state.shard_id,
            apply_state.epoch_id,
        );

        // Bandwidth scheduler should be run for every chunk, including the missing ones.
        let bandwidth_scheduler_output = run_bandwidth_scheduler(
            apply_state,
            &mut processing_state.state_update,
            epoch_info_provider,
            &mut processing_state.stats.bandwidth_scheduler,
        )?;

        // If the chunk is missing, exit early and don't process any receipts.
        if !apply_state.is_new_chunk {
            return missing_chunk_apply_result(
                &delayed_receipts,
                processing_state,
                &bandwidth_scheduler_output,
            );
        }

        let mut processing_state =
            processing_state.into_processing_receipt_state(incoming_receipts, delayed_receipts);
        let own_congestion_info =
            apply_state.own_congestion_info(&processing_state.state_update)?;
        let mut receipt_sink = ReceiptSink::new(
            &processing_state.state_update.trie,
            apply_state,
            own_congestion_info,
            bandwidth_scheduler_output,
            processing_state.epoch_info_provider,
        )?;
        // Forward buffered receipts from previous chunks.
        receipt_sink.forward_from_buffer(&mut processing_state.state_update, apply_state)?;

        // Step 2: process transactions.
        self.process_transactions(&mut processing_state, signed_txs, &mut receipt_sink)?;

        // Step 3: process receipts.
        let process_receipts_result =
            self.process_receipts(&mut processing_state, &mut receipt_sink)?;

        // After receipt processing is done, report metrics on outgoing buffers
        // and on congestion indicators.
        metrics::report_congestion_metrics(
            &receipt_sink,
            apply_state.shard_id,
            &apply_state.config.congestion_control_config,
        );

        // Step 4: validate and apply the state update.
        self.validate_apply_state_update(
            processing_state,
            process_receipts_result,
            receipt_sink,
            state_patch,
        )
    }

    fn apply_state_patch(&self, state_update: &mut TrieUpdate, state_patch: SandboxStatePatch) {
        if state_patch.is_empty() {
            return;
        }
        for record in state_patch {
            match record {
                StateRecord::Account { account_id, account } => {
                    set_account(state_update, account_id, &account);
                }
                StateRecord::Data { account_id, data_key, value } => {
                    state_update.set(
                        TrieKey::ContractData { key: data_key.into(), account_id },
                        value.into(),
                    );
                }
                StateRecord::Contract { account_id, code } => {
                    let acc = get_account(state_update, &account_id).expect("Failed to read state").expect("Code state record should be preceded by the corresponding account record");
                    // Recompute contract code hash.
                    let code = ContractCode::new(code, None);
                    state_update.set_code(account_id, &code);
                    assert_eq!(*code.hash(), acc.contract().local_code().unwrap_or_default());
                }
                StateRecord::AccessKey { account_id, public_key, access_key } => {
                    set_access_key_by_handle(state_update, account_id, public_key, &access_key);
                }
                _ => unimplemented!(
                    "patch_state can only patch Account, AccessKey, Contract and Data kind of StateRecord"
                ),
            }
        }
        state_update.commit(StateChangeCause::Migration);
    }

    /// Processes a collection of transactions.
    ///
    /// Fills the `processing_state` with local receipts generated during processing of the
    /// transactions.
    ///
    /// Any transactions that fail to validate (e.g. invalid nonces, unknown signing keys,
    /// insufficient NEAR balance, etc.) will be skipped, producing no receipts.
    #[instrument(
        target = "runtime",
        level = "trace",
        "process_transactions",
        skip_all,
        fields(tag_block_production = true)
    )]
    fn process_transactions(
        &self,
        processing_state: &mut ApplyProcessingReceiptState,
        signed_txs: SignedValidPeriodTransactions,
        receipt_sink: &mut ReceiptSink,
    ) -> Result<(), RuntimeError> {
        let num_transactions = signed_txs.len();
        let protocol_version = processing_state.protocol_version;

        let mut validations: Vec<Option<InvalidTxError>> = vec![None; num_transactions];

        // The ECCs of a chunk may use only their shares of its compute and storage proof. Apply
        // keeps to them under Spice too, where the producers pack no ECCs yet.
        let apply_state = processing_state.apply_state;
        let mut external_calls =
            ExternalCallsInChunk::new(&apply_state.config, apply_state.gas_limit);
        let (maybe_expired_txs, tx_expiration_flags) =
            signed_txs.get_potentially_expired_transactions_and_expiration_flags();
        let shard_layout =
            if ProtocolFeature::SkipForeignShardTransactions.enabled(protocol_version) {
                Some(processing_state.epoch_info_provider.shard_layout(&apply_state.epoch_id)?)
            } else {
                None
            };
        let shard_layout_and_id =
            shard_layout.as_ref().map(|layout| (layout, apply_state.shard_id));
        // Decided before anything is read from the state, so that nothing is read for them.
        let skipped = find_skipped_transactions(maybe_expired_txs, shard_layout_and_id);
        let mut num_skipped_txs = skipped.iter().filter(|skipped| **skipped).count();

        let ((), (accounts, access_keys, gas_key_nonces)) = rayon::join(
            || {
                maybe_expired_txs
                    .par_iter()
                    .zip(tx_expiration_flags.par_iter())
                    .zip(validations.par_iter_mut())
                    .for_each(|((tx, non_expired), validation)| {
                        if !non_expired {
                            *validation = Some(InvalidTxError::Expired);
                            return;
                        }
                        let tx_hash = tx.hash();
                        let config = &processing_state.apply_state.config;
                        if let Err(err) =
                            validate_transaction_envelope(config, tx, protocol_version)
                        {
                            tracing::debug!(?tx_hash, error=?&err, "transaction invalid");
                            *validation = Some(err);
                        }
                    });
            },
            || {
                // Use a faster hash builder and more shards to shorten time spent in
                // these shared maps when many rayon workers prefetch signer data.
                let accounts = dashmap::DashMap::with_capacity_and_hasher_and_shard_amount(
                    num_transactions,
                    AHashRandomState::new(),
                    128,
                );
                let access_keys = dashmap::DashMap::with_capacity_and_hasher_and_shard_amount(
                    num_transactions,
                    AHashRandomState::new(),
                    128,
                );
                // Gas key nonces are stored separately from access keys
                let gas_key_nonces: dashmap::DashMap<
                    (&AccountId, &PublicKey, NonceIndex),
                    Result<Option<Nonce>, StorageError>,
                    AHashRandomState,
                > = dashmap::DashMap::with_capacity_and_hasher_and_shard_amount(
                    num_transactions,
                    AHashRandomState::new(),
                    128,
                );

                maybe_expired_txs
                    .par_iter()
                    .zip(tx_expiration_flags.par_iter())
                    .zip(skipped.par_iter())
                    .for_each(|((tx, non_expired), skipped)| {
                        if !non_expired || *skipped {
                            return;
                        }
                        let tx = match tx {
                            TransactionEnvelope::Signed(tx) => tx,
                            // The contract of an ECC is read when the call is processed, after
                            // the check of the chunk's shares for ECCs: the read counts toward
                            // them, and a call past them reads nothing.
                            TransactionEnvelope::Unsigned(_) => return,
                        };
                        let signer_id = tx.transaction.signer_id();
                        let pubkey = tx.transaction.public_key();
                        accounts.entry(signer_id).or_insert_with(|| {
                            get_account(&processing_state.state_update, signer_id)
                        });
                        access_keys.entry((signer_id, pubkey)).or_insert_with(|| {
                            get_access_key(&processing_state.state_update, signer_id, pubkey)
                        });
                        // For gas key transactions, also prefetch the nonce
                        if let Some(nonce_index) = tx.transaction.nonce().nonce_index() {
                            gas_key_nonces.entry((signer_id, pubkey, nonce_index)).or_insert_with(
                                || {
                                    get_gas_key_nonce(
                                        &processing_state.state_update,
                                        signer_id,
                                        pubkey,
                                        nonce_index,
                                    )
                                },
                            );
                        }
                    });
                (accounts, access_keys, gas_key_nonces)
            },
        );

        for ((envelope, maybe_validation_error), skipped) in
            maybe_expired_txs.iter().zip(validations).zip(skipped)
        {
            if skipped {
                continue;
            }
            metrics::TRANSACTION_PROCESSED_TOTAL.inc();
            let tx = match envelope {
                TransactionEnvelope::Signed(tx) => tx,
                TransactionEnvelope::Unsigned(ecc) => {
                    let processed = process_external_call(
                        &mut processing_state.state_update,
                        processing_state.apply_state,
                        processing_state.epoch_info_provider,
                        &mut external_calls,
                        &accounts,
                        ecc,
                        maybe_validation_error,
                    )?;
                    match processed {
                        ExternalCallResult::Processed(processed) => {
                            record_external_call(processing_state, receipt_sink, ecc, processed)?;
                        }
                        ExternalCallResult::Deferred { compute } => {
                            processing_state.total.add(0, compute)?;
                            num_skipped_txs += 1;
                        }
                    }
                    continue;
                }
            };
            if let Some(err) = maybe_validation_error {
                metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                let outcome = ExecutionOutcomeWithId::failed(tx, err);
                processing_state.outcomes.push(outcome);
                continue;
            }
            let signer_id = tx.transaction.signer_id();
            let pubkey = tx.transaction.public_key();
            let gas_price = processing_state.apply_state.gas_price;
            let tx_hash = tx.hash();
            let block_height = processing_state.apply_state.block_height;

            let cost =
                match tx_cost(&processing_state.apply_state.config, &tx.transaction, gas_price) {
                    Ok(c) => c,
                    Err(error) => {
                        metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                        let tx_error = match error {
                            IntegerOverflowError => InvalidTxError::CostOverflow,
                        };
                        let outcome = ExecutionOutcomeWithId::failed(tx, tx_error);
                        let error = &error as &dyn std::error::Error;
                        tracing::debug!(%tx_hash, error, "transaction cost calculation failed");
                        processing_state.outcomes.push(outcome);
                        continue;
                    }
                };

            let mut account =
                accounts.get_mut(signer_id).expect("accounts should've been prefetched");
            let account = match &mut *account {
                Ok(Some(a)) => a,
                Ok(None) => {
                    metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                    tracing::debug!(%tx_hash, "transaction signed by unknown account");
                    let outcome = ExecutionOutcomeWithId::failed(
                        tx,
                        InvalidTxError::InvalidSignerId { signer_id: signer_id.to_string() },
                    );
                    processing_state.outcomes.push(outcome);
                    continue;
                }
                Err(e) => return Err(e.clone().into()),
            };

            let mut access_key = access_keys
                .get_mut(&(signer_id, pubkey))
                .expect("access keys should've been prefetched");
            let mut access_key = match &mut *access_key {
                Ok(Some(ak)) => Some(ak),
                // A self-signed state init is the only transaction that may have
                // no access key: the key it is signed with arrives with the
                // state init the transaction itself carries. Its nonce lives on
                // the account instead, so nothing is written to the key store.
                Ok(None) if is_bootstrap(account, &tx.transaction) => None,
                Ok(None) => {
                    metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                    tracing::debug!(%tx_hash, "transaction signed by unknown signing key");
                    let outcome = ExecutionOutcomeWithId::failed(
                        tx,
                        InvalidTxError::InvalidAccessKeyError(
                            InvalidAccessKeyError::AccessKeyNotFound {
                                account_id: signer_id.clone(),
                                public_key: Box::new(pubkey.clone()),
                            },
                        ),
                    );

                    processing_state.outcomes.push(outcome);
                    continue;
                }
                Err(e) => return Err(e.clone().into()),
            };

            let gas_key_nonce = |nonce_index| {
                gas_key_nonces
                    .get(&(signer_id, pubkey, nonce_index))
                    .expect("gas key nonces should've been prefetched")
                    .clone()
            };

            let nonce_index = tx.transaction.nonce().nonce_index();
            let authorization = TxAuthorizationRef::new(access_key.as_deref(), nonce_index);
            let verdict = verify_and_charge_tx_ephemeral(
                &processing_state.apply_state.config,
                account,
                authorization,
                &tx.transaction,
                &cost,
                Some(block_height),
                &PendingConstraints::default(),
                gas_key_nonce,
            )?;

            // Build the outcome and extract the verification result (if any).
            let (outcome, result) = match verdict {
                TxVerdict::DepositFailed { result, error } => {
                    debug_assert!(
                        error.uses_nonce(),
                        "deposit failure must use the nonce: {error:?}"
                    );
                    metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                    tracing::debug!(
                        %tx_hash,
                        error = &error as &dyn std::error::Error,
                        "gas key transaction failed deposit check, charging gas"
                    );
                    // All gas used for converting the transaction to a receipt is burnt.
                    let outcome = ExecutionOutcomeWithId::failed_with_gas_burnt(
                        tx,
                        error,
                        cost.gas_burnt,
                        cost.burnt_amount,
                    );
                    (outcome, result)
                }
                TxVerdict::Success(result) => {
                    let receipt_id = create_receipt_id_from_transaction(
                        tx_hash,
                        processing_state.apply_state.block_height,
                    );
                    let receipt = Receipt::from_tx(
                        receipt_id,
                        signer_id.clone(),
                        tx.transaction.receiver_id().clone(),
                        pubkey.clone(),
                        result.receipt_gas_price,
                        tx.transaction.actions().to_vec(),
                        processing_state.apply_state.current_protocol_version,
                    );
                    let outcome = ExecutionOutcomeWithId {
                        id: tx.get_hash(),
                        outcome: ExecutionOutcome {
                            status: ExecutionStatus::SuccessReceiptId(*receipt.receipt_id()),
                            logs: vec![],
                            receipt_ids: vec![*receipt.receipt_id()],
                            gas_burnt: result.gas_burnt,
                            compute_usage: Some(result.compute_burnt),
                            tokens_burnt: result.burnt_amount,
                            executor_id: signer_id.clone(),
                            // TODO: profile data is only counted in apply_action, which only happened at process_receipt
                            // VerificationResult needs updates to incorporate profile data to support profile data of txns
                            metadata: ExecutionMetadata::V1,
                        },
                    };
                    send_transaction_receipt(
                        processing_state,
                        receipt_sink,
                        receipt,
                        *tx_hash,
                        signer_id,
                    )?;
                    metrics::TRANSACTION_PROCESSED_SUCCESSFULLY_TOTAL.inc();
                    (outcome, result)
                }
                TxVerdict::Failed(error) => {
                    debug_assert!(!error.uses_nonce(), "failure must not use the nonce: {error:?}");
                    metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                    tracing::debug!(%tx_hash, error = &error as &dyn std::error::Error, "transaction failed verify/charge");
                    let outcome = ExecutionOutcomeWithId::failed(tx, error);
                    processing_state.outcomes.push(outcome);
                    continue;
                }
            };
            // Accumulate burnt gas stats.
            match safe_add_balance(
                processing_state.stats.balance.tx_burnt_amount,
                outcome.outcome.tokens_burnt,
            ) {
                Ok(new_balance) => {
                    processing_state.stats.balance.tx_burnt_amount = new_balance;
                }
                Err(err) => {
                    // We just drop the transaction here and do not produce any outcome for it.
                    // This should never happen unless there is a bug in the code.
                    metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
                    tracing::error!(
                        target: "runtime",
                        tx_hash=?tx.hash(),
                        tx_burnt_amount=?outcome.outcome.tokens_burnt,
                        ?err,
                        "chunk total burnt gas overflow",
                    );
                    continue;
                }
            }

            let compute = outcome
                .outcome
                .compute_usage
                .expect("`process_transaction` must populate compute usage");
            processing_state.total.add(outcome.outcome.gas_burnt.as_gas(), compute)?;
            processing_state.outcomes.push(outcome);

            result.apply(account, access_key.as_deref_mut())?;
            set_account(&mut processing_state.state_update, signer_id.clone(), account);
            // Update gas key nonce if applicable
            if let Some((nonce_index, new_nonce)) = result.gas_key_nonce_update() {
                set_gas_key_nonce(
                    &mut processing_state.state_update,
                    signer_id.clone(),
                    pubkey.clone(),
                    nonce_index,
                    new_nonce,
                );
                // Also update the cached value for subsequent transactions in the same chunk
                if let Some(mut entry) = gas_key_nonces.get_mut(&(signer_id, pubkey, nonce_index)) {
                    *entry = Ok(Some(new_nonce));
                }
            }
            // Nothing to write on the bootstrap path: the key does not exist yet
            // and the state init is what creates it. Writing one here would leave
            // an uninitialized account holding a key if the state init then failed.
            if let Some(access_key) = access_key.as_deref_mut() {
                set_access_key(
                    &mut processing_state.state_update,
                    signer_id.clone(),
                    pubkey.clone(),
                    access_key,
                );
            }
            processing_state
                .state_update
                .commit(StateChangeCause::TransactionProcessing { tx_hash: tx.get_hash() });
        }

        debug_assert!(processing_state.outcomes.len() == num_transactions - num_skipped_txs);

        processing_state
            .metrics
            .tx_processing_done(processing_state.total.gas, processing_state.total.compute);

        Ok(())
    }

    /// This function wraps [Runtime::process_receipt]. It adds a tracing span around the latter
    /// and populates various metrics.
    fn process_receipt_with_metrics(
        &self,
        receipt: &Receipt,
        processing_state: &mut ApplyProcessingReceiptState,
        mut receipt_sink: &mut ReceiptSink,
        mut validator_proposals: &mut Vec<ValidatorStake>,
    ) -> Result<ProcessingResult<()>, RuntimeError> {
        let span = tracing::trace_span!(
            target: "runtime",
            "process_receipt",
            receipt_id = %receipt.receipt_id(),
            predecessor = %receipt.predecessor_id(),
            receiver = %receipt.receiver_id(),
            gas_burnt = tracing::field::Empty,
            compute_usage = tracing::field::Empty,
        )
        .entered();

        let state_update = &mut processing_state.state_update;
        let trie = state_update.trie();
        let recorded_storage_size_before = trie.recorded_storage_size();
        let storage_proof_size_upper_bound_before = trie.recorded_storage_size_upper_bound();

        // Main logic
        let result = self.process_receipt(
            processing_state,
            receipt,
            &mut receipt_sink,
            &mut validator_proposals,
        );

        let shard_id_str = processing_state.apply_state.shard_id.to_string();
        let trie = processing_state.state_update.trie();

        let recorded_storage_diff = trie.recorded_storage_size() - recorded_storage_size_before;
        let recorded_storage_upper_bound_diff =
            trie.recorded_storage_size_upper_bound() - storage_proof_size_upper_bound_before;
        metrics::RECEIPT_RECORDED_SIZE
            .with_label_values(&[shard_id_str.as_str()])
            .observe(recorded_storage_diff as f64);
        metrics::RECEIPT_RECORDED_SIZE_UPPER_BOUND
            .with_label_values(&[shard_id_str.as_str()])
            .observe(recorded_storage_upper_bound_diff as f64);
        let recorded_storage_proof_ratio =
            recorded_storage_upper_bound_diff as f64 / f64::max(1.0, recorded_storage_diff as f64);
        // Record the ratio only for large receipts, small receipts can have a very high ratio,
        // but the ratio is not that important for them.
        if recorded_storage_upper_bound_diff > 100_000 {
            metrics::RECEIPT_RECORDED_SIZE_UPPER_BOUND_RATIO
                .with_label_values(&[shard_id_str.as_str()])
                .observe(recorded_storage_proof_ratio);
        }

        match result? {
            ProcessingResult::Processed(Some(outcome_with_id)) => {
                let gas_burnt = outcome_with_id.outcome.gas_burnt;
                let compute_usage = outcome_with_id
                    .outcome
                    .compute_usage
                    .expect("`process_receipt` must populate compute usage");
                let total = &mut processing_state.total;
                total.add(gas_burnt.as_gas(), compute_usage)?;
                span.record("gas_burnt", gas_burnt.as_gas());
                span.record("compute_usage", compute_usage);

                processing_state.outcomes.push(outcome_with_id);
            }
            ProcessingResult::Processed(None) => {}
            ProcessingResult::Deferred => {
                return Ok(ProcessingResult::Deferred);
            }
        }
        Ok(ProcessingResult::Processed(()))
    }

    #[instrument(target = "runtime", level = "trace", "process_local_receipts", skip_all, fields(
        num_receipts = processing_state.local_receipts.len(),
        gas_burnt = tracing::field::Empty,
        compute_usage = tracing::field::Empty,
    ))]
    fn process_local_receipts(
        &self,
        mut processing_state: &mut ApplyProcessingReceiptState,
        receipt_sink: &mut ReceiptSink,
        compute_limit: u64,
        validator_proposals: &mut Vec<ValidatorStake>,
    ) -> Result<(), RuntimeError> {
        let local_processing_start = std::time::Instant::now();
        let local_receipt_count = processing_state.local_receipts.len();
        let local_receipts = std::mem::take(&mut processing_state.local_receipts);
        processing_state.outcomes.reserve(local_receipt_count);
        if let Some(prefetcher) = &mut processing_state.prefetcher {
            // Prefetcher is allowed to fail
            let (front, back) = local_receipts.as_slices();
            _ = prefetcher.prefetch_receipts_data(front);
            _ = prefetcher.prefetch_receipts_data(back);
        }

        let mut prep_lookahead_iter = local_receipts.iter().map(IteratedReceipt::ForThisShard);
        // Advance the preparation by one step (stagger it) so that we're preparing one interesting
        // receipt in advance.
        let mut next_schedule_after = schedule_contract_preparation(
            &mut processing_state.pipeline_manager,
            &processing_state.state_update,
            &mut prep_lookahead_iter,
        );

        for receipt in &local_receipts {
            if processing_state.total.compute >= compute_limit
                || processing_state.state_update.trie.check_proof_size_limit_exceed()
                || processing_state.state_update.contract_compilation_limit_reached()
            {
                processing_state.delayed_receipts.push(
                    &mut processing_state.state_update,
                    &receipt,
                    &processing_state.apply_state,
                )?;
            } else {
                if let Some(nsi) = &mut next_schedule_after {
                    *nsi = nsi.saturating_sub(1);
                    if *nsi == 0 {
                        // We're about to process a receipt that has been submitted for
                        // preparation, so lets submit the next one in anticipation that it might
                        // be processed too (it might also be not if we run out of gas/compute.)
                        next_schedule_after = schedule_contract_preparation(
                            &mut processing_state.pipeline_manager,
                            &processing_state.state_update,
                            &mut prep_lookahead_iter,
                        );
                    }
                }
                // NOTE: We don't need to validate the local receipt, because it's just validated in
                // the `verify_and_charge_tx_ephemeral`.
                if matches!(
                    self.process_receipt_and_instant_receipts(
                        receipt,
                        &mut processing_state,
                        receipt_sink,
                        validator_proposals,
                    )?,
                    ProcessingResult::Processed(())
                ) {
                    processing_state.processed_receipts.push(ProcessedReceipt {
                        receipt: receipt.clone(),
                        source: ReceiptSource::Local,
                    });
                } else {
                    processing_state.delayed_receipts.push(
                        &mut processing_state.state_update,
                        receipt,
                        &processing_state.apply_state,
                    )?;
                }
            }
        }

        let span = tracing::Span::current();
        span.record("gas_burnt", processing_state.total.gas);
        span.record("compute_usage", processing_state.total.compute);
        processing_state.metrics.local_receipts_done(
            local_receipt_count as u64,
            local_processing_start.elapsed(),
            processing_state.total.gas,
            processing_state.total.compute,
        );
        Ok(())
    }

    #[instrument(
        target = "runtime",
        level = "trace",
        "process_delayed_receipts",
        skip_all,
        fields(num_receipts = processing_state.delayed_receipts.upper_bound_len(), gas_burnt, compute_usage)
    )]
    fn process_delayed_receipts(
        &self,
        mut processing_state: &mut ApplyProcessingReceiptState,
        receipt_sink: &mut ReceiptSink,
        compute_limit: u64,
        had_backlog: bool,
        validator_proposals: &mut Vec<ValidatorStake>,
    ) -> Result<(), RuntimeError> {
        let delayed_processing_start = std::time::Instant::now();
        let protocol_version = processing_state.protocol_version;
        let mut delayed_receipt_count = 0;

        let mut next_schedule_after = {
            let mut prep_lookahead_iter =
                processing_state.delayed_receipts.peek_iter(&processing_state.state_update);
            schedule_contract_preparation(
                &mut processing_state.pipeline_manager,
                &processing_state.state_update,
                &mut prep_lookahead_iter,
            )
        };

        loop {
            let is_backlog_head = had_backlog && delayed_receipt_count == 0;
            if processing_state.total.compute >= compute_limit
                || processing_state.state_update.trie.check_proof_size_limit_exceed()
                || (!is_backlog_head
                    && processing_state.state_update.contract_compilation_limit_reached())
            {
                break;
            }

            let receipt =
                processing_state.delayed_receipts.pop(&mut processing_state.state_update)?;
            // Break loop if there are no more receipts to be processed.
            let Some(receipt) = receipt else {
                break;
            };
            let stored_receipt = receipt;
            let receipt = stored_receipt.get_receipt();

            // TODO(resharding): Add metric for tracking number of
            delayed_receipt_count += 1;
            if let Some(nsi) = &mut next_schedule_after {
                *nsi = nsi.saturating_sub(1);
                if *nsi == 0 {
                    let mut prep_lookahead_iter =
                        processing_state.delayed_receipts.peek_iter(&processing_state.state_update);
                    next_schedule_after = schedule_contract_preparation(
                        &mut processing_state.pipeline_manager,
                        &processing_state.state_update,
                        &mut prep_lookahead_iter,
                    );
                }
            }

            if let Some(prefetcher) = &mut processing_state.prefetcher {
                // Prefetcher is allowed to fail
                _ = prefetcher.prefetch_receipts_data(std::slice::from_ref(&receipt));
            }

            // Validating the delayed receipt. If it fails, it's likely the state is inconsistent.
            validate_receipt(
                &processing_state.apply_state.config.wasm_config.limit_config,
                &receipt,
                protocol_version,
                ValidateReceiptMode::ExistingReceipt,
            )
            .map_err(|e| {
                StorageError::StorageInconsistentState(format!(
                    "Delayed receipt {:?} in the state is invalid: {}",
                    receipt, e
                ))
            })?;

            // Earlier ECCs and local receipts can starve the delayed receipt queue.
            // Reserve one over-budget hash for the head to guarantee progress
            // as long as compute limits allow it.
            processing_state.state_update.set_contract_compilation_overrun_allowed(is_backlog_head);
            let result = self.process_receipt_and_instant_receipts(
                &receipt,
                &mut processing_state,
                receipt_sink,
                validator_proposals,
            )?;
            processing_state.state_update.set_contract_compilation_overrun_allowed(false);
            if matches!(result, ProcessingResult::Deferred) {
                processing_state
                    .delayed_receipts
                    .restore_front(&mut processing_state.state_update, &stored_receipt)?;
                break;
            }
            processing_state.processed_receipts.push(ProcessedReceipt {
                receipt: stored_receipt.into_receipt(),
                source: ReceiptSource::Delayed,
            });
        }
        let span = tracing::Span::current();
        span.record("gas_burnt", processing_state.total.gas);
        span.record("compute_usage", processing_state.total.compute);
        processing_state.metrics.delayed_receipts_done(
            delayed_receipt_count,
            delayed_processing_start.elapsed(),
            processing_state.total.gas,
            processing_state.total.compute,
        );

        Ok(())
    }

    #[instrument(target = "runtime", level = "trace", "process_incoming_receipts", skip_all, fields(
        num_receipts = processing_state.incoming_receipts.len(),
        gas_burnt = tracing::field::Empty,
        compute_usage = tracing::field::Empty,
    ))]
    fn process_incoming_receipts(
        &self,
        mut processing_state: &mut ApplyProcessingReceiptState,
        receipt_sink: &mut ReceiptSink,
        compute_limit: u64,
        validator_proposals: &mut Vec<ValidatorStake>,
    ) -> Result<(), RuntimeError> {
        let incoming_processing_start = std::time::Instant::now();
        let protocol_version = processing_state.protocol_version;
        if let Some(prefetcher) = &mut processing_state.prefetcher {
            // Prefetcher is allowed to fail
            _ = prefetcher.prefetch_receipts_data(&processing_state.incoming_receipts);
        }

        let mut prep_lookahead_iter =
            processing_state.incoming_receipts.iter().map(IteratedReceipt::ForThisShard);
        // Advance the preparation by one step (stagger it) so that we're preparing one interesting
        // receipt in advance.
        let mut next_schedule_after = schedule_contract_preparation(
            &mut processing_state.pipeline_manager,
            &processing_state.state_update,
            &mut prep_lookahead_iter,
        );

        processing_state.outcomes.reserve(processing_state.incoming_receipts.len());
        for receipt in processing_state.incoming_receipts {
            // Validating new incoming no matter whether we have available gas or not. We don't
            // want to store invalid receipts in state as delayed.
            validate_receipt(
                &processing_state.apply_state.config.wasm_config.limit_config,
                receipt,
                protocol_version,
                ValidateReceiptMode::ExistingReceipt,
            )
            .map_err(RuntimeError::ReceiptValidationError)?;
            if processing_state.total.compute >= compute_limit
                || processing_state.state_update.trie.check_proof_size_limit_exceed()
                || processing_state.state_update.contract_compilation_limit_reached()
            {
                processing_state.delayed_receipts.push(
                    &mut processing_state.state_update,
                    receipt,
                    &processing_state.apply_state,
                )?;
            } else {
                if let Some(nsi) = &mut next_schedule_after {
                    *nsi = nsi.saturating_sub(1);
                    if *nsi == 0 {
                        // We're about to process a receipt that has been submitted for
                        // preparation, so lets submit the next one in anticipation that it might
                        // be processed too (it might also be not if we run out of gas/compute.)
                        next_schedule_after = schedule_contract_preparation(
                            &mut processing_state.pipeline_manager,
                            &processing_state.state_update,
                            &mut prep_lookahead_iter,
                        );
                    }
                }

                match self.process_receipt_and_instant_receipts(
                    receipt,
                    &mut processing_state,
                    receipt_sink,
                    validator_proposals,
                )? {
                    ProcessingResult::Processed(()) => {
                        processing_state.processed_incoming_receipts.push(receipt.clone());
                    }
                    ProcessingResult::Deferred => {
                        processing_state.delayed_receipts.push(
                            &mut processing_state.state_update,
                            receipt,
                            &processing_state.apply_state,
                        )?;
                    }
                }
            }
        }
        let span = tracing::Span::current();
        span.record("gas_burnt", processing_state.total.gas);
        span.record("compute_usage", processing_state.total.compute);
        processing_state.metrics.incoming_receipts_done(
            processing_state.incoming_receipts.len() as u64,
            incoming_processing_start.elapsed(),
            processing_state.total.gas,
            processing_state.total.compute,
        );
        Ok(())
    }

    /// Process a receipt and then immediately process all newly generated instant receipts.
    fn process_receipt_and_instant_receipts(
        &self,
        receipt: &Receipt,
        processing_state: &mut ApplyProcessingReceiptState,
        receipt_sink: &mut ReceiptSink,
        validator_proposals: &mut Vec<ValidatorStake>,
    ) -> Result<ProcessingResult<()>, RuntimeError> {
        let result = self.process_receipt_with_metrics(
            receipt,
            processing_state,
            receipt_sink,
            validator_proposals,
        )?;

        if let ProcessingResult::Deferred = result {
            return Ok(ProcessingResult::Deferred);
        }

        // Instant receipts only store yields or delete accounts.
        // They cannot require compilation and therefore cannot be deferred.
        while let Some(instant_receipt) = processing_state.instant_receipts.pop_front() {
            let processing_result = self.process_receipt_with_metrics(
                &instant_receipt,
                processing_state,
                receipt_sink,
                validator_proposals,
            )?;
            assert!(
                matches!(processing_result, ProcessingResult::Processed(_)),
                "instant receipts must not require compilation and thus should never be deferred"
            );
            processing_state.processed_receipts.push(ProcessedReceipt {
                receipt: instant_receipt,
                source: ReceiptSource::Instant,
            });
        }

        Ok(ProcessingResult::Processed(()))
    }

    /// Processes all receipts (local, delayed and incoming).
    /// Returns a structure containing the result of the processing.
    #[instrument(
        target = "runtime",
        level = "trace",
        "process_receipts",
        skip_all,
        fields(tag_block_production = true)
    )]
    fn process_receipts(
        &self,
        processing_state: &mut ApplyProcessingReceiptState,
        receipt_sink: &mut ReceiptSink,
    ) -> Result<ProcessReceiptsResult, RuntimeError> {
        let mut validator_proposals = vec![];
        let apply_state = &processing_state.apply_state;

        // TODO(#8859): Introduce a dedicated `compute_limit` for the chunk.
        // For now compute limit always matches the gas limit.
        let compute_limit = apply_state.gas_limit.map(|g| g.as_gas()).unwrap_or(u64::MAX);

        let had_backlog = processing_state.delayed_receipts.upper_bound_len() != 0;
        // We first process local receipts. They contain staking, local contract calls, etc.
        self.process_local_receipts(
            processing_state,
            receipt_sink,
            compute_limit,
            &mut validator_proposals,
        )?;

        // Then we process the delayed receipts. It's a backlog of receipts from the past blocks.
        self.process_delayed_receipts(
            processing_state,
            receipt_sink,
            compute_limit,
            had_backlog,
            &mut validator_proposals,
        )?;

        // And then we process the new incoming receipts. These are receipts from other shards.
        self.process_incoming_receipts(
            processing_state,
            receipt_sink,
            compute_limit,
            &mut validator_proposals,
        )?;

        // Resolve timed-out PromiseYield receipts
        let promise_yield_result =
            resolve_promise_yield_timeouts(processing_state, receipt_sink, compute_limit)?;

        let shard_id_str = processing_state.apply_state.shard_id.to_string();
        if processing_state.total.compute >= compute_limit {
            metrics::CHUNK_RECEIPTS_LIMITED_BY
                .with_label_values(&[shard_id_str.as_str(), "compute_limit"])
                .inc();
        } else if processing_state.state_update.contract_compilation_limit_reached() {
            metrics::CHUNK_RECEIPTS_LIMITED_BY
                .with_label_values(&[shard_id_str.as_str(), "contract_compilation_limit"])
                .inc();
        } else if processing_state.state_update.trie.check_proof_size_limit_exceed() {
            metrics::CHUNK_RECEIPTS_LIMITED_BY
                .with_label_values(&[shard_id_str.as_str(), "storage_proof_size_limit"])
                .inc();
        } else {
            metrics::CHUNK_RECEIPTS_LIMITED_BY
                .with_label_values(&[shard_id_str.as_str(), "unlimited"])
                .inc();
        }

        Ok(ProcessReceiptsResult { promise_yield_result, validator_proposals })
    }

    #[instrument(
        target = "runtime",
        level = "trace",
        "validate_apply_state_update",
        skip_all,
        fields(tag_block_production = true)
    )]
    fn validate_apply_state_update(
        &self,
        processing_state: ApplyProcessingReceiptState,
        process_receipts_result: ProcessReceiptsResult,
        receipt_sink: ReceiptSink,
        state_patch: SandboxStatePatch,
    ) -> Result<ApplyResult, RuntimeError> {
        let ApplyProcessingReceiptState {
            apply_state,
            epoch_info_provider,
            mut stats,
            mut state_update,
            delayed_receipts: pending_delayed_receipts,
            prefetcher,
            processed_receipts,
            processed_incoming_receipts,
            receipt_to_tx,
            external_calls,
            ..
        } = processing_state;
        let ProcessReceiptsResult { promise_yield_result, .. } = process_receipts_result;
        let shard_layout = epoch_info_provider.shard_layout(&apply_state.epoch_id)?;

        if promise_yield_result.promise_yield_indices
            != promise_yield_result.initial_promise_yield_indices
        {
            set(
                &mut state_update,
                TrieKey::PromiseYieldIndices,
                &promise_yield_result.promise_yield_indices,
            );
        }

        // Congestion info needs a final touch to select an allowed shard if
        // this shard is fully congested.
        let delayed_receipts_count = pending_delayed_receipts.upper_bound_len();
        let mut own_congestion_info = receipt_sink.own_congestion_info();
        pending_delayed_receipts.apply_congestion_changes(&mut own_congestion_info)?;

        let all_shards = shard_layout.shard_ids().collect_vec();
        let shard_seed = shard_layout
            .get_shard_index(apply_state.shard_id)
            .map_err(Into::<EpochError>::into)?
            .try_into()
            .expect("Shard Index must fit within u64");

        let congestion_seed = apply_state.block_height.wrapping_add(shard_seed);
        own_congestion_info.finalize_allowed_shard(
            apply_state.shard_id,
            &all_shards,
            congestion_seed,
        );

        let bandwidth_requests = receipt_sink.generate_bandwidth_requests(
            &state_update,
            &shard_layout,
            true,
            apply_state.current_protocol_version,
            &mut stats,
        )?;

        state_update.commit(StateChangeCause::UpdatedDelayedReceipts);
        self.apply_state_patch(&mut state_update, state_patch);

        let shard_id_str = apply_state.shard_id.to_string();
        let cold_contract_bytes = if ProtocolFeature::ContractCompilationStatus
            .enabled(apply_state.current_protocol_version)
        {
            let cold_contract_bytes =
                contract_compilation_status::update_contract_compilation_status(
                    &mut state_update,
                    &apply_state,
                )?;
            metrics::CHUNK_COLD_CONTRACT_BYTES
                .with_label_values(&[shard_id_str.as_str()])
                .observe(cold_contract_bytes as f64);
            cold_contract_bytes
        } else {
            0
        };

        let chunk_recorded_size_upper_bound =
            state_update.trie.recorded_storage_size_upper_bound() as f64;
        metrics::CHUNK_RECORDED_SIZE_UPPER_BOUND
            .with_label_values(&[shard_id_str.as_str()])
            .observe(chunk_recorded_size_upper_bound);

        // Call `on_post_state_ready` with a clone of the `state_update` if requested.
        let new_nodes_sender =
            apply_state.on_post_state_ready.as_ref().map(|on_post_state_ready| {
                let (sender, new_nodes) = mpsc::channel();
                let trie_update = state_update.clone_for_tx_preparation();
                let callback = &on_post_state_ready.callback;
                callback(PostState { trie_update, new_nodes });
                sender
            });
        let TrieUpdateResult { trie, trie_changes, state_changes, contract_updates } =
            state_update.finalize()?;
        // Only ECCs read the nodes, so there is no copy of them before there are ECCs. Without it
        // the sender is dropped, as if apply failed, and nobody waits for them.
        let ecc_enabled =
            ProtocolFeature::ExternalContractCalls.enabled(apply_state.current_protocol_version);
        if let Some(sender) = new_nodes_sender.filter(|_| ecc_enabled) {
            let nodes = NewTrieNodes::from_changes(&trie_changes);
            // Nobody receives them if the job that wanted them is gone.
            let _ = sender.send(PostStateNodes { state_root: trie_changes.new_root, nodes });
        }

        if let Some(prefetcher) = &prefetcher {
            // Only clear the prefetcher queue after finalize is done because as part of receipt
            // processing we also prefetch account data and access keys that are accessed in
            // finalize. This data can take a very long time otherwise if not prefetched.
            //
            // (This probably results in more data being accessed than strictly necessary and
            // prefetcher may touch data that is no longer relevant as a result but...)
            //
            // In the future it may make sense to have prefetcher have a mode where it has two
            // queues: one for data that is going to be required soon, and the other that it would
            // only work when otherwise idle.
            let discarded_prefetch_requests = prefetcher.clear();
            tracing::trace!(target: "runtime", discarded_prefetch_requests);
        }

        // Dedup proposals from the same account.
        // The order is deterministically changed.
        let mut unique_proposals = vec![];
        let mut account_ids = HashSet::new();
        for proposal in process_receipts_result.validator_proposals.into_iter().rev() {
            let account_id = proposal.account_id();
            if !account_ids.contains(account_id) {
                account_ids.insert(account_id.clone());
                unique_proposals.push(proposal);
            }
        }

        let state_root = trie_changes.new_root;
        let chunk_recorded_size = trie.recorded_storage_size() as f64;
        metrics::CHUNK_RECORDED_SIZE
            .with_label_values(&[shard_id_str.as_str()])
            .observe(chunk_recorded_size);
        metrics::CHUNK_RECORDED_SIZE_UPPER_BOUND_RATIO
            .with_label_values(&[shard_id_str.as_str()])
            .observe(chunk_recorded_size_upper_bound / f64::max(1.0, chunk_recorded_size));
        metrics::report_recorded_column_sizes(&trie, &apply_state);
        let proof = trie.recorded_storage();
        let processed_yield_timeouts = promise_yield_result.processed_yield_timeouts;
        let bandwidth_scheduler_state_hash =
            receipt_sink.bandwidth_scheduler_output().scheduler_state_hash;

        let outgoing_receipts =
            receipt_sink.finalize_stats_get_outgoing_receipts(&mut stats.receipt_sink);

        for (receiver_shard_id, receipt_stats) in &stats.receipt_sink.forwarded_receipts {
            metrics::OUTGOING_RECEIPT_GENERATED_TOTAL
                .with_label_values(&[shard_id_str.as_str(), &receiver_shard_id.to_string()])
                .inc_by(receipt_stats.num);
        }

        Ok(ApplyResult {
            state_root,
            trie_changes,
            validator_proposals: unique_proposals,
            outgoing_receipts,
            outcomes: processing_state.outcomes,
            state_changes,
            stats,
            processed_receipts,
            processed_incoming_receipts,
            processed_yield_timeouts,
            proof,
            delayed_receipts_count,
            cold_contract_bytes,
            metrics: Some(processing_state.metrics),
            congestion_info: Some(own_congestion_info),
            bandwidth_requests,
            bandwidth_scheduler_state_hash,
            contract_updates,
            receipt_to_tx,
            external_calls,
        })
    }
}

impl ApplyState {
    fn own_congestion_info(&self, trie: &dyn TrieAccess) -> Result<CongestionInfo, RuntimeError> {
        if let Some(congestion_info) = self.congestion_info.get(&self.shard_id) {
            return Ok(congestion_info.congestion_info);
        }

        tracing::info!(target: "runtime", "starting to bootstrap congestion info, this might take a while");
        let start = std::time::Instant::now();
        let result = bootstrap_congestion_info(trie, self.shard_id);
        let time = start.elapsed();
        tracing::info!(target: "runtime", ?time, "bootstrapping congestion info done");
        let computed = result?;
        Ok(computed)
    }
}

/// Reads `key` before a write of it. A write records no trie nodes until the state update
/// is finalized, after the storage proof limits are checked. The read records the nodes
/// that the write needs now, so the limits count them.
pub(crate) fn read_key_before_write(
    state_update: &TrieUpdate,
    key: &TrieKey,
) -> Result<(), StorageError> {
    state_update.contains_key(key, AccessOptions::DEFAULT)?;
    Ok(())
}

/// Finds the transactions that apply skips with no outcome. A repeat of an earlier transaction in
/// the chunk would commit a second outcome under the same id. An ECC's id leaves out its state
/// init. A transaction whose routing account is not in `shard_layout_and_id`, the chunk's shard
/// under the block's layout, may be included by its own shard in the same block. With `None`, no
/// transaction is skipped for its shard.
fn find_skipped_transactions(
    txs: &[TransactionEnvelope],
    shard_layout_and_id: Option<(&ShardLayout, ShardId)>,
) -> Vec<bool> {
    let mut seen_tx_hashes = HashSet::with_capacity(txs.len());
    txs.iter()
        .map(|tx| {
            let repeated = !seen_tx_hashes.insert(*tx.id_hash());
            if repeated {
                tracing::debug!(tx_hash = ?tx.hash(), "skipping duplicate transaction in chunk");
                return true;
            }
            let foreign = shard_layout_and_id.is_some_and(|(shard_layout, shard_id)| {
                shard_layout.account_id_to_shard_id(tx.routing_account_id()) != shard_id
            });
            if foreign {
                tracing::debug!(tx_hash = ?tx.hash(), "skipping transaction of another shard");
            }
            foreign
        })
        .collect()
}

/// The verdict on an applied external call, for metrics: `accepted`, or why it was refused, with a
/// failed run named by its VM error.
fn external_call_verdict(
    status: &ExecutionStatus,
    run_error: Option<&'static str>,
) -> &'static str {
    if let Some(run_error) = run_error {
        return run_error;
    }
    match status {
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(error)) => error.into(),
        ExecutionStatus::Failure(TxExecutionError::ActionError(error)) => (&error.kind).into(),
        ExecutionStatus::SuccessValue(_) | ExecutionStatus::SuccessReceiptId(_) => "accepted",
        // Apply gives every external call a final status, so this is never counted.
        ExecutionStatus::Unknown => "unknown",
    }
}

/// Records the outcome of an external contract call that `process_external_call` processed, counts
/// what it reports toward the chunk's gas, compute and burnt tokens, and sends out its receipts.
fn record_external_call(
    processing_state: &mut ApplyProcessingReceiptState,
    receipt_sink: &mut ReceiptSink,
    ecc: &EccTransaction,
    processed: ProcessedExternalCall,
) -> Result<(), RuntimeError> {
    let ProcessedExternalCall { outcome, accepted, receipts, installed_state_init: _, run_error } =
        processed;
    // Every call that gets here gets an outcome.
    processing_state.external_calls.push(ExternalCallInclusion {
        unique_id: outcome.id,
        hash: *ecc.hash(),
        hash_without_state_init: *ecc.hash_without_state_init(),
        accepted,
    });
    let compute = outcome.outcome.compute_usage.expect("an ECC outcome reports its compute");
    processing_state.total.add(outcome.outcome.gas_burnt.as_gas(), compute)?;
    let stats = &mut processing_state.stats.balance;
    stats.tx_burnt_amount = safe_add_balance(stats.tx_burnt_amount, outcome.outcome.tokens_burnt)?;
    if accepted {
        metrics::TRANSACTION_PROCESSED_SUCCESSFULLY_TOTAL.inc();
    } else {
        metrics::TRANSACTION_PROCESSED_FAILED_TOTAL.inc();
    }
    let verdict = external_call_verdict(&outcome.outcome.status, run_error);
    metrics::EXTERNAL_CALL_PROCESSED.with_label_values(&[verdict]).inc();
    send_ecc_receipts(processing_state, receipt_sink, &outcome.id, ecc.contract_id(), receipts)?;
    processing_state.outcomes.push(outcome);
    Ok(())
}

/// Records that `receipt` comes from the transaction `tx_hash` of `sender_id`, and sends it: to the
/// chunk's local receipts if the sender receives it, otherwise out through `receipt_sink`.
fn send_transaction_receipt(
    processing_state: &mut ApplyProcessingReceiptState,
    receipt_sink: &mut ReceiptSink,
    receipt: Receipt,
    tx_hash: CryptoHash,
    sender_id: &AccountId,
) -> Result<(), RuntimeError> {
    record_transaction_receipt(processing_state, &receipt, tx_hash, sender_id);
    if receipt.receiver_id() == sender_id {
        processing_state.local_receipts.push_back(receipt);
    } else {
        receipt_sink.forward_or_buffer_receipt(
            receipt,
            &processing_state.apply_state,
            &mut processing_state.state_update,
        )?;
    }
    Ok(())
}

/// Records that `receipt` comes from the transaction or external call whose outcome id is
/// `tx_hash`, sent by `sender_id`.
fn record_transaction_receipt(
    processing_state: &mut ApplyProcessingReceiptState,
    receipt: &Receipt,
    tx_hash: CryptoHash,
    sender_id: &AccountId,
) {
    if processing_state.apply_state.save_receipt_to_tx {
        processing_state.receipt_to_tx.push((
            *receipt.receipt_id(),
            ReceiptToTxInfo::V1(ReceiptToTxInfoV1 {
                origin: ReceiptOrigin::FromTransaction(ReceiptOriginTransaction {
                    tx_hash,
                    sender_account_id: sender_id.clone(),
                }),
                receiver_account_id: receipt.receiver_id().clone(),
                shard_id: processing_state.apply_state.shard_id,
            }),
        ));
    }
}

/// Sends out the receipts of an accepted external call, which carry their ids already, through
/// `receipt_sink`, as a receipt's run does, none local, and commits what sending them wrote.
///
/// None of them runs while the chunk's external calls run, so none admits code to the chunk's
/// compilation budget before a later call. The chunk producer's dry runs rely on this: they run
/// no receipts, and must leave the calls after them the same budget as apply does. Running these
/// receipts in this chunk, for example as local receipts, would break that.
fn send_ecc_receipts(
    processing_state: &mut ApplyProcessingReceiptState,
    receipt_sink: &mut ReceiptSink,
    outcome_id: &CryptoHash,
    contract_id: &AccountId,
    receipts: Vec<Receipt>,
) -> Result<(), RuntimeError> {
    if receipts.is_empty() {
        return Ok(());
    }
    for receipt in receipts {
        record_transaction_receipt(processing_state, &receipt, *outcome_id, contract_id);
        receipt_sink.forward_or_buffer_receipt(
            receipt,
            &processing_state.apply_state,
            &mut processing_state.state_update,
        )?;
    }
    let cause = StateChangeCause::ExternalCallProcessing { transaction_id: *outcome_id };
    processing_state.state_update.commit(cause);
    Ok(())
}

fn action_transfer_or_implicit_account_creation(
    account: &mut Option<Account>,
    deposit: Balance,
    is_refund: bool,
    action_receipt: &VersionedActionReceipt,
    receipt: &Receipt,
    state_update: &mut TrieUpdate,
    apply_state: &ApplyState,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> Result<(), RuntimeError> {
    Ok(if let Some(account) = account.as_mut() {
        let is_gas_refund = is_refund && action_receipt.signer_id() == receipt.receiver_id();
        let gas_refund_key = action_receipt.signer_public_key().filter(|_| is_gas_refund);
        // For gas refunds, try to refund to the gas key first. If the signer key is a gas key,
        // the refund goes to the gas key balance and we skip crediting the account balance.
        if let Some(signer_public_key) = gas_refund_key
            && try_refund_gas_key_balance(
                state_update,
                receipt.receiver_id(),
                signer_public_key,
                deposit,
            )?
        {
            return Ok(());
        }
        action_transfer(account, deposit)?;
        if let Some(signer_public_key) = gas_refund_key {
            try_refund_allowance(state_update, receipt.receiver_id(), signer_public_key, deposit)?;
        }
    } else {
        debug_assert!(!is_refund);
        action_implicit_account_creation_transfer(
            state_update,
            &apply_state,
            &apply_state.config.fees,
            account,
            receipt.receiver_id(),
            deposit,
            apply_state.block_height,
            epoch_info_provider,
            apply_state.current_protocol_version,
        );
    })
}

fn missing_chunk_apply_result(
    delayed_receipts: &DelayedReceiptQueueWrapper,
    processing_state: ApplyProcessingState,
    bandwidth_scheduler_output: &BandwidthSchedulerOutput,
) -> Result<ApplyResult, RuntimeError> {
    let TrieUpdateResult { trie, trie_changes, state_changes, contract_updates } =
        processing_state.state_update.finalize()?;
    let proof = trie.recorded_storage();

    // For old chunks, copy the congestion info exactly as it came in,
    // potentially returning `None` even if the congestion control
    // feature is enabled for the protocol version.
    let congestion_info = processing_state
        .apply_state
        .congestion_info
        .get(&processing_state.apply_state.shard_id)
        .map(|extended_info| extended_info.congestion_info);

    // The chunk is missing and doesn't send out any receipts.
    // It still wants to send the same receipts to the same shards, the bandwidth requests are the same.
    let previous_bandwidth_requests = processing_state
        .apply_state
        .bandwidth_requests
        .shards_bandwidth_requests
        .get(&processing_state.apply_state.shard_id)
        .cloned()
        .unwrap_or_else(BandwidthRequests::empty);

    return Ok(ApplyResult {
        state_root: trie_changes.new_root,
        trie_changes,
        validator_proposals: vec![],
        outgoing_receipts: vec![],
        outcomes: vec![],
        state_changes,
        stats: processing_state.stats,
        cold_contract_bytes: 0,
        processed_receipts: vec![],
        processed_incoming_receipts: vec![],
        processed_yield_timeouts: vec![],
        proof,
        delayed_receipts_count: delayed_receipts.upper_bound_len(),
        metrics: None,
        congestion_info,
        bandwidth_requests: previous_bandwidth_requests,
        bandwidth_scheduler_state_hash: bandwidth_scheduler_output.scheduler_state_hash,
        contract_updates,
        receipt_to_tx: vec![],
        external_calls: vec![],
    });
}

fn resolve_promise_yield_timeouts(
    processing_state: &mut ApplyProcessingReceiptState,
    receipt_sink: &mut ReceiptSink,
    compute_limit: u64,
) -> Result<ResolvePromiseYieldTimeoutsResult, RuntimeError> {
    let mut state_update = &mut processing_state.state_update;
    let total = &mut processing_state.total;
    let apply_state = &processing_state.apply_state;

    let mut promise_yield_indices: PromiseYieldIndices =
        get(state_update, &TrieKey::PromiseYieldIndices)?.unwrap_or_default();
    let initial_promise_yield_indices = promise_yield_indices.clone();
    let mut new_receipt_index: usize = 0;

    let mut processed_yield_timeouts = vec![];
    let yield_processing_start = std::time::Instant::now();
    while promise_yield_indices.first_index < promise_yield_indices.next_available_index {
        if total.compute >= compute_limit
            || state_update.trie.check_proof_size_limit_exceed()
            || state_update.contract_compilation_limit_reached()
        {
            break;
        }

        let queue_entry_key =
            TrieKey::PromiseYieldTimeout { index: promise_yield_indices.first_index };

        let queue_entry =
            get::<PromiseYieldTimeout>(state_update, &queue_entry_key)?.ok_or_else(|| {
                StorageError::StorageInconsistentState(format!(
                    "PromiseYield timeout queue entry #{} should be in the state",
                    promise_yield_indices.first_index
                ))
            })?;

        // Queue entries are ordered by expires_at
        if queue_entry.expires_at > apply_state.block_height {
            break;
        }

        // Check if the yielded promise still needs to be resolved
        let promise_yield_key = TrieKey::PromiseYieldReceipt {
            receiver_id: queue_entry.account_id.clone(),
            data_id: queue_entry.data_id,
        };
        if state_update.contains_key(&promise_yield_key, AccessOptions::DEFAULT)? {
            let new_receipt_id = create_receipt_id_from_receipt_id(
                &queue_entry.data_id,
                apply_state.block_height,
                new_receipt_index,
            );
            new_receipt_index += 1;

            // Create a PromiseResume receipt to resolve the timed-out yield.
            let resume_receipt = Receipt::V0(ReceiptV0 {
                predecessor_id: queue_entry.account_id.clone(),
                receiver_id: queue_entry.account_id.clone(),
                receipt_id: new_receipt_id,
                receipt: ReceiptEnum::PromiseResume(DataReceipt {
                    data_id: queue_entry.data_id,
                    data: None,
                }),
            });

            // Record a ReceiptToTx entry for the new resume receipt. The parent is the
            // yield receipt that is being timed out.
            if processing_state.apply_state.save_receipt_to_tx {
                let yield_receipt: Receipt = get_pure(state_update, &promise_yield_key)?
                    .expect("promise yield receipt should exist since contains_key was true");
                processing_state.receipt_to_tx.push((
                    new_receipt_id,
                    ReceiptToTxInfo::V1(ReceiptToTxInfoV1 {
                        origin: ReceiptOrigin::FromReceipt(ReceiptOriginReceipt {
                            parent_receipt_id: *yield_receipt.receipt_id(),
                            parent_predecessor_id: yield_receipt.predecessor_id().clone(),
                        }),
                        receiver_account_id: queue_entry.account_id.clone(),
                        shard_id: processing_state.apply_state.shard_id,
                    }),
                ));
            }

            // The receipt is destined for the local shard and will be placed in the outgoing
            // receipts buffer. It is possible that there is already an outgoing receipt resolving
            // this yield if `yield_resume` was invoked by some receipt which was processed in
            // the current chunk. Their relative order doesn't matter: a timeout resume is
            // discarded when the yield's status is `PromiseYieldStatus::ResumeInitiated`.
            receipt_sink.forward_or_buffer_receipt(
                resume_receipt,
                apply_state,
                &mut state_update,
            )?;
        }

        processed_yield_timeouts.push(queue_entry);
        state_update.remove(queue_entry_key);
        // Math checked above: first_index is less than next_available_index
        promise_yield_indices.first_index += 1;
    }
    processing_state.metrics.yield_timeouts_done(
        processed_yield_timeouts.len() as u64,
        yield_processing_start.elapsed(),
        total.gas,
        total.compute,
    );
    Ok(ResolvePromiseYieldTimeoutsResult {
        initial_promise_yield_indices,
        promise_yield_indices,
        processed_yield_timeouts,
    })
}

struct TotalResourceGuard {
    gas: u64,
    compute: u64,
    span: tracing::Span,
}

impl Drop for TotalResourceGuard {
    fn drop(&mut self) {
        self.span.record("gas_burnt", self.gas);
        self.span.record("compute_usage", self.compute);
    }
}

impl TotalResourceGuard {
    fn add(&mut self, gas: u64, compute: u64) -> Result<(), IntegerOverflowError> {
        self.gas = self.gas.checked_add(gas).ok_or(IntegerOverflowError)?;
        self.compute = safe_add_compute(self.compute, compute)?;
        Ok(())
    }
}

struct ProcessReceiptsResult {
    promise_yield_result: ResolvePromiseYieldTimeoutsResult,
    validator_proposals: Vec<ValidatorStake>,
}

struct ResolvePromiseYieldTimeoutsResult {
    initial_promise_yield_indices: PromiseYieldIndices,
    promise_yield_indices: PromiseYieldIndices,
    processed_yield_timeouts: Vec<PromiseYieldTimeout>,
}

/// This struct is a convenient way to hold the processing state during [Runtime::apply].
struct ApplyProcessingState<'a> {
    protocol_version: ProtocolVersion,
    apply_state: &'a ApplyState,
    prefetcher: Option<TriePrefetcher>,
    state_update: TrieUpdate,
    epoch_info_provider: &'a dyn EpochInfoProvider,
    total: TotalResourceGuard,
    stats: ChunkApplyStatsV1,
}

impl<'a> ApplyProcessingState<'a> {
    fn new(
        apply_state: &'a ApplyState,
        trie: Trie,
        epoch_info_provider: &'a dyn EpochInfoProvider,
    ) -> Self {
        let protocol_version = apply_state.current_protocol_version;
        let prefetcher = TriePrefetcher::new_if_enabled(&trie, &apply_state.config.wasm_config);
        let state_update = TrieUpdate::new(trie);
        let total = TotalResourceGuard {
            span: tracing::Span::current(),
            // This contains the gas "burnt" for refund receipts. Even though we don't actually
            // charge any gas for refund receipts, we still count the gas use towards the block gas
            // limit
            gas: 0,
            compute: 0,
        };
        let stats = ChunkApplyStatsV1::new(apply_state.block_height, apply_state.shard_id);
        Self {
            protocol_version,
            apply_state,
            prefetcher,
            state_update,
            epoch_info_provider,
            total,
            stats,
        }
    }

    fn into_processing_receipt_state(
        self,
        incoming_receipts: &'a [Receipt],
        delayed_receipts: DelayedReceiptQueueWrapper<'a>,
    ) -> ApplyProcessingReceiptState<'a> {
        let pipeline_manager = pipelining::ReceiptPreparationPipeline::new(
            Arc::clone(&self.apply_state.config),
            self.apply_state.next_wasm_config.clone(),
            self.apply_state.cache.as_ref().map(|v| v.handle()),
            self.state_update.contract_storage().clone(),
            self.epoch_info_provider.chain_id(),
            self.apply_state.shard_id,
            CompilePriority::Critical,
            self.apply_state.current_protocol_version,
        );
        ApplyProcessingReceiptState {
            pipeline_manager,
            protocol_version: self.protocol_version,
            apply_state: self.apply_state,
            prefetcher: self.prefetcher,
            state_update: self.state_update,
            epoch_info_provider: self.epoch_info_provider,
            total: self.total,
            stats: self.stats,
            outcomes: Vec::new(),
            metrics: metrics::ApplyMetrics::default(),
            local_receipts: VecDeque::new(),
            instant_receipts: VecDeque::new(),
            incoming_receipts,
            delayed_receipts,
            processed_receipts: Vec::new(),
            processed_incoming_receipts: Vec::new(),
            receipt_to_tx: Vec::new(),
            external_calls: Vec::new(),
            executed_receipt_ids: HashSet::new(),
        }
    }
}

/// Similar to [ApplyProcessingState], with the difference that this contains extra state used
/// by receipt processing.
struct ApplyProcessingReceiptState<'a> {
    protocol_version: ProtocolVersion,
    apply_state: &'a ApplyState,
    prefetcher: Option<TriePrefetcher>,
    state_update: TrieUpdate,
    epoch_info_provider: &'a dyn EpochInfoProvider,
    total: TotalResourceGuard,
    stats: ChunkApplyStatsV1,
    outcomes: Vec<ExecutionOutcomeWithId>,
    metrics: ApplyMetrics,
    local_receipts: VecDeque<Receipt>,
    /// Stores instant receipts generated while applying the current receipt. An instant receipt is
    /// a receipt which should be processed immediately after the receipt that produced it.
    instant_receipts: VecDeque<Receipt>,
    incoming_receipts: &'a [Receipt],
    delayed_receipts: DelayedReceiptQueueWrapper<'a>,
    pipeline_manager: pipelining::ReceiptPreparationPipeline,
    processed_receipts: Vec<ProcessedReceipt>,
    /// The incoming receipts processed so far, see `ApplyResult::processed_incoming_receipts`.
    processed_incoming_receipts: Vec<Receipt>,
    receipt_to_tx: Vec<(CryptoHash, ReceiptToTxInfo)>,
    /// Each external call that the chunk included.
    external_calls: Vec<ExternalCallInclusion>,
    /// Ids of the receipts executed in this apply, see `Runtime::apply_action_receipt`.
    executed_receipt_ids: HashSet<CryptoHash>,
}

trait MaybeRefReceipt {
    fn as_ref(&self) -> &Receipt;
}

impl MaybeRefReceipt for Receipt {
    fn as_ref(&self) -> &Receipt {
        self
    }
}

impl<'a> MaybeRefReceipt for &'a Receipt {
    fn as_ref(&self) -> &Receipt {
        *self
    }
}

impl MaybeRefReceipt for StateStoredReceipt<'_> {
    fn as_ref(&self) -> &Receipt {
        self.get_receipt()
    }
}

impl<'a> MaybeRefReceipt for &'a StateStoredReceipt<'a> {
    fn as_ref(&self) -> &Receipt {
        self.get_receipt()
    }
}

/// Receipts one call to `schedule_contract_preparation` inspects before it stops.
///
/// The reads are invisible to gas, to compute and to the proof size counter, so one
/// call must not cost more as the delayed receipt queue grows. A chunk makes many
/// calls, and on the delayed path each one starts at the queue front.
const MAX_RECEIPTS_SCANNED_FOR_PREPARATION: usize = 1024;

/// Schedule a one receipt for contract preparation.
///
/// The caller should call this method again after the returned number of receipts from `iterator`
/// are processed. Budget rejection disables lookahead for the rest of this apply.
fn schedule_contract_preparation<R: MaybeRefReceipt>(
    pipeline_manager: &mut pipelining::ReceiptPreparationPipeline,
    state_update: &TrieUpdate,
    iterator: &mut impl Iterator<Item = IteratedReceipt<R>>,
) -> Option<usize> {
    if pipeline_manager.lookahead_stopped() {
        return None;
    }
    // We need to inspect each receipt recursively in case these are data receipts, thus a
    // function.
    fn handle_receipt(
        mgr: &mut ReceiptPreparationPipeline,
        state_update: &TrieUpdate,
        account_id: &AccountId,
        receipt: &Receipt,
    ) -> bool {
        match receipt.receipt() {
            ReceiptEnum::Action(_)
            | ReceiptEnum::PromiseYield(_)
            | ReceiptEnum::ActionV2(_)
            | ReceiptEnum::PromiseYieldV2(_)
            | ReceiptEnum::ActionV3(_)
            | ReceiptEnum::PromiseYieldV3(_) => {
                // Stop at either scheduled work or budget rejection. The latter disables
                // further lookahead below, including when another receipt queue is scanned.
                mgr.submit(receipt, state_update) != PreparationSubmission::Skipped
            }
            ReceiptEnum::Data(dr) => {
                let key = TrieKey::PostponedReceiptId {
                    receiver_id: account_id.clone(),
                    data_id: dr.data_id,
                };
                let Ok(Some(rid)) = get_pure::<CryptoHash>(state_update, &key) else {
                    return false;
                };
                let key =
                    TrieKey::PendingDataCount { receiver_id: account_id.clone(), receipt_id: rid };
                let Ok(Some(data_count)) = get_pure::<u32>(state_update, &key) else {
                    return false;
                };
                if data_count > 1 {
                    return false;
                }
                let key =
                    TrieKey::PostponedReceipt { receiver_id: account_id.clone(), receipt_id: rid };
                let Ok(Some(pr)) = get_pure::<Receipt>(state_update, &key) else {
                    return false;
                };
                return handle_receipt(mgr, state_update, account_id, &pr);
            }
            ReceiptEnum::PromiseResume(dr) => {
                let key = TrieKey::PromiseYieldReceipt {
                    receiver_id: account_id.clone(),
                    data_id: dr.data_id,
                };
                let Ok(Some(yr)) = get_pure::<Receipt>(state_update, &key) else {
                    return false;
                };
                return handle_receipt(mgr, state_update, account_id, &yr);
            }
            ReceiptEnum::GlobalContractDistribution(_) => false,
        }
    }

    let mut receipts_iterated = 0usize;
    for _ in 0..MAX_RECEIPTS_SCANNED_FOR_PREPARATION {
        let Some(entry) = iterator.next() else { return None };
        let IteratedReceipt::ForThisShard(peek) = entry else { continue };
        receipts_iterated += 1;
        let peek = peek.as_ref();
        if handle_receipt(pipeline_manager, state_update, peek.receiver_id(), peek) {
            if pipeline_manager.lookahead_stopped() {
                return None;
            }
            return Some(receipts_iterated);
        }
    }
    // The bound stopped the loop, not the end of the receipts, so ask the caller to
    // come back. At least one, so that the caller keeps asking.
    Some(receipts_iterated.max(1))
}

#[cfg(feature = "estimator")]
/// Interface provided for gas cost estimations.
pub mod estimator {
    use super::{ReceiptSink, Runtime};
    use crate::congestion_control::ReceiptSinkV2;
    use crate::congestion_control::ReceiptSinkV2Info;
    use crate::congestion_control::ReceiptSinkV2WithInfo;
    use crate::pipelining::ReceiptPreparationPipeline;
    use crate::{ApplyState, BandwidthSchedulerOutput, ProcessingResult};
    use near_primitives::bandwidth_scheduler::BandwidthSchedulerParams;
    use near_primitives::chunk_apply_stats::{ChunkApplyStatsV1, ReceiptSinkStats};
    use near_primitives::congestion_info::CongestionInfo;
    use near_primitives::errors::RuntimeError;
    use near_primitives::receipt::Receipt;
    use near_primitives::transaction::ExecutionOutcomeWithId;
    use near_primitives::types::EpochInfoProvider;
    use near_primitives::types::validator_stake::ValidatorStake;
    use near_store::trie::outgoing_metadata::{OutgoingMetadatas, ReceiptGroupsConfig};
    use near_store::trie::receipts_column_helper::ShardsOutgoingReceiptBuffer;
    use near_store::{ShardUId, TrieUpdate};
    use near_vm_runner::CompilePriority;
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::collections::VecDeque;
    use std::num::NonZeroU64;
    use std::sync::Arc;

    pub fn apply_action_receipt(
        state_update: &mut TrieUpdate,
        apply_state: &ApplyState,
        receipt: &Receipt,
        outgoing_receipts: &mut Vec<Receipt>,
        instant_receipts: &mut VecDeque<Receipt>,
        validator_proposals: &mut Vec<ValidatorStake>,
        stats: &mut ChunkApplyStatsV1,
        epoch_info_provider: &dyn EpochInfoProvider,
    ) -> Result<ExecutionOutcomeWithId, RuntimeError> {
        // TODO(congestion_control - edit runtime config parameters for limitless estimator runs
        let congestion_info = CongestionInfo::default();
        // no limits set for any shards => limitless
        // TODO(bandwidth_scheduler) - now empty map means all limits are zero, fix.
        let outgoing_limit = HashMap::new();

        // ShardId used in EstimatorContext::testbed
        let shard_uid: ShardUId = ShardUId::single_shard();
        let outgoing_metadatas = OutgoingMetadatas::load(
            state_update,
            std::iter::once(shard_uid.shard_id()),
            ReceiptGroupsConfig::default_config(),
        )?;

        let shard_layout = epoch_info_provider.shard_layout(&apply_state.epoch_id)?;
        let params = BandwidthSchedulerParams::new(
            NonZeroU64::new(shard_layout.num_shards()).expect("ShardLayout has zero shards!"),
            &apply_state.config,
        );
        let sink = ReceiptSinkV2 {
            own_congestion_info: congestion_info,
            outgoing_limit,
            outgoing_buffers: ShardsOutgoingReceiptBuffer::load(&state_update.trie)?,
            outgoing_receipts: Vec::new(),
            outgoing_metadatas,
            bandwidth_scheduler_output: BandwidthSchedulerOutput::no_granted_bandwidth(params),
            stats: ReceiptSinkStats::default(),
        };
        let info = ReceiptSinkV2Info::new(apply_state.epoch_id, epoch_info_provider)?;
        let mut receipt_sink = ReceiptSink::V2(ReceiptSinkV2WithInfo { info, sink });
        let empty_pipeline = ReceiptPreparationPipeline::new(
            Arc::clone(&apply_state.config),
            apply_state.next_wasm_config.clone(),
            apply_state.cache.as_ref().map(|c| c.handle()),
            state_update.contract_storage().clone(),
            epoch_info_provider.chain_id(),
            apply_state.shard_id,
            CompilePriority::Critical,
            apply_state.current_protocol_version,
        );
        let mut receipt_to_tx = Vec::new();
        let apply_result = Runtime {}.apply_action_receipt(
            state_update,
            apply_state,
            &empty_pipeline,
            receipt,
            &mut receipt_sink,
            instant_receipts,
            validator_proposals,
            stats,
            epoch_info_provider,
            &mut receipt_to_tx,
            &mut HashSet::new(),
        );
        let new_outgoing_receipts =
            receipt_sink.finalize_stats_get_outgoing_receipts(&mut stats.receipt_sink);
        outgoing_receipts.extend(new_outgoing_receipts.into_iter());
        apply_result.map(|result| match result {
            ProcessingResult::Processed(outcome) => outcome,
            // The estimator doesn't need to handle deferred receipts for now.
            ProcessingResult::Deferred => panic!("receipt exceeded compilation budget"),
        })
    }
}
