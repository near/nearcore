use crate::access_keys::initial_nonce_value;
use crate::cache_warming::precompile_contract_with_warming;
use crate::config::{
    delegate_signature_verification_compute, safe_add_compute, storage_removes_compute,
    total_prepaid_exec_fees, total_prepaid_gas,
};
use crate::deterministic_account_id::create_deterministic_account;
use crate::receipt_runtime_configs::ReceiptRuntimeConfigs;
use crate::wallet_contract::eth_wallet_global_contract_hash;
use crate::{ActionResult, ApplyState};
use near_crypto::{PublicKey, StakingKey};
use near_parameters::vm::Config as VmConfig;
use near_parameters::{
    AccountCreationConfig, ActionCosts, ParameterCost, RuntimeConfig, RuntimeFeesConfig,
};
use near_primitives::account::{
    AccessKey, AccessKeyPermission, Account, AccountContract, GasKeyInfo, InvalidAccountState,
};
use near_primitives::action::delegate::{
    VersionedDelegateActionRef, VersionedSignedDelegateActionRef,
};
use near_primitives::errors::{ActionError, ActionErrorKind, InvalidAccessKeyError, RuntimeError};
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::{
    Receipt, ReceiptEnum, ReceiptV0, VersionedActionReceipt, VersionedReceiptEnum,
};
use near_primitives::transaction::{
    Action, DeleteAccountAction, DeployContractAction, StakeAction, TransactionNonce,
};
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{
    AccountId, Balance, BlockHeight, EpochInfoProvider, NonceIndex, StorageUsage,
};
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_primitives_core::account::id::AccountType;
use near_store::{
    StorageError, TrieUpdate, compute_gas_key_balance_sum, get_access_key, get_gas_key_nonce,
    remove_account, set_access_key, set_gas_key_nonce,
};
use near_vm_runner::{ContractCode, ContractRuntimeCache};
use std::sync::Arc;

/// Reports a rejected account-state change as a storage inconsistency.
///
/// An uninitialized account has no access keys, so no receipt can name one as its
/// actor. Reaching any of these call sites means the state is corrupt, not that a
/// user did something wrong.
pub(crate) trait OrInconsistentState {
    fn or_inconsistent_state(self, account_id: &AccountId) -> Result<(), StorageError>;
}

impl OrInconsistentState for Result<(), InvalidAccountState> {
    fn or_inconsistent_state(self, account_id: &AccountId) -> Result<(), StorageError> {
        self.map_err(|err| StorageError::StorageInconsistentState(format!("{account_id}: {err}")))
    }
}

pub(crate) fn action_stake(
    account: &mut Account,
    result: &mut ActionResult,
    account_id: &AccountId,
    stake: &StakeAction,
    last_block_hash: &CryptoHash,
    prev_validator_proposals: &[ValidatorStake],
    epoch_info_provider: &dyn EpochInfoProvider,
    current_protocol_version: ProtocolVersion,
) -> Result<(), RuntimeError> {
    let proposal = match &stake.public_key {
        StakingKey::Ed25519(ed25519) => ValidatorStake::new(
            account_id.clone(),
            PublicKey::ED25519(ed25519.clone()),
            stake.stake,
        ),
        StakingKey::Hybrid { ed25519, pq_hash } => ValidatorStake::new_v2(
            account_id.clone(),
            PublicKey::ED25519(ed25519.clone()),
            *pq_hash,
            stake.stake,
        ),
        StakingKey::Unsupported(_) => {
            // Action validation lets through only keys with an Ed25519 part.
            return Err(RuntimeError::ExecutionInvariantBroken(format!(
                "stake action of {account_id} has a key that is not valid for staking"
            )));
        }
    };
    let increment = stake.stake.saturating_sub(account.locked());

    if let Some(new_balance) = account.amount().checked_sub(increment) {
        if account.locked().is_zero() && stake.stake.is_zero() {
            // if the account hasn't staked, it cannot unstake
            result.result =
                Err(ActionErrorKind::TriesToUnstake { account_id: account_id.clone() }.into());
            return Ok(());
        }

        if stake.stake > Balance::ZERO {
            let minimum_stake = epoch_info_provider.minimum_stake(last_block_hash)?;
            if stake.stake < minimum_stake {
                result.result = Err(ActionErrorKind::InsufficientStake {
                    account_id: account_id.clone(),
                    stake: stake.stake,
                    minimum_stake,
                }
                .into());
                return Ok(());
            }
        }

        // A stake action replaces the account's proposal, so an Ed25519 key would drop the hash.
        // An Ed25519 unstake is refused too, because it would replace the proposal with one
        // without the hash, and a later Ed25519 stake would pass. This is checked after the
        // failures above, because it reads the stats of the parent block.
        if proposal.pq_key_hash().is_none()
            && ProtocolFeature::PostQuantumCheckpoints.enabled(current_protocol_version)
            && stakes_with_hybrid_key(
                account_id,
                prev_validator_proposals,
                last_block_hash,
                epoch_info_provider,
            )?
        {
            result.result =
                Err(ActionErrorKind::HybridStakingKeyDowngrade { account_id: account_id.clone() }
                    .into());
            return Ok(());
        }

        result.validator_proposals.push(proposal);
        if stake.stake > account.locked() {
            // We've checked above `account.amount >= increment`
            account.set_amount(new_balance);
            account.set_locked(stake.stake).or_inconsistent_state(account_id)?;
        }
    } else {
        result.result = Err(ActionErrorKind::TriesToStake {
            account_id: account_id.clone(),
            stake: stake.stake,
            locked: account.locked(),
            balance: account.amount(),
        }
        .into());
    }
    Ok(())
}

/// Whether the account stakes with a hybrid key. The stats of the parent block do not hold the
/// proposals of the previous chunk yet, and those are newer, so the latest of them decides first.
/// What is still unseen is described at `EpochInfoProvider::stakes_with_hybrid_key`.
fn stakes_with_hybrid_key(
    account_id: &AccountId,
    prev_validator_proposals: &[ValidatorStake],
    last_block_hash: &CryptoHash,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> Result<bool, RuntimeError> {
    // The last proposal of the account is the latest: a chunk has one per account, and the
    // chunks that SPICE joins at an epoch boundary come oldest first.
    let latest = prev_validator_proposals.iter().rev().find(|p| p.account_id() == account_id);
    if let Some(proposal) = latest {
        return Ok(proposal.pq_key_hash().is_some());
    }
    Ok(epoch_info_provider.stakes_with_hybrid_key(last_block_hash, account_id)?)
}

/// Tries to refund gas to a gas key's balance.
/// Returns true if the key exists and is a gas key (balance was credited).
/// Returns false otherwise (key not found or is not a gas key).
pub(crate) fn try_refund_gas_key_balance(
    state_update: &mut TrieUpdate,
    account_id: &AccountId,
    public_key: &PublicKey,
    deposit: Balance,
) -> Result<bool, StorageError> {
    let Some(mut access_key) = get_access_key(state_update, account_id, public_key)? else {
        return Ok(false);
    };
    let Some(gas_key_info) = access_key.gas_key_info_mut() else {
        return Ok(false);
    };
    gas_key_info.balance = gas_key_info.balance.checked_add(deposit).ok_or_else(|| {
        StorageError::StorageInconsistentState("gas key balance integer overflow".to_string())
    })?;
    set_access_key(state_update, account_id.clone(), public_key.clone(), &access_key);
    Ok(true)
}

pub(crate) fn try_refund_allowance(
    state_update: &mut TrieUpdate,
    account_id: &AccountId,
    public_key: &PublicKey,
    deposit: Balance,
) -> Result<(), StorageError> {
    if let Some(mut access_key) = get_access_key(state_update, account_id, public_key)? {
        let mut updated = false;
        if let AccessKeyPermission::FunctionCall(function_call_permission) =
            &mut access_key.permission
        {
            if let Some(allowance) = function_call_permission.allowance.as_mut() {
                let new_allowance = allowance.saturating_add(deposit);
                if new_allowance > *allowance {
                    *allowance = new_allowance;
                    updated = true;
                }
            }
        }
        if updated {
            set_access_key(state_update, account_id.clone(), public_key.clone(), &access_key);
        }
    }
    Ok(())
}

pub(crate) fn action_transfer(account: &mut Account, deposit: Balance) -> Result<(), StorageError> {
    account.set_amount(account.amount().checked_add(deposit).ok_or_else(|| {
        StorageError::StorageInconsistentState("Account balance integer overflow".to_string())
    })?);
    Ok(())
}

pub(crate) fn action_create_account(
    fee_config: &RuntimeFeesConfig,
    account_creation_config: &AccountCreationConfig,
    account: &mut Option<Account>,
    actor_id: &mut AccountId,
    account_id: &AccountId,
    predecessor_id: &AccountId,
    result: &mut ActionResult,
) {
    if account_id.is_top_level() {
        if account_id.len() < account_creation_config.min_allowed_top_level_account_length as usize
            && predecessor_id != &account_creation_config.registrar_account_id
        {
            // A short top-level account ID can only be created registrar account.
            result.result = Err(ActionErrorKind::CreateAccountOnlyByRegistrar {
                account_id: account_id.clone(),
                registrar_account_id: account_creation_config.registrar_account_id.clone(),
                predecessor_id: predecessor_id.clone(),
            }
            .into());
            return;
        } else {
            // OK: Valid top-level Account ID
        }
    } else if !account_id.is_sub_account_of(predecessor_id) {
        // The sub-account can only be created by its root account. E.g. `alice.near` only by `near`
        result.result = Err(ActionErrorKind::CreateAccountNotAllowed {
            account_id: account_id.clone(),
            predecessor_id: predecessor_id.clone(),
        }
        .into());
        return;
    } else {
        // OK: Valid sub-account ID by proper predecessor.
    }

    *actor_id = account_id.clone();
    *account = Some(Account::new(
        Balance::ZERO,
        Balance::ZERO,
        AccountContract::None,
        fee_config.storage_usage_config.num_bytes_account,
    ));
}

/// Can only be used for implicit accounts.
///
/// The account is created without claiming `actor_id`, which stays the receipt's
/// predecessor. A `0u` id can be created by a transfer inside a batch (see
/// [`implicit_creation_allowed`]), and claiming it would hand the
/// rest of that batch the new account's own authority: a relayer sending
/// `[Transfer, UniversalStateInit, AddKey]` would install a key the id does not
/// commit to, and one ending in `DeleteAccount` would take the balance. For the
/// other implicit kinds the transfer is the whole receipt, so there is nothing
/// after it to authorize either way.
pub(crate) fn action_implicit_account_creation_transfer(
    state_update: &mut TrieUpdate,
    apply_state: &ApplyState,
    fee_config: &RuntimeFeesConfig,
    account: &mut Option<Account>,
    account_id: &AccountId,
    deposit: Balance,
    block_height: BlockHeight,
    epoch_info_provider: &dyn EpochInfoProvider,
    protocol_version: ProtocolVersion,
) {
    // Config-aware: account type whose feature is off reads as `NamedAccount` and panics
    // below rather than being created. Only `universal_accounts` can still be off.
    match get_account_type(account_id, apply_state.config.as_ref()) {
        AccountType::NearImplicitAccount => {
            let mut access_key = AccessKey::full_access();
            access_key.nonce = initial_nonce_value(block_height, protocol_version);

            // unwrap: the arm we are in means `account_id` is 64 hex characters.
            let public_key = PublicKey::from_near_implicit_account(account_id).unwrap();

            *account = Some(Account::new(
                deposit,
                Balance::ZERO,
                AccountContract::None,
                fee_config.storage_usage_config.num_bytes_account
                    + public_key.trie_id_len() as u64
                    + borsh::object_length(&access_key).unwrap() as u64
                    + fee_config.storage_usage_config.num_extra_bytes_record,
            ));

            set_access_key(state_update, account_id.clone(), public_key, &access_key);
        }
        // Invariant: The `account_id` is implicit.
        // It holds because in the only calling site, we've checked the permissions before.
        AccountType::EthImplicitAccount => {
            let chain_id = epoch_info_provider.chain_id();

            // Use a deployed global contract for ETH implicit accounts.
            let global_contract_hash = eth_wallet_global_contract_hash(&chain_id, protocol_version);
            let storage_usage = fee_config.storage_usage_config.num_bytes_account
                + global_contract_hash.as_bytes().len() as u64;

            *account = Some(Account::new(
                deposit,
                Balance::ZERO,
                AccountContract::Global(global_contract_hash),
                storage_usage,
            ));
        }
        AccountType::NearDeterministicAccount => {
            *account = Some(create_deterministic_account(
                deposit,
                &apply_state.config.fees.storage_usage_config,
            ));
        }
        AccountType::UniversalAccount => {
            *account = Some(Account::new_uninitialized(
                deposit,
                fee_config.storage_usage_config.num_bytes_account,
                initial_nonce_value(block_height, protocol_version),
            ));
        }
        // Unreachable: this is an implicit account creation transfer, so
        // `check_account_existence` has already turned away every receiver that
        // `implicit_creation_allowed` refuses.
        AccountType::NamedAccount => panic!("must be implicit"),
    }
}

pub(crate) fn action_deploy_contract(
    state_update: &mut TrieUpdate,
    account: &mut Account,
    account_id: &AccountId,
    deploy_contract: &DeployContractAction,
    config: Arc<VmConfig>,
    next_config: Option<Arc<VmConfig>>,
    cache: Option<&dyn ContractRuntimeCache>,
) -> Result<(), StorageError> {
    let _span = tracing::trace_span!(target: "runtime", "action_deploy_contract").entered();
    clear_account_contract_storage_usage(state_update, account_id, account)?;

    let code = ContractCode::new(deploy_contract.code.clone(), None);
    account.set_storage_usage(
        account.storage_usage().checked_add(code.code().len() as u64).ok_or_else(|| {
            StorageError::StorageInconsistentState(format!(
                "Storage usage integer overflow for account {}",
                account_id
            ))
        })?,
    );
    account.set_contract(AccountContract::Local(*code.hash())).or_inconsistent_state(account_id)?;
    // Legacy: populate the mapping from `AccountId => sha256(code)` thus making contracts part of
    // The State. For the time being we are also relying on the `TrieUpdate` to actually write the
    // contracts into the storage as part of the commit routine, however no code should be relying
    // that the contracts are written to The State.
    state_update.set_code(account_id.clone(), &code);
    // Precompile the contract under the current `wasm_config`. If a protocol upgrade with a
    // different `wasm_config` is scheduled for the next epoch, also schedule a fire-and-forget
    // warming compile under the new config so the on-disk cache is hot at the boundary.
    // Note: contract compilation costs are already accounted in deploy cost using special logic
    // in estimator (see get_runtime_config() function).
    precompile_contract_with_warming(&code, config, next_config, cache);
    // Inform the `store::contract::Storage` about the new deploy (so that the `get` method can
    // return the contract before the contract is written out to the underlying storage as part of
    // the `TrieUpdate` commit.)
    state_update.record_contract_deploy(code);
    Ok(())
}

pub(crate) fn action_delete_account(
    state_update: &mut TrieUpdate,
    account: &mut Option<Account>,
    actor_id: &mut AccountId,
    receipt: &Receipt,
    result: &mut ActionResult,
    account_id: &AccountId,
    delete_account: &DeleteAccountAction,
    config: &RuntimeConfig,
    current_protocol_version: ProtocolVersion,
) -> Result<(), StorageError> {
    let account_ref = account.as_ref().unwrap();
    let contract_storage = get_contract_storage_usage(state_update, account_id, account_ref)?;
    let account_storage_usage = account_ref.storage_usage().saturating_sub(contract_storage);
    if account_storage_usage > Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE {
        result.result =
            Err(ActionErrorKind::DeleteAccountWithLargeState { account_id: account_id.clone() }
                .into());
        return Ok(());
    }
    let gas_key_balance_to_burn = compute_gas_key_balance_sum(state_update, account_id)?;
    if gas_key_balance_to_burn > GasKeyInfo::MAX_BALANCE_TO_BURN {
        result.result = Err(ActionErrorKind::GasKeyBalanceTooHigh {
            account_id: account_id.clone(),
            public_key: None,
            balance: gas_key_balance_to_burn,
        }
        .into());
        return Ok(());
    }
    // We use current amount as a pay out to beneficiary.
    let account_balance = account_ref.amount();
    if account_balance > Balance::ZERO {
        let receipt = Receipt::new_balance_refund(
            &delete_account.beneficiary_id,
            account_balance,
            current_protocol_version,
        );
        result.new_receipts.push(receipt);
    }
    let remove_result = remove_account(state_update, account_id)?;
    result.tokens_burnt =
        result.tokens_burnt.checked_add(gas_key_balance_to_burn).ok_or_else(|| {
            StorageError::StorageInconsistentState("tokens_burnt overflow".to_string())
        })?;
    if remove_result.gas_key_nonce_count > 0 {
        let compute = storage_removes_compute(
            &config.wasm_config.ext_costs,
            remove_result.gas_key_nonce_count,
            remove_result.gas_key_nonce_total_key_bytes,
            AccessKey::NONCE_VALUE_LEN * remove_result.gas_key_nonce_count,
        );
        result.compute_usage = safe_add_compute(result.compute_usage, compute).map_err(|_| {
            StorageError::StorageInconsistentState("compute_usage overflow".to_string())
        })?;
        result.gas_key_nonces_removed = remove_result.gas_key_nonce_count as u64;
    }
    *actor_id = receipt.predecessor_id().clone();
    *account = None;
    Ok(())
}

/// Returns the storage usage for the contract code with the given `code_hash` and deployed to the
/// given `account_id`. If no contract was deployed to the account, returns `0`.
///
/// The code-length is obtained without reading the code but from the value-ref in the trie leaf node.
fn get_code_len_or_default(
    state_update: &TrieUpdate,
    account_id: AccountId,
    code_hash: CryptoHash,
) -> Result<StorageUsage, StorageError> {
    let code_len = state_update.get_code_len(account_id, code_hash)?;
    debug_assert!(
        code_len.is_some() || code_hash == CryptoHash::default(),
        "Non-default code hash for account with no contract deployed: {:?}",
        code_hash
    );
    Ok(code_len.unwrap_or_default().try_into().unwrap())
}

fn get_contract_storage_usage(
    state_update: &TrieUpdate,
    account_id: &AccountId,
    account: &Account,
) -> Result<StorageUsage, StorageError> {
    Ok(match account.contract().as_ref() {
        AccountContract::None => 0,
        AccountContract::Local(code_hash) => {
            get_code_len_or_default(state_update, account_id.clone(), *code_hash)?
        }
        AccountContract::Global(_) | AccountContract::GlobalByAccount(_) => {
            account.contract().identifier_storage_usage()
        }
    })
}

/// Clears the contract storage usage based on type for an account.
pub(crate) fn clear_account_contract_storage_usage(
    state_update: &TrieUpdate,
    account_id: &AccountId,
    account: &mut Account,
) -> Result<(), StorageError> {
    let contract_storage = get_contract_storage_usage(state_update, account_id, account)?;
    account.set_storage_usage(account.storage_usage().saturating_sub(contract_storage));
    Ok(())
}

pub(crate) fn apply_delegate_action(
    state_update: &mut TrieUpdate,
    apply_state: &ApplyState,
    action_receipt: &VersionedActionReceipt,
    receipt_runtime_configs: &ReceiptRuntimeConfigs,
    sender_id: &AccountId,
    signed_delegate_action: VersionedSignedDelegateActionRef<'_>,
    result: &mut ActionResult,
) -> Result<(), RuntimeError> {
    // The inner delegate signature is verified below, here on the receiver shard.
    // Meter its verification compute against this shard's `compute_limit`; the gas
    // for it was already burnt at tx conversion on the signer shard. Without the
    // fix the compute is instead mis-charged on the signer shard (which never runs
    // this verify), letting the work escape the receiver shard's budget. See
    // `signature_verification_cost`.
    if apply_state.config.wasm_config.fix_ml_dsa_cost_charging {
        let verify_compute = delegate_signature_verification_compute(
            &apply_state.config.fees,
            signed_delegate_action.delegate_action().public_key(),
        );
        result.compute_usage = safe_add_compute(result.compute_usage, verify_compute)?;
    }
    if !signed_delegate_action.verify() {
        result.result = Err(ActionErrorKind::DelegateActionInvalidSignature.into());
        return Ok(());
    }
    let delegate_action = signed_delegate_action.delegate_action();
    if apply_state.block_height > delegate_action.max_block_height() {
        result.result = Err(ActionErrorKind::DelegateActionExpired.into());
        return Ok(());
    }
    if delegate_action.sender_id().as_str() != sender_id.as_str() {
        result.result = Err(ActionErrorKind::DelegateActionSenderDoesNotMatchTxReceiver {
            sender_id: delegate_action.sender_id().clone(),
            receiver_id: sender_id.clone(),
        }
        .into());
        return Ok(());
    }

    validate_delegate_action_key(state_update, apply_state, delegate_action, result)?;
    if result.result.is_err() {
        // Validation failed. Need to return Ok() because this is not a runtime error.
        // "result.result" will be return to the User as the action execution result.
        return Ok(());
    }

    // For the delegate action, the new receipt should inherit the creation
    // protocol version from the relayer's receipt that prepaid the static fees.
    let creation_protocol_version = receipt_runtime_configs.creation_protocol_version();
    // The new receipt stays in the chain that authorized the relayer's receipt,
    // such as the chain of an external call.
    let authorization_context = action_receipt.authorization_context().into_owned();
    // Generate a new receipt from DelegateAction.
    let receipt = ReceiptEnum::new_action_receipt(
        apply_state.current_protocol_version,
        creation_protocol_version,
        action_receipt.signer_id().clone(),
        authorization_context,
        action_receipt.gas_price(),
        delegate_action.get_actions(),
    );
    let new_receipt = Receipt::V0(ReceiptV0 {
        predecessor_id: sender_id.clone(),
        receiver_id: delegate_action.receiver_id().clone(),
        receipt_id: CryptoHash::default(),
        receipt,
    });

    // Note, Relayer prepaid all fees and all things required by actions: attached deposits and attached gas.
    // If something goes wrong, deposit is refunded to the predecessor, this is sender_id/Sender in DelegateAction.
    // Gas is refunded to the signer, this is Relayer.
    // Some contracts refund the deposit. Usually they refund the deposit to the predecessor and this is sender_id/Sender from DelegateAction.
    // Therefore Relayer should verify DelegateAction before submitting it because it spends the attached deposit.

    let prepaid_send_fees =
        receipt_runtime_configs.total_prepaid_send_fees(action_receipt.actions())?;
    let required_cost = receipt_required_cost(receipt_runtime_configs, &new_receipt)?;
    // This gas will be burnt by the receiver of the created receipt.
    // Compute costs of that are not relevant at this point, the "used" gas is
    // only reserved for execution later, potentially on a different shard.
    result.gas_used = result.gas_used.checked_add_result(required_cost.gas)?;
    // This gas was prepaid on Relayer shard. Need to burn it because the receipt is going to be sent.
    // gas_used is incremented because otherwise the gas will be refunded. Refund function checks only gas_used.
    result.gas_used = result.gas_used.checked_add_result(prepaid_send_fees.gas)?;
    result.gas_burnt = result.gas_burnt.checked_add_result(prepaid_send_fees.gas)?;
    result.compute_usage = safe_add_compute(result.compute_usage, prepaid_send_fees.compute)?;
    result.new_receipts.push(new_receipt);

    Ok(())
}

/// Returns the cost required to execute the Receipt and all actions it contains, priced with the
/// creation config of `receipt_runtime_configs`.
fn receipt_required_cost(
    receipt_runtime_configs: &ReceiptRuntimeConfigs,
    receipt: &Receipt,
) -> Result<ParameterCost, RuntimeError> {
    let config = receipt_runtime_configs.creation_config();
    Ok(match receipt.versioned_receipt() {
        VersionedReceiptEnum::Action(action_receipt)
        | VersionedReceiptEnum::PromiseYield(action_receipt) => {
            action_receipt_required_cost(config, receipt, action_receipt.into())?
        }
        VersionedReceiptEnum::GlobalContractDistribution(_)
        | VersionedReceiptEnum::Data(_)
        | VersionedReceiptEnum::PromiseResume(_) => ParameterCost::ZERO,
    })
}

fn action_receipt_required_cost(
    config: &RuntimeConfig,
    receipt: &Receipt,
    action_receipt: VersionedActionReceipt,
) -> Result<ParameterCost, RuntimeError> {
    let mut required_gas =
        total_prepaid_exec_fees(config, &action_receipt.actions(), receipt.receiver_id())?;
    let attached_gas = total_prepaid_gas(&action_receipt.actions())?;
    // Gas attached to outgoing function calls have no associated compute costs.
    // Compute costs are only relevant when burning gas.
    let attached_gas_cost = ParameterCost { gas: attached_gas, compute: 0 };
    required_gas = required_gas.checked_add_result(attached_gas_cost)?;
    required_gas = required_gas
        .checked_add_result(config.fees.fee(ActionCosts::new_action_receipt).exec_fee())?;
    Ok(required_gas)
}

/// Validate access key which was used for signing DelegateAction:
///
/// - Checks whether the access key is present fo given public_key and sender_id.
/// - Validates nonce and updates it if it's ok.
/// - Validates access key permissions.
fn validate_delegate_action_key(
    state_update: &mut TrieUpdate,
    apply_state: &ApplyState,
    delegate_action: VersionedDelegateActionRef<'_>,
    result: &mut ActionResult,
) -> Result<(), RuntimeError> {
    let sender_id = delegate_action.sender_id();
    let public_key = delegate_action.public_key();
    // 'sender_id' account existence must be checked by a caller
    let mut access_key = match get_access_key(state_update, sender_id, public_key)? {
        Some(access_key) => access_key,
        None => {
            result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::AccessKeyNotFound {
                    account_id: sender_id.clone(),
                    public_key: public_key.clone().into(),
                },
            )
            .into());
            return Ok(());
        }
    };

    // A plain nonce advances the single access_key.nonce and forbids gas keys;
    // a gas key nonce advances one of the gas key's nonces selected by
    // nonce_index.
    let delegate_nonce = delegate_action.nonce();
    let (current_nonce, nonce_update) = match delegate_nonce {
        TransactionNonce::Nonce { .. } => {
            if access_key.gas_key_info().is_some() {
                result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                    InvalidAccessKeyError::DelegateActionRequiresNonGasKey,
                )
                .into());
                return Ok(());
            }
            (access_key.nonce, DelegateNonceUpdate::AccessKey)
        }
        TransactionNonce::GasKeyNonce { nonce_index, .. } => {
            let Some(gas_key_info) = access_key.gas_key_info() else {
                result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                    InvalidAccessKeyError::DelegateActionRequiresGasKey,
                )
                .into());
                return Ok(());
            };
            if nonce_index >= gas_key_info.num_nonces {
                result.result = Err(ActionErrorKind::DelegateActionInvalidNonceIndex {
                    nonce_index,
                    num_nonces: gas_key_info.num_nonces,
                }
                .into());
                return Ok(());
            }
            // The index is range-checked above and gas keys initialize every
            // nonce row at creation, so a missing row is inconsistent state.
            let current_nonce =
                get_gas_key_nonce(state_update, sender_id, public_key, nonce_index)?.ok_or_else(
                    || {
                        StorageError::StorageInconsistentState(format!(
                            "gas key nonce row missing for {} {} at in-range index {nonce_index} (num_nonces {})",
                            sender_id, public_key, gas_key_info.num_nonces,
                        ))
                    },
                )?;
            (current_nonce, DelegateNonceUpdate::GasKey { nonce_index })
        }
    };

    if delegate_nonce.nonce() <= current_nonce {
        result.result = Err(ActionErrorKind::DelegateActionInvalidNonce {
            delegate_nonce: delegate_nonce.nonce(),
            ak_nonce: current_nonce,
        }
        .into());
        return Ok(());
    }

    let upper_bound = apply_state.block_height
        * near_primitives::account::AccessKey::ACCESS_KEY_NONCE_RANGE_MULTIPLIER;
    if delegate_nonce.nonce() >= upper_bound {
        result.result = Err(ActionErrorKind::DelegateActionNonceTooLarge {
            delegate_nonce: delegate_nonce.nonce(),
            upper_bound,
        }
        .into());
        return Ok(());
    }

    let actions = delegate_action.get_actions();

    // The restriction of "function call" access keys:
    // the transaction must contain the only `FunctionCall` if "function call" access key is used
    if let Some(function_call_permission) = access_key.permission.function_call_permission() {
        if actions.len() != 1 {
            result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::RequiresFullAccess,
            )
            .into());
            return Ok(());
        }
        if let Some(Action::FunctionCall(function_call)) = actions.get(0) {
            if function_call.deposit > Balance::ZERO {
                result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                    InvalidAccessKeyError::DepositWithFunctionCall,
                )
                .into());
                return Ok(());
            }
            if delegate_action.receiver_id() != &function_call_permission.receiver_id {
                result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                    InvalidAccessKeyError::ReceiverMismatch {
                        tx_receiver: delegate_action.receiver_id().clone(),
                        ak_receiver: function_call_permission.receiver_id.clone(),
                    },
                )
                .into());
                return Ok(());
            }
            if !function_call_permission.method_names.is_empty()
                && function_call_permission
                    .method_names
                    .iter()
                    .all(|method_name| &function_call.method_name != method_name)
            {
                result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                    InvalidAccessKeyError::MethodNameMismatch {
                        method_name: function_call.method_name.clone(),
                    },
                )
                .into());
                return Ok(());
            }
        } else {
            // There should Action::FunctionCall when "function call" permission is used
            result.result = Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::RequiresFullAccess,
            )
            .into());
            return Ok(());
        }
    };

    match nonce_update {
        DelegateNonceUpdate::AccessKey => {
            access_key.nonce = delegate_nonce.nonce();
            set_access_key(state_update, sender_id.clone(), public_key.clone(), &access_key);
        }
        DelegateNonceUpdate::GasKey { nonce_index } => {
            set_gas_key_nonce(
                state_update,
                sender_id.clone(),
                public_key.clone(),
                nonce_index,
                delegate_nonce.nonce(),
            );
        }
    }

    Ok(())
}

/// How a validated delegate action's nonce is persisted: a plain action bumps
/// the access key nonce, a gas key action bumps the selected gas key nonce.
enum DelegateNonceUpdate {
    AccessKey,
    GasKey { nonce_index: NonceIndex },
}

pub(crate) fn check_actor_permissions(
    action: &Action,
    account: &Option<Account>,
    actor_id: &AccountId,
    account_id: &AccountId,
) -> Result<(), ActionError> {
    match action {
        Action::DeployContract(_)
        | Action::Stake(_)
        | Action::AddKey(_)
        | Action::DeleteKey(_)
        | Action::DeployGlobalContract(_)
        | Action::UseGlobalContract(_)
        | Action::WithdrawFromGasKey(_) => {
            if actor_id != account_id {
                return Err(ActionErrorKind::ActorNoPermission {
                    account_id: account_id.clone(),
                    actor_id: actor_id.clone(),
                }
                .into());
            }
        }
        Action::DeleteAccount(_) => {
            if actor_id != account_id {
                return Err(ActionErrorKind::ActorNoPermission {
                    account_id: account_id.clone(),
                    actor_id: actor_id.clone(),
                }
                .into());
            }
            let account = account.as_ref().unwrap();
            if !account.locked().is_zero() {
                return Err(ActionErrorKind::DeleteAccountStaking {
                    account_id: account_id.clone(),
                }
                .into());
            }
        }
        Action::CreateAccount(_)
        | Action::FunctionCall(_)
        | Action::Transfer(_)
        | Action::TransferToGasKey(_) => (),
        Action::Delegate(_) | Action::DelegateV2(_) => (),
        Action::DeterministicStateInit(_) | Action::UniversalStateInit(_) => (),
    };
    Ok(())
}

/// The bits of the enclosing receipt that decide whether a transfer to a
/// nonexistent account may create it. Named fields, because the two flags are
/// both `bool` and swapping them would still compile.
#[derive(Clone, Copy)]
pub(crate) struct ReceiptShape {
    /// The receipt was produced by the system, i.e. it is a refund.
    pub is_refund: bool,
    /// The action is the receipt's only one.
    pub is_the_only_action: bool,
}

pub(crate) fn check_account_existence(
    action: &Action,
    account: &Option<Account>,
    account_id: &AccountId,
    config: &RuntimeConfig,
    receipt_shape: ReceiptShape,
) -> Result<(), ActionError> {
    match action {
        Action::CreateAccount(_) => {
            if account.is_some() {
                return Err(ActionErrorKind::AccountAlreadyExists {
                    account_id: account_id.clone(),
                }
                .into());
            }
            if get_account_type(account_id, config).is_implicit() {
                // Implicit accounts can only be created implicitly.
                // `CreateAccount` claims `actor_id` for the new account, which
                // would let the rest of the receipt add an access key to an id
                // whose private key the sender does not hold. Rejecting the action
                // is the simplest way to close that.
                // See https://github.com/nearprotocol/NEPs/pull/71
                return Err(ActionErrorKind::OnlyImplicitAccountCreationAllowed {
                    account_id: account_id.clone(),
                }
                .into());
            }
        }
        Action::Transfer(_) => {
            let account_type = get_account_type(account_id, config);
            if account.is_none() && !implicit_creation_allowed(account_type, receipt_shape) {
                return Err(ActionErrorKind::AccountDoesNotExist {
                    account_id: account_id.clone(),
                }
                .into());
            }
        }
        Action::DeterministicStateInit(_) => {
            // Both existing and non-existing is valid for DeterministicStateInit.
            // Does not exist => The account will be created by the action.
            // Does exist => Nothing happens but the receipt is not aborted to
            // allow optional init before other actions.
        }
        Action::UniversalStateInit(_) => {
            // A missing account is created by the action, an uninitialized one
            // (funded by an earlier transfer) gets its state installed, and an
            // initialized one is left untouched.
        }
        Action::DeployContract(_)
        | Action::FunctionCall(_)
        | Action::Stake(_)
        | Action::AddKey(_)
        | Action::DeleteKey(_)
        | Action::DeleteAccount(_)
        | Action::Delegate(_)
        | Action::DelegateV2(_)
        | Action::DeployGlobalContract(_)
        | Action::UseGlobalContract(_)
        | Action::TransferToGasKey(_)
        | Action::WithdrawFromGasKey(_) => {
            let Some(account) = account else {
                return Err(ActionErrorKind::AccountDoesNotExist {
                    account_id: account_id.clone(),
                }
                .into());
            };
            // An uninitialized `0u` account has no access keys, code or data, so
            // for everything but its own state init and a transfer it is as good
            // as absent.
            if !account.is_initialized() {
                return Err(ActionErrorKind::AccountNotInitialized {
                    account_id: account_id.clone(),
                }
                .into());
            }
        }
    };
    Ok(())
}

/// As which account type should this `account_id` be treated, given the
/// flags in `config`. This exists because support for new account types
/// is added via config flags and depends on protocol version. This should
/// be used instead of raw `AccountId::get_account_type` to avoid implicit
/// protocol upgrade.
fn get_account_type(account_id: &AccountId, config: &RuntimeConfig) -> AccountType {
    match account_id.get_account_type() {
        AccountType::NamedAccount => AccountType::NamedAccount,
        AccountType::NearImplicitAccount => AccountType::NearImplicitAccount,
        AccountType::EthImplicitAccount => AccountType::EthImplicitAccount,
        AccountType::NearDeterministicAccount => AccountType::NearDeterministicAccount,
        AccountType::UniversalAccount => {
            if config.wasm_config.universal_accounts {
                AccountType::UniversalAccount
            } else {
                AccountType::NamedAccount
            }
        }
    }
}

/// Whether a transfer to an account that does not exist yet may create it.
fn implicit_creation_allowed(account_type: AccountType, receipt_shape: ReceiptShape) -> bool {
    let ReceiptShape { is_refund, is_the_only_action } = receipt_shape;
    if is_refund {
        return false; // Refund can never create an account
    }

    match account_type {
        // Named accounts can never be implicitly created by transfer
        AccountType::NamedAccount => false,
        // Near-implicit, Eth-implicit, and deterministic accounts can only be created
        // if transfer is the only action, to avoid account hijacking.
        AccountType::NearImplicitAccount
        | AccountType::EthImplicitAccount
        | AccountType::NearDeterministicAccount => is_the_only_action,
        // Universal account creation does NOT require transfer to be the only action.
        // It cannot be hijacked by other actions batched with the transfer.
        AccountType::UniversalAccount => true,
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::actions_test_utils::{setup_account, test_delete_account};
    use crate::near_primitives::shard_layout::ShardUId;
    use crate::tests::set_config;
    use crate::universal_account_id::action_universal_state_init;
    use crate::{StorageStakingError, check_storage_stake};
    use near_crypto::{KeyType, Signature, StakingKey};
    use near_parameters::RuntimeConfigStore;
    use near_primitives::account::FunctionCallPermission;
    use near_primitives::action::delegate::{
        DelegateAction, DelegateActionV2, NonDelegateAction, SignedDelegateAction,
        VersionedDelegateActionPayload, VersionedSignedDelegateAction,
    };
    use near_primitives::action::{
        AddKeyAction, DeleteKeyAction, DeployGlobalContractAction, GlobalContractDeployMode,
        GlobalContractIdentifier, TransferToGasKeyAction, UniversalStateInitAction,
        UseGlobalContractAction, WithdrawFromGasKeyAction,
    };
    use near_primitives::apply::ApplyChunkReason;
    use near_primitives::bandwidth_scheduler::BlockBandwidthRequests;
    use near_primitives::congestion_info::BlockCongestionInfo;
    use near_primitives::errors::InvalidAccessKeyError;
    use near_primitives::receipt::ActionReceipt;
    use near_primitives::transaction::CreateAccountAction;
    use near_primitives::transaction::TransferAction;
    use near_primitives::types::EpochId;
    use near_primitives::types::Gas;
    use near_primitives::types::Nonce;
    use near_primitives::universal_account_id::encode_universal_account_id;
    use near_primitives::universal_state_init::RawStateInit;
    use near_primitives::version::PROTOCOL_VERSION;
    use near_primitives::version::ProtocolFeature;
    use near_store::test_utils::TestTriesBuilder;
    use std::sync::Arc;

    const TEST_GAS_KEY_NUM_NONCES: u16 = 1;
    /// Seed for an uninitialized account's pre-key nonce; its value is
    /// irrelevant to these tests, which never check a nonce.
    const TEST_BOOTSTRAP_NONCE: Nonce = 1_000_000;
    /// The receipt shape `check_account_existence` is called with below. Only
    /// the transfer-to-a-nonexistent-account path reads it, and none of these
    /// tests take it.
    const TEST_RECEIPT_SHAPE: ReceiptShape =
        ReceiptShape { is_refund: false, is_the_only_action: false };

    fn test_action_create_account(
        account_id: AccountId,
        predecessor_id: AccountId,
        length: u8,
    ) -> ActionResult {
        let mut account = None;
        let mut actor_id = predecessor_id.clone();
        let mut action_result = ActionResult::default();
        action_create_account(
            &RuntimeFeesConfig::test(),
            &AccountCreationConfig {
                min_allowed_top_level_account_length: length,
                registrar_account_id: "registrar".parse().unwrap(),
            },
            &mut account,
            &mut actor_id,
            &account_id,
            &predecessor_id,
            &mut action_result,
        );
        if action_result.result.is_ok() {
            assert!(account.is_some());
            assert_eq!(actor_id, account_id);
        } else {
            assert!(account.is_none());
        }
        action_result
    }

    #[test]
    fn test_create_account_valid_top_level_long() {
        let account_id = "bob_near_long_name".parse().unwrap();
        let predecessor_id = "alice.near".parse().unwrap();
        let action_result = test_action_create_account(account_id, predecessor_id, 11);
        assert!(action_result.result.is_ok());
    }

    #[test]
    fn test_create_account_valid_top_level_by_registrar() {
        let account_id = "bob".parse().unwrap();
        let predecessor_id = "registrar".parse().unwrap();
        let action_result = test_action_create_account(account_id, predecessor_id, 11);
        assert!(action_result.result.is_ok());
    }

    #[test]
    fn test_create_account_valid_sub_account() {
        let account_id = "alice.near".parse().unwrap();
        let predecessor_id = "near".parse().unwrap();
        let action_result = test_action_create_account(account_id, predecessor_id, 11);
        assert!(action_result.result.is_ok());
    }

    #[test]
    fn test_create_account_invalid_sub_account() {
        let account_id = "alice.near".parse::<AccountId>().unwrap();
        let predecessor_id = "bob".parse::<AccountId>().unwrap();
        let action_result =
            test_action_create_account(account_id.clone(), predecessor_id.clone(), 11);
        assert_eq!(
            action_result.result,
            Err(ActionError {
                index: None,
                kind: ActionErrorKind::CreateAccountNotAllowed {
                    account_id: account_id,
                    predecessor_id: predecessor_id,
                },
            })
        );
    }

    #[test]
    fn test_create_account_invalid_short_top_level() {
        let account_id = "bob".parse::<AccountId>().unwrap();
        let predecessor_id = "near".parse::<AccountId>().unwrap();
        let action_result =
            test_action_create_account(account_id.clone(), predecessor_id.clone(), 11);
        assert_eq!(
            action_result.result,
            Err(ActionError {
                index: None,
                kind: ActionErrorKind::CreateAccountOnlyByRegistrar {
                    account_id: account_id,
                    registrar_account_id: "registrar".parse().unwrap(),
                    predecessor_id: predecessor_id,
                },
            })
        );
    }

    #[test]
    fn test_create_account_valid_short_top_level_len_allowed() {
        let account_id = "bob".parse().unwrap();
        let predecessor_id = "near".parse().unwrap();
        let action_result = test_action_create_account(account_id, predecessor_id, 0);
        assert!(action_result.result.is_ok());
    }

    #[test]
    fn test_delete_account_too_large() {
        let tries = TestTriesBuilder::new().build();
        let mut state_update =
            tries.new_trie_update(ShardUId::single_shard(), CryptoHash::default());
        let action_result = test_delete_account(
            &"alice".parse().unwrap(),
            AccountContract::from_local_code_hash(CryptoHash::default()),
            Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE + 1,
            &mut state_update,
        );
        assert_eq!(
            action_result.result,
            Err(ActionError {
                index: None,
                kind: ActionErrorKind::DeleteAccountWithLargeState {
                    account_id: "alice".parse().unwrap()
                }
            })
        )
    }

    fn test_delete_account_with_contract(storage_usage: u64) -> ActionResult {
        let tries = TestTriesBuilder::new().build();
        let mut state_update =
            tries.new_trie_update(ShardUId::single_shard(), CryptoHash::default());
        let account_id = "alice".parse::<AccountId>().unwrap();
        let deploy_action = DeployContractAction { code: [0; 10_000].to_vec() };
        let mut account = Account::new(
            Balance::from_yoctonear(100),
            Balance::ZERO,
            AccountContract::None,
            storage_usage,
        );
        let apply_state = create_apply_state(0);
        let res = action_deploy_contract(
            &mut state_update,
            &mut account,
            &account_id,
            &deploy_action,
            Arc::clone(&apply_state.config.wasm_config),
            None,
            None,
        );
        assert!(res.is_ok());
        test_delete_account(
            &account_id,
            AccountContract::from_local_code_hash(
                account.local_contract_hash().unwrap_or_default(),
            ),
            storage_usage,
            &mut state_update,
        )
    }

    fn expect_delete_account_too_large(action_result: &ActionResult) {
        assert_eq!(
            action_result.result,
            Err(ActionError {
                index: None,
                kind: ActionErrorKind::DeleteAccountWithLargeState {
                    account_id: "alice".parse().unwrap()
                }
            })
        );
    }

    fn test_delete_account_in_empty_trie(
        account_id: &AccountId,
        contract: AccountContract,
        storage_usage: u64,
    ) -> ActionResult {
        let tries = TestTriesBuilder::new().build();
        let mut state_update =
            tries.new_trie_update(ShardUId::single_shard(), CryptoHash::default());
        test_delete_account(account_id, contract, storage_usage, &mut state_update)
    }

    #[test]
    fn test_delete_account_with_contract_and_small_state() {
        let action_result =
            test_delete_account_with_contract(Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE + 100);
        assert!(action_result.result.is_ok());
    }

    #[test]
    fn test_delete_account_with_contract_and_large_state() {
        let action_result =
            test_delete_account_with_contract(10 * Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE);
        expect_delete_account_too_large(&action_result);
    }

    /// `MAX + 33`: still over the limit after subtracting the 32-byte identifier.
    #[test]
    fn test_delete_account_global_contract_fix_enabled_over_boundary() {
        let action_result = test_delete_account_in_empty_trie(
            &"alice".parse().unwrap(),
            AccountContract::Global(CryptoHash::default()),
            Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE + 33,
        );
        expect_delete_account_too_large(&action_result);
    }

    /// `GlobalByAccount` identifiers are sized by the referenced account id length
    /// rather than a fixed 32 bytes.
    #[test]
    fn test_delete_account_global_by_account_fix_enabled() {
        let global_id: AccountId = "global-contract.near".parse().unwrap();
        let identifier_len = global_id.len() as u64;
        let action_result = test_delete_account_in_empty_trie(
            &"alice".parse().unwrap(),
            AccountContract::GlobalByAccount(global_id),
            Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE + identifier_len,
        );
        assert!(action_result.result.is_ok());
    }

    /// Storage below the identifier size must `saturating_sub` to 0, not underflow-panic.
    #[test]
    fn test_delete_account_global_contract_storage_smaller_than_identifier() {
        let action_result = test_delete_account_in_empty_trie(
            &"alice".parse().unwrap(),
            AccountContract::Global(CryptoHash::default()),
            10,
        );
        assert!(action_result.result.is_ok());
    }

    /// No contract: nothing subtracted; strict `>` means exactly `MAX` is still ok.
    #[test]
    fn test_delete_account_no_contract_fix_enabled_at_limit() {
        let at_limit = test_delete_account_in_empty_trie(
            &"alice".parse().unwrap(),
            AccountContract::None,
            Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE,
        );
        assert!(at_limit.result.is_ok());
    }

    /// No contract: nothing subtracted; one byte over `MAX` is rejected.
    #[test]
    fn test_delete_account_no_contract_fix_enabled_over_limit() {
        let over_limit = test_delete_account_in_empty_trie(
            &"alice".parse().unwrap(),
            AccountContract::None,
            Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE + 1,
        );
        expect_delete_account_too_large(&over_limit);
    }

    #[test]
    fn test_delete_account_over_limit_leaves_account_unchanged() {
        let tries = TestTriesBuilder::new().build();
        let mut state_update =
            tries.new_trie_update(ShardUId::single_shard(), CryptoHash::default());
        let account_id: AccountId = "alice".parse().unwrap();
        let storage_usage = Account::MAX_ACCOUNT_DELETION_STORAGE_USAGE + 33;
        let mut account = Some(Account::new(
            Balance::from_yoctonear(100),
            Balance::ZERO,
            AccountContract::Global(CryptoHash::default()),
            storage_usage,
        ));
        let mut actor_id = account_id.clone();
        let mut action_result = ActionResult::default();
        let receipt = Receipt::new_balance_refund(
            &"alice.near".parse().unwrap(),
            Balance::ZERO,
            PROTOCOL_VERSION,
        );
        let config = RuntimeConfig::test();

        let res = action_delete_account(
            &mut state_update,
            &mut account,
            &mut actor_id,
            &receipt,
            &mut action_result,
            &account_id,
            &DeleteAccountAction { beneficiary_id: "bob".parse().unwrap() },
            &config,
            PROTOCOL_VERSION,
        );
        assert!(res.is_ok());
        expect_delete_account_too_large(&action_result);
        let account_after = account.as_ref().expect("account must remain on failure");
        assert_eq!(account_after.storage_usage(), storage_usage);
    }

    fn create_delegate_action_receipt() -> (ActionReceipt, SignedDelegateAction) {
        let signed_delegate_action = SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: "bob.test.near".parse().unwrap(),
                receiver_id: "token.test.near".parse().unwrap(),
                actions: vec![
                    non_delegate_action(Action::function_call_with_deposit(
                        "ft_transfer",
                        br#"{"receiver_id":"jane.test.near","amount":"4"}"#,
                        Gas::from_teragas(30),
                        Balance::from_yoctonear(1),
                    ))
                ],
                nonce: 19000001,
                max_block_height: 57,
                public_key: "ed25519:32LnPNBZQJ3uhY8yV6JqnNxtRW8E27Ps9YD1XeUNuA1m".parse::<PublicKey>().unwrap(),
            },
            signature: "ed25519:5oswo6yH6u7xduXHEC4aWc8EGmWdbFz49DaHvAVioS9tbdrxpUtoNQUa8ST9Fxpk7zS2ogWvuKaL29JjMFDi3DLe".parse().unwrap()
        };

        let action_receipt = ActionReceipt {
            signer_id: "alice.test.near".parse().unwrap(),
            signer_public_key: PublicKey::empty(near_crypto::KeyType::ED25519),
            gas_price: Balance::from_yoctonear(1),
            output_data_receivers: Vec::new(),
            input_data_ids: Vec::new(),
            actions: vec![Action::Delegate(Box::new(signed_delegate_action.clone()))],
        };

        (action_receipt, signed_delegate_action)
    }

    fn receipt_runtime_configs<'a>(
        apply_state: &'a ApplyState,
        action_receipt: &ActionReceipt,
    ) -> ReceiptRuntimeConfigs<'a> {
        ReceiptRuntimeConfigs::new(apply_state, &action_receipt.into())
    }

    fn create_apply_state(block_height: BlockHeight) -> ApplyState {
        ApplyState {
            apply_reason: ApplyChunkReason::UpdateTrackedShard,
            block_height,
            shard_id: ShardUId::single_shard().shard_id(),
            epoch_id: EpochId::default(),
            epoch_height: 3,
            gas_price: Balance::from_yoctonear(2),
            block_timestamp: 1,
            gas_limit: None,
            random_seed: CryptoHash::default(),
            prev_block: Default::default(),
            current_protocol_version: 1,
            config: Arc::new(RuntimeConfig::test()),
            config_store: Arc::new(RuntimeConfigStore::test()),
            next_wasm_config: None,
            vm_generation: Default::default(),
            cache: None,
            is_new_chunk: false,
            prev_validator_proposals: Vec::new(),
            save_receipt_to_tx: false,
            congestion_info: BlockCongestionInfo::default(),
            bandwidth_requests: BlockBandwidthRequests::empty(),
            trie_access_tracker_state: Default::default(),
            on_post_state_ready: None,
        }
    }

    fn non_delegate_action(action: Action) -> NonDelegateAction {
        NonDelegateAction::try_from(action)
            .expect("cannot violate type invariants, not even in test")
    }

    #[test]
    fn test_delegate_action() {
        let mut result = ActionResult::default();
        let (action_receipt, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        apply_delegate_action(
            &mut state_update,
            &apply_state,
            &VersionedActionReceipt::from(&action_receipt),
            &receipt_runtime_configs(&apply_state, &action_receipt),
            &sender_id,
            (&signed_delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");

        assert!(result.result.is_ok(), "Result error: {:?}", result.result.err());
        assert_eq!(
            result.new_receipts,
            vec![Receipt::V0(ReceiptV0 {
                predecessor_id: sender_id.clone(),
                receiver_id: signed_delegate_action.delegate_action.receiver_id.clone(),
                receipt_id: CryptoHash::default(),
                receipt: ReceiptEnum::Action(ActionReceipt {
                    signer_id: action_receipt.signer_id.clone(),
                    signer_public_key: action_receipt.signer_public_key.clone(),
                    gas_price: action_receipt.gas_price,
                    output_data_receivers: Vec::new(),
                    input_data_ids: Vec::new(),
                    actions: signed_delegate_action.delegate_action.get_actions(),
                }),
            })]
        );
    }

    // The inner-delegate signature is verified on the receiver shard, so its
    // verification compute must be metered there against the shard's
    // `compute_limit` once `FixMlDsaCostCharging` is enabled (before the fix it
    // was mis-charged on the signer shard, letting the work escape the budget).
    #[test]
    fn test_delegate_action_meters_inner_verify_compute() {
        use near_parameters::cost::SignatureKind;
        use near_primitives::types::Gas;
        use std::sync::Arc;

        let (action_receipt, sda) = create_delegate_action_receipt();
        let sender_id = sda.delegate_action.sender_id.clone();
        let sender_pub_key = sda.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };
        let verify_compute: u64 = 777_000_000_000;

        let run = |fix_enabled: bool| -> u64 {
            let mut apply_state = create_apply_state(sda.delegate_action.max_block_height);
            let mut cfg = (*apply_state.config).clone();
            Arc::make_mut(&mut cfg.fees).signature_verification_costs[SignatureKind::Ed25519] =
                ParameterCost::new(Gas::from_gas(0), verify_compute);
            Arc::make_mut(&mut cfg.wasm_config).fix_ml_dsa_cost_charging = fix_enabled;
            set_config(&mut apply_state, Arc::new(cfg));
            let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);
            let mut result = ActionResult::default();
            apply_delegate_action(
                &mut state_update,
                &apply_state,
                &VersionedActionReceipt::from(&action_receipt),
                &receipt_runtime_configs(&apply_state, &action_receipt),
                &sender_id,
                (&sda).into(),
                &mut result,
            )
            .expect("apply ok");
            assert!(result.result.is_ok(), "inner verify should pass: {:?}", result.result.err());
            result.compute_usage
        };

        assert_eq!(
            run(true) - run(false),
            verify_compute,
            "receiver shard must meter the inner-delegate verify compute when the fix is enabled"
        );
    }

    #[test]
    fn test_delegate_action_signature_verification() {
        let mut result = ActionResult::default();
        let (action_receipt, mut signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        // Corrupt receiver_id. Signature verification must fail.
        signed_delegate_action.delegate_action.receiver_id = "www.test.near".parse().unwrap();

        apply_delegate_action(
            &mut state_update,
            &apply_state,
            &VersionedActionReceipt::from(&action_receipt),
            &receipt_runtime_configs(&apply_state, &action_receipt),
            &sender_id,
            (&signed_delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");

        assert_eq!(result.result, Err(ActionErrorKind::DelegateActionInvalidSignature.into()));
    }

    #[test]
    fn test_delegate_action_max_height() {
        let mut result = ActionResult::default();
        let (action_receipt, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        // Setup current block as higher than max_block_height. Must fail.
        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height + 1);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        apply_delegate_action(
            &mut state_update,
            &apply_state,
            &VersionedActionReceipt::from(&action_receipt),
            &receipt_runtime_configs(&apply_state, &action_receipt),
            &sender_id,
            (&signed_delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");

        assert_eq!(result.result, Err(ActionErrorKind::DelegateActionExpired.into()));
    }

    #[test]
    fn test_delegate_action_validate_sender_account() {
        let mut result = ActionResult::default();
        let (action_receipt, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        // Use a different sender_id. Must fail.
        apply_delegate_action(
            &mut state_update,
            &apply_state,
            &VersionedActionReceipt::from(&action_receipt),
            &receipt_runtime_configs(&apply_state, &action_receipt),
            &"www.test.near".parse().unwrap(),
            (&signed_delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionSenderDoesNotMatchTxReceiver {
                sender_id: sender_id.clone(),
                receiver_id: "www.test.near".parse().unwrap(),
            }
            .into())
        );

        // Sender account doesn't exist. Must fail.
        assert_eq!(
            check_account_existence(
                &Action::Delegate(Box::new(signed_delegate_action)),
                &mut None,
                &sender_id,
                &RuntimeConfig::test(),
                TEST_RECEIPT_SHAPE,
            ),
            Err(ActionErrorKind::AccountDoesNotExist { account_id: sender_id.clone() }.into())
        );
    }

    #[test]
    fn test_validate_delegate_action_key_update_nonce() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = &signed_delegate_action.delegate_action.sender_id;
        let sender_pub_key = &signed_delegate_action.delegate_action.public_key;
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        let mut state_update = setup_account(sender_id, sender_pub_key, &access_key);

        // Everything is ok
        let mut result = ActionResult::default();
        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&signed_delegate_action.delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");
        assert!(result.result.is_ok(), "Result error: {:?}", result.result);

        // Must fail, Nonce had been updated by previous step.
        result = ActionResult::default();
        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&signed_delegate_action.delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionInvalidNonce {
                delegate_nonce: signed_delegate_action.delegate_action.nonce,
                ak_nonce: signed_delegate_action.delegate_action.nonce,
            }
            .into())
        );

        // Increment nonce. Must pass.
        result = ActionResult::default();
        let mut delegate_action = signed_delegate_action.delegate_action.clone();
        delegate_action.nonce += 1;
        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");
        assert!(result.result.is_ok(), "Result error: {:?}", result.result);
    }

    #[test]
    fn test_delegate_action_key_does_not_exist() {
        let mut result = ActionResult::default();
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        let mut state_update = setup_account(
            &sender_id,
            &PublicKey::empty(near_crypto::KeyType::ED25519),
            &access_key,
        );

        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&signed_delegate_action.delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::AccessKeyNotFound {
                    account_id: sender_id,
                    public_key: sender_pub_key.into(),
                },
            )
            .into())
        );
    }

    #[test]
    fn test_delegate_action_key_incorrect_nonce() {
        let mut result = ActionResult::default();
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey {
            nonce: signed_delegate_action.delegate_action.nonce,
            permission: AccessKeyPermission::FullAccess,
        };

        let apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&signed_delegate_action.delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionInvalidNonce {
                delegate_nonce: signed_delegate_action.delegate_action.nonce,
                ak_nonce: signed_delegate_action.delegate_action.nonce,
            }
            .into())
        );
    }

    #[test]
    fn test_delegate_action_key_nonce_too_large() {
        let mut result = ActionResult::default();
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();
        let access_key = AccessKey { nonce: 19000000, permission: AccessKeyPermission::FullAccess };

        let apply_state = create_apply_state(1);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&signed_delegate_action.delegate_action).into(),
            &mut result,
        )
        .expect("Expect ok");
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionNonceTooLarge {
                delegate_nonce: signed_delegate_action.delegate_action.nonce,
                upper_bound: 1000000,
            }
            .into())
        );
    }

    fn test_delegate_action_key_permissions(
        access_key: &AccessKey,
        delegate_action: &DelegateAction,
    ) -> ActionResult {
        let mut result = ActionResult::default();
        let sender_id = delegate_action.sender_id.clone();
        let sender_pub_key = delegate_action.public_key.clone();

        let apply_state = create_apply_state(delegate_action.max_block_height);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            delegate_action.into(),
            &mut result,
        )
        .expect("Expect ok");

        result
    }

    #[test]
    fn test_delegate_action_key_permissions_function_call() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey {
            nonce: 19000000,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                receiver_id: signed_delegate_action.delegate_action.receiver_id.to_string(),
                method_names: vec!["test_method".parse().unwrap()],
            }),
        };

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = vec![non_delegate_action(Action::function_call(
            "test_method",
            Vec::new(),
            Gas::from_gas(300),
        ))];
        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);
        assert!(result.result.is_ok(), "Result error {:?}", result.result);
    }

    #[test]
    fn test_delegate_action_key_permissions_incorrect_action() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey {
            nonce: 19000000,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                receiver_id: signed_delegate_action.delegate_action.receiver_id.to_string(),
                method_names: vec!["test_method".parse().unwrap()],
            }),
        };

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions =
            vec![non_delegate_action(Action::CreateAccount(CreateAccountAction {}))];

        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::RequiresFullAccess,
            )
            .into())
        );
    }

    #[test]
    fn test_delegate_action_key_permissions_actions_number() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey {
            nonce: 19000000,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                receiver_id: signed_delegate_action.delegate_action.receiver_id.to_string(),
                method_names: vec!["test_method".parse().unwrap()],
            }),
        };

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = vec![
            non_delegate_action(Action::function_call(
                "test_method",
                Vec::new(),
                Gas::from_gas(300),
            )),
            non_delegate_action(Action::function_call(
                "test_method",
                Vec::new(),
                Gas::from_gas(300),
            )),
        ];

        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::RequiresFullAccess,
            )
            .into())
        );
    }

    #[test]
    fn test_delegate_action_key_permissions_function_call_deposit() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey {
            nonce: 19000000,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                receiver_id: signed_delegate_action.delegate_action.receiver_id.to_string(),
                method_names: Vec::new(),
            }),
        };

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = vec![non_delegate_action(Action::function_call_with_deposit(
            "test_method",
            Vec::new(),
            Gas::from_gas(300),
            Balance::from_yoctonear(1),
        ))];

        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::DepositWithFunctionCall,
            )
            .into())
        );
    }

    /// Build a delegate action that triggers both DepositWithFunctionCall
    /// (deposit > 0) and ReceiverMismatch (receiver differs from the function
    /// call permission).
    fn deposit_with_function_call_and_receiver_mismatch(
        protocol_version: ProtocolVersion,
    ) -> ActionResult {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let sender_id = signed_delegate_action.delegate_action.sender_id.clone();
        let sender_pub_key = signed_delegate_action.delegate_action.public_key.clone();

        let initial_nonce: u64 = 19_000_000;
        let access_key = AccessKey {
            nonce: initial_nonce,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                // Use a different receiver than the delegate action to trigger
                // ReceiverMismatch after DepositWithFunctionCall.
                receiver_id: "other.test.near".to_string(),
                method_names: Vec::new(),
            }),
        };

        let mut apply_state =
            create_apply_state(signed_delegate_action.delegate_action.max_block_height);
        apply_state.current_protocol_version = protocol_version;
        let mut state_update = setup_account(&sender_id, &sender_pub_key, &access_key);

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.nonce = initial_nonce + 1;
        delegate_action.actions = vec![non_delegate_action(Action::function_call_with_deposit(
            "any_method",
            Vec::new(),
            Gas::from_gas(300),
            Balance::from_yoctonear(1),
        ))];

        let mut result = ActionResult::default();
        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&delegate_action).into(),
            &mut result,
        )
        .expect("validate_delegate_action_key must not return a RuntimeError");

        result
    }

    #[test]
    fn test_delegate_deposit_with_function_call_reports_deposit_error() {
        let result = deposit_with_function_call_and_receiver_mismatch(PROTOCOL_VERSION);

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::DepositWithFunctionCall,
            )
            .into()),
        );
    }

    #[test]
    fn test_delegate_action_key_permissions_receiver_id() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey {
            nonce: 19000000,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                receiver_id: "another.near".parse().unwrap(),
                method_names: Vec::new(),
            }),
        };

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = vec![non_delegate_action(Action::function_call(
            "test_method",
            Vec::new(),
            Gas::from_gas(300),
        ))];

        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::ReceiverMismatch {
                    tx_receiver: delegate_action.receiver_id,
                    ak_receiver: "another.near".parse().unwrap(),
                },
            )
            .into())
        );
    }

    #[test]
    fn test_delegate_action_key_permissions_method() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey {
            nonce: 19000000,
            permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: None,
                receiver_id: signed_delegate_action.delegate_action.receiver_id.to_string(),
                method_names: vec!["another_method".parse().unwrap()],
            }),
        };

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = vec![non_delegate_action(Action::function_call(
            "test_method",
            Vec::new(),
            Gas::from_gas(300),
        ))];

        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);

        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::MethodNameMismatch {
                    method_name: "test_method".parse().unwrap(),
                },
            )
            .into())
        );
    }

    #[test]
    fn test_delegate_action_gas_key_function_call_rejected() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey::gas_key_function_call(
            TEST_GAS_KEY_NUM_NONCES,
            FunctionCallPermission {
                allowance: None,
                receiver_id: signed_delegate_action.delegate_action.receiver_id.to_string(),
                method_names: vec!["test_method".parse().unwrap()],
            },
        );

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = vec![non_delegate_action(Action::function_call(
            "test_method",
            Vec::new(),
            Gas::from_gas(300),
        ))];
        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::DelegateActionRequiresNonGasKey,
            )
            .into())
        );
    }

    #[test]
    fn test_delegate_action_gas_key_full_access_rejected() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey::gas_key_full_access(TEST_GAS_KEY_NUM_NONCES);

        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions =
            vec![non_delegate_action(Action::CreateAccount(CreateAccountAction {}))];
        let result = test_delegate_action_key_permissions(&access_key, &delegate_action);
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::DelegateActionRequiresNonGasKey,
            )
            .into())
        );
    }

    // Validates a delegate action with a gas key nonce index, returning the
    // result and the state so the test can inspect the gas key nonce.
    fn validate_gas_key_delegate(
        access_key: &AccessKey,
        delegate_action: &DelegateAction,
        nonce_index: NonceIndex,
    ) -> (ActionResult, TrieUpdate) {
        let sender_id = delegate_action.sender_id.clone();
        let sender_pub_key = delegate_action.public_key.clone();
        let apply_state = create_apply_state(delegate_action.max_block_height);
        let mut state_update = setup_account(&sender_id, &sender_pub_key, access_key);

        // Real gas keys seed every nonce row at creation; mirror that so
        // validation reads an existing row rather than treating it as missing.
        // Seed below the action's nonce so the action remains valid.
        if let Some(gas_key_info) = access_key.gas_key_info() {
            for index in 0..gas_key_info.num_nonces {
                set_gas_key_nonce(
                    &mut state_update,
                    sender_id.clone(),
                    sender_pub_key.clone(),
                    index,
                    delegate_action.nonce - 1,
                );
            }
        }

        let delegate_action_v2 = DelegateActionV2 {
            sender_id,
            receiver_id: delegate_action.receiver_id.clone(),
            actions: delegate_action.actions.clone(),
            nonce: TransactionNonce::from_nonce_and_index(delegate_action.nonce, nonce_index),
            max_block_height: delegate_action.max_block_height,
            public_key: sender_pub_key,
        };
        let mut result = ActionResult::default();
        validate_delegate_action_key(
            &mut state_update,
            &apply_state,
            (&delegate_action_v2).into(),
            &mut result,
        )
        .expect("Expect ok");
        (result, state_update)
    }

    #[test]
    fn test_gas_key_delegate_action_full_access_advances_nonce() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey::gas_key_full_access(TEST_GAS_KEY_NUM_NONCES);
        let delegate_action = signed_delegate_action.delegate_action;
        let nonce_index = 0;

        let (result, state_update) =
            validate_gas_key_delegate(&access_key, &delegate_action, nonce_index);
        assert!(result.result.is_ok(), "result error: {:?}", result.result);

        let stored = get_gas_key_nonce(
            &state_update,
            &delegate_action.sender_id,
            &delegate_action.public_key,
            nonce_index,
        )
        .unwrap();
        assert_eq!(stored, Some(delegate_action.nonce));
    }

    #[test]
    fn test_gas_key_delegate_action_requires_gas_key() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey::full_access();
        let delegate_action = signed_delegate_action.delegate_action;
        let nonce_index = 0;

        let (result, _) = validate_gas_key_delegate(&access_key, &delegate_action, nonce_index);
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::DelegateActionRequiresGasKey,
            )
            .into())
        );
    }

    #[test]
    fn test_gas_key_delegate_action_invalid_nonce_index() {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey::gas_key_full_access(TEST_GAS_KEY_NUM_NONCES);
        let delegate_action = signed_delegate_action.delegate_action;
        let nonce_index = TEST_GAS_KEY_NUM_NONCES; // invalid

        let (result, _) = validate_gas_key_delegate(&access_key, &delegate_action, nonce_index);
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionInvalidNonceIndex {
                nonce_index,
                num_nonces: TEST_GAS_KEY_NUM_NONCES,
            }
            .into())
        );
    }

    // A gas key delegate action with `GasKeyFunctionCall` permission runs the
    // same function call restrictions as a regular function call access key.
    fn gas_key_function_call_delegate_result(
        permission: FunctionCallPermission,
        actions: Vec<NonDelegateAction>,
    ) -> ActionResult {
        let (_, signed_delegate_action) = create_delegate_action_receipt();
        let access_key = AccessKey::gas_key_function_call(TEST_GAS_KEY_NUM_NONCES, permission);
        let mut delegate_action = signed_delegate_action.delegate_action;
        delegate_action.actions = actions;
        let nonce_index = 0;
        validate_gas_key_delegate(&access_key, &delegate_action, nonce_index).0
    }

    fn function_call_action(method_name: &str, deposit: Balance) -> NonDelegateAction {
        non_delegate_action(Action::function_call_with_deposit(
            method_name,
            Vec::new(),
            Gas::from_gas(300),
            deposit,
        ))
    }

    fn function_call_permission(
        receiver_id: &str,
        method_names: Vec<String>,
    ) -> FunctionCallPermission {
        FunctionCallPermission {
            allowance: None,
            receiver_id: receiver_id.to_string(),
            method_names,
        }
    }

    #[test]
    fn test_gas_key_delegate_function_call_ok() {
        let result = gas_key_function_call_delegate_result(
            function_call_permission("token.test.near", vec!["test_method".to_string()]),
            vec![function_call_action("test_method", Balance::ZERO)],
        );
        assert!(result.result.is_ok(), "result error: {:?}", result.result);
    }

    #[test]
    fn test_gas_key_delegate_function_call_incorrect_action() {
        let result = gas_key_function_call_delegate_result(
            function_call_permission("token.test.near", vec!["test_method".to_string()]),
            vec![non_delegate_action(Action::CreateAccount(CreateAccountAction {}))],
        );
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::RequiresFullAccess,
            )
            .into())
        );
    }

    #[test]
    fn test_gas_key_delegate_function_call_actions_number() {
        let result = gas_key_function_call_delegate_result(
            function_call_permission("token.test.near", vec!["test_method".to_string()]),
            vec![
                function_call_action("test_method", Balance::ZERO),
                function_call_action("test_method", Balance::ZERO),
            ],
        );
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::RequiresFullAccess,
            )
            .into())
        );
    }

    #[test]
    fn test_gas_key_delegate_function_call_deposit() {
        let result = gas_key_function_call_delegate_result(
            function_call_permission("token.test.near", Vec::new()),
            vec![function_call_action("test_method", Balance::from_yoctonear(1))],
        );
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::DepositWithFunctionCall,
            )
            .into())
        );
    }

    #[test]
    fn test_gas_key_delegate_function_call_receiver_id() {
        let result = gas_key_function_call_delegate_result(
            function_call_permission("another.near", Vec::new()),
            vec![function_call_action("test_method", Balance::ZERO)],
        );
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::ReceiverMismatch {
                    tx_receiver: "token.test.near".parse().unwrap(),
                    ak_receiver: "another.near".parse().unwrap(),
                },
            )
            .into())
        );
    }

    #[test]
    fn test_gas_key_delegate_function_call_method() {
        let result = gas_key_function_call_delegate_result(
            function_call_permission("token.test.near", vec!["another_method".to_string()]),
            vec![function_call_action("test_method", Balance::ZERO)],
        );
        assert_eq!(
            result.result,
            Err(ActionErrorKind::DelegateActionAccessKeyError(
                InvalidAccessKeyError::MethodNameMismatch {
                    method_name: "test_method".parse().unwrap(),
                },
            )
            .into())
        );
    }

    fn account_id() -> AccountId {
        // cspell:disable-next-line
        "0u4bwt6zbknvvcyzmfnfhitcfzatxtthkbzdcm4zwezyf7zwe6pnc4c".parse().unwrap()
    }

    fn public_key() -> PublicKey {
        PublicKey::empty(KeyType::ED25519)
    }

    fn signed_delegate_action() -> SignedDelegateAction {
        SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: account_id(),
                receiver_id: account_id(),
                actions: vec![
                    NonDelegateAction::try_from(Action::Transfer(TransferAction {
                        deposit: Balance::from_yoctonear(1),
                    }))
                    .unwrap(),
                ],
                nonce: 1,
                max_block_height: 1000,
                public_key: public_key(),
            },
            signature: Signature::empty(KeyType::ED25519),
        }
    }

    /// Every action that needs a set-up account, i.e. the arm of
    /// `check_account_existence` that rejects a missing one.
    fn actions_requiring_an_account() -> Vec<Action> {
        vec![
            Action::DeployContract(DeployContractAction { code: vec![] }),
            Action::function_call("foo", vec![], Gas::from_teragas(1)),
            Action::stake(Balance::from_yoctonear(1), public_key()),
            Action::AddKey(Box::new(AddKeyAction {
                public_key: public_key(),
                access_key: AccessKey::full_access(),
            })),
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: public_key() })),
            Action::DeleteAccount(DeleteAccountAction {
                beneficiary_id: "bob.near".parse().unwrap(),
            }),
            Action::DeployGlobalContract(DeployGlobalContractAction {
                code: vec![].into(),
                deploy_mode: GlobalContractDeployMode::CodeHash,
            }),
            Action::UseGlobalContract(Box::new(UseGlobalContractAction {
                contract_identifier: GlobalContractIdentifier::CodeHash(CryptoHash::default()),
            })),
            Action::TransferToGasKey(Box::new(TransferToGasKeyAction {
                public_key: public_key(),
                deposit: Balance::from_yoctonear(1),
            })),
            Action::WithdrawFromGasKey(Box::new(WithdrawFromGasKeyAction {
                public_key: public_key(),
                amount: Balance::from_yoctonear(1),
            })),
            // Meta-transactions: a delegate whose sender is an uninitialized
            // account is stopped here, before `validate_delegate_action_key`
            // would look for a key it does not have. Gasless self-init through a
            // delegate is an explicit non-goal, so this pins it shut.
            Action::Delegate(Box::new(signed_delegate_action())),
            Action::DelegateV2(Box::new(VersionedSignedDelegateAction {
                delegate_action: VersionedDelegateActionPayload::V2(DelegateActionV2 {
                    sender_id: account_id(),
                    receiver_id: account_id(),
                    actions: vec![],
                    nonce: TransactionNonce::from_nonce(1),
                    max_block_height: 1000,
                    public_key: public_key(),
                }),
                signature: Signature::empty(KeyType::ED25519),
            })),
        ]
    }

    /// An uninitialized account has no access keys, code or data, so for
    /// anything but its own state init and a transfer it is as good as absent.
    #[test]
    fn uninitialized_account_rejects_actions_needing_state() {
        let account_id = account_id();
        let config = RuntimeConfig::test();
        let uninitialized =
            Some(Account::new_uninitialized(Balance::from_near(1), 100, TEST_BOOTSTRAP_NONCE));
        let expected: Result<(), ActionError> =
            Err(ActionErrorKind::AccountNotInitialized { account_id: account_id.clone() }.into());

        for action in actions_requiring_an_account() {
            assert_eq!(
                check_account_existence(
                    &action,
                    &uninitialized,
                    &account_id,
                    &config,
                    TEST_RECEIPT_SHAPE
                ),
                expected,
                "expected rejection for {action:?}",
            );
        }
    }

    /// The same actions are fine once the state is installed. Guards against the
    /// check rejecting more than the uninitialized case.
    #[test]
    fn initialized_account_accepts_actions_needing_state() {
        let account_id = account_id();
        let config = RuntimeConfig::test();
        let initialized =
            Some(Account::new(Balance::from_near(1), Balance::ZERO, AccountContract::None, 100));

        for action in actions_requiring_an_account() {
            assert_eq!(
                check_account_existence(
                    &action,
                    &initialized,
                    &account_id,
                    &config,
                    TEST_RECEIPT_SHAPE
                ),
                Ok(()),
                "expected acceptance for {action:?}",
            );
        }
    }

    /// A missing account still reports `AccountDoesNotExist`, so the new variant
    /// does not swallow the pre-existing case.
    #[test]
    fn missing_account_still_reports_does_not_exist() {
        let account_id = account_id();
        let config = RuntimeConfig::test();

        for action in actions_requiring_an_account() {
            assert_eq!(
                check_account_existence(&action, &None, &account_id, &config, TEST_RECEIPT_SHAPE),
                Err(ActionErrorKind::AccountDoesNotExist { account_id: account_id.clone() }.into()),
                "expected AccountDoesNotExist for {action:?}",
            );
        }
    }

    /// The actions an uninitialized account must still accept: the state init that
    /// sets it up, and a transfer that funds it further. A deterministic state init
    /// passes the check too, but its receiver is pinned to a `0s` id, so it cannot
    /// reach an uninitialized account.
    #[test]
    fn uninitialized_account_accepts_state_init_and_transfer() {
        let account_id = account_id();
        let config = RuntimeConfig::test();
        let uninitialized =
            Some(Account::new_uninitialized(Balance::from_near(1), 100, TEST_BOOTSTRAP_NONCE));

        let state_init = Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: RawStateInit(vec![]),
            deposit: Balance::ZERO,
        }));
        let transfer = Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) });

        for action in [state_init, transfer] {
            assert_eq!(
                check_account_existence(
                    &action,
                    &uninitialized,
                    &account_id,
                    &config,
                    TEST_RECEIPT_SHAPE
                ),
                Ok(()),
                "expected acceptance for {action:?}",
            );
        }

        // Creating it again is still the pre-existing "already exists", not the new error.
        assert_eq!(
            check_account_existence(
                &Action::CreateAccount(CreateAccountAction {}),
                &uninitialized,
                &account_id,
                &config,
                TEST_RECEIPT_SHAPE,
            ),
            Err(ActionErrorKind::AccountAlreadyExists { account_id }.into())
        );
    }

    /// Applies a universal state init carrying `deposit` to an initialized account that lacks
    /// balance for its storage staking, under `protocol_version`.
    fn apply_repeated_universal_state_init(
        protocol_version: ProtocolVersion,
        receipt: &Receipt,
        deposit: Balance,
    ) -> (Account, ActionResult) {
        let mut apply_state = create_apply_state(1);
        apply_state.current_protocol_version = protocol_version;
        let tries = TestTriesBuilder::new().build();
        let mut state_update =
            tries.new_trie_update(ShardUId::single_shard(), CryptoHash::default());
        let balance = Balance::from_yoctonear(1);
        let mut account =
            Some(Account::new(balance, Balance::ZERO, AccountContract::None, 1_000_000));
        let missing =
            match check_storage_stake(account.as_ref().unwrap(), balance, &apply_state.config) {
                Err(StorageStakingError::LackBalanceForStorageStaking(missing)) => missing,
                _ => panic!("the account must lack balance for storage staking"),
            };
        assert!(missing > deposit, "the deposit must not cover the missing storage stake");
        let action = UniversalStateInitAction { state_init: RawStateInit(vec![]), deposit };
        let mut result = ActionResult::default();

        action_universal_state_init(
            &mut state_update,
            &apply_state,
            &mut account,
            &account_id(),
            receipt,
            &action,
            &mut result,
        )
        .unwrap();
        (account.unwrap(), result)
    }

    /// A state init on an already initialized account refunds the whole deposit,
    /// even when the account lacks balance for its storage staking. The deposit
    /// only covers storage staking for the action that initializes the account.
    #[test]
    fn repeated_universal_state_init_refunds_whole_deposit() {
        let receipt = Receipt::new_balance_refund(
            &"refund.near".parse().unwrap(),
            Balance::ZERO,
            PROTOCOL_VERSION,
        );
        let deposit = Balance::from_near(1);
        let protocol_version =
            ProtocolFeature::RefundRepeatedUniversalStateInitDeposit.protocol_version();
        let (account, result) =
            apply_repeated_universal_state_init(protocol_version, &receipt, deposit);

        assert!(result.result.is_ok());
        assert_eq!(
            account.amount(),
            Balance::from_yoctonear(1),
            "the account must not be topped up"
        );
        assert_eq!(
            result.new_receipts,
            vec![Receipt::new_balance_refund(
                receipt.balance_refund_receiver(),
                deposit,
                protocol_version
            )]
        );
    }

    /// Before the refund feature, the deposit of a repeated state init still settles the
    /// storage stake, so a deposit short of the missing stake fails the action.
    #[test]
    fn repeated_universal_state_init_settles_storage_before_refund_feature() {
        let receipt = Receipt::new_balance_refund(
            &"refund.near".parse().unwrap(),
            Balance::ZERO,
            PROTOCOL_VERSION,
        );
        let (account, result) = apply_repeated_universal_state_init(
            ProtocolFeature::RefundRepeatedUniversalStateInitDeposit.protocol_version() - 1,
            &receipt,
            Balance::from_near(1),
        );

        assert!(matches!(
            result.result,
            Err(ActionError { kind: ActionErrorKind::LackBalanceForState { .. }, .. })
        ));
        assert_eq!(account.amount(), Balance::from_yoctonear(1));
        assert!(result.new_receipts.is_empty());
    }

    fn config_with(universal_accounts: bool) -> RuntimeConfig {
        let mut config = RuntimeConfig::test();
        let wasm_config = Arc::make_mut(&mut config.wasm_config);
        wasm_config.universal_accounts = universal_accounts;
        config
    }

    /// `get_account_type` decides which rules an id is judged by, so every kind
    /// and every flag that gates one is pinned here. Reading as `NamedAccount`
    /// while the flag is off is the whole point: it is what stops a kind from
    /// coming into being before the protocol version that introduces it.
    #[test]
    fn test_get_account_type_follows_the_config_flags() {
        let named: AccountId = "alice.near".parse().unwrap();
        let near_implicit: AccountId = "ab".repeat(32).parse().unwrap();
        let eth: AccountId = format!("0x{}", "ab".repeat(20)).parse().unwrap();
        let deterministic: AccountId = format!("0s{}", "ab".repeat(20)).parse().unwrap();
        let universal = encode_universal_account_id(&[0x33; 32]);

        let cases = [
            (&named, false, AccountType::NamedAccount),
            (&named, true, AccountType::NamedAccount),
            // These kinds are enabled in every supported protocol version and have
            // no flag of their own.
            (&near_implicit, false, AccountType::NearImplicitAccount),
            (&near_implicit, true, AccountType::NearImplicitAccount),
            (&eth, false, AccountType::EthImplicitAccount),
            (&eth, true, AccountType::EthImplicitAccount),
            (&deterministic, false, AccountType::NearDeterministicAccount),
            (&deterministic, true, AccountType::NearDeterministicAccount),
            (&universal, true, AccountType::UniversalAccount),
            (&universal, false, AccountType::NamedAccount),
        ];

        for (account_id, universal_accounts, expected) in cases {
            let config = config_with(universal_accounts);
            assert_eq!(
                get_account_type(account_id, &config),
                expected,
                "{account_id} with universal_accounts={universal_accounts}"
            );
        }
    }

    /// The transfer arm has to judge a `0u` id by the config-aware type, not the
    /// raw one: with the flag off the id reads as a named account and a transfer
    /// creates nothing. Reading it raw would instead admit the transfer and hand
    /// it to `action_implicit_account_creation_transfer`, whose `must be implicit`
    /// panic is unreachable only because of this check.
    #[test]
    fn transfer_to_missing_universal_account_follows_the_flag() {
        let account_id = encode_universal_account_id(&[0x33; 32]);
        let transfer = Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) });
        let alone = ReceiptShape { is_refund: false, is_the_only_action: true };

        assert_eq!(
            check_account_existence(&transfer, &None, &account_id, &config_with(false), alone),
            Err(ActionErrorKind::AccountDoesNotExist { account_id: account_id.clone() }.into())
        );
        assert_eq!(
            check_account_existence(&transfer, &None, &account_id, &config_with(true), alone),
            Ok(())
        );
    }

    /// Every path through `implicit_creation_allowed`: a refund creates nothing
    /// whatever it is addressed to, a named id is never created by a transfer,
    /// the three older implicit kinds need the transfer to be the whole receipt,
    /// and a `0u` id is the one exception to that.
    #[test]
    fn test_implicit_creation_allowed() {
        const ALL: [AccountType; 5] = [
            AccountType::NamedAccount,
            AccountType::NearImplicitAccount,
            AccountType::EthImplicitAccount,
            AccountType::NearDeterministicAccount,
            AccountType::UniversalAccount,
        ];
        let alone = ReceiptShape { is_refund: false, is_the_only_action: true };
        let batched = ReceiptShape { is_refund: false, is_the_only_action: false };
        let refund = ReceiptShape { is_refund: true, is_the_only_action: true };

        // Refunds are free, and account deletion with a beneficiary makes one, so
        // no kind may be created by one however lonely the transfer is.
        for account_type in ALL {
            assert!(
                !implicit_creation_allowed(account_type, refund),
                "{account_type:?} must not be created by a refund"
            );
        }

        // A name has to be claimed by whoever is entitled to it.
        assert!(!implicit_creation_allowed(AccountType::NamedAccount, alone));
        assert!(!implicit_creation_allowed(AccountType::NamedAccount, batched));

        // These are usable the moment they exist, so a batch could take one over.
        for account_type in [
            AccountType::NearImplicitAccount,
            AccountType::EthImplicitAccount,
            AccountType::NearDeterministicAccount,
        ] {
            assert!(
                implicit_creation_allowed(account_type, alone),
                "{account_type:?} must be created by a transfer of its own"
            );
            assert!(
                !implicit_creation_allowed(account_type, batched),
                "{account_type:?} must not be created by a batched transfer"
            );
        }

        // A `0u` id commits to its own state init, so a batch cannot take it over.
        assert!(implicit_creation_allowed(AccountType::UniversalAccount, alone));
        assert!(implicit_creation_allowed(AccountType::UniversalAccount, batched));
    }

    fn stake_ed25519_key() -> near_crypto::ED25519PublicKey {
        match PublicKey::from_seed(KeyType::ED25519, "stake") {
            PublicKey::ED25519(key) => key,
            _ => unreachable!(),
        }
    }

    /// The first protocol version with hybrid staking keys.
    fn hybrid_keys_version() -> ProtocolVersion {
        ProtocolFeature::PostQuantumCheckpoints.protocol_version()
    }

    fn run_action_stake(public_key: StakingKey) -> (Result<(), RuntimeError>, ActionResult) {
        let epoch_info_provider = near_primitives::test_utils::MockEpochInfoProvider::default();
        let (res, result, _) = run_action_stake_on(
            Balance::from_near(1),
            Balance::ZERO,
            &[],
            public_key,
            &epoch_info_provider,
            hybrid_keys_version(),
        );
        (res, result)
    }

    /// Runs a stake action of `alice.near`, who has 10 NEAR and `locked` locked, after the chunk
    /// before proposed `prev_validator_proposals`.
    fn run_action_stake_on(
        stake: Balance,
        locked: Balance,
        prev_validator_proposals: &[ValidatorStake],
        public_key: StakingKey,
        epoch_info_provider: &dyn EpochInfoProvider,
        protocol_version: ProtocolVersion,
    ) -> (Result<(), RuntimeError>, ActionResult, Account) {
        let account_id: AccountId = "alice.near".parse().unwrap();
        let mut account = near_primitives::test_utils::account_new(
            Balance::from_near(10),
            near_primitives::hash::CryptoHash::default(),
        );
        account.set_locked(locked).unwrap();
        let mut result = ActionResult::default();
        let res = action_stake(
            &mut account,
            &mut result,
            &account_id,
            &StakeAction { stake, public_key },
            &near_primitives::hash::CryptoHash::default(),
            prev_validator_proposals,
            epoch_info_provider,
            protocol_version,
        );
        (res, result, account)
    }

    fn hybrid_stakers_provider() -> near_primitives::test_utils::MockEpochInfoProvider {
        let mut provider = near_primitives::test_utils::MockEpochInfoProvider::default();
        provider.hybrid_stakers.insert("alice.near".parse().unwrap());
        provider
    }

    /// A hybrid key proposes its Ed25519 key together with the hash.
    #[test]
    fn test_action_stake_hybrid_key_proposes_both_parts() {
        let ed25519 = stake_ed25519_key();
        let pq_key_hash = near_crypto::MlDsa65PublicKeyHandle([3; 32]);
        let hybrid = StakingKey::Hybrid { ed25519: ed25519.clone(), pq_hash: pq_key_hash };
        let (res, result) = run_action_stake(hybrid);
        res.unwrap();
        assert_eq!(
            result.validator_proposals,
            vec![ValidatorStake::new_v2(
                "alice.near".parse().unwrap(),
                PublicKey::ED25519(ed25519),
                pq_key_hash,
                Balance::from_near(1)
            )]
        );
    }

    /// An Ed25519 key proposes a plain validator without a hash.
    #[test]
    fn test_action_stake_ed25519_key_proposes_the_key() {
        let ed25519 = stake_ed25519_key();
        let (res, result) = run_action_stake(StakingKey::Ed25519(ed25519.clone()));
        res.unwrap();
        assert!(result.validator_proposals.iter().all(|p| p.pq_key_hash().is_none()));
        assert_eq!(
            result.validator_proposals,
            vec![ValidatorStake::new(
                "alice.near".parse().unwrap(),
                PublicKey::ED25519(ed25519),
                Balance::from_near(1)
            )]
        );
    }

    /// Action validation lets no such key through, so this is a broken invariant.
    #[test]
    fn test_action_stake_unsupported_key_is_an_error() {
        let key = PublicKey::from_seed(KeyType::MLDSA65, "stake");
        let (res, result) = run_action_stake(StakingKey::from(key));
        assert!(matches!(res, Err(RuntimeError::ExecutionInvariantBroken(_))), "{res:?}");
        assert!(result.validator_proposals.is_empty());
    }

    /// An account that stakes with a hybrid key cannot stake, or unstake, with an Ed25519 key.
    #[test]
    fn test_action_stake_ed25519_key_downgrading_a_hybrid_staker_is_refused() {
        let provider = hybrid_stakers_provider();
        // Staking 1 NEAR from nothing, and unstaking from 1 NEAR.
        let cases =
            [(Balance::from_near(1), Balance::ZERO), (Balance::ZERO, Balance::from_near(1))];
        for (stake, locked) in cases {
            let key = StakingKey::Ed25519(stake_ed25519_key());
            let (res, result, account) =
                run_action_stake_on(stake, locked, &[], key, &provider, hybrid_keys_version());
            res.unwrap();
            let expected = ActionErrorKind::HybridStakingKeyDowngrade {
                account_id: "alice.near".parse().unwrap(),
            };
            assert_eq!(result.result, Err(expected.into()), "stake {stake}, locked {locked}");
            assert!(result.validator_proposals.is_empty());
            assert_eq!(account.locked(), locked);
            assert_eq!(account.amount(), Balance::from_near(10));
        }
    }

    /// Failures that need no epoch data come first, so they never pay for the lookup.
    #[test]
    fn test_action_stake_cheap_failures_skip_the_hybrid_key_lookup() {
        let provider = near_primitives::test_utils::MockEpochInfoProvider {
            fail_hybrid_key_lookup: true,
            ..Default::default()
        };
        let key = || StakingKey::Ed25519(stake_ed25519_key());
        let version = hybrid_keys_version();
        let too_much = Balance::from_near(100);

        let (res, result, _) =
            run_action_stake_on(too_much, Balance::ZERO, &[], key(), &provider, version);
        res.unwrap();
        let kind = result.result.unwrap_err().kind;
        assert!(matches!(kind, ActionErrorKind::TriesToStake { .. }), "{kind:?}");

        let (res, result, _) =
            run_action_stake_on(Balance::ZERO, Balance::ZERO, &[], key(), &provider, version);
        res.unwrap();
        let kind = result.result.unwrap_err().kind;
        assert!(matches!(kind, ActionErrorKind::TriesToUnstake { .. }), "{kind:?}");
    }

    fn proposal_of(account_id: &str, pq_hash: Option<u8>) -> ValidatorStake {
        let account_id: AccountId = account_id.parse().unwrap();
        let key = PublicKey::ED25519(stake_ed25519_key());
        let stake = Balance::from_near(1);
        match pq_hash {
            Some(byte) => ValidatorStake::new_v2(
                account_id,
                key,
                near_crypto::MlDsa65PublicKeyHandle([byte; 32]),
                stake,
            ),
            None => ValidatorStake::new(account_id, key, stake),
        }
    }

    /// The stats of the parent block do not hold the proposals of the previous chunk yet, but
    /// they are newer, so they decide first, and without a lookup.
    #[test]
    fn test_action_stake_ed25519_key_after_a_hybrid_proposal_of_the_previous_chunk_is_refused() {
        let provider = near_primitives::test_utils::MockEpochInfoProvider {
            fail_hybrid_key_lookup: true,
            ..Default::default()
        };
        let prev_proposals = [proposal_of("alice.near", Some(3))];
        let key = StakingKey::Ed25519(stake_ed25519_key());
        let (res, result, _) = run_action_stake_on(
            Balance::from_near(1),
            Balance::ZERO,
            &prev_proposals,
            key,
            &provider,
            hybrid_keys_version(),
        );
        res.unwrap();
        let expected = ActionErrorKind::HybridStakingKeyDowngrade {
            account_id: "alice.near".parse().unwrap(),
        };
        assert_eq!(result.result, Err(expected.into()));
        assert!(result.validator_proposals.is_empty());
    }

    /// Only the proposals of the account count, and the latest of them decides. A list has two
    /// proposals of an account only with SPICE, at an epoch boundary, where it joins the
    /// uncertified chunks, oldest first.
    #[test]
    fn test_action_stake_ed25519_key_follows_the_latest_proposal_of_the_account() {
        let provider = near_primitives::test_utils::MockEpochInfoProvider::default();
        let run = |prev_validator_proposals: &[ValidatorStake]| {
            let key = StakingKey::Ed25519(stake_ed25519_key());
            let (res, result, _) = run_action_stake_on(
                Balance::from_near(1),
                Balance::ZERO,
                prev_validator_proposals,
                key,
                &provider,
                hybrid_keys_version(),
            );
            res.unwrap();
            result
        };
        let refused = ActionErrorKind::HybridStakingKeyDowngrade {
            account_id: "alice.near".parse().unwrap(),
        };

        let result = run(&[proposal_of("bob.near", Some(3))]);
        assert!(result.result.is_ok(), "{:?}", result.result);

        let result = run(&[proposal_of("alice.near", None), proposal_of("alice.near", Some(3))]);
        assert_eq!(result.result, Err(refused.into()));

        let result = run(&[proposal_of("alice.near", Some(3)), proposal_of("alice.near", None)]);
        assert!(result.result.is_ok(), "{:?}", result.result);
        assert_eq!(result.validator_proposals.len(), 1);
    }

    /// A hybrid staker can stay on a hybrid key.
    #[test]
    fn test_action_stake_hybrid_key_by_a_hybrid_staker_is_accepted() {
        let key = StakingKey::Hybrid {
            ed25519: stake_ed25519_key(),
            pq_hash: near_crypto::MlDsa65PublicKeyHandle([3; 32]),
        };
        let provider = hybrid_stakers_provider();
        let (res, result, _) = run_action_stake_on(
            Balance::from_near(1),
            Balance::ZERO,
            &[],
            key,
            &provider,
            hybrid_keys_version(),
        );
        res.unwrap();
        assert!(result.result.is_ok(), "{:?}", result.result);
        assert_eq!(result.validator_proposals.len(), 1);
    }

    /// The check does not apply before hybrid keys are enabled, and the lookup is not even made,
    /// so replaying old blocks never needs the stats it reads.
    #[test]
    fn test_action_stake_ed25519_key_by_a_hybrid_staker_before_the_feature() {
        let provider = near_primitives::test_utils::MockEpochInfoProvider {
            fail_hybrid_key_lookup: true,
            ..hybrid_stakers_provider()
        };
        let key = StakingKey::Ed25519(stake_ed25519_key());
        let (res, result, _) = run_action_stake_on(
            Balance::from_near(1),
            Balance::ZERO,
            &[],
            key,
            &provider,
            hybrid_keys_version() - 1,
        );
        res.unwrap();
        assert!(result.result.is_ok(), "{:?}", result.result);
        assert_eq!(result.validator_proposals.len(), 1);
    }

    /// A failing lookup aborts the apply, as a failing `minimum_stake` does.
    #[test]
    fn test_action_stake_hybrid_key_lookup_error_is_a_runtime_error() {
        let provider = near_primitives::test_utils::MockEpochInfoProvider {
            fail_hybrid_key_lookup: true,
            ..Default::default()
        };
        let key = StakingKey::Ed25519(stake_ed25519_key());
        let (res, result, account) = run_action_stake_on(
            Balance::from_near(1),
            Balance::ZERO,
            &[],
            key,
            &provider,
            hybrid_keys_version(),
        );
        assert!(matches!(res, Err(RuntimeError::ValidatorError(_))), "{res:?}");
        assert!(result.validator_proposals.is_empty());
        assert_eq!(account.locked(), Balance::ZERO);
    }
}
