use crate::config::total_prepaid_gas;
use crate::verifier::ValidateReceiptMode;
use near_crypto::StakingKey;
use near_crypto::key_conversion::is_valid_ed25519_staking_key;
use near_primitives::account::AccessKeyPermission;
use near_primitives::action::delegate::VersionedDelegateActionRef;
use near_primitives::action::{
    AddKeyAction, DeployGlobalContractAction, DeterministicStateInitAction,
    GlobalContractIdentifier, StateInitCounts, UseGlobalContractAction,
};
use near_primitives::errors::ActionsValidationError;
use near_primitives::transaction::{
    Action, DeleteAccountAction, DeployContractAction, FunctionCallAction, StakeAction,
};
use near_primitives::types::{AccountId, Balance, Gas};
use near_primitives::universal_state_init::{DecodeMode, RawStateInit, UniversalStateInit};
use near_primitives::utils::{derive_near_deterministic_account_id, derive_universal_account_id};
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_primitives_core::account::id::AccountType;
use near_vm_runner::logic::LimitConfig;

/// Validates that the number of deploy actions in the given list of actions doesn't exceed the limit.
fn validate_number_of_deploy_actions(
    actions: &[Action],
    max_deploy_actions_per_receipt: u64,
) -> Result<(), ActionsValidationError> {
    let deploy_actions_count = actions
        .iter()
        .filter(|a| matches!(a, Action::DeployContract(_) | Action::DeployGlobalContract(_)))
        .count() as u64;
    if deploy_actions_count > max_deploy_actions_per_receipt {
        Err(ActionsValidationError::TotalNumberOfDeployActionsExceeded {
            number_of_deploy_actions: deploy_actions_count,
            limit: max_deploy_actions_per_receipt,
        })
    } else {
        Ok(())
    }
}

/// Bound what the state-init actions in one receipt commit to, in total. Each
/// entry and each committed key adds to the receipt's congestion gas, and each
/// key is charged at the `add_full_access_key` *send* rate on top, burnt when the
/// transaction is converted.
///
/// Both bounds are on the receipt total and not per action, because a receipt can
/// carry many byte-identical copies of a state init, making a per-action bound
/// ineffective. They are checked together so they cannot drift apart.
fn validate_state_init_counts(
    actions: &[Action],
    limit_config: &LimitConfig,
) -> Result<(), ActionsValidationError> {
    let counts = actions
        .iter()
        .map(Action::state_init_counts)
        .fold(StateInitCounts::ZERO, StateInitCounts::saturating_add);

    if counts.entries > limit_config.max_state_init_entries {
        return Err(ActionsValidationError::TotalNumberOfStateInitEntriesExceeded {
            number_of_entries: counts.entries,
            limit: limit_config.max_state_init_entries,
        });
    }
    if counts.keys > limit_config.max_universal_state_init_keys {
        return Err(ActionsValidationError::TotalNumberOfStateInitKeysExceeded {
            number_of_keys: counts.keys,
            limit: limit_config.max_universal_state_init_keys,
        });
    }

    Ok(())
}

fn validate_number_of_gas_key_nonces_added(
    actions: &[Action],
    max_gas_key_nonces_added_per_receipt: u64,
) -> Result<(), ActionsValidationError> {
    let number_of_nonces =
        actions.iter().map(Action::num_gas_key_nonces_added).fold(0, u64::saturating_add);
    if number_of_nonces > max_gas_key_nonces_added_per_receipt {
        return Err(ActionsValidationError::TotalNumberOfGasKeyNoncesAddedExceeded {
            number_of_nonces,
            limit: max_gas_key_nonces_added_per_receipt,
        });
    }
    Ok(())
}

/// Validates given actions in `NewReceipt` mode (the strictest variant). See
/// [`validate_actions_with_mode`] for the full description of checks performed.
pub(crate) fn validate_actions(
    limit_config: &LimitConfig,
    actions: &[Action],
    receiver: &AccountId,
    current_protocol_version: ProtocolVersion,
) -> Result<(), ActionsValidationError> {
    validate_actions_with_mode(
        limit_config,
        actions,
        receiver,
        current_protocol_version,
        ValidateReceiptMode::NewReceipt,
    )
}

/// Validates given actions:
///
/// - Checks limits if applicable.
/// - Checks that the total number of actions doesn't exceed the limit.
/// - Checks that there not other action if Action::Delegate is present.
/// - Validates each individual action.
/// - Checks that the total prepaid gas doesn't exceed the limit.
pub(crate) fn validate_actions_with_mode(
    limit_config: &LimitConfig,
    actions: &[Action],
    receiver: &AccountId,
    current_protocol_version: ProtocolVersion,
    mode: ValidateReceiptMode,
) -> Result<(), ActionsValidationError> {
    if actions.len() as u64 > limit_config.max_actions_per_receipt {
        return Err(ActionsValidationError::TotalNumberOfActionsExceeded {
            total_number_of_actions: actions.len() as u64,
            limit: limit_config.max_actions_per_receipt,
        });
    }

    if mode == ValidateReceiptMode::NewReceipt {
        validate_number_of_deploy_actions(actions, limit_config.max_deploy_actions_per_receipt)?;
        // `DeterministicStateInit` predates the entry limit, so it is applied to newly
        // created receipts only. A receipt built before the limit took effect has to
        // keep executing.
        validate_state_init_counts(actions, limit_config)?;
    }

    let mut found_delegate_action = false;
    let mut iter = actions.iter().peekable();
    while let Some(action) = iter.next() {
        if let Action::DeleteAccount(_) = action {
            if iter.peek().is_some() {
                return Err(ActionsValidationError::DeleteActionMustBeFinal);
            }
        } else {
            if let Action::Delegate(_) | Action::DelegateV2(_) = action {
                if found_delegate_action {
                    return Err(ActionsValidationError::DelegateActionMustBeOnlyOne);
                }
                found_delegate_action = true;
            }
        }
        validate_action_with_mode(limit_config, action, receiver, current_protocol_version, mode)?;
    }

    // After the per-action checks, so an action with an invalid number of nonces
    // reports `GasKeyInvalidNumNonces`. New receipts only, since gas keys predate the limit.
    if mode == ValidateReceiptMode::NewReceipt {
        validate_number_of_gas_key_nonces_added(
            actions,
            limit_config.max_gas_key_nonces_added_per_receipt,
        )?;
    }

    let total_prepaid_gas =
        total_prepaid_gas(actions).map_err(|_| ActionsValidationError::IntegerOverflow)?;
    if total_prepaid_gas > limit_config.max_total_prepaid_gas {
        return Err(ActionsValidationError::TotalPrepaidGasExceeded {
            total_prepaid_gas,
            limit: limit_config.max_total_prepaid_gas,
        });
    }

    Ok(())
}

/// Validates a single given action.
/// The `mode` affects nested validation of `Action::Delegate` payloads, and whether a
/// `UniversalStateInit` has to be canonical.
fn validate_action_with_mode(
    limit_config: &LimitConfig,
    action: &Action,
    receiver: &AccountId,
    current_protocol_version: ProtocolVersion,
    mode: ValidateReceiptMode,
) -> Result<(), ActionsValidationError> {
    match action {
        Action::CreateAccount(_) => Ok(()),
        Action::DeployContract(a) => validate_deploy_contract_action(limit_config, a),
        Action::DeployGlobalContract(a) => validate_deploy_global_contract_action(limit_config, a),
        Action::UseGlobalContract(a) => validate_use_global_contract_action(a),
        Action::FunctionCall(a) => {
            validate_function_call_action(limit_config, a, current_protocol_version, mode)
        }
        Action::Transfer(_) => validate_transfer_action(receiver, current_protocol_version, mode),
        Action::Stake(a) => validate_stake_action(a, current_protocol_version),
        Action::AddKey(a) => validate_add_key_action(limit_config, a),
        Action::DeleteKey(_) => Ok(()),
        Action::DeleteAccount(a) => validate_delete_action(a),
        Action::Delegate(a) => validate_delegate_action(
            limit_config,
            (&a.delegate_action).into(),
            current_protocol_version,
            mode,
        ),
        Action::DelegateV2(a) => {
            // Receipts created before the removal are still in flight and must
            // keep executing, so only new transactions and receipts are refused.
            if mode == ValidateReceiptMode::NewReceipt {
                reject_removed_protocol_feature(
                    ProtocolFeature::RejectDelegateV2,
                    "DelegateV2",
                    current_protocol_version,
                )?;
            }
            validate_delegate_action(
                limit_config,
                (&a.delegate_action).into(),
                current_protocol_version,
                mode,
            )
        }
        Action::DeterministicStateInit(a) => {
            validate_deterministic_state_init(limit_config, a, receiver)
        }
        Action::UniversalStateInit(a) => validate_universal_state_init(
            limit_config,
            &a.state_init,
            receiver,
            current_protocol_version,
            mode,
        ),
        Action::TransferToGasKey(_) => Ok(()),
        Action::WithdrawFromGasKey(_) => Ok(()),
    }
}

/// Rejects a new transfer to a universal account from the ban until universal accounts are
/// enabled. Receipts already in flight keep executing.
fn validate_transfer_action(
    receiver: &AccountId,
    current_protocol_version: ProtocolVersion,
    mode: ValidateReceiptMode,
) -> Result<(), ActionsValidationError> {
    let transfers_banned = ProtocolFeature::RejectUniversalAccountTransfers
        .enabled(current_protocol_version)
        && !ProtocolFeature::UniversalAccounts.enabled(current_protocol_version);
    if mode == ValidateReceiptMode::NewReceipt
        && transfers_banned
        && receiver.get_account_type() == AccountType::UniversalAccount
    {
        return Err(ActionsValidationError::TransferToUniversalAccountNotAllowed {
            account_id: receiver.clone(),
        });
    }
    Ok(())
}

fn validate_delegate_action(
    limit_config: &LimitConfig,
    delegate_action: VersionedDelegateActionRef<'_>,
    current_protocol_version: ProtocolVersion,
    mode: ValidateReceiptMode,
) -> Result<(), ActionsValidationError> {
    // Check the count before `get_actions()` clones the list, so a huge
    // nested-action list can't force the allocation before being rejected.
    // Consensus-neutral: same `TotalNumberOfActionsExceeded` as the check in
    // `validate_actions_with_mode` below.
    let num_actions = delegate_action.actions().len() as u64;
    if num_actions > limit_config.max_actions_per_receipt {
        return Err(ActionsValidationError::TotalNumberOfActionsExceeded {
            total_number_of_actions: num_actions,
            limit: limit_config.max_actions_per_receipt,
        });
    }
    let actions = delegate_action.get_actions();
    // As with the `DelegateV2` removal above, receipts created before this rule
    // are still in flight and must keep executing.
    if mode == ValidateReceiptMode::NewReceipt
        && ProtocolFeature::RejectWithdrawFromGasKeyInDelegate.enabled(current_protocol_version)
        && actions.iter().any(|action| matches!(action, Action::WithdrawFromGasKey(_)))
    {
        return Err(ActionsValidationError::WithdrawFromGasKeyNotAllowedInDelegate);
    }
    // This is the correct receiver id to use for the check.
    let inner_receiver = delegate_action.receiver_id();
    validate_actions_with_mode(
        limit_config,
        &actions,
        inner_receiver,
        current_protocol_version,
        mode,
    )?;
    Ok(())
}

/// Validates `DeployContractAction`. Checks that the given contract size doesn't exceed the limit.
fn validate_deploy_contract_action(
    limit_config: &LimitConfig,
    action: &DeployContractAction,
) -> Result<(), ActionsValidationError> {
    if action.code.len() as u64 > limit_config.max_contract_size {
        return Err(ActionsValidationError::ContractSizeExceeded {
            size: action.code.len() as u64,
            limit: limit_config.max_contract_size,
        });
    }

    Ok(())
}

/// Validates `DeployGlobalContractAction`. Checks that the given contract size doesn't exceed the limit.
fn validate_deploy_global_contract_action(
    limit_config: &LimitConfig,
    action: &DeployGlobalContractAction,
) -> Result<(), ActionsValidationError> {
    if action.code.len() as u64 > limit_config.max_contract_size {
        return Err(ActionsValidationError::ContractSizeExceeded {
            size: action.code.len() as u64,
            limit: limit_config.max_contract_size,
        });
    }

    Ok(())
}

fn validate_use_global_contract_action(
    action: &UseGlobalContractAction,
) -> Result<(), ActionsValidationError> {
    validate_global_contract_identifier(&action.contract_identifier)?;

    Ok(())
}

/// Validates `FunctionCallAction`. Checks that the method name is non-empty, that its length
/// doesn't exceed the limit, and that the length of the arguments doesn't exceed the limit.
fn validate_function_call_action(
    limit_config: &LimitConfig,
    action: &FunctionCallAction,
    current_protocol_version: ProtocolVersion,
    mode: ValidateReceiptMode,
) -> Result<(), ActionsValidationError> {
    if action.gas == Gas::ZERO {
        return Err(ActionsValidationError::FunctionCallZeroAttachedGas);
    }

    if mode == ValidateReceiptMode::NewReceipt
        && ProtocolFeature::RejectEmptyMethodName.enabled(current_protocol_version)
        && action.method_name.is_empty()
    {
        return Err(ActionsValidationError::FunctionCallEmptyMethodName);
    }

    if action.method_name.len() as u64 > limit_config.max_length_method_name {
        return Err(ActionsValidationError::FunctionCallMethodNameLengthExceeded {
            length: action.method_name.len() as u64,
            limit: limit_config.max_length_method_name,
        });
    }

    if action.args.len() as u64 > limit_config.max_arguments_length {
        return Err(ActionsValidationError::FunctionCallArgumentsLengthExceeded {
            length: action.args.len() as u64,
            limit: limit_config.max_arguments_length,
        });
    }

    Ok(())
}

/// Validates `StakeAction`. Checks that the `public_key` is a valid staking key.
///
/// A hybrid key is valid from `PostQuantumCheckpoints`. Before, it was a SECP256K1 key, and the error
/// for it has to stay the same, as it is in the outcomes of old receipts.
fn validate_stake_action(
    action: &StakeAction,
    current_protocol_version: ProtocolVersion,
) -> Result<(), ActionsValidationError> {
    let is_valid = match &action.public_key {
        StakingKey::Ed25519(ed25519) => is_valid_ed25519_staking_key(ed25519),
        StakingKey::Hybrid { ed25519, .. } => {
            ProtocolFeature::PostQuantumCheckpoints.enabled(current_protocol_version)
                && is_valid_ed25519_staking_key(ed25519)
        }
        StakingKey::Unsupported(_) => false,
    };
    if !is_valid {
        return Err(ActionsValidationError::UnsuitableStakingKey {
            public_key: Box::new(action.public_key.to_public_key()),
        });
    }

    Ok(())
}

/// Validates `AddKeyAction`. Checks validity of the access key permission.
/// If adding a gas key, validates gas key specific constraints.
///
/// Note: ML-DSA-65 keys are gated centrally via
/// `Action::post_quantum_signatures_required`, called both from
/// `validate_actions_with_mode` (covers receipts emitted by contracts) and
/// from `check_valid_for_config` (covers tx admission). An exhaustive match
/// in that predicate guarantees no action variant slips through unchecked.
fn validate_add_key_action(
    limit_config: &LimitConfig,
    action: &AddKeyAction,
) -> Result<(), ActionsValidationError> {
    validate_access_key_permission(limit_config, &action.access_key.permission)?;

    // If this is a gas key, apply additional gas key validation
    if let Some(gas_key_info) = action.access_key.gas_key_info() {
        // For gas keys with FunctionCallPermission, allowance must be None
        if let Some(fc) = action.access_key.permission.function_call_permission() {
            if fc.allowance.is_some() {
                return Err(ActionsValidationError::GasKeyFunctionCallAllowanceNotAllowed);
            }
        }

        if gas_key_info.num_nonces == 0
            || gas_key_info.num_nonces > AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY
        {
            return Err(ActionsValidationError::GasKeyInvalidNumNonces {
                requested_nonces: gas_key_info.num_nonces,
                limit: AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY,
            });
        }

        if gas_key_info.balance != Balance::ZERO {
            return Err(ActionsValidationError::AddGasKeyWithNonZeroBalance {
                balance: gas_key_info.balance,
            });
        }
    }

    Ok(())
}

/// Validates `AccessKeyPermission`. If the access key permission is `FunctionCall`, checks that the
/// total number of bytes of the method names doesn't exceed the limit and
/// every method name length doesn't exceed the limit.
fn validate_access_key_permission(
    limit_config: &LimitConfig,
    permission: &AccessKeyPermission,
) -> Result<(), ActionsValidationError> {
    if let Some(fc) = permission.function_call_permission() {
        // Check whether `receiver_id` is a valid account_id. Historically, we
        // allowed arbitrary strings there, and testnet genesis still contains
        // some. Those keys remain usable: this check runs only for new keys
        // being added.
        if let Err(_) = fc.receiver_id.parse::<AccountId>() {
            return Err(ActionsValidationError::InvalidAccountId {
                account_id: truncate_string(&fc.receiver_id, AccountId::MAX_LEN * 2),
            });
        }

        // Checking method name length limits
        let mut total_number_of_bytes = 0;
        for method_name in &fc.method_names {
            let length = method_name.len() as u64;
            if length > limit_config.max_length_method_name {
                return Err(ActionsValidationError::AddKeyMethodNameLengthExceeded {
                    length,
                    limit: limit_config.max_length_method_name,
                });
            }
            // Adding terminating character to the total number of bytes
            total_number_of_bytes += length + 1;
        }
        if total_number_of_bytes > limit_config.max_number_bytes_method_names {
            return Err(ActionsValidationError::AddKeyMethodNamesNumberOfBytesExceeded {
                total_number_of_bytes,
                limit: limit_config.max_number_bytes_method_names,
            });
        }
    }

    Ok(())
}

fn validate_delete_action(action: &DeleteAccountAction) -> Result<(), ActionsValidationError> {
    validate_action_account_id(&action.beneficiary_id)?;

    Ok(())
}

fn require_protocol_feature(
    feature: ProtocolFeature,
    feature_name: &str,
    current_protocol_version: ProtocolVersion,
) -> Result<(), ActionsValidationError> {
    if !feature.enabled(current_protocol_version) {
        return Err(ActionsValidationError::UnsupportedProtocolFeature {
            protocol_feature: feature_name.to_owned(),
            version: current_protocol_version,
        });
    }
    Ok(())
}

fn reject_removed_protocol_feature(
    removed_by: ProtocolFeature,
    feature_name: &str,
    current_protocol_version: ProtocolVersion,
) -> Result<(), ActionsValidationError> {
    if removed_by.enabled(current_protocol_version) {
        return Err(ActionsValidationError::RemovedProtocolFeature {
            protocol_feature: feature_name.to_owned(),
            version: current_protocol_version,
        });
    }
    Ok(())
}

fn validate_deterministic_state_init(
    limit_config: &LimitConfig,
    action: &DeterministicStateInitAction,
    receiver_id: &AccountId,
) -> Result<(), ActionsValidationError> {
    validate_global_contract_identifier(action.state_init.code())?;

    let derived_id = derive_near_deterministic_account_id(&action.state_init);

    if derived_id != *receiver_id {
        return Err(ActionsValidationError::InvalidDeterministicStateInitReceiver {
            derived_id,
            receiver_id: receiver_id.clone(),
        });
    }

    // State init entries must not violate limits of individual state keys and values.
    for (key, value) in action.state_init.data() {
        if key.len() as u64 > limit_config.max_length_storage_key {
            return Err(ActionsValidationError::DeterministicStateInitKeyLengthExceeded {
                length: key.len() as u64,
                limit: limit_config.max_length_storage_key,
            }
            .into());
        }

        if value.len() as u64 > limit_config.max_length_storage_value {
            return Err(ActionsValidationError::DeterministicStateInitValueLengthExceeded {
                length: value.len() as u64,
                limit: limit_config.max_length_storage_value,
            }
            .into());
        }
    }

    Ok(())
}

pub(crate) fn validate_universal_state_init(
    limit_config: &LimitConfig,
    state_init: &RawStateInit,
    receiver_id: &AccountId,
    current_protocol_version: ProtocolVersion,
    mode: ValidateReceiptMode,
) -> Result<(), ActionsValidationError> {
    require_protocol_feature(
        ProtocolFeature::UniversalAccounts,
        "UniversalAccounts",
        current_protocol_version,
    )?;

    // The account id must be exactly the one derived from the bytes the producer
    // serialized, so this hashes the wire form rather than any decoded view of it.
    let derived_id = derive_universal_account_id(state_init);
    if derived_id != *receiver_id {
        return Err(ActionsValidationError::InvalidUniversalStateInitReceiver {
            derived_id,
            receiver_id: receiver_id.clone(),
        });
    }

    // Everything below inspects the contents, so the bytes have to decode. From
    // `CanonicalUniversalStateInit` on they also have to be canonical, but only for newly
    // created receipts: a receipt built before that took effect was valid then, and has
    // to keep passing here. Failing it would halt the chunk, while execution only fails
    // the action.
    let decode_mode = DecodeMode::strict_if(
        mode == ValidateReceiptMode::NewReceipt
            && ProtocolFeature::CanonicalUniversalStateInit.enabled(current_protocol_version),
    );
    let state_init = UniversalStateInit::from_raw(state_init, decode_mode)
        .map_err(|_| ActionsValidationError::MalformedUniversalStateInit)?;

    if let Some(code) = state_init.code() {
        validate_global_contract_identifier(code)?;
    }

    // Individual storage keys and values must respect the trie limits.
    for (key, value) in state_init.data() {
        if key.len() as u64 > limit_config.max_length_storage_key {
            return Err(ActionsValidationError::UniversalStateInitKeyLengthExceeded {
                length: key.len() as u64,
                limit: limit_config.max_length_storage_key,
            });
        }
        if value.len() as u64 > limit_config.max_length_storage_value {
            return Err(ActionsValidationError::UniversalStateInitValueLengthExceeded {
                length: value.len() as u64,
                limit: limit_config.max_length_storage_value,
            });
        }
    }

    Ok(())
}

fn validate_global_contract_identifier(
    identifier: &GlobalContractIdentifier,
) -> Result<(), ActionsValidationError> {
    if let GlobalContractIdentifier::AccountId(account_id) = &identifier {
        validate_action_account_id(account_id)?;
    }

    Ok(())
}

fn validate_action_account_id(account_id: &AccountId) -> Result<(), ActionsValidationError> {
    AccountId::validate(account_id.as_str()).map_err(|_| {
        ActionsValidationError::InvalidAccountId { account_id: account_id.to_string() }
    })?;

    Ok(())
}

fn truncate_string(s: &str, limit: usize) -> String {
    for i in (0..=limit).rev() {
        if let Some(s) = s.get(..i) {
            return s.to_string();
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use itertools::Itertools;
    use near_crypto::{
        ED25519PublicKey, KeyType, MlDsa65PublicKeyHandle, PublicKey, PublicKeyHandle, SecretKey,
        Signature,
    };
    use near_parameters::RuntimeConfigStore;
    use near_primitives::account::{AccessKey, AccessKeyPermission, FunctionCallPermission};
    use near_primitives::action::delegate::{
        DelegateAction, DelegateActionV2, NonDelegateAction, SignedDelegateAction,
        VersionedSignedDelegateAction,
    };
    use near_primitives::action::{
        GlobalContractDeployMode, UniversalStateInitAction, WithdrawFromGasKeyAction,
    };
    use near_primitives::deterministic_account_id::{
        DeterministicAccountStateInit, DeterministicAccountStateInitV1,
    };
    use near_primitives::transaction::{
        AddKeyAction, CreateAccountAction, DeleteKeyAction, TransactionNonce, TransferAction,
    };
    use near_primitives::types::NonceIndex;
    use near_primitives::universal_state_init::{
        RawStateInit, UniversalStateInit, UniversalStateInitV1,
    };
    use near_primitives::version::PROTOCOL_VERSION;
    use std::collections::{BTreeMap, BTreeSet};
    use testlib::runtime_utils::alice_account;

    fn test_limit_config() -> LimitConfig {
        let store = near_parameters::RuntimeConfigStore::test();
        store.get_config(PROTOCOL_VERSION).wasm_config.limit_config.clone()
    }

    fn validate_action(
        limit_config: &LimitConfig,
        action: &Action,
        receiver: &AccountId,
        current_protocol_version: ProtocolVersion,
    ) -> Result<(), ActionsValidationError> {
        validate_action_with_mode(
            limit_config,
            action,
            receiver,
            current_protocol_version,
            ValidateReceiptMode::NewReceipt,
        )
    }

    // Group of actions

    #[test]
    fn test_validate_actions_empty() {
        let limit_config = test_limit_config();
        let receiver = "alice.near".parse().unwrap();
        validate_actions(&limit_config, &[], &receiver, PROTOCOL_VERSION).expect("empty actions");
    }

    #[test]
    fn test_validate_actions_valid_function_call() {
        let limit_config = test_limit_config();
        validate_actions(
            &limit_config,
            &[Action::function_call("hello", b"abc", Gas::from_gas(100))],
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid function call action");
    }

    #[test]
    fn test_validate_actions_too_much_gas() {
        let mut limit_config = test_limit_config();
        limit_config.max_total_prepaid_gas = Gas::from_gas(220);
        assert_eq!(
            validate_actions(
                &limit_config,
                &[
                    Action::function_call("hello", b"abc", Gas::from_gas(100)),
                    Action::function_call("hello", b"abc", Gas::from_gas(150))
                ],
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("expected an error"),
            ActionsValidationError::TotalPrepaidGasExceeded {
                total_prepaid_gas: Gas::from_gas(250),
                limit: Gas::from_gas(220)
            }
        );
    }

    #[test]
    fn test_validate_actions_gas_overflow() {
        let mut limit_config = test_limit_config();
        limit_config.max_total_prepaid_gas = Gas::from_gas(220);
        assert_eq!(
            validate_actions(
                &limit_config,
                &[
                    Action::function_call("hello", b"abc", Gas::from_gas(u64::MAX / 2 + 1)),
                    Action::function_call("hello", b"abc", Gas::from_gas(u64::MAX / 2 + 1))
                ],
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("Expected an error"),
            ActionsValidationError::IntegerOverflow,
        );
    }

    #[test]
    fn test_validate_actions_num_actions() {
        let mut limit_config = test_limit_config();
        limit_config.max_actions_per_receipt = 1;
        assert_eq!(
            validate_actions(
                &limit_config,
                &[
                    Action::CreateAccount(CreateAccountAction {}),
                    Action::CreateAccount(CreateAccountAction {}),
                ],
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("Expected an error"),
            ActionsValidationError::TotalNumberOfActionsExceeded {
                total_number_of_actions: 2,
                limit: 1
            },
        );
    }

    #[test]
    fn test_validate_actions_num_deploy_actions() {
        let receiver: AccountId = "alice.near".parse().unwrap();
        let deploy_local = || Action::DeployContract(DeployContractAction { code: vec![1; 5] });
        let deploy_global = || {
            Action::DeployGlobalContract(DeployGlobalContractAction {
                code: vec![1; 5].into(),
                deploy_mode: GlobalContractDeployMode::CodeHash,
            })
        };

        let mut limit_config = test_limit_config();
        limit_config.max_deploy_actions_per_receipt = 2;

        // Pure DeployContract over the limit → error.
        assert_eq!(
            validate_actions(
                &limit_config,
                &[deploy_local(), deploy_local(), deploy_local()],
                &receiver,
                PROTOCOL_VERSION,
            )
            .expect_err("expected error"),
            ActionsValidationError::TotalNumberOfDeployActionsExceeded {
                number_of_deploy_actions: 3,
                limit: 2,
            },
        );

        // Pure DeployGlobalContract over the limit → error.
        assert_eq!(
            validate_actions(
                &limit_config,
                &[deploy_global(), deploy_global(), deploy_global()],
                &receiver,
                PROTOCOL_VERSION,
            )
            .expect_err("expected error"),
            ActionsValidationError::TotalNumberOfDeployActionsExceeded {
                number_of_deploy_actions: 3,
                limit: 2,
            },
        );

        // Mixed deploy actions summing over the limit → error.
        assert_eq!(
            validate_actions(
                &limit_config,
                &[deploy_local(), deploy_global(), deploy_local()],
                &receiver,
                PROTOCOL_VERSION,
            )
            .expect_err("expected error"),
            ActionsValidationError::TotalNumberOfDeployActionsExceeded {
                number_of_deploy_actions: 3,
                limit: 2,
            },
        );

        // Equal-to-limit count → ok.
        validate_actions(
            &limit_config,
            &[deploy_local(), deploy_global()],
            &receiver,
            PROTOCOL_VERSION,
        )
        .expect("expected ok");

        // Other action types interleaved don't count toward the limit.
        validate_actions(
            &limit_config,
            &[
                Action::CreateAccount(CreateAccountAction {}),
                deploy_local(),
                Action::CreateAccount(CreateAccountAction {}),
                deploy_global(),
                Action::CreateAccount(CreateAccountAction {}),
            ],
            &receiver,
            PROTOCOL_VERSION,
        )
        .expect("expected ok");

        // Deploys inside a Delegate are checked against the same cap on their own when the
        // verifier recurses through `validate_action` -> `validate_delegate_action` ->
        // `validate_actions`. Outer and inner deploys are not summed: the inner list ends up
        // as a separate receipt and is bounded independently.
        let delegate_with = |inner: Vec<Action>| {
            let actions =
                inner.into_iter().map(|a| NonDelegateAction::try_from(a).unwrap()).collect();
            Action::Delegate(Box::new(SignedDelegateAction {
                delegate_action: DelegateAction {
                    sender_id: "bob.test.near".parse().unwrap(),
                    receiver_id: "token.test.near".parse().unwrap(),
                    actions,
                    nonce: 19000001,
                    max_block_height: 57,
                    public_key: PublicKey::empty(KeyType::ED25519),
                },
                signature: Signature::default(),
            }))
        };

        // Delegate alone whose inner deploys exceed the limit → error (caught by recursion).
        assert_eq!(
            validate_actions(
                &limit_config,
                &[delegate_with(vec![deploy_local(), deploy_global(), deploy_local()])],
                &receiver,
                PROTOCOL_VERSION,
            )
            .expect_err("expected error"),
            ActionsValidationError::TotalNumberOfDeployActionsExceeded {
                number_of_deploy_actions: 3,
                limit: 2,
            },
        );

        // Outer at limit + delegate inner at limit → ok (counts are independent, not summed).
        validate_actions(
            &limit_config,
            &[
                deploy_local(),
                deploy_global(),
                delegate_with(vec![deploy_local(), deploy_global()]),
            ],
            &receiver,
            PROTOCOL_VERSION,
        )
        .expect("expected ok");

        // Delegate carrying only non-deploy actions does not contribute to the count.
        validate_actions(
            &limit_config,
            &[
                deploy_local(),
                deploy_global(),
                delegate_with(vec![Action::CreateAccount(CreateAccountAction {})]),
            ],
            &receiver,
            PROTOCOL_VERSION,
        )
        .expect("expected ok");
    }

    #[test]
    fn test_validate_delete_must_be_final() {
        let mut limit_config = test_limit_config();
        limit_config.max_actions_per_receipt = 3;
        assert_eq!(
            validate_actions(
                &limit_config,
                &[
                    Action::DeleteAccount(DeleteAccountAction {
                        beneficiary_id: "bob".parse().unwrap()
                    }),
                    Action::CreateAccount(CreateAccountAction {}),
                ],
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("Expected an error"),
            ActionsValidationError::DeleteActionMustBeFinal,
        );
    }

    #[test]
    fn test_validate_delete_must_work_if_its_final() {
        let mut limit_config = test_limit_config();
        limit_config.max_actions_per_receipt = 3;
        assert_eq!(
            validate_actions(
                &limit_config,
                &[
                    Action::CreateAccount(CreateAccountAction {}),
                    Action::DeleteAccount(DeleteAccountAction {
                        beneficiary_id: "bob".parse().unwrap()
                    }),
                ],
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            ),
            Ok(()),
        );
    }

    // Individual actions

    #[test]
    fn test_validate_action_valid_create_account() {
        validate_action(
            &test_limit_config(),
            &Action::CreateAccount(CreateAccountAction {}),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    #[test]
    fn test_validate_action_valid_function_call() {
        validate_action(
            &test_limit_config(),
            &Action::function_call("hello", b"abc", Gas::from_gas(100)),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    #[test]
    fn test_validate_action_invalid_function_call_zero_gas() {
        assert_eq!(
            validate_action(
                &test_limit_config(),
                &Action::function_call("new", vec![], Gas::ZERO),
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("expected an error"),
            ActionsValidationError::FunctionCallZeroAttachedGas,
        );
    }

    #[test]
    fn test_validate_action_valid_transfer() {
        validate_action(
            &test_limit_config(),
            &Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(10) }),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    fn stake_action(public_key: impl Into<StakingKey>) -> Action {
        Action::stake(Balance::from_yoctonear(100), public_key)
    }

    fn validate_stake(
        public_key: impl Into<StakingKey>,
        protocol_version: ProtocolVersion,
    ) -> Result<(), ActionsValidationError> {
        validate_action(
            &test_limit_config(),
            &stake_action(public_key),
            &"alice.near".parse().unwrap(),
            protocol_version,
        )
    }

    fn valid_staking_key() -> PublicKey {
        "ed25519:KuTCtARNzxZQ3YvXDeLjx83FDqxv2SdQTSbiq876zR7".parse().unwrap()
    }

    fn hybrid_staking_key(ed25519: PublicKey) -> StakingKey {
        let PublicKey::ED25519(ed25519) = ed25519 else { panic!("not an Ed25519 key") };
        StakingKey::Hybrid { ed25519, pq_hash: MlDsa65PublicKeyHandle([1; 32]) }
    }

    #[test]
    fn test_validate_action_valid_stake() {
        validate_stake(valid_staking_key(), PROTOCOL_VERSION).expect("valid action");
    }

    #[test]
    fn test_validate_action_invalid_staking_key() {
        assert_eq!(
            validate_stake(PublicKey::empty(KeyType::ED25519), PROTOCOL_VERSION)
                .expect_err("Expected an error"),
            ActionsValidationError::UnsuitableStakingKey {
                public_key: PublicKey::empty(KeyType::ED25519).into(),
            },
        );
    }

    #[test]
    fn test_validate_action_stake_hybrid_key() {
        let key = hybrid_staking_key(valid_staking_key());
        let enabled_from = ProtocolFeature::PostQuantumCheckpoints.protocol_version();
        validate_stake(key.clone(), enabled_from).expect("valid action");

        // Before the feature the key is a SECP256K1 key. The error must stay the same, it is
        // in the outcomes of old receipts.
        let secp256k1 = key.to_public_key();
        assert!(matches!(secp256k1, PublicKey::SECP256K1(_)));
        assert_eq!(
            validate_stake(key, enabled_from - 1).expect_err("Expected an error"),
            ActionsValidationError::UnsuitableStakingKey { public_key: secp256k1.into() },
        );
    }

    #[test]
    fn test_validate_action_stake_hybrid_key_with_invalid_ed25519() {
        let key = hybrid_staking_key(PublicKey::empty(KeyType::ED25519));
        let enabled_from = ProtocolFeature::PostQuantumCheckpoints.protocol_version();
        assert_eq!(
            validate_stake(key.clone(), enabled_from).expect_err("Expected an error"),
            ActionsValidationError::UnsuitableStakingKey { public_key: key.to_public_key().into() },
        );
    }

    #[test]
    fn test_validate_action_stake_secp256k1_key_is_hybrid() {
        // What a pool passes: the encoding of a SECP256K1 key made of the two parts.
        let key = hybrid_staking_key(valid_staking_key()).to_public_key();
        let enabled_from = ProtocolFeature::PostQuantumCheckpoints.protocol_version();
        validate_stake(key, enabled_from).expect("valid action");
    }

    /// About 1 in 16 real SECP256K1 keys have a first half that is a valid Ed25519 key, so only
    /// the curve check keeps them from passing as hybrid keys.
    #[test]
    fn test_validate_action_stake_real_secp256k1_key_is_invalid() {
        let enabled_from = ProtocolFeature::PostQuantumCheckpoints.protocol_version();
        (0..)
            .map(|i| SecretKey::from_seed(KeyType::SECP256K1, &format!("real-{i}")).public_key())
            .filter(|key| {
                let first_half = key.key_data()[..32].try_into().unwrap();
                is_valid_ed25519_staking_key(&ED25519PublicKey(first_half))
            })
            .take(3)
            .for_each(|key| {
                assert_eq!(
                    validate_stake(key.clone(), enabled_from).expect_err("Expected an error"),
                    ActionsValidationError::UnsuitableStakingKey { public_key: key.into() },
                );
            });
    }

    #[test]
    fn test_validate_action_stake_ml_dsa_key() {
        let key = SecretKey::from_seed(KeyType::MLDSA65, "staking").public_key();
        for version in
            [ProtocolFeature::PostQuantumCheckpoints.protocol_version() - 1, PROTOCOL_VERSION]
        {
            assert_eq!(
                validate_stake(key.clone(), version).expect_err("Expected an error"),
                ActionsValidationError::UnsuitableStakingKey { public_key: key.clone().into() },
            );
        }
    }

    #[test]
    fn test_validate_action_valid_add_key_full_permission() {
        validate_action(
            &test_limit_config(),
            &Action::AddKey(Box::new(AddKeyAction {
                public_key: PublicKey::empty(KeyType::ED25519),
                access_key: AccessKey::full_access(),
            })),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    #[test]
    fn test_validate_action_valid_add_key_function_call() {
        validate_action(
            &test_limit_config(),
            &Action::AddKey(Box::new(AddKeyAction {
                public_key: PublicKey::empty(KeyType::ED25519),
                access_key: AccessKey {
                    nonce: 0,
                    permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                        allowance: Some(Balance::from_yoctonear(1000)),
                        receiver_id: alice_account().into(),
                        method_names: vec!["hello".to_string(), "world".to_string()],
                    }),
                },
            })),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    fn delegate_v2_action() -> Action {
        let delegate_action = DelegateActionV2 {
            sender_id: alice_account(),
            receiver_id: "bob.near".parse().unwrap(),
            actions: vec![],
            nonce: TransactionNonce::from_nonce_and_index(1, 0),
            max_block_height: 1000,
            public_key: PublicKey::empty(KeyType::ED25519),
        };
        Action::DelegateV2(Box::new(VersionedSignedDelegateAction {
            delegate_action: delegate_action.into(),
            signature: Signature::empty(KeyType::ED25519),
        }))
    }

    #[test]
    fn test_validate_action_delegate_v2_rejected_in_new_receipt_after_removal() {
        let protocol_version = ProtocolFeature::RejectDelegateV2.protocol_version();
        assert_eq!(
            validate_action(
                &test_limit_config(),
                &delegate_v2_action(),
                &alice_account(),
                protocol_version
            ),
            Err(ActionsValidationError::RemovedProtocolFeature {
                protocol_feature: "DelegateV2".to_owned(),
                version: protocol_version,
            })
        );
    }

    #[test]
    fn test_validate_action_delegate_v2_allowed_in_existing_receipt_after_removal() {
        validate_action_with_mode(
            &test_limit_config(),
            &delegate_v2_action(),
            &alice_account(),
            ProtocolFeature::RejectDelegateV2.protocol_version(),
            ValidateReceiptMode::ExistingReceipt,
        )
        .expect("in-flight receipts must keep executing across the removal");
    }

    #[test]
    fn test_validate_action_delegate_v2_allowed_before_removal() {
        validate_action(
            &test_limit_config(),
            &delegate_v2_action(),
            &alice_account(),
            ProtocolFeature::RejectDelegateV2.protocol_version() - 1,
        )
        .expect("valid action");
    }

    fn delegate_with_withdraw_from_gas_key() -> Action {
        let withdraw = Action::WithdrawFromGasKey(Box::new(WithdrawFromGasKeyAction {
            public_key: PublicKey::empty(KeyType::ED25519),
            amount: Balance::from_yoctonear(1),
        }));
        Action::Delegate(Box::new(SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: alice_account(),
                receiver_id: alice_account(),
                actions: vec![withdraw.try_into().unwrap()],
                nonce: 1,
                max_block_height: 1000,
                public_key: PublicKey::empty(KeyType::ED25519),
            },
            signature: Signature::empty(KeyType::ED25519),
        }))
    }

    #[test]
    fn test_validate_action_delegated_withdraw_from_gas_key_rejected_in_new_receipt() {
        assert_eq!(
            validate_action(
                &test_limit_config(),
                &delegate_with_withdraw_from_gas_key(),
                &alice_account(),
                ProtocolFeature::RejectWithdrawFromGasKeyInDelegate.protocol_version(),
            ),
            Err(ActionsValidationError::WithdrawFromGasKeyNotAllowedInDelegate)
        );
    }

    #[test]
    fn test_validate_action_delegated_withdraw_from_gas_key_allowed_in_existing_receipt() {
        validate_action_with_mode(
            &test_limit_config(),
            &delegate_with_withdraw_from_gas_key(),
            &alice_account(),
            ProtocolFeature::RejectWithdrawFromGasKeyInDelegate.protocol_version(),
            ValidateReceiptMode::ExistingReceipt,
        )
        .expect("in-flight receipts must keep executing across the new rule");
    }

    #[test]
    fn test_validate_action_delegated_withdraw_from_gas_key_allowed_before_rule() {
        validate_action(
            &test_limit_config(),
            &delegate_with_withdraw_from_gas_key(),
            &alice_account(),
            ProtocolFeature::RejectWithdrawFromGasKeyInDelegate.protocol_version() - 1,
        )
        .expect("valid action");
    }

    #[test]
    fn test_validate_action_valid_delete_key() {
        validate_action(
            &test_limit_config(),
            &Action::DeleteKey(Box::new(DeleteKeyAction {
                public_key: PublicKey::empty(KeyType::ED25519),
            })),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    #[test]
    fn test_validate_action_valid_delete_account() {
        validate_action(
            &test_limit_config(),
            &Action::DeleteAccount(DeleteAccountAction { beneficiary_id: alice_account() }),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    #[test]
    fn test_delegate_action_must_be_only_one() {
        let receiver = "alice.near".parse().unwrap();
        let signed_delegate_action = SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: "bob.test.near".parse().unwrap(),
                receiver_id: "token.test.near".parse().unwrap(),
                actions: vec![
                    NonDelegateAction::try_from(Action::CreateAccount(CreateAccountAction {}))
                        .unwrap(),
                ],
                nonce: 19000001,
                max_block_height: 57,
                public_key: PublicKey::empty(KeyType::ED25519),
            },
            signature: Signature::default(),
        };
        assert_eq!(
            validate_actions(
                &test_limit_config(),
                &[
                    Action::Delegate(Box::new(signed_delegate_action.clone())),
                    Action::Delegate(Box::new(signed_delegate_action.clone())),
                ],
                &receiver,
                PROTOCOL_VERSION,
            ),
            Err(ActionsValidationError::DelegateActionMustBeOnlyOne),
        );
        assert_eq!(
            validate_actions(
                &&test_limit_config(),
                &[Action::Delegate(Box::new(signed_delegate_action.clone())),],
                &receiver,
                PROTOCOL_VERSION,
            ),
            Ok(()),
        );
        assert_eq!(
            validate_actions(
                &test_limit_config(),
                &[
                    Action::CreateAccount(CreateAccountAction {}),
                    Action::Delegate(Box::new(signed_delegate_action)),
                ],
                &receiver,
                PROTOCOL_VERSION,
            ),
            Ok(()),
        );
    }

    /// A `Delegate` action whose nested-action count exceeds the limit is
    /// rejected with `TotalNumberOfActionsExceeded` before the inner actions are
    /// materialized via `get_actions()`.
    #[test]
    fn test_validate_delegate_action_too_many_nested_actions() {
        let mut limit_config = test_limit_config();
        limit_config.max_actions_per_receipt = 3;
        let receiver = "alice.near".parse().unwrap();
        let signed_delegate_action = SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: "bob.test.near".parse().unwrap(),
                receiver_id: "token.test.near".parse().unwrap(),
                actions: (0..4)
                    .map(|_| {
                        NonDelegateAction::try_from(Action::CreateAccount(CreateAccountAction {}))
                            .unwrap()
                    })
                    .collect(),
                nonce: 19000001,
                max_block_height: 57,
                public_key: PublicKey::empty(KeyType::ED25519),
            },
            signature: Signature::default(),
        };
        assert_eq!(
            validate_action(
                &limit_config,
                &Action::Delegate(Box::new(signed_delegate_action)),
                &receiver,
                PROTOCOL_VERSION,
            ),
            Err(ActionsValidationError::TotalNumberOfActionsExceeded {
                total_number_of_actions: 4,
                limit: 3,
            }),
        );
    }

    #[test]
    fn test_validate_deterministic_state_init_receiver() {
        use expect_test::{Expect, expect};
        fn check_validate_state_init(
            receiver: &str,
            protocol_version: ProtocolVersion,
            want: Expect,
        ) {
            let validation_result = validate_actions(
                &test_limit_config(),
                &[Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                    state_init: DeterministicAccountStateInit::V1(
                        DeterministicAccountStateInitV1 {
                            code: GlobalContractIdentifier::AccountId("ft.near".parse().unwrap()),
                            data: Default::default(),
                        },
                    ),
                    deposit: Balance::ZERO,
                }))],
                &receiver.parse().unwrap(),
                protocol_version,
            );

            want.assert_debug_eq(&validation_result);
        }

        // correct receiver
        check_validate_state_init(
            "0s69284a5453e7be5632b28b6a01baecf6c12c156d",
            PROTOCOL_VERSION,
            expect![[r#"
                Ok(
                    (),
                )
            "#]],
        );

        // deterministic id but incorrect receiver
        check_validate_state_init(
            "0s1234567890123456789012345678901234567890",
            PROTOCOL_VERSION,
            expect![[r#"
                Err(
                    InvalidDeterministicStateInitReceiver {
                        receiver_id: AccountId(
                            "0s1234567890123456789012345678901234567890",
                        ),
                        derived_id: AccountId(
                            "0s69284a5453e7be5632b28b6a01baecf6c12c156d",
                        ),
                    },
                )
            "#]],
        );

        // named receiver (invalid)
        check_validate_state_init(
            "alice.near",
            PROTOCOL_VERSION,
            expect![[r#"
                Err(
                    InvalidDeterministicStateInitReceiver {
                        receiver_id: AccountId(
                            "alice.near",
                        ),
                        derived_id: AccountId(
                            "0s69284a5453e7be5632b28b6a01baecf6c12c156d",
                        ),
                    },
                )
            "#]],
        );
        // NEAR implicit receiver (invalid)
        check_validate_state_init(
            "eab5a5da5a83e1ffb05ed0905a104e09b7e13159fd4daf82e43d047887ce4e47",
            PROTOCOL_VERSION,
            expect![[r#"
                Err(
                    InvalidDeterministicStateInitReceiver {
                        receiver_id: AccountId(
                            "eab5a5da5a83e1ffb05ed0905a104e09b7e13159fd4daf82e43d047887ce4e47",
                        ),
                        derived_id: AccountId(
                            "0s69284a5453e7be5632b28b6a01baecf6c12c156d",
                        ),
                    },
                )
            "#]],
        );
    }

    #[test]
    fn test_validate_deterministic_state_init_data() {
        use expect_test::{Expect, expect};
        fn check_validate_state_init(
            data: BTreeMap<Vec<u8>, Vec<u8>>,
            protocol_version: ProtocolVersion,
            want: Expect,
        ) {
            let state_init = DeterministicAccountStateInit::V1(DeterministicAccountStateInitV1 {
                code: GlobalContractIdentifier::AccountId("ft.near".parse().unwrap()),
                data,
            });
            let receiver = derive_near_deterministic_account_id(&state_init);
            let validation_result = validate_actions(
                &test_limit_config(),
                &[Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                    state_init,
                    deposit: Balance::ZERO,
                }))],
                &receiver,
                protocol_version,
            );

            want.assert_debug_eq(&validation_result);
        }

        fn make_payload(key_size: usize, value_size: usize) -> BTreeMap<Vec<u8>, Vec<u8>> {
            let key = vec![1u8; key_size];
            let value = vec![2u8; value_size];
            BTreeMap::from_iter([(key, value)])
        }

        // small payload
        check_validate_state_init(
            make_payload(10, 20),
            PROTOCOL_VERSION,
            expect![[r#"
                Ok(
                    (),
                )
            "#]],
        );

        // key and value exactly at limit
        check_validate_state_init(
            make_payload(2_048, 4_194_304),
            PROTOCOL_VERSION,
            expect![[r#"
                Ok(
                    (),
                )
            "#]],
        );

        // key above limit
        check_validate_state_init(
            make_payload(2_049, 4_194_304),
            PROTOCOL_VERSION,
            expect![[r#"
                Err(
                    DeterministicStateInitKeyLengthExceeded {
                        length: 2049,
                        limit: 2048,
                    },
                )
            "#]],
        );

        // value above limit
        check_validate_state_init(
            make_payload(2_048, 4_194_305),
            PROTOCOL_VERSION,
            expect![[r#"
                Err(
                    DeterministicStateInitValueLengthExceeded {
                        length: 4194305,
                        limit: 4194304,
                    },
                )
            "#]],
        );
    }

    #[test]
    fn test_validate_universal_state_init() {
        let limit = test_limit_config();
        let feature_version = ProtocolFeature::UniversalAccounts.protocol_version();

        let action_for = |state_init: &UniversalStateInit| {
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            }))
        };

        let contract = UniversalStateInit::V1(UniversalStateInitV1 {
            code: Some(GlobalContractIdentifier::AccountId("ft.near".parse().unwrap())),
            data: BTreeMap::from([(b"k".to_vec(), b"v".to_vec())]),
            access_keys: BTreeSet::new(),
        });
        let key: PublicKeyHandle =
            SecretKey::from_seed(KeyType::ED25519, "uaid").public_key().into();
        let key_only = UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys: BTreeSet::from([key]),
        });

        // Happy path: receiver equals the derived id, feature enabled. Both a
        // contract account and a key-only account are valid.
        for state_init in [&contract, &key_only] {
            let receiver = state_init.derive_account_id();
            assert_eq!(
                validate_action(&limit, &action_for(state_init), &receiver, feature_version),
                Ok(())
            );
        }

        // Pre-feature: rejected as an unsupported protocol feature.
        let receiver = contract.derive_account_id();
        assert!(matches!(
            validate_action(&limit, &action_for(&contract), &receiver, feature_version - 1),
            Err(ActionsValidationError::UnsupportedProtocolFeature { .. })
        ));

        // Receiver id that does not match the derived id.
        let wrong = key_only.derive_account_id();
        assert!(matches!(
            validate_action(&limit, &action_for(&contract), &wrong, feature_version),
            Err(ActionsValidationError::InvalidUniversalStateInitReceiver { .. })
        ));

        // An init with neither code nor keys is not an error: it derives a single
        // well-defined account that nothing can act on, the `0u` equivalent of a
        // burn address.
        let empty = UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys: BTreeSet::new(),
        });
        let empty_receiver = empty.derive_account_id();
        assert_eq!(
            validate_action(&limit, &action_for(&empty), &empty_receiver, feature_version),
            Ok(())
        );

        // Per-entry storage limits, at the boundary and one byte over.
        let with_entry = |key_len: usize, value_len: usize| {
            UniversalStateInit::V1(UniversalStateInitV1 {
                code: Some(GlobalContractIdentifier::AccountId("ft.near".parse().unwrap())),
                data: BTreeMap::from([(vec![1u8; key_len], vec![2u8; value_len])]),
                access_keys: BTreeSet::new(),
            })
        };
        let check = |state_init: &UniversalStateInit| {
            let receiver = state_init.derive_account_id();
            validate_action(&limit, &action_for(state_init), &receiver, feature_version)
        };

        assert_eq!(check(&with_entry(2_048, 4_194_304)), Ok(()));
        assert_eq!(
            check(&with_entry(2_049, 1)),
            Err(ActionsValidationError::UniversalStateInitKeyLengthExceeded {
                length: 2_049,
                limit: 2_048,
            })
        );
        assert_eq!(
            check(&with_entry(1, 4_194_305)),
            Err(ActionsValidationError::UniversalStateInitValueLengthExceeded {
                length: 4_194_305,
                limit: 4_194_304,
            })
        );

        // Bytes that are not a state init pass the receiver check, since the id is
        // just their hash, and are then rejected for not decoding.
        let malformed = RawStateInit(vec![7, 7, 7]);
        let receiver = derive_universal_account_id(&malformed);
        let action = Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: malformed,
            deposit: Balance::ZERO,
        }));
        assert_eq!(
            validate_action(&limit, &action, &receiver, feature_version),
            Err(ActionsValidationError::MalformedUniversalStateInit)
        );
    }

    /// A `UniversalStateInit` whose data keys are out of order: it decodes, but is not the
    /// canonical encoding of what it decodes to. The receiver derived from its bytes is valid.
    fn unsorted_state_init_action() -> (Action, AccountId) {
        let mut bytes = vec![0u8, 0u8]; // V1, code: None
        bytes.extend_from_slice(&2u32.to_le_bytes());
        for key in [b'b', b'a'] {
            bytes.extend_from_slice(&1u32.to_le_bytes());
            bytes.push(key);
            bytes.extend_from_slice(&0u32.to_le_bytes());
        }
        bytes.extend_from_slice(&0u32.to_le_bytes()); // access_keys: empty
        let unsorted = RawStateInit(bytes);
        let receiver = derive_universal_account_id(&unsorted);
        let action = Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: unsorted,
            deposit: Balance::ZERO,
        }));
        (action, receiver)
    }

    /// Only from `CanonicalUniversalStateInit` on is a non-canonical encoding rejected, and
    /// only in a newly created receipt: one built before it took effect was valid then, and
    /// failing it here would halt the chunk rather than fail an action.
    #[test]
    fn test_validate_universal_state_init_canonical_by_version() {
        use ValidateReceiptMode::{ExistingReceipt, NewReceipt};

        let limit = test_limit_config();
        let canonical_version = ProtocolFeature::CanonicalUniversalStateInit.protocol_version();
        let (action, receiver) = unsorted_state_init_action();
        let validate =
            |version, mode| validate_action_with_mode(&limit, &action, &receiver, version, mode);

        // Below it universal accounts are not on yet.
        let unsupported = Err(ActionsValidationError::UnsupportedProtocolFeature {
            protocol_feature: "UniversalAccounts".to_owned(),
            version: canonical_version - 1,
        });
        assert_eq!(validate(canonical_version - 1, NewReceipt), unsupported);
        assert_eq!(validate(canonical_version - 1, ExistingReceipt), unsupported);
        assert_eq!(
            validate(canonical_version, NewReceipt),
            Err(ActionsValidationError::MalformedUniversalStateInit)
        );
        assert_eq!(validate(canonical_version, ExistingReceipt), Ok(()));

        // Still malformed whatever the mode: it does not decode at all.
        let malformed = RawStateInit(vec![7, 7, 7]);
        let receiver = derive_universal_account_id(&malformed);
        let action = Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: malformed,
            deposit: Balance::ZERO,
        }));
        for (version, mode) in
            [(canonical_version, NewReceipt), (canonical_version, ExistingReceipt)]
        {
            assert_eq!(
                validate_action_with_mode(&limit, &action, &receiver, version, mode),
                Err(ActionsValidationError::MalformedUniversalStateInit),
                "version {version}, {mode:?}"
            );
        }
    }

    /// A non-canonical payload counts what it decodes to, at every version, so the receipt
    /// limits see what the fees see. It is the limit that turns it away here, and not the
    /// check that it is canonical, which comes after.
    #[test]
    fn test_validate_state_init_counts_non_canonical_counts_what_decodes() {
        let mut limit = test_limit_config();
        limit.max_state_init_entries = 1;
        let canonical_version = ProtocolFeature::CanonicalUniversalStateInit.protocol_version();
        let (action, receiver) = unsorted_state_init_action();
        let actions = [action];

        // Two entries against a limit of one.
        for version in [canonical_version - 1, canonical_version] {
            assert_eq!(
                validate_actions(&limit, &actions, &receiver, version),
                Err(ActionsValidationError::TotalNumberOfStateInitEntriesExceeded {
                    number_of_entries: 2,
                    limit: 1,
                }),
                "version {version}"
            );
        }
    }

    /// `copies` byte-identical state-init actions, all addressed to the receiver
    /// they derive to. The copies are the point: every action in a receipt shares
    /// its receiver and a state init has to derive to that receiver, so a receipt
    /// can carry many and pays for each.
    fn universal_state_init_actions(
        num_entries: u64,
        num_keys: u64,
        copies: usize,
    ) -> (Vec<Action>, AccountId) {
        let access_keys = (0..num_keys)
            .map(|i| SecretKey::from_seed(KeyType::ED25519, &format!("uaid-cap-{i}")))
            .map(|key| PublicKeyHandle::from(key.public_key()))
            .collect::<BTreeSet<_>>();
        assert_eq!(access_keys.len() as u64, num_keys, "seeds must give distinct keys");
        let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: state_init_data(num_entries),
            access_keys,
        });
        let actions = (0..copies)
            .map(|_| {
                Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                    state_init: state_init.to_raw(),
                    deposit: Balance::ZERO,
                }))
            })
            .collect_vec();
        (actions, state_init.derive_account_id())
    }

    fn deterministic_state_init_actions(
        num_entries: u64,
        copies: usize,
    ) -> (Vec<Action>, AccountId) {
        let state_init = DeterministicAccountStateInit::V1(DeterministicAccountStateInitV1 {
            code: GlobalContractIdentifier::AccountId("ft.near".parse().unwrap()),
            data: state_init_data(num_entries),
        });
        let actions = (0..copies)
            .map(|_| {
                Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                    state_init: state_init.clone(),
                    deposit: Balance::ZERO,
                }))
            })
            .collect_vec();
        (actions, derive_near_deterministic_account_id(&state_init))
    }

    fn state_init_data(num_entries: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
        (0..num_entries).map(|i| (i.to_le_bytes().to_vec(), Vec::new())).collect()
    }

    fn delegate_wrapping(receiver: &AccountId, inner: Vec<Action>) -> Action {
        let actions = inner.into_iter().map(|a| NonDelegateAction::try_from(a).unwrap()).collect();
        Action::Delegate(Box::new(SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: "bob.test.near".parse().unwrap(),
                receiver_id: receiver.clone(),
                actions,
                nonce: 19000001,
                max_block_height: 57,
                public_key: PublicKey::empty(KeyType::ED25519),
            },
            signature: Signature::default(),
        }))
    }

    /// Both state-init counts are bounded per *receipt*, by one check, and behave
    /// identically at the boundary. Driven from one table so the two cannot drift
    /// apart the way they once did: the key cap was enforced per action while the
    /// entry cap was per receipt, and one receipt could then commit 47,564 keys
    /// against a cap of 1,024.
    ///
    /// Each count is charged per unit. Entries cost 200 Ggas to execute, and each
    /// committed key is a full `AddKey` at the send rate too. Both land in the
    /// receipt's congestion gas whether or not they are ever burnt, so a
    /// per-action bound is simply multiplied by the action count.
    #[test]
    fn test_validate_state_init_counts() {
        let limit = test_limit_config();
        let version = ProtocolFeature::UniversalAccounts.protocol_version();
        let check = |(actions, receiver): (Vec<Action>, AccountId), mode| {
            validate_actions_with_mode(&limit, &actions, &receiver, version, mode)
        };

        type Build = fn(u64, usize) -> (Vec<Action>, AccountId);
        type TooMany = fn(u64, u64) -> ActionsValidationError;
        let entries_err: TooMany = |number_of_entries, limit| {
            ActionsValidationError::TotalNumberOfStateInitEntriesExceeded {
                number_of_entries,
                limit,
            }
        };
        let keys_err: TooMany = |number_of_keys, limit| {
            ActionsValidationError::TotalNumberOfStateInitKeysExceeded { number_of_keys, limit }
        };
        let cases: [(&str, u64, Build, TooMany); 3] = [
            (
                "deterministic entries",
                limit.max_state_init_entries,
                deterministic_state_init_actions,
                entries_err,
            ),
            (
                "universal entries",
                limit.max_state_init_entries,
                |n, copies| universal_state_init_actions(n, 0, copies),
                entries_err,
            ),
            (
                "universal keys",
                limit.max_universal_state_init_keys,
                |n, copies| universal_state_init_actions(0, n, copies),
                keys_err,
            ),
        ];

        for (name, max, build, too_many) in cases {
            use ValidateReceiptMode::{ExistingReceipt, NewReceipt};

            // One action: at the limit accepted, one unit over refused.
            assert_eq!(check(build(max, 1), NewReceipt), Ok(()), "{name}: at the limit");
            assert_eq!(
                check(build(max + 1, 1), NewReceipt),
                Err(too_many(max + 1, max)),
                "{name}: one over the limit",
            );

            // Several actions: the sum is what counts. Two halves fit, two halves
            // plus a unit each do not, though neither action is over on its own.
            let half = max / 2;
            assert_eq!(check(build(half, 2), NewReceipt), Ok(()), "{name}: two halves");
            assert_eq!(
                check(build(half + 1, 2), NewReceipt),
                Err(too_many(2 * (half + 1), max)),
                "{name}: two halves plus one each",
            );

            // The whole action budget spent on state inits buys no more. This is
            // the shape a per-action bound failed to stop.
            let copies = usize::try_from(limit.max_actions_per_receipt).unwrap();
            let per_action = max / copies as u64 + 1;
            assert_eq!(
                check(build(per_action, copies), NewReceipt),
                Err(too_many(per_action * copies as u64, max)),
                "{name}: the full action budget",
            );

            // A delegate's inner actions become their own receipt, but the outer
            // one prepays their fees, so the inner units count towards the outer
            // total. Neither list is over the limit alone.
            let (outer, receiver) = build(half + 1, 1);
            let (inner, inner_receiver) = build(half + 1, 1);
            let nested = [outer, vec![delegate_wrapping(&inner_receiver, inner)]].concat();
            assert_eq!(
                check((nested, receiver), NewReceipt),
                Err(too_many(2 * (half + 1), max)),
                "{name}: summed across a delegate",
            );

            // `DeterministicStateInit` predates these limits, so a receipt built
            // before they took effect has to keep executing. An incoming or
            // delayed receipt that fails validation is a `RuntimeError`, not an
            // action error, so enforcing this in `ExistingReceipt` mode would fail
            // the whole chunk.
            assert_eq!(
                check(build(max + 1, 1), ExistingReceipt),
                Ok(()),
                "{name}: tolerated in an existing receipt",
            );
        }
    }

    #[test]
    fn test_truncate_string() {
        fn check(input: &str, limit: usize, want: &str) {
            let got = truncate_string(input, limit);
            assert_eq!(got, want)
        }
        check("", 10, "");
        check("hello", 0, "");
        check("hello", 2, "he");
        check("hello", 4, "hell");
        check("hello", 5, "hello");
        check("hello", 6, "hello");
        check("hello", 10, "hello");
        // cspell:ignore привет
        check("привет", 3, "п");
    }

    #[test]
    fn test_validate_add_gas_key_valid() {
        let limit_config = test_limit_config();
        let num_nonces = 10; // Arbitrary number of nonces for testing
        validate_action(
            &limit_config,
            &Action::AddKey(Box::new(AddKeyAction {
                public_key: PublicKey::empty(KeyType::ED25519),
                access_key: AccessKey::gas_key_full_access(num_nonces),
            })),
            &"alice.near".parse().unwrap(),
            PROTOCOL_VERSION,
        )
        .expect("valid action");
    }

    #[test]
    fn test_validate_add_gas_key_invalid_num_nonces() {
        let limit_config = test_limit_config();
        let account_id: AccountId = "alice.near".parse().unwrap();
        let version = PROTOCOL_VERSION;
        // Valid number of nonces is between 1 and MAX_NONCES_FOR_GAS_KEY inclusive.
        // Test 0 nonces and num_nonces greater than the maximum allowed results in an error.
        for num_nonces in [0, AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY + 1] {
            assert_eq!(
                validate_action(
                    &limit_config,
                    &Action::AddKey(Box::new(AddKeyAction {
                        public_key: PublicKey::empty(KeyType::ED25519),
                        access_key: AccessKey::gas_key_full_access(num_nonces),
                    })),
                    &account_id,
                    version,
                )
                .unwrap_err(),
                ActionsValidationError::GasKeyInvalidNumNonces {
                    requested_nonces: num_nonces,
                    limit: AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY
                },
            );
        }
    }

    #[test]
    fn test_validate_add_gas_key_allowance_set() {
        let limit_config = test_limit_config();
        let num_nonces = 10; // Arbitrary number of nonces for testing
        let gas_key = AccessKey::gas_key_function_call(
            num_nonces,
            FunctionCallPermission {
                allowance: Some(Balance::from_yoctonear(1000)),
                receiver_id: "bob.near".parse().unwrap(),
                method_names: vec![],
            },
        );
        assert_eq!(
            validate_action(
                &limit_config,
                &Action::AddKey(Box::new(AddKeyAction {
                    public_key: PublicKey::empty(KeyType::ED25519),
                    access_key: gas_key,
                })),
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("expected an error"),
            ActionsValidationError::GasKeyFunctionCallAllowanceNotAllowed
        );
    }

    #[test]
    fn test_validate_add_gas_key_method_name_too_long() {
        let limit_config = test_limit_config();
        let num_nonces = 10; // Arbitrary number of nonces for testing
        let limit_length = limit_config.max_length_method_name;
        let permission = FunctionCallPermission {
            allowance: None,
            receiver_id: "bob.near".parse().unwrap(),
            method_names: vec!["A".repeat(limit_length as usize + 1)],
        };
        assert_eq!(
            validate_action(
                &limit_config,
                &Action::AddKey(Box::new(AddKeyAction {
                    public_key: PublicKey::empty(KeyType::ED25519),
                    access_key: AccessKey::gas_key_function_call(num_nonces, permission),
                })),
                &"alice.near".parse().unwrap(),
                PROTOCOL_VERSION,
            )
            .expect_err("expected an error"),
            ActionsValidationError::AddKeyMethodNameLengthExceeded {
                length: limit_length + 1,
                limit: limit_length
            }
        );
    }

    fn add_gas_key(num_nonces: NonceIndex) -> Action {
        Action::AddKey(Box::new(AddKeyAction {
            public_key: PublicKey::empty(KeyType::ED25519),
            access_key: AccessKey::gas_key_full_access(num_nonces),
        }))
    }

    fn delegate_adding_gas_key(num_nonces: NonceIndex) -> Action {
        Action::Delegate(Box::new(SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: alice_account(),
                receiver_id: alice_account(),
                actions: vec![add_gas_key(num_nonces).try_into().unwrap()],
                nonce: 1,
                max_block_height: 1000,
                public_key: PublicKey::empty(KeyType::ED25519),
            },
            signature: Signature::empty(KeyType::ED25519),
        }))
    }

    fn limit_config_at(protocol_version: ProtocolVersion) -> LimitConfig {
        RuntimeConfigStore::new().get_config(protocol_version).wasm_config.limit_config.clone()
    }

    #[test]
    fn test_validate_two_gas_keys_with_max_nonces_rejected_at_limit_version() {
        use ValidateReceiptMode::{ExistingReceipt, NewReceipt};
        let gas_key_nonce_limits_protocol_version = 89;
        let limit_config = limit_config_at(gas_key_nonce_limits_protocol_version);
        let check = |actions: &[Action], mode| {
            validate_actions_with_mode(
                &limit_config,
                actions,
                &alice_account(),
                gas_key_nonce_limits_protocol_version,
                mode,
            )
        };
        let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;
        let limit = limit_config.max_gas_key_nonces_added_per_receipt;
        let over_limit = Err(ActionsValidationError::TotalNumberOfGasKeyNoncesAddedExceeded {
            number_of_nonces: 2 * limit,
            limit,
        });

        let one_gas_key_with_max_nonces = [add_gas_key(max_nonces)];
        assert_eq!(check(&one_gas_key_with_max_nonces, NewReceipt), Ok(()));
        let too_many_nonces = max_nonces + 1;
        let one_gas_key_with_too_many_nonces = [add_gas_key(too_many_nonces)];
        assert_eq!(
            check(&one_gas_key_with_too_many_nonces, NewReceipt),
            Err(ActionsValidationError::GasKeyInvalidNumNonces {
                requested_nonces: too_many_nonces,
                limit: max_nonces,
            })
        );
        let two_gas_keys_with_max_nonces = [add_gas_key(max_nonces), add_gas_key(max_nonces)];
        assert_eq!(check(&two_gas_keys_with_max_nonces, NewReceipt), over_limit);
        assert_eq!(check(&two_gas_keys_with_max_nonces, ExistingReceipt), Ok(()));
        let gas_key_and_delegate_with_max_nonces =
            [add_gas_key(max_nonces), delegate_adding_gas_key(max_nonces)];
        assert_eq!(check(&gas_key_and_delegate_with_max_nonces, NewReceipt), over_limit);
    }

    #[test]
    fn test_validate_two_gas_keys_with_max_nonces_accepted_before_limit_version() {
        let protocol_version_before_gas_key_nonce_limits = 88;
        let limit_config = limit_config_at(protocol_version_before_gas_key_nonce_limits);
        let check = |actions: &[Action]| {
            validate_actions_with_mode(
                &limit_config,
                actions,
                &alice_account(),
                protocol_version_before_gas_key_nonce_limits,
                ValidateReceiptMode::NewReceipt,
            )
        };
        let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;

        let two_gas_keys_with_max_nonces = [add_gas_key(max_nonces), add_gas_key(max_nonces)];
        assert_eq!(check(&two_gas_keys_with_max_nonces), Ok(()));
        let gas_key_and_delegate_with_max_nonces =
            [add_gas_key(max_nonces), delegate_adding_gas_key(max_nonces)];
        assert_eq!(check(&gas_key_and_delegate_with_max_nonces), Ok(()));
    }
}
