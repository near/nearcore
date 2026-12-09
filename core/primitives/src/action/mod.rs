pub mod delegate;

use crate::borsh_bounded;
use crate::{
    deterministic_account_id::DeterministicAccountStateInit,
    trie_key::GlobalContractCodeIdentifier,
    universal_state_init::{RawStateInit, UniversalStateInit, state_init_counts},
};
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
use near_crypto::{PublicKey, StakingKey};
use near_primitives_core::account::AccessKey;
// This type used to be defined here, then moved to core primitives to give access to the vm
// runtime. Reexporting it here avoids breakage on depending crates.
pub use near_primitives_core::global_contract::GlobalContractIdentifier;
use near_primitives_core::types::{AccountId, Balance, Gas};
use near_schema_checker_lib::ProtocolSchema;
use serde_with::base64::Base64;
use serde_with::serde_as;
use std::fmt;
use std::sync::Arc;

pub fn base64(s: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(s)
}

/// An action that adds key with public key associated
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AddKeyAction {
    /// A public key which will be associated with an access_key
    pub public_key: PublicKey,
    /// An access key with the permission
    pub access_key: AccessKey,
}

/// Create account action
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CreateAccountAction {}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DeleteAccountAction {
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub beneficiary_id: AccountId,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DeleteKeyAction {
    /// A public key associated with the access_key to be deleted.
    pub public_key: PublicKey,
}

/// Deploy contract action
#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DeployContractAction {
    /// WebAssembly binary
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub code: Vec<u8>,
}

impl fmt::Debug for DeployContractAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeployContractAction")
            .field("code", &format_args!("{}", base64(&self.code)))
            .finish()
    }
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
    Debug,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[repr(u8)]
pub enum GlobalContractDeployMode {
    /// Contract is deployed under its code hash.
    /// Users will be able reference it by that hash.
    /// This effectively makes the contract immutable.
    CodeHash,
    /// Contract is deployed under the owner account id.
    /// Users will be able reference it by that account id.
    /// This allows the owner to update the contract for all its users.
    AccountId,
}

/// Deploy global contract action
#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DeployGlobalContractAction {
    /// WebAssembly binary
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub code: Arc<[u8]>,

    pub deploy_mode: GlobalContractDeployMode,
}

impl fmt::Debug for DeployGlobalContractAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeployGlobalContractAction")
            .field("code", &format_args!("{}", base64(&self.code)))
            .field("deploy_mode", &format_args!("{:?}", self.deploy_mode))
            .finish()
    }
}

impl From<GlobalContractCodeIdentifier> for GlobalContractIdentifier {
    fn from(identifier: GlobalContractCodeIdentifier) -> Self {
        match identifier {
            GlobalContractCodeIdentifier::CodeHash(hash) => {
                GlobalContractIdentifier::CodeHash(hash)
            }
            GlobalContractCodeIdentifier::AccountId(account_id) => {
                GlobalContractIdentifier::AccountId(account_id)
            }
        }
    }
}

/// Use global contract action
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
    Debug,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct UseGlobalContractAction {
    pub contract_identifier: GlobalContractIdentifier,
}

#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
    Debug,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DeterministicStateInitAction {
    pub state_init: DeterministicAccountStateInit,
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub deposit: Balance,
}

/// Create a `0u` universal account from its state init. The receiver id must
/// equal `derive_universal_account_id(state_init)`; the attached `deposit`
/// covers the new account's storage staking.
///
/// The state init travels as the bytes the producer serialized, because the
/// receiver id commits to exactly those bytes. The typed [`UniversalStateInit`]
/// is a decoded view of them, used where the state has to be installed or priced.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
    Debug,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct UniversalStateInitAction {
    pub state_init: RawStateInit,
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub deposit: Balance,
}

#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct FunctionCallAction {
    pub method_name: String,
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub args: Vec<u8>,
    pub gas: Gas,
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub deposit: Balance,
}

impl fmt::Debug for FunctionCallAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FunctionCallAction")
            .field("method_name", &format_args!("{}", self.method_name))
            .field("args", &format_args!("{}", base64(&self.args)))
            .field("gas", &format_args!("{}", self.gas))
            .field("deposit", &format_args!("{}", self.deposit))
            .finish()
    }
}

/// An action which stakes signer_id tokens and setup's validator public key
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StakeAction {
    /// Amount of tokens to stake.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub stake: Balance,
    /// Validator key which will be used to sign transactions on behalf of signer_id
    pub public_key: StakingKey,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TransferAction {
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub deposit: Balance,
}

/// Transfer NEAR to a gas key's balance
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TransferToGasKeyAction {
    /// The public key of the gas key to fund
    pub public_key: PublicKey,
    /// Amount of NEAR to transfer to the gas key
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub deposit: Balance,
}

/// Withdraw NEAR from a gas key's balance to the account.
///
/// This action must only be available via transactions, not via contract execution
/// (there is no corresponding promise batch action host function).
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct WithdrawFromGasKeyAction {
    /// The public key of the gas key to withdraw from
    pub public_key: PublicKey,
    /// Amount of NEAR to transfer from the gas key
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub amount: Balance,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    strum::AsRefStr,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum Action {
    /// Create an (sub)account using a transaction `receiver_id` as an ID for
    /// a new account ID must pass validation rules described here
    /// <https://nomicon.io/DataStructures/Account>.
    CreateAccount(CreateAccountAction) = 0,
    /// Sets a Wasm code to a receiver_id
    DeployContract(DeployContractAction) = 1,
    FunctionCall(Box<FunctionCallAction>) = 2,
    Transfer(TransferAction) = 3,
    Stake(Box<StakeAction>) = 4,
    AddKey(Box<AddKeyAction>) = 5,
    DeleteKey(Box<DeleteKeyAction>) = 6,
    DeleteAccount(DeleteAccountAction) = 7,
    Delegate(Box<delegate::SignedDelegateAction>) = 8,
    DeployGlobalContract(DeployGlobalContractAction) = 9,
    UseGlobalContract(Box<UseGlobalContractAction>) = 10,
    DeterministicStateInit(Box<DeterministicStateInitAction>) = 11,
    TransferToGasKey(Box<TransferToGasKeyAction>) = 12,
    WithdrawFromGasKey(Box<WithdrawFromGasKeyAction>) = 13,
    /// Meta transaction carrying a `DelegateActionV2`, which supports gas keys.
    DelegateV2(Box<delegate::VersionedSignedDelegateAction>) = 14,
    UniversalStateInit(Box<UniversalStateInitAction>) = 15,
}

const _: () = assert!(
    // 1 word for tag plus the largest variant `DeployContractAction` which is a 3-word `Vec`.
    // The `<=` check covers platforms that have pointers smaller than 8 bytes as well as random
    // freak night lies that somehow find a way to pack everything into one less word.
    std::mem::size_of::<Action>() <= 32,
    "Action <= 32 bytes for performance reasons, see #9451"
);

impl Action {
    pub fn function_call(
        method_name: impl Into<String>,
        args: impl Into<Vec<u8>>,
        gas: Gas,
    ) -> Self {
        Self::function_call_with_deposit(method_name, args, gas, Balance::ZERO)
    }

    pub fn function_call_with_deposit(
        method_name: impl Into<String>,
        args: impl Into<Vec<u8>>,
        gas: Gas,
        deposit: Balance,
    ) -> Self {
        Action::FunctionCall(Box::new(FunctionCallAction {
            method_name: method_name.into(),
            args: args.into(),
            gas,
            deposit,
        }))
    }

    pub fn stake(stake: Balance, public_key: impl Into<StakingKey>) -> Self {
        Action::Stake(Box::new(StakeAction { stake, public_key: public_key.into() }))
    }

    /// Whether this is a delegate action (meta transaction). Delegate actions
    /// must not be nested inside one another, so this is the single predicate
    /// the nesting guard and JSON schema filter rely on. Exhaustive by design:
    /// a new variant must be classified here.
    pub fn is_delegate(&self) -> bool {
        match self {
            Action::Delegate(_) | Action::DelegateV2(_) => true,
            Action::CreateAccount(_)
            | Action::DeployContract(_)
            | Action::FunctionCall(_)
            | Action::Transfer(_)
            | Action::Stake(_)
            | Action::AddKey(_)
            | Action::DeleteKey(_)
            | Action::DeleteAccount(_)
            | Action::DeployGlobalContract(_)
            | Action::UseGlobalContract(_)
            | Action::DeterministicStateInit(_)
            | Action::UniversalStateInit(_)
            | Action::TransferToGasKey(_)
            | Action::WithdrawFromGasKey(_) => false,
        }
    }

    pub fn get_prepaid_gas(&self) -> Gas {
        match self {
            Action::FunctionCall(a) => a.gas,
            _ => Gas::ZERO,
        }
    }
    pub fn get_deposit_balance(&self) -> Balance {
        match self {
            Action::FunctionCall(a) => a.deposit,
            Action::Transfer(a) => a.deposit,
            Action::DeterministicStateInit(a) => a.deposit,
            Action::UniversalStateInit(a) => a.deposit,
            Action::TransferToGasKey(a) => a.deposit,
            _ => Balance::ZERO,
        }
    }

    /// Returns `true` if this action carries (anywhere in its structure) a
    /// post-quantum public key or signature.
    ///
    /// Two layers of exhaustive matching by design: the outer match over
    /// `Action` variants forces a compile-time decision when a new variant
    /// is added; `KeyType::is_post_quantum` forces the same for any new
    /// signature scheme. Do not collapse the action arms into a wildcard.
    pub fn post_quantum_signatures_required(&self) -> bool {
        match self {
            // No key material on the wire.
            Action::CreateAccount(_)
            | Action::DeployContract(_)
            | Action::FunctionCall(_)
            | Action::Transfer(_)
            | Action::DeleteAccount(_)
            | Action::DeployGlobalContract(_)
            | Action::UseGlobalContract(_)
            | Action::DeterministicStateInit(_) => false,
            // Installs access keys as handles; any of them may be an ML-DSA-65 hash.
            // A state init that does not decode carries no keys as far as this is
            // concerned; it is rejected by action validation before it can run.
            Action::UniversalStateInit(a) => UniversalStateInit::from_raw_lenient(&a.state_init)
                .is_ok_and(|state_init| {
                    state_init
                        .access_keys()
                        .iter()
                        .any(|handle| handle.key_type().is_post_quantum())
                }),
            // A hybrid staking key carries only the hash of a post-quantum key, and it is
            // not verified against anything.
            Action::Stake(a) => match &a.public_key {
                StakingKey::Unsupported(public_key) => public_key.key_type().is_post_quantum(),
                StakingKey::Ed25519(_) | StakingKey::Hybrid { .. } => false,
            },
            // Each of these carries a single pubkey.
            Action::AddKey(a) => a.public_key.key_type().is_post_quantum(),
            Action::DeleteKey(a) => a.public_key.key_type().is_post_quantum(),
            Action::TransferToGasKey(a) => a.public_key.key_type().is_post_quantum(),
            Action::WithdrawFromGasKey(a) => a.public_key.key_type().is_post_quantum(),
            // Recursive: a delegate action carries an inner signer pubkey,
            // its signature, and a nested set of actions; any of them can
            // transport post-quantum key material.
            Action::Delegate(sda) => {
                sda.delegate_action.public_key.key_type().is_post_quantum()
                    || sda.signature.key_type().is_post_quantum()
                    || sda
                        .delegate_action
                        .get_actions()
                        .iter()
                        .any(Action::post_quantum_signatures_required)
            }
            Action::DelegateV2(sda) => {
                sda.delegate_action.public_key().key_type().is_post_quantum()
                    || sda.signature.key_type().is_post_quantum()
                    || sda
                        .delegate_action
                        .get_actions()
                        .iter()
                        .any(Action::post_quantum_signatures_required)
            }
        }
    }

    /// The state-init counts this action makes the receipt it belongs to pay
    /// execution fees for.
    ///
    /// Both counts come back together on purpose. Each needs the same borsh
    /// decode of the payload, and keeping them in one accessor is what stops the
    /// two limits drifting apart.
    ///
    /// Exhaustive by design, so that a new action variant has to make the
    /// decision explicitly rather than silently counting as zero. Do not
    /// collapse the arms into a wildcard.
    pub fn state_init_counts(&self) -> StateInitCounts {
        match self {
            // Carries a state init directly. A payload that does not decode
            // describes nothing as far as this is concerned; it is rejected by
            // action validation before it can run.
            Action::DeterministicStateInit(a) => {
                StateInitCounts { entries: a.state_init.data().len() as u64, keys: 0 }
            }
            Action::UniversalStateInit(a) => {
                let counts = state_init_counts(&a.state_init);
                StateInitCounts { entries: counts.num_entries, keys: counts.num_keys }
            }
            // Recursive: the inner actions become their own receipt, but the
            // outer one prepays their fees, so their counts are part of what it
            // reserves.
            Action::Delegate(sda) => sda
                .delegate_action
                .get_actions()
                .iter()
                .map(Action::state_init_counts)
                .fold(StateInitCounts::ZERO, StateInitCounts::saturating_add),
            Action::DelegateV2(sda) => sda
                .delegate_action
                .get_actions()
                .iter()
                .map(Action::state_init_counts)
                .fold(StateInitCounts::ZERO, StateInitCounts::saturating_add),
            // No state init anywhere in these.
            Action::CreateAccount(_)
            | Action::DeployContract(_)
            | Action::FunctionCall(_)
            | Action::Transfer(_)
            | Action::Stake(_)
            | Action::AddKey(_)
            | Action::DeleteKey(_)
            | Action::DeleteAccount(_)
            | Action::DeployGlobalContract(_)
            | Action::UseGlobalContract(_)
            | Action::TransferToGasKey(_)
            | Action::WithdrawFromGasKey(_) => StateInitCounts::ZERO,
        }
    }

    /// The gas key nonces this action adds, which the receipt it belongs to pays
    /// execution fees for.
    ///
    /// Exhaustive by design, like [`Action::state_init_counts`]. Do not collapse
    /// the arms into a wildcard.
    pub fn num_gas_key_nonces_added(&self) -> u64 {
        match self {
            Action::AddKey(add_key) => {
                add_key.access_key.gas_key_info().map_or(0, |info| info.num_nonces as u64)
            }
            // Recursive for the same reason as `state_init_counts`: the outer
            // receipt prepays the inner actions' fees.
            Action::Delegate(sda) => sda
                .delegate_action
                .get_actions()
                .iter()
                .map(Action::num_gas_key_nonces_added)
                .fold(0, u64::saturating_add),
            Action::DelegateV2(sda) => sda
                .delegate_action
                .get_actions()
                .iter()
                .map(Action::num_gas_key_nonces_added)
                .fold(0, u64::saturating_add),
            // `UniversalStateInit` commits full-access keys only.
            Action::CreateAccount(_)
            | Action::DeployContract(_)
            | Action::FunctionCall(_)
            | Action::Transfer(_)
            | Action::Stake(_)
            | Action::DeleteKey(_)
            | Action::DeleteAccount(_)
            | Action::DeployGlobalContract(_)
            | Action::UseGlobalContract(_)
            | Action::DeterministicStateInit(_)
            | Action::UniversalStateInit(_)
            | Action::TransferToGasKey(_)
            | Action::WithdrawFromGasKey(_) => 0,
        }
    }
}

/// What the state-init actions of one receipt commit to, summed.
///
/// Both counts are bounded per receipt rather than per action, because every
/// action in a receipt shares its receiver and a state init has to derive to that
/// receiver: a receipt can carry many byte-identical copies and pays for each.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StateInitCounts {
    /// Storage entries, priced at `..._state_init_per_entry`.
    pub entries: u64,
    /// Committed access keys, priced at `add_full_access_key`.
    pub keys: u64,
}

impl StateInitCounts {
    pub const ZERO: Self = Self { entries: 0, keys: 0 };

    pub fn saturating_add(self, other: Self) -> Self {
        Self {
            entries: self.entries.saturating_add(other.entries),
            keys: self.keys.saturating_add(other.keys),
        }
    }
}

impl From<CreateAccountAction> for Action {
    fn from(create_account_action: CreateAccountAction) -> Self {
        Self::CreateAccount(create_account_action)
    }
}

impl From<DeployContractAction> for Action {
    fn from(deploy_contract_action: DeployContractAction) -> Self {
        Self::DeployContract(deploy_contract_action)
    }
}

impl From<DeployGlobalContractAction> for Action {
    fn from(deploy_global_contract_action: DeployGlobalContractAction) -> Self {
        Self::DeployGlobalContract(deploy_global_contract_action)
    }
}

impl From<FunctionCallAction> for Action {
    fn from(function_call_action: FunctionCallAction) -> Self {
        Self::FunctionCall(Box::new(function_call_action))
    }
}

impl From<TransferAction> for Action {
    fn from(transfer_action: TransferAction) -> Self {
        Self::Transfer(transfer_action)
    }
}

impl From<StakeAction> for Action {
    fn from(stake_action: StakeAction) -> Self {
        Self::Stake(Box::new(stake_action))
    }
}

impl From<AddKeyAction> for Action {
    fn from(add_key_action: AddKeyAction) -> Self {
        Self::AddKey(Box::new(add_key_action))
    }
}

impl From<DeleteKeyAction> for Action {
    fn from(delete_key_action: DeleteKeyAction) -> Self {
        Self::DeleteKey(Box::new(delete_key_action))
    }
}

impl From<DeleteAccountAction> for Action {
    fn from(delete_account_action: DeleteAccountAction) -> Self {
        Self::DeleteAccount(delete_account_action)
    }
}

impl From<TransferToGasKeyAction> for Action {
    fn from(action: TransferToGasKeyAction) -> Self {
        Self::TransferToGasKey(Box::new(action))
    }
}

impl From<WithdrawFromGasKeyAction> for Action {
    fn from(action: WithdrawFromGasKeyAction) -> Self {
        Self::WithdrawFromGasKey(Box::new(action))
    }
}
