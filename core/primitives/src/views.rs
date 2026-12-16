//! This module defines "stable" internal API to view internal data using view_client.
//!
//! These types should only change when we cannot avoid this. Thus, when the counterpart internal
//! type gets changed, the view should preserve the old shape and only re-map the necessary bits
//! from the source structure in the relevant `From<SourceStruct>` impl.
use crate::account::{AccessKey, AccessKeyPermission, Account, FunctionCallPermission};
use crate::action::delegate::{
    DelegateAction, SignedDelegateAction, VersionedDelegateActionPayload,
    VersionedSignedDelegateAction,
};
use crate::action::{
    DeployGlobalContractAction, DeterministicStateInitAction, GlobalContractDeployMode,
    GlobalContractIdentifier, TransferToGasKeyAction, UniversalStateInitAction,
    UseGlobalContractAction, WithdrawFromGasKeyAction,
};
use crate::bandwidth_scheduler::BandwidthRequests;
use crate::block::{Block, BlockHeader, Tip};
use crate::block_header::{BlockHeaderInnerLite, BlockHeaderInnerLiteV2};
use crate::borsh_bounded;
use crate::challenge::SlashedValidator;
use crate::congestion_info::{CongestionInfo, CongestionInfoV1};
use crate::errors::TxExecutionError;
use crate::hash::{CryptoHash, hash};
use crate::merkle::{MerklePath, combine_hash};
use crate::network::PeerId;
use crate::profile_data_v3::ProfileDataV3;
use crate::receipt::{
    ActionReceipt, ActionReceiptV2, ActionReceiptV3, AuthorizationContext, CreationProtocolVersion,
    DataReceipt, DataReceiver, GlobalContractDistributionReceipt, Receipt, ReceiptEnum, ReceiptV0,
    VersionedActionReceipt, VersionedReceiptEnum,
};
use crate::serialize::dec_format;
use crate::sharding::shard_chunk_header_inner::{ShardChunkHeaderInnerV4, ShardChunkHeaderInnerV5};
use crate::sharding::{
    ChunkHash, ShardChunk, ShardChunkHeader, ShardChunkHeaderInner, ShardChunkHeaderInnerV2,
    ShardChunkHeaderInnerV3, ShardChunkHeaderV3,
};
use crate::state_part::StatePartIndex;
use crate::stateless_validation::chunk_endorsements_bitmap::ChunkEndorsementsBitmap;
use crate::transaction::{
    Action, AddKeyAction, CreateAccountAction, DeleteAccountAction, DeleteKeyAction,
    DeployContractAction, ECC_ESCAPE_BYTE, EccTransaction, ExecutionMetadata, ExecutionOutcome,
    ExecutionOutcomeWithIdAndProof, ExecutionStatus, NonceMode, PartialExecutionOutcome,
    PartialExecutionStatus, SignedTransaction, TransactionEnvelope, TransferAction,
};
use crate::trie_key::TrieKey;
use crate::trie_split::TrieSplit;
use crate::types::{
    AccountId, AccountWithPublicKey, Balance, BlockHeight, ChunkExecutionRoots, EpochHeight,
    EpochId, FunctionArgs, Gas, Nonce, NumBlocks, ShardId, SpiceChunkEndorsementStats,
    StateChangeCause, StateChangeKind, StateChangeValue, StateChangeWithCause, StateChangesRequest,
    StateRoot, StorageUsage, StoreKey, StoreValue, ValidatorKickoutReason,
};
use crate::universal_state_init::RawStateInit;
use crate::utils::create_ecc_outcome_id;
use crate::version::{ProtocolVersion, Version};
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize, Budget};
use near_crypto::{
    MlDsa65PublicKeyHandle, PublicKey, PublicKeyHandle, PublicKeyOrHandle, Signature,
};
use near_fmt::{AbbrBytes, Slice};
use near_parameters::config::CongestionControlConfig;
use near_parameters::view::CongestionControlConfigView;
use near_parameters::{ActionCosts, ExtCosts};
use near_primitives_core::account::{AccountContract, AccountState, GasKeyInfo};
use near_primitives_core::deterministic_account_id::{
    DeterministicAccountStateInit, DeterministicAccountStateInitV1,
};
use near_primitives_core::types::NonceIndex;
use near_time::Utc;
use serde_with::base64::Base64;
use serde_with::rust::double_option;
use serde_with::serde_as;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::{Error as IoError, Read, Write};
use std::num::NonZeroU32;
use std::ops::Range;
use std::sync::Arc;
use strum::IntoEnumIterator;
use validator_stake_view::ValidatorStakeView;

/// A view of the account
#[derive(serde::Serialize, serde::Deserialize, Debug, Eq, PartialEq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccountView {
    /// Liquid (non-staked) account balance, in yoctoNEAR.
    pub amount: Balance,
    /// Staked balance locked for validation, in yoctoNEAR.
    pub locked: Balance,
    /// Hash of the deployed contract code; the all-`1`s hash when no contract is deployed.
    pub code_hash: CryptoHash,
    /// Total storage used by the account, in bytes.
    pub storage_usage: StorageUsage,
    /// Deprecated and unused. TODO(2271): remove.
    #[serde(default)]
    pub storage_paid_at: BlockHeight,
    /// Set when the account uses a global contract referenced by code hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_contract_hash: Option<CryptoHash>,
    /// Set when the account uses a global contract referenced by the deploying account id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_contract_account_id: Option<AccountId>,
    /// Whether the account is initialized. Only a universal account can be
    /// uninitialized: it has no access keys, code or data until a
    /// `UniversalStateInit` arrives. Omitted for initialized accounts.
    #[serde(default, skip_serializing_if = "AccountState::is_initialized")]
    pub state: AccountState,
    /// The account's current bootstrap nonce, present only while it is
    /// uninitialized. A self-signed state init, the one transaction such an
    /// account can send, must use exactly `bootstrap_nonce + 1`. This is the
    /// only way for a client to learn it: there is no access key to query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_nonce: Option<Nonce>,
}

/// A view of the contract code.
#[serde_as]
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ContractCodeView {
    #[serde(rename = "code_base64")]
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub code: Vec<u8>,
    pub hash: CryptoHash,
}

impl From<&Account> for AccountView {
    fn from(account: &Account) -> Self {
        let (global_contract_hash, global_contract_account_id) =
            match account.contract().into_owned() {
                AccountContract::Global(contract) => (Some(contract), None),
                AccountContract::GlobalByAccount(account_id) => (None, Some(account_id)),
                AccountContract::Local(_) | AccountContract::None => (None, None),
            };
        AccountView {
            amount: account.amount(),
            locked: account.locked(),
            code_hash: account.local_contract_hash().unwrap_or_default(),
            storage_usage: account.storage_usage(),
            storage_paid_at: 0,
            global_contract_hash,
            global_contract_account_id,
            state: account.state(),
            bootstrap_nonce: account.bootstrap_nonce(),
        }
    }
}

impl From<Account> for AccountView {
    fn from(account: Account) -> Self {
        (&account).into()
    }
}

/// Describes the permission scope for an access key. Whether it is a function call or a full access key.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Debug,
    Eq,
    PartialEq,
    Clone,
    serde::Serialize,
    serde::Deserialize,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum AccessKeyPermissionView {
    FunctionCall {
        #[borsh(deserialize_with_bounded = "borsh_bounded::option_balance")]
        allowance: Option<Balance>,
        receiver_id: String,
        method_names: Vec<String>,
    } = 0,
    FullAccess = 1,
    GasKeyFunctionCall {
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        balance: Balance,
        num_nonces: NonceIndex,
        #[borsh(deserialize_with_bounded = "borsh_bounded::option_balance")]
        allowance: Option<Balance>,
        receiver_id: String,
        method_names: Vec<String>,
    } = 2,
    GasKeyFullAccess {
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        balance: Balance,
        num_nonces: NonceIndex,
    } = 3,
}

impl From<AccessKeyPermission> for AccessKeyPermissionView {
    fn from(permission: AccessKeyPermission) -> Self {
        match permission {
            AccessKeyPermission::FunctionCall(func_call) => AccessKeyPermissionView::FunctionCall {
                allowance: func_call.allowance,
                receiver_id: func_call.receiver_id,
                method_names: func_call.method_names,
            },
            AccessKeyPermission::FullAccess => AccessKeyPermissionView::FullAccess,
            AccessKeyPermission::GasKeyFunctionCall(gas_key_info, func_call) => {
                AccessKeyPermissionView::GasKeyFunctionCall {
                    balance: gas_key_info.balance,
                    num_nonces: gas_key_info.num_nonces,
                    allowance: func_call.allowance,
                    receiver_id: func_call.receiver_id,
                    method_names: func_call.method_names,
                }
            }
            AccessKeyPermission::GasKeyFullAccess(gas_key_info) => {
                AccessKeyPermissionView::GasKeyFullAccess {
                    balance: gas_key_info.balance,
                    num_nonces: gas_key_info.num_nonces,
                }
            }
        }
    }
}

impl From<AccessKeyPermissionView> for AccessKeyPermission {
    fn from(view: AccessKeyPermissionView) -> Self {
        match view {
            AccessKeyPermissionView::FunctionCall { allowance, receiver_id, method_names } => {
                AccessKeyPermission::FunctionCall(FunctionCallPermission {
                    allowance,
                    receiver_id,
                    method_names,
                })
            }
            AccessKeyPermissionView::FullAccess => AccessKeyPermission::FullAccess,
            AccessKeyPermissionView::GasKeyFunctionCall {
                balance,
                num_nonces,
                allowance,
                receiver_id,
                method_names,
            } => AccessKeyPermission::GasKeyFunctionCall(
                GasKeyInfo { balance, num_nonces },
                FunctionCallPermission { allowance, receiver_id, method_names },
            ),
            AccessKeyPermissionView::GasKeyFullAccess { balance, num_nonces } => {
                AccessKeyPermission::GasKeyFullAccess(GasKeyInfo { balance, num_nonces })
            }
        }
    }
}

/// Describes access key permission scope and nonce.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Debug,
    Eq,
    PartialEq,
    Clone,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccessKeyView {
    /// Current nonce; each transaction signed with this key must use a strictly greater value.
    pub nonce: Nonce,
    /// Access scope: full access, or a function-call permission with an optional allowance and method/receiver limits.
    pub permission: AccessKeyPermissionView,
}

impl From<AccessKey> for AccessKeyView {
    fn from(access_key: AccessKey) -> Self {
        Self { nonce: access_key.nonce, permission: access_key.permission.into() }
    }
}

impl From<AccessKeyView> for AccessKey {
    fn from(view: AccessKeyView) -> Self {
        Self { nonce: view.nonce, permission: view.permission.into() }
    }
}

/// Item of the state, key and value are serialized in base64 and proof for inclusion of given state item.
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateItem {
    pub key: StoreKey,
    pub value: StoreValue,
}

/// Resulting state values for a view state query request
#[serde_as]
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ViewStateResult {
    pub values: Vec<StateItem>,
    #[serde_as(as = "Vec<Base64>")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schemars", schemars(with = "Vec<String>"))]
    pub proof: Vec<Arc<[u8]>>,
    /// Cursor to resume from: present when more entries remain, absent when the listing is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_key: Option<StoreKey>,
}

/// A result returned by contract method
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone, Default)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CallResult {
    pub result: Vec<u8>,
    pub logs: Vec<String>,
}

/// Describes information about an access key including its on-trie
/// identifier. For ed25519/secp256k1 access keys the `public_key` field
/// is the full public key (string form unchanged from before); for
/// ML-DSA-65 access keys it is a `ml-dsa-65-hash:...` SHA3-256 digest
/// (the full pubkey is not stored on-chain).
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccessKeyInfoView {
    pub public_key: PublicKeyHandle,
    pub access_key: AccessKeyView,
}

impl AccessKeyInfoView {
    /// Build an `AccessKeyInfoView` from anything convertible into
    /// `PublicKeyHandle` (notably `PublicKey`). Encapsulates the conversion
    /// so call sites can pass a `PublicKey` directly without
    /// remembering the `.into()`.
    pub fn new(public_key: impl Into<PublicKeyHandle>, access_key: AccessKeyView) -> Self {
        Self { public_key: public_key.into(), access_key }
    }
}

/// Lists access keys
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccessKeyList {
    pub keys: Vec<AccessKeyInfoView>,
    /// Pagination cursor. When `Some`, the listing was truncated and the caller
    /// should issue another request with `after_key` set to this handle to fetch
    /// the next page. `None` means this was the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_key: Option<PublicKeyHandle>,
}

impl FromIterator<AccessKeyInfoView> for AccessKeyList {
    fn from_iter<I: IntoIterator<Item = AccessKeyInfoView>>(iter: I) -> Self {
        Self { keys: iter.into_iter().collect(), last_key: None }
    }
}

/// Gas key nonces view returned by the `view_gas_key_nonces` RPC query.
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct GasKeyNoncesView {
    pub nonces: Vec<Nonce>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct KnownPeerStateView {
    pub peer_id: PeerId,
    pub status: String,
    pub addr: String,
    pub first_seen: i64,
    pub last_seen: i64,
    pub last_attempt: Option<(i64, String)>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ConnectionInfoView {
    pub peer_id: PeerId,
    pub addr: String,
    pub time_established: i64,
    pub time_connected_until: i64,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SnapshotHostInfoView {
    pub peer_id: PeerId,
    pub sync_hash: CryptoHash,
    pub epoch_height: u64,
    pub shards: Vec<u64>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum QueryResponseKind {
    ViewAccount(AccountView),
    ViewCode(ContractCodeView),
    ViewState(ViewStateResult),
    CallResult(CallResult),
    AccessKey(AccessKeyView),
    AccessKeyList(AccessKeyList),
    GasKeyNonces(GasKeyNoncesView),
}

/// The initial state of a `0s` or `0u` account, as its state-init action carries it.
#[serde_as]
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum StateInitView {
    Deterministic {
        code: GlobalContractIdentifierView,
        #[serde_as(as = "BTreeMap<Base64, Base64>")]
        #[cfg_attr(feature = "schemars", schemars(with = "BTreeMap<String, String>"))]
        data: BTreeMap<Vec<u8>, Vec<u8>>,
    },
    Universal(RawStateInit),
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "request_type", rename_all = "snake_case")]
pub enum QueryRequest {
    ViewAccount {
        account_id: AccountId,
    },
    ViewCode {
        account_id: AccountId,
    },
    ViewState {
        account_id: AccountId,
        #[serde(rename = "prefix_base64")]
        prefix: StoreKey,
        #[serde(default, rename = "after_key_base64", skip_serializing_if = "Option::is_none")]
        after_key: Option<StoreKey>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<NonZeroU32>,
        #[serde(default, skip_serializing_if = "is_false")]
        include_proof: bool,
    },
    ViewAccessKey {
        account_id: AccountId,
        public_key: PublicKeyOrHandle,
    },
    ViewAccessKeyList {
        account_id: AccountId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_key: Option<PublicKeyHandle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<NonZeroU32>,
    },
    ViewGasKeyNonces {
        account_id: AccountId,
        public_key: PublicKeyOrHandle,
    },
    CallFunction {
        account_id: AccountId,
        method_name: String,
        #[serde(rename = "args_base64")]
        args: FunctionArgs,
        /// Runs the call as if this were installed, unless the account already has its state.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_init: Option<StateInitView>,
    },
    ViewGlobalContractCode {
        code_hash: CryptoHash,
    },
    ViewGlobalContractCodeByAccountId {
        account_id: AccountId,
    },
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct QueryResponse {
    pub kind: QueryResponseKind,
    pub block_height: BlockHeight,
    pub block_hash: CryptoHash,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StatusSyncInfo {
    pub latest_block_hash: CryptoHash,
    pub latest_block_height: BlockHeight,
    pub latest_state_root: CryptoHash,
    #[serde(with = "near_time::serde_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub latest_block_time: Utc,
    pub syncing: bool,
    pub earliest_block_hash: Option<CryptoHash>,
    pub earliest_block_height: Option<BlockHeight>,
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub earliest_block_time: Option<Utc>,
    pub epoch_id: Option<EpochId>,
    pub epoch_start_height: Option<BlockHeight>,
}

// TODO: add more information to ValidatorInfo
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ValidatorInfo {
    pub account_id: AccountId,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PeerInfoView {
    pub addr: String,
    pub account_id: Option<AccountId>,
    pub height: Option<BlockHeight>,
    pub block_hash: Option<CryptoHash>,
    pub is_highest_block_invalid: bool,
    pub tracked_shards: Vec<ShardId>,
    pub archival: bool,
    pub peer_id: PublicKey,
    pub received_bytes_per_sec: u64,
    pub sent_bytes_per_sec: u64,
    pub last_time_peer_requested_millis: u64,
    pub last_time_received_message_millis: u64,
    pub connection_established_time_millis: u64,
    pub is_outbound_peer: bool,
    /// Connection nonce.
    pub nonce: u64,
}

/// Information about a Producer: its account name, peer_id and a list of connected peers that
/// the node can use to send message for this producer.
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct KnownProducerView {
    pub account_id: AccountId,
    pub peer_id: PublicKey,
    pub next_hops: Option<Vec<PublicKey>>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Tier1ProxyView {
    pub addr: std::net::SocketAddr,
    pub peer_id: PublicKey,
}

/// AccountData is a piece of global state that a validator
/// signs and broadcasts to the network.
///
/// It is essentially the data that a validator wants to share with the network.
/// All the nodes in the network are collecting the account data
/// broadcasted by the validators.
/// Since the number of the validators is bounded and their
/// identity is known (and the maximal size of allowed AccountData is bounded)
/// the global state that is distributed in the form of AccountData is bounded
/// as well.
/// Find more information in the docs [here](https://github.com/near/nearcore/blob/560f7fc8f4b3106e0d5d46050688610b1f104ac6/chain/client/src/client.rs#L2232)
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccountDataView {
    /// ID of the node that handles the account key (aka validator key).
    pub peer_id: PublicKey,
    /// Proxy nodes that are directly connected to the validator node
    /// (this list may include the validator node itself).
    /// TIER1 nodes should connect to one of the proxies to sent TIER1
    /// messages to the validator.
    pub proxies: Vec<Tier1ProxyView>,
    /// Account key of the validator signing this AccountData.
    pub account_key: PublicKey,
    /// UTC timestamp of when the AccountData has been signed.
    #[serde(with = "near_time::serde_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub timestamp: Utc,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct NetworkInfoView {
    pub peer_max_count: u32,
    pub num_connected_peers: usize,
    pub connected_peers: Vec<PeerInfoView>,
    pub known_producers: Vec<KnownProducerView>,
    pub tier1_accounts_keys: Vec<PublicKey>,
    pub tier1_accounts_data: Vec<AccountDataView>,
    pub tier1_connections: Vec<PeerInfoView>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum EpochSyncStatusView {
    NotStarted,
    InProgress { source_peer_height: BlockHeight, source_peer_id: String, attempt_time: String },
    Done,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum SyncStatusView {
    /// Initial state. Not enough peers to do anything yet.
    AwaitingPeers,
    /// Not syncing / Done syncing.
    NoSync,
    /// Syncing using light-client headers to a recent epoch
    EpochSync(EpochSyncStatusView),
    /// Downloading block headers for fast sync.
    HeaderSync {
        start_height: BlockHeight,
        current_height: BlockHeight,
        highest_height: BlockHeight,
    },
    /// State sync, with different states of state sync for different shards.
    StateSync(StateSyncStatusView),
    /// Download and process blocks until the head reaches the head of the network.
    BlockSync {
        start_height: BlockHeight,
        current_height: BlockHeight,
        highest_height: BlockHeight,
    },
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateSyncStatusView {
    pub sync_hash: CryptoHash,
    pub shard_sync_status: HashMap<ShardId, String>,
    pub download_tasks: Vec<String>,
    pub computation_tasks: Vec<String>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PeerStoreView {
    pub peer_states: Vec<KnownPeerStateView>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct RecentOutboundConnectionsView {
    pub recent_outbound_connections: Vec<ConnectionInfoView>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SnapshotHostsView {
    pub hosts: Vec<SnapshotHostInfoView>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EdgeView {
    pub peer0: PeerId,
    pub peer1: PeerId,
    pub nonce: u64,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct NetworkGraphView {
    pub edges: Vec<EdgeView>,
    pub next_hops: HashMap<PeerId, Vec<PeerId>>,
}

/// Status of the [catchup](https://near.github.io/nearcore/architecture/how/sync.html#catchup) process
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CatchupStatusView {
    // This is the first block of the epoch that we are catching up
    pub sync_block_hash: CryptoHash,
    pub sync_block_height: BlockHeight,
    // Status of all shards that need to sync
    pub shard_sync_status: HashMap<ShardId, String>,
    // Blocks that we need to catchup, if it is empty, it means catching up is done
    pub blocks_to_catchup: Vec<BlockStatusView>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct RequestedStatePartsView {
    // This is the first block of the epoch that was requested
    pub block_hash: CryptoHash,
    // All the part ids of the shards that were requested
    pub shard_requested_parts: HashMap<ShardId, Vec<PartElapsedTimeView>>,
}

/// Height and hash of a block
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BlockStatusView {
    pub height: BlockHeight,
    pub hash: CryptoHash,
}

impl BlockStatusView {
    pub fn new(height: &BlockHeight, hash: &CryptoHash) -> BlockStatusView {
        Self { height: *height, hash: *hash }
    }
}

impl From<Tip> for BlockStatusView {
    fn from(tip: Tip) -> Self {
        Self { height: tip.height, hash: tip.last_block_hash }
    }
}

impl From<&Tip> for BlockStatusView {
    fn from(tip: &Tip) -> Self {
        Self { height: tip.height, hash: tip.last_block_hash }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PartElapsedTimeView {
    pub part_id: StatePartIndex,
    pub elapsed_ms: u128,
}

impl PartElapsedTimeView {
    pub fn new(part_id: &StatePartIndex, elapsed_ms: u128) -> PartElapsedTimeView {
        Self { part_id: *part_id, elapsed_ms }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChainProcessingInfo {
    pub num_blocks_in_processing: usize,
    pub num_orphans: usize,
    pub num_blocks_missing_chunks: usize,
    /// contains processing info of recent blocks, ordered by height high to low
    pub blocks_info: Vec<BlockProcessingInfo>,
    /// contains processing info of chunks that we don't know which block it belongs to yet
    pub floating_chunks_info: Vec<ChunkProcessingInfo>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BlockProcessingInfo {
    pub height: BlockHeight,
    pub hash: CryptoHash,
    #[serde(with = "near_time::serde_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub received_timestamp: Utc,
    /// Time (in ms) between when the block was first received and when it was processed
    pub in_progress_ms: u128,
    /// Time (in ms) that the block spent in the orphan pool. If the block was never put in the
    /// orphan pool, it is None. If the block is still in the orphan pool, it is since the time
    /// it was put into the pool until the current time.
    pub orphaned_ms: Option<u128>,
    /// Time (in ms) that the block spent in the missing chunks pool. If the block was never put in the
    /// missing chunks pool, it is None. If the block is still in the missing chunks pool, it is
    /// since the time it was put into the pool until the current time.
    pub missing_chunks_ms: Option<u128>,
    pub block_status: BlockProcessingStatus,
    /// Only contains new chunks that belong to this block, if the block doesn't produce a new chunk
    /// for a shard, the corresponding item will be None.
    pub chunks_info: Vec<Option<ChunkProcessingInfo>>,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum BlockProcessingStatus {
    Orphan = 0,
    WaitingForChunks = 1,
    InProcessing = 2,
    Accepted = 3,
    Error(String) = 4,
    Dropped(DroppedReason) = 5,
    Unknown = 6,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum DroppedReason {
    // If the node has already processed a block at this height
    HeightProcessed = 0,
    // If the block processing pool is full
    TooManyProcessingBlocks = 1,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkProcessingInfo {
    pub height_created: BlockHeight,
    pub shard_id: ShardId,
    pub chunk_hash: ChunkHash,
    pub prev_block_hash: CryptoHash,
    /// Account id of the validator who created this chunk
    /// Theoretically this field should never be None unless there is some database corruption.
    pub created_by: Option<AccountId>,
    pub status: ChunkProcessingStatus,
    /// Timestamp of first time when we request for this chunk.
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub requested_timestamp: Option<Utc>,
    /// Timestamp of when the chunk is complete
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub completed_timestamp: Option<Utc>,
    /// Time (in millis) that it takes between when the chunk is requested and when it is completed.
    pub request_duration: Option<u64>,
    pub chunk_parts_collection: Vec<PartCollectionInfo>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PartCollectionInfo {
    pub part_owner: AccountId,
    // Time when the part is received through any message
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub received_time: Option<Utc>,
    // Time when we receive a PartialEncodedChunkForward containing this part
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub forwarded_received_time: Option<Utc>,
    // Time when we receive the PartialEncodedChunk message containing this part
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub chunk_received_time: Option<Utc>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum ChunkProcessingStatus {
    NeedToRequest,
    Requested,
    Completed,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DetailedDebugStatus {
    pub network_info: NetworkInfoView,
    pub sync_status: String,
    pub catchup_status: Vec<CatchupStatusView>,
    pub current_head_status: BlockStatusView,
    pub current_header_head_status: BlockStatusView,
    pub block_production_delay_millis: u64,
}

// TODO: add more information to status.
#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StatusResponse {
    /// Binary version.
    pub version: Version,
    /// Unique chain id.
    pub chain_id: String,
    /// Currently active protocol version.
    pub protocol_version: u32,
    /// Latest protocol version that this client supports.
    pub latest_protocol_version: u32,
    /// Address for RPC server.  None if node doesn't have RPC endpoint enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rpc_addr: Option<String>,
    /// Current epoch validators.
    pub validators: Vec<ValidatorInfo>,
    /// Sync status of the node.
    pub sync_info: StatusSyncInfo,
    /// Validator id of the node
    pub validator_account_id: Option<AccountId>,
    /// Public key of the validator.
    pub validator_public_key: Option<PublicKey>,
    /// Public key of the node.
    pub node_public_key: PublicKey,
    /// Deprecated; same as `validator_public_key` which you should use instead.
    pub node_key: Option<PublicKey>,
    /// Uptime of the node.
    pub uptime_sec: i64,
    /// Genesis hash of the chain.
    pub genesis_hash: CryptoHash,
    /// Information about last blocks, network, epoch and chain & chunk info.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detailed_debug_status: Option<DetailedDebugStatus>,
}

/// Contains main info about the block.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Default)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BlockHeaderView {
    pub height: BlockHeight,
    pub prev_height: Option<BlockHeight>,
    pub epoch_id: CryptoHash,
    pub next_epoch_id: CryptoHash,
    pub hash: CryptoHash,
    /// The hash of the previous Block
    pub prev_hash: CryptoHash,
    pub prev_state_root: CryptoHash,
    pub block_body_hash: Option<CryptoHash>,
    pub chunk_receipts_root: CryptoHash,
    pub chunk_headers_root: CryptoHash,
    pub chunk_tx_root: CryptoHash,
    pub outcome_root: CryptoHash,
    pub chunks_included: u64,
    pub challenges_root: CryptoHash,
    /// Legacy json number. Should not be used.
    pub timestamp: u64,
    #[serde(with = "dec_format")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub timestamp_nanosec: u64,
    pub random_value: CryptoHash,
    pub validator_proposals: Vec<ValidatorStakeView>,
    pub chunk_mask: Vec<bool>,
    pub gas_price: Balance,
    pub block_ordinal: Option<NumBlocks>,
    /// TODO(2271): deprecated.
    #[serde(default)]
    pub rent_paid: Balance,
    /// TODO(2271): deprecated.
    #[serde(default)]
    pub validator_reward: Balance,
    pub total_supply: Balance,
    // Deprecated
    pub challenges_result: Vec<SlashedValidator>,
    pub last_final_block: CryptoHash,
    pub last_ds_final_block: CryptoHash,
    pub next_bp_hash: CryptoHash,
    pub block_merkle_root: CryptoHash,
    pub epoch_sync_data_hash: Option<CryptoHash>,
    pub approvals: Vec<Option<Box<Signature>>>,
    /// Signature of the block producer.
    pub signature: Signature,
    pub latest_protocol_version: ProtocolVersion,
    pub chunk_endorsements: Option<Vec<Vec<u8>>>,
    pub shard_split: Option<(ShardId, AccountId)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_last_certified_block_epoch_id: Option<EpochId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spice_chunk_endorsement_stats: Option<Vec<SpiceChunkEndorsementStats>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_execution_root: Option<CryptoHash>,
}

impl From<&BlockHeader> for BlockHeaderView {
    fn from(header: &BlockHeader) -> Self {
        Self {
            height: header.height(),
            prev_height: header.prev_height(),
            epoch_id: header.epoch_id().0,
            next_epoch_id: header.next_epoch_id().0,
            hash: *header.hash(),
            prev_hash: *header.prev_hash(),
            prev_state_root: *header.prev_state_root(),
            block_body_hash: header.block_body_hash(),
            chunk_receipts_root: *header.prev_chunk_outgoing_receipts_root(),
            chunk_headers_root: *header.chunk_headers_root(),
            chunk_tx_root: *header.chunk_tx_root(),
            chunks_included: header.chunks_included(),
            challenges_root: CryptoHash::default(),
            outcome_root: *header.outcome_root(),
            timestamp: header.raw_timestamp(),
            timestamp_nanosec: header.raw_timestamp(),
            random_value: *header.random_value(),
            validator_proposals: header.prev_validator_proposals().map(Into::into).collect(),
            chunk_mask: header.chunk_mask().to_vec(),
            block_ordinal: if header.block_ordinal() != 0 {
                Some(header.block_ordinal())
            } else {
                None
            },
            gas_price: header.next_gas_price(),
            rent_paid: Balance::ZERO,
            validator_reward: Balance::ZERO,
            total_supply: header.total_supply(),
            challenges_result: vec![],
            last_final_block: *header.last_final_block(),
            last_ds_final_block: *header.last_ds_final_block(),
            next_bp_hash: *header.next_bp_hash(),
            block_merkle_root: *header.block_merkle_root(),
            epoch_sync_data_hash: header.epoch_sync_data_hash(),
            approvals: header.approvals().to_vec(),
            signature: header.signature().clone(),
            latest_protocol_version: header.latest_protocol_version(),
            chunk_endorsements: header.chunk_endorsements().map(|bitmap| bitmap.bytes()),
            shard_split: header.shard_split().cloned(),
            prev_last_certified_block_epoch_id: header
                .prev_last_certified_block_epoch_id()
                .cloned(),
            spice_chunk_endorsement_stats: header
                .spice_chunk_endorsement_stats()
                .map(<[SpiceChunkEndorsementStats]>::to_vec),
            chunk_execution_root: header.chunk_execution_root(),
        }
    }
}

impl From<BlockHeaderView> for BlockHeader {
    fn from(view: BlockHeaderView) -> Self {
        BlockHeader::from_view(
            &view.hash,
            view.latest_protocol_version,
            view.height,
            view.prev_hash,
            view.block_body_hash.unwrap_or_default(),
            view.prev_state_root,
            view.chunk_receipts_root,
            view.chunk_headers_root,
            view.chunk_tx_root,
            view.outcome_root,
            view.timestamp,
            view.random_value,
            view.validator_proposals.into_iter().map(|v| v.into_validator_stake()).collect(),
            view.chunk_mask,
            view.block_ordinal.unwrap_or(0),
            EpochId(view.epoch_id),
            EpochId(view.next_epoch_id),
            view.gas_price,
            view.total_supply,
            view.signature,
            view.last_final_block,
            view.last_ds_final_block,
            view.epoch_sync_data_hash,
            view.approvals,
            view.next_bp_hash,
            view.block_merkle_root,
            view.prev_height.unwrap_or_default(),
            view.chunk_endorsements.map(|bytes| ChunkEndorsementsBitmap::from_bytes(bytes)),
            view.shard_split,
            view.prev_last_certified_block_epoch_id,
            view.spice_chunk_endorsement_stats,
            view.chunk_execution_root,
        )
    }
}

/// A part of a state for the current head of a light client. More info [here](https://nomicon.io/ChainSpec/LightClient).
#[derive(PartialEq, Eq, Debug, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BlockHeaderInnerLiteView {
    pub height: BlockHeight,
    /// The epoch to which the block that is the current known head belongs
    pub epoch_id: CryptoHash,
    /// The epoch that will follow the current epoch
    pub next_epoch_id: CryptoHash,
    pub prev_state_root: CryptoHash,
    pub outcome_root: CryptoHash,
    /// Legacy json number. Should not be used.
    pub timestamp: u64,
    #[serde(with = "dec_format")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub timestamp_nanosec: u64,
    /// The hash of the block producers set for the next epoch
    pub next_bp_hash: CryptoHash,
    /// The merkle root of all the block hashes
    pub block_merkle_root: CryptoHash,
    /// Merkle root over the block's certified chunk execution results.
    /// `None` for pre-spice headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_execution_root: Option<CryptoHash>,
}

impl From<BlockHeader> for BlockHeaderInnerLiteView {
    fn from(header: BlockHeader) -> Self {
        BlockHeaderInnerLiteView {
            height: header.height(),
            epoch_id: header.epoch_id().0,
            next_epoch_id: header.next_epoch_id().0,
            prev_state_root: *header.prev_state_root(),
            outcome_root: *header.outcome_root(),
            timestamp: header.raw_timestamp(),
            timestamp_nanosec: header.raw_timestamp(),
            next_bp_hash: *header.next_bp_hash(),
            block_merkle_root: *header.block_merkle_root(),
            chunk_execution_root: header.chunk_execution_root(),
        }
    }
}

impl From<BlockHeaderInnerLiteView> for BlockHeaderInnerLite {
    fn from(view: BlockHeaderInnerLiteView) -> Self {
        BlockHeaderInnerLite {
            height: view.height,
            epoch_id: EpochId(view.epoch_id),
            next_epoch_id: EpochId(view.next_epoch_id),
            prev_state_root: view.prev_state_root,
            prev_outcome_root: view.outcome_root,
            timestamp: view.timestamp_nanosec,
            next_bp_hash: view.next_bp_hash,
            block_merkle_root: view.block_merkle_root,
        }
    }
}

impl From<&BlockHeaderInnerLiteView> for BlockHeaderInnerLiteV2 {
    fn from(view: &BlockHeaderInnerLiteView) -> Self {
        BlockHeaderInnerLiteV2 {
            height: view.height,
            epoch_id: EpochId(view.epoch_id),
            next_epoch_id: EpochId(view.next_epoch_id),
            prev_state_root: view.prev_state_root,
            prev_outcome_root: view.outcome_root,
            timestamp: view.timestamp_nanosec,
            next_bp_hash: view.next_bp_hash,
            block_merkle_root: view.block_merkle_root,
            chunk_execution_root: view.chunk_execution_root.unwrap_or_default(),
        }
    }
}

/// Contains main info about the chunk.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
// TODO(spice): Once spice is released deprecate fields that wouldn't be part of spice chunks.
pub struct ChunkHeaderView {
    pub chunk_hash: CryptoHash,
    pub prev_block_hash: CryptoHash,
    pub outcome_root: CryptoHash,
    pub prev_state_root: StateRoot,
    pub encoded_merkle_root: CryptoHash,
    pub encoded_length: u64,
    pub height_created: BlockHeight,
    pub height_included: BlockHeight,
    pub shard_id: ShardId,
    pub gas_used: Gas,
    pub gas_limit: Gas,
    /// TODO(2271): deprecated.
    #[serde(default)]
    pub rent_paid: Balance,
    /// TODO(2271): deprecated.
    #[serde(default)]
    pub validator_reward: Balance,
    pub balance_burnt: Balance,
    pub outgoing_receipts_root: CryptoHash,
    pub tx_root: CryptoHash,
    pub validator_proposals: Vec<ValidatorStakeView>,
    pub congestion_info: Option<CongestionInfoView>,
    pub bandwidth_requests: Option<BandwidthRequests>,
    /// Proposed trie split for dynamic resharding
    /// `None`: field missing (`ShardChunkHeaderInnerV4` or earlier)
    /// `Some(None)`: field present, but not set (`ChunkHeaderInnerV5` or later)
    /// `Some(Some(split))`: field present and set
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "double_option::deserialize"
    )]
    pub proposed_split: Option<Option<TrieSplit>>,
    pub signature: Signature,
}

impl ChunkHeaderView {
    pub fn is_new_chunk(&self, block_height: BlockHeight) -> bool {
        self.height_included == block_height
    }
}

impl From<ShardChunkHeader> for ChunkHeaderView {
    fn from(chunk: ShardChunkHeader) -> Self {
        let hash = chunk.chunk_hash().0;
        let signature = chunk.signature().clone();
        let height_included = chunk.height_included();
        let inner = chunk.take_inner();
        ChunkHeaderView {
            chunk_hash: hash,
            prev_block_hash: *inner.prev_block_hash(),
            outcome_root: *inner.prev_outcome_root(),
            prev_state_root: if inner.is_spice_chunk() {
                CryptoHash::default()
            } else {
                *inner.prev_state_root()
            },
            encoded_merkle_root: *inner.encoded_merkle_root(),
            encoded_length: inner.encoded_length(),
            height_created: inner.height_created(),
            height_included,
            shard_id: inner.shard_id(),
            gas_used: inner.prev_gas_used(),
            gas_limit: if inner.is_spice_chunk() { Gas::default() } else { inner.gas_limit() },
            rent_paid: Balance::ZERO,
            validator_reward: Balance::ZERO,
            balance_burnt: inner.prev_balance_burnt(),
            outgoing_receipts_root: *inner.prev_outgoing_receipts_root(),
            tx_root: *inner.tx_root(),
            validator_proposals: inner.prev_validator_proposals().map(Into::into).collect(),
            congestion_info: Some(inner.congestion_info().into()),
            bandwidth_requests: inner.bandwidth_requests().cloned(),
            proposed_split: inner
                .has_proposed_split_field()
                .then(|| inner.proposed_split().cloned()),
            signature,
        }
    }
}

impl From<ChunkHeaderView> for ShardChunkHeader {
    fn from(view: ChunkHeaderView) -> Self {
        let prev_validator_proposals =
            view.validator_proposals.into_iter().map(Into::into).collect();
        // TODO: store the version in ChunkHeaderView instead of guessing it
        // from which fields are populated.
        let inner = match (view.proposed_split, view.bandwidth_requests, view.congestion_info) {
            (Some(proposed_split), Some(bandwidth_requests), Some(congestion_info)) => {
                ShardChunkHeaderInner::V5(ShardChunkHeaderInnerV5 {
                    prev_block_hash: view.prev_block_hash,
                    prev_state_root: view.prev_state_root,
                    prev_outcome_root: view.outcome_root,
                    encoded_merkle_root: view.encoded_merkle_root,
                    encoded_length: view.encoded_length,
                    height_created: view.height_created,
                    shard_id: view.shard_id,
                    prev_gas_used: view.gas_used,
                    gas_limit: view.gas_limit,
                    prev_balance_burnt: view.balance_burnt,
                    prev_outgoing_receipts_root: view.outgoing_receipts_root,
                    tx_root: view.tx_root,
                    prev_validator_proposals,
                    congestion_info: congestion_info.into(),
                    bandwidth_requests,
                    proposed_split,
                })
            }
            (None, Some(bandwidth_requests), Some(congestion_info)) => {
                ShardChunkHeaderInner::V4(ShardChunkHeaderInnerV4 {
                    prev_block_hash: view.prev_block_hash,
                    prev_state_root: view.prev_state_root,
                    prev_outcome_root: view.outcome_root,
                    encoded_merkle_root: view.encoded_merkle_root,
                    encoded_length: view.encoded_length,
                    height_created: view.height_created,
                    shard_id: view.shard_id,
                    prev_gas_used: view.gas_used,
                    gas_limit: view.gas_limit,
                    prev_balance_burnt: view.balance_burnt,
                    prev_outgoing_receipts_root: view.outgoing_receipts_root,
                    tx_root: view.tx_root,
                    prev_validator_proposals,
                    congestion_info: congestion_info.into(),
                    bandwidth_requests,
                })
            }
            (None, None, Some(congestion_info)) => {
                ShardChunkHeaderInner::V3(ShardChunkHeaderInnerV3 {
                    prev_block_hash: view.prev_block_hash,
                    prev_state_root: view.prev_state_root,
                    prev_outcome_root: view.outcome_root,
                    encoded_merkle_root: view.encoded_merkle_root,
                    encoded_length: view.encoded_length,
                    height_created: view.height_created,
                    shard_id: view.shard_id,
                    prev_gas_used: view.gas_used,
                    gas_limit: view.gas_limit,
                    prev_balance_burnt: view.balance_burnt,
                    prev_outgoing_receipts_root: view.outgoing_receipts_root,
                    tx_root: view.tx_root,
                    prev_validator_proposals,
                    congestion_info: congestion_info.into(),
                })
            }
            (None, None, None) => ShardChunkHeaderInner::V2(ShardChunkHeaderInnerV2 {
                prev_block_hash: view.prev_block_hash,
                prev_state_root: view.prev_state_root,
                prev_outcome_root: view.outcome_root,
                encoded_merkle_root: view.encoded_merkle_root,
                encoded_length: view.encoded_length,
                height_created: view.height_created,
                shard_id: view.shard_id,
                prev_gas_used: view.gas_used,
                gas_limit: view.gas_limit,
                prev_balance_burnt: view.balance_burnt,
                prev_outgoing_receipts_root: view.outgoing_receipts_root,
                tx_root: view.tx_root,
                prev_validator_proposals,
            }),
            (proposed_split, bandwidth_requests, congestion_info) => unreachable!(
                "unexpected combination of chunk header view fields: \
                 proposed_split={}, bandwidth_requests={}, congestion_info={}",
                proposed_split.is_some(),
                bandwidth_requests.is_some(),
                congestion_info.is_some(),
            ),
        };
        let mut header = ShardChunkHeaderV3 {
            inner,
            height_included: view.height_included,
            signature: view.signature,
            hash: ChunkHash::default(),
        };
        header.init();
        ShardChunkHeader::V3(header)
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BlockView {
    /// The AccountId of the author of the Block
    pub author: AccountId,
    pub header: BlockHeaderView,
    pub chunks: Vec<ChunkHeaderView>,
}

impl BlockView {
    pub fn from_author_block(author: AccountId, block: &Block) -> Self {
        BlockView {
            author,
            header: block.header().into(),
            chunks: block.chunks().iter_raw().cloned().map(Into::into).collect(),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkView {
    pub author: AccountId,
    pub header: ChunkHeaderView,
    pub transactions: Vec<ChunkTransactionView>,
    pub receipts: Vec<ReceiptView>,
}

impl ChunkView {
    /// The view of `chunk`. `height_included`, the height of the block that includes it, gives
    /// its external calls their unique ids; without it they have none.
    pub fn from_author_chunk(
        author: AccountId,
        chunk: ShardChunk,
        height_included: Option<BlockHeight>,
    ) -> Self {
        let transaction_view = |tx| ChunkTransactionView::new(tx, height_included);
        match chunk {
            ShardChunk::V1(chunk) => Self {
                author,
                header: ShardChunkHeader::V1(chunk.header).into(),
                transactions: chunk.transactions.into_iter().map(transaction_view).collect(),
                receipts: chunk.prev_outgoing_receipts.into_iter().map(Into::into).collect(),
            },
            ShardChunk::V2(chunk) => Self {
                author,
                header: chunk.header.into(),
                transactions: chunk.transactions.into_iter().map(transaction_view).collect(),
                receipts: chunk.prev_outgoing_receipts.into_iter().map(Into::into).collect(),
            },
        }
    }
}

#[derive(serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged)]
// This is needed to deserialize [GlobalContractIdentifierView] after
// changing serialization format. Examples of the new and the old format
// can be found in `test_deserialize_global_contract_identifier_view_*`
// tests.
enum BackwardCompatibleGlobalContractIdentifierView {
    CodeHash { hash: CryptoHash },
    AccountId { account_id: AccountId },
    DeprecatedCodeHash(CryptoHash),
    DeprecatedAccountId(AccountId),
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case", from = "BackwardCompatibleGlobalContractIdentifierView")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema), schemars(!from))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum GlobalContractIdentifierView {
    #[serde(rename = "hash")]
    CodeHash(CryptoHash) = 0,
    AccountId(#[borsh(deserialize_with_bounded = "borsh_bounded::account_id")] AccountId) = 1,
}

impl From<BackwardCompatibleGlobalContractIdentifierView> for GlobalContractIdentifierView {
    fn from(value: BackwardCompatibleGlobalContractIdentifierView) -> Self {
        match value {
            BackwardCompatibleGlobalContractIdentifierView::DeprecatedCodeHash(hash)
            | BackwardCompatibleGlobalContractIdentifierView::CodeHash { hash } => {
                GlobalContractIdentifierView::CodeHash(hash)
            }
            BackwardCompatibleGlobalContractIdentifierView::DeprecatedAccountId(account_id)
            | BackwardCompatibleGlobalContractIdentifierView::AccountId { account_id } => {
                GlobalContractIdentifierView::AccountId(account_id)
            }
        }
    }
}

impl From<GlobalContractIdentifier> for GlobalContractIdentifierView {
    fn from(code: GlobalContractIdentifier) -> Self {
        match code {
            GlobalContractIdentifier::CodeHash(code_hash) => {
                GlobalContractIdentifierView::CodeHash(code_hash)
            }
            GlobalContractIdentifier::AccountId(account_id) => {
                GlobalContractIdentifierView::AccountId(account_id)
            }
        }
    }
}

/// RPC view of a non-empty [`AccountContract`]. The `AccountContract::None`
/// variant is represented externally as a JSON `null` via `Option`, so this
/// enum only carries the three "contract is present" cases. Serializes as
/// an externally-tagged object:
///
/// - `Local(hash)` → `{"local": "<CryptoHash>"}`
/// - `GlobalHash(hash)` → `{"global_hash": "<CryptoHash>"}`
/// - `GlobalAccountId(id)` → `{"global_account_id": "<AccountId>"}`
///
/// Mirrors [`AccountContract`] 1:1 (minus `None`) so consumers can preserve
/// the distinction between a global-by-hash and global-by-account contract
/// without descending into a nested identifier.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum AccountContractView {
    Local(CryptoHash) = 0,
    GlobalHash(CryptoHash) = 1,
    GlobalAccountId(#[borsh(deserialize_with_bounded = "borsh_bounded::account_id")] AccountId) = 2,
}

impl AccountContractView {
    /// Project an [`AccountContract`] into its RPC view, with
    /// `AccountContract::None` mapping to `Option::None` so the JSON layer
    /// can render it as `null`.
    pub fn from_account_contract(contract: AccountContract) -> Option<Self> {
        match contract {
            AccountContract::None => None,
            AccountContract::Local(hash) => Some(AccountContractView::Local(hash)),
            AccountContract::Global(hash) => Some(AccountContractView::GlobalHash(hash)),
            AccountContract::GlobalByAccount(account_id) => {
                Some(AccountContractView::GlobalAccountId(account_id))
            }
        }
    }
}

impl From<GlobalContractIdentifierView> for GlobalContractIdentifier {
    fn from(code: GlobalContractIdentifierView) -> Self {
        match code {
            GlobalContractIdentifierView::CodeHash(code_hash) => {
                GlobalContractIdentifier::CodeHash(code_hash)
            }
            GlobalContractIdentifierView::AccountId(account_id) => {
                GlobalContractIdentifier::AccountId(account_id)
            }
        }
    }
}

#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum ActionView {
    CreateAccount = 0,
    DeployContract {
        #[serde_as(as = "Base64")]
        #[cfg_attr(
            feature = "schemars",
            schemars(schema_with = "crate::serialize::base64_schema")
        )]
        code: Vec<u8>,
    } = 1,
    FunctionCall {
        method_name: String,
        args: FunctionArgs,
        gas: Gas,
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        deposit: Balance,
    } = 2,
    Transfer {
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        deposit: Balance,
    } = 3,
    Stake {
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        stake: Balance,
        public_key: PublicKey,
    } = 4,
    AddKey {
        public_key: PublicKey,
        access_key: AccessKeyView,
    } = 5,
    DeleteKey {
        public_key: PublicKey,
    } = 6,
    DeleteAccount {
        #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
        beneficiary_id: AccountId,
    } = 7,
    Delegate {
        delegate_action: DelegateAction,
        signature: Signature,
    } = 8,
    DelegateV2 {
        delegate_action: VersionedDelegateActionPayload,
        signature: Signature,
    } = 16,
    DeployGlobalContract {
        #[serde_as(as = "Base64")]
        #[cfg_attr(
            feature = "schemars",
            schemars(schema_with = "crate::serialize::base64_schema")
        )]
        code: Vec<u8>,
    } = 9,
    DeployGlobalContractByAccountId {
        #[serde_as(as = "Base64")]
        #[cfg_attr(
            feature = "schemars",
            schemars(schema_with = "crate::serialize::base64_schema")
        )]
        code: Vec<u8>,
    } = 10,
    UseGlobalContract {
        code_hash: CryptoHash,
    } = 11,
    UseGlobalContractByAccountId {
        #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
        account_id: AccountId,
    } = 12,
    DeterministicStateInit {
        code: GlobalContractIdentifierView,
        #[serde_as(as = "BTreeMap<Base64, Base64>")]
        #[cfg_attr(feature = "schemars", schemars(with = "BTreeMap<String, String>"))]
        data: BTreeMap<Vec<u8>, Vec<u8>>,
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        deposit: Balance,
    } = 13,
    TransferToGasKey {
        public_key: PublicKey,
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        deposit: Balance,
    } = 14,
    WithdrawFromGasKey {
        public_key: PublicKey,
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        amount: Balance,
    } = 15,
    UniversalStateInit {
        state_init: RawStateInit,
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        deposit: Balance,
    } = 17,
}

impl ActionView {
    /// Total NEAR deposit this action carries, recursing into the inner
    /// actions of delegate-style actions. Mirrors
    /// [`near_primitives::fees::total_deposit`] so consumers of transaction
    /// views (such as the Rosetta adapter) see every deposit the runtime
    /// charges the payer for. The exhaustive match ensures a new action
    /// variant with a deposit cannot be silently missed.
    pub fn get_deposit_balance(&self) -> Balance {
        match self {
            ActionView::Transfer { deposit }
            | ActionView::FunctionCall { deposit, .. }
            | ActionView::TransferToGasKey { deposit, .. }
            | ActionView::DeterministicStateInit { deposit, .. }
            | ActionView::UniversalStateInit { deposit, .. } => *deposit,
            ActionView::Delegate { delegate_action, .. } => {
                sum_inner_deposits(&delegate_action.get_actions())
            }
            ActionView::DelegateV2 { delegate_action, .. } => {
                sum_inner_deposits(&delegate_action.get_actions())
            }
            ActionView::CreateAccount
            | ActionView::DeployContract { .. }
            | ActionView::Stake { .. }
            | ActionView::AddKey { .. }
            | ActionView::DeleteKey { .. }
            | ActionView::DeleteAccount { .. }
            | ActionView::DeployGlobalContract { .. }
            | ActionView::DeployGlobalContractByAccountId { .. }
            | ActionView::UseGlobalContract { .. }
            | ActionView::UseGlobalContractByAccountId { .. }
            | ActionView::WithdrawFromGasKey { .. } => Balance::ZERO,
        }
    }
}

fn sum_inner_deposits(actions: &[Action]) -> Balance {
    actions.iter().fold(Balance::ZERO, |sum, action| {
        sum.checked_add(action.get_deposit_balance()).expect("deposit sum overflowed Balance")
    })
}

impl From<Action> for ActionView {
    fn from(action: Action) -> Self {
        match action {
            Action::CreateAccount(_) => ActionView::CreateAccount,
            Action::DeployContract(action) => {
                let code = hash(&action.code).as_ref().to_vec();
                ActionView::DeployContract { code }
            }
            Action::FunctionCall(action) => ActionView::FunctionCall {
                method_name: action.method_name,
                args: action.args.into(),
                gas: action.gas,
                deposit: action.deposit,
            },
            Action::Transfer(action) => ActionView::Transfer { deposit: action.deposit },
            Action::Stake(action) => {
                ActionView::Stake { stake: action.stake, public_key: action.public_key.into() }
            }
            Action::AddKey(action) => ActionView::AddKey {
                public_key: action.public_key,
                access_key: action.access_key.into(),
            },
            Action::DeleteKey(action) => ActionView::DeleteKey { public_key: action.public_key },
            Action::DeleteAccount(action) => {
                ActionView::DeleteAccount { beneficiary_id: action.beneficiary_id }
            }
            Action::Delegate(action) => ActionView::Delegate {
                delegate_action: action.delegate_action,
                signature: action.signature,
            },
            Action::DelegateV2(action) => ActionView::DelegateV2 {
                delegate_action: action.delegate_action,
                signature: action.signature,
            },
            Action::DeployGlobalContract(action) => {
                let code = hash(&action.code).as_ref().to_vec();
                match action.deploy_mode {
                    GlobalContractDeployMode::CodeHash => ActionView::DeployGlobalContract { code },
                    GlobalContractDeployMode::AccountId => {
                        ActionView::DeployGlobalContractByAccountId { code }
                    }
                }
            }
            Action::UseGlobalContract(action) => match action.contract_identifier {
                GlobalContractIdentifier::CodeHash(code_hash) => {
                    ActionView::UseGlobalContract { code_hash }
                }
                GlobalContractIdentifier::AccountId(account_id) => {
                    ActionView::UseGlobalContractByAccountId { account_id }
                }
            },
            Action::DeterministicStateInit(action) => {
                let (code, data) = action.state_init.take();
                let identifier = GlobalContractIdentifierView::from(code);
                ActionView::DeterministicStateInit {
                    code: identifier,
                    data,
                    deposit: action.deposit,
                }
            }
            Action::TransferToGasKey(action) => ActionView::TransferToGasKey {
                public_key: action.public_key,
                deposit: action.deposit,
            },
            Action::WithdrawFromGasKey(action) => ActionView::WithdrawFromGasKey {
                public_key: action.public_key,
                amount: action.amount,
            },
            Action::UniversalStateInit(action) => ActionView::UniversalStateInit {
                state_init: action.state_init,
                deposit: action.deposit,
            },
        }
    }
}

impl TryFrom<ActionView> for Action {
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn try_from(action_view: ActionView) -> Result<Self, Self::Error> {
        Ok(match action_view {
            ActionView::CreateAccount => Action::CreateAccount(CreateAccountAction {}),
            ActionView::DeployContract { code } => {
                Action::DeployContract(DeployContractAction { code })
            }
            ActionView::FunctionCall { method_name, args, gas, deposit } => {
                Action::function_call_with_deposit(method_name, args, gas, deposit)
            }
            ActionView::Transfer { deposit } => Action::Transfer(TransferAction { deposit }),
            ActionView::Stake { stake, public_key } => Action::stake(stake, public_key),
            ActionView::AddKey { public_key, access_key } => {
                Action::AddKey(Box::new(AddKeyAction { public_key, access_key: access_key.into() }))
            }
            ActionView::DeleteKey { public_key } => {
                Action::DeleteKey(Box::new(DeleteKeyAction { public_key }))
            }
            ActionView::DeleteAccount { beneficiary_id } => {
                Action::DeleteAccount(DeleteAccountAction { beneficiary_id })
            }
            ActionView::Delegate { delegate_action, signature } => {
                Action::Delegate(Box::new(SignedDelegateAction { delegate_action, signature }))
            }
            ActionView::DelegateV2 { delegate_action, signature } => {
                Action::DelegateV2(Box::new(VersionedSignedDelegateAction {
                    delegate_action,
                    signature,
                }))
            }
            ActionView::DeployGlobalContract { code } => {
                Action::DeployGlobalContract(DeployGlobalContractAction {
                    code: code.into(),
                    deploy_mode: GlobalContractDeployMode::CodeHash,
                })
            }
            ActionView::DeployGlobalContractByAccountId { code } => {
                Action::DeployGlobalContract(DeployGlobalContractAction {
                    code: code.into(),
                    deploy_mode: GlobalContractDeployMode::AccountId,
                })
            }
            ActionView::UseGlobalContract { code_hash } => {
                Action::UseGlobalContract(Box::new(UseGlobalContractAction {
                    contract_identifier: GlobalContractIdentifier::CodeHash(code_hash),
                }))
            }
            ActionView::UseGlobalContractByAccountId { account_id } => {
                Action::UseGlobalContract(Box::new(UseGlobalContractAction {
                    contract_identifier: GlobalContractIdentifier::AccountId(account_id),
                }))
            }
            ActionView::DeterministicStateInit { code, data, deposit } => {
                let code = GlobalContractIdentifier::from(code);
                Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                    state_init: DeterministicAccountStateInit::V1(
                        DeterministicAccountStateInitV1 { code, data },
                    ),
                    deposit,
                }))
            }
            ActionView::TransferToGasKey { public_key, deposit } => {
                Action::TransferToGasKey(Box::new(TransferToGasKeyAction { public_key, deposit }))
            }
            ActionView::WithdrawFromGasKey { public_key, amount } => {
                Action::WithdrawFromGasKey(Box::new(WithdrawFromGasKeyAction {
                    public_key,
                    amount,
                }))
            }
            ActionView::UniversalStateInit { state_init, deposit } => {
                Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                    state_init,
                    deposit,
                }))
            }
        })
    }
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Debug,
    PartialEq,
    Eq,
    Clone,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SignedTransactionView {
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub signer_id: AccountId,
    pub public_key: PublicKey,
    pub nonce: Nonce,
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub receiver_id: AccountId,
    pub actions: Vec<ActionView>,
    /// Deprecated, retained for backward compatibility.
    #[serde(default, rename = "priority_fee")]
    pub _priority_fee: u64,
    pub signature: Signature,
    pub hash: CryptoHash,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub nonce_index: Option<NonceIndex>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub nonce_mode: Option<NonceMode>,
}

impl From<SignedTransaction> for SignedTransactionView {
    fn from(signed_tx: SignedTransaction) -> Self {
        let hash = signed_tx.get_hash();
        let transaction = signed_tx.transaction;
        let nonce_mode = match transaction.nonce_mode() {
            NonceMode::Monotonic => None,
            mode => Some(mode),
        };
        SignedTransactionView {
            signer_id: transaction.signer_id().clone(),
            public_key: transaction.public_key().clone(),
            nonce: transaction.nonce().nonce(),
            nonce_index: transaction.nonce().nonce_index(),
            receiver_id: transaction.receiver_id().clone(),
            actions: transaction.take_actions().into_iter().map(|action| action.into()).collect(),
            signature: signed_tx.signature,
            hash,
            _priority_fee: 0,
            nonce_mode,
        }
    }
}

#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Debug,
    PartialEq,
    Eq,
    Clone,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EccTransactionView {
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub contract_id: AccountId,
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub payload: Vec<u8>,
    /// The unique id of this copy of the call, its outcome id.
    pub transaction_id: CryptoHash,
    /// The universal account state init this copy of the call carries.
    #[serde_as(as = "Option<Base64>")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub state_init: Option<Vec<u8>>,
}

impl EccTransactionView {
    /// The view of the copy of `tx` whose unique id is `transaction_id`.
    pub fn new(tx: EccTransaction, transaction_id: CryptoHash) -> Self {
        let (contract_id, payload, state_init) = tx.into_parts();
        let state_init = state_init.map(|state_init| state_init.0);
        Self { contract_id, payload, transaction_id, state_init }
    }
}

/// Reads transaction views written before they carried `kind`, as signed transactions.
#[derive(serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged)]
enum BackwardCompatibleTransactionEnvelopeView {
    Tagged(TaggedTransactionEnvelopeView),
    Signed(SignedTransactionView),
}

#[derive(serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TaggedTransactionEnvelopeView {
    Signed(SignedTransactionView),
    ExternalCall(EccTransactionView),
}

/// A transaction of either kind, in a chunk, a tx status result or an indexer message.
#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema), schemars(!from))]
#[serde(tag = "kind", from = "BackwardCompatibleTransactionEnvelopeView")]
pub enum TransactionEnvelopeView {
    #[serde(rename = "signed")]
    Signed(SignedTransactionView),
    #[serde(rename = "external_call")]
    Unsigned(EccTransactionView),
}

impl From<BackwardCompatibleTransactionEnvelopeView> for TransactionEnvelopeView {
    fn from(view: BackwardCompatibleTransactionEnvelopeView) -> Self {
        match view {
            BackwardCompatibleTransactionEnvelopeView::Tagged(
                TaggedTransactionEnvelopeView::Signed(tx),
            )
            | BackwardCompatibleTransactionEnvelopeView::Signed(tx) => Self::Signed(tx),
            BackwardCompatibleTransactionEnvelopeView::Tagged(
                TaggedTransactionEnvelopeView::ExternalCall(tx),
            ) => Self::Unsigned(tx),
        }
    }
}

impl From<SignedTransactionView> for TransactionEnvelopeView {
    fn from(tx: SignedTransactionView) -> Self {
        Self::Signed(tx)
    }
}

impl TransactionEnvelopeView {
    /// The id of the transaction's outcome. A signed transaction's is its hash, and an external
    /// call's is the unique id of its copy.
    pub fn id(&self) -> CryptoHash {
        match self {
            Self::Signed(tx) => tx.hash,
            Self::Unsigned(tx) => tx.transaction_id,
        }
    }

    pub fn as_signed(&self) -> Option<&SignedTransactionView> {
        match self {
            Self::Signed(tx) => Some(tx),
            Self::Unsigned(_) => None,
        }
    }
}

/// An external call as a chunk holds it. Its unique id is unknown in a chunk that no block on the
/// canonical chain includes.
#[serde_as]
#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkEccTransactionView {
    pub contract_id: AccountId,
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub payload: Vec<u8>,
    /// The unique id of this copy of the call, its outcome id. `None` when no block on the
    /// canonical chain includes the chunk.
    pub transaction_id: Option<CryptoHash>,
    /// The universal account state init the call carries.
    #[serde_as(as = "Option<Base64>")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub state_init: Option<Vec<u8>>,
}

/// Reads chunk transactions from nodes that write them without `kind`, as signed transactions.
// TODO(ecc): remove after the protocol upgrade, once every node writes `kind`.
#[derive(serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged)]
enum BackwardCompatibleChunkTransactionView {
    Tagged(TaggedChunkTransactionView),
    Signed(SignedTransactionView),
}

#[derive(serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TaggedChunkTransactionView {
    Signed(SignedTransactionView),
    ExternalCall(ChunkEccTransactionView),
}

/// A transaction as a chunk holds it, written like a `TransactionEnvelopeView`.
#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema), schemars(!from))]
#[serde(tag = "kind", from = "BackwardCompatibleChunkTransactionView")]
pub enum ChunkTransactionView {
    #[serde(rename = "signed")]
    Signed(SignedTransactionView),
    #[serde(rename = "external_call")]
    Unsigned(ChunkEccTransactionView),
}

impl From<BackwardCompatibleChunkTransactionView> for ChunkTransactionView {
    fn from(view: BackwardCompatibleChunkTransactionView) -> Self {
        match view {
            BackwardCompatibleChunkTransactionView::Tagged(TaggedChunkTransactionView::Signed(
                tx,
            ))
            | BackwardCompatibleChunkTransactionView::Signed(tx) => Self::Signed(tx),
            BackwardCompatibleChunkTransactionView::Tagged(
                TaggedChunkTransactionView::ExternalCall(tx),
            ) => Self::Unsigned(tx),
        }
    }
}

impl ChunkTransactionView {
    /// The view of `tx`. `height_included`, the height of the block that includes its chunk,
    /// gives an external call its unique id; without it the call has none.
    pub fn new(tx: TransactionEnvelope, height_included: Option<BlockHeight>) -> Self {
        match tx {
            TransactionEnvelope::Signed(tx) => Self::Signed(tx.into()),
            TransactionEnvelope::Unsigned(tx) => {
                let transaction_id = height_included
                    .map(|height| create_ecc_outcome_id(tx.hash_without_state_init(), height));
                let (contract_id, payload, state_init) = tx.into_parts();
                let state_init = state_init.map(|state_init| state_init.0);
                Self::Unsigned(ChunkEccTransactionView {
                    contract_id,
                    payload,
                    transaction_id,
                    state_init,
                })
            }
        }
    }

    /// The id of the transaction's outcome, `None` for an external call without a unique id.
    pub fn id(&self) -> Option<CryptoHash> {
        match self {
            Self::Signed(tx) => Some(tx.hash),
            Self::Unsigned(tx) => tx.transaction_id,
        }
    }

    /// The transaction's view outside a chunk, where an external call takes `transaction_id`, its
    /// outcome's id, as its unique id.
    pub fn into_transaction_view(self, transaction_id: CryptoHash) -> TransactionEnvelopeView {
        match self {
            Self::Signed(tx) => TransactionEnvelopeView::Signed(tx),
            Self::Unsigned(tx) => TransactionEnvelopeView::Unsigned(EccTransactionView {
                contract_id: tx.contract_id,
                payload: tx.payload,
                transaction_id,
                state_init: tx.state_init,
            }),
        }
    }
}

/// A signed transaction keeps the bytes of its `SignedTransactionView`, which never start with
/// the escape byte an external call's view starts with.
impl BorshSerialize for TransactionEnvelopeView {
    fn serialize<W: Write>(&self, writer: &mut W) -> Result<(), IoError> {
        match self {
            Self::Signed(tx) => tx.serialize(writer),
            Self::Unsigned(tx) => {
                ECC_ESCAPE_BYTE.serialize(writer)?;
                tx.serialize(writer)
            }
        }
    }
}

impl BorshDeserialize for TransactionEnvelopeView {
    fn deserialize_reader<R: Read>(reader: &mut R) -> Result<Self, IoError> {
        borsh_bounded::deserialize_unbounded(reader)
    }
}

impl BorshDeserializeBounded for TransactionEnvelopeView {
    fn deserialize_bounded_alloc<R: Read>(
        reader: &mut R,
        budget: &mut Budget,
    ) -> Result<Self, IoError> {
        let prefix = [u8::deserialize_bounded_alloc(reader, budget)?];
        if prefix[0] == ECC_ESCAPE_BYTE {
            return Ok(Self::Unsigned(EccTransactionView::deserialize_bounded_alloc(
                reader, budget,
            )?));
        }
        let mut reader = prefix.chain(reader);
        Ok(Self::Signed(SignedTransactionView::deserialize_bounded_alloc(&mut reader, budget)?))
    }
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
    Default,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum FinalExecutionStatus {
    /// The execution has not yet started.
    #[default]
    NotStarted = 0,
    /// The execution has started and still going.
    Started = 1,
    /// The execution has failed with the given error.
    Failure(TxExecutionError) = 2,
    /// The execution has succeeded and returned some value or an empty vec encoded in base64.
    SuccessValue(
        #[serde_as(as = "Base64")]
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        Vec<u8>,
    ) = 3,
}

impl fmt::Debug for FinalExecutionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FinalExecutionStatus::NotStarted => f.write_str("NotStarted"),
            FinalExecutionStatus::Started => f.write_str("Started"),
            FinalExecutionStatus::Failure(e) => f.write_fmt(format_args!("Failure({:?})", e)),
            FinalExecutionStatus::SuccessValue(v) => {
                f.write_fmt(format_args!("SuccessValue({})", AbbrBytes(v)))
            }
        }
    }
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
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum ExecutionStatusView {
    /// The execution is pending or unknown.
    Unknown = 0,
    /// The execution has failed.
    Failure(TxExecutionError) = 1,
    /// The final action succeeded and returned some value or an empty vec encoded in base64.
    SuccessValue(
        #[serde_as(as = "Base64")]
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        Vec<u8>,
    ) = 2,
    /// The final action of the receipt returned a promise or the signed transaction was converted
    /// to a receipt. Contains the receipt_id of the generated receipt.
    SuccessReceiptId(CryptoHash) = 3,
}

impl fmt::Debug for ExecutionStatusView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecutionStatusView::Unknown => f.write_str("Unknown"),
            ExecutionStatusView::Failure(e) => f.write_fmt(format_args!("Failure({:?})", e)),
            ExecutionStatusView::SuccessValue(v) => {
                f.write_fmt(format_args!("SuccessValue({})", AbbrBytes(v)))
            }
            ExecutionStatusView::SuccessReceiptId(receipt_id) => {
                f.write_fmt(format_args!("SuccessReceiptId({})", receipt_id))
            }
        }
    }
}

impl From<ExecutionStatus> for ExecutionStatusView {
    fn from(outcome: ExecutionStatus) -> Self {
        match outcome {
            ExecutionStatus::Unknown => ExecutionStatusView::Unknown,
            ExecutionStatus::Failure(e) => ExecutionStatusView::Failure(e),
            ExecutionStatus::SuccessValue(v) => ExecutionStatusView::SuccessValue(v),
            ExecutionStatus::SuccessReceiptId(receipt_id) => {
                ExecutionStatusView::SuccessReceiptId(receipt_id)
            }
        }
    }
}

/// Shows gas profile. More info [here](https://near.github.io/nearcore/architecture/gas/gas_profile.html?highlight=WASM_HOST_COST#example-transaction-gas-profile).
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Clone,
    Eq,
    Debug,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CostGasUsed {
    /// Either ACTION_COST or WASM_HOST_COST.
    pub cost_category: String,
    pub cost: String,
    #[serde(with = "dec_format")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub gas_used: Gas,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Clone,
    Eq,
    Debug,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ExecutionMetadataView {
    pub version: u32,
    pub gas_profile: Option<Vec<CostGasUsed>>,
    /// One entry per action in the receipt (V4+ only): the contract attached
    /// to the receiver account immediately before that action ran. The inner
    /// `Option` is `Some` (a tagged contract object) when the account had a
    /// contract and `None` (rendered as JSON `null`) when it did not (e.g. an
    /// account with no code, or one that did not yet exist). The outer
    /// `Option` is `None` for older metadata versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contracts: Option<Vec<Option<AccountContractView>>>,
}

impl Default for ExecutionMetadataView {
    fn default() -> Self {
        ExecutionMetadata::V1.into()
    }
}

impl From<ExecutionMetadata> for ExecutionMetadataView {
    fn from(metadata: ExecutionMetadata) -> Self {
        let version = match metadata {
            ExecutionMetadata::V1 => 1,
            ExecutionMetadata::V2(_) => 2,
            ExecutionMetadata::V3(_) => 3,
            ExecutionMetadata::V4(_) => 4,
        };
        let contracts = match &metadata {
            ExecutionMetadata::V1 | ExecutionMetadata::V2(_) | ExecutionMetadata::V3(_) => None,
            ExecutionMetadata::V4(v4) => Some(
                v4.contracts
                    .iter()
                    .cloned()
                    .map(AccountContractView::from_account_contract)
                    .collect(),
            ),
        };
        let mut gas_profile = match metadata {
            ExecutionMetadata::V1 => None,
            ExecutionMetadata::V2(profile_data) => {
                // Add actions, wasm op, and ext costs in groups.

                // actions should use the old format, since `ActionCosts`
                // includes more detailed entries than were present in the old
                // profile
                let mut costs: Vec<CostGasUsed> = profile_data
                    .legacy_action_costs()
                    .into_iter()
                    .filter(|&(_, gas)| gas > Gas::ZERO)
                    .map(|(name, gas)| CostGasUsed::action(name.to_string(), gas))
                    .collect();

                // wasm op is a single cost, for historical reasons it is inaccurately displayed as "wasm host"
                costs.push(CostGasUsed::wasm_host(
                    "WASM_INSTRUCTION".to_string(),
                    profile_data.get_wasm_cost(),
                ));

                // ext costs are 1-to-1, except for those added later which we will display as 0
                for ext_cost in ExtCosts::iter() {
                    costs.push(CostGasUsed::wasm_host(
                        format!("{:?}", ext_cost).to_ascii_uppercase(),
                        profile_data.get_ext_cost(ext_cost),
                    ));
                }

                Some(costs)
            }
            ExecutionMetadata::V3(profile) => Some(profile_v3_to_costs(&profile)),
            ExecutionMetadata::V4(v4) => Some(profile_v3_to_costs(&v4.profile)),
        };
        if let Some(ref mut costs) = gas_profile {
            // The order doesn't really matter, but the default one is just
            // historical, which is especially unintuitive, so let's sort
            // lexicographically.
            //
            // Can't `sort_by_key` here because lifetime inference in
            // closures is limited.
            costs.sort_by(|lhs, rhs| {
                lhs.cost_category.cmp(&rhs.cost_category).then_with(|| lhs.cost.cmp(&rhs.cost))
            });
        }
        ExecutionMetadataView { version, gas_profile, contracts }
    }
}

fn profile_v3_to_costs(profile: &ProfileDataV3) -> Vec<CostGasUsed> {
    // Add actions, wasm op, and ext costs in groups.
    // actions costs are 1-to-1
    let mut costs: Vec<CostGasUsed> = ActionCosts::iter()
        .filter_map(|cost| {
            let gas_used = profile.get_action_cost(cost);
            (gas_used > Gas::ZERO)
                .then(|| CostGasUsed::action(format!("{:?}", cost).to_ascii_uppercase(), gas_used))
        })
        .collect();

    // wasm op is a single cost, for historical reasons it is inaccurately displayed as "wasm host"
    let wasm_gas_used = profile.get_wasm_cost();
    if wasm_gas_used > Gas::ZERO {
        costs.push(CostGasUsed::wasm_host("WASM_INSTRUCTION".to_string(), wasm_gas_used));
    }

    // ext costs are 1-to-1
    for ext_cost in ExtCosts::iter() {
        let gas_used = profile.get_ext_cost(ext_cost);
        if gas_used > Gas::ZERO {
            costs.push(CostGasUsed::wasm_host(
                format!("{:?}", ext_cost).to_ascii_uppercase(),
                gas_used,
            ));
        }
    }
    costs
}

impl CostGasUsed {
    pub fn action(cost: String, gas_used: Gas) -> Self {
        Self { cost_category: "ACTION_COST".to_string(), cost, gas_used }
    }

    pub fn wasm_host(cost: String, gas_used: Gas) -> Self {
        Self { cost_category: "WASM_HOST_COST".to_string(), cost, gas_used }
    }
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ExecutionOutcomeView {
    /// Logs from this transaction or receipt.
    pub logs: Vec<String>,
    /// Receipt IDs generated by this transaction or receipt.
    pub receipt_ids: Vec<CryptoHash>,
    /// The amount of the gas burnt by the given transaction or receipt.
    pub gas_burnt: Gas,
    /// The amount of tokens burnt corresponding to the burnt gas amount.
    /// This value doesn't always equal to the `gas_burnt` multiplied by the gas price, because
    /// the prepaid gas price might be lower than the actual gas price and it creates a deficit.
    /// `tokens_burnt` also contains the penalty subtracted from refunds, while
    /// `gas_burnt` only contains the gas that we actually burn for the execution.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub tokens_burnt: Balance,
    /// The id of the account on which the execution happens. For transaction this is signer_id,
    /// for receipt this is receiver_id.
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub executor_id: AccountId,
    /// Execution status. Contains the result in case of successful execution.
    pub status: ExecutionStatusView,
    /// Execution metadata, versioned
    #[serde(default)]
    pub metadata: ExecutionMetadataView,
}

impl From<ExecutionOutcome> for ExecutionOutcomeView {
    fn from(outcome: ExecutionOutcome) -> Self {
        Self {
            logs: outcome.logs,
            receipt_ids: outcome.receipt_ids,
            gas_burnt: outcome.gas_burnt,
            tokens_burnt: outcome.tokens_burnt,
            executor_id: outcome.executor_id,
            status: outcome.status.into(),
            metadata: outcome.metadata.into(),
        }
    }
}

impl From<&ExecutionOutcomeView> for PartialExecutionOutcome {
    fn from(outcome: &ExecutionOutcomeView) -> Self {
        Self {
            receipt_ids: outcome.receipt_ids.clone(),
            gas_burnt: outcome.gas_burnt,
            tokens_burnt: outcome.tokens_burnt,
            executor_id: outcome.executor_id.clone(),
            status: outcome.status.clone().into(),
        }
    }
}
impl From<ExecutionStatusView> for PartialExecutionStatus {
    fn from(status: ExecutionStatusView) -> PartialExecutionStatus {
        match status {
            ExecutionStatusView::Unknown => PartialExecutionStatus::Unknown,
            ExecutionStatusView::Failure(_) => PartialExecutionStatus::Failure,
            ExecutionStatusView::SuccessValue(value) => PartialExecutionStatus::SuccessValue(value),
            ExecutionStatusView::SuccessReceiptId(id) => {
                PartialExecutionStatus::SuccessReceiptId(id)
            }
        }
    }
}

impl ExecutionOutcomeView {
    // Same behavior as ExecutionOutcomeWithId's to_hashes.
    pub fn to_hashes(&self, id: CryptoHash) -> Vec<CryptoHash> {
        let mut result = Vec::with_capacity(self.logs.len().saturating_add(2));
        result.push(id);
        result.push(CryptoHash::hash_borsh(&PartialExecutionOutcome::from(self)));
        result.extend(self.logs.iter().map(|log| hash(log.as_bytes())));
        result
    }
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Debug,
    PartialEq,
    Eq,
    Clone,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ExecutionOutcomeWithIdView {
    pub proof: MerklePath,
    pub block_hash: CryptoHash,
    pub id: CryptoHash,
    pub outcome: ExecutionOutcomeView,
}

impl From<ExecutionOutcomeWithIdAndProof> for ExecutionOutcomeWithIdView {
    fn from(outcome_with_id_and_proof: ExecutionOutcomeWithIdAndProof) -> Self {
        Self {
            proof: outcome_with_id_and_proof.proof,
            block_hash: outcome_with_id_and_proof.block_hash,
            id: outcome_with_id_and_proof.outcome_with_id.id,
            outcome: outcome_with_id_and_proof.outcome_with_id.outcome.into(),
        }
    }
}

impl ExecutionOutcomeWithIdView {
    pub fn to_hashes(&self) -> Vec<CryptoHash> {
        self.outcome.to_hashes(self.id)
    }
}
#[derive(Clone, Debug)]
pub struct TxStatusView {
    pub execution_outcome: Option<FinalExecutionOutcomeViewEnum>,
    pub status: TxExecutionStatus,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    serde::Serialize,
    serde::Deserialize,
    Clone,
    Debug,
    Default,
    Eq,
    PartialEq,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum TxExecutionStatus {
    /// Transaction is waiting to be included into the block
    None = 0,
    /// Transaction is included into the block. The block may be not finalized yet
    Included = 1,
    /// Transaction is included into the block +
    /// All non-refund transaction receipts finished their execution.
    /// The corresponding blocks for tx and each receipt may be not finalized yet
    #[default]
    ExecutedOptimistic = 2,
    /// Transaction is included into finalized block
    IncludedFinal = 3,
    /// Transaction is included into finalized block +
    /// All non-refund transaction receipts finished their execution.
    /// The corresponding blocks for each receipt may be not finalized yet
    Executed = 4,
    /// Transaction is included into finalized block +
    /// Execution of all transaction receipts is finalized, including refund receipts
    Final = 5,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged)]
// FinalExecutionOutcomeWithReceipt is a superset of FinalExecutionOutcome that includes additional information about receipts.
// For proper deserialization we need to have more specific variant first.
pub enum FinalExecutionOutcomeViewEnum {
    FinalExecutionOutcomeWithReceipt(FinalExecutionOutcomeWithReceiptView),
    FinalExecutionOutcome(FinalExecutionOutcomeView),
}

impl FinalExecutionOutcomeViewEnum {
    pub fn into_outcome(self) -> FinalExecutionOutcomeView {
        match self {
            Self::FinalExecutionOutcome(outcome) => outcome,
            Self::FinalExecutionOutcomeWithReceipt(outcome) => outcome.final_outcome,
        }
    }
}

impl TxStatusView {
    pub fn into_outcome(self) -> Option<FinalExecutionOutcomeView> {
        self.execution_outcome.map(|outcome| match outcome {
            FinalExecutionOutcomeViewEnum::FinalExecutionOutcome(outcome) => outcome,
            FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(outcome) => {
                outcome.final_outcome
            }
        })
    }
}

/// Execution outcome of the transaction and all the subsequent receipts.
/// Could be not finalized yet
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Clone,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct FinalExecutionOutcomeView {
    /// Execution status defined by chain.rs:get_final_transaction_result
    /// FinalExecutionStatus::NotStarted - the tx is not converted to the receipt yet
    /// FinalExecutionStatus::Started - we have at least 1 receipt, but the first leaf receipt_id (using dfs) hasn't finished the execution
    /// FinalExecutionStatus::Failure - the result of the first leaf receipt_id
    /// FinalExecutionStatus::SuccessValue - the result of the first leaf receipt_id
    pub status: FinalExecutionStatus,
    /// The transaction, signed or an external call.
    pub transaction: TransactionEnvelopeView,
    /// The execution outcome of the transaction.
    pub transaction_outcome: ExecutionOutcomeWithIdView,
    /// The execution outcome of receipts.
    pub receipts_outcome: Vec<ExecutionOutcomeWithIdView>,
}

impl fmt::Debug for FinalExecutionOutcomeView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FinalExecutionOutcome")
            .field("status", &self.status)
            .field("transaction", &self.transaction)
            .field("transaction_outcome", &self.transaction_outcome)
            .field("receipts_outcome", &Slice(&self.receipts_outcome))
            .finish()
    }
}

/// Final execution outcome of the transaction and all of subsequent the receipts. Also includes
/// the generated receipt.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    PartialEq,
    Eq,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct FinalExecutionOutcomeWithReceiptView {
    /// Final outcome view without receipts
    #[serde(flatten)]
    pub final_outcome: FinalExecutionOutcomeView,
    /// Receipts generated from the transaction
    pub receipts: Vec<ReceiptView>,
}

pub mod validator_stake_view {
    pub use super::{ValidatorStakeViewV1, ValidatorStakeViewV2};
    use crate::types::validator_stake::ValidatorStake;
    use borsh::{BorshDeserialize, BorshSerialize};
    use near_primitives_core::types::AccountId;
    use serde::Deserialize;

    #[derive(
        BorshSerialize, BorshDeserialize, serde::Serialize, Deserialize, Debug, Clone, Eq, PartialEq,
    )]
    #[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
    #[serde(tag = "validator_stake_struct_version")]
    pub enum ValidatorStakeView {
        V1(ValidatorStakeViewV1),
        V2(ValidatorStakeViewV2),
    }

    impl ValidatorStakeView {
        pub fn into_validator_stake(self) -> ValidatorStake {
            self.into()
        }

        #[inline]
        pub fn take_account_id(self) -> AccountId {
            match self {
                Self::V1(v1) => v1.account_id,
                Self::V2(v2) => v2.account_id,
            }
        }

        #[inline]
        pub fn account_id(&self) -> &AccountId {
            match self {
                Self::V1(v1) => &v1.account_id,
                Self::V2(v2) => &v2.account_id,
            }
        }
    }

    impl From<ValidatorStake> for ValidatorStakeView {
        fn from(stake: ValidatorStake) -> Self {
            match stake {
                ValidatorStake::V1(v1) => Self::V1(ValidatorStakeViewV1 {
                    account_id: v1.account_id,
                    public_key: v1.public_key,
                    stake: v1.stake,
                }),
                ValidatorStake::V2(v2) => Self::V2(ValidatorStakeViewV2 {
                    account_id: v2.account_id,
                    public_key: v2.public_key,
                    stake: v2.stake,
                    pq_key_hash: v2.pq_key_hash,
                }),
            }
        }
    }

    impl From<ValidatorStakeView> for ValidatorStake {
        fn from(view: ValidatorStakeView) -> Self {
            match view {
                ValidatorStakeView::V1(v1) => Self::new_v1(v1.account_id, v1.public_key, v1.stake),
                ValidatorStakeView::V2(v2) => {
                    Self::new_v2(v2.account_id, v2.public_key, v2.pq_key_hash, v2.stake)
                }
            }
        }
    }
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ValidatorStakeViewV1 {
    pub account_id: AccountId,
    pub public_key: PublicKey,
    pub stake: Balance,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ValidatorStakeViewV2 {
    pub account_id: AccountId,
    pub public_key: PublicKey,
    pub stake: Balance,
    /// Hash of the validator's ML-DSA-65 public key.
    pub pq_key_hash: MlDsa65PublicKeyHandle,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReceiptView {
    pub predecessor_id: AccountId,
    pub receiver_id: AccountId,
    pub receipt_id: CryptoHash,

    pub receipt: ReceiptEnumView,
    /// Deprecated, retained for backward compatibility.
    #[serde(default, rename = "priority")]
    pub _priority: u64,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DataReceiverView {
    pub data_id: CryptoHash,
    pub receiver_id: AccountId,
}

#[serde_as]
#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
)]
#[borsh(use_discriminant = true)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[repr(u8)]
pub enum ReceiptEnumView {
    Action {
        signer_id: AccountId,
        /// The key of the transaction that started the chain, absent in an external call's chain
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signer_public_key: Option<PublicKey>,
        gas_price: Balance,
        output_data_receivers: Vec<DataReceiverView>,
        input_data_ids: Vec<CryptoHash>,
        actions: Vec<ActionView>,
        #[serde(default = "default_is_promise")]
        is_promise_yield: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refund_to: Option<AccountId>,
        /// What authorized the chain, absent if the receipt doesn't record it
        #[serde(default, skip_serializing_if = "Option::is_none")]
        authorization_context: Option<AuthorizationContext>,
        /// The protocol version the receipt was created at, absent if the receipt doesn't record it
        #[serde(default, skip_serializing_if = "Option::is_none")]
        creation_protocol_version: Option<ProtocolVersion>,
    } = 0,
    Data {
        data_id: CryptoHash,
        #[serde_as(as = "Option<Base64>")]
        #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
        data: Option<Vec<u8>>,
        #[serde(default = "default_is_promise")]
        is_promise_resume: bool,
    } = 1,
    GlobalContractDistribution {
        id: GlobalContractIdentifier,
        target_shard: ShardId,
        already_delivered_shards: Vec<ShardId>,
        #[serde_as(as = "Base64")]
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        code: Vec<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nonce: Option<u64>,
    } = 2,
}

// Default value used when deserializing ReceiptEnumViews which are missing either the
// `is_promise_yield` or `is_promise_resume` fields. Data which is missing this field was
// serialized before the introduction of yield execution.
fn default_is_promise() -> bool {
    false
}

impl From<Receipt> for ReceiptView {
    fn from(receipt: Receipt) -> Self {
        let is_promise_yield =
            matches!(receipt.versioned_receipt(), VersionedReceiptEnum::PromiseYield(_));
        let is_promise_resume = matches!(receipt.receipt(), ReceiptEnum::PromiseResume(_));
        ReceiptView {
            predecessor_id: receipt.predecessor_id().clone(),
            receiver_id: receipt.receiver_id().clone(),
            receipt_id: *receipt.receipt_id(),
            receipt: match receipt.take_versioned_receipt() {
                VersionedReceiptEnum::Action(action_receipt)
                | VersionedReceiptEnum::PromiseYield(action_receipt) => {
                    ReceiptEnumView::from_action_receipt(action_receipt, is_promise_yield)
                }
                VersionedReceiptEnum::Data(data_receipt)
                | VersionedReceiptEnum::PromiseResume(data_receipt) => {
                    // already owned, not a clone
                    let data_receipt = data_receipt.into_owned();
                    ReceiptEnumView::Data {
                        data_id: data_receipt.data_id,
                        data: data_receipt.data,
                        is_promise_resume,
                    }
                }
                VersionedReceiptEnum::GlobalContractDistribution(receipt) => {
                    ReceiptEnumView::GlobalContractDistribution {
                        id: receipt.id().clone(),
                        target_shard: receipt.target_shard(),
                        already_delivered_shards: receipt.already_delivered_shards().to_vec(),
                        code: hash(receipt.code()).as_bytes().to_vec(),
                        nonce: receipt.maybe_nonce(),
                    }
                }
            },
            _priority: 0,
        }
    }
}

impl ReceiptEnumView {
    fn from_action_receipt(
        action_receipt: VersionedActionReceipt,
        is_promise_yield: bool,
    ) -> ReceiptEnumView {
        // The fields that only an ActionReceiptV3 has.
        let (authorization_context, creation_protocol_version) = match &action_receipt {
            VersionedActionReceipt::V1(_) | VersionedActionReceipt::V2(_) => (None, None),
            VersionedActionReceipt::V3(action_receipt) => {
                let authorization_context = action_receipt.authorization_context.clone();
                let CreationProtocolVersion(creation_protocol_version) =
                    action_receipt.creation_protocol_version;
                (Some(authorization_context), Some(creation_protocol_version))
            }
        };
        ReceiptEnumView::Action {
            signer_id: action_receipt.signer_id().clone(),
            signer_public_key: action_receipt.signer_public_key().cloned(),
            gas_price: action_receipt.gas_price(),
            output_data_receivers: action_receipt
                .output_data_receivers()
                .iter()
                .cloned()
                .map(|data_receiver| DataReceiverView {
                    data_id: data_receiver.data_id,
                    receiver_id: data_receiver.receiver_id,
                })
                .collect(),
            input_data_ids: action_receipt
                .input_data_ids()
                .iter()
                .cloned()
                .map(Into::into)
                .collect(),
            actions: action_receipt.actions().iter().cloned().map(Into::into).collect(),
            is_promise_yield,
            refund_to: action_receipt.refund_to().clone(),
            authorization_context,
            creation_protocol_version,
        }
    }
}

/// The version of the receipt that an action receipt view was made from, with the fields that
/// depend on the version.
enum ActionReceiptViewVersion {
    V1 {
        signer_public_key: PublicKey,
    },
    V2 {
        signer_public_key: PublicKey,
        refund_to: Option<AccountId>,
    },
    V3 {
        authorization_context: AuthorizationContext,
        refund_to: Option<AccountId>,
        creation_protocol_version: CreationProtocolVersion,
    },
}

impl TryFrom<ReceiptView> for Receipt {
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn try_from(receipt_view: ReceiptView) -> Result<Self, Self::Error> {
        Ok(Receipt::V0(ReceiptV0 {
            predecessor_id: receipt_view.predecessor_id,
            receiver_id: receipt_view.receiver_id,
            receipt_id: receipt_view.receipt_id,
            receipt: match receipt_view.receipt {
                ReceiptEnumView::Action {
                    signer_id,
                    signer_public_key,
                    gas_price,
                    output_data_receivers,
                    input_data_ids,
                    actions,
                    is_promise_yield,
                    refund_to,
                    authorization_context,
                    creation_protocol_version,
                } => {
                    // Determine the version of the action receipt view based on
                    // the presence of `creation_protocol_version`,
                    // `authorization_context`, `signer_public_key` and
                    // `refund_to`.
                    let version = match (
                        creation_protocol_version,
                        &authorization_context,
                        &signer_public_key,
                    ) {
                        (Some(creation_protocol_version), Some(authorization_context), _) => {
                            let authorization_context = authorization_context.clone();
                            let creation_protocol_version =
                                CreationProtocolVersion(creation_protocol_version);
                            ActionReceiptViewVersion::V3 {
                                authorization_context,
                                refund_to,
                                creation_protocol_version,
                            }
                        }
                        (None, None, Some(signer_public_key)) => {
                            let signer_public_key = signer_public_key.clone();
                            if refund_to.is_some() {
                                ActionReceiptViewVersion::V2 { signer_public_key, refund_to }
                            } else {
                                ActionReceiptViewVersion::V1 { signer_public_key }
                            }
                        }
                        (None, None, None) => {
                            return Err("an action receipt view names no signer key and no \
                                        authorization_context"
                                .into());
                        }
                        // The two fields are the fields of an ActionReceiptV3, so a view has
                        // both or neither.
                        (Some(_), None, _) | (None, Some(_), _) => {
                            return Err("an action receipt view has only one of \
                                        creation_protocol_version and authorization_context"
                                .into());
                        }
                    };
                    // The view of an ActionReceiptV3 names the key that signed the
                    // transaction both as `signer_public_key` and in `authorization_context`.
                    if let Some(authorization_context) = authorization_context
                        && let Some(signer_public_key) = signer_public_key
                        && authorization_context
                            != AuthorizationContext::AccessKey(signer_public_key)
                    {
                        return Err("an action receipt view's signer_public_key disagrees with \
                                    its authorization_context"
                            .into());
                    }
                    let output_data_receivers: Vec<_> = output_data_receivers
                        .into_iter()
                        .map(|data_receiver_view| DataReceiver {
                            data_id: data_receiver_view.data_id,
                            receiver_id: data_receiver_view.receiver_id,
                        })
                        .collect();
                    let input_data_ids: Vec<CryptoHash> =
                        input_data_ids.into_iter().map(Into::into).collect();
                    let actions = actions
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<Vec<_>, _>>()?;
                    match version {
                        ActionReceiptViewVersion::V1 { signer_public_key } => {
                            let action_receipt = ActionReceipt {
                                signer_id,
                                signer_public_key,
                                gas_price,
                                output_data_receivers,
                                input_data_ids,
                                actions,
                            };
                            if is_promise_yield {
                                ReceiptEnum::PromiseYield(action_receipt)
                            } else {
                                ReceiptEnum::Action(action_receipt)
                            }
                        }
                        ActionReceiptViewVersion::V2 { signer_public_key, refund_to } => {
                            let action_receipt = ActionReceiptV2 {
                                signer_id,
                                signer_public_key,
                                gas_price,
                                output_data_receivers,
                                input_data_ids,
                                actions,
                                refund_to,
                            };
                            if is_promise_yield {
                                ReceiptEnum::PromiseYieldV2(action_receipt)
                            } else {
                                ReceiptEnum::ActionV2(action_receipt)
                            }
                        }
                        ActionReceiptViewVersion::V3 {
                            authorization_context,
                            refund_to,
                            creation_protocol_version,
                        } => {
                            let action_receipt = ActionReceiptV3 {
                                signer_id,
                                refund_to,
                                authorization_context,
                                gas_price,
                                creation_protocol_version,
                                output_data_receivers,
                                input_data_ids,
                                actions,
                            };
                            if is_promise_yield {
                                ReceiptEnum::PromiseYieldV3(action_receipt)
                            } else {
                                ReceiptEnum::ActionV3(action_receipt)
                            }
                        }
                    }
                }
                ReceiptEnumView::Data { data_id, data, is_promise_resume } => {
                    let data_receipt = DataReceipt { data_id, data };

                    if is_promise_resume {
                        ReceiptEnum::PromiseResume(data_receipt)
                    } else {
                        ReceiptEnum::Data(data_receipt)
                    }
                }
                ReceiptEnumView::GlobalContractDistribution {
                    id,
                    target_shard,
                    already_delivered_shards,
                    code,
                    nonce,
                } => {
                    let receipt = match nonce {
                        Some(nonce) => GlobalContractDistributionReceipt::new_v2(
                            id,
                            target_shard,
                            already_delivered_shards,
                            code.into(),
                            nonce,
                        ),
                        None => GlobalContractDistributionReceipt::new_v1(
                            id,
                            target_shard,
                            already_delivered_shards,
                            code.into(),
                        ),
                    };
                    ReceiptEnum::GlobalContractDistribution(receipt)
                }
            },
        }))
    }
}

/// Information about this epoch validators and next epoch validators
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EpochValidatorInfo {
    /// Validators for the current epoch
    pub current_validators: Vec<CurrentEpochValidatorInfo>,
    /// Validators for the next epoch
    pub next_validators: Vec<NextEpochValidatorInfo>,
    /// Fishermen for the current epoch
    pub current_fishermen: Vec<ValidatorStakeView>,
    /// Fishermen for the next epoch
    pub next_fishermen: Vec<ValidatorStakeView>,
    /// Proposals in the current epoch
    pub current_proposals: Vec<ValidatorStakeView>,
    /// Kickout in the previous epoch
    pub prev_epoch_kickout: Vec<ValidatorKickoutView>,
    /// Epoch start block height
    pub epoch_start_height: BlockHeight,
    /// Epoch height
    pub epoch_height: EpochHeight,
    /// Per-validator rewards paid out at the start of the previous epoch.
    /// For epoch E, this contains the rewards earned in epoch E-2 that were
    /// added to validator and treasury balances at the first block of epoch
    /// E-1 (via `ValidatorAccountsUpdate`).
    #[serde(default)]
    pub validator_reward_paid_prev_epoch: HashMap<AccountId, Balance>,
    /// Chunk endorsements of each shard so far in the current epoch, summed over the shard's
    /// chunk validators, in shard id order. Empty for a finished epoch.
    #[serde(default)]
    pub chunk_endorsements_per_shard: Vec<ShardChunkEndorsementsView>,
}

/// Chunk endorsements of one shard, summed over its chunk validators.
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ShardChunkEndorsementsView {
    pub shard_id: ShardId,
    /// Number of chunk endorsements the blocks recorded for this shard.
    pub num_produced_endorsements: NumBlocks,
    /// Number of chunk endorsements expected for this shard: one per chunk validator per block,
    /// including blocks that miss the shard's chunk.
    pub num_expected_endorsements: NumBlocks,
}

#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ValidatorKickoutView {
    pub account_id: AccountId,
    pub reason: ValidatorKickoutReason,
}

/// Describes information about the current epoch validator
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CurrentEpochValidatorInfo {
    pub account_id: AccountId,
    pub public_key: PublicKey,
    pub is_slashed: bool,
    pub stake: Balance,
    /// Shards this validator is assigned to as chunk producer in the current epoch.
    #[serde(rename = "shards")]
    pub shards_produced: Vec<ShardId>,
    pub num_produced_blocks: NumBlocks,
    pub num_expected_blocks: NumBlocks,
    #[serde(default)]
    pub num_produced_chunks: NumBlocks,
    #[serde(default)]
    pub num_expected_chunks: NumBlocks,
    // The following two fields correspond to the shards in the shard array.
    #[serde(default)]
    pub num_produced_chunks_per_shard: Vec<NumBlocks>,
    /// Number of chunks this validator was expected to produce in each shard.
    /// Each entry in the array corresponds to the shard in the `shards_produced` array.
    #[serde(default)]
    pub num_expected_chunks_per_shard: Vec<NumBlocks>,
    #[serde(default)]
    pub num_produced_endorsements: NumBlocks,
    #[serde(default)]
    pub num_expected_endorsements: NumBlocks,
}

#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct NextEpochValidatorInfo {
    pub account_id: AccountId,
    pub public_key: PublicKey,
    pub stake: Balance,
    pub shards: Vec<ShardId>,
}

/// A state for the current head of a light client. More info [here](https://nomicon.io/ChainSpec/LightClient).
#[derive(PartialEq, Eq, Debug, Clone, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LightClientBlockView {
    pub prev_block_hash: CryptoHash,
    pub next_block_inner_hash: CryptoHash,
    /// Inner part of the block header that gets hashed, split into two parts, one that is sent
    ///    to light clients, and the rest
    pub inner_lite: BlockHeaderInnerLiteView,
    pub inner_rest_hash: CryptoHash,
    pub next_bps: Option<Vec<ValidatorStakeView>>,
    pub approvals_after_next: Vec<Option<Box<Signature>>>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LightClientBlockLiteView {
    pub prev_block_hash: CryptoHash,
    pub inner_rest_hash: CryptoHash,
    pub inner_lite: BlockHeaderInnerLiteView,
}

impl From<BlockHeader> for LightClientBlockLiteView {
    fn from(header: BlockHeader) -> Self {
        Self {
            prev_block_hash: *header.prev_hash(),
            inner_rest_hash: hash(&header.inner_rest_bytes()),
            inner_lite: header.into(),
        }
    }
}
impl LightClientBlockLiteView {
    pub fn hash(&self) -> CryptoHash {
        let inner_lite_bytes = if self.inner_lite.chunk_execution_root.is_some() {
            let inner_lite: BlockHeaderInnerLiteV2 = (&self.inner_lite).into();
            borsh::to_vec(&inner_lite).unwrap()
        } else {
            let inner_lite: BlockHeaderInnerLite = self.inner_lite.clone().into();
            borsh::to_vec(&inner_lite).unwrap()
        };
        combine_hash(
            &combine_hash(&hash(&inner_lite_bytes), &self.inner_rest_hash),
            &self.prev_block_hash,
        )
    }
}

/// Proof that a chunk's certified execution roots are committed by a spice block
/// that a light client can trust via its `light_client_head`.
///
/// `roots_proof` recomputes the certifying block's `chunk_execution_root` from the leaf;
/// `certifying_block_proof` places the certifying block into the head's block merkle tree.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkExecutionProofView {
    pub roots: ChunkExecutionRoots,
    pub roots_proof: MerklePath,
    pub certifying_block_header_lite: LightClientBlockLiteView,
    pub certifying_block_proof: MerklePath,
}

/// A value read from a shard's state, with the trie nodes that prove it against the
/// chunk's `state_root`. An absent `value` is proved the same way.
#[serde_as]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateProofView {
    pub value: Option<StoreValue>,
    #[serde_as(as = "Vec<Base64>")]
    #[cfg_attr(feature = "schemars", schemars(with = "Vec<String>"))]
    pub nodes: Vec<Arc<[u8]>>,
}

/// Which piece of a shard's state a light-client state proof targets.
///
/// An account that runs a global contract has no local code, so `LocalContractCode` is
/// absent for it. `Account::contract()` says which case applies.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "target_type", rename_all = "snake_case")]
pub enum StateProofTarget {
    Account { account_id: AccountId },
    LocalContractCode { account_id: AccountId },
    ContractData { account_id: AccountId, key: StoreKey },
    AccessKey { account_id: AccountId, public_key: PublicKey },
}

impl StateProofTarget {
    pub fn account_id(&self) -> &AccountId {
        match self {
            StateProofTarget::Account { account_id }
            | StateProofTarget::LocalContractCode { account_id }
            | StateProofTarget::ContractData { account_id, .. }
            | StateProofTarget::AccessKey { account_id, .. } => account_id,
        }
    }

    pub fn to_trie_key(&self) -> TrieKey {
        match self {
            StateProofTarget::Account { account_id } => {
                TrieKey::Account { account_id: account_id.clone() }
            }
            StateProofTarget::LocalContractCode { account_id } => {
                TrieKey::ContractCode { account_id: account_id.clone() }
            }
            StateProofTarget::ContractData { account_id, key } => {
                TrieKey::ContractData { account_id: account_id.clone(), key: key.clone().into() }
            }
            StateProofTarget::AccessKey { account_id, public_key } => {
                TrieKey::access_key(account_id.clone(), public_key.clone())
            }
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct GasPriceView {
    pub gas_price: Balance,
}

/// It is a [serializable view] of [`StateChangesRequest`].
///
/// [serializable view]: ./index.html
/// [`StateChangesRequest`]: ../types/struct.StateChangesRequest.html
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "changes_type", rename_all = "snake_case")]
pub enum StateChangesRequestView {
    AccountChanges {
        account_ids: Vec<AccountId>,
    },
    SingleAccessKeyChanges {
        keys: Vec<AccountWithPublicKey>,
    },
    AllAccessKeyChanges {
        account_ids: Vec<AccountId>,
    },
    ContractCodeChanges {
        account_ids: Vec<AccountId>,
    },
    DataChanges {
        account_ids: Vec<AccountId>,
        #[serde(rename = "key_prefix_base64")]
        key_prefix: StoreKey,
    },
}

impl From<StateChangesRequestView> for StateChangesRequest {
    fn from(request: StateChangesRequestView) -> Self {
        match request {
            StateChangesRequestView::AccountChanges { account_ids } => {
                Self::AccountChanges { account_ids }
            }
            StateChangesRequestView::SingleAccessKeyChanges { keys } => {
                Self::SingleAccessKeyChanges { keys }
            }
            StateChangesRequestView::AllAccessKeyChanges { account_ids } => {
                Self::AllAccessKeyChanges { account_ids }
            }
            StateChangesRequestView::ContractCodeChanges { account_ids } => {
                Self::ContractCodeChanges { account_ids }
            }
            StateChangesRequestView::DataChanges { account_ids, key_prefix } => {
                Self::DataChanges { account_ids, key_prefix }
            }
        }
    }
}

/// It is a [serializable view] of [`StateChangeKind`].
///
/// [serializable view]: ./index.html
/// [`StateChangeKind`]: ../types/struct.StateChangeKind.html
#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum StateChangeKindView {
    AccountTouched { account_id: AccountId },
    AccessKeyTouched { account_id: AccountId },
    DataTouched { account_id: AccountId },
    ContractCodeTouched { account_id: AccountId },
}

impl StateChangeKindView {
    pub fn account_id(&self) -> &AccountId {
        match self {
            Self::AccountTouched { account_id }
            | Self::AccessKeyTouched { account_id }
            | Self::DataTouched { account_id }
            | Self::ContractCodeTouched { account_id } => account_id,
        }
    }
}

impl From<StateChangeKind> for StateChangeKindView {
    fn from(state_change_kind: StateChangeKind) -> Self {
        match state_change_kind {
            StateChangeKind::AccountTouched { account_id } => Self::AccountTouched { account_id },
            StateChangeKind::AccessKeyTouched { account_id } => {
                Self::AccessKeyTouched { account_id }
            }
            StateChangeKind::DataTouched { account_id } => Self::DataTouched { account_id },
            StateChangeKind::ContractCodeTouched { account_id } => {
                Self::ContractCodeTouched { account_id }
            }
        }
    }
}

pub type StateChangesKindsView = Vec<StateChangeKindView>;

/// See crate::types::StateChangeCause for details.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum StateChangeCauseView {
    NotWritableToDisk,
    InitialState,
    TransactionProcessing { tx_hash: CryptoHash },
    ActionReceiptProcessingStarted { receipt_hash: CryptoHash },
    ActionReceiptGasReward { receipt_hash: CryptoHash },
    ReceiptProcessing { receipt_hash: CryptoHash },
    PostponedReceipt { receipt_hash: CryptoHash },
    UpdatedDelayedReceipts,
    ValidatorAccountsUpdate,
    Migration,
    BandwidthSchedulerStateUpdate,
    ContractCompilationStatusUpdate,
    ExternalCallProcessing { transaction_id: CryptoHash },
}

impl From<StateChangeCause> for StateChangeCauseView {
    fn from(state_change_cause: StateChangeCause) -> Self {
        match state_change_cause {
            StateChangeCause::NotWritableToDisk => Self::NotWritableToDisk,
            StateChangeCause::InitialState => Self::InitialState,
            StateChangeCause::TransactionProcessing { tx_hash } => {
                Self::TransactionProcessing { tx_hash }
            }
            StateChangeCause::ActionReceiptProcessingStarted { receipt_hash } => {
                Self::ActionReceiptProcessingStarted { receipt_hash }
            }
            StateChangeCause::ActionReceiptGasReward { receipt_hash } => {
                Self::ActionReceiptGasReward { receipt_hash }
            }
            StateChangeCause::ReceiptProcessing { receipt_hash } => {
                Self::ReceiptProcessing { receipt_hash }
            }
            StateChangeCause::PostponedReceipt { receipt_hash } => {
                Self::PostponedReceipt { receipt_hash }
            }
            StateChangeCause::UpdatedDelayedReceipts => Self::UpdatedDelayedReceipts,
            StateChangeCause::ValidatorAccountsUpdate => Self::ValidatorAccountsUpdate,
            StateChangeCause::Migration => Self::Migration,
            // Some nodes on testnet were upgraded to #13155 that included
            // unintended removal of enum variants which changes borsh tag for
            // BandwidthSchedulerStateUpdate from 11 to 10. So data written by a
            // node running broken version will have BandwidthSchedulerStateUpdate written
            // with _UnusedReshardingV2 borsh tag. This is a temporary fix, later it should be
            // changed to => unreachable!()
            StateChangeCause::_UnusedReshardingV2 => Self::BandwidthSchedulerStateUpdate,
            StateChangeCause::BandwidthSchedulerStateUpdate => Self::BandwidthSchedulerStateUpdate,
            StateChangeCause::ContractCompilationStatusUpdate => {
                Self::ContractCompilationStatusUpdate
            }
            StateChangeCause::ExternalCallProcessing { transaction_id } => {
                Self::ExternalCallProcessing { transaction_id }
            }
        }
    }
}

#[serde_as]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", tag = "type", content = "change")]
pub enum StateChangeValueView {
    AccountUpdate {
        account_id: AccountId,
        #[serde(flatten)]
        account: AccountView,
    },
    AccountDeletion {
        account_id: AccountId,
    },
    AccessKeyUpdate {
        account_id: AccountId,
        public_key: PublicKeyHandle,
        access_key: AccessKeyView,
    },
    AccessKeyDeletion {
        account_id: AccountId,
        public_key: PublicKeyHandle,
    },
    GasKeyNonceUpdate {
        account_id: AccountId,
        public_key: PublicKeyHandle,
        index: NonceIndex,
        nonce: Nonce,
    },
    DataUpdate {
        account_id: AccountId,
        #[serde(rename = "key_base64")]
        key: StoreKey,
        #[serde(rename = "value_base64")]
        value: StoreValue,
    },
    DataDeletion {
        account_id: AccountId,
        #[serde(rename = "key_base64")]
        key: StoreKey,
    },
    ContractCodeUpdate {
        account_id: AccountId,
        #[serde(rename = "code_base64")]
        #[serde_as(as = "Base64")]
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        code: Vec<u8>,
    },
    ContractCodeDeletion {
        account_id: AccountId,
    },
}

impl StateChangeValueView {
    pub fn account_id(&self) -> &AccountId {
        match self {
            Self::AccountUpdate { account_id, .. }
            | Self::AccountDeletion { account_id }
            | Self::AccessKeyUpdate { account_id, .. }
            | Self::AccessKeyDeletion { account_id, .. }
            | Self::GasKeyNonceUpdate { account_id, .. }
            | Self::DataUpdate { account_id, .. }
            | Self::DataDeletion { account_id, .. }
            | Self::ContractCodeUpdate { account_id, .. }
            | Self::ContractCodeDeletion { account_id } => account_id,
        }
    }
}

impl From<StateChangeValue> for StateChangeValueView {
    fn from(state_change: StateChangeValue) -> Self {
        match state_change {
            StateChangeValue::AccountUpdate { account_id, account } => {
                Self::AccountUpdate { account_id, account: account.into() }
            }
            StateChangeValue::AccountDeletion { account_id } => {
                Self::AccountDeletion { account_id }
            }
            StateChangeValue::AccessKeyUpdate { account_id, public_key, access_key } => {
                Self::AccessKeyUpdate { account_id, public_key, access_key: access_key.into() }
            }
            StateChangeValue::AccessKeyDeletion { account_id, public_key } => {
                Self::AccessKeyDeletion { account_id, public_key }
            }
            StateChangeValue::GasKeyNonceUpdate { account_id, public_key, index, nonce } => {
                Self::GasKeyNonceUpdate { account_id, public_key, index, nonce }
            }
            StateChangeValue::DataUpdate { account_id, key, value } => {
                Self::DataUpdate { account_id, key, value }
            }
            StateChangeValue::DataDeletion { account_id, key } => {
                Self::DataDeletion { account_id, key }
            }
            StateChangeValue::ContractCodeUpdate { account_id, code } => {
                Self::ContractCodeUpdate { account_id, code }
            }
            StateChangeValue::ContractCodeDeletion { account_id } => {
                Self::ContractCodeDeletion { account_id }
            }
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateChangeWithCauseView {
    pub cause: StateChangeCauseView,
    #[serde(flatten)]
    pub value: StateChangeValueView,
}

impl From<StateChangeWithCause> for StateChangeWithCauseView {
    fn from(state_change_with_cause: StateChangeWithCause) -> Self {
        let StateChangeWithCause { cause, value } = state_change_with_cause;
        Self { cause: cause.into(), value: value.into() }
    }
}

pub type StateChangesView = Vec<StateChangeWithCauseView>;

/// Maintenance windows view are a vector of maintenance window.
pub type MaintenanceWindowsView = Vec<Range<BlockHeight>>;

/// Contains the split storage information.
#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SplitStorageInfoView {
    pub head_height: Option<BlockHeight>,
    pub final_head_height: Option<BlockHeight>,
    pub cold_head_height: Option<BlockHeight>,

    pub hot_db_kind: Option<String>,
}

/// Stores the congestion level of a shard. More info about congestion [here](https://near.github.io/nearcore/architecture/how/receipt-congestion.html?highlight=congestion#receipt-congestion)
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CongestionInfoView {
    #[serde(with = "dec_format")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub delayed_receipts_gas: u128,

    #[serde(with = "dec_format")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub buffered_receipts_gas: u128,

    pub receipt_bytes: u64,

    pub allowed_shard: u16,
}

impl From<CongestionInfo> for CongestionInfoView {
    fn from(congestion_info: CongestionInfo) -> Self {
        match congestion_info {
            CongestionInfo::V1(congestion_info) => congestion_info.into(),
        }
    }
}

impl From<CongestionInfoV1> for CongestionInfoView {
    fn from(congestion_info: CongestionInfoV1) -> Self {
        Self {
            delayed_receipts_gas: congestion_info.delayed_receipts_gas,
            buffered_receipts_gas: congestion_info.buffered_receipts_gas,
            receipt_bytes: congestion_info.receipt_bytes,
            allowed_shard: congestion_info.allowed_shard,
        }
    }
}

impl From<CongestionInfoView> for CongestionInfo {
    fn from(congestion_info: CongestionInfoView) -> Self {
        CongestionInfo::V1(CongestionInfoV1 {
            delayed_receipts_gas: congestion_info.delayed_receipts_gas,
            buffered_receipts_gas: congestion_info.buffered_receipts_gas,
            receipt_bytes: congestion_info.receipt_bytes,
            allowed_shard: congestion_info.allowed_shard,
        })
    }
}

impl CongestionInfoView {
    pub fn congestion_level(&self, config_view: CongestionControlConfigView) -> f64 {
        let congestion_config = CongestionControlConfig::from(config_view);
        // Localized means without considering missed chunks congestion. As far
        // as clients are concerned, this is the only congestion level that
        // matters.
        // Missed chunks congestion exists to reduce incoming load after a
        // number of chunks were missed. It is not a property of a specific
        // chunk but rather a property that changes over time. It is even a bit
        // misleading to call it congestion, as it is not a problem with too
        // much traffic.
        CongestionInfo::from(self.clone()).localized_congestion_level(&congestion_config)
    }
}

#[cfg(test)]
mod envelope_view_tests {
    use super::{ActionView, EccTransactionView, TransactionEnvelopeView};
    use crate::test_utils::assert_bounded_charge;
    use crate::transaction::{EccTransaction, SignedTransaction};
    use near_crypto::InMemorySigner;
    use near_primitives_core::hash::CryptoHash;
    use near_primitives_core::types::Balance;

    pub(super) fn signed_transaction_view() -> TransactionEnvelopeView {
        let signer = InMemorySigner::test_signer(&"alice.near".parse().unwrap());
        let signed_tx = SignedTransaction::send_money(
            1,
            "alice.near".parse().unwrap(),
            "bob.near".parse().unwrap(),
            &signer,
            Balance::from_yoctonear(1),
            CryptoHash::default(),
        );
        TransactionEnvelopeView::Signed(signed_tx.into())
    }

    pub(super) fn external_call_view() -> TransactionEnvelopeView {
        let ecc = EccTransaction::new("wallet.near".parse().unwrap(), vec![1, 2, 3]);
        TransactionEnvelopeView::Unsigned(EccTransactionView::new(
            ecc,
            CryptoHash::hash_bytes(b"id"),
        ))
    }

    #[test]
    fn test_transaction_envelope_view_bounded_charge() {
        let root = size_of::<TransactionEnvelopeView>();
        let signed = root + "alice.near".len() + "bob.near".len() + size_of::<ActionView>();
        let ecc_view = external_call_view();
        let TransactionEnvelopeView::Unsigned(ecc) = &ecc_view else { unreachable!() };
        let state_init_len = ecc.state_init.as_ref().map_or(0, Vec::len);
        let ecc_charge = root + ecc.contract_id.len() + ecc.payload.len() + state_init_len;
        for (view, expected) in [(signed_transaction_view(), signed), (ecc_view, ecc_charge)] {
            let bytes = borsh::to_vec(&view).unwrap();
            assert_eq!(assert_bounded_charge::<TransactionEnvelopeView>(&bytes, expected), view);
        }
    }
}

#[cfg(test)]
#[cfg(not(feature = "nightly"))]
mod tests {
    use super::envelope_view_tests::{external_call_view, signed_transaction_view};
    use super::validator_stake_view::ValidatorStakeView;
    use super::{
        ChunkHeaderView, ChunkTransactionView, ExecutionMetadataView,
        FinalExecutionOutcomeViewEnum, QueryRequest, ReceiptView, StateInitView,
        TransactionEnvelopeView,
    };
    use crate::action::{Action, TransferAction};
    use crate::profile_data_v2::ProfileDataV2;
    use crate::profile_data_v3::ProfileDataV3;
    use crate::receipt::{
        ActionReceipt, ActionReceiptV2, ActionReceiptV3, AuthorizationContext,
        CreationProtocolVersion, Receipt, ReceiptEnum, ReceiptV0,
    };
    use crate::sharding::{ShardChunkHeader, ShardChunkHeaderV3};
    use crate::transaction::{
        ECC_ESCAPE_BYTE, EccTransaction, ExecutionMetadata, TransactionEnvelope,
    };
    use crate::trie_split::TrieSplit;
    use crate::types::validator_stake::ValidatorStake;
    use crate::universal_state_init::RawStateInit;
    use crate::version::{MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION, ProtocolFeature};
    use crate::views::GlobalContractIdentifierView;
    use assert_matches::assert_matches;
    use borsh::BorshDeserialize;
    use near_crypto::{KeyType, MlDsa65PublicKeyHandle, PublicKey, PublicKeyHandle};
    use near_primitives_core::hash::CryptoHash;
    use near_primitives_core::serialize::to_base64;
    use near_primitives_core::types::Balance;
    use serde_json::json;
    use std::collections::BTreeMap;

    /// The view of a validator with a post-quantum key round-trips and shows the hash.
    #[test]
    fn test_validator_stake_view_pq_key_hash() {
        let pq_key_hash = MlDsa65PublicKeyHandle([9; 32]);
        let hybrid = ValidatorStake::new_v2(
            "alice.near".parse().unwrap(),
            PublicKey::empty(KeyType::ED25519),
            pq_key_hash,
            Balance::from_near(1),
        );
        let view = ValidatorStakeView::from(hybrid.clone());
        assert_eq!(ValidatorStake::from(view.clone()), hybrid);
        assert_eq!(
            borsh::from_slice::<ValidatorStakeView>(&borsh::to_vec(&view).unwrap()).unwrap(),
            view
        );
        // Light clients hash the view's bytes in place of the validator's, so they must match.
        assert_eq!(borsh::to_vec(&view).unwrap(), borsh::to_vec(&hybrid).unwrap());

        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["validator_stake_struct_version"], "V2");
        assert_eq!(json["pq_key_hash"], json!(PublicKeyHandle::MlDsa65(pq_key_hash).to_string()));
        assert_eq!(serde_json::from_value::<ValidatorStakeView>(json).unwrap(), view);

        let plain = ValidatorStake::new(
            "bob.near".parse().unwrap(),
            PublicKey::empty(KeyType::ED25519),
            Balance::from_near(1),
        );
        let json = serde_json::to_value(ValidatorStakeView::from(plain)).unwrap();
        assert_eq!(json["validator_stake_struct_version"], "V1");
        assert!(json.get("pq_key_hash").is_none());
    }

    /// Each `state_init` form's JSON round-trips, and an unset one is left out.
    #[test]
    fn test_call_function_state_init_json() {
        let call = |state_init| QueryRequest::CallFunction {
            account_id: "alice.near".parse().unwrap(),
            method_name: "get".to_owned(),
            args: vec![].into(),
            state_init,
        };
        // cspell:ignore AQID
        let cases = [
            (call(None), None),
            (
                call(Some(StateInitView::Universal(RawStateInit(vec![1, 2, 3])))),
                Some(json!({"universal": "AQID"})),
            ),
            (
                call(Some(StateInitView::Deterministic {
                    code: GlobalContractIdentifierView::AccountId("code.near".parse().unwrap()),
                    data: BTreeMap::from([(b"k".to_vec(), b"v".to_vec())]),
                })),
                Some(
                    json!({"deterministic": {"code": {"account_id": "code.near"}, "data": {"aw==": "dg=="}}}),
                ),
            ),
        ];
        for (request, state_init) in cases {
            let value = serde_json::to_value(&request).unwrap();
            assert_eq!(value.get("state_init"), state_init.as_ref());
            assert_eq!(serde_json::from_value::<QueryRequest>(value).unwrap(), request);
        }
    }

    /// Both kinds round-trip in JSON, and a signed transaction keeps its fields beside `kind`.
    #[test]
    fn test_transaction_envelope_view_json_roundtrip() {
        let signed_view = signed_transaction_view();
        let ecc_view = external_call_view();
        assert_matches!(signed_view, TransactionEnvelopeView::Signed(_));
        assert_matches!(ecc_view, TransactionEnvelopeView::Unsigned(_));

        for view in [signed_view.clone(), ecc_view.clone()] {
            let json = serde_json::to_value(&view).unwrap();
            assert_eq!(serde_json::from_value::<TransactionEnvelopeView>(json).unwrap(), view);
        }
        let signed_json = serde_json::to_value(&signed_view).unwrap();
        assert_eq!(signed_json["kind"], "signed");
        assert_eq!(signed_json["signer_id"], "alice.near");
        let ecc_json = serde_json::to_value(&ecc_view).unwrap();
        assert_eq!(ecc_json["kind"], "external_call");
        assert_eq!(ecc_json["transaction_id"], json!(ecc_view.id()));
        assert_eq!(ecc_json["state_init"], serde_json::Value::Null);
    }

    /// The view of a copy that carries a state init shows it, under the unique id of the copy
    /// without it.
    #[test]
    fn test_external_call_view_with_state_init() {
        let without = EccTransaction::new("wallet.near".parse().unwrap(), vec![1, 2, 3]);
        let with = EccTransaction::new_with_state_init(
            without.contract_id().clone(),
            without.payload().to_vec(),
            Some(RawStateInit(vec![4, 5, 6])),
        );
        let view = ChunkTransactionView::new(TransactionEnvelope::from(with), Some(1));
        let without_view = ChunkTransactionView::new(TransactionEnvelope::from(without), Some(1));
        assert_eq!(view.id(), without_view.id());
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["state_init"], json!(to_base64(&[4, 5, 6])));
        assert_eq!(serde_json::from_value::<ChunkTransactionView>(json).unwrap(), view);
    }

    /// An external call in a chunk no canonical block includes has no unique id, `null` in JSON.
    #[test]
    fn test_chunk_transaction_view_without_unique_id() {
        let ecc = EccTransaction::new("wallet.near".parse().unwrap(), vec![1, 2, 3]);
        let view = ChunkTransactionView::new(TransactionEnvelope::from(ecc), None);
        assert_eq!(view.id(), None);
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["kind"], "external_call");
        assert_eq!(json["transaction_id"], serde_json::Value::Null);
        assert_eq!(serde_json::from_value::<ChunkTransactionView>(json).unwrap(), view);
    }

    /// JSON written before transaction views carried `kind` decodes as a signed transaction.
    #[test]
    fn test_transaction_envelope_view_json_without_kind() {
        let signed_view = signed_transaction_view();
        let mut json = serde_json::to_value(&signed_view).unwrap();
        json.as_object_mut().unwrap().remove("kind");
        assert_eq!(serde_json::from_value::<TransactionEnvelopeView>(json).unwrap(), signed_view);
    }

    /// A signed transaction's view keeps the borsh bytes of its `SignedTransactionView`, and an
    /// external call's view, which starts with the escape byte, round-trips.
    #[test]
    fn test_transaction_envelope_view_borsh() {
        let signed_view = signed_transaction_view();
        let TransactionEnvelopeView::Signed(signed_tx_view) = &signed_view else { unreachable!() };
        let signed_bytes = borsh::to_vec(&signed_view).unwrap();
        assert_eq!(signed_bytes, borsh::to_vec(signed_tx_view).unwrap());

        let ecc_view = external_call_view();
        let ecc_bytes = borsh::to_vec(&ecc_view).unwrap();
        assert_eq!(ecc_bytes[0], ECC_ESCAPE_BYTE);

        for (view, bytes) in [(signed_view, signed_bytes), (ecc_view, ecc_bytes)] {
            assert_eq!(TransactionEnvelopeView::try_from_slice(&bytes).unwrap(), view);
        }
    }

    #[test]
    fn test_chunk_header_proposed_split_json_roundtrip() {
        let mut view: ChunkHeaderView = ShardChunkHeader::V3(ShardChunkHeaderV3::new_dummy(
            1,
            0.into(),
            CryptoHash::default(),
            MIN_SUPPORTED_PROTOCOL_VERSION,
        ))
        .into();
        // Missing, present-null and present-value distinguish header versions.
        for proposed_split in [None, Some(None), Some(Some(TrieSplit::dummy()))] {
            view.proposed_split = proposed_split.clone();
            let json = serde_json::to_value(&view).unwrap();
            assert_eq!(json.get("proposed_split").is_some(), proposed_split.is_some());
            let decoded: ChunkHeaderView = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(decoded.proposed_split, proposed_split);
            assert_eq!(serde_json::to_value(&decoded).unwrap(), json);
            // Version selection affects the recomputed chunk hash.
            let expected_header: ShardChunkHeader = view.clone().into();
            let decoded_header: ShardChunkHeader = decoded.into();
            assert_eq!(decoded_header.chunk_hash(), expected_header.chunk_hash());
        }
    }

    /// The JSON representation used in RPC responses must not remove or rename
    /// fields, only adding fields is allowed or we risk breaking clients.
    #[test]
    fn test_runtime_config_view() {
        use near_parameters::{RuntimeConfig, RuntimeConfigStore, RuntimeConfigView};

        let config_store = RuntimeConfigStore::new();
        let config = config_store.get_config(PROTOCOL_VERSION);
        let view = RuntimeConfigView::from(RuntimeConfig::clone(config));
        insta::assert_json_snapshot!(&view, { ".wasm_config.vm_kind" => "<REDACTED>"});
    }

    /// `ExecutionMetadataView` with profile V1 displayed on the RPC should not change.
    #[test]
    fn test_exec_metadata_v1_view() {
        let metadata = ExecutionMetadata::V1;
        let view = ExecutionMetadataView::from(metadata);
        insta::assert_json_snapshot!(view);
    }

    /// `ExecutionMetadataView` with profile V2 displayed on the RPC should not change.
    #[test]
    fn test_exec_metadata_v2_view() {
        let metadata = ExecutionMetadata::V2(ProfileDataV2::test());
        let view = ExecutionMetadataView::from(metadata);
        insta::assert_json_snapshot!(view);
    }

    /// `ExecutionMetadataView` with profile V3 displayed on the RPC should not change.
    #[test]
    fn test_exec_metadata_v3_view() {
        let metadata = ExecutionMetadata::V3(ProfileDataV3::test().into());
        let view = ExecutionMetadataView::from(metadata);
        insta::assert_json_snapshot!(view);
    }

    /// `ExecutionMetadataView` with V4 metadata exposes both the gas profile
    /// (same layout as V3) and the per-action contract list.
    #[test]
    fn test_exec_metadata_v4_view() {
        use crate::transaction::ExecutionMetadataV4;
        use near_primitives_core::account::AccountContract;
        let metadata = ExecutionMetadata::V4(Box::new(ExecutionMetadataV4 {
            profile: ProfileDataV3::test(),
            // Receipt with two actions: a Transfer (no contract) followed by
            // a FunctionCall against a local contract.
            contracts: vec![AccountContract::None, AccountContract::Local(CryptoHash([7u8; 32]))],
        }));
        let view = ExecutionMetadataView::from(metadata);
        insta::assert_json_snapshot!(view);
    }

    /// A receipt goes through its JSON view and back with the same bytes.
    fn assert_receipt_view_round_trip(receipt: Receipt) -> serde_json::Value {
        let json = serde_json::to_value(ReceiptView::from(receipt.clone())).unwrap();
        let view: ReceiptView = serde_json::from_value(json.clone()).unwrap();
        let round_trip = Receipt::try_from(view).unwrap();
        assert_eq!(borsh::to_vec(&round_trip).unwrap(), borsh::to_vec(&receipt).unwrap());
        json
    }

    fn action_receipt_with(receipt: ReceiptEnum) -> Receipt {
        Receipt::V0(ReceiptV0 {
            predecessor_id: "contract.near".parse().unwrap(),
            receiver_id: "callee.near".parse().unwrap(),
            receipt_id: CryptoHash::hash_bytes(b"receipt"),
            receipt,
        })
    }

    /// The receipts of an external call's chain use tags 7 and 8, and their view names the
    /// external call as what authorized them and the version they were created at.
    #[test]
    fn test_external_call_receipt_view_round_trip() {
        let creation_protocol_version = CreationProtocolVersion(PROTOCOL_VERSION - 1);
        let action_receipt = ActionReceiptV3 {
            signer_id: "contract.near".parse().unwrap(),
            refund_to: None,
            authorization_context: AuthorizationContext::ExternalContractCall,
            gas_price: Balance::from_yoctonear(100),
            creation_protocol_version,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![Action::Transfer(TransferAction { deposit: Balance::from_near(1) })],
        };
        let action = ReceiptEnum::ActionV3(action_receipt.clone());
        let promise_yield = ReceiptEnum::PromiseYieldV3(action_receipt);
        assert_eq!(borsh::to_vec(&action).unwrap()[0], 7);
        assert_eq!(borsh::to_vec(&promise_yield).unwrap()[0], 8);

        for receipt in [action, promise_yield] {
            let mut json = assert_receipt_view_round_trip(action_receipt_with(receipt));
            let view = &mut json["receipt"]["Action"];
            assert_eq!(view["authorization_context"], json!("ExternalContractCall"));
            assert_eq!(view["creation_protocol_version"], json!(PROTOCOL_VERSION - 1));
            assert!(view.get("signer_public_key").is_none());

            // A view of an external call's receipt without the creation version does not convert.
            view.as_object_mut().unwrap().remove("creation_protocol_version");
            let view: ReceiptView = serde_json::from_value(json).unwrap();
            assert!(Receipt::try_from(view).is_err());
        }
    }

    /// The V3 receipts of a signed transaction stay V3 through the view, which shows the version
    /// they were created at.
    #[test]
    fn test_signed_v3_receipt_view_round_trip() {
        let signer_public_key = PublicKey::empty(KeyType::ED25519);
        let refund_tos = [None, Some("refund.near".parse().unwrap())];
        for refund_to in refund_tos {
            let action_receipt = ActionReceiptV3 {
                signer_id: "signer.near".parse().unwrap(),
                refund_to,
                authorization_context: AuthorizationContext::AccessKey(signer_public_key.clone()),
                gas_price: Balance::from_yoctonear(100),
                creation_protocol_version: CreationProtocolVersion(PROTOCOL_VERSION - 1),
                output_data_receivers: vec![],
                input_data_ids: vec![],
                actions: vec![],
            };
            let action = ReceiptEnum::ActionV3(action_receipt.clone());
            let promise_yield = ReceiptEnum::PromiseYieldV3(action_receipt);
            for receipt in [action, promise_yield] {
                let json = assert_receipt_view_round_trip(action_receipt_with(receipt));
                let view = &json["receipt"]["Action"];
                assert_eq!(view["signer_public_key"], json!(signer_public_key));
                assert_eq!(view["creation_protocol_version"], json!(PROTOCOL_VERSION - 1));
            }
        }
    }

    /// The V1 and V2 receipts of a signed transaction keep their version through the view, which
    /// shows the key that signed it as `signer_public_key`. The view has none of the fields that
    /// only an `ActionReceiptV3` has.
    #[test]
    fn test_signed_receipt_view_round_trip() {
        let signer_public_key = PublicKey::empty(KeyType::ED25519);
        let v1 = ReceiptEnum::Action(ActionReceipt {
            signer_id: "signer.near".parse().unwrap(),
            signer_public_key: signer_public_key.clone(),
            gas_price: Balance::from_yoctonear(100),
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![],
        });
        let v2 = ReceiptEnum::ActionV2(ActionReceiptV2 {
            signer_id: "signer.near".parse().unwrap(),
            refund_to: Some("refund.near".parse().unwrap()),
            signer_public_key: signer_public_key.clone(),
            gas_price: Balance::from_yoctonear(100),
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![],
        });
        for receipt in [v1, v2] {
            let json = assert_receipt_view_round_trip(action_receipt_with(receipt));
            let view = &json["receipt"]["Action"];
            assert_eq!(view["signer_public_key"], json!(signer_public_key));
            assert!(view.get("authorization_context").is_none());
            assert!(view.get("creation_protocol_version").is_none());
        }
    }

    /// A receipt view whose signer key disagrees with its authorization context does not convert.
    #[test]
    fn test_receipt_view_with_contradicting_key_is_refused() {
        let signer_public_key = PublicKey::empty(KeyType::ED25519);
        let other_public_key = PublicKey::from_seed(KeyType::ED25519, "other");
        let receipt = action_receipt_with(ReceiptEnum::ActionV3(ActionReceiptV3 {
            signer_id: "signer.near".parse().unwrap(),
            refund_to: None,
            authorization_context: AuthorizationContext::AccessKey(signer_public_key),
            gas_price: Balance::from_yoctonear(100),
            creation_protocol_version: CreationProtocolVersion(PROTOCOL_VERSION),
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![],
        }));
        let json = assert_receipt_view_round_trip(receipt);
        let contradicting_contexts =
            [json!("ExternalContractCall"), json!({"AccessKey": other_public_key})];
        for authorization_context in contradicting_contexts {
            let mut json = json.clone();
            json["receipt"]["Action"]["authorization_context"] = authorization_context;
            let view: ReceiptView = serde_json::from_value(json).unwrap();
            assert!(Receipt::try_from(view).is_err());
        }
    }

    /// The view of an action receipt has both `authorization_context` and
    /// `creation_protocol_version`, the fields of an `ActionReceiptV3`, or neither.
    #[test]
    fn test_receipt_view_with_one_v3_field_is_refused() {
        let signer_public_key = PublicKey::empty(KeyType::ED25519);
        let receipt = action_receipt_with(ReceiptEnum::ActionV3(ActionReceiptV3 {
            signer_id: "signer.near".parse().unwrap(),
            refund_to: None,
            authorization_context: AuthorizationContext::AccessKey(signer_public_key),
            gas_price: Balance::from_yoctonear(100),
            creation_protocol_version: CreationProtocolVersion(PROTOCOL_VERSION),
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![],
        }));
        let json = assert_receipt_view_round_trip(receipt);
        for field in ["authorization_context", "creation_protocol_version"] {
            let mut json = json.clone();
            json["receipt"]["Action"].as_object_mut().unwrap().remove(field);
            let view: ReceiptView = serde_json::from_value(json).unwrap();
            assert!(Receipt::try_from(view).is_err());
        }
    }

    #[test]
    fn test_deserialize_execution_outcome_with_receipt() {
        // Real JSON-RPC response for 'EXPERIMENTAL_tx_status' method
        // cspell:ignore mainchain
        let json = r#"{"final_execution_status":"FINAL","receipts":[{"predecessor_id":"system","priority":0,"receipt":{"Action":{"actions":[{"Transfer":{"deposit":"17930928991009412192152"}}],"gas_price":"0","input_data_ids":[],"is_promise_yield":false,"output_data_receivers":[],"signer_id":"btc-client.testnet","signer_public_key":"ed25519:HM7ax8jJf41JozvanXepzhtD45AeRFcwJQCuLXFuDkjA"}},"receipt_id":"8ZD92cLpoCEU46hPGFfk3VqZpU8s6DoQhZ4pCMqWwDT6","receiver_id":"btc-client.testnet"}],"receipts_outcome":[{"block_hash":"9SP8Y3sVADWNN5QoEB5CsvPUE5HT4o8YfBaCnhLss87K","id":"e2XGEosf843XMiCJHvZufvHKyw419ZYibDBdVJQr9cB","outcome":{"executor_id":"btc-client.testnet","gas_burnt":2906160054161,"logs":["Block hash: 0000000000000000ee617846a3e081ae2f30091451442e1b5fb027d8eba09b3a","Saving to mainchain"],"metadata":{"gas_profile":[{"cost":"BASE","cost_category":"WASM_HOST_COST","gas_used":"8472579552"},{"cost":"CONTRACT_LOADING_BASE","cost_category":"WASM_HOST_COST","gas_used":"35445963"},{"cost":"CONTRACT_LOADING_BYTES","cost_category":"WASM_HOST_COST","gas_used":"413841688515"},{"cost":"LOG_BASE","cost_category":"WASM_HOST_COST","gas_used":"7086626100"},{"cost":"LOG_BYTE","cost_category":"WASM_HOST_COST","gas_used":"1253885145"},{"cost":"READ_CACHED_TRIE_NODE","cost_category":"WASM_HOST_COST","gas_used":"102600000000"},{"cost":"READ_MEMORY_BASE","cost_category":"WASM_HOST_COST","gas_used":"54807127200"},{"cost":"READ_MEMORY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"2873807748"},{"cost":"READ_REGISTER_BASE","cost_category":"WASM_HOST_COST","gas_used":"22654486674"},{"cost":"READ_REGISTER_BYTE","cost_category":"WASM_HOST_COST","gas_used":"51252240"},{"cost":"SHA256_BASE","cost_category":"WASM_HOST_COST","gas_used":"13622910750"},{"cost":"SHA256_BYTE","cost_category":"WASM_HOST_COST","gas_used":"3400546491"},{"cost":"STORAGE_READ_BASE","cost_category":"WASM_HOST_COST","gas_used":"450854766000"},{"cost":"STORAGE_READ_KEY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"4952405280"},{"cost":"STORAGE_READ_VALUE_BYTE","cost_category":"WASM_HOST_COST","gas_used":"1806743610"},{"cost":"STORAGE_WRITE_BASE","cost_category":"WASM_HOST_COST","gas_used":"256786944000"},{"cost":"STORAGE_WRITE_EVICTED_BYTE","cost_category":"WASM_HOST_COST","gas_used":"2826323016"},{"cost":"STORAGE_WRITE_KEY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"5638629360"},{"cost":"STORAGE_WRITE_VALUE_BYTE","cost_category":"WASM_HOST_COST","gas_used":"8685190920"},{"cost":"TOUCHING_TRIE_NODE","cost_category":"WASM_HOST_COST","gas_used":"434752810002"},{"cost":"UTF8_DECODING_BASE","cost_category":"WASM_HOST_COST","gas_used":"6223558122"},{"cost":"UTF8_DECODING_BYTE","cost_category":"WASM_HOST_COST","gas_used":"27700145505"},{"cost":"WASM_INSTRUCTION","cost_category":"WASM_HOST_COST","gas_used":"126491330196"},{"cost":"WRITE_MEMORY_BASE","cost_category":"WASM_HOST_COST","gas_used":"28037948610"},{"cost":"WRITE_MEMORY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"1459941792"},{"cost":"WRITE_REGISTER_BASE","cost_category":"WASM_HOST_COST","gas_used":"28655224860"},{"cost":"WRITE_REGISTER_BYTE","cost_category":"WASM_HOST_COST","gas_used":"2311350912"}],"version":3},"receipt_ids":["8ZD92cLpoCEU46hPGFfk3VqZpU8s6DoQhZ4pCMqWwDT6"],"status":{"SuccessValue":""},"tokens_burnt":"290616005416100000000"},"proof":[{"direction":"Left","hash":"BoQHueiPH9e4C7fkxouV4tFpGZ4hK5fJhKQnPBWwPazS"},{"direction":"Right","hash":"Ayxj8iVFTJMzZa7estoTtuBKJaUNhoipaaM7WmTjkkiS"}]},{"block_hash":"3rEx3xmgLCRgUfSgueD71YNrJYQYNvhtkXaqVQxdmj4U","id":"8ZD92cLpoCEU46hPGFfk3VqZpU8s6DoQhZ4pCMqWwDT6","outcome":{"executor_id":"btc-client.testnet","gas_burnt":223182562500,"logs":[],"metadata":{"gas_profile":[],"version":3},"receipt_ids":[],"status":{"SuccessValue":""},"tokens_burnt":"0"},"proof":[{"direction":"Right","hash":"8yEwg14D2GyyLNnJMxdSLDJKyrKShMAL3zTnf9YpQyPW"},{"direction":"Right","hash":"2UK7BfpHf9fCCsvmfHktDfz6Rh8sFihhN6cuTU3R4BBA"}]}],"status":{"SuccessValue":""},"transaction":{"actions":[{"FunctionCall":{"args":"AQAAAABA0CKoR96WKs+KPP6zPl0flT6XC91eR3uAUgwNAAAAAAAAAAzcZU0cipmejc+wGqnRJchd5uM6qRJM5Oojp3FrkJ2HVmGyZsnyFBlkvks8","deposit":"0","gas":100000000000000,"method_name":"submit_blocks"}}],"hash":"GMUCDLHFJVvmZYXmPf9QeUVAt9r9hXcQP1yL5emPFnvx","nonce":170437577001422,"priority_fee":0,"public_key":"ed25519:HM7ax8jJf41JozvanXepzhtD45AeRFcwJQCuLXFuDkjA","receiver_id":"btc-client.testnet","signature":"ed25519:2Qe3ccPSdzPddk764vm5jt4yXcvXgYQz3WzGF3oXpZLuaRa6ggpD131nSSy3FRVPquCvxYqgMGtdum8TKX3dVqNk","signer_id":"btc-client.testnet"},"transaction_outcome":{"block_hash":"9SP8Y3sVADWNN5QoEB5CsvPUE5HT4o8YfBaCnhLss87K","id":"GMUCDLHFJVvmZYXmPf9QeUVAt9r9hXcQP1yL5emPFnvx","outcome":{"executor_id":"btc-client.testnet","gas_burnt":308276385598,"logs":[],"metadata":{"gas_profile":null,"version":1},"receipt_ids":["e2XGEosf843XMiCJHvZufvHKyw419ZYibDBdVJQr9cB"],"status":{"SuccessReceiptId":"e2XGEosf843XMiCJHvZufvHKyw419ZYibDBdVJQr9cB"},"tokens_burnt":"30827638559800000000"},"proof":[{"direction":"Right","hash":"HDgWEk2okmDdAFAVf6ffxGBH6F6vdLM1X3H5Fmaafe4S"},{"direction":"Right","hash":"Ayxj8iVFTJMzZa7estoTtuBKJaUNhoipaaM7WmTjkkiS"}]}}"#;
        let view: FinalExecutionOutcomeViewEnum = serde_json::from_str(json).unwrap();
        assert!(matches!(view, FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(_)));
    }

    #[test]
    fn test_deserialize_execution_outcome_without_receipt() {
        // Real JSON-RPC response for 'tx' method
        let json = r#"{"final_execution_status":"FINAL","receipts_outcome":[{"block_hash":"9SP8Y3sVADWNN5QoEB5CsvPUE5HT4o8YfBaCnhLss87K","id":"e2XGEosf843XMiCJHvZufvHKyw419ZYibDBdVJQr9cB","outcome":{"executor_id":"btc-client.testnet","gas_burnt":2906160054161,"logs":["Block hash: 0000000000000000ee617846a3e081ae2f30091451442e1b5fb027d8eba09b3a","Saving to mainchain"],"metadata":{"gas_profile":[{"cost":"BASE","cost_category":"WASM_HOST_COST","gas_used":"8472579552"},{"cost":"CONTRACT_LOADING_BASE","cost_category":"WASM_HOST_COST","gas_used":"35445963"},{"cost":"CONTRACT_LOADING_BYTES","cost_category":"WASM_HOST_COST","gas_used":"413841688515"},{"cost":"LOG_BASE","cost_category":"WASM_HOST_COST","gas_used":"7086626100"},{"cost":"LOG_BYTE","cost_category":"WASM_HOST_COST","gas_used":"1253885145"},{"cost":"READ_CACHED_TRIE_NODE","cost_category":"WASM_HOST_COST","gas_used":"102600000000"},{"cost":"READ_MEMORY_BASE","cost_category":"WASM_HOST_COST","gas_used":"54807127200"},{"cost":"READ_MEMORY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"2873807748"},{"cost":"READ_REGISTER_BASE","cost_category":"WASM_HOST_COST","gas_used":"22654486674"},{"cost":"READ_REGISTER_BYTE","cost_category":"WASM_HOST_COST","gas_used":"51252240"},{"cost":"SHA256_BASE","cost_category":"WASM_HOST_COST","gas_used":"13622910750"},{"cost":"SHA256_BYTE","cost_category":"WASM_HOST_COST","gas_used":"3400546491"},{"cost":"STORAGE_READ_BASE","cost_category":"WASM_HOST_COST","gas_used":"450854766000"},{"cost":"STORAGE_READ_KEY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"4952405280"},{"cost":"STORAGE_READ_VALUE_BYTE","cost_category":"WASM_HOST_COST","gas_used":"1806743610"},{"cost":"STORAGE_WRITE_BASE","cost_category":"WASM_HOST_COST","gas_used":"256786944000"},{"cost":"STORAGE_WRITE_EVICTED_BYTE","cost_category":"WASM_HOST_COST","gas_used":"2826323016"},{"cost":"STORAGE_WRITE_KEY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"5638629360"},{"cost":"STORAGE_WRITE_VALUE_BYTE","cost_category":"WASM_HOST_COST","gas_used":"8685190920"},{"cost":"TOUCHING_TRIE_NODE","cost_category":"WASM_HOST_COST","gas_used":"434752810002"},{"cost":"UTF8_DECODING_BASE","cost_category":"WASM_HOST_COST","gas_used":"6223558122"},{"cost":"UTF8_DECODING_BYTE","cost_category":"WASM_HOST_COST","gas_used":"27700145505"},{"cost":"WASM_INSTRUCTION","cost_category":"WASM_HOST_COST","gas_used":"126491330196"},{"cost":"WRITE_MEMORY_BASE","cost_category":"WASM_HOST_COST","gas_used":"28037948610"},{"cost":"WRITE_MEMORY_BYTE","cost_category":"WASM_HOST_COST","gas_used":"1459941792"},{"cost":"WRITE_REGISTER_BASE","cost_category":"WASM_HOST_COST","gas_used":"28655224860"},{"cost":"WRITE_REGISTER_BYTE","cost_category":"WASM_HOST_COST","gas_used":"2311350912"}],"version":3},"receipt_ids":["8ZD92cLpoCEU46hPGFfk3VqZpU8s6DoQhZ4pCMqWwDT6"],"status":{"SuccessValue":""},"tokens_burnt":"290616005416100000000"},"proof":[{"direction":"Left","hash":"BoQHueiPH9e4C7fkxouV4tFpGZ4hK5fJhKQnPBWwPazS"},{"direction":"Right","hash":"Ayxj8iVFTJMzZa7estoTtuBKJaUNhoipaaM7WmTjkkiS"}]},{"block_hash":"3rEx3xmgLCRgUfSgueD71YNrJYQYNvhtkXaqVQxdmj4U","id":"8ZD92cLpoCEU46hPGFfk3VqZpU8s6DoQhZ4pCMqWwDT6","outcome":{"executor_id":"btc-client.testnet","gas_burnt":223182562500,"logs":[],"metadata":{"gas_profile":[],"version":3},"receipt_ids":[],"status":{"SuccessValue":""},"tokens_burnt":"0"},"proof":[{"direction":"Right","hash":"8yEwg14D2GyyLNnJMxdSLDJKyrKShMAL3zTnf9YpQyPW"},{"direction":"Right","hash":"2UK7BfpHf9fCCsvmfHktDfz6Rh8sFihhN6cuTU3R4BBA"}]}],"status":{"SuccessValue":""},"transaction":{"actions":[{"FunctionCall":{"args":"AQAAAABA0CKoR96WKs+KPP6zPl0flT6XC91eR3uAUgwNAAAAAAAAAAzcZU0cipmejc+wGqnRJchd5uM6qRJM5Oojp3FrkJ2HVmGyZsnyFBlkvks8","deposit":"0","gas":100000000000000,"method_name":"submit_blocks"}}],"hash":"GMUCDLHFJVvmZYXmPf9QeUVAt9r9hXcQP1yL5emPFnvx","nonce":170437577001422,"priority_fee":0,"public_key":"ed25519:HM7ax8jJf41JozvanXepzhtD45AeRFcwJQCuLXFuDkjA","receiver_id":"btc-client.testnet","signature":"ed25519:2Qe3ccPSdzPddk764vm5jt4yXcvXgYQz3WzGF3oXpZLuaRa6ggpD131nSSy3FRVPquCvxYqgMGtdum8TKX3dVqNk","signer_id":"btc-client.testnet"},"transaction_outcome":{"block_hash":"9SP8Y3sVADWNN5QoEB5CsvPUE5HT4o8YfBaCnhLss87K","id":"GMUCDLHFJVvmZYXmPf9QeUVAt9r9hXcQP1yL5emPFnvx","outcome":{"executor_id":"btc-client.testnet","gas_burnt":308276385598,"logs":[],"metadata":{"gas_profile":null,"version":1},"receipt_ids":["e2XGEosf843XMiCJHvZufvHKyw419ZYibDBdVJQr9cB"],"status":{"SuccessReceiptId":"e2XGEosf843XMiCJHvZufvHKyw419ZYibDBdVJQr9cB"},"tokens_burnt":"30827638559800000000"},"proof":[{"direction":"Right","hash":"HDgWEk2okmDdAFAVf6ffxGBH6F6vdLM1X3H5Fmaafe4S"},{"direction":"Right","hash":"Ayxj8iVFTJMzZa7estoTtuBKJaUNhoipaaM7WmTjkkiS"}]}}"#;
        let view: FinalExecutionOutcomeViewEnum = serde_json::from_str(json).unwrap();
        assert!(matches!(view, FinalExecutionOutcomeViewEnum::FinalExecutionOutcome(_)));
    }

    #[test]
    fn test_deserialize_global_contract_identifier_view_hash_deprecated() {
        assert_matches!(
            deserialize_global_contract_identifier(json!(
                "9SP8Y3sVADWNN5QoEB5CsvPUE5HT4o8YfBaCnhLss87K"
            )),
            GlobalContractIdentifierView::CodeHash(_)
        );
    }

    #[test]
    fn test_deserialize_global_contract_identifier_view_account_id_deprecated() {
        assert_matches!(
            deserialize_global_contract_identifier(json!("alice.near")),
            GlobalContractIdentifierView::AccountId(_)
        );
    }

    #[test]
    fn test_deserialize_global_contract_identifier_view_hash() {
        assert_matches!(
            deserialize_global_contract_identifier(
                json!({ "hash": "9SP8Y3sVADWNN5QoEB5CsvPUE5HT4o8YfBaCnhLss87K" })
            ),
            GlobalContractIdentifierView::CodeHash(_)
        );
    }

    #[test]
    fn test_deserialize_global_contract_identifier_view_account_id() {
        assert_matches!(
            deserialize_global_contract_identifier(json!({ "account_id": "alice.near" })),
            GlobalContractIdentifierView::AccountId(_)
        );
    }

    #[test]
    fn test_serialize_global_contract_identifier_view_hash() {
        assert_eq!(
            serde_json::to_value(GlobalContractIdentifierView::CodeHash(CryptoHash::hash_bytes(
                b"42"
            )))
            .unwrap(),
            json!({ "hash": "8kzzuAWtRcnhd4SnD2zeEuieq5VtuA8nsNcBgzpRaLuE" })
        );
    }

    #[test]
    fn test_serialize_global_contract_identifier_view_account_id() {
        assert_eq!(
            serde_json::to_value(GlobalContractIdentifierView::AccountId(
                "alice.near".parse().unwrap()
            ))
            .unwrap(),
            json!({ "account_id": "alice.near" })
        );
    }

    fn deserialize_global_contract_identifier(
        json: serde_json::Value,
    ) -> GlobalContractIdentifierView {
        serde_json::from_value(json).unwrap()
    }

    /// A fixed block header in the JSON form the `block` RPC returns. The values are arbitrary;
    /// `hash` is a placeholder, since the conversion to `BlockHeader` recomputes it.
    fn golden_header_view(latest_protocol_version: u32) -> super::BlockHeaderView {
        serde_json::from_value(serde_json::json!({
            "height": 4,
            "prev_height": 3,
            "epoch_id": "11111111111111111111111111111111",
            "next_epoch_id": "AuatKw3hiGmXed3uT2u4Die6ZRGZhEHn34kTyVpGnYLM",
            "hash": "11111111111111111111111111111111",
            "prev_hash": "BUcVEkMq3DcZzDGgeh1sb7FFuD86XYcXpEt25Cf34LuP",
            "prev_state_root": "Bn786g4GdJJigSP4qRSaVCfeMotWVX88cV1LTZhD6o3z",
            "block_body_hash": "4K3NiGuqYGqKPnYp6XeGd2kdN4P9veL6rYcWkLKWXZCu",
            "chunk_receipts_root": "9ETNjrt6MkwTgSVMMbpukfxRshSD1avBUUa4R4NuqwHv",
            "chunk_headers_root": "Fk7jeakmi8eruvv4L4ToKs7MV1YG64ETZtASQYjGBWK1",
            "chunk_tx_root": "7tkzFg8RHBmMw1ncRJZCCZAizgq4rwCftTKYLce8RU8t",
            "outcome_root": "7tkzFg8RHBmMw1ncRJZCCZAizgq4rwCftTKYLce8RU8t",
            "chunks_included": 1,
            "challenges_root": "11111111111111111111111111111111",
            "timestamp": 1642022757141096960u64,
            "timestamp_nanosec": "1642022757141096960",
            "random_value": "GxYrjCxQtfG2K7hX6w4aPs3usTskzfCkbVc2icSQMF7h",
            "validator_proposals": [],
            "chunk_mask": [true],
            "gas_price": "1000000000",
            "block_ordinal": 4,
            "total_supply": "3000000000000000000000000000000000",
            "challenges_result": [],
            "last_final_block": "GTudmqKJQjEVCrdi31vcHqXoEpvEScmZ9BhBf3gPJ4pp",
            "last_ds_final_block": "BUcVEkMq3DcZzDGgeh1sb7FFuD86XYcXpEt25Cf34LuP",
            "next_bp_hash": "236RGxQc2xSqukyiBkixtZSqKu679ZxeS6vP8zzAL9vW",
            "block_merkle_root": "Gf3uWgULzc5WDuaAq4feehh7M1TFRFxTWVv2xH6AsnpA",
            "epoch_sync_data_hash": "4JTQn5LGcxdx4xstsAXgXHcP3oHKatzdzHBw6atBDSWV",
            "approvals": [
                "ed25519:5Jdeg8rk5hAbcooyxXQSTcxBgUK39Z8Qtfkhqmpi26biU26md5wBiFvkAEGXrMyn3sgq3cTMG8Lr3HD7RxWPjkPh",
                "ed25519:4vqTaN6bucu6ALsb1m15e8HWGGxLQeKJhWrcU8zPRrzfkZbakaSzW8rfas2ZG89rFKheZUyrnZRKooRny6YKFyKi"
            ],
            "signature": "ed25519:5mGi9dyuyt7TnSpPFjbEWSJThDdiEV9NNQB11knXvRbxSv8XfBT5tdVVFypeqpZjeB3fD7qgJpWhTj3KvdGbcXdu",
            "latest_protocol_version": latest_protocol_version,
            "chunk_endorsements": [[]],
            "shard_split": null,
            "prev_last_certified_block_epoch_id": "AuatKw3hiGmXed3uT2u4Die6ZRGZhEHn34kTyVpGnYLM",
            "spice_chunk_endorsement_stats": [{"produced": 1, "expected": 1}],
            "chunk_execution_root": "Fk7jeakmi8eruvv4L4ToKs7MV1YG64ETZtASQYjGBWK1"
        }))
        .unwrap()
    }

    fn block_hash(view: &super::BlockHeaderView) -> String {
        crate::block_header::BlockHeader::from(view.clone()).hash().to_string()
    }

    #[test]
    fn test_block_header_view_golden_hashes_v6() {
        // A protocol version before SPICE, so the view becomes a V6 header. It is fixed because
        // the protocol version is part of the hash.
        const PRE_SPICE_PROTOCOL_VERSION: u32 = 85;
        assert!(!ProtocolFeature::Spice.enabled(PRE_SPICE_PROTOCOL_VERSION));
        let mut view = golden_header_view(PRE_SPICE_PROTOCOL_VERSION);
        assert_eq!(block_hash(&view), "FBcx8PKXWQtSKfmJQvH6be2tNf8PRHbYUNYFX9XoxUGa");

        view.block_body_hash =
            Some("4rMxTeTF9LehPbzB2xhVa4xWVtbyjRfvL7qsxc8sL7WP".parse().unwrap());
        assert_eq!(block_hash(&view), "FAn344x1fj21imw7vVvV4iD9MVpLc6Hiu1yBPsmbmAEn");

        view.epoch_sync_data_hash = None;
        assert_eq!(block_hash(&view), "DD2m1gUMpqwmvMAYx4Ksz46X36pwGJ1cRZKwKd7tFnD1");

        view.approvals[1] = None;
        assert_eq!(block_hash(&view), "385ho8UR9G3eEJvcCRRHr4JyNXRGyLPEX3qyWBx6NKc8");
    }

    #[test]
    fn test_block_header_view_golden_hashes_v8() {
        // The first SPICE protocol version, so the view becomes a V8 header. The protocol version
        // is part of the hash: moving it changes these hashes.
        let mut view = golden_header_view(ProtocolFeature::Spice.protocol_version());
        assert_eq!(block_hash(&view), "997GVd13gtx1FURrxM8ao1AhSnBtB2encX4zkEdyk9az");

        view.block_body_hash =
            Some("4rMxTeTF9LehPbzB2xhVa4xWVtbyjRfvL7qsxc8sL7WP".parse().unwrap());
        assert_eq!(block_hash(&view), "38JaXHLjT4XGTpuorr3TruXDMC7FWMEtkm2cfvkvNywB");

        view.epoch_sync_data_hash = None;
        assert_eq!(block_hash(&view), "88wkaYfAiZVuJ9gbFRkYwf5aCrmjZ5Xucar8bQYsfeLF");

        view.approvals[1] = None;
        assert_eq!(block_hash(&view), "GiW2PF8J5EnAEqeN4ccwRBhREXMScRyLVPEHCoGrydY1");
    }
}
