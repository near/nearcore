use self::chunk_extra::ChunkExtra;
use crate::account::{AccessKey, Account};
use crate::borsh_bounded;
use crate::errors::EpochError;
use crate::hash::CryptoHash;
use crate::merkle::merklize;
use crate::shard_layout::ShardLayout;
use crate::spice::chunk_endorsement::SpiceStoredVerifiedEndorsement;
use crate::trie_key::TrieKey;
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
pub use chunk_validator_stats::ChunkStats;
use near_crypto::{MlDsa65PublicKeyHandle, PublicKey, PublicKeyHandle, PublicKeyOrHandle};
use near_primitives_core::hash::hash;
/// Reexport primitive types
pub use near_primitives_core::types::*;
use near_schema_checker_lib::ProtocolSchema;
use serde_with::base64::Base64;
use serde_with::serde_as;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;

mod chunk_validator_stats;

/// Hash used by to store state root.
pub type StateRoot = CryptoHash;

/// An arbitrary static string to make sure that this struct cannot be
/// serialized to look identical to another serialized struct. For chunk
/// production we are signing a chunk hash, so we need to make sure that
/// this signature means something different.
///
/// This is a messy workaround until we know what to do with NEP 483.
pub(crate) type SignatureDifferentiator = String;
pub(crate) type StaticSignatureDifferentiator = &'static str;

/// Different types of finality.
#[derive(
    serde::Serialize, serde::Deserialize, Default, Clone, Debug, PartialEq, Eq, arbitrary::Arbitrary,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum Finality {
    #[serde(rename = "optimistic")]
    None,
    #[serde(rename = "near-final")]
    DoomSlug,
    #[serde(rename = "final")]
    #[default]
    Final,
}

/// Account ID with one of its keys, named by public key or by handle.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccountWithPublicKey {
    pub account_id: AccountId,
    pub public_key: PublicKeyOrHandle,
}

/// Account info for validators
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AccountInfo {
    pub account_id: AccountId,
    pub public_key: PublicKey,
    pub amount: Balance,
}

/// This type is used to mark keys (arrays of bytes) that are queried from store.
///
/// NOTE: Currently, this type is only used in the view_client and RPC to be able to transparently
/// pretty-serialize the bytes arrays as base64-encoded strings (see `serialize.rs`).
#[serde_as]
#[derive(
    serde::Serialize,
    serde::Deserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    derive_more::Deref,
    derive_more::From,
    derive_more::Into,
    BorshSerialize,
    BorshDeserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct StoreKey(
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(schema_with = "crate::serialize::base64_schema"))]
    Vec<u8>,
);

/// This type is used to mark values returned from store (arrays of bytes).
///
/// NOTE: Currently, this type is only used in the view_client and RPC to be able to transparently
/// pretty-serialize the bytes arrays as base64-encoded strings (see `serialize.rs`).
#[serde_as]
#[derive(
    serde::Serialize,
    serde::Deserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    derive_more::Deref,
    derive_more::From,
    derive_more::Into,
    BorshSerialize,
    BorshDeserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct StoreValue(
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(schema_with = "crate::serialize::base64_schema"))]
    Vec<u8>,
);

/// This type is used to mark function arguments.
///
/// NOTE: The main reason for this to exist (except the type-safety) is that the value is
/// transparently serialized and deserialized as a base64-encoded string when serde is used
/// (serde_json).
#[serde_as]
#[derive(
    serde::Serialize,
    serde::Deserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    derive_more::Deref,
    derive_more::From,
    derive_more::Into,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct FunctionArgs(
    #[serde_as(as = "Base64")]
    #[cfg_attr(feature = "schemars", schemars(schema_with = "crate::serialize::base64_schema"))]
    Vec<u8>,
);

/// A structure used to indicate the kind of state changes due to transaction/receipt processing, etc.
#[derive(Debug, Clone)]
pub enum StateChangeKind {
    AccountTouched { account_id: AccountId },
    AccessKeyTouched { account_id: AccountId },
    DataTouched { account_id: AccountId },
    ContractCodeTouched { account_id: AccountId },
}

pub type StateChangesKinds = Vec<StateChangeKind>;

#[easy_ext::ext(StateChangesKindsExt)]
impl StateChangesKinds {
    pub fn from_changes(
        raw_changes: &mut dyn Iterator<Item = RawStateChangesWithTrieKey>,
    ) -> StateChangesKinds {
        raw_changes
            .filter_map(|raw_change| {
                let RawStateChangesWithTrieKey { trie_key, .. } = raw_change;
                match trie_key {
                    TrieKey::Account { account_id } => {
                        Some(StateChangeKind::AccountTouched { account_id })
                    }
                    TrieKey::ContractCode { account_id } => {
                        Some(StateChangeKind::ContractCodeTouched { account_id })
                    }
                    TrieKey::AccessKey { account_id, .. } => {
                        Some(StateChangeKind::AccessKeyTouched { account_id })
                    }
                    TrieKey::ContractData { account_id, .. } => {
                        Some(StateChangeKind::DataTouched { account_id })
                    }
                    _ => None,
                }
            })
            .collect()
    }
}

/// A structure used to index state changes due to transaction/receipt processing and other things.
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize, PartialEq, ProtocolSchema)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum StateChangeCause {
    /// A type of update that does not get finalized. Used for verification and execution of
    /// immutable smart contract methods. Attempt fo finalize a `TrieUpdate` containing such
    /// change will lead to panic.
    NotWritableToDisk = 0,
    /// A type of update that is used to mark the initial storage update, e.g. during genesis
    /// or in tests setup.
    InitialState = 1,
    /// Processing of a transaction.
    TransactionProcessing { tx_hash: CryptoHash } = 2,
    /// Before the receipt is going to be processed, inputs get drained from the state, which
    /// causes state modification.
    ActionReceiptProcessingStarted { receipt_hash: CryptoHash } = 3,
    /// Computation of gas reward.
    ActionReceiptGasReward { receipt_hash: CryptoHash } = 4,
    /// Processing of a receipt.
    ReceiptProcessing { receipt_hash: CryptoHash } = 5,
    /// The given receipt was postponed. This is either a data receipt or an action receipt.
    /// A `DataReceipt` can be postponed if the corresponding `ActionReceipt` is not received yet,
    /// or other data dependencies are not satisfied.
    /// An `ActionReceipt` can be postponed if not all data dependencies are received.
    PostponedReceipt { receipt_hash: CryptoHash } = 6,
    /// Updated delayed receipts queue in the state.
    /// We either processed previously delayed receipts or added more receipts to the delayed queue.
    UpdatedDelayedReceipts = 7,
    /// State change that happens when we update validator accounts. Not associated with any
    /// specific transaction or receipt.
    ValidatorAccountsUpdate = 8,
    /// State change that is happens due to migration that happens in first block of an epoch
    /// after protocol upgrade
    Migration = 9,
    /// Deprecated in #13155, we need to keep it to preserve enum variant tags for borsh serialization.
    _UnusedReshardingV2 = 10,
    /// Update persistent state kept by Bandwidth Scheduler after running the scheduling algorithm.
    BandwidthSchedulerStateUpdate = 11,
    /// Persist compilation attempts independently of receipt success or cache eviction.
    ContractCompilationStatusUpdate = 12,
    /// Processing of an external contract call, by the unique id of its copy.
    ExternalCallProcessing { transaction_id: CryptoHash } = 13,
}

/// This represents the committed changes in the Trie with a change cause.
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize, ProtocolSchema)]
pub struct RawStateChange {
    pub cause: StateChangeCause,
    pub data: Option<Vec<u8>>,
}

/// List of committed changes with a cause for a given TrieKey
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize, ProtocolSchema)]
pub struct RawStateChangesWithTrieKey {
    pub trie_key: TrieKey,
    pub changes: Vec<RawStateChange>,
}

/// key that was updated -> list of updates with the corresponding indexing event.
pub type RawStateChanges = std::collections::BTreeMap<Vec<u8>, RawStateChangesWithTrieKey>;

#[derive(Debug)]
pub enum StateChangesRequest {
    AccountChanges { account_ids: Vec<AccountId> },
    SingleAccessKeyChanges { keys: Vec<AccountWithPublicKey> },
    AllAccessKeyChanges { account_ids: Vec<AccountId> },
    ContractCodeChanges { account_ids: Vec<AccountId> },
    DataChanges { account_ids: Vec<AccountId>, key_prefix: StoreKey },
}

#[derive(Debug)]
pub enum StateChangeValue {
    AccountUpdate {
        account_id: AccountId,
        account: Account,
    },
    AccountDeletion {
        account_id: AccountId,
    },
    AccessKeyUpdate {
        account_id: AccountId,
        public_key: PublicKeyHandle,
        access_key: AccessKey,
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
        key: StoreKey,
        value: StoreValue,
    },
    DataDeletion {
        account_id: AccountId,
        key: StoreKey,
    },
    ContractCodeUpdate {
        account_id: AccountId,
        code: Vec<u8>,
    },
    ContractCodeDeletion {
        account_id: AccountId,
    },
}

impl StateChangeValue {
    pub fn affected_account_id(&self) -> &AccountId {
        match &self {
            StateChangeValue::AccountUpdate { account_id, .. }
            | StateChangeValue::AccountDeletion { account_id }
            | StateChangeValue::AccessKeyUpdate { account_id, .. }
            | StateChangeValue::AccessKeyDeletion { account_id, .. }
            | StateChangeValue::GasKeyNonceUpdate { account_id, .. }
            | StateChangeValue::DataUpdate { account_id, .. }
            | StateChangeValue::DataDeletion { account_id, .. }
            | StateChangeValue::ContractCodeUpdate { account_id, .. }
            | StateChangeValue::ContractCodeDeletion { account_id } => account_id,
        }
    }
}

#[derive(Debug)]
pub struct StateChangeWithCause {
    pub cause: StateChangeCause,
    pub value: StateChangeValue,
}

pub type StateChanges = Vec<StateChangeWithCause>;

#[easy_ext::ext(StateChangesExt)]
impl StateChanges {
    pub fn from_changes(
        raw_changes: impl Iterator<Item = RawStateChangesWithTrieKey>,
    ) -> StateChanges {
        let mut state_changes = Self::new();

        for raw_change in raw_changes {
            let RawStateChangesWithTrieKey { trie_key, changes } = raw_change;

            match trie_key {
                TrieKey::Account { account_id } => state_changes.extend(changes.into_iter().map(
                    |RawStateChange { cause, data }| StateChangeWithCause {
                        cause,
                        value: if let Some(change_data) = data {
                            StateChangeValue::AccountUpdate {
                                account_id: account_id.clone(),
                                account: <_>::try_from_slice(&change_data).expect(
                                    "Failed to parse internally stored account information",
                                ),
                            }
                        } else {
                            StateChangeValue::AccountDeletion { account_id: account_id.clone() }
                        },
                    },
                )),
                TrieKey::AccessKey { account_id, key_handle } => {
                    state_changes.extend(changes.into_iter().map(
                        |RawStateChange { cause, data }| StateChangeWithCause {
                            cause,
                            value: if let Some(change_data) = data {
                                StateChangeValue::AccessKeyUpdate {
                                    account_id: account_id.clone(),
                                    public_key: key_handle.clone(),
                                    access_key: <_>::try_from_slice(&change_data)
                                        .expect("Failed to parse internally stored access key"),
                                }
                            } else {
                                StateChangeValue::AccessKeyDeletion {
                                    account_id: account_id.clone(),
                                    public_key: key_handle.clone(),
                                }
                            },
                        },
                    ))
                }
                TrieKey::GasKeyNonce { account_id, key_handle, index } => state_changes.extend(
                    // Deletion of a nonce can only be done with a corresponding
                    // deletion of the gas key, so we don't need to report these.
                    changes.into_iter().filter_map(|RawStateChange { cause, data }| {
                        data.map(|change_data| StateChangeWithCause {
                            cause,
                            value: StateChangeValue::GasKeyNonceUpdate {
                                account_id: account_id.clone(),
                                public_key: key_handle.clone(),
                                index,
                                nonce: Nonce::try_from_slice(&change_data)
                                    .expect("Failed to parse internally stored gas key nonce"),
                            },
                        })
                    }),
                ),
                TrieKey::ContractCode { account_id } => {
                    state_changes.extend(changes.into_iter().map(
                        |RawStateChange { cause, data }| StateChangeWithCause {
                            cause,
                            value: match data {
                                Some(change_data) => StateChangeValue::ContractCodeUpdate {
                                    account_id: account_id.clone(),
                                    code: change_data,
                                },
                                None => StateChangeValue::ContractCodeDeletion {
                                    account_id: account_id.clone(),
                                },
                            },
                        },
                    ));
                }
                TrieKey::ContractData { account_id, key } => {
                    state_changes.extend(changes.into_iter().map(
                        |RawStateChange { cause, data }| StateChangeWithCause {
                            cause,
                            value: if let Some(change_data) = data {
                                StateChangeValue::DataUpdate {
                                    account_id: account_id.clone(),
                                    key: key.to_vec().into(),
                                    value: change_data.into(),
                                }
                            } else {
                                StateChangeValue::DataDeletion {
                                    account_id: account_id.clone(),
                                    key: key.to_vec().into(),
                                }
                            },
                        },
                    ));
                }
                // The next variants considered as unnecessary as too low level
                TrieKey::ReceivedData { .. } => {}
                TrieKey::PostponedReceiptId { .. } => {}
                TrieKey::PendingDataCount { .. } => {}
                TrieKey::PostponedReceipt { .. } => {}
                TrieKey::DelayedReceiptIndices => {}
                TrieKey::DelayedReceipt { .. } => {}
                TrieKey::PromiseYieldIndices => {}
                TrieKey::PromiseYieldTimeout { .. } => {}
                TrieKey::PromiseYieldReceipt { .. } => {}
                TrieKey::BufferedReceiptIndices => {}
                TrieKey::BufferedReceipt { .. } => {}
                TrieKey::BandwidthSchedulerState => {}
                TrieKey::BufferedReceiptGroupsQueueData { .. } => {}
                TrieKey::BufferedReceiptGroupsQueueItem { .. } => {}
                // Global contract code is not a part of account, so ignoring it as well.
                TrieKey::GlobalContractCode { .. } => {}
                // Global contract nonce is internal distribution state, not account data.
                TrieKey::GlobalContractNonce { .. } => {}
                TrieKey::ContractCompilationStatus { .. } => {}
                TrieKey::PromiseYieldStatus { .. } => {}
                TrieKey::YieldIdToDataId { .. } => {}
                TrieKey::DataIdToYieldId { .. } => {}
            }
        }

        state_changes
    }
    pub fn from_account_changes(
        raw_changes: impl Iterator<Item = RawStateChangesWithTrieKey>,
    ) -> StateChanges {
        let state_changes = Self::from_changes(raw_changes);

        state_changes
            .into_iter()
            .filter(|state_change| {
                matches!(
                    state_change.value,
                    StateChangeValue::AccountUpdate { .. }
                        | StateChangeValue::AccountDeletion { .. }
                )
            })
            .collect()
    }

    pub fn from_access_key_changes(
        raw_changes: impl Iterator<Item = RawStateChangesWithTrieKey>,
    ) -> StateChanges {
        let state_changes = Self::from_changes(raw_changes);

        state_changes
            .into_iter()
            .filter(|state_change| {
                matches!(
                    state_change.value,
                    StateChangeValue::AccessKeyUpdate { .. }
                        | StateChangeValue::AccessKeyDeletion { .. }
                        | StateChangeValue::GasKeyNonceUpdate { .. }
                )
            })
            .collect()
    }

    pub fn from_contract_code_changes(
        raw_changes: impl Iterator<Item = RawStateChangesWithTrieKey>,
    ) -> StateChanges {
        let state_changes = Self::from_changes(raw_changes);

        state_changes
            .into_iter()
            .filter(|state_change| {
                matches!(
                    state_change.value,
                    StateChangeValue::ContractCodeUpdate { .. }
                        | StateChangeValue::ContractCodeDeletion { .. }
                )
            })
            .collect()
    }

    pub fn from_data_changes(
        raw_changes: impl Iterator<Item = RawStateChangesWithTrieKey>,
    ) -> StateChanges {
        let state_changes = Self::from_changes(raw_changes);

        state_changes
            .into_iter()
            .filter(|state_change| {
                matches!(
                    state_change.value,
                    StateChangeValue::DataUpdate { .. } | StateChangeValue::DataDeletion { .. }
                )
            })
            .collect()
    }
}

#[derive(
    PartialEq,
    Eq,
    Clone,
    Debug,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    ProtocolSchema,
)]
pub struct StateRootNode {
    /// In Nightshade, data is the serialized TrieNodeWithSize.
    ///
    /// Beware that hash of an empty state root (i.e. once who’s data is an
    /// empty byte string) **does not** equal hash of an empty byte string.
    /// Instead, an all-zero hash indicates an empty node.
    pub data: Arc<[u8]>,

    /// In Nightshade, memory_usage is a field of TrieNodeWithSize.
    pub memory_usage: u64,
}

impl StateRootNode {
    pub fn empty() -> Self {
        static EMPTY: LazyLock<Arc<[u8]>> = LazyLock::new(|| Arc::new([]));
        StateRootNode { data: EMPTY.clone(), memory_usage: 0 }
    }
}

/// Epoch identifier -- wrapped hash, to make it easier to distinguish.
/// EpochId of epoch T is the hash of last block in T-2
/// EpochId of first two epochs is 0
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    Hash,
    Eq,
    PartialEq,
    PartialOrd,
    Ord,
    derive_more::AsRef,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    arbitrary::Arbitrary,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[as_ref(forward)]
pub struct EpochId(pub CryptoHash);

impl std::str::FromStr for EpochId {
    type Err = Box<dyn std::error::Error + Send + Sync>;

    /// Decodes base58-encoded string into a 32-byte crypto hash.
    fn from_str(epoch_id_str: &str) -> Result<Self, Self::Err> {
        Ok(EpochId(CryptoHash::from_str(epoch_id_str)?))
    }
}

/// Stores validator and its stake for two consecutive epochs.
/// It is necessary because the blocks on the epoch boundary need to contain approvals from both
/// epochs.
#[derive(serde::Serialize, Debug, Clone, PartialEq, Eq)]
pub struct ApprovalStake {
    /// Account that stakes money.
    pub account_id: AccountId,
    /// Public key of the proposed validator.
    pub public_key: PublicKey,
    /// Stake / weight of the validator.
    pub stake_this_epoch: Balance,
    pub stake_next_epoch: Balance,
}

pub mod validator_stake {
    pub use super::{ValidatorStakeV1, ValidatorStakeV2};
    use crate::types::ApprovalStake;
    use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
    use near_crypto::{KeyType, MlDsa65PublicKeyHandle, PublicKey};
    use near_primitives_core::types::{AccountId, Balance};
    use near_schema_checker_lib::ProtocolSchema;
    use serde::Serialize;

    /// Stores validator and its stake.
    #[derive(
        BorshSerialize,
        BorshDeserialize,
        BorshDeserializeBounded,
        Serialize,
        Debug,
        Clone,
        PartialEq,
        Eq,
        ProtocolSchema,
    )]
    #[serde(tag = "validator_stake_struct_version")]
    #[borsh(use_discriminant = true)]
    #[repr(u8)]
    pub enum ValidatorStake {
        V1(ValidatorStakeV1) = 0,
        /// A validator that also has a post-quantum key.
        V2(ValidatorStakeV2) = 1,
        // Warning: if you're adding a new version, make sure that the borsh encoding of
        // any `ValidatorStake` cannot be equal to the borsh encoding of any `ValidatorStakeV1`.
        // See `EpochSyncProofEpochData::use_versioned_bp_hash_format` for an explanation.
        // The simplest way to ensure that is to make sure that any new `ValidatorStakeVx`
        // begins with a field of type `AccountId`.
    }

    pub struct ValidatorStakeIter<'a> {
        collection: ValidatorStakeIterSource<'a>,
        curr_index: usize,
        len: usize,
    }

    impl<'a> ValidatorStakeIter<'a> {
        pub fn empty() -> Self {
            Self { collection: ValidatorStakeIterSource::V2(&[]), curr_index: 0, len: 0 }
        }

        pub fn v1(collection: &'a [ValidatorStakeV1]) -> Self {
            Self {
                collection: ValidatorStakeIterSource::V1(collection),
                curr_index: 0,
                len: collection.len(),
            }
        }

        pub fn new(collection: &'a [ValidatorStake]) -> Self {
            Self {
                collection: ValidatorStakeIterSource::V2(collection),
                curr_index: 0,
                len: collection.len(),
            }
        }

        pub fn len(&self) -> usize {
            self.len
        }
    }

    impl<'a> Iterator for ValidatorStakeIter<'a> {
        type Item = ValidatorStake;

        fn next(&mut self) -> Option<Self::Item> {
            if self.curr_index < self.len {
                let item = match self.collection {
                    ValidatorStakeIterSource::V1(collection) => {
                        ValidatorStake::V1(collection[self.curr_index].clone())
                    }
                    ValidatorStakeIterSource::V2(collection) => collection[self.curr_index].clone(),
                };
                self.curr_index += 1;
                Some(item)
            } else {
                None
            }
        }
    }

    enum ValidatorStakeIterSource<'a> {
        V1(&'a [ValidatorStakeV1]),
        V2(&'a [ValidatorStake]),
    }

    impl ValidatorStake {
        pub fn new_v1(account_id: AccountId, public_key: PublicKey, stake: Balance) -> Self {
            Self::V1(ValidatorStakeV1 { account_id, public_key, stake })
        }

        /// Creates a validator that also has a post-quantum key.
        pub fn new_v2(
            account_id: AccountId,
            public_key: PublicKey,
            pq_key_hash: MlDsa65PublicKeyHandle,
            stake: Balance,
        ) -> Self {
            Self::V2(ValidatorStakeV2 { account_id, public_key, stake, pq_key_hash })
        }

        /// Creates a validator with an Ed25519 key only.
        pub fn new(account_id: AccountId, public_key: PublicKey, stake: Balance) -> Self {
            Self::new_v1(account_id, public_key, stake)
        }

        pub fn test(account_id: AccountId) -> Self {
            Self::new_v1(account_id, PublicKey::empty(KeyType::ED25519), Balance::ZERO)
        }

        /// Drops the post-quantum key hash, if any.
        ///
        /// Only for the legacy formats, which predate it.
        pub fn into_v1(self) -> ValidatorStakeV1 {
            match self {
                Self::V1(v1) => v1,
                Self::V2(v2) => ValidatorStakeV1 {
                    account_id: v2.account_id,
                    public_key: v2.public_key,
                    stake: v2.stake,
                },
            }
        }

        #[inline]
        pub fn account_and_stake(self) -> (AccountId, Balance) {
            match self {
                Self::V1(v1) => (v1.account_id, v1.stake),
                Self::V2(v2) => (v2.account_id, v2.stake),
            }
        }

        #[inline]
        pub fn destructure(self) -> (AccountId, PublicKey, Balance) {
            match self {
                Self::V1(v1) => (v1.account_id, v1.public_key, v1.stake),
                Self::V2(v2) => (v2.account_id, v2.public_key, v2.stake),
            }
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

        #[inline]
        pub fn take_public_key(self) -> PublicKey {
            match self {
                Self::V1(v1) => v1.public_key,
                Self::V2(v2) => v2.public_key,
            }
        }

        #[inline]
        pub fn public_key(&self) -> &PublicKey {
            match self {
                Self::V1(v1) => &v1.public_key,
                Self::V2(v2) => &v2.public_key,
            }
        }

        /// Hash of the validator's post-quantum key, if it has one.
        #[inline]
        pub fn pq_key_hash(&self) -> Option<&MlDsa65PublicKeyHandle> {
            match self {
                Self::V1(_) => None,
                Self::V2(v2) => Some(&v2.pq_key_hash),
            }
        }

        #[inline]
        pub fn stake(&self) -> Balance {
            match self {
                Self::V1(v1) => v1.stake,
                Self::V2(v2) => v2.stake,
            }
        }

        #[inline]
        pub fn stake_mut(&mut self) -> &mut Balance {
            match self {
                Self::V1(v1) => &mut v1.stake,
                Self::V2(v2) => &mut v2.stake,
            }
        }

        pub fn get_approval_stake(&self, is_next_epoch: bool) -> ApprovalStake {
            ApprovalStake {
                account_id: self.account_id().clone(),
                public_key: self.public_key().clone(),
                stake_this_epoch: if is_next_epoch { Balance::ZERO } else { self.stake() },
                stake_next_epoch: if is_next_epoch { self.stake() } else { Balance::ZERO },
            }
        }

        /// Returns the validator's number of mandates (rounded down) at `stake_per_mandate`.
        ///
        /// It returns `u16` since it allows infallible conversion to `usize` and with [`u16::MAX`]
        /// equalling 65_535 it should be sufficient to hold the number of mandates per validator.
        ///
        /// # Why `u16` should be sufficient
        ///
        /// As of October 2023, a [recommended lower bound] for the stake required per mandate is
        /// 25k $NEAR. At this price, the validator with highest stake would have 1_888 mandates,
        /// which is well below `u16::MAX`.
        ///
        /// From another point of view, with more than `u16::MAX` mandates for validators, sampling
        /// mandates might become computationally too expensive. This might trigger an increase in
        /// the required stake per mandate, bringing down the number of mandates per validator.
        ///
        /// [recommended lower bound]: https://near.zulipchat.com/#narrow/stream/407237-pagoda.2Fcore.2Fstateless-validation/topic/validator.20seat.20assignment/near/393792901
        ///
        /// # Panics
        ///
        /// Panics if the number of mandates overflows `u16`.
        pub fn num_mandates(&self, stake_per_mandate: Balance) -> u16 {
            u16::try_from(self.stake().as_yoctonear() / stake_per_mandate.as_yoctonear())
                .expect("number of mandates should fit u16")
        }

        /// Returns the weight attributed to the validator's partial mandate.
        ///
        /// A validator has a partial mandate if its stake cannot be divided evenly by
        /// `stake_per_mandate`. The remainder of that division is the weight of the partial
        /// mandate.
        ///
        /// Due to this definition a validator has exactly one partial mandate with `0 <= weight <
        /// stake_per_mandate`.
        ///
        /// # Example
        ///
        /// Let `V` be a validator with stake of 12. If `stake_per_mandate` equals 5 then the weight
        /// of `V`'s partial mandate is `12 % 5 = 2`.
        pub fn partial_mandate_weight(&self, stake_per_mandate: Balance) -> Balance {
            Balance::from_yoctonear(self.stake().as_yoctonear() % stake_per_mandate.as_yoctonear())
        }
    }
}

/// Stores validator and its stake.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
pub struct ValidatorStakeV1 {
    /// Account that stakes money.
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub account_id: AccountId,
    /// Public key of the proposed validator.
    pub public_key: PublicKey,
    /// Stake / weight of the validator.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub stake: Balance,
}

/// Stores validator, its stake and the hash of its post-quantum key.
///
/// Must begin with an `AccountId`, see the warning in [`validator_stake::ValidatorStake`].
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
pub struct ValidatorStakeV2 {
    /// Account that stakes money.
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub account_id: AccountId,
    /// Ed25519 public key of the proposed validator.
    pub public_key: PublicKey,
    /// Stake / weight of the validator.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub stake: Balance,
    /// Hash of the validator's ML-DSA-65 public key.
    pub pq_key_hash: MlDsa65PublicKeyHandle,
}

pub mod chunk_extra {
    pub use super::ChunkExtraV1;
    use crate::bandwidth_scheduler::BandwidthRequests;
    use crate::borsh_bounded;
    use crate::congestion_info::CongestionInfo;
    use crate::trie_split::TrieSplit;
    use crate::types::StateRoot;
    use crate::types::validator_stake::{ValidatorStake, ValidatorStakeIter};
    use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
    use near_primitives_core::hash::CryptoHash;
    use near_primitives_core::types::{AccountId, Balance, Gas};

    /// Information after chunk was processed, used to produce or check next chunk.
    #[derive(
        Debug,
        PartialEq,
        BorshSerialize,
        BorshDeserialize,
        BorshDeserializeBounded,
        Clone,
        Eq,
        serde::Serialize,
    )]
    #[borsh(use_discriminant = true)]
    #[repr(u8)]
    pub enum ChunkExtra {
        V1(ChunkExtraV1) = 0,
        V2(ChunkExtraV2) = 1,
        V3(ChunkExtraV3) = 2,
        V4(ChunkExtraV4) = 3,
        V5(ChunkExtraV5) = 4,
    }

    #[derive(
        Debug,
        PartialEq,
        BorshSerialize,
        BorshDeserialize,
        BorshDeserializeBounded,
        Clone,
        Eq,
        serde::Serialize,
    )]
    pub struct ChunkExtraV2 {
        /// Post state root after applying give chunk.
        pub state_root: StateRoot,
        /// Root of merklizing results of receipts (transactions) execution.
        pub outcome_root: CryptoHash,
        /// Validator proposals produced by given chunk.
        pub validator_proposals: Vec<ValidatorStake>,
        /// Actually how much gas were used.
        pub gas_used: Gas,
        /// Gas limit, allows to increase or decrease limit based on expected time vs real time for computing the chunk.
        pub gas_limit: Gas,
        /// Total balance burnt after processing the current chunk.
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        pub balance_burnt: Balance,
    }

    /// V2 -> V3: add congestion info fields.
    #[derive(
        Debug,
        PartialEq,
        BorshSerialize,
        BorshDeserialize,
        BorshDeserializeBounded,
        Clone,
        Eq,
        serde::Serialize,
    )]
    pub struct ChunkExtraV3 {
        /// Post state root after applying give chunk.
        pub state_root: StateRoot,
        /// Root of merklizing results of receipts (transactions) execution.
        pub outcome_root: CryptoHash,
        /// Validator proposals produced by given chunk.
        pub validator_proposals: Vec<ValidatorStake>,
        /// Actually how much gas were used.
        pub gas_used: Gas,
        /// Gas limit, allows to increase or decrease limit based on expected time vs real time for computing the chunk.
        pub gas_limit: Gas,
        /// Total balance burnt after processing the current chunk.
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        pub balance_burnt: Balance,
        /// Congestion info about this shard after the chunk was applied.
        congestion_info: CongestionInfo,
    }

    /// V3 -> V4: add bandwidth requests field.
    #[derive(
        Debug,
        PartialEq,
        BorshSerialize,
        BorshDeserialize,
        BorshDeserializeBounded,
        Clone,
        Eq,
        serde::Serialize,
    )]
    pub struct ChunkExtraV4 {
        /// Post state root after applying give chunk.
        pub state_root: StateRoot,
        /// Root of merklizing results of receipts (transactions) execution.
        pub outcome_root: CryptoHash,
        /// Validator proposals produced by given chunk.
        pub validator_proposals: Vec<ValidatorStake>,
        /// Actually how much gas were used.
        pub gas_used: Gas,
        /// Gas limit, allows to increase or decrease limit based on expected time vs real time for computing the chunk.
        pub gas_limit: Gas,
        /// Total balance burnt after processing the current chunk.
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        pub balance_burnt: Balance,
        /// Congestion info about this shard after the chunk was applied.
        congestion_info: CongestionInfo,
        /// Requests for bandwidth to send receipts to other shards.
        pub bandwidth_requests: BandwidthRequests,
    }

    /// V4 -> V5: add proposed_split (dynamic resharding)
    #[derive(
        Debug,
        PartialEq,
        BorshSerialize,
        BorshDeserialize,
        BorshDeserializeBounded,
        Clone,
        Eq,
        serde::Serialize,
    )]
    pub struct ChunkExtraV5 {
        /// Post state root after applying give chunk.
        pub state_root: StateRoot,
        /// Root of merklizing results of receipts (transactions) execution.
        pub outcome_root: CryptoHash,
        /// Validator proposals produced by given chunk.
        pub validator_proposals: Vec<ValidatorStake>,
        /// Actually how much gas were used.
        pub gas_used: Gas,
        /// Gas limit, allows to increase or decrease limit based on expected time vs real time for computing the chunk.
        pub gas_limit: Gas,
        /// Total balance burnt after processing the current chunk.
        #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
        pub balance_burnt: Balance,
        /// Congestion info about this shard after the chunk was applied.
        congestion_info: CongestionInfo,
        /// Requests for bandwidth to send receipts to other shards.
        pub bandwidth_requests: BandwidthRequests,
        /// Proposed split of this shard (dynamic resharding).
        pub proposed_split: Option<TrieSplit>,
    }

    impl ChunkExtra {
        /// This method creates a slimmed down and invalid ChunkExtra. It's used
        /// for resharding where we only need the state root. This should not be
        /// used as part of regular processing.
        pub fn new_with_only_state_root(state_root: &StateRoot) -> Self {
            // TODO(congestion_control) - integration with resharding
            let congestion_control = Some(CongestionInfo::default());
            Self::new(
                state_root,
                CryptoHash::default(),
                vec![],
                Gas::ZERO,
                Gas::ZERO,
                Balance::ZERO,
                congestion_control,
                BandwidthRequests::empty(),
                None,
            )
        }

        pub fn new(
            state_root: &StateRoot,
            outcome_root: CryptoHash,
            validator_proposals: Vec<ValidatorStake>,
            gas_used: Gas,
            gas_limit: Gas,
            balance_burnt: Balance,
            congestion_info: Option<CongestionInfo>,
            bandwidth_requests: BandwidthRequests,
            proposed_split: Option<TrieSplit>,
        ) -> Self {
            Self::V5(ChunkExtraV5 {
                state_root: *state_root,
                outcome_root,
                validator_proposals,
                gas_used,
                gas_limit,
                balance_burnt,
                congestion_info: congestion_info.unwrap(),
                bandwidth_requests,
                proposed_split,
            })
        }

        #[inline]
        pub fn outcome_root(&self) -> &StateRoot {
            match self {
                Self::V1(v1) => &v1.outcome_root,
                Self::V2(v2) => &v2.outcome_root,
                Self::V3(v3) => &v3.outcome_root,
                Self::V4(v4) => &v4.outcome_root,
                Self::V5(v5) => &v5.outcome_root,
            }
        }

        #[inline]
        pub fn state_root(&self) -> &StateRoot {
            match self {
                Self::V1(v1) => &v1.state_root,
                Self::V2(v2) => &v2.state_root,
                Self::V3(v3) => &v3.state_root,
                Self::V4(v4) => &v4.state_root,
                Self::V5(v5) => &v5.state_root,
            }
        }

        #[inline]
        pub fn state_root_mut(&mut self) -> &mut StateRoot {
            match self {
                Self::V1(v1) => &mut v1.state_root,
                Self::V2(v2) => &mut v2.state_root,
                Self::V3(v3) => &mut v3.state_root,
                Self::V4(v4) => &mut v4.state_root,
                Self::V5(v5) => &mut v5.state_root,
            }
        }

        /// Builds the chunk extra for an old (missing) chunk from the
        /// previous chunk extra. All fields are carried over except the
        /// state root, which is replaced with the one produced by applying
        /// the old chunk.
        pub fn next_for_old_chunk(&self, state_root: StateRoot) -> Self {
            let mut new_extra = self.clone();
            *new_extra.state_root_mut() = state_root;
            new_extra
        }

        /// Keeps the validator proposals whose account satisfies `keep`.
        pub fn retain_validator_proposals(&mut self, mut keep: impl FnMut(&AccountId) -> bool) {
            match self {
                Self::V1(v1) => v1.validator_proposals.retain(|p| keep(&p.account_id)),
                Self::V2(v2) => v2.validator_proposals.retain(|p| keep(p.account_id())),
                Self::V3(v3) => v3.validator_proposals.retain(|p| keep(p.account_id())),
                Self::V4(v4) => v4.validator_proposals.retain(|p| keep(p.account_id())),
                Self::V5(v5) => v5.validator_proposals.retain(|p| keep(p.account_id())),
            }
        }

        #[inline]
        pub fn validator_proposals(&self) -> ValidatorStakeIter<'_> {
            match self {
                Self::V1(v1) => ValidatorStakeIter::v1(&v1.validator_proposals),
                Self::V2(v2) => ValidatorStakeIter::new(&v2.validator_proposals),
                Self::V3(v3) => ValidatorStakeIter::new(&v3.validator_proposals),
                Self::V4(v4) => ValidatorStakeIter::new(&v4.validator_proposals),
                Self::V5(v5) => ValidatorStakeIter::new(&v5.validator_proposals),
            }
        }

        #[inline]
        pub fn gas_limit(&self) -> Gas {
            match self {
                Self::V1(v1) => v1.gas_limit,
                Self::V2(v2) => v2.gas_limit,
                Self::V3(v3) => v3.gas_limit,
                Self::V4(v4) => v4.gas_limit,
                Self::V5(v5) => v5.gas_limit,
            }
        }

        #[inline]
        pub fn gas_used(&self) -> Gas {
            match self {
                Self::V1(v1) => v1.gas_used,
                Self::V2(v2) => v2.gas_used,
                Self::V3(v3) => v3.gas_used,
                Self::V4(v4) => v4.gas_used,
                Self::V5(v5) => v5.gas_used,
            }
        }

        #[inline]
        pub fn balance_burnt(&self) -> Balance {
            match self {
                Self::V1(v1) => v1.balance_burnt,
                Self::V2(v2) => v2.balance_burnt,
                Self::V3(v3) => v3.balance_burnt,
                Self::V4(v4) => v4.balance_burnt,
                Self::V5(v5) => v5.balance_burnt,
            }
        }

        #[inline]
        pub fn congestion_info(&self) -> CongestionInfo {
            match self {
                Self::V1(_) | Self::V2(_) => {
                    debug_assert!(false, "Calling congestion_info on V1 or V2 header version");
                    Default::default()
                }
                Self::V3(v3) => v3.congestion_info,
                Self::V4(v4) => v4.congestion_info,
                Self::V5(v5) => v5.congestion_info,
            }
        }

        #[inline]
        pub fn congestion_info_mut(&mut self) -> &mut CongestionInfo {
            match self {
                Self::V1(_) | Self::V2(_) => panic!("Calling congestion_info_mut on V1 or V2"),
                Self::V3(v3) => &mut v3.congestion_info,
                Self::V4(v4) => &mut v4.congestion_info,
                Self::V5(v5) => &mut v5.congestion_info,
            }
        }

        #[inline]
        pub fn bandwidth_requests(&self) -> Option<&BandwidthRequests> {
            match self {
                Self::V1(_) | Self::V2(_) | Self::V3(_) => None,
                Self::V4(v4) => Some(&v4.bandwidth_requests),
                Self::V5(v5) => Some(&v5.bandwidth_requests),
            }
        }

        #[inline]
        pub fn proposed_split(&self) -> Option<&TrieSplit> {
            match self {
                Self::V1(_) | Self::V2(_) | Self::V3(_) | Self::V4(_) => None,
                ChunkExtra::V5(v5) => v5.proposed_split.as_ref(),
            }
        }
    }
}

/// Information after chunk was processed, used to produce or check next chunk.
#[derive(
    Debug,
    PartialEq,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Eq,
    ProtocolSchema,
    serde::Serialize,
)]
pub struct ChunkExtraV1 {
    /// Post state root after applying give chunk.
    pub state_root: StateRoot,
    /// Root of merklizing results of receipts (transactions) execution.
    pub outcome_root: CryptoHash,
    /// Validator proposals produced by given chunk.
    pub validator_proposals: Vec<ValidatorStakeV1>,
    /// Actually how much gas were used.
    pub gas_used: Gas,
    /// Gas limit, allows to increase or decrease limit based on expected time vs real time for computing the chunk.
    pub gas_limit: Gas,
    /// Total balance burnt after processing the current chunk.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub balance_burnt: Balance,
}

#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, arbitrary::Arbitrary,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum BlockId {
    #[cfg_attr(feature = "schemars", schemars(title = "block_height"))]
    Height(BlockHeight),
    Hash(CryptoHash),
}

pub type MaybeBlockId = Option<BlockId>;

#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, arbitrary::Arbitrary,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SyncCheckpoint {
    Genesis,
    EarliestAvailable,
}

#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, arbitrary::Arbitrary,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum BlockReference {
    BlockId(BlockId),
    Finality(Finality),
    SyncCheckpoint(SyncCheckpoint),
}

impl BlockReference {
    pub fn latest() -> Self {
        Self::Finality(Finality::None)
    }
}

impl From<BlockId> for BlockReference {
    fn from(block_id: BlockId) -> Self {
        Self::BlockId(block_id)
    }
}

impl From<Finality> for BlockReference {
    fn from(finality: Finality) -> Self {
        Self::Finality(finality)
    }
}

#[derive(
    Default,
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    ProtocolSchema,
    serde::Serialize,
)]
pub struct ValidatorStats {
    pub produced: NumBlocks,
    pub expected: NumBlocks,
}

impl ValidatorStats {
    /// Compare stats with threshold which is an expected percentage from 0 to
    /// 100.
    pub fn less_than(&self, threshold: u8) -> bool {
        self.produced * 100 < u64::from(threshold) * self.expected
    }
}

/// Per-validator chunk endorsement stats accumulated over a spice epoch,
/// indexed by the current epoch's validator id. Carried on the last block of
/// the epoch (see `BlockHeaderInnerRestV8`) and consumed by reward and kickout.
#[derive(
    Default,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    ProtocolSchema,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SpiceChunkEndorsementStats {
    pub produced: u32,
    pub expected: u32,
}

#[derive(Clone, Debug, BorshSerialize, BorshDeserialize, PartialEq, Eq, ProtocolSchema)]
pub struct BlockChunkValidatorStats {
    pub block_stats: ValidatorStats,
    pub chunk_stats: ChunkStats,
}

#[derive(serde::Deserialize, Debug, arbitrary::Arbitrary, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum EpochReference {
    EpochId(EpochId),
    BlockId(BlockId),
    Latest,
}

impl serde::Serialize for EpochReference {
    fn serialize<S>(&self, s: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        // cspell:words newtype
        match self {
            EpochReference::EpochId(epoch_id) => {
                s.serialize_newtype_variant("EpochReference", 0, "epoch_id", epoch_id)
            }
            EpochReference::BlockId(block_id) => {
                s.serialize_newtype_variant("EpochReference", 1, "block_id", block_id)
            }
            EpochReference::Latest => {
                s.serialize_newtype_variant("EpochReference", 2, "latest", &())
            }
        }
    }
}

/// Either an epoch id or latest block hash.  When `EpochId` variant is used it
/// must be an identifier of a past epoch.  When `BlockHeight` is used it must
/// be hash of the latest block in the current epoch.  Using current epoch id
/// with `EpochId` or arbitrary block hash in past or present epochs will result
/// in errors.
#[derive(Clone, Debug)]
pub enum ValidatorInfoIdentifier {
    EpochId(EpochId),
    BlockHash(CryptoHash),
}

/// Reasons for removing a validator from the validator set.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    serde::Serialize,
    serde::Deserialize,
    Clone,
    Debug,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum ValidatorKickoutReason {
    /// Deprecated
    _UnusedSlashed = 0,
    /// Validator didn't produce enough blocks.
    NotEnoughBlocks { produced: NumBlocks, expected: NumBlocks } = 1,
    /// Validator didn't produce enough chunks.
    NotEnoughChunks { produced: NumBlocks, expected: NumBlocks } = 2,
    /// Validator unstaked themselves.
    Unstaked = 3,
    /// Validator stake is now below threshold
    NotEnoughStake {
        #[serde(rename = "stake_u128")]
        stake: Balance,
        #[serde(rename = "threshold_u128")]
        threshold: Balance,
    } = 4,
    /// Enough stake but is not chosen because of seat limits.
    DidNotGetASeat = 5,
    /// Validator didn't produce enough chunk endorsements.
    NotEnoughChunkEndorsements { produced: NumBlocks, expected: NumBlocks } = 6,
    /// Validator's last block proposal was for a protocol version older than
    /// the network's voted protocol version.
    ProtocolVersionTooOld { version: ProtocolVersion, network_version: ProtocolVersion } = 7,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TransactionOrReceiptId {
    Transaction { transaction_hash: CryptoHash, sender_id: AccountId },
    Receipt { receipt_id: CryptoHash, receiver_id: AccountId },
}

/// Provides information about current epoch validators.
/// Used to break dependency between epoch manager and runtime.
pub trait EpochInfoProvider: Send + Sync {
    /// Get current stake of a validator in the given epoch.
    /// If the account is not a validator, returns `None`.
    fn validator_stake(
        &self,
        epoch_id: &EpochId,
        account_id: &AccountId,
    ) -> Result<Option<Balance>, EpochError>;

    /// Get the total stake of the given epoch.
    fn validator_total_stake(&self, epoch_id: &EpochId) -> Result<Balance, EpochError>;

    fn minimum_stake(&self, prev_block_hash: &CryptoHash) -> Result<Balance, EpochError>;

    /// Whether the account stakes with a hybrid key, as seen by a chunk applied in a block whose
    /// parent is `prev_block_hash`. The latest proposal of the account in the current epoch
    /// decides. Without one, the account's entry in the next epoch's validators does, and a chunk
    /// that starts an epoch looks only at those validators. Proposals that are not recorded in a
    /// block up to `prev_block_hash` yet are not seen. The runtime adds the ones of the previous
    /// chunk, see the implementation for what stays unseen.
    fn stakes_with_hybrid_key(
        &self,
        prev_block_hash: &CryptoHash,
        account_id: &AccountId,
    ) -> Result<bool, EpochError>;

    /// Get the chain_id of the chain this epoch belongs to
    fn chain_id(&self) -> String;

    fn shard_layout(&self, epoch_id: &EpochId) -> Result<ShardLayout, EpochError>;
}

/// State changes for a range of blocks.
/// Expects that a block is present at most once in the list.
#[derive(borsh::BorshDeserialize, borsh::BorshSerialize)]
pub struct StateChangesForBlockRange {
    pub blocks: Vec<StateChangesForBlock>,
}

/// State changes for a single block.
/// Expects that a shard is present at most once in the list of state changes.
#[derive(borsh::BorshDeserialize, borsh::BorshSerialize)]
pub struct StateChangesForBlock {
    pub block_hash: CryptoHash,
    pub state_changes: Vec<StateChangesForShard>,
}

/// Key and value of a StateChanges column.
#[derive(borsh::BorshDeserialize, borsh::BorshSerialize)]
pub struct StateChangesForShard {
    pub shard_id: ShardId,
    pub state_changes: Vec<RawStateChangesWithTrieKey>,
}

/// In spice missing chunks and equivalent to empty chunks so block hash and shard id always
/// uniquely identifies chunks.
#[derive(
    Debug,
    Clone,
    Hash,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SpiceChunkId {
    pub block_hash: CryptoHash,
    pub shard_id: ShardId,
}

/// Chunk application result.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct ChunkExecutionResult {
    pub chunk_extra: ChunkExtra,
    pub outgoing_receipts_root: CryptoHash,
}

/// Merkle leaf committing to a single chunk's certified execution result: its roots, and the
/// hash of the whole result for the fields the roots do not cover.
/// The `chunk_execution_root` in a spice block header is the merkle root over
/// these leaves, sorted by `chunk_id`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    BorshSerialize,
    BorshDeserialize,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum ChunkExecutionRoots {
    V1(ChunkExecutionRootsV1),
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    BorshSerialize,
    BorshDeserialize,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChunkExecutionRootsV1 {
    pub chunk_id: SpiceChunkId,
    pub state_root: CryptoHash,
    pub outcome_root: CryptoHash,
    pub outgoing_receipts_root: CryptoHash,
    /// `ChunkExecutionResult::compute_hash` of the result the roots above come from, so the
    /// leaf also commits to the rest of it.
    pub execution_result_hash: CryptoHash,
}

impl ChunkExecutionRoots {
    pub fn chunk_id(&self) -> &SpiceChunkId {
        match self {
            ChunkExecutionRoots::V1(roots) => &roots.chunk_id,
        }
    }

    pub fn from_execution_result(
        chunk_id: &SpiceChunkId,
        execution_result: &ChunkExecutionResult,
    ) -> Self {
        ChunkExecutionRoots::V1(ChunkExecutionRootsV1 {
            chunk_id: chunk_id.clone(),
            state_root: *execution_result.chunk_extra.state_root(),
            outcome_root: *execution_result.chunk_extra.outcome_root(),
            outgoing_receipts_root: execution_result.outgoing_receipts_root,
            execution_result_hash: execution_result.compute_hash().0,
        })
    }
}

/// Leaves for the block's certified chunk execution results, sorted by `chunk_id`.
pub fn sorted_chunk_execution_roots<'a>(
    execution_results: impl Iterator<Item = (&'a SpiceChunkId, &'a ChunkExecutionResult)>,
) -> Vec<ChunkExecutionRoots> {
    let mut leaves: Vec<ChunkExecutionRoots> = execution_results
        .map(|(chunk_id, execution_result)| {
            ChunkExecutionRoots::from_execution_result(chunk_id, execution_result)
        })
        .collect();
    leaves.sort_by(|a, b| a.chunk_id().cmp(b.chunk_id()));
    leaves
}

/// Merkle root over the block's certified chunk execution results, sorted by `chunk_id`.
pub fn compute_chunk_execution_root<'a>(
    execution_results: impl Iterator<Item = (&'a SpiceChunkId, &'a ChunkExecutionResult)>,
) -> CryptoHash {
    let leaves = sorted_chunk_execution_roots(execution_results);
    merklize(&leaves).0
}

/// Execution results for all shards in the block.
#[derive(Debug, Clone, PartialEq)]
pub struct BlockExecutionResults(pub HashMap<ShardId, Arc<ChunkExecutionResult>>);

impl BlockExecutionResults {
    pub fn compute_gas_limit_checked(&self) -> Option<Gas> {
        self.0.iter().try_fold(Gas::ZERO, |acc, (_shard_id, execution_result)| {
            acc.checked_add(execution_result.chunk_extra.gas_limit())
        })
    }

    pub fn compute_gas_used_checked(&self) -> Option<Gas> {
        self.0.iter().try_fold(Gas::ZERO, |acc, (_shard_id, execution_result)| {
            acc.checked_add(execution_result.chunk_extra.gas_used())
        })
    }

    pub fn compute_balance_burnt_checked(&self) -> Option<Balance> {
        self.0.iter().try_fold(Balance::ZERO, |acc, (_shard_id, execution_result)| {
            acc.checked_add(execution_result.chunk_extra.balance_burnt())
        })
    }
}

#[derive(
    BorshSerialize, BorshDeserialize, BorshDeserializeBounded, Debug, Clone, PartialEq, Eq, Hash,
)]
pub struct ChunkExecutionResultHash(pub CryptoHash);

impl ChunkExecutionResult {
    pub fn compute_hash(&self) -> ChunkExecutionResultHash {
        let bytes = borsh::to_vec(self).expect("Failed to serialize");
        ChunkExecutionResultHash(hash(&bytes))
    }
}

#[derive(BorshSerialize, BorshDeserialize, Debug, Clone, PartialEq, Eq)]
pub struct SpiceUncertifiedChunkInfo {
    pub chunk_id: SpiceChunkId,
    pub missing_endorsements: Vec<AccountId>,
    pub present_endorsements: Vec<(AccountId, SpiceStoredVerifiedEndorsement)>,
    /// Non-designated endorsements already on chain, accumulated for the all-stake fallback.
    pub present_fallback_endorsements: Vec<(AccountId, SpiceStoredVerifiedEndorsement)>,
    /// Height at which the chunk became certifiable, meaning its parent got certified and the
    /// designated validators could act. Set once, then carried forward. The all-stake fallback
    /// opens `SPICE_FALLBACK_CERTIFICATION_DELAY` blocks later.
    pub certifiable_since_height: Option<BlockHeight>,
}

impl SpiceUncertifiedChunkInfo {
    /// All endorsements already on chain for this chunk: designated (`present_endorsements`) and
    /// non-designated (`present_fallback_endorsements`).
    pub fn all_present_endorsements(
        &self,
    ) -> impl Iterator<Item = &(AccountId, SpiceStoredVerifiedEndorsement)> {
        self.present_endorsements.iter().chain(&self.present_fallback_endorsements)
    }
}

/// Consensus compilation status for a code hash and VM generation, independent of local caches.
#[derive(BorshSerialize, BorshDeserialize, Debug, Clone, Copy, PartialEq, Eq, ProtocolSchema)]
#[repr(u8)]
#[borsh(use_discriminant = true)]
pub enum ContractCompilationStatus {
    /// The contract has reached deterministic compilation for this VM generation.
    Cached { vm_generation: VmGeneration } = 0,
    // TODO(async-compilation): add pending, accepted, and rejected attestation states.
}

/// Keeps the current status of a single yield/resume operation. Before yielding and after executing
/// the resumed receipt there's no status, it is deleted from the state when the yielded receipt is executed.
/// Possible state transitions:
/// 1. Happy path:
/// None --promise_yield_create--> Yielded --promise_yield_resume--> ResumeInitiated --execute--> None
/// 2. Timeout:
/// None --promise_yield_create--> Yielded --trigger timeout--> Yielded --timeout arrives,execute--> None
#[derive(BorshSerialize, BorshDeserialize, Debug, Clone, Copy, PartialEq, Eq, ProtocolSchema)]
#[borsh(use_discriminant = true)]
pub enum PromiseYieldStatus {
    /// The contract performed `yield`. It didn't perform `resume` yet.
    Yielded = 0,
    /// The contract performed `resume` at least once, there are some `PromiseResume` receipts in
    /// flight. The yielded receipt wasn't applied yet, it's still waiting for the first
    /// `PromiseResume` receipt to arrive. Timeouts don't count as `ResumeInitiated`, the resumption
    /// has to be coming from the contract itself.
    ResumeInitiated = 1,
}

#[cfg(test)]
mod tests {
    use super::chunk_extra::ChunkExtra;
    use super::validator_stake::ValidatorStake;
    use super::{
        ChunkExecutionResult, ChunkExecutionRoots, ChunkExecutionRootsV1, SpiceChunkId,
        compute_chunk_execution_root,
    };
    use crate::bandwidth_scheduler::BandwidthRequests;
    use crate::block::compute_bp_hash_from_validator_stakes;
    use crate::congestion_info::CongestionInfo;
    use crate::hash::CryptoHash;
    use crate::merkle::merklize;
    use near_crypto::{KeyType, MlDsa65PublicKeyHandle, PublicKey};
    use near_primitives_core::types::{Balance, Gas, ShardId};

    fn execution_result(
        state_root: CryptoHash,
        outcome_root: CryptoHash,
        outgoing_receipts_root: CryptoHash,
    ) -> ChunkExecutionResult {
        let chunk_extra = ChunkExtra::new(
            &state_root,
            outcome_root,
            vec![],
            Gas::ZERO,
            Gas::ZERO,
            Balance::ZERO,
            Some(CongestionInfo::default()),
            BandwidthRequests::empty(),
            None,
        );
        ChunkExecutionResult { chunk_extra, outgoing_receipts_root }
    }

    #[test]
    fn test_chunk_execution_root_leaf_mapping_and_sorting() {
        let block_hash = CryptoHash::hash_bytes(b"block");
        let chunk_id_0 = SpiceChunkId { block_hash, shard_id: ShardId::new(0) };
        let chunk_id_1 = SpiceChunkId { block_hash, shard_id: ShardId::new(1) };

        let result_0 = execution_result(
            CryptoHash::hash_bytes(b"state-0"),
            CryptoHash::hash_bytes(b"outcome-0"),
            CryptoHash::hash_bytes(b"receipts-0"),
        );
        let result_1 = execution_result(
            CryptoHash::hash_bytes(b"state-1"),
            CryptoHash::hash_bytes(b"outcome-1"),
            CryptoHash::hash_bytes(b"receipts-1"),
        );

        // Feed the statements out of chunk_id order to exercise the sort.
        let statements = [(&chunk_id_1, &result_1), (&chunk_id_0, &result_0)];
        let got = compute_chunk_execution_root(statements.into_iter());

        // Hand-build the leaves sorted by chunk_id with the intended field mapping.
        let expected_leaves = vec![
            ChunkExecutionRoots::V1(ChunkExecutionRootsV1 {
                chunk_id: chunk_id_0.clone(),
                state_root: *result_0.chunk_extra.state_root(),
                outcome_root: *result_0.chunk_extra.outcome_root(),
                outgoing_receipts_root: result_0.outgoing_receipts_root,
                execution_result_hash: result_0.compute_hash().0,
            }),
            ChunkExecutionRoots::V1(ChunkExecutionRootsV1 {
                chunk_id: chunk_id_1.clone(),
                state_root: *result_1.chunk_extra.state_root(),
                outcome_root: *result_1.chunk_extra.outcome_root(),
                outgoing_receipts_root: result_1.outgoing_receipts_root,
                execution_result_hash: result_1.compute_hash().0,
            }),
        ];
        let expected = merklize(&expected_leaves).0;
        assert_eq!(got, expected);
    }

    fn new_validator_stake(stake: Balance) -> ValidatorStake {
        ValidatorStake::new(
            "test_account".parse().unwrap(),
            PublicKey::empty(KeyType::ED25519),
            stake,
        )
    }

    #[test]
    fn test_validator_stake_num_mandates() {
        assert_eq!(new_validator_stake(Balance::ZERO).num_mandates(Balance::from_yoctonear(5)), 0);
        assert_eq!(
            new_validator_stake(Balance::from_yoctonear(10))
                .num_mandates(Balance::from_yoctonear(5)),
            2
        );
        assert_eq!(
            new_validator_stake(Balance::from_yoctonear(12))
                .num_mandates(Balance::from_yoctonear(5)),
            2
        );
    }

    fn hybrid_validator_stake(pq_key_hash: u8) -> ValidatorStake {
        ValidatorStake::new_v2(
            "test_account".parse().unwrap(),
            PublicKey::empty(KeyType::ED25519),
            MlDsa65PublicKeyHandle([pq_key_hash; 32]),
            Balance::from_near(1),
        )
    }

    /// V1 keeps its encoding. V2 has the tag 1 and the hash after the V1 fields.
    #[test]
    fn test_validator_stake_borsh_layout() {
        let v1 = new_validator_stake(Balance::from_near(1));
        let v2 = hybrid_validator_stake(7);
        let v1_bytes = borsh::to_vec(&v1).unwrap();
        let v2_bytes = borsh::to_vec(&v2).unwrap();

        assert_eq!(v1_bytes[0], 0);
        assert_eq!(v2_bytes[0], 1);
        assert_eq!(v2_bytes[1..v1_bytes.len()], v1_bytes[1..]);
        assert_eq!(v2_bytes[v1_bytes.len()..], [7; 32]);
        assert_eq!(borsh::from_slice::<ValidatorStake>(&v1_bytes).unwrap(), v1);
        assert_eq!(borsh::from_slice::<ValidatorStake>(&v2_bytes).unwrap(), v2);
    }

    #[test]
    fn test_validator_stake_pq_key_hash() {
        assert_eq!(new_validator_stake(Balance::from_near(1)).pq_key_hash(), None);

        let mut v2 = hybrid_validator_stake(7);
        assert_eq!(v2.pq_key_hash(), Some(&MlDsa65PublicKeyHandle([7; 32])));
        // The other accessors see through the version.
        assert_eq!(v2.account_id().as_str(), "test_account");
        assert_eq!(v2.public_key(), &PublicKey::empty(KeyType::ED25519));
        *v2.stake_mut() = Balance::from_near(3);
        assert_eq!(v2.stake(), Balance::from_near(3));
        assert_eq!(v2.clone().into_v1().stake, Balance::from_near(3));
    }

    /// The hash of the block producers covers the post-quantum key hashes.
    #[test]
    fn test_bp_hash_commits_to_pq_key_hash() {
        let bp_hash = |stake| compute_bp_hash_from_validator_stakes(&vec![stake], true);
        assert_ne!(bp_hash(hybrid_validator_stake(1)), bp_hash(hybrid_validator_stake(2)));
        assert_ne!(
            bp_hash(hybrid_validator_stake(1)),
            bp_hash(new_validator_stake(Balance::from_near(1)))
        );
    }

    #[test]
    fn test_validator_partial_mandate_weight() {
        assert_eq!(
            new_validator_stake(Balance::ZERO).partial_mandate_weight(Balance::from_yoctonear(5)),
            Balance::ZERO
        );
        assert_eq!(
            new_validator_stake(Balance::from_yoctonear(10))
                .partial_mandate_weight(Balance::from_yoctonear(5)),
            Balance::ZERO
        );
        assert_eq!(
            new_validator_stake(Balance::from_yoctonear(12))
                .partial_mandate_weight(Balance::from_yoctonear(5)),
            Balance::from_yoctonear(2)
        );
    }
}
