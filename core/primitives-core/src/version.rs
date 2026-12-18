use crate::types::ProtocolVersion;

/// New Protocol features should go here. Features are guarded by their corresponding feature flag.
/// For example, if we have `ProtocolFeature::EVM` and a corresponding feature flag `evm`, it will look
/// like
///
/// #[cfg(feature = "protocol_feature_evm")]
/// EVM code
///
#[derive(Hash, PartialEq, Eq, Clone, Copy, Debug)]
#[cfg_attr(test, derive(strum::EnumIter))]
pub enum ProtocolFeature {
    /// Charge for contract loading before it happens.
    FixContractLoadingCost,
    // Shuffle shard assignments for chunk producers at every epoch.
    ShuffleShardAssignments,
    Spice,
    /// Pre-compute and persist chunk producer assignments in `DBCol::ChunkProducers`
    /// during header sync and block processing. Foundation for early chunk producer
    /// kickout without epoch manager recomputation.
    EarlyKickout,
    /// Fix same-chunk calls to a just-distributed global contract by recording the deploy.
    GlobalContractSameChunkCallFix,
    /// Charge the contract-loading fee (and finalize as a gas-bearing abort
    /// rather than a zero-gas nop) when a compiled module fails to load at
    /// `Module::deserialize`.
    FixContractLoadingError,
    /// Bound the combined size of the promise inputs a single receipt consumes.
    ReceiptPromiseInputSizeLimit,
    /// Raise `per_receipt_storage_proof_size_limit` to 4'500'000.
    RaisePerReceiptStorageProofLimit,
    /// Reject `FunctionCall` actions with an empty `method_name` during action validation.
    RejectEmptyMethodName,
    /// Reject `Action::DelegateV2`. This disables meta transactions from gas
    /// keys, because the inner nonce advances a gas key of the delegate sender
    /// and `PendingTransactionQueue` does not see it: the queue reads only the
    /// outer transaction's signer, public key and nonce index, so its nonce and
    /// gas key balance commitments would miss that key. The `DelegateV2`
    /// variant and `VersionedDelegateActionPayload` remain so a later delegate
    /// action version can reuse them.
    RejectDelegateV2,
    /// Reject a `WithdrawFromGasKey` action nested inside a delegate action.
    /// The SPICE pending transaction queue scans only the top level actions of
    /// a transaction for `WithdrawFromGasKey`, so a nested one drains a gas key
    /// that the queue still counts as funded.
    RejectWithdrawFromGasKeyInDelegate,
    EnforcePerReceiptStorageProofLimit,
    /// Extend the per-receipt storage proof limit to every action kind. The
    /// `RecordedStorageCounter` only runs inside the VM, so it bounds
    /// `FunctionCall` actions alone; other actions in the same receipt could
    /// record proof past the limit. Check the receipt's recorded size after
    /// each action and fail the receipt with
    /// `ActionErrorKind::ReceiptStorageProofSizeExceeded` once it goes over.
    EnforceStorageProofLimitForAllActions,
    /// Remove gas rewards: stop paying part of the gas burned by a
    /// `FunctionCall` back to the contract account as a reward. Sets the
    /// `burnt_gas_reward` parameter from 30% (3/10) to 0%.
    RemoveGasRewards,
    /// Fix two related ML-DSA-65 cost-charging issues (both harmless for
    /// classical schemes, where the relevant quantities coincide):
    /// - Gas keys: price the exec (storage) fee on the on-trie identifier length
    ///   (`trie_id_len()`) and the send (transmission) fee on the wire length
    ///   (`len()`), rather than pricing the exec fee on the wire length.
    /// - Meta transactions: meter the inner `DelegateAction` signature
    ///   verification compute on the receiver shard that actually runs the
    ///   verification, instead of on the signer shard, so it counts against the
    ///   right `compute_limit`.
    FixMlDsaCostCharging,
    /// Calls to an account whose global contract was never deployed fail with
    /// `CodeDoesNotExist`. Previously chunk validators rejected such a state
    /// witness as incomplete, which stalled the shard.
    FailCallToMissingGlobalContract,
    /// BLS12-381 host functions with a per-element cost and the yield resume
    /// host functions accept input from a register (`len == u64::MAX`).
    /// Before, they charged gas for `u64::MAX` bytes before they read the
    /// register, and failed with `IntegerOverflow`.
    FixRegisterInputCharging,
    /// A bandwidth request for a destination shard that is listed as its own parent
    /// no longer chains that shard's outgoing buffer onto itself.
    FixSelfMappedShardBandwidthRequest,
    /// Universal accounts: the `0u` account scheme. Enables the `UniversalStateInit`
    /// action, which creates an account whose ID is derived from its canonical state
    /// init (contract code, storage, and access keys).
    UniversalAccounts,
    /// Reject new transfers to `0u` ids until `UniversalAccounts` is enabled, so no receipt
    /// funded without the account creation fee executes once the fee applies.
    RejectUniversalAccountTransfers,
    /// A universal state init on an already initialized account refunds the whole deposit.
    /// Before it, the deposit also tops up storage staking.
    RefundRepeatedUniversalStateInitDeposit,
    /// A `UniversalStateInit` is accepted only in its canonical borsh encoding, so that each
    /// state init has exactly one valid encoding and one account id. Turns on the check behind
    /// the status of the `universal_state_init_to_account_id` host function, and comes with the
    /// fees that price the decode and canonical check.
    CanonicalUniversalStateInit,
    /// Use the new version of the eth-wallet contract.
    /// If an account references the global contract hash of the old eth-wallet
    /// contract then it will automatically resolve to the new version instead.
    UpdatedEthWalletContract,
    /// External contract calls (ECC): unsigned transactions carrying no signer, public key,
    /// nonce or signature. See <https://github.com/near/nearcore/issues/16423>.
    ExternalContractCalls,
    /// Reject `BlockHeaderV7` in epochs before Spice. Without this feature, `validate_header`
    /// accepts it there and the header is handled like `BlockHeaderV6`.
    RejectBlockHeaderV7BeforeSpice,
    /// A new access key, gas key nonce, NEAR implicit account key or universal account bootstrap
    /// nonce starts at `h * 1e6 - 1` instead of `(h - 1) * 1e6`, where `h` is the creation height. A transaction executed at `h` that deletes and re-adds
    /// its own key can then not run again with the same hash. See `initial_nonce_value` in
    /// `near-runtime`.
    RaiseInitialAccessKeyNonce,
    /// Reject blocks whose body carries a non-empty deprecated `challenges` field.
    RejectBlockChallenges,
    /// Track protocol-level contract warmness and cold compilation bytes,
    /// limiting how many cold contract bytes can be compiled per chunk.
    /// (not fully implemented, yet. only stabilize when it is fully implemented,
    /// including payment for new state)
    ContractCompilationStatus,
    /// At a shard split, each child's `ChunkExtra` keeps only the parent's validator proposals
    /// for accounts in that child. Before, both children kept all of the parent's proposals.
    SplitValidatorProposalsByChild,
    /// Charge every trie node and value a contract storage operation visits as
    /// `touching_trie_node`, in one charge. Before, nodes the chunk had already visited were
    /// charged separately as `read_cached_trie_node`. That costs the same, but when a call that
    /// created a promise runs out of gas, the split charge burns less. Once
    /// `MIN_SUPPORTED_PROTOCOL_VERSION` passes this version, the per-chunk trie accounting cache
    /// (`AccountingState` in `near-runtime`) can be deleted.
    ChargeAllTrieNodesAsTouched,
    /// Adds `creation_protocol_version` to action receipts and pins the
    /// execution fees of the receipt to its creation protocol version.
    /// This ensures that the fees prepaid at creation match the fees that are
    /// charged during execution.
    PinReceiptFees,
    /// Read each gas key nonce before `DeleteKey` removes it, so the storage
    /// proof limits count the trie nodes that the removal records.
    ReadGasKeyNoncesBeforeRemoval,
    /// Read each key that links an action receipt to its input data before writing it:
    /// `PostponedReceiptId`, `PendingDataCount` and `PostponedReceipt` when an action
    /// receipt is postponed, `PromiseYieldReceipt` when a yielded receipt is stored, and
    /// `ReceivedData` when data arrives. The storage proof limits then count the trie nodes
    /// that the insert records.
    ReadDataDependencyKeysBeforeWrite,
    /// Apply skips, with no outcome, a chunk's transaction whose routing account (the signer, or
    /// the contract of an ECC) belongs to another shard. Before, it failed with an outcome that
    /// shares its id with the outcome of the same transaction in its own shard.
    SkipForeignShardTransactions,
    /// An action receipt with a single `DeleteAccount` action is instant only when its receiver is
    /// its predecessor. Before, every such receipt was instant, so a delete of another account ran
    /// on the sender's shard instead of being forwarded to the receiver's shard.
    InstantDeleteAccountOnlyForSelf,
    /// Read the key of each push to an outgoing receipt buffer and to the `PromiseYield`
    /// timeout queue before writing it. A push writes a new key without reading it, so its
    /// trie nodes are recorded only when the state update is finalized, after the storage
    /// proof limits are checked. The read records the same nodes now, so the limits count them.
    ReadQueueKeysBeforePush,
    /// Post-quantum checkpoints. So far this covers the staking key: a stake action accepts a
    /// hybrid key, an Ed25519 key together with the hash of an ML-DSA-65 key, carried in the
    /// encoding of a SECP256K1 key (the Ed25519 key, then the hash). Before, only an Ed25519 key
    /// was accepted.
    PostQuantumCheckpoints,
    /// Switch validator-signed messages (chunk endorsements, state-witness parts, contract
    /// distribution messages, spice data requests and endorsements) to the
    /// `SignedMessage<T: DomainSeparatedSignableMessage>` scheme from
    /// `core/primitives/src/signing.rs`. Each migrated message grows a new wire variant whose
    /// inner drops the per-struct `signature_differentiator` field, and the signing hash is
    /// derived from a typed `SigningDomain` constant instead.
    DomainSeparatedMessageSigning,
}

impl ProtocolFeature {
    pub const fn protocol_version(self) -> ProtocolVersion {
        match self {
            // Stable features
            ProtocolFeature::EnforcePerReceiptStorageProofLimit => 86,
            ProtocolFeature::FixContractLoadingError => 87,
            ProtocolFeature::RejectEmptyMethodName => 87,
            ProtocolFeature::RejectDelegateV2 => 87,
            ProtocolFeature::RejectWithdrawFromGasKeyInDelegate => 87,
            ProtocolFeature::RemoveGasRewards => 87,
            ProtocolFeature::EnforceStorageProofLimitForAllActions => 87,
            ProtocolFeature::EarlyKickout => 87,
            ProtocolFeature::GlobalContractSameChunkCallFix => 87,
            ProtocolFeature::RejectBlockHeaderV7BeforeSpice => 87,
            ProtocolFeature::RejectUniversalAccountTransfers => 87,
            ProtocolFeature::UniversalAccounts => 88,
            ProtocolFeature::RefundRepeatedUniversalStateInitDeposit => 88,
            ProtocolFeature::CanonicalUniversalStateInit => 88,
            ProtocolFeature::FailCallToMissingGlobalContract => 89,
            ProtocolFeature::FixSelfMappedShardBandwidthRequest => 89,
            ProtocolFeature::UpdatedEthWalletContract => 89,
            ProtocolFeature::FixContractLoadingCost => 89,
            ProtocolFeature::RaiseInitialAccessKeyNonce => 89,
            ProtocolFeature::RaisePerReceiptStorageProofLimit => 89,
            ProtocolFeature::FixRegisterInputCharging => 89,
            ProtocolFeature::PinReceiptFees => 89,
            ProtocolFeature::ReadGasKeyNoncesBeforeRemoval => 89,
            ProtocolFeature::ReadDataDependencyKeysBeforeWrite => 89,
            ProtocolFeature::ExternalContractCalls => 89,
            ProtocolFeature::SkipForeignShardTransactions => 89,
            ProtocolFeature::RejectBlockChallenges => 89,
            ProtocolFeature::ChargeAllTrieNodesAsTouched => 89,
            ProtocolFeature::InstantDeleteAccountOnlyForSelf => 89,
            ProtocolFeature::ReadQueueKeysBeforePush => 89,
            ProtocolFeature::DomainSeparatedMessageSigning => 89,

            // Nightly features:
            // TODO(#11201): When stabilizing this feature in mainnet, also remove the temporary code
            // that always enables this for mocknet (see config_mocknet function).
            ProtocolFeature::ShuffleShardAssignments => 143,
            ProtocolFeature::FixMlDsaCostCharging => 157,
            ProtocolFeature::ReceiptPromiseInputSizeLimit => 157,
            ProtocolFeature::ContractCompilationStatus => 158,
            ProtocolFeature::SplitValidatorProposalsByChild => 160,
            ProtocolFeature::PostQuantumCheckpoints => 161,
            // Spice is setup to include nightly, but not be part of it for now so that features
            // that are released before spice can be tested properly.
            ProtocolFeature::Spice => 180,
            // Place features that are not yet in Nightly below this line.
        }
    }

    pub const fn enabled(&self, protocol_version: ProtocolVersion) -> bool {
        protocol_version >= self.protocol_version()
    }
}

/// The protocol version of the genesis block on mainnet and testnet.
pub const PROD_GENESIS_PROTOCOL_VERSION: ProtocolVersion = 29;

/// The protocol version of the genesis block on pinet, a private chain.
/// Its genesis block has protocol version 82 and we must maintain backwards
/// compatibility when regenerating it on node startup, similar to the mainnet
/// genesis at protocol 29.
pub const PINET_GENESIS_PROTOCOL_VERSION: ProtocolVersion = 82;

/// Minimum supported protocol version for the current binary
pub const MIN_SUPPORTED_PROTOCOL_VERSION: ProtocolVersion = 85;

/// Returns the effective protocol version to use for processing a request.
///
/// Archival nodes can serve requests for blocks from protocol versions older than
/// `MIN_SUPPORTED_PROTOCOL_VERSION`. Some features from those old versions may no longer be
/// available in the current binary (e.g. the Wasmer0/Wasmer2 VM backends have been removed).
/// For read-only view calls that don't produce on-chain state, it is safe to clamp the protocol
/// version to `MIN_SUPPORTED_PROTOCOL_VERSION` so the request is processed with the config of
/// the oldest fully-supported version.
pub fn clamp_to_supported_protocol_version(
    current_protocol_version: ProtocolVersion,
) -> ProtocolVersion {
    current_protocol_version.max(MIN_SUPPORTED_PROTOCOL_VERSION)
}

/// Panics if `current_protocol_version` is below `MIN_SUPPORTED_PROTOCOL_VERSION`.
///
/// Use this at callee boundaries to enforce that the caller has already clamped the version
/// via [`clamp_to_supported_protocol_version`].
pub fn assert_supported_protocol_version(current_protocol_version: ProtocolVersion) {
    assert!(
        current_protocol_version >= MIN_SUPPORTED_PROTOCOL_VERSION,
        "protocol version {current_protocol_version} is below minimum supported {MIN_SUPPORTED_PROTOCOL_VERSION}"
    );
}

/// Current protocol version used on the mainnet with all stable features.
const STABLE_PROTOCOL_VERSION: ProtocolVersion = 89;

// On nightly, pick big enough version to support all features.
const NIGHTLY_PROTOCOL_VERSION: ProtocolVersion = 161;

// TODO(spice): Once spice is mature and close to release make it part of nightly - at the point in
// time cargo feature for spice should be removed as well.
// For spice we want to include all nightly features, but for now we don't want nightly to run with
// spice.
const SPICE_PROTOCOL_VERSION: ProtocolVersion = 200;

/// Largest protocol version supported by the current binary.
pub const PROTOCOL_VERSION: ProtocolVersion = if cfg!(feature = "protocol_feature_spice") {
    SPICE_PROTOCOL_VERSION
} else if cfg!(feature = "nightly") {
    NIGHTLY_PROTOCOL_VERSION
} else {
    STABLE_PROTOCOL_VERSION
};

#[cfg(test)]
mod tests {
    use crate::version::{MIN_SUPPORTED_PROTOCOL_VERSION, ProtocolFeature};
    use strum::IntoEnumIterator;

    #[test]
    fn all_features_at_or_above_min_supported_protocol_version() {
        for feature in ProtocolFeature::iter() {
            let version = feature.protocol_version();
            assert!(
                version >= MIN_SUPPORTED_PROTOCOL_VERSION,
                "{feature:?} has protocol version {version}, \
                 which is below MIN_SUPPORTED_PROTOCOL_VERSION ({MIN_SUPPORTED_PROTOCOL_VERSION})",
            );
        }
    }
}
