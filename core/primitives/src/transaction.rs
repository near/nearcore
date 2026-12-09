use crate::action::UniversalStateInitAction;
pub use crate::action::{
    Action, AddKeyAction, CreateAccountAction, DeleteAccountAction, DeleteKeyAction,
    DeployContractAction, FunctionCallAction, StakeAction, TransferAction,
};
use crate::borsh_bounded;
use crate::errors::{InvalidTxError, TxExecutionError};
use crate::hash::{CryptoHash, hash};
use crate::merkle::MerklePath;
use crate::profile_data_v3::ProfileDataV3;
use crate::types::{AccountId, Balance, Gas, Nonce};
use crate::universal_state_init::{RawStateInit, UniversalStateInit};
use crate::utils::{derive_universal_account_id, impl_init_bounded};
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize, Budget};
use near_crypto::{PublicKey, PublicKeyHandle, Signature};
use near_fmt::{AbbrBytes, Slice};
use near_parameters::RuntimeConfig;
use near_primitives_core::account::AccountContract;
use near_primitives_core::serialize::{from_base64, to_base64};
use near_primitives_core::types::{Compute, NonceIndex, ProtocolVersion};
use near_primitives_core::version::ProtocolFeature;
use near_schema_checker_lib::ProtocolSchema;
#[cfg(feature = "schemars")]
use schemars::json_schema;
use serde::de::Error as DecodeError;
use serde::ser::Error as EncodeError;
use std::borrow::Borrow;
use std::collections::HashSet;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::io::{Error, ErrorKind, Read, Write};

pub type LogEntry = String;

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    PartialEq,
    Eq,
    Debug,
    Clone,
    ProtocolSchema,
)]
pub struct TransactionV0 {
    /// An account on which behalf transaction is signed
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub signer_id: AccountId,
    /// A public key of the access key which was used to sign an account.
    /// Access key holds permissions for calling certain kinds of actions.
    pub public_key: PublicKey,
    /// Nonce is used to determine order of transaction in the pool.
    /// It increments for a combination of `signer_id` and `public_key`
    pub nonce: Nonce,
    /// Receiver account for this transaction
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub receiver_id: AccountId,
    /// The hash of the block in the blockchain on top of which the given transaction is valid
    pub block_hash: CryptoHash,
    /// A list of actions to be applied
    pub actions: Vec<Action>,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    serde::Deserialize,
    PartialEq,
    Eq,
    Debug,
    Clone,
    Copy,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum TransactionNonce {
    /// Simple nonce without index, used by ordinary access keys
    Nonce { nonce: Nonce },
    /// Nonce with index, used by gas keys
    GasKeyNonce { nonce: Nonce, nonce_index: NonceIndex },
}

impl TransactionNonce {
    pub fn from_nonce(nonce: Nonce) -> Self {
        TransactionNonce::Nonce { nonce }
    }

    pub fn from_nonce_and_index(nonce: Nonce, nonce_index: NonceIndex) -> Self {
        TransactionNonce::GasKeyNonce { nonce, nonce_index }
    }

    pub fn nonce(&self) -> Nonce {
        match self {
            TransactionNonce::Nonce { nonce } => *nonce,
            TransactionNonce::GasKeyNonce { nonce, .. } => *nonce,
        }
    }

    pub fn nonce_index(&self) -> Option<NonceIndex> {
        match self {
            TransactionNonce::Nonce { .. } => None,
            TransactionNonce::GasKeyNonce { nonce_index, .. } => Some(*nonce_index),
        }
    }
}

/// Controls how the transaction nonce is validated against the access key nonce.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Default,
    ProtocolSchema,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum NonceMode {
    /// Any nonce strictly greater than the current access key nonce (default behavior).
    #[default]
    Monotonic,
    /// Nonce must be exactly `ak_nonce + 1` (sequential ordering).
    Strict,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Debug,
    Clone,
    ProtocolSchema,
)]
pub struct TransactionV1 {
    /// An account on which behalf transaction is signed
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub signer_id: AccountId,
    /// A public key of the access key which was used to sign an account.
    /// Access key holds permissions for calling certain kinds of actions.
    pub public_key: PublicKey,
    /// Nonce is used to determine order of transaction in the pool.
    /// It increments for a combination of `signer_id` and `public_key`,
    /// and for gas key it also includes a `nonce_index`.
    pub nonce: TransactionNonce,
    /// Receiver account for this transaction
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub receiver_id: AccountId,
    /// The hash of the block in the blockchain on top of which the given transaction is valid
    pub block_hash: CryptoHash,
    /// A list of actions to be applied
    pub actions: Vec<Action>,
    /// Controls nonce validation mode (monotonic or strict sequential).
    pub nonce_mode: NonceMode,
}

impl Transaction {
    /// Computes a hash of the transaction for signing and size of serialized transaction
    pub fn get_hash_and_size(&self) -> (CryptoHash, u64) {
        let bytes = borsh::to_vec(&self).expect("Failed to deserialize");
        (hash(&bytes), bytes.len() as u64)
    }
}

#[derive(Eq, PartialEq, Debug, Clone)]
pub enum Transaction {
    V0(TransactionV0),
    V1(TransactionV1),
}

impl Transaction {
    pub fn signer_id(&self) -> &AccountId {
        match self {
            Transaction::V0(tx) => &tx.signer_id,
            Transaction::V1(tx) => &tx.signer_id,
        }
    }

    pub fn receiver_id(&self) -> &AccountId {
        match self {
            Transaction::V0(tx) => &tx.receiver_id,
            Transaction::V1(tx) => &tx.receiver_id,
        }
    }

    pub fn public_key(&self) -> &PublicKey {
        match self {
            Transaction::V0(tx) => &tx.public_key,
            Transaction::V1(tx) => &tx.public_key,
        }
    }

    pub fn nonce(&self) -> TransactionNonce {
        match self {
            Transaction::V0(tx) => TransactionNonce::from_nonce(tx.nonce),
            Transaction::V1(tx) => tx.nonce,
        }
    }

    pub fn actions(&self) -> &[Action] {
        match self {
            Transaction::V0(tx) => &tx.actions,
            Transaction::V1(tx) => &tx.actions,
        }
    }

    pub fn take_actions(self) -> Vec<Action> {
        match self {
            Transaction::V0(tx) => tx.actions,
            Transaction::V1(tx) => tx.actions,
        }
    }

    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            Transaction::V0(tx) => &tx.block_hash,
            Transaction::V1(tx) => &tx.block_hash,
        }
    }

    /// Check if this transaction version uses gas keys (requires `Transaction::V1`).
    pub fn gas_keys_required(&self) -> bool {
        match self {
            Transaction::V0(_) => false,
            Transaction::V1(_) => true,
        }
    }

    pub fn nonce_mode(&self) -> NonceMode {
        match self {
            Transaction::V0(_) => NonceMode::Monotonic,
            Transaction::V1(tx) => tx.nonce_mode,
        }
    }

    /// The state init action which this transaction contains, if it is shaped as
    /// a self-signed universal account bootstrap.
    ///
    /// A `0u` account id is the hash of its state init, and the state init names
    /// the account's access keys. Therefore, a transaction addressed to that account,
    /// signed by one of those keys, and carrying the state init itself is authorized
    /// by the account id alone.
    ///
    /// This is only the stateless half of the check. Whether the account exists,
    /// is still uninitialized, and is at the right nonce is decided against the state.
    ///
    /// Deliberately looks only at top-level actions. A `UniversalStateInit`
    /// nested in a `Delegate` is validated against the *delegate's* receiver
    /// (see `validate_delegate_action`) and executes in a receipt of its own, so
    /// it authorizes nothing here.
    pub fn state_init_bootstrap(&self) -> Option<&UniversalStateInitAction> {
        // A bootstrap pays from the account's own balance, so it can never be a
        // gas-key transaction: a gas key is state this account does not have yet.
        if self.nonce().nonce_index().is_some() {
            return None;
        }
        let account_id = self.signer_id();
        if account_id != self.receiver_id() {
            return None;
        }
        let handle = PublicKeyHandle::from(self.public_key());
        self.actions().iter().find_map(|action| {
            let Action::UniversalStateInit(action) = action else { return None };
            if derive_universal_account_id(&action.state_init) != *account_id {
                return None;
            }
            // Lenient: a transaction is validated before it is looked at here, and from
            // `CanonicalUniversalStateInit` on that already rejected a non-canonical state
            // init. Below it, such a state init is valid and a bootstrap like any other.
            let state_init = UniversalStateInit::from_raw_lenient(&action.state_init).ok()?;
            state_init.access_keys().contains(&handle).then_some(&**action)
        })
    }

    /// Whether this transaction is shaped as a self-signed universal account
    /// bootstrap. [`Self::state_init_bootstrap`] is the same check for callers
    /// that need the action itself.
    pub fn is_state_init_bootstrap(&self) -> bool {
        self.state_init_bootstrap().is_some()
    }
}

impl BorshSerialize for Transaction {
    fn serialize<W: Write>(&self, writer: &mut W) -> Result<(), Error> {
        match self {
            Transaction::V0(tx) => tx.serialize(writer)?,
            Transaction::V1(tx) => {
                BorshSerialize::serialize(&1_u8, writer)?;
                tx.serialize(writer)?;
            }
        }
        Ok(())
    }
}

impl BorshDeserialize for Transaction {
    /// Deserialize based on the first and second bytes of the stream. For V0, we do backward
    /// compatible deserialization by deserializing the entire stream into V0. For V1, we consume
    /// the first byte and then deserialize the rest.
    fn deserialize_reader<R: Read>(reader: &mut R) -> std::io::Result<Self> {
        // Read the first two bytes in order to discriminate between V0 and V1.
        //
        // The first field in `TransactionV0` is an `AccountId` whose borsh encoding starts with
        // a 4-byte little-endian length. Since an AccountId is at most 64 bytes, the second byte
        // of the length is always 0.
        //
        // `TransactionV1` is prefixed with a 1_u8 tag byte followed by the borsh-encoded
        // `TransactionV1` struct, whose first field is also an `AccountId` with nonzero length,
        // making the second byte nonzero.
        //
        // Therefore u2 == 0 implies V0 and u1 == 1 with u2 != 0 implies V1.
        let u1 = u8::deserialize_reader(reader)?;
        let u2 = u8::deserialize_reader(reader)?;

        if u2 == 0 {
            // V0: put both bytes back and deserialize TransactionV0.
            let prefix = [u1, u2];
            let mut reader = prefix.chain(reader);
            let tx = TransactionV0::deserialize_reader(&mut reader)?;
            return Ok(Transaction::V0(tx));
        }

        if u1 == 1 {
            // V1: u1 is the version tag, u2 is the first byte of TransactionV1.
            // Put u2 back and deserialize TransactionV1.
            let prefix = [u2];
            let mut reader = prefix.chain(reader);
            let tx = TransactionV1::deserialize_reader(&mut reader)?;
            return Ok(Transaction::V1(tx));
        }

        Err(Error::new(ErrorKind::InvalidData, format!("invalid transaction version tag: {}", u1)))
    }
}

/// Kept in sync with the plain impl by `test_transaction_bounded_decode_matches_plain`.
impl BorshDeserializeBounded for Transaction {
    fn deserialize_bounded_alloc<R: Read>(
        reader: &mut R,
        budget: &mut Budget,
    ) -> std::io::Result<Self> {
        let u1 = u8::deserialize_bounded_alloc(reader, budget)?;
        let u2 = u8::deserialize_bounded_alloc(reader, budget)?;

        if u2 == 0 {
            let prefix = [u1, u2];
            let mut reader = prefix.chain(reader);
            let tx = TransactionV0::deserialize_bounded_alloc(&mut reader, budget)?;
            return Ok(Transaction::V0(tx));
        }

        if u1 == 1 {
            let prefix = [u2];
            let mut reader = prefix.chain(reader);
            let tx = TransactionV1::deserialize_bounded_alloc(&mut reader, budget)?;
            return Ok(Transaction::V1(tx));
        }

        Err(Error::new(ErrorKind::InvalidData, format!("invalid transaction version tag: {}", u1)))
    }
}

/// Using the new type pattern to construct a type of signed transaction that is
/// guaranteed to have various checks performed on it.  In particular, ensure
/// that the signature is verified and the max transaction size checks have been
/// conducted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedTransaction(SignedTransaction);

impl ValidatedTransaction {
    #[allow(clippy::result_large_err)]
    pub fn new(
        config: &RuntimeConfig,
        signed_tx: SignedTransaction,
        protocol_version: ProtocolVersion,
    ) -> Result<Self, (InvalidTxError, SignedTransaction)> {
        if let Err(err) = signed_tx.check_valid_for_config(config, protocol_version) {
            return Err((err, signed_tx));
        }

        if !signed_tx
            .signature
            .verify(signed_tx.get_hash().as_ref(), signed_tx.transaction.public_key())
        {
            return Err((InvalidTxError::InvalidSignature, signed_tx));
        }
        Ok(Self(signed_tx))
    }

    /// This method should only be used for test purposes.
    pub fn new_for_test(signed_tx: SignedTransaction) -> Self {
        Self(signed_tx)
    }

    pub fn to_signed_tx(&self) -> &SignedTransaction {
        &self.0
    }

    pub fn into_signed_tx(self) -> SignedTransaction {
        self.0
    }

    pub fn to_tx(&self) -> &Transaction {
        &self.0.transaction
    }

    /// This function should probably be deprecated in favour of `to_hash()`
    /// below as that offers stronger type safety.
    pub fn get_hash(&self) -> CryptoHash {
        self.0.get_hash()
    }

    pub fn get_size(&self) -> u64 {
        self.0.get_size()
    }

    /// See [`SignedTransaction::wire_size`].
    pub fn wire_size(&self) -> u64 {
        self.0.wire_size()
    }

    /// See [`SignedTransaction::size_for_limits`].
    pub fn size_for_limits(&self) -> u64 {
        self.0.size_for_limits()
    }

    pub fn signer_id(&self) -> &AccountId {
        self.to_tx().signer_id()
    }

    pub fn receiver_id(&self) -> &AccountId {
        self.to_tx().receiver_id()
    }

    pub fn nonce(&self) -> TransactionNonce {
        self.to_tx().nonce()
    }

    pub fn public_key(&self) -> &PublicKey {
        self.to_tx().public_key()
    }

    pub fn actions(&self) -> &[Action] {
        self.to_tx().actions()
    }

    pub fn nonce_mode(&self) -> NonceMode {
        self.to_tx().nonce_mode()
    }
}

#[derive(
    BorshSerialize, BorshDeserialize, BorshDeserializeBounded, Eq, Debug, Clone, ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct SignedTransaction {
    pub transaction: Transaction,
    pub signature: Signature,
    #[borsh(skip)]
    hash: CryptoHash,
    #[borsh(skip)]
    size: u64,
}

impl_init_bounded!(SignedTransaction);

impl SignedTransaction {
    pub fn new(signature: Signature, transaction: Transaction) -> Self {
        let mut signed_tx =
            Self { signature, transaction, hash: CryptoHash::default(), size: u64::default() };
        signed_tx.init();
        signed_tx
    }

    pub fn init(&mut self) {
        let (hash, size) = self.transaction.get_hash_and_size();
        self.hash = hash;
        self.size = size;
    }

    pub fn get_hash(&self) -> CryptoHash {
        self.hash
    }

    pub fn hash(&self) -> &CryptoHash {
        &self.hash
    }

    pub fn get_size(&self) -> u64 {
        self.size
    }

    /// Full borsh-serialized size of the signed transaction, including the
    /// signature.
    ///
    /// [`Self::get_size`] counts only the inner `Transaction` body, omitting
    /// the signature - ~65 B for ed25519 but up to ~3.3 KiB for ML-DSA-65.
    /// Use this where the true on-wire / in-witness size matters.
    pub fn wire_size(&self) -> u64 {
        let signature_size =
            borsh::object_length(&self.signature).expect("borsh signature length") as u64;
        self.size + signature_size
    }

    /// Transaction size charged against the `max_transaction_size` and
    /// `combined_transactions_size_limit` gates: [`Self::wire_size`].
    pub fn size_for_limits(&self) -> u64 {
        self.wire_size()
    }

    /// Returns `true` if this transaction carries any post-quantum key
    /// material - its signer pubkey, its signature, or anywhere inside
    /// one of its actions (including a nested `Delegate` action).
    pub fn post_quantum_signatures_required(&self) -> bool {
        self.transaction.public_key().key_type().is_post_quantum()
            || self.signature.key_type().is_post_quantum()
            || self.transaction.actions().iter().any(Action::post_quantum_signatures_required)
    }

    /// Performs validity checks that depend on the runtime config, but does not
    /// check the signature.
    fn check_valid_for_config(
        &self,
        config: &RuntimeConfig,
        _protocol_version: ProtocolVersion,
    ) -> Result<(), InvalidTxError> {
        let tx_size = self.size_for_limits();
        let max_tx_size = config.wasm_config.limit_config.max_transaction_size;
        if tx_size > max_tx_size {
            return Err(InvalidTxError::TransactionSizeExceeded {
                size: tx_size,
                limit: max_tx_size,
            });
        }

        Ok(())
    }
}

impl Hash for SignedTransaction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state)
    }
}

impl PartialEq for SignedTransaction {
    fn eq(&self, other: &SignedTransaction) -> bool {
        self.hash == other.hash && self.signature == other.signature
    }
}

impl Borrow<CryptoHash> for SignedTransaction {
    fn borrow(&self) -> &CryptoHash {
        &self.hash
    }
}

impl serde::Serialize for SignedTransaction {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let signed_tx_borsh = borsh::to_vec(self).map_err(|err| {
            S::Error::custom(&format!("the value could not be borsh encoded due to: {}", err))
        })?;
        let signed_tx_base64 = to_base64(&signed_tx_borsh);
        serializer.serialize_str(&signed_tx_base64)
    }
}

impl<'de> serde::Deserialize<'de> for SignedTransaction {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let signed_tx_base64 = <String as serde::Deserialize>::deserialize(deserializer)?;
        let signed_tx_borsh = from_base64(&signed_tx_base64).map_err(|err| {
            D::Error::custom(&format!("the value could not be decoded from base64 due to: {}", err))
        })?;
        borsh::from_slice::<Self>(&signed_tx_borsh).map_err(|err| {
            D::Error::custom(&format!("the value could not be decoded from borsh due to: {}", err))
        })
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for SignedTransaction {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SignedTransaction".to_string().into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        json_schema!({
            "type": "string",
            "format": "byte"
        })
    }
}

/// First byte of the borsh encoding of an [`EccTransaction`], which tells it apart from the
/// signed transactions (see [`TransactionEnvelope`]).
pub(crate) const ECC_ESCAPE_BYTE: u8 = 0xFF;

/// Version of the borsh encoding of an [`EccTransaction`], the byte after [`ECC_ESCAPE_BYTE`].
const ECC_VERSION: u8 = 0;

/// Name of the contract method an [`EccTransaction`] calls. Only an external call or a view
/// call can run it; an ordinary `FunctionCall` action to it fails.
pub const ECC_METHOD_NAME: &str = "__external_call";

/// An external contract call (ECC): a call that carries no signer, public key, nonce or
/// signature. A clean return from the target's standardized method serves as authorization.
#[derive(Eq, Clone, ProtocolSchema)]
pub struct EccTransaction {
    /// The contract accepting and paying for the call. An ECC is self-addressed, so this is
    /// also the receiver.
    contract_id: AccountId,
    payload: Vec<u8>,
    /// A universal account's state init, installed before the run on an uninitialized account.
    state_init: Option<RawStateInit>,
    hash: CryptoHash,
    hash_without_state_init: CryptoHash,
    size: u64,
}

impl EccTransaction {
    pub fn new(contract_id: AccountId, payload: Vec<u8>) -> Self {
        Self::new_with_state_init(contract_id, payload, None)
    }

    /// A call that carries `state_init`, if any.
    pub fn new_with_state_init(
        contract_id: AccountId,
        payload: Vec<u8>,
        state_init: Option<RawStateInit>,
    ) -> Self {
        let mut tx = Self {
            contract_id,
            payload,
            state_init,
            hash: CryptoHash::default(),
            hash_without_state_init: CryptoHash::default(),
            size: 0,
        };
        tx.init();
        tx
    }

    fn init(&mut self) {
        let bytes = borsh::to_vec(self).expect("failed to serialize an ECC transaction");
        self.hash = hash(&bytes);
        self.size = bytes.len() as u64;
        self.hash_without_state_init = match self.state_init {
            None => self.hash,
            Some(_) => self.without_state_init().hash,
        };
    }

    /// The same call with no state init.
    pub fn without_state_init(&self) -> Self {
        Self::new(self.contract_id.clone(), self.payload.clone())
    }

    pub fn contract_id(&self) -> &AccountId {
        &self.contract_id
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub fn state_init(&self) -> Option<&RawStateInit> {
        self.state_init.as_ref()
    }

    pub fn into_parts(self) -> (AccountId, Vec<u8>, Option<RawStateInit>) {
        (self.contract_id, self.payload, self.state_init)
    }

    pub fn get_hash(&self) -> CryptoHash {
        self.hash
    }

    pub fn hash(&self) -> &CryptoHash {
        &self.hash
    }

    /// The hash each copy's unique id comes from, so a copy that carries the state init and one
    /// that does not get the same id at the same height.
    pub fn hash_without_state_init(&self) -> &CryptoHash {
        &self.hash_without_state_init
    }

    /// Full borsh-serialized size. There is no signature, so this is also the wire size.
    pub fn get_size(&self) -> u64 {
        self.size
    }

    /// Performs validity checks that depend on the protocol version and the runtime config.
    pub fn check_valid_for_config(
        &self,
        config: &RuntimeConfig,
        protocol_version: ProtocolVersion,
    ) -> Result<(), InvalidTxError> {
        if !ProtocolFeature::ExternalContractCalls.enabled(protocol_version) {
            return Err(InvalidTxError::InvalidTransactionVersion);
        }
        let size = self.get_size();
        let max_tx_size = config.wasm_config.limit_config.max_transaction_size;
        if size > max_tx_size {
            return Err(InvalidTxError::TransactionSizeExceeded { size, limit: max_tx_size });
        }
        let max_ecc_size = config.external_calls_config.max_call_size;
        if size > max_ecc_size {
            return Err(InvalidTxError::TransactionSizeExceeded { size, limit: max_ecc_size });
        }
        Ok(())
    }
}

/// Why the external calls of a chunk, taken together, make the chunk invalid.
#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum InvalidExternalCalls {
    #[error("the chunk has more than one external call to {contract_id}")]
    ContractCalledTwice { contract_id: AccountId },
    #[error("external calls take {size} bytes, past their share of {limit} bytes")]
    SizeShareExceeded { size: u64, limit: u64 },
    #[error("the chunk has {count} external calls, more than the limit of {limit}")]
    TooManyCalls { count: u64, limit: u64 },
}

/// The external calls of a chunk so far, against the rules on them taken together: at most one
/// call per contract, no more than `max_calls_per_chunk` calls, and no more than their share of
/// the chunk's transaction bytes. A chunk whose calls break a rule is invalid.
///
/// Validation checks a chunk with it (`check_external_calls_in_chunk`), and the chunk producer
/// packs calls with it, so that both keep to the same rules.
///
/// Before external calls a chunk holds none, as each fails its own validity check, so the rules
/// don't look at the protocol version. The limits are zero then, so `has_room` is false.
#[derive(Debug)]
pub struct ExternalCallsValidity {
    contracts: HashSet<AccountId>,
    count: u64,
    size: u64,
    max_count: u64,
    size_share: u64,
}

impl ExternalCallsValidity {
    /// No external calls yet, in a chunk under `config`.
    pub fn new(config: &RuntimeConfig) -> Self {
        let calls_config = &config.external_calls_config;
        Self {
            contracts: HashSet::new(),
            count: 0,
            size: 0,
            max_count: calls_config.max_calls_per_chunk,
            size_share: calls_config.transactions_size_share(&config.witness_config),
        }
    }

    /// Reserves room for `ecc` if the chunk's external calls would still keep to the rules with
    /// it. Nothing is added until the reservation is committed, and dropping it adds nothing, so
    /// a caller can still decide against the call in between. The reservation borrows `self`
    /// mutably, so nothing else can be added before it is committed or dropped.
    pub fn reserve(
        &mut self,
        ecc: &EccTransaction,
    ) -> Result<ExternalCallReservation<'_>, InvalidExternalCalls> {
        let contract_id = ecc.contract_id();
        if self.contracts.contains(contract_id) {
            let contract_id = contract_id.clone();
            return Err(InvalidExternalCalls::ContractCalledTwice { contract_id });
        }
        let count = self.count.saturating_add(1);
        if count > self.max_count {
            return Err(InvalidExternalCalls::TooManyCalls { count, limit: self.max_count });
        }
        let size = self.size.saturating_add(ecc.get_size());
        if size > self.size_share {
            return Err(InvalidExternalCalls::SizeShareExceeded { size, limit: self.size_share });
        }
        Ok(ExternalCallReservation { calls: self, contract_id: contract_id.clone(), count, size })
    }

    /// Adds `ecc` to the chunk's external calls if they still keep to the rules with it.
    /// Otherwise adds nothing.
    pub fn add(&mut self, ecc: &EccTransaction) -> Result<(), InvalidExternalCalls> {
        self.reserve(ecc)?.commit();
        Ok(())
    }

    /// Whether the chunk holds an external call to `contract_id`, so that it can't hold another.
    pub fn has_call_to(&self, contract_id: &AccountId) -> bool {
        self.contracts.contains(contract_id)
    }

    /// Whether some external call could still be added: there is room for one more call, and
    /// a byte left of the size share.
    pub fn has_room(&self) -> bool {
        self.count < self.max_count && self.size < self.size_share
    }

    /// The bytes the chunk's external calls take.
    pub fn size(&self) -> u64 {
        self.size
    }
}

/// Room for one external call in a chunk, which `ExternalCallsValidity::reserve` found keeps to
/// the rules. Committing it adds the call; dropping it leaves the chunk's calls as they were.
///
/// It holds the call's contract and the totals with the call added, not the call itself, so the
/// caller is free to move the call while the reservation is held.
#[must_use = "the call is only added when the reservation is committed"]
#[derive(Debug)]
pub struct ExternalCallReservation<'a> {
    calls: &'a mut ExternalCallsValidity,
    contract_id: AccountId,
    count: u64,
    size: u64,
}

impl ExternalCallReservation<'_> {
    /// Adds the reserved call to the chunk's external calls.
    pub fn commit(self) {
        let Self { calls, contract_id, count, size } = self;
        calls.contracts.insert(contract_id);
        calls.count = count;
        calls.size = size;
    }
}

/// Checks the rules on a chunk's external calls taken together, as `ExternalCallsValidity`
/// describes. A chunk that fails this is invalid.
pub fn check_external_calls_in_chunk<'a>(
    config: &RuntimeConfig,
    transactions: impl IntoIterator<Item = &'a TransactionEnvelope>,
) -> Result<(), InvalidExternalCalls> {
    let mut calls = ExternalCallsValidity::new(config);
    for ecc in transactions.into_iter().filter_map(TransactionEnvelope::as_unsigned) {
        calls.add(ecc)?;
    }
    Ok(())
}

impl fmt::Debug for EccTransaction {
    /// Abbreviates the payload, which is arbitrary bytes of up to the transaction size limit.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EccTransaction")
            .field("contract_id", &self.contract_id)
            .field("payload", &format_args!("{}", AbbrBytes(&self.payload)))
            .field("state_init", &AbbrBytes(self.state_init.as_ref().map(|init| init.0.as_slice())))
            .field("hash", &self.hash)
            .finish()
    }
}

impl PartialEq for EccTransaction {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash
    }
}

impl BorshSerialize for EccTransaction {
    fn serialize<W: Write>(&self, writer: &mut W) -> Result<(), Error> {
        BorshSerialize::serialize(&ECC_ESCAPE_BYTE, writer)?;
        BorshSerialize::serialize(&ECC_VERSION, writer)?;
        self.contract_id.serialize(writer)?;
        self.payload.serialize(writer)?;
        self.state_init.serialize(writer)
    }
}

impl BorshDeserialize for EccTransaction {
    fn deserialize_reader<R: Read>(reader: &mut R) -> std::io::Result<Self> {
        let escape_byte = u8::deserialize_reader(reader)?;
        if escape_byte != ECC_ESCAPE_BYTE {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("invalid ECC escape byte: {escape_byte}"),
            ));
        }
        let version = u8::deserialize_reader(reader)?;
        if version != ECC_VERSION {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("unsupported ECC version: {version}"),
            ));
        }
        let contract_id = AccountId::deserialize_reader(reader)?;
        let payload = Vec::<u8>::deserialize_reader(reader)?;
        let state_init = Option::<RawStateInit>::deserialize_reader(reader)?;
        Ok(Self::new_with_state_init(contract_id, payload, state_init))
    }
}

/// Kept in sync with the plain impl by `test_ecc_bounded_decode_matches_plain`. The buffers
/// `new_with_state_init` hashes are not charged. Charges count only the memory the decoded value
/// keeps, not peak memory, and those buffers are dropped before it returns.
impl BorshDeserializeBounded for EccTransaction {
    fn deserialize_bounded_alloc<R: Read>(
        reader: &mut R,
        budget: &mut Budget,
    ) -> std::io::Result<Self> {
        let escape_byte = u8::deserialize_bounded_alloc(reader, budget)?;
        if escape_byte != ECC_ESCAPE_BYTE {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("invalid ECC escape byte: {escape_byte}"),
            ));
        }
        let version = u8::deserialize_bounded_alloc(reader, budget)?;
        if version != ECC_VERSION {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("unsupported ECC version: {version}"),
            ));
        }
        let contract_id = borsh_bounded::account_id(reader, budget)?;
        let payload = Vec::<u8>::deserialize_bounded_alloc(reader, budget)?;
        let state_init = Option::<RawStateInit>::deserialize_bounded_alloc(reader, budget)?;
        Ok(Self::new_with_state_init(contract_id, payload, state_init))
    }
}

impl serde::Serialize for EccTransaction {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let borsh = borsh::to_vec(self).map_err(|err| {
            S::Error::custom(&format!("the value could not be borsh encoded due to: {}", err))
        })?;
        serializer.serialize_str(&to_base64(&borsh))
    }
}

impl<'de> serde::Deserialize<'de> for EccTransaction {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let base64 = <String as serde::Deserialize>::deserialize(deserializer)?;
        let borsh = from_base64(&base64).map_err(|err| {
            D::Error::custom(&format!("the value could not be decoded from base64 due to: {}", err))
        })?;
        borsh::from_slice::<Self>(&borsh).map_err(|err| {
            D::Error::custom(&format!("the value could not be decoded from borsh due to: {}", err))
        })
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for EccTransaction {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "EccTransaction".to_string().into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        json_schema!({
            "type": "string",
            "format": "byte"
        })
    }
}

/// A transaction as it appears in a chunk: either signed by an access key, or an unsigned
/// [`EccTransaction`].
///
/// The borsh encoding of the signed variant is the one of [`SignedTransaction`], so existing
/// chunks stay valid. The unsigned variant starts with the escape byte `0xFF` and then the
/// version of its encoding. No signed transaction starts with `0xFF`: a V0 transaction starts
/// with the length of the signer's [`AccountId`], which is at most 64, and the version tags of
/// [`Transaction`] are small numbers. So the versions of signed and unsigned transactions
/// evolve independently. A derived encoding would write a discriminant of `0` or `1` first, so
/// it cannot be used.
#[derive(Eq, PartialEq, Debug, Clone, ProtocolSchema)]
#[allow(clippy::large_enum_variant)]
pub enum TransactionEnvelope {
    Signed(SignedTransaction),
    Unsigned(EccTransaction),
}

impl TransactionEnvelope {
    pub fn get_hash(&self) -> CryptoHash {
        *self.hash()
    }

    pub fn hash(&self) -> &CryptoHash {
        match self {
            Self::Signed(tx) => tx.hash(),
            Self::Unsigned(tx) => tx.hash(),
        }
    }

    /// The hash a transaction's id comes from: a signed transaction's hash, or an external call's
    /// hash without its state init, which every copy of the call shares.
    pub fn id_hash(&self) -> &CryptoHash {
        match self {
            Self::Signed(tx) => tx.hash(),
            Self::Unsigned(call) => call.hash_without_state_init(),
        }
    }

    pub fn get_size(&self) -> u64 {
        match self {
            Self::Signed(tx) => tx.get_size(),
            Self::Unsigned(tx) => tx.get_size(),
        }
    }

    /// See [`SignedTransaction::wire_size`].
    pub fn wire_size(&self) -> u64 {
        match self {
            Self::Signed(tx) => tx.wire_size(),
            Self::Unsigned(tx) => tx.get_size(),
        }
    }

    /// See [`SignedTransaction::size_for_limits`].
    pub fn size_for_limits(&self) -> u64 {
        match self {
            Self::Signed(tx) => tx.size_for_limits(),
            Self::Unsigned(tx) => tx.get_size(),
        }
    }

    /// The block the transaction was created at, which anchors its validity period.
    ///
    /// An ECC has none and is exempt from the validity period: nothing signs it, so anyone
    /// resubmitting it could refresh any such field, and expiry is up to the contract.
    pub fn block_hash(&self) -> Option<&CryptoHash> {
        self.as_signed().map(|tx| tx.transaction.block_hash())
    }

    /// The account that decides which shard the transaction goes to: the signer, or the
    /// contract for an ECC.
    pub fn routing_account_id(&self) -> &AccountId {
        match self {
            Self::Signed(tx) => tx.transaction.signer_id(),
            Self::Unsigned(tx) => tx.contract_id(),
        }
    }

    /// The account the transaction is addressed to. An ECC is self-addressed.
    pub fn receiver_id(&self) -> &AccountId {
        match self {
            Self::Signed(tx) => tx.transaction.receiver_id(),
            Self::Unsigned(tx) => tx.contract_id(),
        }
    }

    pub fn as_signed(&self) -> Option<&SignedTransaction> {
        match self {
            Self::Signed(tx) => Some(tx),
            Self::Unsigned(_) => None,
        }
    }

    pub fn into_signed(self) -> Option<SignedTransaction> {
        match self {
            Self::Signed(tx) => Some(tx),
            Self::Unsigned(_) => None,
        }
    }

    /// The id `tx` status takes for this transaction, if it is known before the transaction lands.
    /// A signed transaction's id is its hash, and an external call's depends on its block.
    pub fn outcome_id_before_inclusion(&self) -> Option<CryptoHash> {
        match self {
            Self::Signed(tx) => Some(tx.get_hash()),
            Self::Unsigned(_) => None,
        }
    }

    pub fn as_unsigned(&self) -> Option<&EccTransaction> {
        match self {
            Self::Signed(_) => None,
            Self::Unsigned(tx) => Some(tx),
        }
    }

    /// Performs the validity checks that depend on the protocol version and the runtime
    /// config, without checking the signature.
    pub fn check_valid_for_config(
        &self,
        config: &RuntimeConfig,
        protocol_version: ProtocolVersion,
    ) -> Result<(), InvalidTxError> {
        match self {
            Self::Signed(tx) => tx.check_valid_for_config(config, protocol_version),
            Self::Unsigned(tx) => tx.check_valid_for_config(config, protocol_version),
        }
    }
}

impl From<SignedTransaction> for TransactionEnvelope {
    fn from(tx: SignedTransaction) -> Self {
        Self::Signed(tx)
    }
}

impl From<EccTransaction> for TransactionEnvelope {
    fn from(tx: EccTransaction) -> Self {
        Self::Unsigned(tx)
    }
}

impl Hash for TransactionEnvelope {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash().hash(state)
    }
}

impl Borrow<CryptoHash> for TransactionEnvelope {
    fn borrow(&self) -> &CryptoHash {
        self.hash()
    }
}

impl BorshSerialize for TransactionEnvelope {
    fn serialize<W: Write>(&self, writer: &mut W) -> Result<(), Error> {
        match self {
            Self::Signed(tx) => tx.serialize(writer),
            Self::Unsigned(tx) => tx.serialize(writer),
        }
    }
}

impl BorshDeserialize for TransactionEnvelope {
    /// Peeks at the first byte: the escape byte means an [`EccTransaction`], anything else is
    /// handed to [`SignedTransaction`], which tells V0 from V1.
    fn deserialize_reader<R: Read>(reader: &mut R) -> std::io::Result<Self> {
        let prefix = [u8::deserialize_reader(reader)?];
        let mut reader = prefix.chain(reader);
        if prefix[0] == ECC_ESCAPE_BYTE {
            return Ok(Self::Unsigned(EccTransaction::deserialize_reader(&mut reader)?));
        }
        Ok(Self::Signed(SignedTransaction::deserialize_reader(&mut reader)?))
    }
}

/// Kept in sync with the plain impl by `test_envelope_bounded_decode_matches_plain`.
impl BorshDeserializeBounded for TransactionEnvelope {
    fn deserialize_bounded_alloc<R: Read>(
        reader: &mut R,
        budget: &mut Budget,
    ) -> std::io::Result<Self> {
        let prefix = [u8::deserialize_bounded_alloc(reader, budget)?];
        let mut reader = prefix.chain(reader);
        if prefix[0] == ECC_ESCAPE_BYTE {
            return Ok(Self::Unsigned(EccTransaction::deserialize_bounded_alloc(
                &mut reader,
                budget,
            )?));
        }
        Ok(Self::Signed(SignedTransaction::deserialize_bounded_alloc(&mut reader, budget)?))
    }
}

/// An [`EccTransaction`] that passed [`EccTransaction::check_valid_for_config`]. There is no
/// signature to verify: the contract's own check at apply time takes its place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedEcc(EccTransaction);

impl ValidatedEcc {
    #[allow(clippy::result_large_err)]
    pub fn new(
        config: &RuntimeConfig,
        ecc: EccTransaction,
        protocol_version: ProtocolVersion,
    ) -> Result<Self, (InvalidTxError, EccTransaction)> {
        match ecc.check_valid_for_config(config, protocol_version) {
            Ok(()) => Ok(Self(ecc)),
            Err(err) => Err((err, ecc)),
        }
    }

    /// This method should only be used for test purposes.
    pub fn new_for_test(ecc: EccTransaction) -> Self {
        Self(ecc)
    }

    pub fn to_ecc(&self) -> &EccTransaction {
        &self.0
    }

    pub fn into_ecc(self) -> EccTransaction {
        self.0
    }

    pub fn get_hash(&self) -> CryptoHash {
        self.0.get_hash()
    }

    pub fn hash_without_state_init(&self) -> &CryptoHash {
        self.0.hash_without_state_init()
    }

    /// The same call with no state init, which passes the same checks.
    pub fn without_state_init(&self) -> Self {
        Self(self.0.without_state_init())
    }

    pub fn get_size(&self) -> u64 {
        self.0.get_size()
    }

    pub fn contract_id(&self) -> &AccountId {
        self.0.contract_id()
    }

    pub fn payload(&self) -> &[u8] {
        self.0.payload()
    }
}

/// A [`TransactionEnvelope`] that passed validation, either kind. This is what the transaction
/// pool holds.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum ValidatedTransactionEnvelope {
    Signed(ValidatedTransaction),
    Unsigned(ValidatedEcc),
}

impl ValidatedTransactionEnvelope {
    #[allow(clippy::result_large_err)]
    pub fn new(
        config: &RuntimeConfig,
        envelope: TransactionEnvelope,
        protocol_version: ProtocolVersion,
    ) -> Result<Self, (InvalidTxError, TransactionEnvelope)> {
        match envelope {
            TransactionEnvelope::Signed(signed_tx) => {
                ValidatedTransaction::new(config, signed_tx, protocol_version)
                    .map(Self::Signed)
                    .map_err(|(err, signed_tx)| (err, signed_tx.into()))
            }
            TransactionEnvelope::Unsigned(ecc) => ValidatedEcc::new(config, ecc, protocol_version)
                .map(Self::Unsigned)
                .map_err(|(err, ecc)| (err, ecc.into())),
        }
    }

    pub fn get_hash(&self) -> CryptoHash {
        match self {
            Self::Signed(tx) => tx.get_hash(),
            Self::Unsigned(tx) => tx.get_hash(),
        }
    }

    /// The account that decides which shard the transaction goes to: the signer, or the
    /// contract for an ECC.
    pub fn routing_account_id(&self) -> &AccountId {
        match self {
            Self::Signed(tx) => tx.signer_id(),
            Self::Unsigned(tx) => tx.contract_id(),
        }
    }

    pub fn into_envelope(self) -> TransactionEnvelope {
        match self {
            Self::Signed(tx) => tx.into_signed_tx().into(),
            Self::Unsigned(tx) => tx.into_ecc().into(),
        }
    }
}

/// Serializes as the [`TransactionEnvelope`] it validated, so that the root of a chunk's
/// transactions can be computed without copying them.
impl BorshSerialize for ValidatedTransactionEnvelope {
    fn serialize<W: Write>(&self, writer: &mut W) -> Result<(), Error> {
        match self {
            Self::Signed(tx) => tx.to_signed_tx().serialize(writer),
            Self::Unsigned(tx) => tx.to_ecc().serialize(writer),
        }
    }
}

impl From<ValidatedTransaction> for ValidatedTransactionEnvelope {
    fn from(tx: ValidatedTransaction) -> Self {
        Self::Signed(tx)
    }
}

impl From<ValidatedEcc> for ValidatedTransactionEnvelope {
    fn from(tx: ValidatedEcc) -> Self {
        Self::Unsigned(tx)
    }
}

/// The status of execution for a transaction or a receipt.
#[derive(BorshSerialize, BorshDeserialize, PartialEq, Eq, Clone, Default, ProtocolSchema)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum ExecutionStatus {
    /// The execution is pending or unknown.
    #[default]
    Unknown = 0,
    /// The execution has failed with the given execution error.
    Failure(TxExecutionError) = 1,
    /// The final action succeeded and returned some value or an empty vec.
    SuccessValue(Vec<u8>) = 2,
    /// The final action of the receipt returned a promise or the signed transaction was converted
    /// to a receipt. Contains the receipt_id of the generated receipt.
    SuccessReceiptId(CryptoHash) = 3,
}

impl ExecutionStatus {
    /// Whether the execution changed state. Only a transaction that failed validation without
    /// paying for gas did not.
    pub fn has_changed_state(&self) -> bool {
        match self {
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(err)) => err.uses_nonce(),
            ExecutionStatus::Failure(TxExecutionError::ActionError(_))
            | ExecutionStatus::Unknown
            | ExecutionStatus::SuccessValue(_)
            | ExecutionStatus::SuccessReceiptId(_) => true,
        }
    }
}

impl fmt::Debug for ExecutionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecutionStatus::Unknown => f.write_str("Unknown"),
            ExecutionStatus::Failure(e) => f.write_fmt(format_args!("Failure({})", e)),
            ExecutionStatus::SuccessValue(v) => {
                f.write_fmt(format_args!("SuccessValue({})", AbbrBytes(v)))
            }
            ExecutionStatus::SuccessReceiptId(receipt_id) => {
                f.write_fmt(format_args!("SuccessReceiptId({})", receipt_id))
            }
        }
    }
}

/// ExecutionOutcome for proof. Excludes logs and metadata
#[derive(BorshSerialize, BorshDeserialize, PartialEq, Clone)]
pub struct PartialExecutionOutcome {
    pub receipt_ids: Vec<CryptoHash>,
    pub gas_burnt: Gas,
    pub tokens_burnt: Balance,
    pub executor_id: AccountId,
    pub status: PartialExecutionStatus,
}

impl From<&ExecutionOutcome> for PartialExecutionOutcome {
    fn from(outcome: &ExecutionOutcome) -> Self {
        Self {
            receipt_ids: outcome.receipt_ids.clone(),
            gas_burnt: outcome.gas_burnt,
            tokens_burnt: outcome.tokens_burnt,
            executor_id: outcome.executor_id.clone(),
            status: outcome.status.clone().into(),
        }
    }
}

/// ExecutionStatus for proof. Excludes failure debug info.
#[derive(BorshSerialize, BorshDeserialize, PartialEq, Clone)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum PartialExecutionStatus {
    Unknown = 0,
    Failure = 1,
    SuccessValue(Vec<u8>) = 2,
    SuccessReceiptId(CryptoHash) = 3,
}

impl From<ExecutionStatus> for PartialExecutionStatus {
    fn from(status: ExecutionStatus) -> PartialExecutionStatus {
        match status {
            ExecutionStatus::Unknown => PartialExecutionStatus::Unknown,
            ExecutionStatus::Failure(_) => PartialExecutionStatus::Failure,
            ExecutionStatus::SuccessValue(value) => PartialExecutionStatus::SuccessValue(value),
            ExecutionStatus::SuccessReceiptId(id) => PartialExecutionStatus::SuccessReceiptId(id),
        }
    }
}

/// Execution outcome for one signed transaction or one receipt.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    PartialEq,
    Clone,
    smart_default::SmartDefault,
    Eq,
    ProtocolSchema,
)]
pub struct ExecutionOutcome {
    /// Logs from this transaction or receipt.
    pub logs: Vec<LogEntry>,
    /// Receipt IDs generated by this transaction or receipt.
    pub receipt_ids: Vec<CryptoHash>,
    /// The amount of the gas burnt by the given transaction or receipt.
    pub gas_burnt: Gas,
    /// The amount of compute time spent by the given transaction or receipt.
    // TODO(#8859): Treat this field in the same way as `gas_burnt`.
    // At the moment this field is only set at runtime and is not persisted in the database.
    // This means that when execution outcomes are read from the database, this value will not be
    // set and any code that attempts to use it will crash.
    #[borsh(skip)]
    pub compute_usage: Option<Compute>,
    /// Sum of tokens burnt for:
    /// - Gas: This value doesn't always equal to the `gas_burnt` multiplied by the gas price,
    ///   because the prepaid gas price might be lower than the actual gas price and it creates
    ///   a deficit.
    /// - Deleted gas keys: When a gas key or an account with gas keys is deleted, the remaining
    ///   balance on the gas key(s) is burnt.
    /// - Deployed global contracts: Tokens are burnt when deploying a global contract to
    ///   compensate for permanently storing contract code in the state.
    pub tokens_burnt: Balance,
    /// The id of the account on which the execution happens. For transaction this is signer_id,
    /// for receipt this is receiver_id.
    #[default("test".parse().unwrap())]
    pub executor_id: AccountId,
    /// Execution status. Contains the result in case of successful execution.
    /// NOTE: Should be the latest field since it contains unparsable by light client
    /// ExecutionStatus::Failure
    pub status: ExecutionStatus,
    /// Execution metadata, versioned
    pub metadata: ExecutionMetadata,
}

#[derive(
    BorshSerialize, BorshDeserialize, PartialEq, Clone, Eq, Debug, Default, ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum ExecutionMetadata {
    /// V1: Empty Metadata
    #[default]
    V1 = 0,
    /// V2: With ProfileData by legacy `Cost` enum
    V2(crate::profile_data_v2::ProfileDataV2) = 1,
    /// V3: With ProfileData by gas parameters
    V3(Box<ProfileDataV3>) = 2,
    /// V4: With ProfileData by gas parameters and the contract attached to
    /// the receiver account at the time each action ran. Lets consumers
    /// distinguish receiver from contract source (e.g. global contracts) and
    /// see what code an account had even on receipts that did not invoke a
    /// `FunctionCall`.
    V4(Box<ExecutionMetadataV4>) = 3,
}

#[derive(
    BorshSerialize, BorshDeserialize, PartialEq, Clone, Eq, Debug, Default, ProtocolSchema,
)]
pub struct ExecutionMetadataV4 {
    pub profile: ProfileDataV3,
    /// One entry per action in the receipt: the contract attached to the
    /// receiver account immediately before that action ran. Captured for
    /// every action kind, including ones that don't execute a contract;
    /// `AccountContract::None` when the account did not yet exist (e.g. the
    /// `CreateAccount` action that materialized it). Order matches the
    /// receipt's `actions` vector.
    pub contracts: Vec<AccountContract>,
}

impl fmt::Debug for ExecutionOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionOutcome")
            .field("logs", &Slice(&self.logs))
            .field("receipt_ids", &Slice(&self.receipt_ids))
            .field("burnt_gas", &self.gas_burnt)
            .field("compute_usage", &self.compute_usage.unwrap_or_default())
            .field("tokens_burnt", &self.tokens_burnt)
            .field("status", &self.status)
            .field("metadata", &self.metadata)
            .finish()
    }
}

/// Execution outcome with the identifier.
/// For a signed transaction, the ID is the hash of the transaction.
/// For a receipt, the ID is the receipt ID.
#[derive(
    PartialEq, Clone, Default, Debug, BorshSerialize, BorshDeserialize, Eq, ProtocolSchema,
)]
pub struct ExecutionOutcomeWithId {
    /// The transaction hash or the receipt ID.
    pub id: CryptoHash,
    /// Should be the latest field since contains unparsable by light client ExecutionStatus::Failure
    pub outcome: ExecutionOutcome,
}

impl ExecutionOutcomeWithId {
    pub fn failed(transaction: &SignedTransaction, error: InvalidTxError) -> Self {
        Self::failed_with_gas_burnt(transaction, error, Gas::ZERO, Balance::ZERO)
    }

    /// The outcome of a refused ECC. Its contract stands in for the signer as the executor.
    /// Unlike a transaction's, an ECC's outcome id is not its hash: see `create_ecc_outcome_id`.
    ///
    /// Nobody pays for a refused call, so it burns no gas and no tokens, and doesn't move the next
    /// gas price. The work validators did on it is reported as compute, which counts toward the
    /// chunk's compute limit.
    pub fn refused_ecc(
        id: CryptoHash,
        transaction: &EccTransaction,
        error: TxExecutionError,
        compute_usage: Compute,
    ) -> Self {
        Self {
            id,
            outcome: ExecutionOutcome {
                executor_id: transaction.contract_id().clone(),
                status: ExecutionStatus::Failure(error),
                gas_burnt: Gas::ZERO,
                compute_usage: Some(compute_usage),
                tokens_burnt: Balance::ZERO,
                ..Default::default()
            },
        }
    }

    pub fn failed_with_gas_burnt(
        transaction: &SignedTransaction,
        error: InvalidTxError,
        gas_burnt: Gas,
        tokens_burnt: Balance,
    ) -> Self {
        Self {
            id: transaction.get_hash(),
            outcome: ExecutionOutcome {
                executor_id: transaction.transaction.signer_id().clone(),
                status: ExecutionStatus::Failure(TxExecutionError::InvalidTxError(error)),
                gas_burnt,
                compute_usage: Some(gas_burnt.as_gas()),
                tokens_burnt,
                ..Default::default()
            },
        }
    }

    pub fn to_hashes(&self) -> Vec<CryptoHash> {
        let mut result = Vec::with_capacity(2 + self.outcome.logs.len());
        result.push(self.id);
        result.push(CryptoHash::hash_borsh(PartialExecutionOutcome::from(&self.outcome)));
        result.extend(self.outcome.logs.iter().map(|log| hash(log.as_bytes())));
        result
    }
}

/// Execution outcome with path from it to the outcome root and ID.
#[derive(
    PartialEq, Clone, Default, Debug, BorshSerialize, BorshDeserialize, Eq, ProtocolSchema,
)]
pub struct ExecutionOutcomeWithIdAndProof {
    pub proof: MerklePath,
    pub block_hash: CryptoHash,
    /// Should be the latest field since contains unparsable by light client ExecutionStatus::Failure
    pub outcome_with_id: ExecutionOutcomeWithId,
}

impl ExecutionOutcomeWithIdAndProof {
    pub fn id(&self) -> &CryptoHash {
        &self.outcome_with_id.id
    }
}

pub fn verify_transaction_signature(
    transaction: &SignedTransaction,
    public_keys: &[PublicKey],
) -> bool {
    let hash = transaction.get_hash();
    let hash = hash.as_ref();
    public_keys.iter().any(|key| transaction.signature.verify(hash, key))
}

/// A more compact struct, just for storage.
#[derive(Clone, BorshSerialize, BorshDeserialize, Debug, ProtocolSchema)]
pub struct ExecutionOutcomeWithProof {
    pub proof: MerklePath,
    pub outcome: ExecutionOutcome,
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::{AccessKey, AccessKeyPermission, FunctionCallPermission};
    use crate::merkle::merklize;
    use crate::test_utils::{
        assert_bounded_charge, assert_bounded_decode_matches_plain,
        assert_bounded_decode_matches_plain_on_corruptions,
    };
    use crate::universal_state_init::UniversalStateInitV1;
    use assert_matches::assert_matches;
    use borsh::BorshDeserialize;
    use near_crypto::{
        InMemorySigner, KeyType, ML_DSA_65_PUBLIC_KEY_LENGTH, ML_DSA_65_SIGNATURE_LENGTH,
        SecretKey, Signature, Signer,
    };
    use near_primitives::types::Gas;
    use near_primitives_core::version::PROTOCOL_VERSION;
    use std::collections::{BTreeMap, BTreeSet};
    use std::slice::from_ref;

    #[test]
    fn test_verify_transaction() {
        let signer: Signer =
            InMemorySigner::from_random("test".parse().unwrap(), KeyType::ED25519).into();
        let transaction = Transaction::V0(TransactionV0 {
            signer_id: "test".parse().unwrap(),
            public_key: signer.public_key(),
            nonce: 0,
            receiver_id: "test".parse().unwrap(),
            block_hash: Default::default(),
            actions: vec![],
        })
        .sign(&signer);
        let wrong_public_key = PublicKey::from_seed(KeyType::ED25519, "wrong");
        let valid_keys = vec![signer.public_key(), wrong_public_key.clone()];
        assert!(verify_transaction_signature(&transaction, &valid_keys));

        let invalid_keys = vec![wrong_public_key];
        assert!(!verify_transaction_signature(&transaction, &invalid_keys));

        let bytes = borsh::to_vec(&transaction).unwrap();
        let decoded_tx = SignedTransaction::try_from_slice(&bytes).unwrap();
        assert!(verify_transaction_signature(&decoded_tx, &valid_keys));
    }

    fn create_transaction_v0() -> TransactionV0 {
        let public_key: PublicKey = "22skMptHjFWNyuEWY22ftn2AbLPSYpmYwGJRGwpNHbTV".parse().unwrap();
        TransactionV0 {
            signer_id: "test.near".parse().unwrap(),
            public_key: public_key.clone(),
            nonce: 1,
            receiver_id: "123".parse().unwrap(),
            block_hash: Default::default(),
            actions: vec![
                Action::CreateAccount(CreateAccountAction {}),
                Action::DeployContract(DeployContractAction { code: vec![1, 2, 3] }),
                Action::function_call_with_deposit(
                    "qqq",
                    vec![1, 2, 3],
                    Gas::from_gas(1_000),
                    Balance::from_yoctonear(1_000_000),
                ),
                Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(123) }),
                Action::Stake(Box::new(StakeAction {
                    public_key: public_key.clone(),
                    stake: Balance::from_yoctonear(1_000_000),
                })),
                Action::AddKey(Box::new(AddKeyAction {
                    public_key: public_key.clone(),
                    access_key: AccessKey {
                        nonce: 0,
                        permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                            allowance: None,
                            receiver_id: "zzz".parse().unwrap(),
                            method_names: vec!["www".to_string()],
                        }),
                    },
                })),
                Action::DeleteKey(Box::new(DeleteKeyAction { public_key })),
                Action::DeleteAccount(DeleteAccountAction {
                    beneficiary_id: "123".parse().unwrap(),
                }),
            ],
        }
    }

    fn create_transaction_v1() -> TransactionV1 {
        let public_key: PublicKey = "22skMptHjFWNyuEWY22ftn2AbLPSYpmYwGJRGwpNHbTV".parse().unwrap();
        TransactionV1 {
            signer_id: "test.near".parse().unwrap(),
            public_key: public_key.clone(),
            nonce: TransactionNonce::from_nonce(1),
            receiver_id: "123".parse().unwrap(),
            block_hash: Default::default(),
            actions: vec![
                Action::CreateAccount(CreateAccountAction {}),
                Action::DeployContract(DeployContractAction { code: vec![1, 2, 3] }),
                Action::function_call_with_deposit(
                    "qqq",
                    vec![1, 2, 3],
                    Gas::from_gas(1_000),
                    Balance::from_yoctonear(1_000_000),
                ),
                Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(123) }),
                Action::Stake(Box::new(StakeAction {
                    public_key: public_key.clone(),
                    stake: Balance::from_yoctonear(1_000_000),
                })),
                Action::AddKey(Box::new(AddKeyAction {
                    public_key: public_key.clone(),
                    access_key: AccessKey {
                        nonce: 0,
                        permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                            allowance: None,
                            receiver_id: "zzz".parse().unwrap(),
                            method_names: vec!["www".to_string()],
                        }),
                    },
                })),
                Action::DeleteKey(Box::new(DeleteKeyAction { public_key })),
                Action::DeleteAccount(DeleteAccountAction {
                    beneficiary_id: "123".parse().unwrap(),
                }),
            ],
            nonce_mode: NonceMode::Monotonic,
        }
    }

    /// This test is change checker for a reason - we don't expect transaction format to change.
    /// If it does - you MUST update all of the dependencies: like nearlib and other clients.
    #[test]
    fn test_serialize_transaction() {
        let transaction = Transaction::V0(create_transaction_v0());
        let signed_tx = SignedTransaction::new(Signature::empty(KeyType::ED25519), transaction);
        let new_signed_tx =
            SignedTransaction::try_from_slice(&borsh::to_vec(&signed_tx).unwrap()).unwrap();

        assert_eq!(
            new_signed_tx.get_hash().to_string(),
            "4GXvjMFN6wSxnU9jEVT8HbXP5Yk6yELX9faRSKp6n9fX"
        );
    }

    #[test]
    fn test_serialize_transaction_versions() {
        let transaction_v0 = Transaction::V0(create_transaction_v0());
        let serialized_tx_v0 = borsh::to_vec(&transaction_v0).unwrap();
        let deserialized_tx_v0 = Transaction::try_from_slice(&serialized_tx_v0).unwrap();
        assert_eq!(transaction_v0, deserialized_tx_v0);

        let transaction_v1 = Transaction::V1(create_transaction_v1());
        let serialized_tx_v1 = borsh::to_vec(&transaction_v1).unwrap();
        let deserialized_tx_v1 = Transaction::try_from_slice(&serialized_tx_v1).unwrap();
        assert_eq!(transaction_v1, deserialized_tx_v1);
    }

    #[test]
    fn test_deserialize_invalid_account_id() {
        // Create a serialized V0 transaction with an invalid account ID (all null bytes).
        // The first 4 bytes are the little-endian length of the account ID string.
        let mut serialized_tx = vec![];
        serialized_tx.extend_from_slice(&10u32.to_le_bytes());
        serialized_tx.extend_from_slice(&[0u8; 10]); // Placeholder bytes

        let result = Transaction::try_from_slice(&serialized_tx);
        let err = result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("the Account ID contains an invalid character"));
    }

    #[test]
    fn test_deserialize_invalid_account_id_length() {
        // Create a serialized V0 transaction with an account ID length exceeding the maximum.
        // The first 4 bytes are the little-endian length of the account ID string.
        let mut serialized_tx = vec![];
        serialized_tx.extend_from_slice(&100u32.to_le_bytes()); // 100 > AccountId::MAX_LEN (64)
        serialized_tx.extend_from_slice(&[b'a'; 100]); // Placeholder bytes

        let result = Transaction::try_from_slice(&serialized_tx);
        let err = result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("the Account ID is too long"));
    }

    #[test]
    fn test_deserialize_invalid_version_tag() {
        // First byte is 2 (invalid tag), second byte is nonzero (so not V0).
        let serialized_tx = vec![2, 5, 0, 0, 0, 0, 0, 0];

        let result = Transaction::try_from_slice(&serialized_tx);
        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("invalid transaction version tag: 2"));
    }

    fn test_ecc() -> EccTransaction {
        EccTransaction::new("wallet.near".parse().unwrap(), vec![1, 2, 3])
    }

    fn test_signed_txs() -> Vec<SignedTransaction> {
        let signer: Signer = InMemorySigner::test_signer(&"alice.near".parse().unwrap());
        let (from, to) = ("alice.near".parse().unwrap(), "bob.near".parse().unwrap());
        let deposit = Balance::from_yoctonear(1);
        vec![
            SignedTransaction::send_money(1, from, to, &signer, deposit, CryptoHash::default()),
            SignedTransaction::send_money_v1(
                TransactionNonce::from_nonce(2),
                "alice.near".parse().unwrap(),
                "bob.near".parse().unwrap(),
                &signer,
                deposit,
                CryptoHash::default(),
            ),
        ]
    }

    /// A signed transaction has the same encoding in an envelope as on its own, so existing
    /// chunks stay valid.
    #[test]
    fn test_envelope_signed_borsh_compat() {
        for signed_tx in test_signed_txs() {
            let bytes = borsh::to_vec(&signed_tx).unwrap();
            let envelope = TransactionEnvelope::from(signed_tx.clone());
            assert_eq!(borsh::to_vec(&envelope).unwrap(), bytes);
            let decoded = TransactionEnvelope::try_from_slice(&bytes).unwrap();
            assert_eq!(decoded, envelope);
            assert_eq!(decoded.as_signed(), Some(&signed_tx));
            assert_eq!(decoded.get_hash(), signed_tx.get_hash());
        }
    }

    #[test]
    fn test_envelope_ecc_borsh_roundtrip() {
        let ecc = test_ecc();
        let envelope = TransactionEnvelope::from(ecc);
        let bytes = borsh::to_vec(&envelope).unwrap();
        assert_eq!(&bytes[..2], &[ECC_ESCAPE_BYTE, ECC_VERSION]);

        let decoded = TransactionEnvelope::try_from_slice(&bytes).unwrap();
        assert_eq!(decoded, envelope);
        assert!(matches!(decoded, TransactionEnvelope::Unsigned(_)));
        assert_eq!(decoded.get_hash(), hash(&bytes));
        assert_eq!(decoded.get_size(), bytes.len() as u64);
        assert_eq!(decoded.wire_size(), bytes.len() as u64);
        assert_eq!(decoded.block_hash(), None);
        assert_eq!(decoded.into_signed(), None);
    }

    /// Different content, different hash.
    #[test]
    fn test_ecc_hash_covers_all_fields() {
        let ecc = test_ecc();
        let other_contract = EccTransaction::new("other.near".parse().unwrap(), vec![1, 2, 3]);
        let other_payload = EccTransaction::new(ecc.contract_id().clone(), vec![]);
        let other_state_init = test_ecc_with_state_init();
        for other in [other_contract, other_payload, other_state_init] {
            assert_ne!(other.get_hash(), ecc.get_hash());
        }
    }

    fn test_ecc_with_state_init() -> EccTransaction {
        let ecc = test_ecc();
        let state_init = Some(RawStateInit(vec![4, 5, 6]));
        EccTransaction::new_with_state_init(
            ecc.contract_id().clone(),
            ecc.payload().to_vec(),
            state_init,
        )
    }

    /// The copy of a call with its state init and the copy without differ in bytes, and share the
    /// hash their unique ids come from: the hash of the copy without the state init.
    #[test]
    fn test_ecc_hash_without_state_init() {
        let without = test_ecc();
        let with = test_ecc_with_state_init();
        assert_eq!(without.hash_without_state_init(), without.hash());
        assert_eq!(with.hash_without_state_init(), without.hash());
        assert_eq!(with.without_state_init().hash(), without.hash());
        assert_eq!(with.without_state_init().state_init(), None);
        assert_eq!(TransactionEnvelope::from(with).id_hash(), without.hash());
    }

    #[test]
    fn test_ecc_with_state_init_borsh_roundtrip() {
        let ecc = test_ecc_with_state_init();
        let bytes = borsh::to_vec(&ecc).unwrap();
        assert_eq!(ecc.get_size(), bytes.len() as u64);
        let decoded = EccTransaction::try_from_slice(&bytes).unwrap();
        assert_eq!(decoded.state_init(), ecc.state_init());
        assert_eq!(decoded.hash(), ecc.hash());
        assert_eq!(decoded.hash_without_state_init(), ecc.hash_without_state_init());
    }

    #[test]
    fn test_envelope_deserialize_invalid_tag() {
        let err = TransactionEnvelope::try_from_slice(&[3, 5, 0, 0, 0, 0, 0, 0]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("invalid transaction version tag: 3"));
    }

    #[test]
    fn test_envelope_deserialize_unsupported_ecc_version() {
        let err = TransactionEnvelope::try_from_slice(&[ECC_ESCAPE_BYTE, 1, 0, 0, 0, 0, 0, 0])
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("unsupported ECC version: 1"));
    }

    #[test]
    fn test_ecc_json_roundtrip() {
        let ecc = test_ecc();
        let json = serde_json::to_string(&ecc).unwrap();
        assert_eq!(serde_json::from_str::<EccTransaction>(&json).unwrap(), ecc);
    }

    #[test]
    fn test_ecc_check_valid_for_config() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let envelope = TransactionEnvelope::from(test_ecc());

        assert_eq!(
            envelope.check_valid_for_config(&config, feature_version - 1),
            Err(InvalidTxError::InvalidTransactionVersion)
        );
        assert_eq!(envelope.check_valid_for_config(&config, feature_version), Ok(()));

        let max_size = config.wasm_config.limit_config.max_transaction_size;
        let oversized = TransactionEnvelope::from(EccTransaction::new(
            "wallet.near".parse().unwrap(),
            vec![0; max_size as usize],
        ));
        assert_matches!(
            oversized.check_valid_for_config(&config, feature_version),
            Err(InvalidTxError::TransactionSizeExceeded { .. })
        );
    }

    /// An external call may take up to `max_call_size` bytes, far less than any transaction may.
    #[test]
    fn test_ecc_check_valid_for_config_max_call_size() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let limit = config.external_calls_config.max_call_size;
        assert!(limit < config.wasm_config.limit_config.max_transaction_size);

        let at_limit = ecc_of_size("wallet.near", limit);
        assert_eq!(at_limit.get_size(), limit);
        assert_eq!(at_limit.check_valid_for_config(&config, feature_version), Ok(()));

        let over_limit = ecc_of_size("wallet.near", limit + 1);
        assert_eq!(
            over_limit.check_valid_for_config(&config, feature_version),
            Err(InvalidTxError::TransactionSizeExceeded { size: limit + 1, limit })
        );
    }

    /// An external call to `contract_id` of exactly `size` bytes.
    fn ecc_of_size(contract_id: &str, size: u64) -> EccTransaction {
        let contract_id: AccountId = contract_id.parse().unwrap();
        let overhead = EccTransaction::new(contract_id.clone(), vec![]).get_size();
        let payload_len = usize::try_from(size - overhead).unwrap();
        EccTransaction::new(contract_id, vec![0; payload_len])
    }

    #[test]
    fn test_check_external_calls_in_chunk_size_share() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let share = config.external_calls_config.transactions_size_share(&config.witness_config);
        let max_call_size = config.external_calls_config.max_call_size;
        let contract_ids = ["a.near", "b.near", "c.near", "d.near", "e.near", "f.near"];

        // Full-size calls up to the share, and a last one that takes what is left.
        let mut size_left = share;
        let mut at_share = vec![];
        for contract_id in contract_ids {
            let size = size_left.min(max_call_size);
            at_share.push(TransactionEnvelope::from(ecc_of_size(contract_id, size)));
            size_left -= size;
            if size_left == 0 {
                break;
            }
        }
        assert_eq!(size_left, 0, "the calls don't reach the share of {share} bytes");
        // Signed transactions don't count toward the share.
        let with_signed: Vec<TransactionEnvelope> = test_signed_txs()
            .into_iter()
            .map(TransactionEnvelope::from)
            .chain(at_share.iter().cloned())
            .collect();
        assert_eq!(check_external_calls_in_chunk(&config, &with_signed), Ok(()));

        // One byte more than the share.
        let mut past_share = at_share;
        let last = past_share.pop().unwrap().as_unsigned().unwrap().clone();
        let bigger = ecc_of_size(last.contract_id().as_str(), last.get_size() + 1);
        past_share.push(bigger.into());
        assert_eq!(
            check_external_calls_in_chunk(&config, &past_share),
            Err(InvalidExternalCalls::SizeShareExceeded { size: share + 1, limit: share })
        );
    }

    #[test]
    fn test_check_external_calls_in_chunk_one_call_per_contract() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let contract_id: AccountId = "wallet.near".parse().unwrap();
        let first = EccTransaction::new(contract_id.clone(), vec![1]);
        let other = EccTransaction::new("other.near".parse().unwrap(), vec![1]);
        let called_twice =
            Err(InvalidExternalCalls::ContractCalledTwice { contract_id: contract_id.clone() });

        // Different payloads.
        let second = EccTransaction::new(contract_id.clone(), vec![2]);
        let txs = [&first, &other, &second].map(|ecc| TransactionEnvelope::from(ecc.clone()));
        assert_eq!(check_external_calls_in_chunk(&config, &txs), called_twice);

        // The same call twice.
        let txs = [&first, &first].map(|ecc| TransactionEnvelope::from(ecc.clone()));
        assert_eq!(check_external_calls_in_chunk(&config, &txs), called_twice);

        // The same call with its state init and without.
        let with_state_init = EccTransaction::new_with_state_init(
            contract_id.clone(),
            first.payload().to_vec(),
            Some(RawStateInit(vec![1])),
        );
        let txs = [&with_state_init, &first].map(|ecc| TransactionEnvelope::from(ecc.clone()));
        assert_eq!(check_external_calls_in_chunk(&config, &txs), called_twice);

        // A signed transaction from the contract's account isn't an external call to it.
        let signer = InMemorySigner::test_signer(&contract_id);
        let transfer = SignedTransaction::send_money(
            1,
            contract_id,
            "bob.near".parse().unwrap(),
            &signer,
            Balance::from_yoctonear(1),
            CryptoHash::default(),
        );
        let txs = [TransactionEnvelope::from(transfer), first.into(), other.into()];
        assert_eq!(check_external_calls_in_chunk(&config, &txs), Ok(()));
    }

    #[test]
    fn test_check_external_calls_in_chunk_max_calls() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let limit = config.external_calls_config.max_calls_per_chunk;
        // Small calls to different contracts, far within the size share.
        let calls = |count: u64| -> Vec<TransactionEnvelope> {
            (0..count)
                .map(|i| EccTransaction::new(format!("c{i}.near").parse().unwrap(), vec![1]))
                .map(TransactionEnvelope::from)
                .collect()
        };

        // Signed transactions don't count toward the limit.
        let at_limit: Vec<TransactionEnvelope> = test_signed_txs()
            .into_iter()
            .map(TransactionEnvelope::from)
            .chain(calls(limit))
            .collect();
        assert_eq!(check_external_calls_in_chunk(&config, &at_limit), Ok(()));

        assert_eq!(
            check_external_calls_in_chunk(&config, &calls(limit + 1)),
            Err(InvalidExternalCalls::TooManyCalls { count: limit + 1, limit })
        );
    }

    /// A call that breaks a rule is not added, and the calls before it stay as they were. Once
    /// the chunk holds as many calls as it may, there is no room for more.
    #[test]
    fn test_external_calls_validity() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let call = |i: u64| EccTransaction::new(format!("c{i}.near").parse().unwrap(), vec![1]);
        let mut calls = ExternalCallsValidity::new(&config);
        assert!(calls.has_room());

        let first = call(0);
        assert_eq!(calls.add(&first), Ok(()));
        assert!(calls.has_call_to(first.contract_id()));
        assert!(!calls.has_call_to(call(1).contract_id()));
        let size = calls.size();
        assert_eq!(size, first.get_size());
        let twice = EccTransaction::new(first.contract_id().clone(), vec![2]);
        let called_twice = Err(InvalidExternalCalls::ContractCalledTwice {
            contract_id: first.contract_id().clone(),
        });
        assert_eq!(calls.reserve(&twice).map(drop), called_twice);
        assert_eq!(calls.add(&twice), called_twice);
        assert_eq!(calls.size(), size);

        // A dropped reservation adds nothing; a committed one adds the call.
        let reserved = call(1);
        drop(calls.reserve(&reserved).unwrap());
        assert!(!calls.has_call_to(reserved.contract_id()));
        assert_eq!(calls.size(), size);
        calls.reserve(&reserved).unwrap().commit();
        assert!(calls.has_call_to(reserved.contract_id()));
        assert_eq!(calls.size(), size + reserved.get_size());

        let limit = config.external_calls_config.max_calls_per_chunk;
        for i in 2..limit {
            assert_eq!(calls.add(&call(i)), Ok(()));
        }
        assert!(!calls.has_room());
        let too_many = Err(InvalidExternalCalls::TooManyCalls { count: limit + 1, limit });
        assert_eq!(calls.add(&call(limit)), too_many);
        assert!(!calls.has_call_to(call(limit).contract_id()));

        // Before external calls the limits are zero, so there is never room.
        let config = RuntimeConfig::test_protocol_version(feature_version - 1);
        assert!(!ExternalCallsValidity::new(&config).has_room());
    }

    #[test]
    fn test_validated_envelope() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);

        let ecc = TransactionEnvelope::from(test_ecc());
        let validated =
            ValidatedTransactionEnvelope::new(&config, ecc.clone(), feature_version).unwrap();
        assert_matches!(validated, ValidatedTransactionEnvelope::Unsigned(_));
        assert_eq!(validated.get_hash(), ecc.get_hash());
        assert_eq!(validated.routing_account_id().as_str(), "wallet.near");
        // An invalid transaction is handed back unchanged.
        let (err, returned) =
            ValidatedTransactionEnvelope::new(&config, ecc.clone(), feature_version - 1)
                .unwrap_err();
        assert_eq!(err, InvalidTxError::InvalidTransactionVersion);
        assert_eq!(returned, ecc);

        for signed_tx in test_signed_txs() {
            let envelope = TransactionEnvelope::from(signed_tx.clone());
            let validated =
                ValidatedTransactionEnvelope::new(&config, envelope.clone(), feature_version)
                    .unwrap();
            assert_eq!(validated.get_hash(), envelope.get_hash());
            assert_eq!(validated.routing_account_id().as_str(), "alice.near");
            let ValidatedTransactionEnvelope::Signed(validated_tx) = validated else {
                panic!("expected a signed transaction");
            };
            assert_eq!(validated_tx.into_signed_tx(), signed_tx);
        }
    }

    /// The root of a chunk's transactions is computed over the validated ones, and has to be the
    /// root over the envelopes that go into the chunk.
    #[test]
    fn test_validated_envelope_serializes_as_the_envelope() {
        let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let config = RuntimeConfig::test_protocol_version(feature_version);
        let envelopes = test_signed_txs()
            .into_iter()
            .map(TransactionEnvelope::from)
            .chain([TransactionEnvelope::from(test_ecc())])
            .collect::<Vec<_>>();

        let validated = envelopes
            .iter()
            .map(|envelope| {
                ValidatedTransactionEnvelope::new(&config, envelope.clone(), feature_version)
                    .unwrap()
            })
            .collect::<Vec<_>>();

        for (envelope, validated) in envelopes.iter().zip(&validated) {
            assert_eq!(borsh::to_vec(validated).unwrap(), borsh::to_vec(envelope).unwrap());
        }
        assert_eq!(merklize(&validated), merklize(&envelopes));
        let back = validated.into_iter().map(ValidatedTransactionEnvelope::into_envelope);
        assert_eq!(back.collect::<Vec<_>>(), envelopes);
    }

    #[test]
    fn test_outcome_to_hashes() {
        let outcome = ExecutionOutcome {
            status: ExecutionStatus::SuccessValue(vec![123]),
            logs: vec!["123".to_string(), "321".to_string()],
            receipt_ids: vec![],
            gas_burnt: Gas::from_gas(123),
            compute_usage: Some(456),
            tokens_burnt: Balance::from_yoctonear(1234000),
            executor_id: "alice".parse().unwrap(),
            metadata: ExecutionMetadata::V1,
        };
        let id = CryptoHash([42u8; 32]);
        let outcome = ExecutionOutcomeWithId { id, outcome };
        assert_eq!(
            vec![
                id,
                "5JQs5ekQqKudMmYejuccbtEu1bzhQPXa92Zm4HdV64dQ".parse().unwrap(),
                hash("123".as_bytes()),
                hash("321".as_bytes()),
            ],
            outcome.to_hashes()
        );
    }

    /// Build a `SignedTransaction` carrying a single action and signed with
    /// `signer_key_type`. Used by the post-quantum gate tests below.
    fn signed_tx_with_action(signer_key_type: KeyType, action: Action) -> SignedTransaction {
        let signer_id: AccountId = "alice.near".parse().unwrap();
        let signer: Signer = InMemorySigner::from_random(signer_id.clone(), signer_key_type).into();
        let transaction = Transaction::V0(TransactionV0 {
            signer_id,
            public_key: signer.public_key(),
            nonce: 1,
            receiver_id: "bob.near".parse().unwrap(),
            block_hash: CryptoHash::default(),
            actions: vec![action],
        });
        let hash = transaction.get_hash_and_size().0;
        SignedTransaction::new(signer.sign(hash.as_ref()), transaction)
    }

    /// `Action::post_quantum_signatures_required` is `false` for actions
    /// that carry no key material and `false` for ed25519/secp256k1 actions.
    #[test]
    fn test_action_pq_required_classical_actions() {
        let ed = near_crypto::SecretKey::from_seed(KeyType::ED25519, "k").public_key();
        let cases: Vec<Action> = vec![
            Action::CreateAccount(CreateAccountAction {}),
            Action::DeployContract(DeployContractAction { code: vec![1, 2, 3] }),
            Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) }),
            Action::DeleteAccount(DeleteAccountAction {
                beneficiary_id: "bob.near".parse().unwrap(),
            }),
            Action::AddKey(Box::new(AddKeyAction {
                public_key: ed.clone(),
                access_key: AccessKey::full_access(),
            })),
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: ed.clone() })),
            Action::Stake(Box::new(StakeAction {
                public_key: ed,
                stake: Balance::from_yoctonear(1),
            })),
        ];
        for action in cases {
            assert!(
                !action.post_quantum_signatures_required(),
                "classical action wrongly flagged as PQ: {action:?}"
            );
        }
    }

    /// `Action::post_quantum_signatures_required` is `true` for every
    /// pubkey-carrying action variant when the pubkey is ML-DSA-65.
    #[test]
    fn test_action_pq_required_ml_dsa_actions() {
        let pq = near_crypto::SecretKey::from_seed(KeyType::MLDSA65, "k").public_key();
        let cases: Vec<Action> = vec![
            Action::AddKey(Box::new(AddKeyAction {
                public_key: pq.clone(),
                access_key: AccessKey::full_access(),
            })),
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: pq.clone() })),
            Action::Stake(Box::new(StakeAction {
                public_key: pq,
                stake: Balance::from_yoctonear(1),
            })),
        ];
        for action in cases {
            assert!(
                action.post_quantum_signatures_required(),
                "ML-DSA-65 action missed the PQ check: {action:?}"
            );
        }
    }

    /// A transaction signed with an ML-DSA-65 key is accepted by
    /// `check_valid_for_config`.
    #[test]
    fn test_check_valid_for_config_ml_dsa_signer_accepted() {
        let config = RuntimeConfig::test();
        let signed_tx =
            signed_tx_with_action(KeyType::MLDSA65, Action::CreateAccount(CreateAccountAction {}));

        signed_tx
            .check_valid_for_config(&config, PROTOCOL_VERSION)
            .expect("ML-DSA-65 signer accepted");
    }

    /// An outer ed25519 transaction whose only action is a `Delegate`
    /// wrapping an inner ML-DSA-65 signer + an inner `AddKey` of a third
    /// ML-DSA-65 pubkey is accepted by `check_valid_for_config`.
    #[test]
    fn test_check_valid_for_config_ml_dsa_in_delegate_accepted() {
        use crate::action::delegate::{DelegateAction, NonDelegateAction, SignedDelegateAction};

        let config = RuntimeConfig::test();

        // Inner signer (the meta-tx sender) uses ML-DSA-65.
        let inner_signer: Signer =
            InMemorySigner::from_random("carol.near".parse().unwrap(), KeyType::MLDSA65).into();
        // A *separate* ML-DSA-65 pubkey, target of an inner `AddKey`.
        let inner_target_pq =
            near_crypto::SecretKey::from_seed(KeyType::MLDSA65, "delegated-add-key").public_key();
        let inner_add_key = Action::AddKey(Box::new(AddKeyAction {
            public_key: inner_target_pq,
            access_key: AccessKey::full_access(),
        }));

        let delegate_action = DelegateAction {
            sender_id: "carol.near".parse().unwrap(),
            receiver_id: "bob.near".parse().unwrap(),
            actions: vec![NonDelegateAction::try_from(inner_add_key).unwrap()],
            nonce: 1,
            max_block_height: 1,
            public_key: inner_signer.public_key(),
        };
        let signed_delegate = SignedDelegateAction::sign(&inner_signer, delegate_action);

        // Outer transaction is signed with a classical ed25519 key.
        let signed_tx =
            signed_tx_with_action(KeyType::ED25519, Action::Delegate(Box::new(signed_delegate)));

        signed_tx
            .check_valid_for_config(&config, PROTOCOL_VERSION)
            .expect("transaction with nested ML-DSA-65 material accepted");
    }

    /// `wire_size` equals the full borsh length of the signed transaction
    /// (body + signature) and exceeds the body-only `get_size` by exactly the
    /// serialized signature length. For ed25519 that delta is tiny.
    #[test]
    fn test_wire_size_counts_signature() {
        let signed_tx = signed_tx_with_action(
            KeyType::ED25519,
            Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) }),
        );
        let full_len = borsh::to_vec(&signed_tx).unwrap().len() as u64;
        assert_eq!(signed_tx.wire_size(), full_len, "wire_size must equal full borsh length");
        let signature_len = borsh::object_length(&signed_tx.signature).unwrap() as u64;
        assert_eq!(signed_tx.wire_size(), signed_tx.get_size() + signature_len);
        assert!(signature_len < 100, "ed25519 signature unexpectedly large: {signature_len}");
    }

    /// The motivation for the change: an ML-DSA-65 signature is invisible to
    /// `get_size` but adds ~3.3 KiB that `wire_size` accounts for.
    #[test]
    fn test_wire_size_ml_dsa_signature_is_large() {
        let signed_tx = signed_tx_with_action(
            KeyType::MLDSA65,
            Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) }),
        );
        assert_eq!(signed_tx.wire_size(), borsh::to_vec(&signed_tx).unwrap().len() as u64);
        let hidden_by_get_size = signed_tx.wire_size() - signed_tx.get_size();
        assert!(
            hidden_by_get_size > 3000,
            "ML-DSA-65 signature should add >3 KiB beyond get_size, got {hidden_by_get_size}"
        );
    }

    /// `size_for_limits` returns the full wire size (body + signature).
    #[test]
    fn test_size_for_limits_wire_size() {
        let signed_tx = signed_tx_with_action(
            KeyType::MLDSA65,
            Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) }),
        );
        assert_eq!(signed_tx.size_for_limits(), signed_tx.wire_size());
        assert!(signed_tx.size_for_limits() > signed_tx.get_size());
    }

    fn key(seed: &str, key_type: KeyType) -> PublicKey {
        SecretKey::from_seed(key_type, seed).public_key()
    }

    fn state_init_for(keys: &[PublicKey]) -> UniversalStateInit {
        UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys: keys.iter().cloned().map(PublicKeyHandle::from).collect::<BTreeSet<_>>(),
        })
    }

    /// A transaction shaped as a self-signed bootstrap: addressed to the id its
    /// own state init derives to, and signed by one of that state init's keys.
    fn bootstrap_tx(
        state_init: &UniversalStateInit,
        signer: PublicKey,
        extra_actions: Vec<Action>,
    ) -> Transaction {
        let raw = state_init.to_raw();
        let account_id = derive_universal_account_id(&raw);
        let mut actions = vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: raw,
            deposit: Balance::ZERO,
        }))];
        actions.extend(extra_actions);
        Transaction::V0(TransactionV0 {
            signer_id: account_id.clone(),
            public_key: signer,
            nonce: 1,
            receiver_id: account_id,
            block_hash: CryptoHash::default(),
            actions,
        })
    }

    #[test]
    fn recognizes_a_self_signed_state_init() {
        let signer = key("uaid-a", KeyType::ED25519);
        let state_init = state_init_for(from_ref(&signer));
        let tx = bootstrap_tx(&state_init, signer, vec![]);

        let found = tx.state_init_bootstrap().expect("state init not found");
        assert_eq!(found.state_init, state_init.to_raw());
    }

    /// Batched actions do not change the claim: safety comes from the runtime's
    /// uninitialized-account guard, not from restricting the action list.
    #[test]
    fn extra_actions_do_not_disqualify_the_claim() {
        let signer = key("uaid-b", KeyType::ED25519);
        let state_init = state_init_for(from_ref(&signer));
        let tx = bootstrap_tx(
            &state_init,
            signer,
            vec![Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) })],
        );

        assert!(tx.is_state_init_bootstrap());
    }

    /// The signing key must be one the account id commits to. Without this, the
    /// state init bytes are public, so anyone could spend the account's balance.
    #[test]
    fn rejects_a_key_the_state_init_does_not_commit_to() {
        let committed = key("uaid-c", KeyType::ED25519);
        let outsider = key("uaid-outsider", KeyType::ED25519);
        let state_init = state_init_for(&[committed]);
        let tx = bootstrap_tx(&state_init, outsider, vec![]);

        assert!(!tx.is_state_init_bootstrap());
    }

    /// An ML-DSA-65 handle is a hash of the key, so a naive public-key
    /// comparison would never match for a post-quantum signer.
    #[test]
    fn matches_a_post_quantum_key_on_its_handle() {
        let signer = key("uaid-pq", KeyType::MLDSA65);
        let state_init = state_init_for(from_ref(&signer));
        let tx = bootstrap_tx(&state_init, signer, vec![]);

        assert!(tx.is_state_init_bootstrap());
    }

    /// The state init must derive to the account it is addressed to, otherwise
    /// the account id is not a commitment to anything in this transaction.
    #[test]
    fn rejects_a_state_init_for_another_account() {
        let signer = key("uaid-d", KeyType::ED25519);
        let ours = state_init_for(from_ref(&signer));
        let theirs = state_init_for(&[signer.clone(), key("uaid-e", KeyType::ED25519)]);

        // Addressed to our id, but carrying somebody else's state init.
        let account_id = derive_universal_account_id(&ours.to_raw());
        let tx = Transaction::V0(TransactionV0 {
            signer_id: account_id.clone(),
            public_key: signer,
            nonce: 1,
            receiver_id: account_id,
            block_hash: CryptoHash::default(),
            actions: vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: theirs.to_raw(),
                deposit: Balance::ZERO,
            }))],
        });

        assert!(!tx.is_state_init_bootstrap());
    }

    /// The account pays for itself, so the transaction must be addressed to the
    /// signer. A relayer-paid init is a different, already-supported flow.
    #[test]
    fn rejects_a_relayer_paid_state_init() {
        let signer = key("uaid-f", KeyType::ED25519);
        let state_init = state_init_for(from_ref(&signer));
        let mut tx = bootstrap_tx(&state_init, signer, vec![]);
        match &mut tx {
            Transaction::V0(tx) => tx.signer_id = "relayer.near".parse().unwrap(),
            Transaction::V1(tx) => tx.signer_id = "relayer.near".parse().unwrap(),
        }

        assert!(!tx.is_state_init_bootstrap());
    }

    /// A gas key is state the account does not have yet, so a bootstrap can
    /// never carry a nonce index.
    #[test]
    fn rejects_a_gas_key_nonce() {
        let signer = key("uaid-g", KeyType::ED25519);
        let state_init = state_init_for(from_ref(&signer));
        let raw = state_init.to_raw();
        let account_id = derive_universal_account_id(&raw);
        let tx = Transaction::V1(TransactionV1 {
            signer_id: account_id.clone(),
            public_key: signer,
            nonce: TransactionNonce::from_nonce_and_index(1, 0),
            receiver_id: account_id,
            block_hash: CryptoHash::default(),
            actions: vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: raw,
                deposit: Balance::ZERO,
            }))],
            nonce_mode: NonceMode::Monotonic,
        });

        assert!(!tx.is_state_init_bootstrap());
    }

    /// A state init nested in a `Delegate` is validated against the delegate's
    /// receiver and runs in a receipt of its own, so it must not authorize the
    /// outer transaction.
    #[test]
    fn does_not_look_inside_a_delegate_action() {
        use crate::action::delegate::{DelegateAction, NonDelegateAction, SignedDelegateAction};

        let signer = key("uaid-h", KeyType::ED25519);
        let state_init = state_init_for(from_ref(&signer));
        let raw = state_init.to_raw();
        let account_id = derive_universal_account_id(&raw);
        let inner = Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: raw,
            deposit: Balance::ZERO,
        }));
        let delegate = Action::Delegate(Box::new(SignedDelegateAction {
            delegate_action: DelegateAction {
                sender_id: account_id.clone(),
                receiver_id: account_id.clone(),
                actions: vec![NonDelegateAction::try_from(inner).unwrap()],
                nonce: 1,
                max_block_height: 1000,
                public_key: signer.clone(),
            },
            signature: Signature::empty(KeyType::ED25519),
        }));

        let tx = Transaction::V0(TransactionV0 {
            signer_id: account_id.clone(),
            public_key: signer,
            nonce: 1,
            receiver_id: account_id,
            block_hash: CryptoHash::default(),
            actions: vec![delegate],
        });

        assert!(!tx.is_state_init_bootstrap());
    }

    #[test]
    fn test_transaction_bounded_decode_matches_plain() {
        for tx in
            [Transaction::V0(create_transaction_v0()), Transaction::V1(create_transaction_v1())]
        {
            let bytes = borsh::to_vec(&tx).unwrap();
            assert_eq!(assert_bounded_decode_matches_plain::<Transaction>(&bytes).unwrap(), tx);
            assert_bounded_decode_matches_plain_on_corruptions::<Transaction>(&bytes);
        }
        for bytes in [vec![2, 5, 0, 0, 0, 0, 0, 0], vec![0, 0, 0, 0], vec![1, 0, 0, 0, 0]] {
            assert!(assert_bounded_decode_matches_plain::<Transaction>(&bytes).is_err());
        }
    }

    /// The ED25519 key and signature are inline, so only the ids and the action are on the heap.
    fn send_money_charge<T>() -> usize {
        size_of::<T>() + "alice.near".len() + "bob.near".len() + size_of::<Action>()
    }

    #[test]
    fn test_signed_transaction_bounded_charge() {
        for tx in test_signed_txs() {
            let bytes = borsh::to_vec(&tx).unwrap();
            let decoded = assert_bounded_charge::<SignedTransaction>(
                &bytes,
                send_money_charge::<SignedTransaction>(),
            );
            assert_eq!(decoded, tx);
            assert_eq!(decoded.get_size(), tx.get_size());
        }
    }

    #[test]
    fn test_ml_dsa_signed_transaction_bounded_charge() {
        let signer =
            InMemorySigner::from_seed("alice.near".parse().unwrap(), KeyType::MLDSA65, "alice");
        let tx = SignedTransaction::send_money(
            1,
            "alice.near".parse().unwrap(),
            "bob.near".parse().unwrap(),
            &signer,
            Balance::from_yoctonear(1),
            CryptoHash::default(),
        );
        let bytes = borsh::to_vec(&tx).unwrap();
        let expected = send_money_charge::<SignedTransaction>()
            + ML_DSA_65_PUBLIC_KEY_LENGTH
            + ML_DSA_65_SIGNATURE_LENGTH;
        let decoded = assert_bounded_charge::<SignedTransaction>(&bytes, expected);
        assert_eq!(decoded, tx);
    }

    #[test]
    fn test_ecc_bounded_decode_matches_plain() {
        for ecc in [test_ecc(), test_ecc_with_state_init()] {
            let bytes = borsh::to_vec(&ecc).unwrap();
            assert_bounded_decode_matches_plain_on_corruptions::<EccTransaction>(&bytes);
        }
    }

    fn ecc_charge<T>(ecc: &EccTransaction) -> usize {
        let state_init_len = ecc.state_init().map_or(0, |state_init| state_init.0.len());
        size_of::<T>() + ecc.contract_id().len() + ecc.payload().len() + state_init_len
    }

    #[test]
    fn test_ecc_bounded_charges_kept_parts() {
        for ecc in [test_ecc(), test_ecc_with_state_init()] {
            let bytes = borsh::to_vec(&ecc).unwrap();
            let decoded =
                assert_bounded_charge::<EccTransaction>(&bytes, ecc_charge::<EccTransaction>(&ecc));
            assert_eq!(decoded.contract_id(), ecc.contract_id());
            assert_eq!(decoded.payload(), ecc.payload());
            assert_eq!(decoded.state_init(), ecc.state_init());
            assert_eq!(decoded.get_size(), ecc.get_size());
            assert_eq!(decoded.hash(), ecc.hash());
            assert_eq!(decoded.hash_without_state_init(), ecc.hash_without_state_init());
        }
    }

    #[test]
    fn test_envelope_bounded_decode_matches_plain() {
        let mut envelopes: Vec<(TransactionEnvelope, usize)> = test_signed_txs()
            .into_iter()
            .map(|tx| (tx.into(), send_money_charge::<TransactionEnvelope>()))
            .collect();
        let ecc = test_ecc();
        envelopes.push((ecc.clone().into(), ecc_charge::<TransactionEnvelope>(&ecc)));
        for (envelope, charge) in envelopes {
            let bytes = borsh::to_vec(&envelope).unwrap();
            assert_bounded_decode_matches_plain_on_corruptions::<TransactionEnvelope>(&bytes);
            assert_eq!(assert_bounded_charge::<TransactionEnvelope>(&bytes, charge), envelope);
        }
    }
}
