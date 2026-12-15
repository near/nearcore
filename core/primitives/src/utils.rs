#[cfg(feature = "clock")]
use crate::block::BlockHeader;
use crate::hash::{CryptoHash, hash};
use crate::sharding::ChunkHash;
use crate::transaction::TransactionEnvelope;
use crate::types::{ChunkExecutionResultHash, ShardId};
use crate::universal_state_init::RawStateInit;
use chrono;
use chrono::DateTime;
use near_crypto::{ED25519PublicKey, Secp256K1PublicKey};
use near_primitives_core::account::id::AccountId;
use near_primitives_core::deterministic_account_id::DeterministicAccountStateInit;
use near_primitives_core::types::BlockHeight;
use near_primitives_core::universal_account_id::encode_universal_account_id;
use serde;
use std::collections::HashSet;
use std::convert::AsRef;
use std::fmt;
use std::mem::size_of;
use std::ops::Deref;

pub mod compression;
pub mod io;
pub mod min_heap;

/// Number of nano seconds in a second.
const NS_IN_SECOND: u64 = 1_000_000_000;

/// A data structure for tagging data as already being validated to prevent
/// redundant work.
///
/// # Example
///
/// ```ignore
/// struct Foo;
/// struct Error;
///
/// /// Performs expensive validation of `foo`.
/// fn validate_foo(foo: &Foo) -> Result<bool, Error>;
///
/// fn do_stuff(foo: Foo) {
///     let foo = MaybeValidated::from(foo);
///     do_stuff_with_foo(&foo);
///     if foo.validate_with(validate_foo) {
///         println!("^_^");
///     }
/// }
///
/// fn do_stuff_with_foo(foo: &MaybeValidated<Foo) {
///     // …
///     if maybe_do_something && foo.validate_with(validate_foo) {
///         println!("@_@");
///     }
///     // …
/// }
/// ```
#[derive(Clone)]
pub struct MaybeValidated<T> {
    validated: std::cell::Cell<bool>,
    payload: T,
}

impl<T> MaybeValidated<T> {
    /// Creates new MaybeValidated object marking payload as validated.  No
    /// verification is performed; it’s caller’s responsibility to make sure the
    /// payload has indeed been validated.
    ///
    /// # Example
    ///
    /// ```
    /// use near_primitives::utils::MaybeValidated;
    ///
    /// let value = MaybeValidated::from_validated(42);
    /// assert!(value.is_validated());
    /// assert_eq!(Ok(true), value.validate_with::<(), _>(|_| panic!()));
    /// ```
    pub fn from_validated(payload: T) -> Self {
        Self { validated: std::cell::Cell::new(true), payload }
    }

    /// Validates payload with given `validator` function and returns result of
    /// the validation.  If payload has already been validated returns
    /// `Ok(true)`.  Note that this method changes the internal validated flag
    /// so it’s probably incorrect to call it with different `validator`
    /// functions.
    ///
    /// # Example
    ///
    /// ```
    /// use near_primitives::utils::MaybeValidated;
    ///
    /// let value = MaybeValidated::from(42);
    /// assert_eq!(Err(()), value.validate_with(|_| Err(())));
    /// assert_eq!(Ok(false), value.validate_with::<(), _>(|v| Ok(*v == 24)));
    /// assert!(!value.is_validated());
    /// assert_eq!(Ok(true), value.validate_with::<(), _>(|v| Ok(*v == 42)));
    /// assert!(value.is_validated());
    /// assert_eq!(Ok(true), value.validate_with::<(), _>(|_| panic!()));
    /// ```
    pub fn validate_with<E, F: FnOnce(&T) -> Result<bool, E>>(
        &self,
        validator: F,
    ) -> Result<bool, E> {
        if self.validated.get() {
            Ok(true)
        } else {
            let res = validator(&self.payload);
            self.validated.set(*res.as_ref().unwrap_or(&false));
            res
        }
    }

    /// Applies function to the payload (whether it’s been validated or not) and
    /// returns new object with result of the function as payload.  Validated
    /// state is not changed.
    ///
    /// # Example
    ///
    /// ```
    /// use near_primitives::utils::MaybeValidated;
    ///
    /// let value = MaybeValidated::from(42);
    /// assert_eq!("42", value.map(|v| v.to_string()).into_inner());
    /// ```
    pub fn map<U, F: FnOnce(T) -> U>(self, validator: F) -> MaybeValidated<U> {
        MaybeValidated { validated: self.validated, payload: validator(self.payload) }
    }

    /// Returns a new object storing reference to this object’s payload.  Note
    /// that the two objects do not share the validated state so calling
    /// `validate_with` on one of them does not affect the other.
    ///
    /// # Example
    ///
    /// ```
    /// use near_primitives::utils::MaybeValidated;
    ///
    /// let value = MaybeValidated::from(42);
    /// let value_as_ref = value.as_ref();
    /// assert_eq!(Ok(true), value_as_ref.validate_with::<(), _>(|&&v| Ok(v == 42)));
    /// assert!(value_as_ref.is_validated());
    /// assert!(!value.is_validated());
    /// ```
    pub fn as_ref(&self) -> MaybeValidated<&T> {
        MaybeValidated { validated: self.validated.clone(), payload: &self.payload }
    }

    /// Returns whether the payload has been validated.
    pub fn is_validated(&self) -> bool {
        self.validated.get()
    }

    /// Extracts the payload whether or not it’s been validated.
    pub fn into_inner(self) -> T {
        self.payload
    }

    /// Returns a reference to the payload
    pub fn get_inner(&self) -> &T {
        &self.payload
    }
}

impl<T> From<T> for MaybeValidated<T> {
    /// Creates new MaybeValidated object marking payload as not validated.
    fn from(payload: T) -> Self {
        Self { validated: std::cell::Cell::new(false), payload }
    }
}

impl<T: Sized> Deref for MaybeValidated<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.payload
    }
}

pub fn get_block_shard_id(block_hash: &CryptoHash, shard_id: ShardId) -> Vec<u8> {
    let mut res = Vec::with_capacity(40);
    res.extend_from_slice(block_hash.as_ref());
    res.extend_from_slice(&shard_id.to_le_bytes());
    res
}

pub fn get_witnesses_key(block_hash: &CryptoHash, shard_id: ShardId) -> Vec<u8> {
    get_block_shard_id(block_hash, shard_id)
}

pub fn get_contract_accesses_key(block_hash: &CryptoHash, shard_id: ShardId) -> Vec<u8> {
    get_block_shard_id(block_hash, shard_id)
}

pub fn get_receipt_proof_key(
    block_hash: &CryptoHash,
    from_shard_id: ShardId,
    to_shard_id: ShardId,
) -> Vec<u8> {
    const BYTES_LEN: usize = size_of::<CryptoHash>() + size_of::<ShardId>() + size_of::<ShardId>();
    let mut res = Vec::with_capacity(BYTES_LEN);
    res.extend_from_slice(block_hash.as_ref());
    res.extend_from_slice(&to_shard_id.to_le_bytes());
    res.extend_from_slice(&from_shard_id.to_le_bytes());
    res
}

pub fn get_receipt_proof_target_shard_prefix(
    block_hash: &CryptoHash,
    to_shard_id: ShardId,
) -> Vec<u8> {
    const BYTES_LEN: usize = size_of::<CryptoHash>() + size_of::<ShardId>();
    let mut res = Vec::with_capacity(BYTES_LEN);
    res.extend_from_slice(block_hash.as_ref());
    res.extend_from_slice(&to_shard_id.to_le_bytes());
    res
}

pub fn get_endorsements_key_prefix(block_hash: &CryptoHash, shard_id: ShardId) -> Vec<u8> {
    get_block_shard_id(block_hash, shard_id)
}

pub fn get_endorsements_key(
    block_hash: &CryptoHash,
    shard_id: ShardId,
    account_id: &AccountId,
) -> Vec<u8> {
    let account_id = account_id.as_bytes();
    let length: usize = size_of::<CryptoHash>() + size_of::<ShardId>() + account_id.len();
    let mut res = Vec::with_capacity(length);
    res.extend_from_slice(block_hash.as_ref());
    res.extend_from_slice(&shard_id.to_le_bytes());
    res.extend_from_slice(account_id);
    res
}

pub fn get_execution_results_key(block_hash: &CryptoHash, shard_id: ShardId) -> Vec<u8> {
    get_block_shard_id(block_hash, shard_id)
}

pub fn get_spice_invalid_chunk_key(height_created: BlockHeight, chunk_hash: &ChunkHash) -> Vec<u8> {
    const BYTES_LEN: usize = size_of::<BlockHeight>() + size_of::<CryptoHash>();
    let mut res = Vec::with_capacity(BYTES_LEN);
    res.extend_from_slice(&index_to_bytes(height_created));
    res.extend_from_slice(chunk_hash.as_ref());
    res
}

pub fn get_spice_invalid_chunk_key_prefix(height_created: BlockHeight) -> Vec<u8> {
    index_to_bytes(height_created).to_vec()
}

pub fn get_spice_invalid_chunk_key_rev(key: &[u8]) -> Option<(BlockHeight, ChunkHash)> {
    const HEIGHT_LEN: usize = size_of::<BlockHeight>();
    if key.len() != HEIGHT_LEN + size_of::<CryptoHash>() {
        return None;
    }
    let (height_bytes, chunk_hash_bytes) = key.split_at(HEIGHT_LEN);
    let height_created = BlockHeight::from_le_bytes(height_bytes.try_into().ok()?);
    Some((height_created, ChunkHash(CryptoHash::try_from(chunk_hash_bytes).ok()?)))
}

pub fn get_uncertified_execution_results_key(hash: &ChunkExecutionResultHash) -> Vec<u8> {
    hash.0.as_ref().to_vec()
}

pub fn get_block_shard_id_rev(
    key: &[u8],
) -> Result<(CryptoHash, ShardId), Box<dyn std::error::Error + Send + Sync>> {
    if key.len() != 40 {
        return Err(
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "Invalid key length").into()
        );
    }
    let (block_hash_bytes, shard_id_bytes) = key.split_at(32);
    let block_hash = CryptoHash::try_from(block_hash_bytes)?;
    let shard_id = ShardId::from_le_bytes(shard_id_bytes.try_into()?);
    Ok((block_hash, shard_id))
}

pub fn get_outcome_id_block_hash(outcome_id: &CryptoHash, block_hash: &CryptoHash) -> Vec<u8> {
    let mut res = Vec::with_capacity(64);
    res.extend_from_slice(outcome_id.as_ref());
    res.extend_from_slice(block_hash.as_ref());
    res
}

pub fn get_outcome_id_block_hash_rev(key: &[u8]) -> std::io::Result<(CryptoHash, CryptoHash)> {
    if key.len() != 64 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Invalid key length"));
    }
    let outcome_id = CryptoHash::try_from(&key[..32]).unwrap();
    let block_hash = CryptoHash::try_from(&key[32..]).unwrap();
    Ok((outcome_id, block_hash))
}

/// Creates a new Receipt ID based on original transaction hash.
pub fn create_receipt_id_from_transaction(
    tx_hash: &CryptoHash,
    block_height: BlockHeight,
) -> CryptoHash {
    create_hash_index(tx_hash, block_height, 0)
}

/// Creates the id of an external call's outcome, from the height of its block and the call's hash
/// computed with no state init. The same call included in two blocks gets two ids.
///
/// Built like a transaction's receipt id but without the receipt index, so the input is shorter
/// than that of any id from `create_hash_index` and the two can't collide.
pub fn create_ecc_outcome_id(
    hash_without_state_init: &CryptoHash,
    block_height: BlockHeight,
) -> CryptoHash {
    const BYTES_LEN: usize = size_of::<CryptoHash>() + size_of::<BlockHeight>();
    let mut bytes: Vec<u8> = Vec::with_capacity(BYTES_LEN);
    bytes.extend_from_slice(hash_without_state_init.as_ref());
    bytes.extend_from_slice(block_height.to_le_bytes().as_ref());
    hash(&bytes)
}

/// The outcome id of each of the chunk's `transactions`, in the block at `height`. An external call
/// with no outcome in `outcome_ids` gets `None`.
pub fn chunk_transaction_outcome_ids(
    transactions: &[TransactionEnvelope],
    height: BlockHeight,
    outcome_ids: impl IntoIterator<Item = CryptoHash>,
) -> Vec<Option<CryptoHash>> {
    // A malicious producer can include the same call twice. Both copies get the same unique id,
    // but only the first has an outcome, so an id is taken out of the set once it is used.
    let mut call_outcome_ids: HashSet<CryptoHash> = outcome_ids.into_iter().collect();
    let mut ids = Vec::with_capacity(transactions.len());
    for tx in transactions {
        let id = match tx.as_unsigned() {
            None => Some(tx.get_hash()),
            Some(call) => {
                let unique_id = create_ecc_outcome_id(call.hash_without_state_init(), height);
                call_outcome_ids.remove(&unique_id).then_some(unique_id)
            }
        };
        ids.push(id);
    }
    ids
}

/// Creates a new Receipt ID based on original receipt id.
pub fn create_receipt_id_from_receipt_id(
    receipt_id: &CryptoHash,
    block_height: BlockHeight,
    receipt_index: usize,
) -> CryptoHash {
    create_hash_index(receipt_id, block_height, receipt_index as u64)
}

/// Creates a new action_hash based on original receipt id.
pub fn create_action_hash_from_receipt_id(
    receipt_id: &CryptoHash,
    block_height: BlockHeight,
    action_index: usize,
) -> CryptoHash {
    // Action hash uses the same input as a new receipt ID, so to avoid hash conflicts we use the
    // salt starting from the `u64` going backward.
    let salt = u64::MAX.wrapping_sub(action_index as u64);
    create_hash_index(receipt_id, block_height, salt)
}

/// Creates a new Receipt ID based on original action hash.
pub fn create_receipt_id_from_action_hash(
    action_hash: &CryptoHash,
    block_height: BlockHeight,
    receipt_index: u64,
) -> CryptoHash {
    create_hash_index(action_hash, block_height, receipt_index)
}

/// Creates a unique random seed to be provided to `VMContext` from a given
/// `action_hash` and a given `random_seed`.
pub fn create_random_seed(action_hash: CryptoHash, random_seed: CryptoHash) -> Vec<u8> {
    // Generates random seed from random_seed and action_hash.
    // Since every action hash is unique, the seed will be unique per receipt and even
    // per action within a receipt.
    const BYTES_LEN: usize = size_of::<CryptoHash>() + size_of::<CryptoHash>();
    let mut bytes: Vec<u8> = Vec::with_capacity(BYTES_LEN);
    bytes.extend_from_slice(action_hash.as_ref());
    bytes.extend_from_slice(random_seed.as_ref());
    let res = hash(&bytes);
    res.as_ref().to_vec()
}

/// Creates unique CryptoHash IDs for receipts, actions, etc. so that receipts
/// and their outcomes can be queried from RPC nodes.
/// Note that hash of receipt doesn't guarantee uniqueness, so all the hashes
/// in the tree of receipts are based on original transaction hash, which is
/// unique.
/// Block height is used to guarantee unique across forks. Ideally we should
/// use block hash, but for optimistic blocks it's not available yet.
fn create_hash_index(base: &CryptoHash, block_height: BlockHeight, salt: u64) -> CryptoHash {
    const BYTES_LEN: usize = size_of::<CryptoHash>() + size_of::<CryptoHash>() + size_of::<u64>();
    let mut bytes: Vec<u8> = Vec::with_capacity(BYTES_LEN);
    bytes.extend_from_slice(base.as_ref());
    bytes.extend_from_slice(block_height.to_le_bytes().as_ref());
    bytes.extend(index_to_bytes(salt));
    hash(&bytes)
}

pub fn index_to_bytes(index: u64) -> [u8; 8] {
    index.to_le_bytes()
}

/// A wrapper around Option<T> that provides native Display trait.
/// Simplifies propagating automatic Display trait on parent structs.
pub struct DisplayOption<T>(pub Option<T>);

impl<T: fmt::Display> fmt::Display for DisplayOption<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(ref v) => write!(f, "Some({})", v),
            None => write!(f, "None"),
        }
    }
}

impl<T> DisplayOption<T> {
    pub fn into(self) -> Option<T> {
        self.0
    }
}

impl<T> AsRef<Option<T>> for DisplayOption<T> {
    fn as_ref(&self) -> &Option<T> {
        &self.0
    }
}

impl<T: fmt::Display> From<Option<T>> for DisplayOption<T> {
    fn from(o: Option<T>) -> Self {
        DisplayOption(o)
    }
}

/// Macro to either return value if the result is Ok, or exit function logging error.
#[macro_export]
macro_rules! unwrap_or_return {
    ($obj: expr, $ret: expr) => {
        match $obj {
            Ok(value) => value,
            Err(err) => {
                tracing::error!(target: "near", ?err, "unwrap error");
                return $ret;
            }
        }
    };
    ($obj: expr) => {
        match $obj {
            Ok(value) => value,
            Err(err) => {
                tracing::error!(target: "near", ?err, "unwrap error");
                return;
            }
        }
    };
}

/// Adds the `init_bounded` that the bounded borsh derive calls in place of `init`. It charges
/// nothing. Charges count only the memory the decoded value keeps, not peak memory, and the
/// buffers `init` allocates are dropped before it returns.
macro_rules! impl_init_bounded {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl $ty {
                fn init_bounded(&mut self, _budget: &mut ::borsh::Budget) -> ::borsh::io::Result<()> {
                    self.init();
                    Ok(())
                }
            }
        )+
    };
}
pub(crate) use impl_init_bounded;

/// Converts timestamp in ns into DateTime UTC time.
pub fn from_timestamp(timestamp: u64) -> DateTime<chrono::Utc> {
    // cspell:ignore nsecs
    let secs = (timestamp / NS_IN_SECOND) as i64;
    let nsecs = (timestamp % NS_IN_SECOND) as u32;
    DateTime::from_timestamp(secs, nsecs).unwrap()
}

/// Converts DateTime UTC time into timestamp in ns.
pub fn to_timestamp(time: DateTime<chrono::Utc>) -> u64 {
    // The unwrap will be safe for all dates between 1678 and 2261.
    time.timestamp_nanos_opt().unwrap() as u64
}

/// Generate random string of given length
#[cfg(feature = "rand")]
pub fn generate_random_string(len: usize) -> String {
    use rand::distributions::Alphanumeric;
    use rand::{Rng, thread_rng};

    let bytes = thread_rng().sample_iter(&Alphanumeric).take(len).collect();
    String::from_utf8(bytes).unwrap()
}

pub struct Serializable<'a, T>(&'a T);

impl<'a, T> fmt::Display for Serializable<'a, T>
where
    T: serde::Serialize,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", serde_json::to_string(&self.0).unwrap())
    }
}

/// Wrap an object that implements Serialize into another object
/// that implements Display. When used display in this object
/// it shows its json representation. It is used to display complex
/// objects using tracing.
///
/// tracing::debug!(target: "diagnostic", value=%ser(&object));
pub fn ser<T>(object: &T) -> Serializable<'_, T>
where
    T: serde::Serialize,
{
    Serializable(object)
}

/// Returns hex-encoded copy of the public key.
/// This is a NEAR-implicit account ID which can be controlled by the corresponding ED25519 private key.
pub fn derive_near_implicit_account_id(public_key: &ED25519PublicKey) -> AccountId {
    hex::encode(public_key).parse().unwrap()
}

/// Returns '0x' + keccak256(public_key)[12:32].hex().
/// This is an ETH-implicit account ID which can be controlled by the corresponding Secp256K1 private key.
pub fn derive_eth_implicit_account_id(public_key: &Secp256K1PublicKey) -> AccountId {
    use sha3::Digest;
    let pk_hash = sha3::Keccak256::digest(&public_key);
    format!("0x{}", hex::encode(&pk_hash[12..32])).parse().unwrap()
}

/// Returns a NEP-616 compliant deterministic account id.
/// This is a NEAR-implicit account ID which is fully defined by its initial state.
pub fn derive_near_deterministic_account_id(
    state_init: &DeterministicAccountStateInit,
) -> AccountId {
    use sha3::Digest;
    let mut hasher = sha3::Keccak256::new();
    borsh::to_writer(&mut hasher, state_init).expect("borsh must not fail");
    let hash: [u8; 32] = hasher.finalize().into();
    format!("0s{}", hex::encode(&hash[12..32])).parse().unwrap()
}

// cspell:words UAID
/// Returns the `0u` universal account ID defined by `state_init`: SHA3-256
/// (FIPS-202) over exactly those bytes, encoded with the UAID address codec.
///
/// **Note:** This function deliberately does not take `UniversalStateInit`, but
/// `RawStateInit`, because the account ID is committed to the exact bytes. It does
/// not check them: from `CanonicalUniversalStateInit` on only the canonical encoding
/// is accepted (see `UniversalStateInit::from_raw_strict`), so a non-canonical encoding can
/// derive an ID but can never create the account.
pub fn derive_universal_account_id(state_init: &RawStateInit) -> AccountId {
    use sha3::Digest;
    let hash = sha3::Sha3_256::digest(&state_init.0).into();
    encode_universal_account_id(&hash)
}

/// Returns the block metadata used to create an optimistic block.
#[cfg(feature = "clock")]
pub fn get_block_metadata(
    prev_block_header: &BlockHeader,
    signer: &crate::validator_signer::ValidatorSigner,
    now: u64,
    sandbox_delta_time: Option<near_time::Duration>,
) -> (u64, near_crypto::vrf::Value, near_crypto::vrf::Proof, CryptoHash) {
    #[cfg(feature = "sandbox")]
    let now = now + sandbox_delta_time.unwrap().whole_nanoseconds() as u64;
    #[cfg(not(feature = "sandbox"))]
    debug_assert!(sandbox_delta_time.is_none());
    let time = if now <= prev_block_header.raw_timestamp() {
        prev_block_header.raw_timestamp() + 1
    } else {
        now
    };

    let (vrf_value, vrf_proof) =
        signer.compute_vrf_with_proof(prev_block_header.random_value().as_ref());
    let random_value = hash(vrf_value.0.as_ref());
    (time, vrf_value, vrf_proof, random_value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction::{EccTransaction, SignedTransaction};
    use crate::universal_state_init::RawStateInit;
    use near_crypto::{KeyType, PublicKey};

    /// A call repeated in a chunk gets its id once, under the one outcome apply gave it, a call with
    /// no outcome gets none, and a signed transaction gets its hash.
    #[test]
    fn test_chunk_transaction_outcome_ids() {
        let height = 7;
        let call = EccTransaction::new("wallet.near".parse().unwrap(), vec![1]);
        let skipped = EccTransaction::new("wallet.near".parse().unwrap(), vec![2]);
        let signed = SignedTransaction::empty(CryptoHash::default());
        let unique_id = create_ecc_outcome_id(call.hash(), height);
        let transactions: Vec<TransactionEnvelope> =
            vec![call.clone().into(), signed.clone().into(), call.into(), skipped.into()];

        let ids = chunk_transaction_outcome_ids(&transactions, height, [unique_id]);
        assert_eq!(ids, vec![Some(unique_id), Some(signed.get_hash()), None, None]);
    }

    /// A copy of a call with its state init and a copy without share one id, which only the
    /// first gets.
    #[test]
    fn test_chunk_transaction_outcome_ids_with_state_init() {
        let height = 7;
        let without = EccTransaction::new("wallet.near".parse().unwrap(), vec![1]);
        let with = EccTransaction::new_with_state_init(
            without.contract_id().clone(),
            without.payload().to_vec(),
            Some(RawStateInit(vec![2])),
        );
        let unique_id = create_ecc_outcome_id(without.hash(), height);
        let transactions: Vec<TransactionEnvelope> = vec![with.into(), without.into()];

        let ids = chunk_transaction_outcome_ids(&transactions, height, [unique_id]);
        assert_eq!(ids, vec![Some(unique_id), None]);
    }

    /// A copy's unique id is the hash of the call's bytes without its state init, starting with
    /// the escape byte and the version, then the including block's height as u64 little endian.
    #[test]
    fn test_ecc_outcome_id_of_a_call() {
        let height: BlockHeight = 7;
        let state_init = Some(RawStateInit(vec![9]));
        let call = EccTransaction::new_with_state_init(
            "wallet.near".parse().unwrap(),
            vec![1, 2],
            state_init,
        );
        let mut call_bytes = vec![0xFF, 0x00];
        call_bytes.extend_from_slice(&11u32.to_le_bytes());
        call_bytes.extend_from_slice(b"wallet.near");
        call_bytes.extend_from_slice(&2u32.to_le_bytes());
        call_bytes.extend_from_slice(&[1, 2]);
        // No state init.
        call_bytes.push(0);
        let mut id_bytes = hash(&call_bytes).as_ref().to_vec();
        id_bytes.extend_from_slice(&height.to_le_bytes());

        let id = create_ecc_outcome_id(call.hash_without_state_init(), height);
        assert_eq!(id, hash(&id_bytes));
        assert_ne!(call.hash(), call.hash_without_state_init());
    }

    #[test]
    fn test_ecc_outcome_id() {
        let ecc_hash = hash(b"ecc");
        let id = create_ecc_outcome_id(&ecc_hash, 7);
        assert_ne!(id, ecc_hash);
        assert_ne!(id, create_receipt_id_from_transaction(&ecc_hash, 7));
        assert_ne!(id, create_ecc_outcome_id(&ecc_hash, 8));
        assert_ne!(id, create_ecc_outcome_id(&hash(b"other"), 7));
    }

    #[test]
    fn test_derive_near_implicit_account_id() {
        let public_key = PublicKey::from_seed(KeyType::ED25519, "test");
        let expected: AccountId =
            "bb4dc639b212e075a751685b26bdcea5920a504181ff2910e8549742127092a0".parse().unwrap();
        let account_id = derive_near_implicit_account_id(public_key.unwrap_as_ed25519());
        assert_eq!(account_id, expected);
    }

    #[test]
    fn test_derive_eth_implicit_account_id() {
        let public_key = PublicKey::from_seed(KeyType::SECP256K1, "test");
        let expected: AccountId = "0x96791e923f8cf697ad9c3290f2c9059f0231b24c".parse().unwrap();
        let account_id = derive_eth_implicit_account_id(public_key.unwrap_as_secp256k1());
        assert_eq!(account_id, expected);
    }

    #[test]
    fn test_derive_universal_account_id() {
        use crate::universal_state_init::{UniversalStateInit, UniversalStateInitV1};
        use near_crypto::{MlDsa65PublicKeyHandle, PublicKeyHandle};
        use near_primitives_core::global_contract::GlobalContractIdentifier;
        use std::collections::{BTreeMap, BTreeSet};

        let key_only = UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys: BTreeSet::from([PublicKeyHandle::MlDsa65(MlDsa65PublicKeyHandle(
                [0x11; 32],
            ))]),
        });
        let contract = UniversalStateInit::V1(UniversalStateInitV1 {
            code: Some(GlobalContractIdentifier::CodeHash(CryptoHash([0x22; 32]))),
            data: BTreeMap::from([(b"key".to_vec(), b"value".to_vec())]),
            access_keys: BTreeSet::new(),
        });

        // Canonical known-answer vectors. Keep stable: they seed the NEP, and
        // `test_universal_state_init_to_account_id_matches_receiver_check` pins the
        // `universal_state_init_to_account_id` host function against the first of
        // them, so what a contract derives on-chain is what this function derives.
        for (state_init, expected) in [
            (&key_only, "0ux8te7g99f9kqzdtp9h4qnwt9aczpgayymmtbdc50w199rcw3at1g"), // cspell:disable-line
            (&contract, "0uzvdgbyea2rd8ywx0kw3cg4vc0ez1x5fc2gyks4fdz9ae0xxvzan0"), // cspell:disable-line
        ] {
            let raw = state_init.to_raw();
            let id = derive_universal_account_id(&raw);
            assert_eq!(id.as_str(), expected);
            // The producer-side shorthand agrees with hashing the bytes it wrote.
            assert_eq!(state_init.derive_account_id(), id);
        }
    }

    /// The derivation commits to the bytes it is given, and nothing re-serializes a
    /// decoded value to derive one. From `CanonicalUniversalStateInit` on, non-canonical
    /// bytes are rejected before they get here (see `UniversalStateInit::from_raw_strict`), but
    /// the hash itself is blind.
    #[test]
    fn test_derive_universal_account_id_is_over_raw_bytes() {
        use crate::universal_state_init::{RawStateInit, UniversalStateInit};
        use borsh::BorshDeserialize;

        // V1, code: None, data {"b": "", "a": ""} written out of order, no keys.
        // Borsh accepts it and re-sorts on decode, so the typed form's own encoding
        // differs from this one.
        let mut bytes = vec![0u8, 0u8];
        bytes.extend_from_slice(&2u32.to_le_bytes());
        for key in [b'b', b'a'] {
            bytes.extend_from_slice(&1u32.to_le_bytes());
            bytes.push(key);
            bytes.extend_from_slice(&0u32.to_le_bytes());
        }
        bytes.extend_from_slice(&0u32.to_le_bytes());
        let raw = RawStateInit(bytes);

        let decoded = UniversalStateInit::try_from_slice(&raw.0).unwrap();
        assert_ne!(decoded.to_raw().0, raw.0, "fixture must be non-canonical");
        assert_ne!(
            derive_universal_account_id(&raw),
            decoded.derive_account_id(),
            "the id must follow the bytes supplied, not their re-encoding"
        );
    }

    #[test]
    fn test_create_hash_index() {
        // cspell:ignore atata
        let base = hash(b"atata");
        let other_base = hash(b"banana");
        let block_height: BlockHeight = 123_456_789;
        let other_block_height: BlockHeight = 123_123_123;
        let salt = 3;

        // Check that the hash changes if base hash changes
        assert_ne!(
            create_hash_index(&base, block_height, salt),
            create_hash_index(&other_base, block_height, salt)
        );

        // Check that the hash changes if block height changes
        assert_ne!(
            create_hash_index(&base, block_height, salt),
            create_hash_index(&base, other_block_height, salt)
        );

        // Check that the hash changes if salt changes
        assert_ne!(
            create_hash_index(&base, block_height, salt),
            create_hash_index(&base, block_height, salt + 1)
        );
    }
}
