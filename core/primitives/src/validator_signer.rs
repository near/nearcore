use crate::types::AccountId;
use near_crypto::{InMemorySigner, KeyType, MlDsa65PublicKeyHandle, PublicKey, Signature, Signer};
use std::fmt::{self, Debug};
use std::path::Path;
use std::sync::Arc;

/// Enum for validator signer, that holds validator id and key used for signing data.
#[derive(Clone, Debug, PartialEq)]
pub enum ValidatorSigner {
    /// Dummy validator signer, does not hold a key. Use for tests only!
    Empty(EmptyValidatorSigner),
    /// Default validator signer that holds data in memory.
    InMemory(InMemoryValidatorSigner),
}

/// Validator signer that is used to sign blocks and approvals.
impl ValidatorSigner {
    /// Account id of the given validator.
    pub fn validator_id(&self) -> &AccountId {
        match self {
            ValidatorSigner::Empty(signer) => signer.validator_id(),
            ValidatorSigner::InMemory(signer) => signer.validator_id(),
        }
    }

    /// Public key that identifies this validator.
    pub fn public_key(&self) -> PublicKey {
        match self {
            ValidatorSigner::Empty(signer) => signer.public_key(),
            ValidatorSigner::InMemory(signer) => signer.public_key(),
        }
    }

    pub fn sign_bytes(&self, data: &[u8]) -> Signature {
        match self {
            ValidatorSigner::Empty(signer) => signer.noop_signature(),
            ValidatorSigner::InMemory(signer) => signer.sign_bytes(data),
        }
    }

    /// ML-DSA-65 public key of the validator, if the signer holds one. It is separate from
    /// [`Self::public_key`], which stays the key for consensus messages and the VRF.
    pub fn pq_public_key(&self) -> Option<PublicKey> {
        match self {
            ValidatorSigner::Empty(_) => None,
            ValidatorSigner::InMemory(signer) => signer.pq_public_key(),
        }
    }

    /// Hash of [`Self::pq_public_key`], the form in which the chain stores it.
    pub fn pq_key_hash(&self) -> Option<MlDsa65PublicKeyHandle> {
        match self {
            ValidatorSigner::Empty(_) => None,
            ValidatorSigner::InMemory(signer) => signer.pq_key_hash(),
        }
    }

    /// Signs with the ML-DSA-65 key, or returns `None` if the signer does not hold one.
    pub fn sign_pq(&self, data: &[u8]) -> Option<Signature> {
        match self {
            ValidatorSigner::Empty(_) => None,
            ValidatorSigner::InMemory(signer) => signer.sign_pq(data),
        }
    }

    pub fn compute_vrf_with_proof(
        &self,
        data: &[u8],
    ) -> (near_crypto::vrf::Value, near_crypto::vrf::Proof) {
        match self {
            ValidatorSigner::Empty(_) => unimplemented!(),
            ValidatorSigner::InMemory(signer) => signer.compute_vrf_with_proof(data),
        }
    }

    /// Used by test infrastructure, only implement if make sense for testing otherwise raise `unimplemented`.
    pub fn write_to_file(&self, path: &Path) -> std::io::Result<()> {
        match self {
            ValidatorSigner::Empty(_) => unimplemented!(),
            ValidatorSigner::InMemory(signer) => signer.write_to_file(path),
        }
    }
}

impl From<EmptyValidatorSigner> for ValidatorSigner {
    fn from(signer: EmptyValidatorSigner) -> Self {
        ValidatorSigner::Empty(signer)
    }
}

/// Test-only signer that "signs" everything with 0s.
/// Don't use in any production or code that requires signature verification.
#[derive(smart_default::SmartDefault, Clone, Debug, PartialEq)]
pub struct EmptyValidatorSigner {
    #[default("test".parse().unwrap())]
    account_id: AccountId,
}

impl EmptyValidatorSigner {
    pub fn new(account_id: AccountId) -> ValidatorSigner {
        ValidatorSigner::Empty(Self { account_id })
    }

    fn validator_id(&self) -> &AccountId {
        &self.account_id
    }

    fn public_key(&self) -> PublicKey {
        PublicKey::empty(KeyType::ED25519)
    }

    fn noop_signature(&self) -> Signature {
        Signature::default()
    }
}

/// Returned when the post-quantum key of a validator is not an ML-DSA-65 key.
#[derive(Debug, thiserror::Error)]
#[error("the post-quantum key of a validator must be ML-DSA-65, got {0}")]
pub struct WrongPqKeyType(pub KeyType);

/// Signer that holds an ML-DSA-65 key, with the hash under which the chain stores the key.
#[derive(Clone, PartialEq)]
pub struct PqSigner {
    signer: Arc<Signer>,
    key_hash: MlDsa65PublicKeyHandle,
}

impl PqSigner {
    pub fn public_key(&self) -> PublicKey {
        self.signer.public_key()
    }

    pub fn key_hash(&self) -> MlDsa65PublicKeyHandle {
        self.key_hash
    }

    pub fn sign(&self, data: &[u8]) -> Signature {
        self.signer.sign(data)
    }
}

impl TryFrom<Signer> for PqSigner {
    type Error = WrongPqKeyType;

    fn try_from(signer: Signer) -> Result<Self, Self::Error> {
        let public_key = signer.public_key();
        let PublicKey::MLDSA65(ml_dsa_key) = &public_key else {
            return Err(WrongPqKeyType(public_key.key_type()));
        };
        let key_hash = ml_dsa_key.to_public_key_handle();
        Ok(Self { signer: Arc::new(signer), key_hash })
    }
}

/// Shows the key by its hash only. The key is 1952 bytes, and the secret key must stay out of logs.
impl Debug for PqSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PqSigner").field("key_hash", &format_args!("{}", self.key_hash)).finish()
    }
}

/// Signer that keeps secret key in memory and signs locally.
#[derive(Clone, PartialEq)]
pub struct InMemoryValidatorSigner {
    account_id: AccountId,
    signer: Arc<Signer>,
    /// Optional ML-DSA-65 key. It only signs with [`Self::sign_pq`]: `signer` keeps every
    /// other role.
    pq_signer: Option<PqSigner>,
}

impl InMemoryValidatorSigner {
    #[cfg(feature = "rand")]
    pub fn from_random(account_id: AccountId, key_type: KeyType) -> ValidatorSigner {
        let signer = Arc::new(InMemorySigner::from_random(account_id.clone(), key_type).into());
        ValidatorSigner::InMemory(Self { account_id, signer, pq_signer: None })
    }

    #[cfg(feature = "rand")]
    pub fn from_seed(account_id: AccountId, key_type: KeyType, seed: &str) -> ValidatorSigner {
        let signer = Arc::new(InMemorySigner::from_seed(account_id.clone(), key_type, seed));
        ValidatorSigner::InMemory(Self { account_id, signer, pq_signer: None })
    }

    pub fn public_key(&self) -> PublicKey {
        self.signer.public_key()
    }

    pub fn from_signer(signer: Signer) -> ValidatorSigner {
        ValidatorSigner::InMemory(Self {
            account_id: signer.get_account_id(),
            signer: Arc::new(signer),
            pq_signer: None,
        })
    }

    /// Like [`Self::from_signer`], with an ML-DSA-65 key next to `signer`.
    pub fn from_signer_with_pq(signer: Signer, pq_signer: PqSigner) -> ValidatorSigner {
        ValidatorSigner::InMemory(Self {
            account_id: signer.get_account_id(),
            signer: Arc::new(signer),
            pq_signer: Some(pq_signer),
        })
    }

    pub fn from_file(path: &Path) -> std::io::Result<ValidatorSigner> {
        let signer = InMemorySigner::from_file(path)?;
        Ok(Self::from_signer(signer))
    }

    pub fn validator_id(&self) -> &AccountId {
        &self.account_id
    }

    fn sign_bytes(&self, bytes: &[u8]) -> Signature {
        self.signer.sign(bytes)
    }

    fn pq_public_key(&self) -> Option<PublicKey> {
        self.pq_signer.as_ref().map(PqSigner::public_key)
    }

    fn pq_key_hash(&self) -> Option<MlDsa65PublicKeyHandle> {
        self.pq_signer.as_ref().map(PqSigner::key_hash)
    }

    fn sign_pq(&self, bytes: &[u8]) -> Option<Signature> {
        self.pq_signer.as_ref().map(|signer| signer.sign(bytes))
    }

    fn compute_vrf_with_proof(
        &self,
        data: &[u8],
    ) -> (near_crypto::vrf::Value, near_crypto::vrf::Proof) {
        self.signer.compute_vrf_with_proof(data)
    }

    fn write_to_file(&self, path: &Path) -> std::io::Result<()> {
        self.signer.write_to_file(path)
    }
}

/// Shows the ML-DSA-65 key by its hash. The key is 1952 bytes, and this output goes to logs and
/// to a label of the config metric.
impl Debug for InMemoryValidatorSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("InMemoryValidatorSigner");
        debug.field("account_id", &self.account_id).field("signer", &self.signer);
        if let Some(pq_key_hash) = self.pq_key_hash() {
            debug.field("pq_key_hash", &format_args!("{pq_key_hash}"));
        }
        debug.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account_id() -> AccountId {
        "validator.near".parse().unwrap()
    }

    fn ed25519_signer() -> Signer {
        InMemorySigner::from_seed(account_id(), KeyType::ED25519, "ed25519")
    }

    fn pq_signer(seed: &str) -> PqSigner {
        PqSigner::try_from(InMemorySigner::from_seed(account_id(), KeyType::MLDSA65, seed)).unwrap()
    }

    fn signer_with_pq_seed(seed: &str) -> ValidatorSigner {
        InMemoryValidatorSigner::from_signer_with_pq(ed25519_signer(), pq_signer(seed))
    }

    /// The ML-DSA key adds a role and takes none from the Ed25519 key.
    #[test]
    fn test_pq_key_leaves_ed25519_roles_unchanged() {
        let plain = InMemoryValidatorSigner::from_signer(ed25519_signer());
        let with_pq = signer_with_pq_seed("pq");
        let data = b"some data";

        assert_eq!(plain.validator_id(), with_pq.validator_id());
        assert_eq!(plain.public_key(), with_pq.public_key());
        assert_eq!(plain.sign_bytes(data), with_pq.sign_bytes(data));
        assert_eq!(plain.compute_vrf_with_proof(data), with_pq.compute_vrf_with_proof(data));
    }

    #[test]
    fn test_sign_pq() {
        let plain = InMemoryValidatorSigner::from_signer(ed25519_signer());
        assert_eq!(plain.pq_public_key(), None);
        assert_eq!(plain.pq_key_hash(), None);
        assert_eq!(plain.sign_pq(b"data"), None);

        let with_pq = signer_with_pq_seed("pq");
        let pq_public_key = with_pq.pq_public_key().unwrap();
        let signature = with_pq.sign_pq(b"data").unwrap();
        assert!(signature.verify(b"data", &pq_public_key));
        assert!(!signature.verify(b"other data", &pq_public_key));
        assert!(!signature.verify(b"data", &with_pq.public_key()));

        let PublicKey::MLDSA65(pq_public_key) = pq_public_key else { panic!("not ML-DSA-65") };
        assert_eq!(with_pq.pq_key_hash(), Some(pq_public_key.to_public_key_handle()));
    }

    #[test]
    fn test_empty_signer_has_no_pq_key() {
        let signer = EmptyValidatorSigner::new(account_id());
        assert_eq!(signer.pq_public_key(), None);
        assert_eq!(signer.pq_key_hash(), None);
        assert_eq!(signer.sign_pq(b"data"), None);
    }

    #[test]
    fn test_pq_signer_must_be_ml_dsa_65() {
        for key_type in [KeyType::ED25519, KeyType::SECP256K1] {
            let signer = InMemorySigner::from_seed(account_id(), key_type, "wrong");
            let err = PqSigner::try_from(signer).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("the post-quantum key of a validator must be ML-DSA-65, got {key_type}")
            );
        }
    }

    #[test]
    fn test_pq_key_is_part_of_equality() {
        assert_eq!(signer_with_pq_seed("pq"), signer_with_pq_seed("pq"));
        assert_ne!(signer_with_pq_seed("pq"), signer_with_pq_seed("other pq"));
        assert_ne!(
            signer_with_pq_seed("pq"),
            InMemoryValidatorSigner::from_signer(ed25519_signer())
        );
    }
}
