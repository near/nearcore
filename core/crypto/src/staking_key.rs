use crate::signature::{
    ED25519PublicKey, ML_DSA_65_HASH_LENGTH, MlDsa65PublicKeyHandle, PublicKey, Secp256K1PublicKey,
};
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize, Budget};
use near_schema_checker_lib::ProtocolSchema;
use std::fmt::{self, Debug, Formatter};
use std::io::{Read, Write};

const ED25519_LENGTH: usize = ed25519_dalek::PUBLIC_KEY_LENGTH;
const SECP256K1_LENGTH: usize = 64;
// A hybrid key fills the 64 bytes of a SECP256K1 key: the Ed25519 key followed by the hash.
const _: () = assert!(ED25519_LENGTH + ML_DSA_65_HASH_LENGTH == SECP256K1_LENGTH);

/// The key carried by a stake action.
///
/// Staking pools cannot be upgraded, so the hybrid form travels in the encoding of a SECP256K1
/// public key (tag `1`, 64 bytes), which was never a valid staking key. The 64 bytes are the
/// Ed25519 key followed by the ML-DSA-65 key hash. All encodings (borsh, serde, JSON schema) are
/// the same as those of [`PublicKey`], and converting to and from it is lossless.
///
/// A real SECP256K1 key has the same encoding and is still not a valid staking key. It is told
/// from a hybrid key by the curve: its bytes are a point of secp256k1, and those of a hybrid key
/// are not, except with probability about 2^-256. Such a key is [`StakingKey::Unsupported`].
///
/// Decoding never fails for anything a `PublicKey` decodes, so a stake action with a key that
/// is not suitable for staking is rejected by action validation rather than by deserialization.
#[derive(Clone, PartialEq, Eq, ProtocolSchema)]
pub enum StakingKey {
    /// Classic key, used to sign as a validator.
    Ed25519(ED25519PublicKey),
    /// Classic key together with the hash of the validator's post-quantum key.
    Hybrid { ed25519: ED25519PublicKey, pq_hash: MlDsa65PublicKeyHandle },
    /// Any other key. It is never valid for staking. Only [`StakingKey::from`] should build it,
    /// so it never holds an Ed25519 key or a hybrid key.
    Unsupported(PublicKey),
}

impl StakingKey {
    /// The Ed25519 key of the validator, if the key has one.
    pub fn ed25519(&self) -> Option<&ED25519PublicKey> {
        match self {
            Self::Ed25519(ed25519) | Self::Hybrid { ed25519, .. } => Some(ed25519),
            Self::Unsupported(_) => None,
        }
    }

    /// The hash of the post-quantum key of the validator, if the key has one.
    pub fn pq_hash(&self) -> Option<&MlDsa65PublicKeyHandle> {
        match self {
            Self::Hybrid { pq_hash, .. } => Some(pq_hash),
            Self::Ed25519(_) | Self::Unsupported(_) => None,
        }
    }

    /// The [`PublicKey`] that has the same encoding as this key.
    pub fn to_public_key(&self) -> PublicKey {
        match self {
            Self::Ed25519(ed25519) => PublicKey::ED25519(ed25519.clone()),
            Self::Hybrid { ed25519, pq_hash } => {
                let mut bytes = [0u8; SECP256K1_LENGTH];
                let (ed25519_bytes, pq_hash_bytes) = bytes.split_at_mut(ED25519_LENGTH);
                ed25519_bytes.copy_from_slice(&ed25519.0);
                pq_hash_bytes.copy_from_slice(&pq_hash.0);
                PublicKey::SECP256K1(Secp256K1PublicKey::from(bytes))
            }
            Self::Unsupported(public_key) => public_key.clone(),
        }
    }
}

/// Whether the 64 bytes of a SECP256K1 key form a point of the secp256k1 curve.
fn is_secp256k1_point(bytes: &[u8]) -> bool {
    // The SEC1 prefix of an uncompressed point, then the coordinates.
    let mut point = [4u8; 1 + SECP256K1_LENGTH];
    point[1..].copy_from_slice(bytes);
    secp256k1::PublicKey::from_slice(&point).is_ok()
}

impl From<PublicKey> for StakingKey {
    fn from(public_key: PublicKey) -> Self {
        match public_key {
            PublicKey::ED25519(ed25519) => Self::Ed25519(ed25519),
            // The bytes of a hybrid key are not a point of the curve, so this is a real key.
            PublicKey::SECP256K1(secp256k1) if is_secp256k1_point(secp256k1.as_ref()) => {
                Self::Unsupported(PublicKey::SECP256K1(secp256k1))
            }
            PublicKey::SECP256K1(secp256k1) => {
                let bytes: &[u8] = secp256k1.as_ref();
                let (ed25519_bytes, pq_hash_bytes) = bytes.split_at(ED25519_LENGTH);
                let mut ed25519 = [0u8; ED25519_LENGTH];
                ed25519.copy_from_slice(ed25519_bytes);
                let mut pq_hash = [0u8; ML_DSA_65_HASH_LENGTH];
                pq_hash.copy_from_slice(pq_hash_bytes);
                Self::Hybrid {
                    ed25519: ED25519PublicKey(ed25519),
                    pq_hash: MlDsa65PublicKeyHandle(pq_hash),
                }
            }
            PublicKey::MLDSA65(_) => Self::Unsupported(public_key),
        }
    }
}

impl From<ED25519PublicKey> for StakingKey {
    fn from(ed25519: ED25519PublicKey) -> Self {
        Self::Ed25519(ed25519)
    }
}

impl From<StakingKey> for PublicKey {
    fn from(key: StakingKey) -> Self {
        match key {
            StakingKey::Unsupported(public_key) => public_key,
            key => key.to_public_key(),
        }
    }
}

impl Debug for StakingKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hybrid { ed25519, pq_hash } => {
                write!(f, "hybrid(ed25519:{ed25519:?}, ml-dsa-65-hash:{pq_hash:?})")
            }
            Self::Ed25519(_) | Self::Unsupported(_) => Debug::fmt(&self.to_public_key(), f),
        }
    }
}

impl BorshSerialize for StakingKey {
    fn serialize<W: Write>(&self, writer: &mut W) -> std::io::Result<()> {
        BorshSerialize::serialize(&self.to_public_key(), writer)
    }
}

impl BorshDeserialize for StakingKey {
    fn deserialize_reader<R: Read>(reader: &mut R) -> std::io::Result<Self> {
        PublicKey::deserialize_reader(reader).map(Self::from)
    }
}

/// Charged as the [`PublicKey`] with the same encoding, whose boxed ML-DSA-65 key is the only
/// allocation a `StakingKey` can hold.
impl BorshDeserializeBounded for StakingKey {
    fn deserialize_bounded_alloc<R: Read>(
        reader: &mut R,
        budget: &mut Budget,
    ) -> std::io::Result<Self> {
        PublicKey::deserialize_bounded_alloc(reader, budget).map(Self::from)
    }
}

impl serde::Serialize for StakingKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde::Serialize::serialize(&self.to_public_key(), serializer)
    }
}

impl<'de> serde::Deserialize<'de> for StakingKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <PublicKey as serde::Deserialize>::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for StakingKey {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        PublicKey::schema_name()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        generator.subschema_for::<PublicKey>()
    }
}

// `SecretKey::from_seed` needs the `rand` feature.
#[cfg(all(test, feature = "rand"))]
mod tests {
    use super::*;
    use crate::{KeyType, SecretKey};

    fn ed25519() -> ED25519PublicKey {
        match SecretKey::from_seed(KeyType::ED25519, "staking-key").public_key() {
            PublicKey::ED25519(key) => key,
            _ => unreachable!(),
        }
    }

    fn hybrid() -> StakingKey {
        StakingKey::Hybrid { ed25519: ed25519(), pq_hash: MlDsa65PublicKeyHandle([7; 32]) }
    }

    fn ml_dsa() -> PublicKey {
        SecretKey::from_seed(KeyType::MLDSA65, "staking-key").public_key()
    }

    #[test]
    fn test_encoding_matches_public_key() {
        let secp256k1 = SecretKey::from_seed(KeyType::SECP256K1, "staking-key").public_key();
        for public_key in [PublicKey::ED25519(ed25519()), secp256k1, ml_dsa()] {
            let key = StakingKey::from(public_key.clone());
            assert_eq!(borsh::to_vec(&key).unwrap(), borsh::to_vec(&public_key).unwrap());
            assert_eq!(
                serde_json::to_string(&key).unwrap(),
                serde_json::to_string(&public_key).unwrap()
            );
            assert_eq!(key.to_public_key(), public_key);
            assert_eq!(PublicKey::from(key), public_key);
        }
    }

    #[test]
    fn test_hybrid_is_ed25519_then_hash_in_secp256k1_encoding() {
        let bytes = borsh::to_vec(&hybrid()).unwrap();
        assert_eq!(bytes.len(), 1 + 64);
        assert_eq!(bytes[0], 1);
        assert_eq!(&bytes[1..33], &ed25519().0);
        assert_eq!(&bytes[33..], &[7; 32]);
    }

    #[test]
    fn test_roundtrip() {
        for key in [StakingKey::Ed25519(ed25519()), hybrid(), StakingKey::Unsupported(ml_dsa())] {
            let bytes = borsh::to_vec(&key).unwrap();
            assert_eq!(borsh::from_slice::<StakingKey>(&bytes).unwrap(), key);
            let json = serde_json::to_string(&key).unwrap();
            assert_eq!(serde_json::from_str::<StakingKey>(&json).unwrap(), key);
        }
    }

    /// A real SECP256K1 key is a point of the curve and is unsupported, a hybrid key is not.
    #[test]
    fn test_real_secp256k1_key_is_not_hybrid() {
        for i in 0..50 {
            let real = SecretKey::from_seed(KeyType::SECP256K1, &format!("real-{i}")).public_key();
            let key = StakingKey::from(real.clone());
            assert_eq!(key, StakingKey::Unsupported(real.clone()));
            assert_eq!(PublicKey::from(key), real);

            let PublicKey::ED25519(ed25519) =
                SecretKey::from_seed(KeyType::ED25519, &format!("ed-{i}")).public_key()
            else {
                unreachable!()
            };
            let hybrid = StakingKey::Hybrid { ed25519, pq_hash: MlDsa65PublicKeyHandle([i; 32]) };
            assert_eq!(StakingKey::from(hybrid.to_public_key()), hybrid);
        }
    }

    #[test]
    fn test_accessors() {
        assert_eq!(hybrid().ed25519(), Some(&ed25519()));
        assert_eq!(hybrid().pq_hash(), Some(&MlDsa65PublicKeyHandle([7; 32])));
        assert_eq!(StakingKey::Ed25519(ed25519()).ed25519(), Some(&ed25519()));
        assert_eq!(StakingKey::Ed25519(ed25519()).pq_hash(), None);
        assert_eq!(StakingKey::Unsupported(ml_dsa()).ed25519(), None);
        assert_eq!(StakingKey::Unsupported(ml_dsa()).pq_hash(), None);
    }

    #[test]
    fn test_rejects_malformed_encodings_like_public_key() {
        // Unknown tag, and a hybrid key that is too short.
        assert!(borsh::from_slice::<StakingKey>(&[9; 65]).is_err());
        assert!(borsh::from_slice::<StakingKey>(&[1; 64]).is_err());
    }
}
