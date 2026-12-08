use crate::merkle::MerklePath;
use crate::types::StaticSignatureDifferentiator;
use crate::validator_signer::ValidatorSigner;
use near_crypto::{PublicKey, Signature};
use near_primitives_core::hash::CryptoHash;
use near_primitives_core::types::{AccountId, MerkleHash, ShardId};
use near_schema_checker_lib::ProtocolSchema;

#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    ProtocolSchema,
)]
pub enum SpiceDataIdentifier {
    Coded(SpiceCodedDataIdentifier),
}

impl SpiceDataIdentifier {
    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            SpiceDataIdentifier::Coded(id) => id.block_hash(),
        }
    }
}

impl From<SpiceCodedDataIdentifier> for SpiceDataIdentifier {
    fn from(id: SpiceCodedDataIdentifier) -> Self {
        Self::Coded(id)
    }
}

/// The id of data that travels as erasure-coded parts.
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    ProtocolSchema,
)]
pub enum SpiceCodedDataIdentifier {
    ReceiptProof { block_hash: CryptoHash, from_shard_id: ShardId, to_shard_id: ShardId },
    Witness { block_hash: CryptoHash, shard_id: ShardId },
}

impl SpiceCodedDataIdentifier {
    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            SpiceCodedDataIdentifier::ReceiptProof { block_hash, .. } => block_hash,
            SpiceCodedDataIdentifier::Witness { block_hash, .. } => block_hash,
        }
    }
}

#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    ProtocolSchema,
)]
pub struct SpiceDataCommitment {
    pub hash: CryptoHash,
    pub root: MerkleHash,
    pub encoded_length: u64,
}

#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
pub struct SpiceDataPart {
    pub part_ord: u64,
    pub part: Box<[u8]>,
    pub merkle_proof: MerklePath,
}

/// The data a `SpicePartialData` carries: erasure-coded parts.
#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
pub enum SpiceDataBody {
    /// Parts of the data encoded under `commitment`.
    Coded { commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
}

/// Partial data with unverified signature.
#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum SpicePartialData {
    V1(SpicePartialDataV1) = 0,
}

#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
pub struct SpicePartialDataV1 {
    inner: SpicePartialDataInner,
    sender: AccountId,
    signature: Signature,
}

impl SpicePartialData {
    pub fn new(id: SpiceDataIdentifier, body: SpiceDataBody, signer: &ValidatorSigner) -> Self {
        let body = HashedBody::new(body);
        let signature =
            signer.sign_bytes(&SpicePartialDataInner::signed_bytes(&id, &body.digest()));
        let inner = SpicePartialDataInner { id, body: body.into_body() };
        Self::V1(SpicePartialDataV1 { inner, signature, sender: signer.validator_id().clone() })
    }

    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            Self::V1(v1) => v1.inner.id.block_hash(),
        }
    }

    pub fn sender(&self) -> &AccountId {
        match self {
            Self::V1(v1) => &v1.sender,
        }
    }

    pub fn id(&self) -> &SpiceDataIdentifier {
        match self {
            Self::V1(v1) => &v1.inner.id,
        }
    }

    pub fn body(&self) -> &SpiceDataBody {
        match self {
            Self::V1(v1) => &v1.inner.body,
        }
    }

    /// The data, if its signature matches one of `public_keys`. The body is hashed once.
    pub fn into_verified(
        self,
        public_keys: &[PublicKey],
    ) -> Result<SpiceVerifiedPartialData, VerifyPartialDataError> {
        let Self::V1(SpicePartialDataV1 { inner, sender, signature }) = self;
        let SpicePartialDataInner { id, body } = inner;
        let body = HashedBody::new(body);
        let data = SpicePartialDataInner::signed_bytes(&id, &body.digest());
        if !public_keys.iter().any(|key| signature.verify(&data, key)) {
            return Err(VerifyPartialDataError::InvalidSignature);
        }
        let (SpiceDataIdentifier::Coded(id), HashedBody::Coded { commitment, parts, .. }) =
            (id, body);
        Ok(SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData {
            id,
            commitment,
            parts,
            sender,
        }))
    }
}

/// Why a `SpicePartialData` did not verify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VerifyPartialDataError {
    #[error("no given key verifies the signature")]
    InvalidSignature,
}

#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
struct SpicePartialDataInner {
    // We include id to allow finding recipients and producers when receiving the data.
    id: SpiceDataIdentifier,
    body: SpiceDataBody,
}

impl SpicePartialDataInner {
    /// The signed bytes: `id` and the digest of the body, then `SIGNATURE_DIFFERENTIATOR`.
    fn signed_bytes(id: &SpiceDataIdentifier, digest: &BodyDigest) -> Vec<u8> {
        let data = (SpicePartialDataSignedData { id, digest }, SIGNATURE_DIFFERENTIATOR);
        borsh::to_vec(&data).unwrap()
    }
}

/// Ends the bytes a `SpicePartialData` signature covers.
const SIGNATURE_DIFFERENTIATOR: StaticSignatureDifferentiator = "SpicePartialData";

/// The data a `SpicePartialData` signature covers.
#[derive(borsh::BorshSerialize, ProtocolSchema)]
struct SpicePartialDataSignedData<'a> {
    id: &'a SpiceDataIdentifier,
    digest: &'a BodyDigest,
}

/// The hash a `SpicePartialData` signs in place of its body, tagged with the body's variant.
#[derive(borsh::BorshSerialize, ProtocolSchema)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
enum BodyDigest {
    /// The hash of the commitment and parts.
    Coded(CryptoHash) = 0,
}

/// What the hash of a coded body covers.
#[derive(borsh::BorshSerialize, ProtocolSchema)]
struct CodedBodyHashInput<'a> {
    commitment: &'a SpiceDataCommitment,
    parts: &'a [SpiceDataPart],
}

/// A body with its digest.
enum HashedBody {
    Coded { commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart>, hash: CryptoHash },
}

impl HashedBody {
    fn new(body: SpiceDataBody) -> Self {
        let SpiceDataBody::Coded { commitment, parts } = body;
        let hash =
            CryptoHash::hash_borsh(CodedBodyHashInput { commitment: &commitment, parts: &parts });
        Self::Coded { commitment, parts, hash }
    }

    fn digest(&self) -> BodyDigest {
        let Self::Coded { hash, .. } = self;
        BodyDigest::Coded(*hash)
    }

    fn into_body(self) -> SpiceDataBody {
        let Self::Coded { commitment, parts, .. } = self;
        SpiceDataBody::Coded { commitment, parts }
    }
}

/// Spice partial data with verified signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpiceVerifiedPartialData {
    Coded(SpiceVerifiedCodedData),
}

/// Verified parts of erasure-coded data. Built only by `SpicePartialData::into_verified`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpiceVerifiedCodedData {
    id: SpiceCodedDataIdentifier,
    commitment: SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
    sender: AccountId,
}

impl SpiceVerifiedCodedData {
    /// Takes the value apart; the account is the one whose signature verified.
    pub fn into_parts(
        self,
    ) -> (SpiceCodedDataIdentifier, SpiceDataCommitment, Vec<SpiceDataPart>, AccountId) {
        let Self { id, commitment, parts, sender } = self;
        (id, commitment, parts, sender)
    }
}

// Outside of tests it should be impossible to create spice partial data with invalid signature.
pub fn testonly_create_spice_partial_data(
    id: SpiceDataIdentifier,
    body: SpiceDataBody,
    signature: Signature,
    sender: AccountId,
) -> SpicePartialData {
    SpicePartialData::V1(SpicePartialDataV1 {
        inner: SpicePartialDataInner { id, body },
        signature,
        sender,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::create_test_signer;

    #[test]
    fn partial_data_whose_id_or_body_changed_after_signing_does_not_verify() {
        let signer = create_test_signer("producer.near");
        let keys = [signer.public_key()];
        let witness_id = |shard_id| {
            SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness {
                block_hash: CryptoHash::default(),
                shard_id: ShardId::new(shard_id),
            })
        };
        let body = SpiceDataBody::Coded {
            commitment: SpiceDataCommitment {
                hash: CryptoHash::hash_bytes(b"data"),
                root: MerkleHash::default(),
                encoded_length: 4,
            },
            parts: vec![SpiceDataPart {
                part_ord: 0,
                part: vec![1, 2, 3].into_boxed_slice(),
                merkle_proof: MerklePath::new(),
            }],
        };
        let signed = SpicePartialData::new(witness_id(0), body, &signer);
        let changed = |change: &dyn Fn(&mut SpicePartialDataInner)| {
            let SpicePartialData::V1(mut data) = signed.clone();
            change(&mut data.inner);
            SpicePartialData::V1(data)
        };
        let changed_part = changed(&|inner| {
            let SpiceDataBody::Coded { parts, .. } = &mut inner.body;
            parts[0].part[0] ^= 1;
        });
        let changed_commitment = changed(&|inner| {
            let SpiceDataBody::Coded { commitment, .. } = &mut inner.body;
            commitment.encoded_length += 1;
        });
        let changed_id = changed(&|inner| inner.id = witness_id(1));

        assert!(signed.into_verified(&keys).is_ok());
        for data in [changed_part, changed_commitment, changed_id] {
            assert_eq!(data.into_verified(&keys), Err(VerifyPartialDataError::InvalidSignature));
        }
    }
}
