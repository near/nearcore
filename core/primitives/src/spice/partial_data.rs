use crate::merkle::MerklePath;
use crate::stateless_validation::contract_distribution::CodeHash;
use crate::types::SpiceChunkId;
use crate::types::StaticSignatureDifferentiator;
use crate::validator_signer::ValidatorSigner;
use near_crypto::{PublicKey, Signature};
use near_primitives_core::hash::{CryptoHash, hash};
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
    ReceiptProof {
        block_hash: CryptoHash,
        from_shard_id: ShardId,
        to_shard_id: ShardId,
    },
    Witness {
        block_hash: CryptoHash,
        shard_id: ShardId,
    },
    /// Contract code, asked about the chunk of `block_hash` and `shard_id`, which accessed it.
    ContractCode {
        block_hash: CryptoHash,
        shard_id: ShardId,
        code_hash: CodeHash,
    },
}

impl SpiceDataIdentifier {
    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            SpiceDataIdentifier::ReceiptProof { block_hash, .. } => block_hash,
            SpiceDataIdentifier::Witness { block_hash, .. } => block_hash,
            SpiceDataIdentifier::ContractCode { block_hash, .. } => block_hash,
        }
    }

    fn is_blob(&self) -> bool {
        matches!(self, SpiceDataIdentifier::ContractCode { .. })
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

/// The data a `SpicePartialData` carries: erasure-coded parts, or a whole blob.
#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
pub enum SpiceDataBody {
    /// Parts of the data encoded under `commitment`.
    Coded { commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
    /// The whole data, checked against the hash its id names.
    Blob { bytes: Box<[u8]> },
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
            signer.sign_bytes(&SpicePartialDataInner::signed_bytes(&id, body.kind(), &body.hash()));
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

    pub fn signature(&self) -> &Signature {
        match self {
            Self::V1(v1) => &v1.signature,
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

    /// The data, if its signature matches one of `public_keys` and its body has the shape its
    /// id's kind carries. The signature covers the body's kind, so a mismatch is the signer's.
    /// The body is hashed once.
    pub fn into_verified(
        self,
        public_keys: &[PublicKey],
    ) -> Result<SpiceVerifiedPartialData, VerifyPartialDataError> {
        let Self::V1(SpicePartialDataV1 { inner, sender, signature }) = self;
        let SpicePartialDataInner { id, body } = inner;
        let body = HashedBody::new(body);
        let data = SpicePartialDataInner::signed_bytes(&id, body.kind(), &body.hash());
        if !public_keys.iter().any(|key| signature.verify(&data, key)) {
            return Err(VerifyPartialDataError::InvalidSignature);
        }
        let verified = match (id, body) {
            (
                SpiceDataIdentifier::ContractCode { block_hash, shard_id, code_hash },
                HashedBody::Blob(blob),
            ) => SpiceVerifiedPartialData::Blob(SpiceVerifiedBlob {
                chunk: SpiceChunkId { block_hash, shard_id },
                code_hash,
                blob,
                sender,
            }),
            (id, HashedBody::Coded { commitment, parts, .. }) if !id.is_blob() => {
                SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData {
                    id,
                    commitment,
                    parts,
                    sender,
                })
            }
            _ => return Err(VerifyPartialDataError::KindMismatch),
        };
        Ok(verified)
    }
}

/// Why a `SpicePartialData` did not verify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VerifyPartialDataError {
    #[error("no given key verifies the signature")]
    InvalidSignature,
    /// Signed by the sender, so it is the sender's fault.
    #[error("the body does not have the shape the id's kind carries")]
    KindMismatch,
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
    /// The signed bytes: `id`, the body's kind and `body_hash`, the hash of the body.
    fn signed_bytes(id: &SpiceDataIdentifier, kind: BodyKind, body_hash: &CryptoHash) -> Vec<u8> {
        static SIGNATURE_DIFFERENTIATOR: StaticSignatureDifferentiator = "SpicePartialData";
        let data = (id, kind, body_hash, SIGNATURE_DIFFERENTIATOR);
        borsh::to_vec(&data).unwrap()
    }
}

/// The variant of a `SpiceDataBody`, signed so that no relay can pass one kind off as the other.
#[derive(borsh::BorshSerialize, Clone, Copy)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
enum BodyKind {
    Coded = 0,
    Blob = 1,
}

/// A body with the hash a `SpicePartialData` signs in place of it: of the raw bytes for a blob,
/// so it equals the code hash of honest code, and of the commitment and parts for coded data.
enum HashedBody {
    Coded { commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart>, hash: CryptoHash },
    Blob(CodeBlob),
}

impl HashedBody {
    fn new(body: SpiceDataBody) -> Self {
        match body {
            SpiceDataBody::Coded { commitment, parts } => {
                let hash = CryptoHash::hash_borsh((&commitment, &parts));
                Self::Coded { commitment, parts, hash }
            }
            SpiceDataBody::Blob { bytes } => Self::Blob(CodeBlob::new(bytes)),
        }
    }

    fn kind(&self) -> BodyKind {
        match self {
            Self::Coded { .. } => BodyKind::Coded,
            Self::Blob(_) => BodyKind::Blob,
        }
    }

    fn hash(&self) -> CryptoHash {
        match self {
            Self::Coded { hash, .. } => *hash,
            Self::Blob(blob) => *blob.hash(),
        }
    }

    fn into_body(self) -> SpiceDataBody {
        match self {
            Self::Coded { commitment, parts, .. } => SpiceDataBody::Coded { commitment, parts },
            Self::Blob(blob) => SpiceDataBody::Blob { bytes: blob.into_bytes() },
        }
    }
}

/// Contract code bytes with their hash. Built only by hashing the bytes, so the hash always
/// matches them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeBlob {
    bytes: Box<[u8]>,
    hash: CryptoHash,
}

impl CodeBlob {
    pub fn new(bytes: Box<[u8]>) -> Self {
        let hash = hash(&bytes);
        Self { bytes, hash }
    }

    pub fn hash(&self) -> &CryptoHash {
        &self.hash
    }

    pub fn into_bytes(self) -> Box<[u8]> {
        self.bytes
    }
}

/// Spice partial data with verified signature, whose body has the shape its id's kind carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpiceVerifiedPartialData {
    Coded(SpiceVerifiedCodedData),
    Blob(SpiceVerifiedBlob),
}

impl SpiceVerifiedPartialData {
    pub fn sender(&self) -> &AccountId {
        match self {
            Self::Coded(coded) => &coded.sender,
            Self::Blob(blob) => &blob.sender,
        }
    }

    /// The coded data; `None` for a blob.
    pub fn into_coded(self) -> Option<SpiceVerifiedCodedData> {
        match self {
            Self::Coded(coded) => Some(coded),
            Self::Blob(_) => None,
        }
    }
}

/// Verified parts of erasure-coded data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpiceVerifiedCodedData {
    pub id: SpiceDataIdentifier,
    pub commitment: SpiceDataCommitment,
    pub parts: Vec<SpiceDataPart>,
    pub sender: AccountId,
}

/// A verified blob of contract code, sent about `chunk`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpiceVerifiedBlob {
    pub chunk: SpiceChunkId,
    pub code_hash: CodeHash,
    /// The code, whose hash the signature covers.
    pub blob: CodeBlob,
    pub sender: AccountId,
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
