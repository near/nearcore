use crate::merkle::MerklePath;
use crate::stateless_validation::contract_distribution::CodeHash;
use crate::types::SpiceChunkId;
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
        let inner = SpicePartialDataInner { id, body };
        let signature = signer.sign_bytes(&inner.serialize_for_signing());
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

    /// Returns whether the signature matches any of `public_keys`.
    pub fn verify_signature(&self, public_keys: &[PublicKey]) -> bool {
        match self {
            Self::V1(v1) => {
                let data = v1.inner.serialize_for_signing();
                public_keys.iter().any(|public_key| v1.signature.verify(&data, public_key))
            }
        }
    }

    pub fn into_verified(
        self,
        public_keys: &[PublicKey],
    ) -> Result<SpiceVerifiedPartialData, VerifyPartialDataError> {
        self.into_verified_with_key(public_keys).map(|(verified, _)| verified)
    }

    /// Like `into_verified`, also returning the key of `public_keys` that signed it.
    pub fn into_verified_with_key(
        self,
        public_keys: &[PublicKey],
    ) -> Result<(SpiceVerifiedPartialData, PublicKey), VerifyPartialDataError> {
        let Self::V1(SpicePartialDataV1 { inner, sender, signature }) = self;
        let data = inner.serialize_for_signing();
        let key = public_keys
            .iter()
            .find(|key| signature.verify(&data, key))
            .ok_or(VerifyPartialDataError::InvalidSignature)?;
        let SpicePartialDataInner { id, body } = inner;
        let verified = match (id, body) {
            (
                SpiceDataIdentifier::ContractCode { block_hash, shard_id, code_hash },
                SpiceDataBody::Blob { bytes },
            ) => SpiceVerifiedPartialData::Blob(SpiceVerifiedBlob {
                chunk: SpiceChunkId { block_hash, shard_id },
                code_hash,
                bytes,
                sender,
            }),
            (id, SpiceDataBody::Coded { commitment, parts }) if !id.is_blob() => {
                SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData {
                    id,
                    commitment,
                    parts,
                    sender,
                })
            }
            _ => return Err(VerifyPartialDataError::KindMismatch),
        };
        Ok((verified, key.clone()))
    }
}

/// Why a `SpicePartialData` did not verify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VerifyPartialDataError {
    #[error("no given key verifies the signature")]
    InvalidSignature,
    /// Signed, so the sender is to blame.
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
    fn serialize_for_signing(&self) -> Vec<u8> {
        static SIGNATURE_DIFFERENTIATOR: StaticSignatureDifferentiator = "SpicePartialData";
        let data = (self, SIGNATURE_DIFFERENTIATOR);
        borsh::to_vec(&data).unwrap()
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
    pub bytes: Box<[u8]>,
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
