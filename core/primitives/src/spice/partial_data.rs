use crate::borsh_bounded;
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
    borsh::BorshDeserializeBounded,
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
    borsh::BorshDeserializeBounded,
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
    borsh::BorshDeserializeBounded,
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
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
pub struct SpiceDataPart {
    pub part_ord: u64,
    pub part: Box<[u8]>,
    pub merkle_proof: MerklePath,
}

/// The data a `SpicePartialData` carries, with its id.
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
pub enum SpiceDataContent {
    /// Parts of the data `id`, encoded under `commitment`.
    Coded {
        id: SpiceCodedDataIdentifier,
        commitment: SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    },
}

impl SpiceDataContent {
    pub fn id(&self) -> SpiceDataIdentifier {
        match self {
            Self::Coded { id, .. } => SpiceDataIdentifier::Coded(id.clone()),
        }
    }

    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            Self::Coded { id, .. } => id.block_hash(),
        }
    }

    /// The bytes a `SpicePartialData` signature covers: the id and the hash of the data, then
    /// `SIGNATURE_DIFFERENTIATOR`.
    fn signed_bytes(&self) -> Vec<u8> {
        let data_hash = match self {
            Self::Coded { id: _, commitment, parts } => {
                CryptoHash::hash_borsh(CodedDataHashInput { commitment, parts })
            }
        };
        let data =
            (SpicePartialDataSignedData { id: self.id(), data_hash }, SIGNATURE_DIFFERENTIATOR);
        borsh::to_vec(&data).unwrap()
    }
}

/// Partial data with unverified signature.
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum SpicePartialData {
    V1(SpicePartialDataV1) = 0,
}

#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
pub struct SpicePartialDataV1 {
    content: SpiceDataContent,
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    sender: AccountId,
    signature: Signature,
}

impl SpicePartialData {
    pub fn new(content: SpiceDataContent, signer: &ValidatorSigner) -> Self {
        let signature = signer.sign_bytes(&content.signed_bytes());
        Self::V1(SpicePartialDataV1 { content, signature, sender: signer.validator_id().clone() })
    }

    pub fn block_hash(&self) -> &CryptoHash {
        self.content().block_hash()
    }

    pub fn sender(&self) -> &AccountId {
        match self {
            Self::V1(v1) => &v1.sender,
        }
    }

    pub fn id(&self) -> SpiceDataIdentifier {
        self.content().id()
    }

    pub fn content(&self) -> &SpiceDataContent {
        match self {
            Self::V1(v1) => &v1.content,
        }
    }

    /// The data, if its signature matches one of `public_keys`.
    pub fn into_verified(
        self,
        public_keys: &[PublicKey],
    ) -> Result<SpiceVerifiedPartialData, VerifyPartialDataError> {
        let Self::V1(SpicePartialDataV1 { content, sender, signature }) = self;
        let data = content.signed_bytes();
        if !public_keys.iter().any(|key| signature.verify(&data, key)) {
            return Err(VerifyPartialDataError::InvalidSignature);
        }
        match content {
            SpiceDataContent::Coded { id, commitment, parts } => {
                Ok(SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData {
                    id,
                    commitment,
                    parts,
                    sender,
                }))
            }
        }
    }
}

/// Why a `SpicePartialData` did not verify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VerifyPartialDataError {
    #[error("no given key verifies the signature")]
    InvalidSignature,
}

/// Ends the bytes a `SpicePartialData` signature covers.
const SIGNATURE_DIFFERENTIATOR: StaticSignatureDifferentiator = "SpicePartialData";

/// The data a `SpicePartialData` signature covers.
#[derive(borsh::BorshSerialize, ProtocolSchema)]
struct SpicePartialDataSignedData {
    id: SpiceDataIdentifier,
    data_hash: CryptoHash,
}

/// What the hash of coded data covers.
#[derive(borsh::BorshSerialize, ProtocolSchema)]
struct CodedDataHashInput<'a> {
    commitment: &'a SpiceDataCommitment,
    parts: &'a [SpiceDataPart],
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
    /// The account is the one whose signature verified.
    pub fn into_parts(
        self,
    ) -> (SpiceCodedDataIdentifier, SpiceDataCommitment, Vec<SpiceDataPart>, AccountId) {
        let Self { id, commitment, parts, sender } = self;
        (id, commitment, parts, sender)
    }
}

// Outside of tests it should be impossible to create spice partial data with invalid signature.
pub fn testonly_create_spice_partial_data(
    content: SpiceDataContent,
    signature: Signature,
    sender: AccountId,
) -> SpicePartialData {
    SpicePartialData::V1(SpicePartialDataV1 { content, signature, sender })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::create_test_signer;

    #[test]
    fn partial_data_whose_id_or_data_changed_after_signing_does_not_verify() {
        let signer = create_test_signer("producer.near");
        let keys = [signer.public_key()];
        let witness_id = |shard_id| SpiceCodedDataIdentifier::Witness {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(shard_id),
        };
        let content = SpiceDataContent::Coded {
            id: witness_id(0),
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
        let signed = SpicePartialData::new(content, &signer);
        let changed = |change: &dyn Fn(&mut SpiceDataContent)| {
            let SpicePartialData::V1(mut data) = signed.clone();
            change(&mut data.content);
            SpicePartialData::V1(data)
        };
        let changed_part = changed(&|content| {
            let SpiceDataContent::Coded { parts, .. } = content;
            parts[0].part[0] ^= 1;
        });
        let changed_commitment = changed(&|content| {
            let SpiceDataContent::Coded { commitment, .. } = content;
            commitment.encoded_length += 1;
        });
        let changed_id = changed(&|content| {
            let SpiceDataContent::Coded { id, .. } = content;
            *id = witness_id(1);
        });

        assert!(signed.into_verified(&keys).is_ok());
        for data in [changed_part, changed_commitment, changed_id] {
            assert_eq!(data.into_verified(&keys), Err(VerifyPartialDataError::InvalidSignature));
        }
    }
}
