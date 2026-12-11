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
    ReceiptProof { block_hash: CryptoHash, from_shard_id: ShardId, to_shard_id: ShardId },
    Witness { block_hash: CryptoHash, shard_id: ShardId },
}

impl SpiceDataIdentifier {
    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            SpiceDataIdentifier::ReceiptProof { block_hash, .. } => block_hash,
            SpiceDataIdentifier::Witness { block_hash, .. } => block_hash,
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
    inner: SpicePartialDataInner,
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    sender: AccountId,
    signature: Signature,
}

impl SpicePartialData {
    pub fn new(
        id: SpiceDataIdentifier,
        commitment: SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
        signer: &ValidatorSigner,
    ) -> Self {
        let body_hash = body_hash(&commitment, &parts);
        let signature = signer.sign_bytes(&SpicePartialDataInner::signed_bytes(&id, &body_hash));
        let inner = SpicePartialDataInner { id, commitment, parts };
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

    pub fn commitment(&self) -> &SpiceDataCommitment {
        match self {
            Self::V1(v1) => &v1.inner.commitment,
        }
    }

    pub fn parts(&self) -> &[SpiceDataPart] {
        match self {
            Self::V1(v1) => &v1.inner.parts,
        }
    }

    /// The data, if its signature matches one of `public_keys`. The body is hashed once.
    pub fn into_verified(self, public_keys: &[PublicKey]) -> Option<SpiceVerifiedPartialData> {
        let Self::V1(SpicePartialDataV1 { inner, sender, signature }) = self;
        let SpicePartialDataInner { id, commitment, parts } = inner;
        let data = SpicePartialDataInner::signed_bytes(&id, &body_hash(&commitment, &parts));
        if !public_keys.iter().any(|key| signature.verify(&data, key)) {
            return None;
        }
        Some(SpiceVerifiedPartialData { id, commitment, parts, sender })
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
    ProtocolSchema,
)]
struct SpicePartialDataInner {
    // We include id to allow finding recipients and producers when receiving the data.
    id: SpiceDataIdentifier,
    commitment: SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
}

impl SpicePartialDataInner {
    /// The signed bytes: `id` and `body_hash`, the hash of the body.
    fn signed_bytes(id: &SpiceDataIdentifier, body_hash: &CryptoHash) -> Vec<u8> {
        static SIGNATURE_DIFFERENTIATOR: StaticSignatureDifferentiator = "SpicePartialData";
        let data = (id, body_hash, SIGNATURE_DIFFERENTIATOR);
        borsh::to_vec(&data).unwrap()
    }
}

/// The hash a `SpicePartialData` signs in place of its body: of the commitment and parts.
fn body_hash(commitment: &SpiceDataCommitment, parts: &[SpiceDataPart]) -> CryptoHash {
    CryptoHash::hash_borsh((commitment, parts))
}

/// Spice partial data with verified signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpiceVerifiedPartialData {
    pub id: SpiceDataIdentifier,
    pub commitment: SpiceDataCommitment,
    pub parts: Vec<SpiceDataPart>,
    pub sender: AccountId,
}

// Outside of tests it should be impossible to create spice partial data with invalid signature.
pub fn testonly_create_spice_partial_data(
    id: SpiceDataIdentifier,
    commitment: SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
    signature: Signature,
    sender: AccountId,
) -> SpicePartialData {
    SpicePartialData::V1(SpicePartialDataV1 {
        inner: SpicePartialDataInner { id, commitment, parts },
        signature,
        sender,
    })
}
