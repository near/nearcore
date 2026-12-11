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
    Coded(SpiceCodedDataIdentifier),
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
            SpiceDataIdentifier::Coded(id) => id.block_hash(),
            SpiceDataIdentifier::ContractCode { block_hash, .. } => block_hash,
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

/// The data a `SpicePartialData` carries, with its id.
#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
pub enum SpiceDataContent {
    /// Parts of the data `id`, encoded under `commitment`.
    Coded {
        id: SpiceCodedDataIdentifier,
        commitment: SpiceDataCommitment,
        parts: Vec<SpiceDataPart>,
    },
    /// The whole contract code `code_hash`, asked about the chunk of `block_hash` and `shard_id`.
    // TODO(spice-data-distribution): compress `bytes`; wasm is often 2-3x smaller under zstd.
    ContractCode {
        block_hash: CryptoHash,
        shard_id: ShardId,
        code_hash: CodeHash,
        bytes: Box<[u8]>,
    },
}

impl SpiceDataContent {
    pub fn id(&self) -> SpiceDataIdentifier {
        match self {
            Self::Coded { id, .. } => SpiceDataIdentifier::Coded(id.clone()),
            Self::ContractCode { block_hash, shard_id, code_hash, .. } => {
                SpiceDataIdentifier::ContractCode {
                    block_hash: *block_hash,
                    shard_id: *shard_id,
                    code_hash: code_hash.clone(),
                }
            }
        }
    }

    pub fn block_hash(&self) -> &CryptoHash {
        match self {
            Self::Coded { id, .. } => id.block_hash(),
            Self::ContractCode { block_hash, .. } => block_hash,
        }
    }

    /// The bytes a `SpicePartialData` signature covers.
    fn signed_bytes(&self) -> Vec<u8> {
        let data_hash = match self {
            Self::Coded { id: _, commitment, parts } => coded_data_hash(commitment, parts),
            Self::ContractCode { bytes, .. } => hash(bytes),
        };
        signed_bytes(self.id(), data_hash)
    }
}

fn coded_data_hash(commitment: &SpiceDataCommitment, parts: &[SpiceDataPart]) -> CryptoHash {
    CryptoHash::hash_borsh(CodedDataHashInput { commitment, parts })
}

/// The bytes a `SpicePartialData` signature covers: the id and the hash of the data, then
/// `SIGNATURE_DIFFERENTIATOR`. The hash of contract code is the hash of its bytes.
fn signed_bytes(id: SpiceDataIdentifier, data_hash: CryptoHash) -> Vec<u8> {
    let data = (SpicePartialDataSignedData { id, data_hash }, SIGNATURE_DIFFERENTIATOR);
    borsh::to_vec(&data).unwrap()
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
    content: SpiceDataContent,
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

    /// The data, if its signature matches one of `public_keys` and contract code hashes to the
    /// code hash its id names. The signature covers the data's hash, so a mismatch is the
    /// signer's. Contract code is hashed once.
    pub fn into_verified(
        self,
        public_keys: &[PublicKey],
    ) -> Result<SpiceVerifiedPartialData, VerifyPartialDataError> {
        let Self::V1(SpicePartialDataV1 { content, sender, signature }) = self;
        let verifies = |data: &[u8]| public_keys.iter().any(|key| signature.verify(data, key));
        match content {
            SpiceDataContent::Coded { id, commitment, parts } => {
                let data_hash = coded_data_hash(&commitment, &parts);
                if !verifies(&signed_bytes(SpiceDataIdentifier::Coded(id.clone()), data_hash)) {
                    return Err(VerifyPartialDataError::InvalidSignature);
                }
                Ok(SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData {
                    id,
                    commitment,
                    parts,
                    sender,
                }))
            }
            SpiceDataContent::ContractCode { block_hash, shard_id, code_hash, bytes } => {
                let blob = CodeBlob::new(bytes);
                let id = SpiceDataIdentifier::ContractCode {
                    block_hash,
                    shard_id,
                    code_hash: code_hash.clone(),
                };
                if !verifies(&signed_bytes(id, blob.code_hash().0)) {
                    return Err(VerifyPartialDataError::InvalidSignature);
                }
                if blob.code_hash() != &code_hash {
                    return Err(VerifyPartialDataError::CodeHashMismatch);
                }
                Ok(SpiceVerifiedPartialData::Blob(SpiceVerifiedBlob {
                    chunk: SpiceChunkId { block_hash, shard_id },
                    blob,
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
    /// The contract code's bytes do not hash to the code hash its id names. Signed by the sender,
    /// so it is the sender's fault.
    #[error("the contract code does not hash to the code hash the id names")]
    CodeHashMismatch,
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

/// Contract code bytes with their hash. Built only by hashing the bytes, so the hash always
/// matches them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeBlob {
    bytes: Box<[u8]>,
    code_hash: CodeHash,
}

impl CodeBlob {
    pub fn new(bytes: Box<[u8]>) -> Self {
        let code_hash = CodeHash(hash(&bytes));
        Self { bytes, code_hash }
    }

    pub fn code_hash(&self) -> &CodeHash {
        &self.code_hash
    }

    pub fn into_bytes(self) -> Box<[u8]> {
        self.bytes
    }
}

/// Spice partial data with verified signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpiceVerifiedPartialData {
    Coded(SpiceVerifiedCodedData),
    Blob(SpiceVerifiedBlob),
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

/// Verified contract code, sent about `chunk`, hashing to the code hash its id named. Built only
/// by `SpicePartialData::into_verified`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpiceVerifiedBlob {
    chunk: SpiceChunkId,
    blob: CodeBlob,
    sender: AccountId,
}

impl SpiceVerifiedBlob {
    /// The account is the one whose signature verified.
    pub fn into_parts(self) -> (SpiceChunkId, CodeBlob, AccountId) {
        let Self { chunk, blob, sender } = self;
        (chunk, blob, sender)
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
            let SpiceDataContent::Coded { parts, .. } = content else {
                panic!("the signed content is coded");
            };
            parts[0].part[0] ^= 1;
        });
        let changed_commitment = changed(&|content| {
            let SpiceDataContent::Coded { commitment, .. } = content else {
                panic!("the signed content is coded");
            };
            commitment.encoded_length += 1;
        });
        let changed_id = changed(&|content| {
            let SpiceDataContent::Coded { id, .. } = content else {
                panic!("the signed content is coded");
            };
            *id = witness_id(1);
        });

        assert!(signed.into_verified(&keys).is_ok());
        for data in [changed_part, changed_commitment, changed_id] {
            assert_eq!(data.into_verified(&keys), Err(VerifyPartialDataError::InvalidSignature));
        }
    }

    fn code_content(id_code: &[u8], bytes: &[u8]) -> SpiceDataContent {
        SpiceDataContent::ContractCode {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(0),
            code_hash: CodeHash(hash(id_code)),
            bytes: bytes.into(),
        }
    }

    #[test]
    fn contract_code_whose_bytes_do_not_hash_to_its_code_hash_is_a_code_hash_mismatch_of_its_signer()
     {
        let signer = create_test_signer("producer.near");
        let data = SpicePartialData::new(code_content(b"code", b"other bytes"), &signer);

        assert_eq!(
            data.into_verified(&[signer.public_key()]),
            Err(VerifyPartialDataError::CodeHashMismatch)
        );
    }

    #[test]
    fn mismatched_contract_code_under_a_bad_signature_is_an_invalid_signature() {
        let signer = create_test_signer("producer.near");
        let data = SpicePartialData::new(code_content(b"code", b"other bytes"), &signer);
        let other_key = create_test_signer("other.near").public_key();

        assert_eq!(data.into_verified(&[other_key]), Err(VerifyPartialDataError::InvalidSignature));
    }

    #[test]
    fn contract_code_whose_bytes_changed_after_signing_does_not_verify() {
        let signer = create_test_signer("producer.near");
        let SpicePartialData::V1(mut data) =
            SpicePartialData::new(code_content(b"code", b"code"), &signer);
        let SpiceDataContent::ContractCode { bytes, .. } = &mut data.content else {
            panic!("the signed content is contract code");
        };
        bytes[0] ^= 1;

        assert_eq!(
            SpicePartialData::V1(data).into_verified(&[signer.public_key()]),
            Err(VerifyPartialDataError::InvalidSignature)
        );
    }

    #[test]
    fn contract_code_hashing_to_its_code_hash_verifies_with_that_hash() {
        let signer = create_test_signer("producer.near");
        let data = SpicePartialData::new(code_content(b"code", b"code"), &signer);

        let verified = data.into_verified(&[signer.public_key()]);
        let Ok(SpiceVerifiedPartialData::Blob(blob)) = verified else {
            panic!("contract code hashing to its id verifies: {verified:?}");
        };
        let (_chunk, blob, _sender) = blob.into_parts();
        assert_eq!(blob.code_hash(), &CodeHash(hash(b"code")));
    }
}
