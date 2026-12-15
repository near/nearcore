use crate::borsh_bounded;
use crate::challenge::SlashedValidator;
use crate::hash::{CryptoHash, hash};
use crate::merkle::combine_hash;
use crate::network::PeerId;
use crate::stateless_validation::chunk_endorsements_bitmap::ChunkEndorsementsBitmap;
use crate::types::validator_stake::{ValidatorStake, ValidatorStakeIter, ValidatorStakeV1};
use crate::types::{
    AccountId, Balance, BlockHeight, EpochId, MerkleHash, NumBlocks, ShardId,
    SpiceChunkEndorsementStats,
};
use crate::utils::impl_init_bounded;
use crate::validator_signer::ValidatorSigner;
use crate::version::ProtocolVersion;
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
use near_crypto::{KeyType, PublicKey, Signature};
use near_primitives_core::version::ProtocolFeature;
use near_schema_checker_lib::ProtocolSchema;
use near_time::Utc;

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerLite {
    /// Height of this block.
    pub height: BlockHeight,
    /// Epoch start hash of this block's epoch.
    /// Used for retrieving validator information
    pub epoch_id: EpochId,
    pub next_epoch_id: EpochId,
    /// Root hash of the state at the previous block.
    pub prev_state_root: MerkleHash,
    /// Root of the outcomes of transactions and receipts from the previous chunks.
    pub prev_outcome_root: MerkleHash,
    /// Timestamp at which the block was built (number of non-leap-nanoseconds since January 1, 1970 0:00:00 UTC).
    pub timestamp: u64,
    /// Hash of the next epoch block producers set
    pub next_bp_hash: CryptoHash,
    /// Merkle root of block hashes up to the current block.
    pub block_merkle_root: CryptoHash,
}

/// Light-client-readable inner-lite for spice headers.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerLiteV2 {
    /// Height of this block.
    pub height: BlockHeight,
    /// Epoch start hash of this block's epoch.
    /// Used for retrieving validator information
    pub epoch_id: EpochId,
    pub next_epoch_id: EpochId,
    /// Root hash of the state at the previous block.
    pub prev_state_root: MerkleHash,
    /// Root of the outcomes of transactions and receipts from the previous chunks.
    pub prev_outcome_root: MerkleHash,
    /// Timestamp at which the block was built (number of non-leap-nanoseconds since January 1, 1970 0:00:00 UTC).
    pub timestamp: u64,
    /// Hash of the next epoch block producers set
    pub next_bp_hash: CryptoHash,
    /// Merkle root of block hashes up to the current block.
    pub block_merkle_root: CryptoHash,
    /// Merkle root over the block's certified chunk execution results.
    pub chunk_execution_root: CryptoHash,
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRest {
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// Number of chunks included into the block.
    pub chunks_included: u64,
    /// Root hash of the challenges in the given block.
    #[deprecated]
    pub challenges_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStakeV1>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,
    /// List of challenges result from previous block.
    #[deprecated]
    pub challenges_result: Vec<SlashedValidator>,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,
}

/// Remove `chunks_included` from V1
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV2 {
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// Root hash of the challenges in the given block.
    #[deprecated]
    pub challenges_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStakeV1>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,
    /// List of challenges result from previous block.
    #[deprecated]
    pub challenges_result: Vec<SlashedValidator>,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,
}

/// Add `prev_height`
/// Add `block_ordinal`
/// Add `epoch_sync_data_hash`
/// Use new `ValidatorStake` struct
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV3 {
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// Root hash of the challenges in the given block.
    #[deprecated]
    pub challenges_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStake>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,
    /// List of challenges result from previous block.
    #[deprecated]
    pub challenges_result: Vec<SlashedValidator>,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// The ordinal of the Block on the Canonical Chain
    pub block_ordinal: NumBlocks,

    pub prev_height: BlockHeight,

    pub epoch_sync_data_hash: Option<CryptoHash>,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,
}

/// Add `block_body_hash`
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV4 {
    /// Hash of block body
    pub block_body_hash: CryptoHash,
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// Root hash of the challenges in the given block.
    #[deprecated]
    pub challenges_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStake>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,
    /// List of challenges result from previous block.
    #[deprecated]
    pub challenges_result: Vec<SlashedValidator>,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// The ordinal of the Block on the Canonical Chain
    pub block_ordinal: NumBlocks,

    pub prev_height: BlockHeight,

    pub epoch_sync_data_hash: Option<CryptoHash>,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,
}

/// Add `chunk_endorsements`
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV5 {
    /// Hash of block body
    pub block_body_hash: CryptoHash,
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// Root hash of the challenges in the given block.
    #[deprecated]
    pub challenges_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStake>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,
    /// List of challenges result from previous block.
    #[deprecated]
    pub challenges_result: Vec<SlashedValidator>,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// The ordinal of the Block on the Canonical Chain
    pub block_ordinal: NumBlocks,

    pub prev_height: BlockHeight,

    pub epoch_sync_data_hash: Option<CryptoHash>,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,

    pub chunk_endorsements: ChunkEndorsementsBitmap,
}

/// Add `shard_split`, remove challenges
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV6 {
    /// Hash of block body
    pub block_body_hash: CryptoHash,
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStake>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// The ordinal of the Block on the Canonical Chain
    pub block_ordinal: NumBlocks,

    pub prev_height: BlockHeight,

    pub epoch_sync_data_hash: Option<CryptoHash>,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,

    pub chunk_endorsements: ChunkEndorsementsBitmap,

    /// Shard ID and boundary account for the upcoming resharding.
    /// This field may be set only for the last block of an epoch.
    /// Split proposed at the end of epoch N will be executed in epoch N+2.
    #[borsh(deserialize_with_bounded = "borsh_bounded::option_shard_id_and_account_id")]
    pub shard_split: Option<(ShardId, AccountId)>,
}

/// Add spice fields
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV7 {
    /// Hash of block body
    pub block_body_hash: CryptoHash,
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStake>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// The ordinal of the Block on the Canonical Chain
    pub block_ordinal: NumBlocks,

    pub prev_height: BlockHeight,

    pub epoch_sync_data_hash: Option<CryptoHash>,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,

    pub chunk_endorsements: ChunkEndorsementsBitmap,

    /// Shard ID and boundary account for the upcoming resharding.
    /// This field may be set only for the last block of an epoch.
    /// Split proposed at the end of epoch N will be executed in epoch N+2.
    #[borsh(deserialize_with_bounded = "borsh_bounded::option_shard_id_and_account_id")]
    pub shard_split: Option<(ShardId, AccountId)>,

    /// Epoch ID of the last block whose spice execution results are certified.
    pub prev_last_certified_block_epoch_id: EpochId,

    /// Per-validator chunk endorsement stats accumulated over the epoch,
    /// indexed by the current epoch's validator id. Set only on the last block
    /// of an epoch (empty otherwise); consumed by reward and kickout.
    pub spice_chunk_endorsement_stats: Vec<SpiceChunkEndorsementStats>,
}

/// Same fields as `BlockHeaderInnerRestV7`, kept separate so that V8 changes do not change
/// the V7 layout.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct BlockHeaderInnerRestV8 {
    /// Hash of block body
    pub block_body_hash: CryptoHash,
    /// Root hash of the previous chunks' outgoing receipts in the given block.
    pub prev_chunk_outgoing_receipts_root: MerkleHash,
    /// Root hash of the chunk headers in the given block.
    pub chunk_headers_root: MerkleHash,
    /// Root hash of the chunk transactions in the given block.
    pub chunk_tx_root: MerkleHash,
    /// The output of the randomness beacon
    pub random_value: CryptoHash,
    /// Validator proposals from the previous chunks.
    pub prev_validator_proposals: Vec<ValidatorStake>,
    /// Mask for new chunks included in the block
    pub chunk_mask: Vec<bool>,
    /// Gas price for chunks in the next block.
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub next_gas_price: Balance,
    /// Total supply of tokens in the system
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    pub total_supply: Balance,

    /// Last block that has full BFT finality
    pub last_final_block: CryptoHash,
    /// Last block that has doomslug finality
    pub last_ds_final_block: CryptoHash,

    /// The ordinal of the Block on the Canonical Chain
    pub block_ordinal: NumBlocks,

    pub prev_height: BlockHeight,

    pub epoch_sync_data_hash: Option<CryptoHash>,

    /// All the approvals included in this block
    pub approvals: Vec<Option<Box<Signature>>>,

    /// Latest protocol version that this block producer has.
    pub latest_protocol_version: ProtocolVersion,

    pub chunk_endorsements: ChunkEndorsementsBitmap,

    /// Shard ID and boundary account for the upcoming resharding.
    /// This field may be set only for the last block of an epoch.
    /// Split proposed at the end of epoch N will be executed in epoch N+2.
    #[borsh(deserialize_with_bounded = "borsh_bounded::option_shard_id_and_account_id")]
    pub shard_split: Option<(ShardId, AccountId)>,

    /// Epoch ID of the last block whose spice execution results are certified.
    pub prev_last_certified_block_epoch_id: EpochId,

    /// Per-validator chunk endorsement stats accumulated over the epoch,
    /// indexed by the current epoch's validator id. Set only on the last block
    /// of an epoch (empty otherwise); consumed by reward and kickout.
    pub spice_chunk_endorsement_stats: Vec<SpiceChunkEndorsementStats>,
}

/// The part of the block approval that is different for endorsements and skips
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum ApprovalInner {
    Endorsement(CryptoHash),
    Skip(BlockHeight),
}

/// Block approval by other block producers with a signature
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    PartialEq,
    Eq,
    ProtocolSchema,
)]
pub struct Approval {
    pub inner: ApprovalInner,
    pub target_height: BlockHeight,
    pub signature: Signature,
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    pub account_id: AccountId,
}

/// The type of approvals. It is either approval from self or from a peer
#[derive(PartialEq, Eq, Debug)]
pub enum ApprovalType {
    SelfApproval,
    PeerApproval(PeerId),
}

/// Block approval by other block producers.
#[derive(
    BorshSerialize, BorshDeserialize, serde::Serialize, Debug, Clone, PartialEq, Eq, ProtocolSchema,
)]
pub struct ApprovalMessage {
    pub approval: Approval,
    pub target: AccountId,
}

impl ApprovalInner {
    pub fn new(
        parent_hash: &CryptoHash,
        parent_height: BlockHeight,
        target_height: BlockHeight,
    ) -> Self {
        if target_height == parent_height + 1 {
            ApprovalInner::Endorsement(*parent_hash)
        } else {
            ApprovalInner::Skip(parent_height)
        }
    }
}

impl Approval {
    pub fn new(
        parent_hash: CryptoHash,
        parent_height: BlockHeight,
        target_height: BlockHeight,
        signer: &ValidatorSigner,
    ) -> Self {
        let inner = ApprovalInner::new(&parent_hash, parent_height, target_height);

        let signature = signer.sign_bytes(&Approval::get_data_for_sig(&inner, target_height));
        Approval { inner, target_height, signature, account_id: signer.validator_id().clone() }
    }

    pub fn get_data_for_sig(inner: &ApprovalInner, target_height: BlockHeight) -> Vec<u8> {
        [borsh::to_vec(&inner).unwrap().as_ref(), target_height.to_le_bytes().as_ref()].concat()
    }
}

impl ApprovalMessage {
    pub fn new(approval: Approval, target: AccountId) -> Self {
        ApprovalMessage { approval, target }
    }
}

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV1 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed, split into two parts, one that is sent
    ///    to light clients, and the rest
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRest,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

impl BlockHeaderV1 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

/// V1 -> V2: Remove `chunks_included` from `inner_rest`
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV2 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed, split into two parts, one that is sent
    ///    to light clients, and the rest
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRestV2,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

/// V2 -> V3: Add `prev_height` to `inner_rest` and use new `ValidatorStake`
// Add `block_ordinal` to `inner_rest`
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV3 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed, split into two parts, one that is sent
    ///    to light clients, and the rest
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRestV3,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

/// V3 -> V4: Add hash of block body to inner_rest
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV4 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed, split into two parts, one that is sent
    ///    to light clients, and the rest
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRestV4,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

/// V4 -> V5: Add chunk_endorsements to inner_rest
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV5 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed, split into two parts, one that is sent
    ///    to light clients, and the rest
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRestV5,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

/// V5 -> V6: Add shard_split, remove challenges
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV6 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed.
    /// It's split into two parts: one that is sent to light clients,
    /// and the other which contains the rest of information.
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRestV6,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

/// V6 -> V7: Add spice fields
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV7 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed.
    /// It's split into two parts: one that is sent to light clients,
    /// and the other which contains the rest of information.
    pub inner_lite: BlockHeaderInnerLite,
    pub inner_rest: BlockHeaderInnerRestV7,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

/// V7 -> V8: Add `chunk_execution_root` to the inner lite
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
#[borsh(init = init, init_bounded = init_bounded)]
pub struct BlockHeaderV8 {
    pub prev_hash: CryptoHash,

    /// Inner part of the block header that gets hashed.
    /// It's split into two parts: one that is sent to light clients,
    /// and the other which contains the rest of information.
    pub inner_lite: BlockHeaderInnerLiteV2,
    pub inner_rest: BlockHeaderInnerRestV8,

    /// Signature of the block producer.
    pub signature: Signature,

    /// Cached value of hash for this block.
    #[borsh(skip)]
    pub hash: CryptoHash,
}

impl_init_bounded!(
    BlockHeaderV1,
    BlockHeaderV2,
    BlockHeaderV3,
    BlockHeaderV4,
    BlockHeaderV5,
    BlockHeaderV6,
    BlockHeaderV7,
    BlockHeaderV8,
);

impl BlockHeaderV2 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

impl BlockHeaderV3 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

impl BlockHeaderV4 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

impl BlockHeaderV5 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

impl BlockHeaderV6 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

impl BlockHeaderV7 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

impl BlockHeaderV8 {
    pub fn init(&mut self) {
        self.hash = BlockHeader::compute_hash(
            self.prev_hash,
            &borsh::to_vec(&self.inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&self.inner_rest).expect("Failed to serialize"),
        );
    }
}

/// Used in the BlockHeader::new_impl to specify the source of the block header signature.
enum SignatureSource<'a> {
    /// Use the given signer to sign a new block header.
    /// This variant is used only when some features are enabled. There is a warning
    /// because it's unused in the default configuration, where the features are disabled.
    #[allow(dead_code)]
    Signer(&'a ValidatorSigner),
    /// Use a previously-computed signature (for reconstructing an already-produced block header).
    Signature(Signature),
}

/// Versioned BlockHeader data structure.
/// For each next version, document what are the changes between versions.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    serde::Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    ProtocolSchema,
)]
pub enum BlockHeader {
    BlockHeaderV1(BlockHeaderV1),
    BlockHeaderV2(BlockHeaderV2),
    BlockHeaderV3(BlockHeaderV3),
    BlockHeaderV4(BlockHeaderV4),
    BlockHeaderV5(BlockHeaderV5),
    BlockHeaderV6(BlockHeaderV6),
    BlockHeaderV7(BlockHeaderV7),
    BlockHeaderV8(BlockHeaderV8),
}

impl BlockHeader {
    pub fn compute_inner_hash(inner_lite: &[u8], inner_rest: &[u8]) -> CryptoHash {
        let hash_lite = hash(inner_lite);
        let hash_rest = hash(inner_rest);
        combine_hash(&hash_lite, &hash_rest)
    }

    pub fn compute_hash(prev_hash: CryptoHash, inner_lite: &[u8], inner_rest: &[u8]) -> CryptoHash {
        let hash_inner = BlockHeader::compute_inner_hash(inner_lite, inner_rest);

        combine_hash(&hash_inner, &prev_hash)
    }

    /// Creates BlockHeader for a newly produced block.
    pub fn new(
        current_protocol_version: ProtocolVersion,
        latest_protocol_version: ProtocolVersion,
        height: BlockHeight,
        prev_hash: CryptoHash,
        block_body_hash: CryptoHash,
        prev_state_root: MerkleHash,
        prev_chunk_outgoing_receipts_root: MerkleHash,
        chunk_headers_root: MerkleHash,
        chunk_tx_root: MerkleHash,
        outcome_root: MerkleHash,
        timestamp: u64,
        random_value: CryptoHash,
        prev_validator_proposals: Vec<ValidatorStake>,
        chunk_mask: Vec<bool>,
        block_ordinal: NumBlocks,
        epoch_id: EpochId,
        next_epoch_id: EpochId,
        next_gas_price: Balance,
        total_supply: Balance,
        signer: &ValidatorSigner,
        last_final_block: CryptoHash,
        last_ds_final_block: CryptoHash,
        epoch_sync_data_hash: Option<CryptoHash>,
        approvals: Vec<Option<Box<Signature>>>,
        next_bp_hash: CryptoHash,
        block_merkle_root: CryptoHash,
        prev_height: BlockHeight,
        chunk_endorsements: Option<ChunkEndorsementsBitmap>,
        shard_split: Option<(ShardId, AccountId)>,
        prev_last_certified_block_epoch_id: Option<EpochId>,
        spice_chunk_endorsement_stats: Option<Vec<SpiceChunkEndorsementStats>>,
        chunk_execution_root: Option<CryptoHash>,
    ) -> Self {
        Self::new_impl(
            current_protocol_version,
            latest_protocol_version,
            height,
            prev_hash,
            block_body_hash,
            prev_state_root,
            prev_chunk_outgoing_receipts_root,
            chunk_headers_root,
            chunk_tx_root,
            outcome_root,
            timestamp,
            random_value,
            prev_validator_proposals,
            chunk_mask,
            block_ordinal,
            epoch_id,
            next_epoch_id,
            next_gas_price,
            total_supply,
            SignatureSource::Signer(signer),
            last_final_block,
            last_ds_final_block,
            epoch_sync_data_hash,
            approvals,
            next_bp_hash,
            block_merkle_root,
            prev_height,
            chunk_endorsements,
            shard_split,
            prev_last_certified_block_epoch_id,
            spice_chunk_endorsement_stats,
            chunk_execution_root,
        )
    }

    /// Creates a new BlockHeader from information in the view of an existing block.
    pub fn from_view(
        expected_hash: &CryptoHash,
        epoch_protocol_version: ProtocolVersion,
        height: BlockHeight,
        prev_hash: CryptoHash,
        block_body_hash: CryptoHash,
        prev_state_root: MerkleHash,
        prev_chunk_outgoing_receipts_root: MerkleHash,
        chunk_headers_root: MerkleHash,
        chunk_tx_root: MerkleHash,
        outcome_root: MerkleHash,
        timestamp: u64,
        random_value: CryptoHash,
        prev_validator_proposals: Vec<ValidatorStake>,
        chunk_mask: Vec<bool>,
        block_ordinal: NumBlocks,
        epoch_id: EpochId,
        next_epoch_id: EpochId,
        next_gas_price: Balance,
        total_supply: Balance,
        signature: Signature,
        last_final_block: CryptoHash,
        last_ds_final_block: CryptoHash,
        epoch_sync_data_hash: Option<CryptoHash>,
        approvals: Vec<Option<Box<Signature>>>,
        next_bp_hash: CryptoHash,
        block_merkle_root: CryptoHash,
        prev_height: BlockHeight,
        chunk_endorsements: Option<ChunkEndorsementsBitmap>,
        shard_split: Option<(ShardId, AccountId)>,
        prev_last_certified_block_epoch_id: Option<EpochId>,
        spice_chunk_endorsement_stats: Option<Vec<SpiceChunkEndorsementStats>>,
        chunk_execution_root: Option<CryptoHash>,
    ) -> Self {
        let header = Self::new_impl(
            epoch_protocol_version,
            epoch_protocol_version,
            height,
            prev_hash,
            block_body_hash,
            prev_state_root,
            prev_chunk_outgoing_receipts_root,
            chunk_headers_root,
            chunk_tx_root,
            outcome_root,
            timestamp,
            random_value,
            prev_validator_proposals,
            chunk_mask,
            block_ordinal,
            epoch_id,
            next_epoch_id,
            next_gas_price,
            total_supply,
            SignatureSource::Signature(signature),
            last_final_block,
            last_ds_final_block,
            epoch_sync_data_hash,
            approvals,
            next_bp_hash,
            block_merkle_root,
            prev_height,
            chunk_endorsements,
            shard_split,
            prev_last_certified_block_epoch_id,
            spice_chunk_endorsement_stats,
            chunk_execution_root,
        );
        // Note: We do not panic but only log if the hash of the created header does not match the expected hash (From the view)
        // because there are tests that check if we can downgrade a BlockHeader's view a previous version, in which case the hash
        // of the header changes.
        if header.hash() != expected_hash {
            tracing::debug!(height, header_hash=?header.hash(), ?expected_hash, "hash of the created header does not match expected hash");
        }
        header
    }

    /// Common logic for generating BlockHeader for different purposes, including new blocks, from views, and for genesis block
    fn new_impl(
        current_protocol_version: ProtocolVersion,
        latest_protocol_version: ProtocolVersion,
        height: BlockHeight,
        prev_hash: CryptoHash,
        block_body_hash: CryptoHash,
        prev_state_root: MerkleHash,
        prev_chunk_outgoing_receipts_root: MerkleHash,
        chunk_headers_root: MerkleHash,
        chunk_tx_root: MerkleHash,
        outcome_root: MerkleHash,
        timestamp: u64,
        random_value: CryptoHash,
        prev_validator_proposals: Vec<ValidatorStake>,
        chunk_mask: Vec<bool>,
        block_ordinal: NumBlocks,
        epoch_id: EpochId,
        next_epoch_id: EpochId,
        next_gas_price: Balance,
        total_supply: Balance,
        signature_source: SignatureSource,
        last_final_block: CryptoHash,
        last_ds_final_block: CryptoHash,
        epoch_sync_data_hash: Option<CryptoHash>,
        approvals: Vec<Option<Box<Signature>>>,
        next_bp_hash: CryptoHash,
        block_merkle_root: CryptoHash,
        prev_height: BlockHeight,
        chunk_endorsements: Option<ChunkEndorsementsBitmap>,
        shard_split: Option<(ShardId, AccountId)>,
        prev_last_certified_block_epoch_id: Option<EpochId>,
        spice_chunk_endorsement_stats: Option<Vec<SpiceChunkEndorsementStats>>,
        chunk_execution_root: Option<CryptoHash>,
    ) -> Self {
        let inner_lite = BlockHeaderInnerLite {
            height,
            epoch_id,
            next_epoch_id,
            prev_state_root,
            prev_outcome_root: outcome_root,
            timestamp,
            next_bp_hash,
            block_merkle_root,
        };

        let chunk_endorsements = chunk_endorsements.unwrap_or_else(|| {
            panic!(
                "BlockHeaderV5 (or newer) is enabled but chunk endorsement bitmap is not provided"
            )
        });

        if ProtocolFeature::Spice.enabled(current_protocol_version) {
            let prev_last_certified_block_epoch_id = prev_last_certified_block_epoch_id.expect(
                "BlockHeaderV8 requires prev_last_certified_block_epoch_id when Spice is enabled",
            );
            let spice_chunk_endorsement_stats = spice_chunk_endorsement_stats.expect(
                "BlockHeaderV8 requires spice_chunk_endorsement_stats when Spice is enabled",
            );
            let chunk_execution_root = chunk_execution_root
                .expect("BlockHeaderV8 requires chunk_execution_root when Spice is enabled");
            let inner_lite = BlockHeaderInnerLiteV2 {
                height,
                epoch_id,
                next_epoch_id,
                prev_state_root,
                prev_outcome_root: outcome_root,
                timestamp,
                next_bp_hash,
                block_merkle_root,
                chunk_execution_root,
            };
            let inner_rest = BlockHeaderInnerRestV8 {
                block_body_hash,
                prev_chunk_outgoing_receipts_root,
                chunk_headers_root,
                chunk_tx_root,
                random_value,
                prev_validator_proposals,
                chunk_mask,
                next_gas_price,
                total_supply,
                last_final_block,
                last_ds_final_block,
                block_ordinal,
                prev_height,
                epoch_sync_data_hash,
                approvals,
                latest_protocol_version,
                chunk_endorsements,
                shard_split,
                prev_last_certified_block_epoch_id,
                spice_chunk_endorsement_stats,
            };
            let (hash, signature) =
                Self::compute_hash_and_sign(signature_source, prev_hash, &inner_lite, &inner_rest);
            Self::BlockHeaderV8(BlockHeaderV8 {
                prev_hash,
                inner_lite,
                inner_rest,
                signature,
                hash,
            })
        } else {
            let inner_rest = BlockHeaderInnerRestV6 {
                block_body_hash,
                prev_chunk_outgoing_receipts_root,
                chunk_headers_root,
                chunk_tx_root,
                random_value,
                prev_validator_proposals,
                chunk_mask,
                next_gas_price,
                block_ordinal,
                total_supply,
                last_final_block,
                last_ds_final_block,
                prev_height,
                epoch_sync_data_hash,
                approvals,
                latest_protocol_version,
                chunk_endorsements,
                shard_split,
            };
            let (hash, signature) =
                Self::compute_hash_and_sign(signature_source, prev_hash, &inner_lite, &inner_rest);
            Self::BlockHeaderV6(BlockHeaderV6 {
                prev_hash,
                inner_lite,
                inner_rest,
                signature,
                hash,
            })
        }
    }

    /// Helper function for `new_impl` to compute the hash and signature of the hash from the block header parts.
    /// Exactly one of the `signer` and `signature` must be provided.
    /// If `signer` is given signs the header with given `prev_hash`, `inner_lite`, and `inner_rest` and returns the hash and signature of the header.
    /// If `signature` is given, uses the signature as is and only computes the hash.
    fn compute_hash_and_sign<L, T>(
        signature_source: SignatureSource,
        prev_hash: CryptoHash,
        inner_lite: &L,
        inner_rest: &T,
    ) -> (CryptoHash, Signature)
    where
        L: BorshSerialize + ?Sized,
        T: BorshSerialize + ?Sized,
    {
        let hash = BlockHeader::compute_hash(
            prev_hash,
            &borsh::to_vec(&inner_lite).expect("Failed to serialize"),
            &borsh::to_vec(&inner_rest).expect("Failed to serialize"),
        );
        match signature_source {
            SignatureSource::Signer(signer) => (hash, signer.sign_bytes(hash.as_ref())),
            SignatureSource::Signature(signature) => (hash, signature),
        }
    }

    pub fn genesis(
        genesis_protocol_version: ProtocolVersion,
        height: BlockHeight,
        state_root: MerkleHash,
        block_body_hash: CryptoHash,
        prev_chunk_outgoing_receipts_root: MerkleHash,
        chunk_headers_root: MerkleHash,
        chunk_tx_root: MerkleHash,
        num_shards: u64,
        timestamp: Utc,
        initial_gas_price: Balance,
        initial_total_supply: Balance,
        next_bp_hash: CryptoHash,
    ) -> Self {
        let chunks_included = if height == 0 { num_shards } else { 0 };
        let genesis_prev_last_certified_block_epoch_id =
            if ProtocolFeature::Spice.enabled(genesis_protocol_version) {
                Some(EpochId::default())
            } else {
                None
            };
        let genesis_spice_chunk_endorsement_stats =
            if ProtocolFeature::Spice.enabled(genesis_protocol_version) {
                Some(Vec::new())
            } else {
                None
            };
        let genesis_chunk_execution_root =
            if ProtocolFeature::Spice.enabled(genesis_protocol_version) {
                Some(CryptoHash::default())
            } else {
                None
            };
        Self::new_impl(
            genesis_protocol_version,
            genesis_protocol_version,
            height,
            CryptoHash::default(), // prev_hash
            block_body_hash,
            state_root,
            prev_chunk_outgoing_receipts_root,
            chunk_headers_root,
            chunk_tx_root,
            CryptoHash::default(), // prev_outcome_root
            timestamp.unix_timestamp_nanos() as u64,
            CryptoHash::default(),                // random_value
            vec![],                               // prev_validator_proposals
            vec![true; chunks_included as usize], // chunk_mask
            1, // block_ordinal. It is guaranteed that Chain has the only Block which is Genesis
            EpochId::default(), // epoch_id
            EpochId::default(), // next_epoch_id
            initial_gas_price,
            initial_total_supply,
            SignatureSource::Signature(Signature::empty(KeyType::ED25519)),
            CryptoHash::default(), // last_final_block
            CryptoHash::default(), // last_ds_final_block
            None,   // epoch_sync_data_hash. Epoch Sync cannot be executed up to Genesis
            vec![], // approvals
            next_bp_hash,
            CryptoHash::default(), // block_merkle_root,
            0,                     // prev_height
            Some(ChunkEndorsementsBitmap::genesis()),
            None, // shard_split
            genesis_prev_last_certified_block_epoch_id,
            genesis_spice_chunk_endorsement_stats,
            genesis_chunk_execution_root,
        )
    }

    #[inline]
    pub fn is_genesis(&self) -> bool {
        self.prev_hash() == &CryptoHash::default()
    }

    #[inline]
    pub fn hash(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.hash,
            BlockHeader::BlockHeaderV2(header) => &header.hash,
            BlockHeader::BlockHeaderV3(header) => &header.hash,
            BlockHeader::BlockHeaderV4(header) => &header.hash,
            BlockHeader::BlockHeaderV5(header) => &header.hash,
            BlockHeader::BlockHeaderV6(header) => &header.hash,
            BlockHeader::BlockHeaderV7(header) => &header.hash,
            BlockHeader::BlockHeaderV8(header) => &header.hash,
        }
    }

    #[inline]
    pub fn prev_hash(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV2(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV3(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV4(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV5(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV6(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV7(header) => &header.prev_hash,
            BlockHeader::BlockHeaderV8(header) => &header.prev_hash,
        }
    }

    #[inline]
    pub fn signature(&self) -> &Signature {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.signature,
            BlockHeader::BlockHeaderV2(header) => &header.signature,
            BlockHeader::BlockHeaderV3(header) => &header.signature,
            BlockHeader::BlockHeaderV4(header) => &header.signature,
            BlockHeader::BlockHeaderV5(header) => &header.signature,
            BlockHeader::BlockHeaderV6(header) => &header.signature,
            BlockHeader::BlockHeaderV7(header) => &header.signature,
            BlockHeader::BlockHeaderV8(header) => &header.signature,
        }
    }

    #[inline]
    pub fn height(&self) -> BlockHeight {
        match self {
            BlockHeader::BlockHeaderV1(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV2(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV3(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.height,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.height,
        }
    }

    #[inline]
    pub fn prev_height(&self) -> Option<BlockHeight> {
        match self {
            BlockHeader::BlockHeaderV1(_) => None,
            BlockHeader::BlockHeaderV2(_) => None,
            BlockHeader::BlockHeaderV3(header) => Some(header.inner_rest.prev_height),
            BlockHeader::BlockHeaderV4(header) => Some(header.inner_rest.prev_height),
            BlockHeader::BlockHeaderV5(header) => Some(header.inner_rest.prev_height),
            BlockHeader::BlockHeaderV6(header) => Some(header.inner_rest.prev_height),
            BlockHeader::BlockHeaderV7(header) => Some(header.inner_rest.prev_height),
            BlockHeader::BlockHeaderV8(header) => Some(header.inner_rest.prev_height),
        }
    }

    #[inline]
    pub fn epoch_id(&self) -> &EpochId {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV2(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV3(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV4(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV5(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV6(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV7(header) => &header.inner_lite.epoch_id,
            BlockHeader::BlockHeaderV8(header) => &header.inner_lite.epoch_id,
        }
    }

    #[inline]
    pub fn next_epoch_id(&self) -> &EpochId {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV2(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV3(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV4(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV5(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV6(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV7(header) => &header.inner_lite.next_epoch_id,
            BlockHeader::BlockHeaderV8(header) => &header.inner_lite.next_epoch_id,
        }
    }

    #[inline]
    pub fn prev_state_root(&self) -> &MerkleHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV2(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV3(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV4(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV5(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV6(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV7(header) => &header.inner_lite.prev_state_root,
            BlockHeader::BlockHeaderV8(header) => &header.inner_lite.prev_state_root,
        }
    }

    #[inline]
    pub fn prev_chunk_outgoing_receipts_root(&self) -> &MerkleHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV2(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV3(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV4(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV5(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV6(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV7(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
            BlockHeader::BlockHeaderV8(header) => {
                &header.inner_rest.prev_chunk_outgoing_receipts_root
            }
        }
    }

    #[inline]
    pub fn chunk_headers_root(&self) -> &MerkleHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.chunk_headers_root,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.chunk_headers_root,
        }
    }

    #[inline]
    pub fn chunk_tx_root(&self) -> &MerkleHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.chunk_tx_root,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.chunk_tx_root,
        }
    }

    pub fn chunks_included(&self) -> u64 {
        let mask = match self {
            BlockHeader::BlockHeaderV1(header) => return header.inner_rest.chunks_included,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.chunk_mask,
        };
        mask.iter().map(|&x| u64::from(x)).sum::<u64>()
    }

    #[inline]
    pub fn outcome_root(&self) -> &MerkleHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV2(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV3(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV4(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV5(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV6(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV7(header) => &header.inner_lite.prev_outcome_root,
            BlockHeader::BlockHeaderV8(header) => &header.inner_lite.prev_outcome_root,
        }
    }

    #[inline]
    pub fn block_body_hash(&self) -> Option<CryptoHash> {
        match self {
            BlockHeader::BlockHeaderV1(_) => None,
            BlockHeader::BlockHeaderV2(_) => None,
            BlockHeader::BlockHeaderV3(_) => None,
            BlockHeader::BlockHeaderV4(header) => Some(header.inner_rest.block_body_hash),
            BlockHeader::BlockHeaderV5(header) => Some(header.inner_rest.block_body_hash),
            BlockHeader::BlockHeaderV6(header) => Some(header.inner_rest.block_body_hash),
            BlockHeader::BlockHeaderV7(header) => Some(header.inner_rest.block_body_hash),
            BlockHeader::BlockHeaderV8(header) => Some(header.inner_rest.block_body_hash),
        }
    }

    #[inline]
    pub fn raw_timestamp(&self) -> u64 {
        match self {
            BlockHeader::BlockHeaderV1(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV2(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV3(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.timestamp,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.timestamp,
        }
    }

    #[inline]
    pub fn prev_validator_proposals(&self) -> ValidatorStakeIter<'_> {
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                ValidatorStakeIter::v1(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV2(header) => {
                ValidatorStakeIter::v1(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV3(header) => {
                ValidatorStakeIter::new(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV4(header) => {
                ValidatorStakeIter::new(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV5(header) => {
                ValidatorStakeIter::new(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV6(header) => {
                ValidatorStakeIter::new(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV7(header) => {
                ValidatorStakeIter::new(&header.inner_rest.prev_validator_proposals)
            }
            BlockHeader::BlockHeaderV8(header) => {
                ValidatorStakeIter::new(&header.inner_rest.prev_validator_proposals)
            }
        }
    }

    #[inline]
    pub fn chunk_mask(&self) -> &[bool] {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.chunk_mask,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.chunk_mask,
        }
    }

    #[inline]
    pub fn block_ordinal(&self) -> NumBlocks {
        match self {
            BlockHeader::BlockHeaderV1(_) => 0, // not applicable
            BlockHeader::BlockHeaderV2(_) => 0, // not applicable
            BlockHeader::BlockHeaderV3(header) => header.inner_rest.block_ordinal,
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.block_ordinal,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.block_ordinal,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.block_ordinal,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.block_ordinal,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.block_ordinal,
        }
    }

    #[inline]
    pub fn next_gas_price(&self) -> Balance {
        match self {
            BlockHeader::BlockHeaderV1(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV2(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV3(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.next_gas_price,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.next_gas_price,
        }
    }

    #[inline]
    pub fn total_supply(&self) -> Balance {
        match self {
            BlockHeader::BlockHeaderV1(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV2(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV3(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.total_supply,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.total_supply,
        }
    }

    #[inline]
    pub fn random_value(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.random_value,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.random_value,
        }
    }

    #[inline]
    pub fn last_final_block(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.last_final_block,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.last_final_block,
        }
    }

    #[inline]
    /// Get the hash of what will be considered the last final block after a new block with
    /// `target_height` is produced on top of this (`self`) block.
    pub fn last_final_block_for_height(&self, target_height: BlockHeight) -> &CryptoHash {
        if target_height == self.height() + 1 && self.last_ds_final_block() == self.prev_hash() {
            self.prev_hash()
        } else {
            self.last_final_block()
        }
    }

    #[inline]
    pub fn last_ds_final_block(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.last_ds_final_block,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.last_ds_final_block,
        }
    }

    #[inline]
    pub fn next_bp_hash(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV2(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV3(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV4(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV5(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV6(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV7(header) => &header.inner_lite.next_bp_hash,
            BlockHeader::BlockHeaderV8(header) => &header.inner_lite.next_bp_hash,
        }
    }

    #[inline]
    pub fn block_merkle_root(&self) -> &CryptoHash {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV2(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV3(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV4(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV5(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV6(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV7(header) => &header.inner_lite.block_merkle_root,
            BlockHeader::BlockHeaderV8(header) => &header.inner_lite.block_merkle_root,
        }
    }

    #[inline]
    pub fn epoch_sync_data_hash(&self) -> Option<CryptoHash> {
        match self {
            BlockHeader::BlockHeaderV1(_) => None,
            BlockHeader::BlockHeaderV2(_) => None,
            BlockHeader::BlockHeaderV3(header) => header.inner_rest.epoch_sync_data_hash,
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.epoch_sync_data_hash,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.epoch_sync_data_hash,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.epoch_sync_data_hash,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.epoch_sync_data_hash,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.epoch_sync_data_hash,
        }
    }

    #[inline]
    pub fn approvals(&self) -> &[Option<Box<Signature>>] {
        match self {
            BlockHeader::BlockHeaderV1(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV2(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV3(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV4(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV5(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV6(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV7(header) => &header.inner_rest.approvals,
            BlockHeader::BlockHeaderV8(header) => &header.inner_rest.approvals,
        }
    }

    /// Verifies that given public key produced the block.
    pub fn verify_block_producer(&self, public_key: &PublicKey) -> bool {
        self.signature().verify(self.hash().as_ref(), public_key)
    }

    pub fn timestamp(&self) -> Utc {
        Utc::from_unix_timestamp_nanos(self.raw_timestamp() as i128).unwrap()
    }

    pub fn num_approvals(&self) -> u64 {
        self.approvals().iter().filter(|x| x.is_some()).count() as u64
    }

    pub fn verify_chunks_included(&self) -> bool {
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                header.inner_rest.chunk_mask.iter().map(|&x| u64::from(x)).sum::<u64>()
                    == header.inner_rest.chunks_included
            }
            BlockHeader::BlockHeaderV2(_header) => true,
            BlockHeader::BlockHeaderV3(_header) => true,
            BlockHeader::BlockHeaderV4(_header) => true,
            BlockHeader::BlockHeaderV5(_header) => true,
            BlockHeader::BlockHeaderV6(_header) => true,
            BlockHeader::BlockHeaderV7(_header) => true,
            BlockHeader::BlockHeaderV8(_header) => true,
        }
    }

    #[inline]
    pub fn latest_protocol_version(&self) -> u32 {
        match self {
            BlockHeader::BlockHeaderV1(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV2(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV3(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.latest_protocol_version,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.latest_protocol_version,
        }
    }

    pub fn inner_lite_bytes(&self) -> Vec<u8> {
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV2(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV3(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV4(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV5(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV6(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV7(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV8(header) => {
                borsh::to_vec(&header.inner_lite).expect("Failed to serialize")
            }
        }
    }

    pub fn inner_rest_bytes(&self) -> Vec<u8> {
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV2(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV3(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV4(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV5(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV6(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV7(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
            BlockHeader::BlockHeaderV8(header) => {
                borsh::to_vec(&header.inner_rest).expect("Failed to serialize")
            }
        }
    }

    #[inline]
    pub fn chunk_endorsements(&self) -> Option<&ChunkEndorsementsBitmap> {
        match self {
            BlockHeader::BlockHeaderV1(_) => None,
            BlockHeader::BlockHeaderV2(_) => None,
            BlockHeader::BlockHeaderV3(_) => None,
            BlockHeader::BlockHeaderV4(_) => None,
            BlockHeader::BlockHeaderV5(header) => Some(&header.inner_rest.chunk_endorsements),
            BlockHeader::BlockHeaderV6(header) => Some(&header.inner_rest.chunk_endorsements),
            BlockHeader::BlockHeaderV7(header) => Some(&header.inner_rest.chunk_endorsements),
            BlockHeader::BlockHeaderV8(header) => Some(&header.inner_rest.chunk_endorsements),
        }
    }

    /// Merkle root over the block's certified chunk execution results.
    /// `None` for non-spice headers.
    #[inline]
    pub fn chunk_execution_root(&self) -> Option<CryptoHash> {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_)
            | BlockHeader::BlockHeaderV4(_)
            | BlockHeader::BlockHeaderV5(_)
            | BlockHeader::BlockHeaderV6(_)
            | BlockHeader::BlockHeaderV7(_) => None,
            BlockHeader::BlockHeaderV8(header) => Some(header.inner_lite.chunk_execution_root),
        }
    }

    /// As challenges are now deprecated and not supported, a valid block should
    /// not have challenges.
    pub fn challenges_present(&self) -> bool {
        #[allow(deprecated)]
        let (challenges_root, challenges_result) = match self {
            Self::BlockHeaderV1(header) => {
                (&header.inner_rest.challenges_root, &header.inner_rest.challenges_result)
            }
            Self::BlockHeaderV2(header) => {
                (&header.inner_rest.challenges_root, &header.inner_rest.challenges_result)
            }
            Self::BlockHeaderV3(header) => {
                (&header.inner_rest.challenges_root, &header.inner_rest.challenges_result)
            }
            Self::BlockHeaderV4(header) => {
                (&header.inner_rest.challenges_root, &header.inner_rest.challenges_result)
            }
            Self::BlockHeaderV5(header) => {
                (&header.inner_rest.challenges_root, &header.inner_rest.challenges_result)
            }
            Self::BlockHeaderV6(_) => return false,
            Self::BlockHeaderV7(_) => return false,
            Self::BlockHeaderV8(_) => return false,
        };

        !challenges_result.is_empty() || challenges_root != &MerkleHash::default()
    }

    /// Shard ID and boundary account for the upcoming resharding.
    /// This field may be set only for the last block of an epoch.
    /// Split proposed at the end of epoch N will be effective since the beginning of epoch N+2.
    #[inline]
    pub fn shard_split(&self) -> Option<&(ShardId, AccountId)> {
        match self {
            BlockHeader::BlockHeaderV1(_) => None,
            BlockHeader::BlockHeaderV2(_) => None,
            BlockHeader::BlockHeaderV3(_) => None,
            BlockHeader::BlockHeaderV4(_) => None,
            BlockHeader::BlockHeaderV5(_) => None,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.shard_split.as_ref(),
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.shard_split.as_ref(),
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.shard_split.as_ref(),
        }
    }

    /// Epoch ID of the last block whose spice execution results are certified.
    /// Returns `None` for header versions prior to V7.
    #[inline]
    pub fn prev_last_certified_block_epoch_id(&self) -> Option<&EpochId> {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_)
            | BlockHeader::BlockHeaderV4(_)
            | BlockHeader::BlockHeaderV5(_)
            | BlockHeader::BlockHeaderV6(_) => None,
            BlockHeader::BlockHeaderV7(header) => {
                Some(&header.inner_rest.prev_last_certified_block_epoch_id)
            }
            BlockHeader::BlockHeaderV8(header) => {
                Some(&header.inner_rest.prev_last_certified_block_epoch_id)
            }
        }
    }

    /// Set only on the last block of an epoch; `None` before header V7.
    /// See `SpiceChunkEndorsementStats`.
    #[inline]
    pub fn spice_chunk_endorsement_stats(&self) -> Option<&[SpiceChunkEndorsementStats]> {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_)
            | BlockHeader::BlockHeaderV4(_)
            | BlockHeader::BlockHeaderV5(_)
            | BlockHeader::BlockHeaderV6(_) => None,
            BlockHeader::BlockHeaderV7(header) => {
                Some(&header.inner_rest.spice_chunk_endorsement_stats)
            }
            BlockHeader::BlockHeaderV8(header) => {
                Some(&header.inner_rest.spice_chunk_endorsement_stats)
            }
        }
    }

    /// Returns true if the header is a spice-protocol header (V8 or later).
    #[inline]
    pub fn is_spice(&self) -> bool {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_)
            | BlockHeader::BlockHeaderV4(_)
            | BlockHeader::BlockHeaderV5(_)
            | BlockHeader::BlockHeaderV6(_)
            | BlockHeader::BlockHeaderV7(_) => false,
            BlockHeader::BlockHeaderV8(_) => true,
        }
    }
}

pub fn compute_bp_hash_from_validator_stakes(
    validator_stakes: &Vec<ValidatorStake>,
    use_versioned_bp_hash_format: bool,
) -> CryptoHash {
    if use_versioned_bp_hash_format {
        CryptoHash::hash_borsh_iter(validator_stakes)
    } else {
        debug_assert!(
            validator_stakes.iter().all(|stake| stake.pq_key_hash().is_none()),
            "the legacy bp hash format cannot carry a post-quantum key hash"
        );
        let stakes = validator_stakes.into_iter().map(|stake| stake.clone().into_v1());
        CryptoHash::hash_borsh_iter(stakes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{
        assert_bounded_decode_matches_plain, assert_bounded_decode_matches_plain_on_truncations,
    };
    use crate::version::PROTOCOL_VERSION;

    #[test]
    fn test_block_header_with_shard_split_bounded_decode_matches_plain() {
        let hash = CryptoHash::default();
        let mut header = BlockHeader::genesis(
            PROTOCOL_VERSION,
            0,
            hash,
            hash,
            hash,
            hash,
            hash,
            1,
            Utc::UNIX_EPOCH,
            Balance::ZERO,
            Balance::ZERO,
            hash,
        );
        header.set_shard_split(Some((ShardId::new(1), "split.near".parse().unwrap())));
        header.init();
        let bytes = borsh::to_vec(&header).unwrap();
        let decoded = assert_bounded_decode_matches_plain::<BlockHeader>(&bytes).unwrap();
        assert_eq!(decoded, header);
        assert_bounded_decode_matches_plain_on_truncations::<BlockHeader>(&bytes);
    }
}
