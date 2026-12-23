use near_crypto::PublicKeyOrHandle;
use near_primitives::block::BlockValidityError;
use near_primitives::challenge::{ChunkProofs, MaybeEncodedShardChunk};
use near_primitives::errors::{
    ActionsValidationError, ChunkAccessError, EpochError, InvalidSpiceCoreStatementsError,
    StorageError,
};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayoutError;
use near_primitives::sharding::{BadHeaderForProtocolVersionError, ChunkHash, ShardChunkHeader};
use near_primitives::types::{AccountId, BlockHeight, EpochId, ShardId, ShardIndex};
use near_time::Utc;
use std::io;

#[derive(thiserror::Error, Debug)]
pub enum QueryError {
    #[error("Account ID {requested_account_id} is invalid")]
    InvalidAccount {
        requested_account_id: near_primitives::types::AccountId,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("Account {requested_account_id} does not exist while viewing")]
    UnknownAccount {
        requested_account_id: near_primitives::types::AccountId,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("account {requested_account_id} exists but is not initialized")]
    UninitializedAccount {
        requested_account_id: AccountId,
        block_height: BlockHeight,
        block_hash: CryptoHash,
    },
    #[error("invalid state init: {error}")]
    InvalidStateInit {
        error: Box<ActionsValidationError>,
        block_height: BlockHeight,
        block_hash: CryptoHash,
    },
    #[error(
        "Contract code for contract ID {contract_account_id} has never been observed on the node"
    )]
    NoContractCode {
        contract_account_id: near_primitives::types::AccountId,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("Access key for public key {public_key} does not exist while viewing")]
    UnknownAccessKey {
        public_key: PublicKeyOrHandle,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("Gas key for public key {public_key} does not exist while viewing")]
    UnknownGasKey {
        public_key: PublicKeyOrHandle,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error(
        "Account {requested_account_id} has more than {limit} access keys; use a paginated view_access_key_list request"
    )]
    TooManyAccessKeys {
        requested_account_id: near_primitives::types::AccountId,
        limit: u32,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("Internal error occurred: {error_message}")]
    InternalError {
        error_message: String,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("Function call returned an error: {error_message}")]
    ContractExecutionError {
        error_message: String,
        error: near_primitives::errors::FunctionCallError,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("The contract refused the external call: {error:?}")]
    ExternalCallRefused {
        error: Box<near_primitives::errors::TxExecutionError>,
        /// The logs of the contract's run. Empty for a call refused before its run.
        logs: Vec<String>,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error("The state of account {requested_account_id} is too large")]
    TooLargeContractState {
        requested_account_id: near_primitives::types::AccountId,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
    #[error(
        "Global contract code with identifier {identifier:?} has never been observed on the node"
    )]
    NoGlobalContractCode {
        identifier: near_primitives::action::GlobalContractIdentifier,
        block_height: near_primitives::types::BlockHeight,
        block_hash: near_primitives::hash::CryptoHash,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The block is already known
    #[error("Block is known: {0}")]
    BlockKnown(#[from] BlockKnownError),
    #[error("Too many blocks being processed")]
    TooManyProcessingBlocks,
    /// Orphan block.
    #[error("Orphan")]
    Orphan,
    /// Chunk is missing.
    #[error("Chunk Missing (unavailable on the node): {0:?}")]
    ChunkMissing(ChunkHash),
    /// Chunks missing with header info.
    #[error("Chunks Missing: {0:?}")]
    ChunksMissing(Vec<ShardChunkHeader>),
    /// Block is pending optimistic block execution.
    #[error("Block Pending Optimistic Execution")]
    BlockPendingOptimisticExecution,
    /// Block time is before parent block time.
    #[error("Invalid Block Time: block time {1} before previous {0}")]
    InvalidBlockPastTime(Utc, Utc),
    /// Block time is from too much in the future.
    #[error("Invalid Block Time: Too far in the future: {0}")]
    InvalidBlockFutureTime(Utc),
    /// Block height is invalid (not previous + 1).
    #[error("Invalid Block Height {0}")]
    InvalidBlockHeight(BlockHeight),
    /// Invalid block proposed signature.
    #[error("Invalid Block Proposer Signature")]
    InvalidBlockProposer,
    /// Invalid state root hash.
    #[error("Invalid State Root Hash")]
    InvalidStateRoot,
    /// Invalid merkle root hash.
    #[error("Invalid Chunk Encoded Merkle Root Hash")]
    InvalidChunkEncodedMerkleRoot,
    /// Invalid merkle root hash.
    #[error("Invalid Chunk Encoded Merkle Length")]
    InvalidChunkEncodedLength,
    /// Invalid block tx root hash.
    #[error("Invalid Block Tx Root Hash")]
    InvalidTxRoot,
    /// Invalid chunk receipts root hash.
    #[error("Invalid Chunk Receipts Root Hash")]
    InvalidChunkReceiptsRoot,
    /// Invalid chunk headers root hash.
    #[error("Invalid Chunk Headers Root Hash")]
    InvalidChunkHeadersRoot,
    /// Invalid chunk tx root hash.
    #[error("Invalid Chunk Tx Root Hash")]
    InvalidChunkTxRoot,
    /// Invalid receipts proof.
    #[error("Invalid Receipts Proof")]
    InvalidReceiptsProof,
    /// An incoming receipt failed validation.
    #[error("Invalid Receipt: {0}")]
    InvalidReceipt(String),
    /// Invalid outcomes proof.
    #[error("Invalid Outcomes Proof")]
    InvalidOutcomesProof,
    /// Invalid state payload on state sync.
    #[error("Invalid State Payload")]
    InvalidStatePayload,
    /// Invalid transactions in the block.
    #[error("Invalid Transactions")]
    InvalidTransactions,
    /// Invalid challenge (wrong signature or format).
    #[error("Invalid Challenge")]
    InvalidChallenge,
    /// Incorrect number of chunk headers
    #[error("Incorrect Number of Chunk Headers")]
    IncorrectNumberOfChunkHeaders,
    /// Invalid chunk.
    #[error("Invalid Chunk")]
    InvalidChunk(String),
    /// One of the chunks has invalid transactions order
    #[error("Invalid Chunk Transactions Order")]
    InvalidChunkTransactionsOrder(Box<MaybeEncodedShardChunk>),
    /// One of the chunks has invalid proofs
    #[error("Invalid Chunk Proofs")]
    InvalidChunkProofs(Box<ChunkProofs>),
    #[error("Invalid Chunk State Witness: {0}")]
    InvalidChunkStateWitness(String),
    #[error("Invalid Partial Chunk State Witness: {0}")]
    InvalidPartialChunkStateWitness(String),
    #[error("Invalid Chunk Endorsement")]
    InvalidChunkEndorsement,
    /// Invalid chunk mask
    #[error("Invalid Chunk Endorsement Bitmap")]
    InvalidChunkEndorsementBitmap(String),
    /// Invalid chunk mask
    #[error("Invalid Chunk Mask")]
    InvalidChunkMask,
    /// Invalid epoch hash
    #[error("Invalid Epoch Hash")]
    InvalidEpochHash,
    /// `next_bp_hash` doesn't correspond to the actual next block producers set
    #[error("Invalid Next BP Hash")]
    InvalidNextBPHash,
    /// The block has a protocol version that's outdated
    #[error("Invalid protocol version")]
    InvalidProtocolVersion,
    /// The block doesn't have approvals from 50% of the block producers
    #[error("Not enough approvals")]
    NotEnoughApprovals,
    /// The information about the last final block is incorrect
    #[error("Invalid finality info")]
    InvalidFinalityInfo,
    /// Invalid validator proposals in the block.
    #[error("Invalid Validator Proposals")]
    InvalidValidatorProposals,
    /// Invalid Signature
    #[error("Invalid Signature")]
    InvalidSignature,
    /// Invalid Approvals
    #[error("Invalid Approvals")]
    InvalidApprovals,
    /// Invalid Gas Limit
    #[error("Invalid Gas Limit")]
    InvalidGasLimit,
    /// Invalid Gas Price
    #[error("Invalid Gas Price")]
    InvalidGasPrice,
    /// Invalid Gas Used
    #[error("Invalid Gas Used")]
    InvalidGasUsed,
    /// Invalid Balance Burnt
    #[error("Invalid Balance Burnt")]
    InvalidBalanceBurnt,
    /// Invalid Total Supply
    #[error("Invalid Total Supply")]
    InvalidTotalSupply,
    /// Invalid Congestion Info
    #[error("Invalid Congestion Info: {0}")]
    InvalidCongestionInfo(String),
    /// Invalid bandwidth requests
    #[error("Invalid bandwidth requests - chunk extra doesn't match chunk header: {0}")]
    InvalidBandwidthRequests(String),
    /// Invalid proposed_split in chunk header
    #[error("Invalid proposed_split in chunk header: {0}")]
    InvalidChunkHeaderShardSplit(String),
    /// Invalid shard_split in block header
    #[error("Invalid shard_split in block header: {0}")]
    InvalidBlockHeaderShardSplit(String),
    /// Invalid shard id
    #[error("Shard id {0} does not exist")]
    InvalidShardId(ShardId),
    #[error("Shard index {0} does not exist")]
    InvalidShardIndex(ShardIndex),
    #[error("Shard id {0} does not have a parent")]
    NoParentShardId(ShardId),
    #[error("Cannot derive shard layout")]
    CannotDeriveLayout,
    /// Invalid shard id
    #[error("Invalid state request: {0}")]
    InvalidStateRequest(String),
    /// Invalid VRF proof, or incorrect random_output in the header
    #[error("Invalid Randomness Beacon Output")]
    InvalidRandomnessBeaconOutput,
    /// Invalid block merkle root.
    #[error("Invalid Block Merkle Root")]
    InvalidBlockMerkleRoot,
    /// Invalid block ordinal.
    #[error("Invalid Block Ordinal")]
    InvalidBlockOrdinal,
    /// Invalid epoch sync data hash.
    #[error("Invalid Epoch Sync Data Hash")]
    InvalidEpochSyncDataHash,
    /// Invalid split shard ids.
    #[error("Invalid Split Shard Ids when resharding. shard_id: {0}, parent_shard_id: {1}")]
    InvalidSplitShardsIds(ShardId, ShardId),
    /// Someone is not a validator. Usually happens in signature verification
    #[error("Not A Validator: {0}")]
    NotAValidator(String),
    /// Someone is not a chunk validator. Happens if we're asked to validate a chunk we're not
    /// supposed to validate, or to verify a chunk approval signed by a validator that isn't
    /// supposed to validate the chunk.
    #[error("Not A Chunk Validator")]
    NotAChunkValidator,
    /// Validator error.
    #[error("Validator Error: {0}")]
    ValidatorError(String),
    /// Epoch out of bounds. Usually if received block is too far in the future or alternative fork.
    #[error("Epoch Out Of Bounds: {:?}", _0)]
    EpochOutOfBounds(EpochId),
    /// Block cannot be finalized.
    #[error("Block cannot be finalized")]
    CannotBeFinalized,
    /// IO Error.
    #[error("IO Error: {0}")]
    IOErr(#[from] io::Error),
    /// Not found record in the DB.
    #[error("DB Not Found Error: {0}")]
    DBNotFoundErr(String),
    /// Storage error. Used for internal passing the error.
    #[error("Storage Error: {0}")]
    StorageError(#[from] StorageError),
    /// GC error.
    #[error("GC Error: {0}")]
    GCError(String),
    /// Resharding error.
    #[error("Resharding Error: {0}")]
    ReshardingError(String),
    /// EpochSyncProof validation error.
    #[error("EpochSyncProof Validation Error: {0}")]
    InvalidEpochSyncProof(String),
    /// Invalid chunk header version for protocol version
    #[error(transparent)]
    BadHeaderForProtocolVersion(#[from] BadHeaderForProtocolVersionError),
    /// Invalid spice core statements in block.
    #[error("Invalid spice core statements in block: {0}")]
    InvalidSpiceCoreStatements(#[from] Box<InvalidSpiceCoreStatementsError>),
    /// `prev_last_certified_block_epoch_id` on a spice block header doesn't
    /// match the epoch id of the last fully certified block as of prev.
    #[error("Invalid prev_last_certified_block_epoch_id: {0}")]
    InvalidPrevLastCertifiedBlockEpochId(String),
    /// `spice_chunk_endorsement_stats` on a spice block header doesn't match the
    /// value recomputed from the chain.
    #[error("Invalid spice_chunk_endorsement_stats: {0}")]
    InvalidSpiceChunkEndorsementStats(String),
    /// `chunk_execution_root` on a spice block header doesn't match the merkle
    /// root recomputed from the block's certified chunk execution results.
    #[error("Invalid chunk_execution_root: {0}")]
    InvalidChunkExecutionRoot(String),
    /// Anything else
    #[error("Other Error: {0}")]
    Other(String),
}

/// For now StorageError can happen at any time from ViewClient because of
/// the used isolation level + running ViewClient in a separate thread.
pub trait LogTransientStorageError {
    fn log_storage_error(self, message: &str) -> Self;
}

impl<T> LogTransientStorageError for Result<T, Error> {
    fn log_storage_error(self, message: &str) -> Self {
        if let Err(err) = &self {
            tracing::error!(target: "chain", %message, ?err, "transient storage error");
        }
        self
    }
}

impl Error {
    pub fn is_bad_data(&self) -> bool {
        match self {
            Error::BlockKnown(_)
            | Error::TooManyProcessingBlocks
            | Error::Orphan
            | Error::ChunkMissing(_)
            | Error::ChunksMissing(_)
            | Error::BlockPendingOptimisticExecution
            | Error::IOErr(_)
            | Error::Other(_)
            | Error::ValidatorError(_)
            | Error::EpochOutOfBounds(_)
            | Error::CannotBeFinalized
            | Error::StorageError(_)
            | Error::GCError(_)
            | Error::ReshardingError(_)
            | Error::DBNotFoundErr(_) => false,
            Error::InvalidBlockPastTime(_, _)
            | Error::InvalidBlockFutureTime(_)
            | Error::InvalidBlockHeight(_)
            | Error::InvalidBlockProposer
            | Error::InvalidChunk(_)
            | Error::InvalidChunkTransactionsOrder(_)
            | Error::InvalidChunkProofs(_)
            | Error::InvalidChunkStateWitness(_)
            | Error::InvalidPartialChunkStateWitness(_)
            | Error::InvalidChunkEndorsement
            | Error::InvalidChunkEndorsementBitmap(_)
            | Error::InvalidChunkMask
            | Error::InvalidStateRoot
            | Error::InvalidChunkEncodedMerkleRoot
            | Error::InvalidChunkEncodedLength
            | Error::InvalidTxRoot
            | Error::InvalidChunkReceiptsRoot
            | Error::InvalidOutcomesProof
            | Error::InvalidChunkHeadersRoot
            | Error::InvalidChunkTxRoot
            | Error::InvalidReceiptsProof
            | Error::InvalidReceipt(_)
            | Error::InvalidStatePayload
            | Error::InvalidTransactions
            | Error::InvalidChallenge
            | Error::InvalidSplitShardsIds(_, _)
            | Error::IncorrectNumberOfChunkHeaders
            | Error::InvalidEpochHash
            | Error::InvalidEpochSyncProof(_)
            | Error::InvalidNextBPHash
            | Error::NotEnoughApprovals
            | Error::InvalidFinalityInfo
            | Error::InvalidValidatorProposals
            | Error::InvalidSignature
            | Error::InvalidApprovals
            | Error::InvalidGasLimit
            | Error::InvalidGasPrice
            | Error::InvalidGasUsed
            | Error::InvalidBalanceBurnt
            | Error::InvalidTotalSupply
            | Error::InvalidCongestionInfo(_)
            | Error::InvalidBandwidthRequests(_)
            | Error::InvalidChunkHeaderShardSplit(_)
            | Error::InvalidBlockHeaderShardSplit(_)
            | Error::InvalidShardId(_)
            | Error::InvalidShardIndex(_)
            | Error::NoParentShardId(_)
            | Error::CannotDeriveLayout
            | Error::InvalidStateRequest(_)
            | Error::InvalidRandomnessBeaconOutput
            | Error::InvalidBlockMerkleRoot
            | Error::InvalidBlockOrdinal
            | Error::InvalidEpochSyncDataHash
            | Error::InvalidProtocolVersion
            | Error::NotAValidator(_)
            | Error::NotAChunkValidator
            | Error::BadHeaderForProtocolVersion(_)
            | Error::InvalidSpiceCoreStatements(_)
            | Error::InvalidPrevLastCertifiedBlockEpochId(_)
            | Error::InvalidSpiceChunkEndorsementStats(_)
            | Error::InvalidChunkExecutionRoot(_) => true,
        }
    }

    pub fn is_error(&self) -> bool {
        match self {
            Error::IOErr(_)
            | Error::Other(_)
            | Error::DBNotFoundErr(_)
            | Error::StorageError(_)
            | Error::GCError(_)
            | Error::ReshardingError(_)
            | Error::ValidatorError(_) => true,
            _ => false,
        }
    }

    /// Some blockchain errors are reported in the prometheus metrics. In such cases a report might
    /// contain a label that specifies the type of error that has occurred. For example when the node
    /// receives a block with an invalid signature this would be reported as:
    ///  `near_num_invalid_blocks{error="invalid_signature"}`.
    /// This function returns the value of the error label for a specific instance of Error.
    pub fn prometheus_label_value(&self) -> &'static str {
        match self {
            Error::BlockKnown(_) => "block_known",
            Error::TooManyProcessingBlocks => "too_many_processing_blocks",
            Error::Orphan => "orphan",
            Error::ChunkMissing(_) => "chunk_missing",
            Error::ChunksMissing(_) => "chunks_missing",
            Error::BlockPendingOptimisticExecution => "block_pending_optimistic_execution",
            Error::IOErr(_) => "io_err",
            Error::Other(_) => "other",
            Error::ValidatorError(_) => "validator_error",
            Error::EpochOutOfBounds(_) => "epoch_out_of_bounds",
            Error::CannotBeFinalized => "cannot_be_finalized",
            Error::StorageError(_) => "storage_error",
            Error::GCError(_) => "gc_error",
            Error::DBNotFoundErr(_) => "db_not_found_err",
            Error::InvalidBlockPastTime(_, _) => "invalid_block_past_time",
            Error::InvalidBlockFutureTime(_) => "invalid_block_future_time",
            Error::InvalidBlockHeight(_) => "invalid_block_height",
            Error::InvalidBlockProposer => "invalid_block_proposer",
            Error::InvalidChunk(_) => "invalid_chunk",
            Error::InvalidChunkTransactionsOrder(_) => "invalid_chunk_transactions_order",
            Error::InvalidChunkProofs(_) => "invalid_chunk_proofs",
            Error::InvalidChunkStateWitness(_) => "invalid_chunk_state_witness",
            Error::InvalidPartialChunkStateWitness(_) => "invalid_partial_chunk_state_witness",
            Error::InvalidChunkEndorsement => "invalid_chunk_endorsement",
            Error::InvalidChunkEndorsementBitmap(_) => "invalid_chunk_endorsement_bitmap",
            Error::InvalidChunkMask => "invalid_chunk_mask",
            Error::InvalidStateRoot => "invalid_state_root",
            Error::InvalidChunkEncodedMerkleRoot => "invalid_chunk_encoded_merkle_root",
            Error::InvalidChunkEncodedLength => "invalid_chunk_encoded_length",
            Error::InvalidTxRoot => "invalid_tx_root",
            Error::InvalidChunkReceiptsRoot => "invalid_chunk_receipts_root",
            Error::InvalidOutcomesProof => "invalid_outcomes_proof",
            Error::InvalidChunkHeadersRoot => "invalid_chunk_headers_root",
            Error::InvalidChunkTxRoot => "invalid_chunk_tx_root",
            Error::InvalidReceiptsProof => "invalid_receipts_proof",
            Error::InvalidReceipt(_) => "invalid_receipt",
            Error::InvalidStatePayload => "invalid_state_payload",
            Error::InvalidTransactions => "invalid_transactions",
            Error::InvalidChallenge => "invalid_challenge",
            Error::InvalidSplitShardsIds(_, _) => "invalid_split_shard_ids",
            Error::IncorrectNumberOfChunkHeaders => "incorrect_number_of_chunk_headers",
            Error::InvalidEpochHash => "invalid_epoch_hash",
            Error::InvalidEpochSyncProof(_) => "invalid_epoch_sync_proof",
            Error::InvalidNextBPHash => "invalid_next_bp_hash",
            Error::NotEnoughApprovals => "not_enough_approvals",
            Error::InvalidFinalityInfo => "invalid_finality_info",
            Error::InvalidValidatorProposals => "invalid_validator_proposals",
            Error::InvalidSignature => "invalid_signature",
            Error::InvalidApprovals => "invalid_approvals",
            Error::InvalidGasLimit => "invalid_gas_limit",
            Error::InvalidGasPrice => "invalid_gas_price",
            Error::InvalidGasUsed => "invalid_gas_used",
            Error::InvalidBalanceBurnt => "invalid_balance_burnt",
            Error::InvalidTotalSupply => "invalid_total_supply",
            Error::InvalidCongestionInfo(_) => "invalid_congestion_info",
            Error::InvalidBandwidthRequests(_) => "invalid_bandwidth_requests",
            Error::InvalidChunkHeaderShardSplit(_) => "invalid_chunk_header_shard_split",
            Error::InvalidBlockHeaderShardSplit(_) => "invalid_block_header_shard_split",
            Error::InvalidShardId(_) => "invalid_shard_id",
            Error::InvalidShardIndex(_) => "invalid_shard_index",
            Error::NoParentShardId(_) => "no_parent_shard_id",
            Error::CannotDeriveLayout => "derive_layout",
            Error::InvalidStateRequest(_) => "invalid_state_request",
            Error::InvalidRandomnessBeaconOutput => "invalid_randomness_beacon_output",
            Error::InvalidBlockMerkleRoot => "invalid_block_merkle_root",
            Error::InvalidBlockOrdinal => "invalid_block_ordinal",
            Error::InvalidEpochSyncDataHash => "invalid_epoch_sync_data_hash",
            Error::InvalidProtocolVersion => "invalid_protocol_version",
            Error::NotAValidator(_) => "not_a_validator",
            Error::NotAChunkValidator => "not_a_chunk_validator",
            Error::ReshardingError(_) => "resharding_error",
            Error::BadHeaderForProtocolVersion(_) => "bad_header_for_protocol_version",
            Error::InvalidSpiceCoreStatements(_) => "invalid_spice_core_statements",
            Error::InvalidPrevLastCertifiedBlockEpochId(_) => {
                "invalid_prev_last_certified_block_epoch_id"
            }
            Error::InvalidSpiceChunkEndorsementStats(_) => "invalid_spice_chunk_endorsement_stats",
            Error::InvalidChunkExecutionRoot(_) => "invalid_chunk_execution_root",
        }
    }
}

impl From<EpochError> for Error {
    fn from(error: EpochError) -> Self {
        match error {
            EpochError::EpochOutOfBounds(epoch_id) => Error::EpochOutOfBounds(epoch_id),
            EpochError::MissingBlock(h) => Error::DBNotFoundErr(format!("epoch block: {h}")),
            EpochError::NotAValidator(account_id, epoch_id) => {
                Error::NotAValidator(format!("account_id: {account_id}, epoch_id: {epoch_id:?}"))
            }
            EpochError::ChunkProducerNotInDB(h, s) => {
                Error::DBNotFoundErr(format!("chunk producer for block {h} shard {s}"))
            }
            err => Error::ValidatorError(err.to_string()),
        }
    }
}

pub trait EpochErrorResultToChainError<T> {
    fn into_chain_error(self) -> Result<T, Error>;
}

impl<T> EpochErrorResultToChainError<T> for Result<T, EpochError> {
    fn into_chain_error(self: Result<T, EpochError>) -> Result<T, Error> {
        self.map_err(|err| err.into())
    }
}

impl From<ShardLayoutError> for Error {
    fn from(error: ShardLayoutError) -> Self {
        match error {
            ShardLayoutError::InvalidShardId { shard_id } => Error::InvalidShardId(shard_id),
            ShardLayoutError::InvalidShardIndex { shard_index } => {
                Error::InvalidShardIndex(shard_index)
            }
            ShardLayoutError::NoParent { shard_id } => Error::NoParentShardId(shard_id),
            ShardLayoutError::CannotDeriveLayout => Error::CannotDeriveLayout,
            ShardLayoutError::DuplicateBoundaryAccount { .. } => Error::CannotDeriveLayout,
        }
    }
}

impl From<BlockValidityError> for Error {
    fn from(error: BlockValidityError) -> Self {
        match error {
            BlockValidityError::InvalidStateRoot => Error::InvalidStateRoot,
            BlockValidityError::InvalidReceiptRoot => Error::InvalidChunkReceiptsRoot,
            BlockValidityError::InvalidTransactionRoot => Error::InvalidTxRoot,
            BlockValidityError::InvalidChunkHeaderRoot => Error::InvalidChunkHeadersRoot,
            BlockValidityError::InvalidChunkMask => Error::InvalidChunkMask,
            BlockValidityError::InvalidChunkHeight { height_created, block_height } => {
                Error::InvalidChunk(format!(
                    "chunk height_created {height_created} is above block height {block_height}"
                ))
            }
        }
    }
}

impl From<ChunkAccessError> for Error {
    fn from(error: ChunkAccessError) -> Self {
        match error {
            ChunkAccessError::ChunkMissing(chunk_hash) => Error::ChunkMissing(chunk_hash),
        }
    }
}

#[derive(Clone, Eq, PartialEq, Debug, thiserror::Error)]
pub enum BlockKnownError {
    #[error("already known in header")]
    KnownInHeader,
    #[error("already known in head")]
    KnownInHead,
    #[error("already known in orphan")]
    KnownInOrphan,
    #[error("already known in missing chunks")]
    KnownInMissingChunks,
    #[error("already known in store")]
    KnownInStore,
    #[error("already known in blocks in processing")]
    KnownInProcessing,
    #[error("already known in invalid blocks")]
    KnownAsInvalid,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_error_classification() {
        let local_errors = [
            Error::IOErr(io::Error::other("io")),
            Error::Other("other".to_string()),
            Error::DBNotFoundErr("missing".to_string()),
            Error::StorageError(StorageError::StorageInternalError),
            Error::GCError("gc".to_string()),
            Error::ReshardingError("resharding".to_string()),
            Error::ValidatorError("validator".to_string()),
            Error::from(EpochError::IOErr("epoch io".to_string())),
            Error::from(EpochError::ShardingError("sharding".to_string())),
            Error::from(EpochError::ThresholdError {
                stake_sum: near_primitives::types::Balance::ZERO,
                num_seats: 1,
            }),
        ];
        for err in &local_errors {
            assert!(err.is_error(), "expected is_error() == true for {err:?}");
            assert!(!err.is_bad_data(), "expected is_bad_data() == false for {err:?}");
        }

        let non_internal_errors = [
            Error::BlockKnown(BlockKnownError::KnownInHead),
            Error::Orphan,
            Error::ChunksMissing(vec![]),
            Error::EpochOutOfBounds(EpochId::default()),
            Error::InvalidBlockHeight(1),
            Error::InvalidShardId(ShardId::new(0)),
        ];
        for err in &non_internal_errors {
            assert!(!err.is_error(), "expected is_error() == false for {err:?}");
        }
    }
}
