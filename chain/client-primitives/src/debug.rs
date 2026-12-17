//! Structs in this module are used for debug purposes, and might change at any time
//! without backwards compatibility of JSON encoding.
use near_primitives::congestion_info::CongestionInfo;
use near_primitives::types::{EpochId, ShardId, ShardIndex};
use near_primitives::views::{
    CatchupStatusView, ChainProcessingInfo, EpochValidatorInfo, RequestedStatePartsView,
    SyncStatusView,
};
use near_primitives::{
    block_header::ApprovalInner,
    hash::CryptoHash,
    sharding::ChunkHash,
    types::{AccountId, BlockHeight},
    views::ValidatorInfo,
};
use near_time::Utc;
use std::collections::HashMap;
use std::str::FromStr;
use strum::Display;

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct TrackedShardsView {
    pub shards_tracked_this_epoch: Vec<bool>,
    pub shards_tracked_next_epoch: Vec<bool>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Eq, PartialEq)]
pub struct ShardSizeAndParts {
    pub shard_id: ShardId,
    pub shard_index: ShardIndex,
    pub shard_size: Option<u64>,
    pub state_parts_count: Option<u64>,
    pub state_header_exists: bool,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct EpochInfoView {
    pub epoch_height: u64,
    pub epoch_id: CryptoHash,
    pub height: BlockHeight,
    pub first_block: Option<(CryptoHash, Utc)>,
    pub block_producers: Vec<ValidatorInfo>,
    pub chunk_producers: Vec<String>,
    pub chunk_validators: Vec<String>,
    pub validator_info: Option<EpochValidatorInfo>,
    pub protocol_version: u32,
    pub sync_hash: Option<CryptoHash>,
    pub shards_size_and_parts: Vec<ShardSizeAndParts>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct DebugChunkStatus {
    pub shard_id: u64,
    pub chunk_hash: ChunkHash,
    pub chunk_producer: Option<AccountId>,
    pub gas_used: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processing_time_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub congestion_level: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub congestion_info: Option<CongestionInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endorsement_ratio: Option<f64>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct DebugBlockStatus {
    pub block_hash: CryptoHash,
    pub prev_block_hash: CryptoHash,
    pub block_height: u64,
    pub block_timestamp: u64,
    pub block_producer: Option<AccountId>,
    pub full_block_missing: bool, // only header available
    pub is_on_canonical_chain: bool,
    pub chunks: Vec<DebugChunkStatus>,
    // Time that was spent processing a given block.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processing_time_ms: Option<u64>,
    pub gas_price_ratio: f64,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct MissedHeightInfo {
    pub block_height: u64,
    pub block_producer: Option<AccountId>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct DebugBlockStatusData {
    pub blocks: Vec<DebugBlockStatus>,
    pub missed_heights: Vec<MissedHeightInfo>,
    pub head: CryptoHash,
    pub header_head: CryptoHash,
}

// Information about the approval created by this node.
// Used for debug purposes only.
#[derive(serde::Serialize, Debug, Clone)]
pub struct ApprovalHistoryEntry {
    // If target_height == base_height + 1  - this is endorsement.
    // Otherwise this is a skip.
    pub parent_height: BlockHeight,
    pub target_height: BlockHeight,
    // Time when we actually created the approval and sent it out.
    #[serde(with = "near_time::serde_utc_as_iso")]
    pub approval_creation_time: Utc,
    // The moment when we were ready to send this approval (or skip)
    pub timer_started_ago_millis: u64,
    // But we had to wait at least this long before doing it.
    pub expected_delay_millis: u64,
}

// Information about chunk produced by this node.
// For debug purposes only.
#[derive(serde::Serialize, Debug, Default, Clone)]
pub struct ChunkProduction {
    // Time when we produced the chunk.
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    pub chunk_production_time: Option<Utc>,
    // How long did the chunk production take (reed solomon encoding, preparing fragments etc.)
    // Doesn't include network latency.
    pub chunk_production_duration_millis: Option<u64>,
}
// Information about the block produced by this node.
// For debug purposes only.
#[derive(serde::Serialize, Debug, Clone, Default)]
pub struct BlockProduction {
    // Approvals that we received.
    pub approvals: ApprovalAtHeightStatus,
    // Chunk producer and time at which we received chunk for given shard. This field will not be
    // set if we didn't produce the block.
    pub chunks_collection_time: Vec<ChunkCollection>,
    // Time when we produced the block, None if we didn't produce the block.
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    pub block_production_time: Option<Utc>,
    // Whether this block is included on the canonical chain.
    pub block_included: bool,
}

#[derive(serde::Serialize, Debug, Clone)]
pub struct ChunkCollection {
    pub shard_id: ShardId,
    // Chunk producer of the chunk
    pub chunk_producer: AccountId,
    // Time when the chunk was received. Note that this field can be filled even if the block doesn't
    // include a chunk for the shard, if a chunk at this height was received after the block was produced.
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    pub received_time: Option<Utc>,
    // Whether the block included a chunk for this shard
    pub chunk_included: bool,
}

// Information about things related to block/chunk production
// at given height.
// For debug purposes only.
#[derive(serde::Serialize, Debug, Default)]
pub struct ProductionAtHeight {
    // Stores information about block production is we are responsible for producing this block,
    // None if we are not responsible for producing this block.
    pub block_production: Option<BlockProduction>,
    // Map from shard_id to chunk that we are responsible to produce at this height
    pub chunk_production: HashMap<ShardId, ChunkProduction>,
}

// Information about the approvals that we received.
#[derive(serde::Serialize, Debug, Default, Clone)]
pub struct ApprovalAtHeightStatus {
    // Map from validator id to the type of approval that they sent and timestamp.
    #[serde(serialize_with = "serde_approvals_map::serialize")]
    pub approvals: HashMap<AccountId, (ApprovalInner, Utc)>,
    // Time at which we received 2/3 approvals (doomslug threshold).
    #[serde(with = "near_time::serde_opt_utc_as_iso")]
    pub ready_at: Option<Utc>,
}

// Serializes the per-validator approval timestamp (the `Utc` tucked inside the
// tuple value) as an ISO-8601 string instead of the `time` crate's default
// 9-tuple shape, which is what the debug UI expects.
mod serde_approvals_map {
    use super::{AccountId, ApprovalInner, HashMap, Utc};
    use serde::ser::SerializeMap;

    #[derive(serde::Serialize)]
    struct IsoUtc(#[serde(with = "near_time::serde_utc_as_iso")] Utc);

    pub fn serialize<S: serde::Serializer>(
        map: &HashMap<AccountId, (ApprovalInner, Utc)>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut m = serializer.serialize_map(Some(map.len()))?;
        for (account, (inner, time)) in map {
            m.serialize_entry(account, &(inner, IsoUtc(*time)))?;
        }
        m.end()
    }
}

#[derive(serde::Serialize, Debug)]
pub struct ValidatorStatus {
    pub validator_name: Option<AccountId>,
    // Current number of shards
    pub shards: u64,
    // Current height.
    pub head_height: u64,
    // Current validators with their stake (stake is in NEAR - not yocto near).
    pub validators: Option<Vec<(AccountId, u64)>>,
    // All approvals that we've sent.
    pub approval_history: Vec<ApprovalHistoryEntry>,
    // Blocks & chunks that we've produced or about to produce.
    // Sorted by block height inversely (high to low)
    // The range of heights are controlled by constants in client_actor.rs
    pub production: Vec<(BlockHeight, ProductionAtHeight)>,
    // Chunk producers that this node has banned.
    pub banned_chunk_producers: Vec<(EpochId, Vec<AccountId>)>,
}

/// Defines the mode for finding the first block to display.
#[derive(Debug, Display)]
pub enum DebugBlocksStartingMode {
    /// Start from the height given in the query.
    All,
    /// Jump to the first missing block, since the given height.
    JumpToBlockMiss,
    /// Jump to the first block with a missing chunk, since the given height.
    JumpToChunkMiss,
    /// Jump to the first produced block, since the given height.
    JumpToBlockProduced,
    /// Jump to the first block that has all chunks included, since the given height.
    JumpToAllChunksIncluded,
}

impl FromStr for DebugBlocksStartingMode {
    type Err = String;

    fn from_str(input: &str) -> Result<DebugBlocksStartingMode, Self::Err> {
        match input {
            "all" => Ok(DebugBlocksStartingMode::All),
            "first_block_miss" => Ok(DebugBlocksStartingMode::JumpToBlockMiss),
            "first_chunk_miss" => Ok(DebugBlocksStartingMode::JumpToChunkMiss),
            "first_block_produced" => Ok(DebugBlocksStartingMode::JumpToBlockProduced),
            "all_chunks_included" => Ok(DebugBlocksStartingMode::JumpToAllChunksIncluded),
            _ => Err(format!("Invalid input: {}", input)),
        }
    }
}

impl<'de> serde::Deserialize<'de> for DebugBlocksStartingMode {
    fn deserialize<D>(deserializer: D) -> Result<DebugBlocksStartingMode, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        DebugBlocksStartingMode::from_str(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(serde::Deserialize, Debug)]
pub struct DebugBlockStatusQuery {
    /// Height to start searching for blocks from.
    pub starting_height: Option<u64>,
    /// Mode for the block status query.
    #[serde(default = "default_block_status_mode")]
    pub mode: DebugBlocksStartingMode,
    /// Number of blocks to return.
    #[serde(default = "default_block_status_num_blocks")]
    pub num_blocks: u64,
}

impl Default for DebugBlockStatusQuery {
    fn default() -> Self {
        Self {
            starting_height: None,
            mode: default_block_status_mode(),
            num_blocks: default_block_status_num_blocks(),
        }
    }
}

fn default_block_status_mode() -> DebugBlocksStartingMode {
    DebugBlocksStartingMode::All
}

fn default_block_status_num_blocks() -> u64 {
    50
}

// Different debug requests that can be sent by HTML pages, via GET.
#[derive(Debug)]
pub enum DebugStatus {
    // Request for the current sync status
    SyncStatus,
    // Request currently tracked shards
    TrackedShards,
    // Detailed information about last couple epochs.
    EpochInfo(Option<EpochId>),
    // Same as EpochInfo, but omits the expensive per-validator `validator_info`.
    // Used by debug-ui views that only need epoch metadata and producer/validator
    // counts (recent epochs, epoch shards, current peers).
    EpochInfoLight(Option<EpochId>),
    // Detailed information about last couple blocks.
    BlockStatus(DebugBlockStatusQuery),
    // Consensus related information.
    ValidatorStatus,
    // Request for the current catchup status
    CatchupStatus,
    // Request for the current state of chain processing (blocks in progress etc).
    ChainProcessingStatus,
    // The state parts already requested.
    RequestedStateParts,
}

#[derive(serde::Serialize, Debug)]
pub enum DebugStatusResponse {
    SyncStatus(SyncStatusView),
    CatchupStatus(Vec<CatchupStatusView>),
    TrackedShards(TrackedShardsView),
    // List of epochs - in descending order (next epoch is first).
    EpochInfo(Vec<EpochInfoView>),
    // Detailed information about blocks.
    BlockStatus(DebugBlockStatusData),
    // Detailed information about the validator (approvals, block & chunk production etc.)
    ValidatorStatus(ValidatorStatus),
    // Detailed information about chain processing (blocks in progress etc).
    ChainProcessingStatus(ChainProcessingInfo),
    // The state parts already requested.
    RequestedStateParts(Vec<RequestedStatePartsView>),
}

#[cfg(test)]
mod tests {
    use super::{ApprovalAtHeightStatus, ApprovalInner};
    use near_primitives::hash::CryptoHash;
    use near_time::Utc;

    // Locks in the on-the-wire shape of `ApprovalAtHeightStatus.approvals`: a map
    // keyed by account id whose values are `[ApprovalInner, <iso-8601 string>]`.
    // The debug UI depends on this exact encoding, and the tuple's `Utc` is
    // serialized through a custom helper that nothing else exercises.
    #[test]
    fn approval_at_height_status_serializes_utc_as_iso() {
        let time = Utc::from_unix_timestamp_nanos(1_709_582_343_123_456_789i128).unwrap();
        let mut status = ApprovalAtHeightStatus::default();
        status.approvals.insert(
            "alice.near".parse().unwrap(),
            (ApprovalInner::Endorsement(CryptoHash::default()), time),
        );
        status.approvals.insert("bob.near".parse().unwrap(), (ApprovalInner::Skip(123), time));
        status.ready_at = Some(time);

        let value: serde_json::Value = serde_json::to_value(&status).unwrap();
        let iso = "2024-03-04T19:59:03.123456789Z";
        assert_eq!(value["ready_at"], iso);

        let alice = &value["approvals"]["alice.near"];
        assert_eq!(alice[0]["Endorsement"], CryptoHash::default().to_string());
        assert_eq!(alice[1], iso);

        let bob = &value["approvals"]["bob.near"];
        assert_eq!(bob[0]["Skip"], 123);
        assert_eq!(bob[1], iso);
    }
}
