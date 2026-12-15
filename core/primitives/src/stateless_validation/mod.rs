use crate::types::EpochId;
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
use near_primitives_core::types::{BlockHeight, ShardId};
use near_schema_checker_lib::ProtocolSchema;

pub mod chunk_endorsement;
pub mod chunk_endorsements_bitmap;
pub mod contract_distribution;
pub mod partial_witness;
#[cfg(test)]
mod partial_witness_tests;
pub mod state_witness;
pub mod stored_chunk_state_transition_data;
pub mod validator_assignment;

/// This struct contains combination of fields that uniquely identify chunk production.
/// It means that for a given instance only one chunk could be produced.
#[derive(
    Debug,
    Hash,
    PartialEq,
    Eq,
    Clone,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct ChunkProductionKey {
    pub shard_id: ShardId,
    pub epoch_id: EpochId,
    pub height_created: BlockHeight,
}
