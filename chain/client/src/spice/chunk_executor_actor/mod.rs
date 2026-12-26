//! SPICE chunk executor. Split into:
//! - [`coordinator`] — the actor that owns the per-shard registry and routing,
//! - [`per_shard`] — the per-tracked-shard apply path,
//! - [`receipt_tracker`] — the per-shard unverified-receipt buffer.

mod coordinator;
mod per_shard;
mod receipt_tracker;
pub mod testonly;

pub use coordinator::{
    CatchupFinished, ChunkExecutorActor, ChunkExecutorSenderForClient, ExecutorApplyChunksDone,
    ExecutorIncomingUnverifiedReceipts,
};
// Re-exported for the test modules under `spice/tests/`.
#[cfg(test)]
pub(crate) use per_shard::is_descendant_of_final_execution_head;
