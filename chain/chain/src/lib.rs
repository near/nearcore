// Lets tests use `#[ignore_spice(...)]` and `#[spice_only_test]` without a path.
#[cfg(test)]
#[macro_use]
extern crate near_test_macros;

pub use block_processing_utils::BlockProcessingArtifact;
pub use chain::{Chain, MemtrieLoadingSpawner, collect_receipts};
pub use chain_update::ChainUpdate;
pub use doomslug::{
    ChunksReadiness, Doomslug, DoomslugBlockProductionReadiness, DoomslugThresholdMode,
};
pub use lightclient::{create_light_client_block_view, get_epoch_block_producers_view};
pub use near_async::thread_pool::{
    ApplyChunksSpawner, PartialWitnessValidationThreadPool, WitnessCreationThreadPool,
};
pub use near_chain_primitives::{self, Error};
pub use near_primitives::receipt::ReceiptResult;
pub use pending_shard_jobs::{FromPanic, PendingShardJobs};
pub use store::utils::{
    check_transaction_validity_period, compute_transaction_validity, get_chunk_clone_from_header,
    get_chunk_if_valid, get_incoming_receipts_for_shard, retrieve_headers,
};
pub use store::{
    ChainStore, ChainStoreAccess, ChainStoreUpdate, LatestWitnessesInfo, ReceiptFilter,
};
pub use store_validator::{ErrorMessage, StoreValidator};
pub use types::{Block, BlockHeader, BlockStatus, ChainGenesis, LatestKnown, Provenance};

mod approval_verification;
pub mod backfill_receipt_to_tx;
mod block_processing_utils;
pub mod blocks_delay_tracker;
pub mod chain;
mod chain_update;
pub mod crypto_hash_timer;
mod doomslug;
pub mod flat_storage_init;
mod garbage_collection;
pub mod genesis;
mod lightclient;
pub mod metrics;
pub mod missing_chunks;
pub mod orphan;
pub mod pending;
mod pending_shard_jobs;
pub mod receipt_to_tx;
pub mod resharding;
pub mod runtime;
pub mod sharding;
pub mod signature_verification;
pub mod spice;
pub mod state_snapshot_actor;
pub mod state_sync;
pub mod stateless_validation;
mod store;
pub mod store_validator;
pub mod test_utils;
#[cfg(test)]
mod tests;
pub mod types;
pub mod update_shard;
pub mod validate;

#[cfg(feature = "byzantine_asserts")]
#[macro_export]
macro_rules! byzantine_assert {
    ($cond: expr) => {
        assert!($cond)
    };
}

#[cfg(not(feature = "byzantine_asserts"))]
#[macro_export]
macro_rules! byzantine_assert {
    ($cond: expr) => {};
}
