// Lets tests use `#[ignore_spice(...)]` and `#[spice_only_test]` without a path.
#[cfg(test)]
#[macro_use]
extern crate near_test_macros;

pub use crate::chunk_endorsement_handler::{
    ChunkEndorsementHandlerActor, spawn_chunk_endorsement_handler_actor,
};
pub use crate::client::{AsyncComputationMultiSpawner, Client};
pub use crate::client_actor::NetworkAdversarialMessage;
pub use crate::client_actor::{StartClientResult, start_client};
pub use crate::config_updater::ConfigUpdater;
pub use crate::rpc_handler::{RpcHandlerActor, RpcHandlerConfig, spawn_rpc_handler_actor};
pub use crate::state_request_actor::{StateRequestActor, StateRequestThrottle};
pub use crate::stateless_validation::chunk_validation_actor::{
    ChunkValidationActor, ChunkValidationSender, ChunkValidationSenderForPartialWitness,
    HandleOrphanWitnessOutcome,
};
pub use crate::view_client_actor::{ViewClientActor, ViewClientRequestManager};
#[cfg(feature = "test_features")]
pub use chunk_producer::PrepareTransactionsJobCounts;
pub use chunk_producer::ProduceChunkResult;
pub use near_chain::stateless_validation::processing_tracker::{
    ProcessingDoneTracker, ProcessingDoneWaiter,
};
pub use near_client_primitives::debug::DebugStatus;
pub use near_client_primitives::types::{
    Error, GetBlock, GetBlockProof, GetBlockProofResponse, GetBlockWithMerkleTree, GetChunk,
    GetChunkExtraExists, GetClientConfig, GetExecutionOutcome, GetExecutionOutcomeResponse,
    GetExecutionOutcomesForBlock, GetGasPrice, GetLightClientChunkExecutionProof,
    GetLightClientExecutionOutcomeProof, GetLightClientExecutionOutcomeProofResponse,
    GetLightClientProofError, GetLightClientStateProof, GetLightClientStateProofResponse,
    GetMaintenanceWindows, GetNetworkInfo, GetNextLightClientBlock, GetProcessedReceiptIds,
    GetProtocolConfig, GetReceipt, GetReceiptToTx, GetReceiptToTxResponse, GetShardChunk,
    GetSplitStorageInfo, GetStateChanges, GetStateChangesInBlock, GetStateChangesWithCauseInBlock,
    GetStateChangesWithCauseInBlockForTrackedShards, GetValidatorInfo, GetValidatorOrdered, Query,
    QueryError, Status, StatusResponse, SyncStatus, TxStatus, TxStatusError, TxStatusOutcome,
};
pub use near_network::client::{
    BlockApproval, BlockResponse, ProcessTxRequest, ProcessTxResponse, SetNetworkInfo,
};
pub use stateless_validation::partial_witness::partial_witness_actor::{
    DistributeStateWitnessRequest, PartialWitnessActor, PartialWitnessSenderForClient,
};

pub mod adapter;
pub mod adversarial;
pub mod archive;
mod chunk_distribution_network;
mod chunk_endorsement_handler;
mod chunk_inclusion_tracker;
mod chunk_producer;
mod client;
pub mod client_actor;
mod config_updater;
pub mod debug;
pub mod gc_actor;
pub mod indexer;
mod info;
pub mod metrics;
pub mod pending_transaction_queue;
mod prepare_transactions;
mod rpc_handler;
pub mod spice;
mod state_request_actor;
pub mod stateless_validation;
pub mod sync;
pub mod sync_jobs_actor;
pub mod test_utils;
mod verified_peer_heights;
mod view_client_actor;
