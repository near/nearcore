//! Streamer message assembly shared by node-side indexer consumers.
//!
//! Polling, checkpoints and message delivery remain in `near-indexer`.

use crate::{
    GetBlock, GetChunk, GetExecutionOutcomesForBlock, GetProcessedReceiptIds, GetProtocolConfig,
    GetReceipt, GetStateChangesWithCauseInBlockForTrackedShards,
};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use near_async::messaging::{AsyncSendError, AsyncSender, CanSendAsync, IntoMultiSender};
use near_chain_configs::ProtocolConfigView;
use near_client_primitives::types::{
    GetBlockError, GetChunkError, GetProcessedReceiptIdsError, GetProtocolConfigError,
    GetReceiptError, GetStateChangesError,
};
use near_epoch_manager::shard_tracker::ShardTracker;
use near_indexer_primitives::{
    IndexerChunkView, IndexerExecutionOutcomeWithOptionalReceipt,
    IndexerExecutionOutcomeWithReceipt, IndexerShard, IndexerTransactionWithOutcome,
    StreamerMessage,
};
use near_parameters::{RuntimeConfig, RuntimeConfigStore};
use near_primitives::action::Action;
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::{ProcessedReceiptMetadata, Receipt, ReceiptSource};
use near_primitives::types::{Balance, BlockId, BlockReference, EpochId, Finality, ShardId};
use near_primitives::version::{ProtocolFeature, ProtocolVersion};
use near_primitives::views::{
    BlockView, ChunkView, ExecutionOutcomeWithIdView, ExecutionStatusView, ReceiptEnumView,
    ReceiptView, SignedTransactionView, StateChangesView, TransactionEnvelopeView,
};
use near_runtime::config::calculate_tx_cost;
use std::collections::HashMap;

const INDEXER: &str = "indexer";

/// Error occurs in case of failed data fetch
#[derive(Debug)]
pub enum FailedToFetchData {
    /// Retrying the same height may succeed: an actor was busy, or the data is
    /// not loaded yet (node still catching up, epoch data missing after a
    /// restart; see #15867).
    Retriable(String),
    /// Retrying cannot help: the data is provably absent from this node's
    /// storage. E.g. a receipt whose `DBCol::Receipts` row was wiped by
    /// `fork-network`, or a shard layout that has no index for the shard.
    NonRetriable(String),
}

impl FailedToFetchData {
    pub fn is_retriable(&self) -> bool {
        matches!(self, Self::Retriable(_))
    }
}

impl From<AsyncSendError> for FailedToFetchData {
    fn from(async_send_error: AsyncSendError) -> Self {
        match async_send_error {
            // The actor is gone; the node is shutting down. More attempts won't bring it back.
            AsyncSendError::Closed => Self::NonRetriable("Actor is closed".to_string()),
            AsyncSendError::Timeout => Self::Retriable("Actor send timed out".to_string()),
            AsyncSendError::Dropped => Self::Retriable("Actor send was dropped".to_string()),
        }
    }
}

#[derive(Clone, near_async::MultiSend, near_async::MultiSenderFrom)]
struct IndexerViewClientSender {
    pub get_block_sender: AsyncSender<GetBlock, Result<BlockView, GetBlockError>>,
    pub get_chunk_sender: AsyncSender<GetChunk, Result<ChunkView, GetChunkError>>,
    pub get_protocol_config_sender:
        AsyncSender<GetProtocolConfig, Result<ProtocolConfigView, GetProtocolConfigError>>,
    pub get_execution_outcomes_for_block_sender: AsyncSender<
        GetExecutionOutcomesForBlock,
        Result<HashMap<ShardId, Vec<ExecutionOutcomeWithIdView>>, String>,
    >,
    pub get_receipt_sender: AsyncSender<GetReceipt, Result<Option<ReceiptView>, GetReceiptError>>,
    pub get_state_changes_with_cause_in_block_for_tracked_shards_sender: AsyncSender<
        GetStateChangesWithCauseInBlockForTrackedShards,
        Result<HashMap<ShardId, StateChangesView>, GetStateChangesError>,
    >,
    pub get_processed_receipt_ids_sender: AsyncSender<
        GetProcessedReceiptIds,
        Result<Vec<ProcessedReceiptMetadata>, GetProcessedReceiptIdsError>,
    >,
}

#[derive(Clone)]
pub struct IndexerViewClientFetcher {
    sender: IndexerViewClientSender,
}

/// This function supposed to return the entire `StreamerMessage`.
/// It fetches the block and all related parts (chunks, outcomes, state changes etc.)
/// and returns everything together in one struct
pub async fn build_streamer_message(
    client: &IndexerViewClientFetcher,
    block: BlockView,
    shard_tracker: &ShardTracker,
) -> Result<StreamerMessage, FailedToFetchData> {
    let chunks = client.fetch_block_new_chunks(&block, shard_tracker).await?;

    let protocol_config_view = client.fetch_protocol_config(block.header.hash).await?;
    let protocol_version = protocol_config_view.protocol_version;
    let shard_ids = protocol_config_view.shard_layout.shard_ids();
    let gas_price = if block.header.prev_hash == CryptoHash::default() {
        block.header.gas_price
    } else {
        let prev_block = client.fetch_block(block.header.prev_hash).await?;
        prev_block.header.gas_price
    };
    let runtime_config_store = RuntimeConfigStore::new();
    let runtime_config = runtime_config_store.get_config(protocol_config_view.protocol_version);

    let mut shards_outcomes = client.fetch_outcomes_with_receipts(block.header.hash).await?;
    let mut state_changes =
        client.fetch_state_changes(block.header.hash, EpochId(block.header.epoch_id)).await?;
    let mut indexer_shards = shard_ids
        .map(|shard_id| IndexerShard {
            shard_id,
            chunk: None,
            receipt_execution_outcomes: vec![],
            state_changes: state_changes.remove(&shard_id).unwrap_or_default(),
        })
        .collect::<Vec<_>>();

    // TODO(spice): Add indexer support for spice.
    if ProtocolFeature::Spice.enabled(protocol_version) {
        return Ok(StreamerMessage { block, shards: indexer_shards });
    }

    for chunk in chunks {
        let ChunkView { transactions, author, header, receipts: chunk_prev_outgoing_receipts } =
            chunk;

        let outcomes = shards_outcomes.remove(&header.shard_id).ok_or_else(|| {
            FailedToFetchData::Retriable("missing shard execution outcomes".into())
        })?;
        let outcome_count = outcomes.len();
        let outcome_order: Vec<CryptoHash> =
            outcomes.iter().map(|o| o.execution_outcome.id).collect();
        let mut outcomes: HashMap<_, _> =
            outcomes.into_iter().map(|outcome| (outcome.execution_outcome.id, outcome)).collect();
        debug_assert_eq!(outcomes.len(), outcome_count);
        let indexer_transactions = transactions
            .into_iter()
            .filter_map(|transaction| {
                let outcome = transaction.id().and_then(|id| outcomes.remove(&id));
                if outcome.is_none() {
                    tracing::warn!(
                        target: INDEXER,
                        tx_hash = ?transaction.id(),
                        shard_id = %header.shard_id,
                        block_hash = %block.header.hash,
                        "unexpected missing transaction outcome"
                    );
                }
                outcome.map(|outcome| {
                    let transaction =
                        transaction.into_transaction_view(outcome.execution_outcome.id);
                    IndexerTransactionWithOutcome { outcome, transaction }
                })
            })
            .collect::<Vec<IndexerTransactionWithOutcome>>();
        // All transaction outcomes have been removed.
        let mut receipt_outcomes = outcomes;

        // Local receipts recovered from shard-outcomes would miss the delayed ones.
        let chunk_local_receipts = chunk_local_receipts(
            &indexer_transactions,
            &runtime_config,
            gas_price,
            protocol_version,
        )?;

        let mut receipt_execution_outcomes: Vec<IndexerExecutionOutcomeWithReceipt> = vec![];
        for outcome_id in outcome_order {
            let Some(outcome) = receipt_outcomes.remove(&outcome_id) else {
                // outcome_id corresponds to a transaction, already handled above
                continue;
            };

            let IndexerExecutionOutcomeWithOptionalReceipt { execution_outcome, receipt } = outcome;
            let Some(receipt) = receipt else {
                // A receipt-execution outcome must have its receipt. A `None` here is
                // unexpected; return an error so the streamer handles the error.
                return Err(FailedToFetchData::NonRetriable(format!(
                    "missing receipt for execution outcome {} in block {}",
                    execution_outcome.id, block.header.hash,
                )));
            };
            receipt_execution_outcomes
                .push(IndexerExecutionOutcomeWithReceipt { execution_outcome, receipt });
        }

        let instant_receipts =
            fetch_instant_receipts(client, block.header.hash, header.shard_id).await;

        // Find the shard index for the chunk by shard_id
        let shard_index = protocol_config_view
            .shard_layout
            .get_shard_index(header.shard_id)
            .map_err(|e| FailedToFetchData::NonRetriable(e.to_string()))?;

        // Add receipt_execution_outcomes into corresponding indexer shard
        indexer_shards[shard_index].receipt_execution_outcomes = receipt_execution_outcomes;
        // Put the chunk into corresponding indexer shard
        indexer_shards[shard_index].chunk = Some(IndexerChunkView {
            author,
            header,
            transactions: indexer_transactions,
            receipts: chunk_prev_outgoing_receipts,
            local_receipts: chunk_local_receipts,
            instant_receipts,
        });
    }

    // By this point every shard the indexer streams has had its outcomes
    // consumed by the per-chunk loop above. Any leftover in `shards_outcomes` is
    // an outcome for a shard whose chunk was not streamed, which we can only
    // observe in two situations:
    //   (a) the indexer's `ShardTracker` excludes a shard the node itself
    //       tracked (the node has the outcomes but the chunk was not streamed);
    //   (b) the post-resharding edge case where a stale shard id is no longer
    //       part of the new layout.
    //
    // Both are unexpected and would require a proper fix to surface correctly
    // (reliably classifying transaction vs receipt outcomes, aligning the
    // indexer's `ShardTracker` with the shards the node tracked, and handling
    // the stale-shard-id case in the per-chunk loop). For now we log
    // a warning so the indexer operator knows something is off.
    //
    // TODO: eliminate leftovers entirely by addressing (a) and (b) above
    // and emitting these outcomes through the per-chunk loop.
    let leftover_outcomes: usize = shards_outcomes.values().map(Vec::len).sum();
    if leftover_outcomes > 0 {
        tracing::warn!(
            target: INDEXER,
            block_hash = %block.header.hash,
            leftover_shards = ?shards_outcomes.keys().collect::<Vec<_>>(),
            leftover_outcomes,
            "execution outcomes left after streaming all chunks; they are not included in the streamer message",
        );
    }

    Ok(StreamerMessage { block, shards: indexer_shards })
}

/// The receipts the chunk's signed transactions send to their own signer, which run in the same chunk.
fn chunk_local_receipts(
    transactions: &[IndexerTransactionWithOutcome],
    runtime_config: &RuntimeConfig,
    gas_price: Balance,
    protocol_version: ProtocolVersion,
) -> Result<Vec<ReceiptView>, FailedToFetchData> {
    let mut local_receipts = Vec::new();
    for indexer_tx in transactions {
        match &indexer_tx.transaction {
            TransactionEnvelopeView::Signed(tx) => {
                local_receipts.extend(convert_signed_transaction_sir_into_local_receipt(
                    indexer_tx,
                    tx,
                    runtime_config,
                    gas_price,
                    protocol_version,
                )?)
            }
            // An external call sends its receipts out like a receipt's run, none local.
            TransactionEnvelopeView::Unsigned(_) => {}
        }
    }
    Ok(local_receipts)
}

/// Fetches instant receipts for a given block and shard.
///
/// Instant receipts (e.g. PromiseYield) may not have execution outcomes in the
/// block where they are processed (they can be postponed and executed later),
/// so each receipt is fetched directly from `DBCol::Receipts`.
async fn fetch_instant_receipts(
    view_client: &IndexerViewClientFetcher,
    block_hash: CryptoHash,
    shard_id: ShardId,
) -> Vec<ReceiptView> {
    let instant_receipt_ids: Vec<CryptoHash> =
        match view_client.fetch_processed_receipt_ids(block_hash, shard_id).await {
            Ok(metadata) => metadata
                .into_iter()
                .filter(|m| matches!(m.source(), ReceiptSource::Instant))
                .map(|m| *m.receipt_id())
                .collect(),
            Err(err) => {
                tracing::warn!(
                    target: INDEXER,
                    ?err,
                    %block_hash,
                    %shard_id,
                    "unable to fetch processed receipt ids, instant_receipts will be empty",
                );
                return vec![];
            }
        };

    let mut instant_receipts: Vec<ReceiptView> = vec![];
    for receipt_id in instant_receipt_ids {
        match view_client.fetch_receipt_by_id(receipt_id).await {
            Ok(Some(receipt)) => instant_receipts.push(receipt),
            Ok(None) => {
                tracing::warn!(
                    target: INDEXER,
                    ?receipt_id,
                    "instant receipt not found in store",
                );
            }
            Err(err) => {
                tracing::warn!(
                    target: INDEXER,
                    ?receipt_id,
                    ?err,
                    "unable to fetch instant receipt",
                );
            }
        }
    }
    instant_receipts
}

impl IndexerViewClientFetcher {
    async fn fetch_block(&self, hash: CryptoHash) -> Result<BlockView, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?hash, "fetch block by hash");
        self.sender
            .send_async(GetBlock(BlockId::Hash(hash).into()))
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))
    }

    pub async fn fetch_latest_block(
        &self,
        finality: Finality,
    ) -> Result<BlockView, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?finality, "fetch latest block");
        self.sender
            .send_async(GetBlock(BlockReference::Finality(finality)))
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))
    }

    pub async fn fetch_block_by_height(
        &self,
        height: u64,
    ) -> Result<Option<BlockView>, FailedToFetchData> {
        tracing::debug!(target: INDEXER, %height, "fetch block by height");
        match self.sender.send_async(GetBlock(BlockId::Height(height).into())).await? {
            Ok(block) => Ok(Some(block)),
            Err(GetBlockError::UnknownBlock { .. }) => Ok(None),
            Err(err) => Err(FailedToFetchData::Retriable(err.to_string())),
        }
    }

    /// Fetches all chunks belonging to given block.
    /// Includes transactions and receipts in custom struct (to provide more info).
    async fn fetch_block_new_chunks(
        &self,
        block: &BlockView,
        shard_tracker: &ShardTracker,
    ) -> Result<Vec<ChunkView>, FailedToFetchData> {
        tracing::debug!(target: INDEXER, height = block.header.height,  "fetch chunks for block");
        let mut futures = FuturesUnordered::new();
        for chunk in &block.chunks {
            if !chunk.is_new_chunk(block.header.height) {
                continue;
            }
            let cares_about_shard = shard_tracker
                .cares_about_shard_checked(&block.header.prev_hash, chunk.shard_id)
                .map_err(|err| {
                    FailedToFetchData::Retriable(format!(
                        "failed to determine shard tracking for shard {} at block {}: {err}",
                        chunk.shard_id, block.header.hash,
                    ))
                })?;
            if !cares_about_shard {
                continue;
            }
            futures.push(self.fetch_single_chunk(block.header.hash, chunk.shard_id));
        }
        let mut chunks = Vec::<ChunkView>::with_capacity(futures.len());
        while let Some(chunk) = futures.next().await {
            chunks.push(chunk?);
        }
        Ok(chunks)
    }

    async fn fetch_protocol_config(
        &self,
        block_hash: CryptoHash,
    ) -> Result<ProtocolConfigView, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?block_hash, "fetch protocol config");
        Ok(self
            .sender
            .send_async(GetProtocolConfig(BlockReference::from(BlockId::Hash(block_hash))))
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))?)
    }

    async fn fetch_outcomes(
        &self,
        block_hash: CryptoHash,
    ) -> Result<HashMap<ShardId, Vec<ExecutionOutcomeWithIdView>>, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?block_hash, "fetch outcomes for block");
        self.sender
            .send_async(GetExecutionOutcomesForBlock { block_hash })
            .await?
            .map_err(FailedToFetchData::Retriable)
    }

    async fn fetch_outcomes_with_receipts(
        &self,
        block_hash: CryptoHash,
    ) -> Result<HashMap<ShardId, Vec<IndexerExecutionOutcomeWithOptionalReceipt>>, FailedToFetchData>
    {
        tracing::debug!(target: INDEXER, ?block_hash, "fetch outcomes with receipts for block");
        let outcomes = self.fetch_outcomes(block_hash).await?;
        let mut shard_execution_outcomes_with_receipts: HashMap<
            ShardId,
            Vec<IndexerExecutionOutcomeWithOptionalReceipt>,
        > = HashMap::new();
        for (shard_id, shard_outcomes) in outcomes {
            tracing::debug!(target: INDEXER, %shard_id, "fetch outcomes with receipts for shard");
            let mut outcomes_with_receipts: Vec<IndexerExecutionOutcomeWithOptionalReceipt> =
                vec![];
            for outcome in shard_outcomes {
                // Only `Ok(None)` means the receipt is not in the store; the
                // streamer treats that as non-retriable for a receipt outcome.
                // A failed fetch (e.g. the view client timed out) keeps its own
                // retry status, so it must not be turned into `None`.
                let receipt = self.fetch_receipt_by_id(outcome.id).await?;
                outcomes_with_receipts.push(IndexerExecutionOutcomeWithOptionalReceipt {
                    execution_outcome: outcome,
                    receipt,
                });
            }
            shard_execution_outcomes_with_receipts.insert(shard_id, outcomes_with_receipts);
        }

        Ok(shard_execution_outcomes_with_receipts)
    }

    async fn fetch_state_changes(
        &self,
        block_hash: CryptoHash,
        epoch_id: EpochId,
    ) -> Result<HashMap<ShardId, StateChangesView>, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?block_hash, ?epoch_id, "fetch state changes");
        self.sender
            .send_async(GetStateChangesWithCauseInBlockForTrackedShards { block_hash, epoch_id })
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))
    }

    async fn fetch_single_chunk(
        &self,
        block_hash: CryptoHash,
        shard_id: ShardId,
    ) -> Result<ChunkView, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?block_hash, %shard_id, "fetch chunk by block hash");
        self.sender
            .send_async(GetChunk::BlockHash(block_hash, shard_id))
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))
    }

    async fn fetch_receipt_by_id(
        &self,
        receipt_id: CryptoHash,
    ) -> Result<Option<ReceiptView>, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?receipt_id, "fetch receipt by id");
        self.sender
            .send_async(GetReceipt { receipt_id })
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))
    }

    async fn fetch_processed_receipt_ids(
        &self,
        block_hash: CryptoHash,
        shard_id: ShardId,
    ) -> Result<Vec<ProcessedReceiptMetadata>, FailedToFetchData> {
        tracing::debug!(target: INDEXER, ?block_hash, %shard_id, "fetch processed receipt ids");
        self.sender
            .send_async(GetProcessedReceiptIds { block_hash, shard_id })
            .await?
            .map_err(|err| FailedToFetchData::Retriable(err.to_string()))
    }
}

impl<T: IntoMultiSender<IndexerViewClientSender>> From<T> for IndexerViewClientFetcher {
    fn from(value: T) -> Self {
        Self { sender: value.into_multi_sender() }
    }
}

/// The receipt the signed transaction `tx` converts into, if it sends it to its own signer.
fn convert_signed_transaction_sir_into_local_receipt(
    indexer_tx: &IndexerTransactionWithOutcome,
    tx: &SignedTransactionView,
    runtime_config: &RuntimeConfig,
    gas_price: Balance,
    protocol_version: ProtocolVersion,
) -> Result<Option<ReceiptView>, FailedToFetchData> {
    if tx.signer_id != tx.receiver_id {
        return Ok(None);
    }
    let outcome = &indexer_tx.outcome.execution_outcome.outcome;
    let ExecutionStatusView::SuccessReceiptId(receipt_id) = outcome.status else {
        tracing::debug!(
            target: INDEXER,
            block_hash = %indexer_tx.outcome.execution_outcome.block_hash,
            tx_hash = %tx.hash,
            status = ?outcome.status,
            "skip failed local tx",
        );
        return Ok(None);
    };
    let actions: Vec<_> =
        tx.actions.iter().cloned().map(Action::try_from).collect::<Result<_, _>>().map_err(
            |error| FailedToFetchData::NonRetriable(format!("invalid local action: {error}")),
        )?;
    let cost = calculate_tx_cost(
        &tx.receiver_id,
        &tx.signer_id,
        &tx.public_key,
        &actions,
        runtime_config,
        gas_price,
    )
    .map_err(|error| {
        FailedToFetchData::NonRetriable(format!("invalid local transaction cost: {error}"))
    })?;
    // Use empty actions here and clone actions from transactions later.
    // Note that we cannot just pass `actions` here since conversion
    // ActionView -> Action -> ActionView does not always preserve the
    // content of the action.
    let receipt = Receipt::from_tx(
        receipt_id,
        tx.signer_id.clone(),
        tx.receiver_id.clone(),
        tx.public_key.clone(),
        cost.receipt_gas_price,
        vec![],
        protocol_version,
    );
    let mut receipt_view: ReceiptView = receipt.into();
    let ReceiptEnumView::Action { actions, .. } = &mut receipt_view.receipt else {
        unreachable!("transaction is expected to be converted to an action receipt");
    };
    actions.clone_from(&tx.actions);
    Ok(Some(receipt_view))
}

#[cfg(test)]
mod tests {
    use super::{FailedToFetchData, IndexerViewClientFetcher, IndexerViewClientSender};
    use crate::GetReceipt;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use near_async::messaging::{AsyncSendError, AsyncSender, CanSendAsync, IntoAsyncSender, noop};
    use near_client_primitives::types::GetReceiptError;
    use near_primitives::hash::CryptoHash;
    use near_primitives::transaction::ExecutionOutcomeWithIdAndProof;
    use near_primitives::types::ShardId;
    use near_primitives::views::{ExecutionOutcomeWithIdView, ReceiptView};
    use std::collections::HashMap;

    /// A view client whose `GetReceipt` request times out.
    struct TimingOutReceiptSender;

    impl CanSendAsync<GetReceipt, Result<Option<ReceiptView>, GetReceiptError>>
        for TimingOutReceiptSender
    {
        fn send_async(
            &self,
            _message: GetReceipt,
        ) -> BoxFuture<'static, Result<Result<Option<ReceiptView>, GetReceiptError>, AsyncSendError>>
        {
            async { Err(AsyncSendError::Timeout) }.boxed()
        }
    }

    /// A transient failure to fetch a receipt must fail the fetch as retriable,
    /// not turn into a missing receipt that `build_streamer_message` reports as
    /// non-retriable.
    #[tokio::test]
    async fn receipt_fetch_timeout_is_retriable() {
        let outcome: ExecutionOutcomeWithIdView = ExecutionOutcomeWithIdAndProof::default().into();
        let fetcher = IndexerViewClientFetcher {
            sender: IndexerViewClientSender {
                get_block_sender: noop().into_async_sender(),
                get_chunk_sender: noop().into_async_sender(),
                get_protocol_config_sender: noop().into_async_sender(),
                get_execution_outcomes_for_block_sender: AsyncSender::from_fn(move |_| {
                    Ok(HashMap::from([(ShardId::new(0), vec![outcome.clone()])]))
                }),
                get_receipt_sender: TimingOutReceiptSender.into_async_sender(),
                get_state_changes_with_cause_in_block_for_tracked_shards_sender: noop()
                    .into_async_sender(),
                get_processed_receipt_ids_sender: noop().into_async_sender(),
            },
        };
        let result = fetcher.fetch_outcomes_with_receipts(CryptoHash::default()).await;
        assert!(matches!(&result, Err(err) if err.is_retriable()), "{result:?}");
    }

    #[test]
    fn is_retriable() {
        assert!(FailedToFetchData::Retriable("busy".to_string()).is_retriable());
        assert!(!FailedToFetchData::NonRetriable("gone".to_string()).is_retriable());
    }

    #[test]
    fn from_async_send_error() {
        assert!(!FailedToFetchData::from(AsyncSendError::Closed).is_retriable());
        assert!(FailedToFetchData::from(AsyncSendError::Timeout).is_retriable());
        assert!(FailedToFetchData::from(AsyncSendError::Dropped).is_retriable());
    }
}
