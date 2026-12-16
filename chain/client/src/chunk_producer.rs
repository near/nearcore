use crate::debug::PRODUCTION_TIMES_CACHE_SIZE;
use crate::metrics;
use crate::pending_transaction_queue::{PendingTxSession, ShardedPendingTransactionQueue};
use crate::prepare_transactions::{
    PrepareTransactionsJobInputs, PrepareTransactionsJobKey, PrepareTransactionsManager,
};
use near_async::futures::{AsyncComputationSpawner, AsyncComputationSpawnerExt};
use near_async::time::{Clock, Duration, Instant};
use near_chain::spice::chunk_application::spice_block_congestion_info;
use near_chain::spice::core::get_last_certified_block_header;
use near_chain::types::{
    ParentPostStateNodes, PendingConstraints, PendingTxCheckResult,
    PrepareTransactionsBlockContext, PrepareTransactionsTimeLimits, PreparedTransactions,
    RuntimeAdapter, RuntimeStorageConfig,
};
use near_chain::{Block, Chain, ChainStore};
use near_chain_configs::MutableConfigValue;
use near_chunks::client::ShardedTransactionPool;
use near_client_primitives::debug::ChunkProduction;
use near_client_primitives::types::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_assignment::shard_id_to_uid;
use near_pool::types::TransactionGroupIterator;
use near_primitives::bandwidth_scheduler::BandwidthRequests;
use near_primitives::epoch_info::RngSeed;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::{MerklePath, merklize};
use near_primitives::num_rational::Rational32;
use near_primitives::optimistic_block::{CachedShardUpdateKey, OptimisticBlockKeySource};
use near_primitives::receipt::Receipt;
use near_primitives::sharding::{ShardChunkHeader, ShardChunkWithEncoding};
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::Gas;
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::types::{BlockHeight, EpochId, ShardId};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::ProtocolFeature;
use near_runtime::PostStateNodes;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use near_store::{ShardUId, TrieUpdate};
use near_vm_runner::logic::ProtocolVersion;
use parking_lot::Mutex;
use rand::{Rng, SeedableRng};
use reed_solomon_erasure::galois_8::ReedSolomon;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::mpsc::Receiver;
use time::ext::InstantExt as _;
use tracing::instrument;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum AdvProduceChunksMode {
    // Produce chunks as usual.
    Valid,
    // Stop producing chunks.
    StopProduce,
    // Produce chunks but do not include any transactions.
    ProduceWithoutTx,
    // Produce chunks but do not bother checking if included transactions pass validity check.
    ProduceWithoutTxValidityCheck,
    // Include all pool transactions without running runtime verification.
    ProduceWithoutTxVerification,
    // Produce chunks with a corrupted tx_root so validate_chunk_proofs fails.
    ProduceWithCorruptedTxRoot,
    // Randomly skip multiple chunks in a row.
    SkipWindow {
        // Size of the window in which to randomly pick a skip start.
        window_size: u64,
        // Number of consecutive chunks to skip when skipping is triggered.
        skip_length: u64,
    },
}

pub struct ChunkProducerAdversarialControls {
    pub produce_mode: Option<AdvProduceChunksMode>,
    pub produce_invalid_chunks: bool,
    pub produce_invalid_tx_in_chunks: bool,
    /// Forge `prev_gas_used` and `gas_limit` to `Gas::MAX`.
    pub produce_max_gas_chunk_header: bool,
}

/// Outcomes of one producer's prepare-transactions jobs. Exists for tests.
#[cfg(feature = "test_features")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrepareTransactionsJobCounts {
    pub started: u64,
    pub result_used: u64,
    pub result_not_found: u64,
    pub error: u64,
}

/// What happened to a prepare-transactions job.
#[derive(Clone, Copy)]
enum PrepareTransactionsJobEvent {
    Started,
    ResultUsed,
    ResultNotFound,
    Error,
}

pub struct ProduceChunkResult {
    pub chunk: ShardChunkWithEncoding,
    pub encoded_chunk_parts_paths: Vec<MerklePath>,
    pub receipts: Vec<Receipt>,
}

/// Handles chunk production.
pub struct ChunkProducer {
    /// Adversarial controls - should be enabled only to test disruptive
    /// behavior on chain.
    pub adversarial: ChunkProducerAdversarialControls,

    clock: Clock,
    /// If present, limits adding transactions from the transaction
    /// pool to the chunk by certain time.
    chunk_transactions_time_limit: MutableConfigValue<Option<Duration>>,
    /// The share of the time limit that ECCs may take.
    ecc_time_share: MutableConfigValue<Rational32>,
    chain: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    runtime_adapter: Arc<dyn RuntimeAdapter>,
    // TODO: put mutex on individual shards instead of the complete pool
    pub sharded_tx_pool: Arc<Mutex<ShardedTransactionPool>>,
    pub pending_transaction_queue: Arc<Mutex<ShardedPendingTransactionQueue>>,
    spice_pending_transaction_queue_enabled: bool,
    /// A ReedSolomon instance to encode shard chunks.
    reed_solomon_encoder: ReedSolomon,
    /// Chunk production timing information. Used only for debug purposes.
    pub chunk_production_info: lru::LruCache<(BlockHeight, ShardId), ChunkProduction>,

    prepare_transactions_jobs: PrepareTransactionsManager,
    prepare_transactions_spawner: Arc<dyn AsyncComputationSpawner>,
    #[cfg(feature = "test_features")]
    pub prepare_transactions_job_counts: PrepareTransactionsJobCounts,
}

impl ChunkProducer {
    pub fn new(
        clock: Clock,
        chunk_transactions_time_limit: MutableConfigValue<Option<Duration>>,
        ecc_time_share: MutableConfigValue<Rational32>,
        chain_store: &ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        runtime_adapter: Arc<dyn RuntimeAdapter>,
        rng_seed: RngSeed,
        transaction_pool_size_limit: Option<u64>,
        ecc_pool_size_share: Rational32,
        prepare_transactions_spawner: Arc<dyn AsyncComputationSpawner>,
        spice_pending_transaction_queue_enabled: bool,
    ) -> Self {
        let data_parts = epoch_manager.num_data_parts();
        let parity_parts = epoch_manager.num_total_parts() - data_parts;

        Self {
            adversarial: ChunkProducerAdversarialControls {
                produce_mode: None,
                produce_invalid_chunks: false,
                produce_invalid_tx_in_chunks: false,
                produce_max_gas_chunk_header: false,
            },
            clock,
            chunk_transactions_time_limit,
            ecc_time_share,
            chain: chain_store.clone(),
            epoch_manager,
            runtime_adapter,
            sharded_tx_pool: Arc::new(Mutex::new(
                ShardedTransactionPool::new(rng_seed, transaction_pool_size_limit)
                    .with_ecc_size_share(ecc_pool_size_share),
            )),
            pending_transaction_queue: Arc::new(Mutex::new(ShardedPendingTransactionQueue::new())),
            spice_pending_transaction_queue_enabled,
            reed_solomon_encoder: ReedSolomon::new(data_parts, parity_parts).unwrap(),
            chunk_production_info: lru::LruCache::new(
                NonZeroUsize::new(PRODUCTION_TIMES_CACHE_SIZE).unwrap(),
            ),
            prepare_transactions_jobs: PrepareTransactionsManager::new(),
            prepare_transactions_spawner,
            #[cfg(feature = "test_features")]
            prepare_transactions_job_counts: PrepareTransactionsJobCounts::default(),
        }
    }

    /// How long preparing the transactions of a chunk may take now, as the node is set up.
    fn time_limits(&self) -> PrepareTransactionsTimeLimits {
        PrepareTransactionsTimeLimits::new(
            self.chunk_transactions_time_limit.get(),
            self.ecc_time_share.get(),
        )
    }

    pub fn produce_chunk(
        &mut self,
        prev_block: &Block,
        epoch_id: &EpochId,
        last_header: ShardChunkHeader,
        next_height: BlockHeight,
        shard_id: ShardId,
        signer: &Arc<ValidatorSigner>,
        chain_validate: &dyn Fn(&SignedTransaction) -> bool,
        validate_tx_ttl: &dyn Fn(&SignedTransaction) -> bool,
    ) -> Result<Option<ProduceChunkResult>, Error> {
        let chunk_proposer = self
            .epoch_manager
            .get_chunk_producer_info_from_prev_block(prev_block.hash(), shard_id)?
            .take_account_id();
        if signer.validator_id() != &chunk_proposer {
            tracing::trace!(
                target: "client",
                ?chunk_proposer,
                "not a chunk producer for this height"
            );
            return Ok(None);
        }

        if self.should_skip_chunk_production(next_height, shard_id) {
            tracing::debug!(target: "client", "skip chunk production");
            return Ok(None);
        }

        self.produce_chunk_internal(
            prev_block,
            epoch_id,
            last_header,
            next_height,
            shard_id,
            signer,
            chain_validate,
            validate_tx_ttl,
        )
    }

    fn maybe_insert_invalid_transaction(
        mut txs: PreparedTransactions,
        prev_block_hash: CryptoHash,
        insert: bool,
    ) -> PreparedTransactions {
        if insert {
            let signed_tx = SignedTransaction::new(
                near_crypto::Signature::empty(near_crypto::KeyType::ED25519),
                near_primitives::transaction::Transaction::new_v1(
                    "test".parse().unwrap(),
                    near_crypto::PublicKey::empty(near_crypto::KeyType::SECP256K1),
                    "other".parse().unwrap(),
                    3,
                    prev_block_hash,
                ),
            );
            let validated_tx =
                near_primitives::transaction::ValidatedTransaction::new_for_test(signed_tx);
            txs.transactions.push(validated_tx.into());
        }
        txs
    }

    /// Calculates the root of receipt proofs.
    /// All receipts are grouped by receiver_id and hash is calculated
    /// for each such group. Then we merklize these hashes to calculate
    /// the receipts root.
    ///
    /// Receipts root is used in the following ways:
    /// 1. Someone who cares about shard will download all the receipts
    ///    and checks if those correspond to receipts_root.
    /// 2. Anyone who asks for one's incoming receipts will receive a piece
    ///    of incoming receipts only with merkle receipts proofs which can
    ///    be checked locally.
    fn calculate_receipts_root(
        &self,
        epoch_id: &EpochId,
        receipts: &[Receipt],
    ) -> Result<CryptoHash, Error> {
        let shard_layout = self.epoch_manager.get_shard_layout(epoch_id)?;
        let receipts_hashes = Chain::build_receipts_hashes(&receipts, &shard_layout)?;
        let (receipts_root, _) = merklize(&receipts_hashes);
        Ok(receipts_root)
    }

    #[instrument(target = "client", level = "debug", "produce_chunk_internal", skip_all, fields(
        height=%next_height,
        %shard_id,
        ?epoch_id,
        prev_block_hash = ?prev_block.header().hash(),
        chunk_hash = tracing::field::Empty,
        transactions_num = tracing::field::Empty,
        tag_block_production = true,
        tag_chunk_distribution = true,
    ))]
    fn produce_chunk_internal(
        &mut self,
        prev_block: &Block,
        epoch_id: &EpochId,
        last_header: ShardChunkHeader,
        next_height: BlockHeight,
        shard_id: ShardId,
        validator_signer: &Arc<ValidatorSigner>,
        chain_validate: &dyn Fn(&SignedTransaction) -> bool,
        validate_tx_ttl: &dyn Fn(&SignedTransaction) -> bool,
    ) -> Result<Option<ProduceChunkResult>, Error> {
        let span = tracing::Span::current();
        let timer = Instant::now();
        let _timer =
            metrics::PRODUCE_CHUNK_TIME.with_label_values(&[&shard_id.to_string()]).start_timer();
        let prev_block_hash = *prev_block.hash();
        if self.epoch_manager.is_next_block_epoch_start(&prev_block_hash)? {
            let prev_prev_hash = *self.chain.get_block_header(&prev_block_hash)?.prev_hash();
            // If we are to start new epoch, check if the previous block is
            // caught up. If it is not the case, we wouldn't be able to
            // apply block with the new chunk, so we also skip chunk production.
            if !ChainStore::prev_block_is_caught_up(&self.chain, &prev_prev_hash, &prev_block_hash)
            {
                tracing::debug!(target: "client", "prev block is not caught up");
                return Err(Error::ChunkProducer(
                    "State for the epoch is not downloaded yet, skipping chunk production"
                        .to_string(),
                ));
            }
        }

        tracing::debug!(target: "client", "start producing the chunk");

        let shard_uid = shard_id_to_uid(self.epoch_manager.as_ref(), shard_id, epoch_id)?;
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(epoch_id)?;
        let chunk_extra = if ProtocolFeature::Spice.enabled(protocol_version) {
            // TODO(spice): using default values as a placeholder is a temporary hack
            Arc::new(ChunkExtra::new_with_only_state_root(&Default::default()))
        } else {
            self.chain
                .chunk_store()
                .get_chunk_extra(&prev_block_hash, &shard_uid)
                .map_err(|err| Error::ChunkProducer(format!("No chunk extra available: {}", err)))?
        };

        let cached_transactions =
            self.get_cached_prepared_transactions(prev_block, shard_uid, chunk_extra.gas_limit())?;
        let prepared_transactions = match self.adversarial.produce_mode {
            Some(AdvProduceChunksMode::ProduceWithoutTx) => PreparedTransactions::new(),
            _ => match cached_transactions {
                Some(txs) => txs,
                None => self.prepare_transactions(
                    shard_uid,
                    prev_block,
                    chunk_extra.as_ref(),
                    chain_validate,
                    validate_tx_ttl,
                    protocol_version,
                )?,
            },
        };

        let prepared_transactions = Self::maybe_insert_invalid_transaction(
            prepared_transactions,
            prev_block_hash,
            self.adversarial.produce_invalid_tx_in_chunks,
        );
        let num_filtered_transactions = prepared_transactions.transactions.len();
        let (tx_root, _) = merklize(&prepared_transactions.transactions);
        let tx_root = if matches!(
            self.adversarial.produce_mode,
            Some(AdvProduceChunksMode::ProduceWithCorruptedTxRoot)
        ) {
            CryptoHash::hash_bytes(b"corrupted_tx_root")
        } else {
            tx_root
        };
        let outgoing_receipts = ChainStore::get_outgoing_receipts_for_shard_from_store(
            &self.chain,
            self.epoch_manager.as_ref(),
            prev_block_hash,
            shard_id,
            last_header.height_included(),
        )?;

        let outgoing_receipts_root = self.calculate_receipts_root(epoch_id, &outgoing_receipts)?;
        let gas_used = chunk_extra.gas_used();
        let gas_limit = chunk_extra.gas_limit();
        let (gas_used, gas_limit) = if self.adversarial.produce_max_gas_chunk_header {
            // gas_limit too: empty chunks have prev_gas_used == 0, which won't overflow.
            (Gas::MAX, Gas::MAX)
        } else if self.adversarial.produce_invalid_chunks {
            (gas_used.checked_add(Gas::from_gas(1)).unwrap(), gas_limit)
        } else {
            (gas_used, gas_limit)
        };

        let congestion_info = chunk_extra.congestion_info();
        let bandwidth_requests = chunk_extra.bandwidth_requests();
        debug_assert!(
            bandwidth_requests.is_some(),
            "Expected bandwidth_request to be Some after BandwidthScheduler feature enabled"
        );

        let protocol_version = self.epoch_manager.get_epoch_protocol_version(epoch_id)?;
        let (chunk, merkle_paths) = if ProtocolFeature::Spice.enabled(protocol_version) {
            ShardChunkWithEncoding::new_for_spice(
                prev_block_hash,
                next_height,
                shard_id,
                prepared_transactions.transactions,
                outgoing_receipts.clone(),
                outgoing_receipts_root,
                tx_root,
                &*validator_signer,
                &mut self.reed_solomon_encoder,
            )
        } else {
            ShardChunkWithEncoding::new(
                prev_block_hash,
                *chunk_extra.state_root(),
                *chunk_extra.outcome_root(),
                next_height,
                shard_id,
                gas_used,
                gas_limit,
                chunk_extra.balance_burnt(),
                chunk_extra.validator_proposals().collect(),
                prepared_transactions.transactions,
                outgoing_receipts.clone(),
                outgoing_receipts_root,
                tx_root,
                congestion_info,
                bandwidth_requests.cloned().unwrap_or_else(BandwidthRequests::empty),
                chunk_extra.proposed_split().cloned(),
                &*validator_signer,
                &mut self.reed_solomon_encoder,
            )
        };

        let encoded_chunk = chunk.to_encoded_shard_chunk();
        span.record("chunk_hash", tracing::field::debug(encoded_chunk.chunk_hash()));
        span.record("transactions_num", tracing::field::display(num_filtered_transactions));
        tracing::debug!(
            target: "client",
            num_filtered_transactions,
            num_outgoing_receipts = outgoing_receipts.len(),
            "finished producing the chunk"
        );

        metrics::CHUNK_PRODUCED_TOTAL.inc();

        metrics::CHUNK_TRANSACTIONS_TOTAL
            .with_label_values(&[&shard_id.to_string()])
            .inc_by(num_filtered_transactions as u64);

        self.chunk_production_info.put(
            (next_height, shard_id),
            ChunkProduction {
                chunk_production_time: Some(self.clock.now_utc()),
                chunk_production_duration_millis: Some(
                    (self.clock.now().signed_duration_since(timer)).whole_milliseconds().max(0)
                        as u64,
                ),
            },
        );
        // When some transactions from the pool didn't fit into the chunk due to a limit, it's reported in a metric.
        metrics::PRODUCE_CHUNK_TRANSACTIONS_LIMITED_BY
            .with_label_values(&[
                shard_id.to_string().as_str(),
                prepared_transactions.limited_by.as_ref(),
            ])
            .inc();

        Ok(Some(ProduceChunkResult {
            chunk,
            encoded_chunk_parts_paths: merkle_paths,
            receipts: outgoing_receipts,
        }))
    }

    fn new_pending_tx_session(&self, shard_uid: ShardUId) -> PendingTxSession {
        PendingTxSession::new(Arc::clone(&self.pending_transaction_queue), shard_uid)
    }

    /// Prepares an ordered list of valid transactions from the pool up the limits.
    #[instrument(
        target = "client",
        level = "trace",
        "producer_prepare_transactions",
        skip_all,
        fields(
            height = prev_block.header().height() + 1,
            shard_id = %shard_uid.shard_id(),
            tag_block_production = true
        )
    )]
    fn prepare_transactions(
        &self,
        shard_uid: ShardUId,
        prev_block: &Block,
        chunk_extra: &ChunkExtra,
        chain_validate: &dyn Fn(&SignedTransaction) -> bool,
        validate_tx_ttl: &dyn Fn(&SignedTransaction) -> bool,
        protocol_version: ProtocolVersion,
    ) -> Result<PreparedTransactions, Error> {
        let shard_id = shard_uid.shard_id();
        let mut pool_guard = self.sharded_tx_pool.lock();
        // (prepared_transactions, skipped_transactions_to_reintroduce)
        let (prepared_transactions, skipped_transactions) =
            if let Some(mut iter) = pool_guard.get_pool_iterator(shard_uid) {
                let skip_verification = matches!(
                    self.adversarial.produce_mode,
                    Some(AdvProduceChunksMode::ProduceWithoutTxVerification)
                );

                if skip_verification {
                    let mut res = vec![];
                    // This mode is for signed transactions only.
                    while let Some(group) = iter.next_signed() {
                        res.push(group.next().unwrap().into());
                    }
                    (
                        PreparedTransactions { transactions: res, ..PreparedTransactions::new() },
                        Vec::new(),
                    )
                } else if ProtocolFeature::Spice.enabled(protocol_version) {
                    // SPICE path: use prepare_transactions_extra with pending transaction queue
                    // constraints. Use the last certified block's ChunkExtra for
                    // state validation (the certified block is guaranteed to have
                    // been executed, so its state root is available).
                    let certified_header =
                        get_last_certified_block_header(&self.chain, &prev_block.hash())?;
                    let chunk_store = self.chain.chunk_store();
                    let certified_chunk_extra =
                        chunk_store.get_chunk_extra(certified_header.hash(), &shard_uid);
                    // A split's child has no chunk extra at a certified block before the
                    // split. Its transactions wait in the pool until certification gets there.
                    let certified_shard_layout =
                        self.epoch_manager.get_shard_layout(certified_header.epoch_id())?;
                    if certified_chunk_extra.is_err()
                        && !certified_shard_layout.shard_ids().any(|id| id == shard_id)
                    {
                        return Ok(PreparedTransactions::new());
                    }
                    let certified_chunk_extra = certified_chunk_extra?;
                    let trie = self.runtime_adapter.get_trie_for_shard(
                        shard_id,
                        certified_header.hash(),
                        *certified_chunk_extra.state_root(),
                        true,
                    )?;
                    let trie = trie.recording_reads_new_recorder();
                    let state_update = TrieUpdate::new(trie);
                    // Per-shard congestion from the last certified block's executed
                    // ChunkExtras, gating tx admission (local gas throttling + filtering
                    // to congested shards).
                    let congestion_info = spice_block_congestion_info(
                        &self.chain,
                        self.epoch_manager.as_ref(),
                        certified_header.as_ref(),
                    )?;
                    let prev_block_context = PrepareTransactionsBlockContext::new(
                        prev_block,
                        &*self.epoch_manager,
                        congestion_info,
                        // TODO(spice): a placeholder under Spice, where the chunk extra has no
                        // gas limit. Packing doesn't use it now; the producer's dry run of ECCs
                        // will, for their compute share. Get the real one before ECCs are packed
                        // under Spice. Also check `starts_new_epoch`: it comes from `prev_block`,
                        // while the state is the last certified block's.
                        chunk_extra.gas_limit(),
                    )?;
                    let mut session = self.new_pending_tx_session(shard_uid);
                    let ptq_enabled = self.spice_pending_transaction_queue_enabled;
                    let (prepared, skipped) = self.runtime_adapter.prepare_transactions_extra(
                        state_update,
                        shard_id,
                        prev_block_context,
                        &mut iter,
                        chain_validate,
                        validate_tx_ttl,
                        HashSet::new(),
                        &mut |tx| {
                            if ptq_enabled {
                                session.check_pending(tx)
                            } else {
                                PendingTxCheckResult::Admit(PendingConstraints::default())
                            }
                        },
                        self.time_limits(),
                        None,
                        None,
                    )?;
                    (prepared, skipped.0)
                } else {
                    let storage_config = RuntimeStorageConfig {
                        state_root: *chunk_extra.state_root(),
                        source: near_chain::types::StorageDataSource::Db,
                        state_patch: Default::default(),
                    };
                    let prev_block_context = PrepareTransactionsBlockContext::new(
                        prev_block,
                        &*self.epoch_manager,
                        prev_block.block_congestion_info(),
                        chunk_extra.gas_limit(),
                    )?;
                    let (prepared, skipped) = self.runtime_adapter.prepare_transactions(
                        storage_config,
                        shard_id,
                        prev_block_context,
                        &mut iter,
                        chain_validate,
                        validate_tx_ttl,
                        self.time_limits(),
                    )?;
                    (prepared, skipped.0)
                }
            } else {
                (PreparedTransactions::new(), Vec::new())
            };
        // Reintroduce valid transactions back to the pool. They will be removed
        // when the chunk is included into the block. The skipped ones (from pending transaction
        // queue constraints, or ECCs that came before the packed one) go back as well.
        let reintroduced_count = pool_guard.reintroduce_prepared(
            shard_uid,
            prepared_transactions.transactions.clone(),
            skipped_transactions,
        );

        if reintroduced_count < prepared_transactions.transactions.len() {
            tracing::trace!(
                target: "client",
                reintroduced_count,
                num_tx = prepared_transactions.transactions.len(),
                "reintroduced transactions"
            );
        }
        Ok(prepared_transactions)
    }

    fn should_skip_chunk_production(
        &self,
        next_block_height: BlockHeight,
        shard_id: ShardId,
    ) -> bool {
        let Some(adv_produce_chunks) = &self.adversarial.produce_mode else {
            return false;
        };
        match adv_produce_chunks {
            AdvProduceChunksMode::StopProduce => {
                tracing::info!(
                    target: "adversary",
                    next_block_height,
                    "skipping chunk production due to adversary configuration"
                );
                true
            }
            AdvProduceChunksMode::SkipWindow { window_size, skip_length } => self
                .should_skip_chunk_production_window(
                    next_block_height,
                    shard_id,
                    *window_size,
                    *skip_length,
                ),
            AdvProduceChunksMode::Valid
            | AdvProduceChunksMode::ProduceWithoutTx
            | AdvProduceChunksMode::ProduceWithoutTxValidityCheck
            | AdvProduceChunksMode::ProduceWithoutTxVerification
            | AdvProduceChunksMode::ProduceWithCorruptedTxRoot => false,
        }
    }

    fn should_skip_chunk_production_window(
        &self,
        next_block_height: BlockHeight,
        shard_id: ShardId,
        window_size: u64,
        skip_length: u64,
    ) -> bool {
        let window_start = next_block_height / window_size * window_size;
        let offset = {
            // Deterministic random: hash the window_start and shard_id to get a seed.
            // This ensures different chunk producers for the same shard skip the same
            // range.
            let mut seed_bytes = vec![];
            seed_bytes.extend_from_slice(&window_start.to_le_bytes());
            seed_bytes.extend_from_slice(&shard_id.to_le_bytes());
            let hash = near_primitives::hash::hash(&seed_bytes);
            let mut rng = rand::rngs::StdRng::from_seed(hash.0);
            let max_offset = window_size - skip_length;
            rng.gen_range(0..=max_offset)
        };
        let skip_start = window_start + offset;
        let skip_end = skip_start + skip_length;
        tracing::debug!(
            target: "adversary",
            window_start,
            skip_start,
            skip_end,
            "computed chunk skipping window"
        );
        let should_skip = next_block_height >= skip_start && next_block_height < skip_end;
        if should_skip {
            tracing::info!(
                target: "adversary",
                next_block_height,
                skip_start,
                skip_end,
                "skipping chunk production in skip window"
            );
        }
        should_skip
    }

    /// Start a background job which performs early transaction preparation. Early transaction
    /// preparation starts as soon as the post-state TrieUpdate of applied chunk is available.
    pub fn start_prepare_transactions_job(
        &mut self,
        shard_update_key: CachedShardUpdateKey,
        shard_uid: ShardUId,
        state: TrieUpdate,
        post_state_nodes: Receiver<PostStateNodes>,
        prev_block_context: PrepareTransactionsBlockContext,
        prev_chunk_tx_hashes: HashSet<CryptoHash>,
        tx_validity_period_check: impl Fn(&SignedTransaction) -> bool + Send + 'static,
        validate_tx_ttl: impl Fn(&SignedTransaction) -> bool + Send + 'static,
    ) {
        // next_epoch_id is epoch_id of the current block (block for which height we are preparing
        // transactions).
        let protocol_version = self
            .epoch_manager
            .get_epoch_protocol_version(&prev_block_context.next_epoch_id)
            .unwrap();
        if ProtocolFeature::Spice.enabled(protocol_version) {
            return;
        }

        if matches!(
            self.adversarial.produce_mode,
            Some(AdvProduceChunksMode::ProduceWithoutTx)
                | Some(AdvProduceChunksMode::ProduceWithoutTxVerification)
        ) {
            return;
        }

        let tx_validity_period_check: Box<dyn Fn(&SignedTransaction) -> bool + Send + 'static> =
            match self.adversarial.produce_mode {
                Some(AdvProduceChunksMode::ProduceWithoutTxValidityCheck) => Box::new(|_| true),
                _ => Box::new(tx_validity_period_check),
            };

        let next_height = prev_block_context.height + 1;
        let _span = tracing::trace_span!(
            target: "client",
            "start_prepare_transactions_job",
            height = next_height,
            shard_id = %shard_uid.shard_id(),
            tag_block_production = true,
        )
        .entered();

        let prepare_job_key = PrepareTransactionsJobKey {
            shard_uid,
            shard_update_key,
            prev_block_context: prev_block_context.clone(),
        };

        let prepare_job_inputs = PrepareTransactionsJobInputs {
            runtime_adapter: self.runtime_adapter.clone(),
            state,
            post_state_nodes: Some(ParentPostStateNodes { shard_uid, receiver: post_state_nodes }),
            shard_uid,
            prev_block_context,
            tx_pool: self.sharded_tx_pool.clone(),
            tx_validity_period_check,
            validate_tx_ttl: Box::new(validate_tx_ttl),
            prev_chunk_tx_hashes,
            time_limits: self.time_limits(),
        };
        let prepare_job = self.prepare_transactions_jobs.push(prepare_job_key, prepare_job_inputs);

        // Run the preparation job on a separate thread
        self.prepare_transactions_spawner.spawn("prepare_transactions", move || {
            let _span = tracing::trace_span!(
                target: "client", "run_prepare_transactions_job",
                height = next_height,
                shard_id = %shard_uid.shard_id(),
                tag_block_production = true)
            .entered();
            prepare_job.run_job();
        });
        self.count_prepare_transactions_job(
            shard_uid.shard_id(),
            PrepareTransactionsJobEvent::Started,
        );
    }

    /// Updates the job metric and, under `test_features`, the matching job count.
    fn count_prepare_transactions_job(
        &mut self,
        shard_id: ShardId,
        event: PrepareTransactionsJobEvent,
    ) {
        let metric = match event {
            PrepareTransactionsJobEvent::Started => {
                &metrics::PREPARE_TRANSACTIONS_JOB_STARTED_TOTAL
            }
            PrepareTransactionsJobEvent::ResultUsed => {
                &metrics::PREPARE_TRANSACTIONS_JOB_RESULT_USED_TOTAL
            }
            PrepareTransactionsJobEvent::ResultNotFound => {
                &metrics::PREPARE_TRANSACTIONS_JOB_RESULT_NOT_FOUND_TOTAL
            }
            PrepareTransactionsJobEvent::Error => &metrics::PREPARE_TRANSACTIONS_JOB_ERROR_TOTAL,
        };
        metric.with_label_values(&[&shard_id.to_string()]).inc();
        #[cfg(feature = "test_features")]
        {
            let counts = &mut self.prepare_transactions_job_counts;
            let count = match event {
                PrepareTransactionsJobEvent::Started => &mut counts.started,
                PrepareTransactionsJobEvent::ResultUsed => &mut counts.result_used,
                PrepareTransactionsJobEvent::ResultNotFound => &mut counts.result_not_found,
                PrepareTransactionsJobEvent::Error => &mut counts.error,
            };
            *count += 1;
        }
    }

    /// Get transactions that were prepared using the background prepare transactions job.
    /// Returns None when the job doesn't exist or doesn't match the expected inputs.
    fn get_cached_prepared_transactions(
        &mut self,
        prev_block: &Block,
        shard_uid: ShardUId,
        gas_limit: Gas,
    ) -> Result<Option<PreparedTransactions>, Error> {
        let chunks = prev_block.chunks();
        let prev_block_context = OptimisticBlockKeySource {
            height: prev_block.header().height(),
            prev_block_hash: *prev_block.header().prev_hash(),
            block_timestamp: prev_block.header().raw_timestamp(),
            random_seed: *prev_block.header().random_value(),
        };
        let shard_id = shard_uid.shard_id();
        let prev_chunk_shard_update_key: CachedShardUpdateKey =
            Chain::get_cached_shard_update_key(&prev_block_context, &chunks, shard_id);

        let prepare_job_key = PrepareTransactionsJobKey {
            shard_uid,
            shard_update_key: prev_chunk_shard_update_key,
            prev_block_context: PrepareTransactionsBlockContext::new(
                prev_block,
                &*self.epoch_manager,
                prev_block.block_congestion_info(),
                gas_limit,
            )?,
        };

        let next_height = prev_block.header().height() + 1;
        let Some(result) = self.prepare_transactions_jobs.pop_job_result(prepare_job_key) else {
            tracing::trace!(
                target: "client",
                %next_height,
                %shard_id,
                ?prev_chunk_shard_update_key,
                "cached prepared transactions not found"
            );
            self.count_prepare_transactions_job(
                shard_id,
                PrepareTransactionsJobEvent::ResultNotFound,
            );
            return Ok(None);
        };
        match result {
            Err(err) => {
                tracing::error!(
                    target: "client",
                    %next_height,
                    %shard_id,
                    ?prev_chunk_shard_update_key,
                    ?err,
                    "error preparing transactions",
                );
                self.count_prepare_transactions_job(shard_id, PrepareTransactionsJobEvent::Error);
                Ok(None)
            }
            Ok(txs) => {
                tracing::trace!(
                    target: "client",
                    %next_height,
                    %shard_id,
                    ?prev_chunk_shard_update_key,
                    num_txs = txs.transactions.len(),
                    "found cached prepared transactions"
                );
                self.count_prepare_transactions_job(
                    shard_id,
                    PrepareTransactionsJobEvent::ResultUsed,
                );
                Ok(Some(txs))
            }
        }
    }
}
