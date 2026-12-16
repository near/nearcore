use crate::metrics;
use crate::pending_transaction_queue::ShardedPendingTransactionQueue;
use near_async::messaging::CanSend;
use near_async::messaging::Handler;
use near_async::multithread::MultithreadRuntimeHandle;
use near_async::{ActorSystem, messaging};
use near_chain::check_transaction_validity_period;
use near_chain::spice::chunk_application::spice_shard_congestion_info;
use near_chain::spice::core::get_last_certified_block_header;
use near_chain::types::PendingConstraints;
use near_chain::types::RuntimeAdapter;
use near_chain::types::Tip;
use near_chain_configs::MutableValidatorSigner;
use near_chunks::client::ShardedTransactionPool;
use near_epoch_manager::EpochManagerAdapter;
use near_epoch_manager::shard_assignment::account_id_to_shard_id;
use near_epoch_manager::shard_tracker::ShardTracker;
use near_network::client::ProcessTxRequest;
use near_network::client::ProcessTxResponse;
use near_network::types::NetworkRequests;
use near_network::types::PeerManagerAdapter;
use near_network::types::PeerManagerMessageRequest;
use near_pool::InsertTransactionResult;
use near_primitives::errors::InvalidTxError;
use near_primitives::stateless_validation::ChunkProductionKey;
use near_primitives::transaction::{TransactionEnvelope, ValidatedTransactionEnvelope};
use near_primitives::types::AccountId;
use near_primitives::types::BlockHeightDelta;
use near_primitives::types::EpochId;
use near_primitives::types::ShardId;
use near_primitives::version::ProtocolFeature;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;

impl Handler<ProcessTxRequest> for RpcHandlerActor {
    fn handle(&mut self, msg: ProcessTxRequest) {
        Handler::<ProcessTxRequest, ProcessTxResponse>::handle(self, msg);
    }
}

impl Handler<ProcessTxRequest, ProcessTxResponse> for RpcHandlerActor {
    fn handle(&mut self, msg: ProcessTxRequest) -> ProcessTxResponse {
        let ProcessTxRequest { transaction, is_forwarded, check_only } = msg;
        self.process_tx(transaction, is_forwarded, check_only)
    }
}

impl messaging::Actor for RpcHandlerActor {}

pub fn spawn_rpc_handler_actor(
    actor_system: ActorSystem,
    config: RpcHandlerConfig,
    tx_pool: Arc<Mutex<ShardedTransactionPool>>,
    pending_transaction_queue: Arc<Mutex<ShardedPendingTransactionQueue>>,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    validator_signer: MutableValidatorSigner,
    runtime: Arc<dyn RuntimeAdapter>,
    network_adapter: PeerManagerAdapter,
) -> MultithreadRuntimeHandle<RpcHandlerActor> {
    let actor = RpcHandlerActor::new(
        config.clone(),
        tx_pool,
        pending_transaction_queue,
        epoch_manager,
        shard_tracker,
        validator_signer,
        runtime,
        network_adapter,
    );
    actor_system.spawn_multithread_actor(config.handler_threads, move || actor.clone())
}

#[derive(Clone)]
pub struct RpcHandlerConfig {
    pub handler_threads: usize,
    pub tx_routing_height_horizon: u64,
    pub disable_tx_routing: bool,
    pub epoch_length: u64,
    pub transaction_validity_period: BlockHeightDelta,
    pub spice_pending_transaction_queue_enabled: bool,
}

/// Accepts and processes rpc requests (`process_tx`, etc) and does some preprocessing on incoming data.
///
/// Supposed to run multithreaded.
/// Connects to the Client actor via (thread-safe) queues and pools to pass the data for consumption.
#[derive(Clone)]
pub struct RpcHandlerActor {
    config: RpcHandlerConfig,

    tx_pool: Arc<Mutex<ShardedTransactionPool>>,
    pending_transaction_queue: Arc<Mutex<ShardedPendingTransactionQueue>>,

    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    shard_tracker: ShardTracker,
    validator_signer: MutableValidatorSigner,
    runtime: Arc<dyn RuntimeAdapter>,
    network_adapter: PeerManagerAdapter,
}

impl RpcHandlerActor {
    pub fn new(
        config: RpcHandlerConfig,
        tx_pool: Arc<Mutex<ShardedTransactionPool>>,
        pending_transaction_queue: Arc<Mutex<ShardedPendingTransactionQueue>>,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        shard_tracker: ShardTracker,
        validator_signer: MutableValidatorSigner,
        runtime: Arc<dyn RuntimeAdapter>,
        network_adapter: PeerManagerAdapter,
    ) -> Self {
        let chain_store = runtime.store().chain_store();

        Self {
            config,
            tx_pool,
            pending_transaction_queue,
            validator_signer,
            chain_store,
            epoch_manager,
            runtime,
            shard_tracker,
            network_adapter,
        }
    }

    /// Submits the transaction, signed or an ECC, for future inclusion into the chain.
    ///
    /// If accepted, it will be added to the transaction pool and possibly forwarded to another validator.
    #[must_use]
    pub fn process_tx(
        &self,
        tx: impl Into<TransactionEnvelope>,
        is_forwarded: bool,
        check_only: bool,
    ) -> ProcessTxResponse {
        let tx = tx.into();
        match self.process_tx_internal(&tx, is_forwarded, check_only) {
            Ok(response) => response,
            Err(err) => {
                let signer = self.validator_signer.get();
                let me = signer.as_ref().map(|signer| signer.validator_id());
                tracing::error!(target: "client", ?me, ?tx, ?err, "failed to process tx");
                ProcessTxResponse::InternalError(err.to_string())
            }
        }
    }

    /// Process transaction and either add it to the mempool or return to redirect to another validator.
    fn process_tx_internal(
        &self,
        tx: &TransactionEnvelope,
        is_forwarded: bool,
        check_only: bool,
    ) -> Result<ProcessTxResponse, near_client_primitives::types::Error> {
        // A repeat of an external call that already ran goes nowhere, before any check that the
        // call's own run may have changed. A sender that waits finds the earlier inclusion.
        if let TransactionEnvelope::Unsigned(ecc) = tx
            && self.runtime.external_call_cache().is_repeat(ecc.hash_without_state_init())
        {
            tracing::trace!(target: "client", tx_hash = ?tx.get_hash(), "repeat of an ECC that ran");
            return Ok(ProcessTxResponse::ValidTx);
        }
        let head = self.chain_store.head()?;
        let signer = self.validator_signer.get();
        let me = signer.as_ref().map(|vs| vs.validator_id());
        let cur_block = self.chain_store.get_block(&head.last_block_hash)?;
        let cur_block_header = cur_block.header();
        // here it is fine to use `cur_block_header` as it is a best effort estimate. If the transaction
        // were to be included, the block that the chunk points to will have height >= height of
        // `cur_block_header`.
        if let Err(e) = check_transaction_validity_period(
            &self.chain_store,
            &cur_block_header,
            tx.block_hash(),
            self.config.transaction_validity_period,
        ) {
            tracing::trace!(target: "client", ?tx, "invalid tx: expired or from a different fork");
            return Ok(ProcessTxResponse::InvalidTx(e));
        }
        let gas_price = cur_block_header.next_gas_price();
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&head.last_block_hash)?;
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(&epoch_id)?;
        let shard_layout = self.epoch_manager.get_shard_layout(&epoch_id)?;
        let receiver_shard = shard_layout.account_id_to_shard_id(tx.receiver_id());
        // TODO(spice): get_last_certified_block_header does multiple DB reads
        // (loading uncertified chunks + block headers). Cache the last certified
        // block header for the current head, or store the last-certified hash in
        // chain state so this is O(1).
        let spice_certified_header = if ProtocolFeature::Spice.enabled(protocol_version) {
            Some(get_last_certified_block_header(&self.chain_store, &head.last_block_hash)?)
        } else {
            None
        };

        let receiver_congestion_info = if let Some(certified_header) = &spice_certified_header {
            // Receiver-shard congestion from the last certified block's executed
            // ChunkExtras, to reject transactions to a congested shard.
            spice_shard_congestion_info(
                &self.chain_store,
                &shard_layout,
                certified_header.as_ref(),
                receiver_shard,
            )
        } else {
            cur_block.block_congestion_info().get(&receiver_shard).copied()
        };

        let validated_tx = match self.runtime.validate_tx(
            &shard_layout,
            tx.clone(),
            protocol_version,
            receiver_congestion_info,
        ) {
            Ok(validated_tx) => validated_tx,
            Err((err, tx)) => {
                tracing::trace!(target: "client", tx_hash = ?tx.get_hash(), ?err, "invalid tx during basic validation");
                return Ok(ProcessTxResponse::InvalidTx(err));
            }
        };

        let shard_uid = shard_layout.account_id_to_shard_uid(tx.routing_account_id());
        let shard_id = shard_uid.shard_id();

        if self.shard_tracker.cares_about_shard_this_or_next_epoch(&head.last_block_hash, shard_id)
        {
            // Under spice the transaction is checked against the last certified block's state.
            // That block can precede a split of the account's shard, whose state then is the
            // parent's.
            let certified_shard_layout = spice_certified_header
                .as_ref()
                .map(|header| self.epoch_manager.get_shard_layout(header.epoch_id()))
                .transpose()?;
            let state_shard_layout = certified_shard_layout.as_ref().unwrap_or(&shard_layout);
            let state_shard_uid =
                state_shard_layout.account_id_to_shard_uid(tx.routing_account_id());
            let chunk_store = self.chain_store.chunk_store();
            let state_root_block_hash =
                spice_certified_header.as_deref().map_or(&head.last_block_hash, |h| h.hash());
            let state_root =
                match chunk_store.get_chunk_extra(state_root_block_hash, &state_shard_uid) {
                    Ok(chunk_extra) => *chunk_extra.state_root(),
                    Err(err) => {
                        if is_forwarded {
                            tracing::debug!(
                                target: "client",
                                ?me,
                                %shard_id,
                                tx_hash = ?tx.get_hash(),
                                ?err,
                                "node has not caught up yet, dropping forwarded tx"
                            );
                            return Ok(ProcessTxResponse::Dropped);
                        } else {
                            self.forward_tx(&epoch_id, tx)?;
                            return Ok(ProcessTxResponse::RequestRouted);
                        }
                    }
                };
            let constraints = if spice_certified_header.is_some() {
                // TODO(spice): hold ECCs to these constraints as well, once the producer packs
                // them under Spice
                match tx.as_signed() {
                    Some(signed_tx) if self.config.spice_pending_transaction_queue_enabled => {
                        let ptq = self.pending_transaction_queue.lock();
                        ptq.get(&shard_uid)
                            .map(|q| q.get_pending_constraints(signed_tx))
                            .unwrap_or_default()
                    }
                    _ => PendingConstraints::default(),
                }
            } else {
                PendingConstraints::default()
            };
            let state_check = match &validated_tx {
                ValidatedTransactionEnvelope::Signed(validated_tx) => {
                    self.runtime.can_verify_and_charge_tx(
                        state_shard_layout,
                        gas_price,
                        state_root,
                        validated_tx,
                        protocol_version,
                        &constraints,
                    )
                }
                ValidatedTransactionEnvelope::Unsigned(ecc) => self.runtime.can_accept_ecc(
                    state_shard_layout,
                    gas_price,
                    state_root,
                    ecc,
                    protocol_version,
                ),
            };
            match state_check {
                Ok(()) => {}
                Err(InvalidTxError::StorageError(err)) => {
                    return Err(near_chain_primitives::Error::StorageError(err).into());
                }
                Err(err) => {
                    tracing::trace!(target: "client", ?err, "invalid tx");
                    return Ok(ProcessTxResponse::InvalidTx(err));
                }
            }
            if check_only {
                return Ok(ProcessTxResponse::ValidTx);
            }
            // Transactions only need to be recorded if this node is a chunk producer for the transaction's shard.
            if self.is_chunk_producer_for_transaction(&head, tx.routing_account_id())? {
                let mut pool = self.tx_pool.lock();
                match pool.insert_transaction(shard_uid, validated_tx) {
                    InsertTransactionResult::Success => {
                        tracing::trace!(target: "client", ?shard_uid, tx_hash = ?tx.get_hash(), "recorded a transaction");
                    }
                    InsertTransactionResult::Duplicate => {
                        tracing::trace!(target: "client", ?shard_uid, tx_hash = ?tx.get_hash(), "duplicate transaction, not forwarding it");
                        return Ok(ProcessTxResponse::ValidTx);
                    }
                    InsertTransactionResult::NoSpaceLeft => {
                        if is_forwarded {
                            tracing::trace!(target: "client", ?shard_uid, tx_hash = ?tx.get_hash(), "transaction pool is full, dropping the transaction");
                        } else {
                            tracing::trace!(target: "client", ?shard_uid, tx_hash = ?tx.get_hash(), "transaction pool is full, trying to forward the transaction");
                        }
                    }
                }
            }

            // Active validator:
            //   possibly forward to next epoch validators
            // Not active validator:
            //   forward to current epoch validators,
            //   possibly forward to next epoch validators
            if self.active_validator(shard_id)? {
                tracing::trace!(target: "client", account = ?me, %shard_id, tx_hash = ?tx.get_hash(), is_forwarded, "recording a transaction");
                metrics::TRANSACTION_RECEIVED_VALIDATOR.inc();

                if !is_forwarded && !self.config.disable_tx_routing {
                    self.possibly_forward_tx_to_next_epoch(tx)?;
                }
                return Ok(ProcessTxResponse::ValidTx);
            }
            if !is_forwarded {
                tracing::trace!(target: "client", %shard_id, tx_hash = ?tx.get_hash(), "forwarding a transaction");
                metrics::TRANSACTION_RECEIVED_NON_VALIDATOR.inc();
                // Only skip forwarding if we're a validator node.
                if self.config.disable_tx_routing && me.is_some() {
                    tracing::trace!(target: "client", %shard_id, tx_hash = ?tx.get_hash(), "Tx routing disabled.");
                    return Ok(ProcessTxResponse::ValidTx);
                }
                self.forward_tx(&epoch_id, tx)?;
                return Ok(ProcessTxResponse::RequestRouted);
            }
            tracing::trace!(target: "client", %shard_id, tx_hash = ?tx.get_hash(), "non-validator received a forwarded transaction, dropping it");
            metrics::TRANSACTION_RECEIVED_NON_VALIDATOR_FORWARDED.inc();
            return Ok(ProcessTxResponse::Dropped);
        }

        if check_only {
            return Ok(ProcessTxResponse::DoesNotTrackShard);
        }
        if is_forwarded {
            // Received forwarded transaction but we are not tracking the shard
            tracing::trace!(target: "client", ?me, %shard_id, tx_hash = ?tx.get_hash(), "received forwarded transaction but no tracking shard");
            return Ok(ProcessTxResponse::Dropped);
        }
        // We are not tracking this shard, so there is no way to validate this tx. Just rerouting.
        self.forward_tx(&epoch_id, tx).map(|()| ProcessTxResponse::RequestRouted)
    }

    /// Forwards given transaction to upcoming validators.
    fn forward_tx(
        &self,
        epoch_id: &EpochId,
        tx: &TransactionEnvelope,
    ) -> Result<(), near_client_primitives::types::Error> {
        let routing_account_id = tx.routing_account_id();
        let shard_id =
            account_id_to_shard_id(self.epoch_manager.as_ref(), routing_account_id, epoch_id)?;
        // Use the header head to make sure the list of validators is as
        // up-to-date as possible.
        let head = self.chain_store.header_head()?;
        let maybe_next_epoch_id = self.get_next_epoch_id_if_at_boundary(&head)?;

        let mut validators = HashSet::new();
        for horizon in (2..=self.config.tx_routing_height_horizon)
            .chain(vec![self.config.tx_routing_height_horizon * 2].into_iter())
        {
            let target_height = head.height + horizon - 1;
            let validator = self
                .epoch_manager
                .get_chunk_producer_info(&ChunkProductionKey {
                    epoch_id: *epoch_id,
                    height_created: target_height,
                    shard_id,
                })?
                .take_account_id();
            validators.insert(validator);
            if let Some(next_epoch_id) = &maybe_next_epoch_id {
                let next_shard_id = account_id_to_shard_id(
                    self.epoch_manager.as_ref(),
                    routing_account_id,
                    next_epoch_id,
                )?;
                let validator = self
                    .epoch_manager
                    .get_chunk_producer_info(&ChunkProductionKey {
                        epoch_id: *next_epoch_id,
                        height_created: target_height,
                        shard_id: next_shard_id,
                    })?
                    .take_account_id();
                validators.insert(validator);
            }
        }

        let signer = self.validator_signer.get();
        if let Some(account_id) = signer.as_ref().map(|bp| bp.validator_id()) {
            validators.remove(account_id);
        }
        for validator in validators {
            let tx_hash = tx.get_hash();
            tracing::trace!(target: "client", me = ?signer.as_ref().map(|bp| bp.validator_id()), ?tx_hash, ?validator, %shard_id, "routing a transaction");

            // Send message to network to actually forward transaction.
            self.network_adapter.send(PeerManagerMessageRequest::NetworkRequests(
                NetworkRequests::ForwardTx(validator, tx.clone()),
            ));
        }

        Ok(())
    }

    /// Determine if I am a validator in next few blocks for specified shard, assuming epoch doesn't change.
    fn active_validator(
        &self,
        shard_id: ShardId,
    ) -> Result<bool, near_client_primitives::types::Error> {
        let head = self.chain_store.head()?;
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&head.last_block_hash)?;

        let signer = self.validator_signer.get();
        let account_id = if let Some(vs) = signer.as_ref() {
            vs.validator_id()
        } else {
            return Ok(false);
        };

        for i in 1..=self.config.tx_routing_height_horizon {
            let chunk_producer = self
                .epoch_manager
                .get_chunk_producer_info(&ChunkProductionKey {
                    epoch_id,
                    height_created: head.height + i,
                    shard_id,
                })?
                .take_account_id();
            if &chunk_producer == account_id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn is_chunk_producer_for_transaction(
        &self,
        head: &Tip,
        routing_account_id: &AccountId,
    ) -> Result<bool, near_client_primitives::types::Error> {
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(&head.last_block_hash)?;

        // Is a chunk producer in this epoch?
        if self.is_chunk_producer_for_transaction_in_epoch(&epoch_id, routing_account_id)? {
            return Ok(true);
        }

        // If close to the next epoch, is a chunk producer in the next epoch?
        if let Some(next_epoch_id) = self.get_next_epoch_id_if_at_boundary(&head)? {
            if self
                .is_chunk_producer_for_transaction_in_epoch(&next_epoch_id, routing_account_id)?
            {
                return Ok(true);
            }
        }

        Ok(false)
    }

    fn is_chunk_producer_for_transaction_in_epoch(
        &self,
        epoch_id: &EpochId,
        routing_account_id: &AccountId,
    ) -> Result<bool, near_client_primitives::types::Error> {
        let signer = self.validator_signer.get();
        let account_id = if let Some(vs) = &signer {
            vs.validator_id()
        } else {
            return Ok(false);
        };

        let shard_id = self
            .epoch_manager
            .get_shard_layout(epoch_id)?
            .account_id_to_shard_id(routing_account_id);

        Ok(self
            .epoch_manager
            .get_epoch_chunk_producers_for_shard(epoch_id, shard_id)?
            .contains(account_id))
    }

    /// If we're a validator in one of the next few chunks, but epoch switch could happen soon,
    /// we forward to a validator from next epoch.
    fn possibly_forward_tx_to_next_epoch(
        &self,
        tx: &TransactionEnvelope,
    ) -> Result<(), near_client_primitives::types::Error> {
        let head = self.chain_store.head()?;
        if let Some(next_epoch_id) = self.get_next_epoch_id_if_at_boundary(&head)? {
            self.forward_tx(&next_epoch_id, tx)?;
        } else {
            self.forward_tx(&head.epoch_id, tx)?;
        }
        Ok(())
    }

    /// If we are close to epoch boundary, return next epoch id, otherwise return None.
    fn get_next_epoch_id_if_at_boundary(
        &self,
        head: &Tip,
    ) -> Result<Option<EpochId>, near_client_primitives::types::Error> {
        let next_epoch_started =
            self.epoch_manager.is_next_block_epoch_start(&head.last_block_hash)?;
        if next_epoch_started {
            return Ok(None);
        }
        let next_epoch_estimated_height =
            self.epoch_manager.get_epoch_start_height(&head.last_block_hash)?
                + self.config.epoch_length;

        let epoch_boundary_possible =
            head.height + self.config.tx_routing_height_horizon >= next_epoch_estimated_height;
        if epoch_boundary_possible {
            Ok(Some(self.epoch_manager.get_next_epoch_id_from_prev_block(&head.last_block_hash)?))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use assert_matches::assert_matches;
    use near_async::messaging::{IntoMultiSender, noop};
    use near_async::time::Clock;
    use near_chain::runtime::NightshadeRuntime;
    use near_chain::types::ChainConfig;
    use near_chain::{Chain, ChainGenesis, DoomslugThresholdMode};
    use near_chain_configs::{Genesis, MutableConfigValue, TrackedShardsConfig};
    use near_crypto::InMemorySigner;
    use near_epoch_manager::EpochManager;
    use near_epoch_manager::test_utils::TEST_SEED;
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::get_block_shard_uid;
    use near_primitives::transaction::SignedTransaction;
    use near_primitives::types::Balance;
    use near_primitives::types::chunk_extra::ChunkExtra;
    use near_store::DBCol;
    use near_store::genesis::initialize_genesis_state;
    use near_store::test_utils::create_test_store;

    fn setup_rpc_handler() -> (RpcHandlerActor, near_store::Store, Chain, tempfile::TempDir) {
        let store = create_test_store();
        let mut genesis = Genesis::test(vec!["test0".parse().unwrap()], 1);
        genesis.config.epoch_length = 10;
        genesis.config.transaction_validity_period = 20;
        let tempdir = tempfile::tempdir().unwrap();
        initialize_genesis_state(store.clone(), &genesis, Some(tempdir.path()));
        let epoch_manager = EpochManager::new_arc_handle(store.clone(), &genesis.config, None);
        let validator_signer = MutableConfigValue::new(None, "validator_signer");
        let shard_tracker = ShardTracker::new(
            TrackedShardsConfig::AllShards,
            epoch_manager.clone(),
            validator_signer.clone(),
        );
        let runtime = NightshadeRuntime::test(
            tempdir.path(),
            store.clone(),
            &genesis.config,
            epoch_manager.clone(),
        );
        let chain_genesis = ChainGenesis::new(&genesis.config);
        let chain = Chain::new(
            Clock::real(),
            epoch_manager.clone(),
            shard_tracker.clone(),
            runtime.clone(),
            &chain_genesis,
            DoomslugThresholdMode::TwoThirds,
            ChainConfig::test(),
            None,
            Default::default(),
            Default::default(),
            validator_signer.clone(),
            noop().into_multi_sender(),
            None,
        )
        .unwrap();
        let config = RpcHandlerConfig {
            handler_threads: 1,
            tx_routing_height_horizon: 4,
            disable_tx_routing: false,
            epoch_length: genesis.config.epoch_length,
            transaction_validity_period: genesis.config.transaction_validity_period,
            spice_pending_transaction_queue_enabled: false,
        };
        let rpc_handler = RpcHandlerActor::new(
            config,
            Arc::new(Mutex::new(ShardedTransactionPool::new(TEST_SEED, None))),
            Arc::new(Mutex::new(ShardedPendingTransactionQueue::new())),
            epoch_manager,
            shard_tracker,
            validator_signer,
            runtime,
            noop().into_multi_sender(),
        );
        (rpc_handler, store, chain, tempdir)
    }

    fn make_signed_tx(account_id: AccountId, block_hash: CryptoHash) -> SignedTransaction {
        let signer = InMemorySigner::test_signer(&account_id);
        SignedTransaction::send_money(
            1,
            account_id.clone(),
            account_id,
            &signer,
            Balance::from_yoctonear(1),
            block_hash,
        )
    }

    #[test]
    fn test_forwarded_tx_dropped_when_not_caught_up() {
        let (rpc_handler, store, chain, _tempdir) = setup_rpc_handler();
        let account_id: AccountId = "test0".parse().unwrap();
        let head = chain.head().unwrap();
        let shard_uid = rpc_handler
            .epoch_manager
            .get_shard_layout(&head.epoch_id)
            .unwrap()
            .account_id_to_shard_uid(&account_id);

        let mut store_update = store.store_update();
        store_update
            .delete(DBCol::ChunkExtra, &get_block_shard_uid(&head.last_block_hash, &shard_uid));
        store_update.commit();

        let tx = make_signed_tx(account_id, *chain.genesis().hash());
        assert_eq!(rpc_handler.process_tx(tx, true, false), ProcessTxResponse::Dropped);
    }

    #[test]
    fn test_storage_error_in_state_check_returns_internal_error() {
        let (rpc_handler, store, chain, _tempdir) = setup_rpc_handler();
        let account_id: AccountId = "test0".parse().unwrap();
        let head = chain.head().unwrap();
        let shard_uid = rpc_handler
            .epoch_manager
            .get_shard_layout(&head.epoch_id)
            .unwrap()
            .account_id_to_shard_uid(&account_id);

        let mut chunk_store_update = store.chunk_store().store_update();
        chunk_store_update.set_chunk_extra(
            &head.last_block_hash,
            &shard_uid,
            &ChunkExtra::new_with_only_state_root(&CryptoHash([1; 32])),
        );
        chunk_store_update.commit();

        let tx = make_signed_tx(account_id, *chain.genesis().hash());
        let response = rpc_handler.process_tx(tx, false, false);
        assert_matches!(response, ProcessTxResponse::InternalError(_));
    }
}
