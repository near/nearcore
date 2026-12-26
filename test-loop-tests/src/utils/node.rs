use crate::setup::state::NodeExecutionData;
use crate::utils::transactions::TransactionRunner;
use futures::future::BoxFuture;
use near_async::futures::FutureSpawnerExt;
use near_async::messaging::CanSend;
use near_async::test_loop::TestLoopV2;
use near_async::test_loop::data::TestLoopData;
use near_async::time::Duration;
use near_chain::spice::boundary::is_last_pre_spice_block;
use near_chain::spice::core::get_last_certified_block_header;
use near_chain::types::Tip;
use near_chain::{Block, BlockHeader, Error};
use near_client::client_actor::ClientActor;
use near_client::{
    Client, ProcessTxRequest, ProcessTxResponse, Query, QueryError, ViewClientActor,
};
use near_crypto::PublicKeyOrHandle;
use near_jsonrpc::client::JsonRpcClient;
use near_jsonrpc_primitives::errors::RpcError;
use near_jsonrpc_primitives::types::query::{RpcQueryRequest, RpcQueryResponse};
use near_pool::InsertTransactionResult;
use near_primitives::action::{Action, GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::errors::InvalidTxError;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::Receipt;
use near_primitives::sharding::ShardChunk;
use near_primitives::test_utils::create_user_test_signer;
use near_primitives::transaction::{
    ExecutionOutcomeWithId, ExecutionOutcomeWithIdAndProof, SignedTransaction, TransactionEnvelope,
    ValidatedTransaction,
};
use near_primitives::types::{
    AccountId, Balance, BlockHeight, BlockId, BlockReference, Finality, Nonce, ProtocolVersion,
    ShardId, SpiceChunkId,
};
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives::views::{
    AccessKeyView, AccountView, FinalExecutionOutcomeView, FinalExecutionOutcomeWithReceiptView,
    FinalExecutionStatus, QueryRequest, QueryResponse, QueryResponseKind,
};
use near_store::Store;
use near_store::adapter::StoreAdapter as _;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::task::Poll;

/// Represents a single node in the test loop setup.
///
/// Provides high-level read-only access to node state such as head, client,
/// store, and runtime queries. Obtained via [`TestLoopEnv::node`],
/// [`TestLoopEnv::validator`], etc.
pub struct TestLoopNode<'a> {
    pub(crate) data: &'a TestLoopData,
    pub(crate) node_data: &'a NodeExecutionData,
}

impl<'a> TestLoopNode<'a> {
    pub fn client(&self) -> &'a Client {
        let handle = self.node_data.client_sender.actor_handle();
        &self.data.get(&handle).client
    }

    pub fn store(&self) -> Store {
        self.client().chain.chain_store.store().store()
    }

    pub fn tail(&self) -> BlockHeight {
        self.client().chain.tail()
    }

    /// Finds the first height from `min_height` on, in the next block's epoch, whose next height has
    /// another producer. Returns the height and both producers. If that height's block is dropped
    /// or held back, the next producer builds on the block before it.
    pub fn find_producer_change_in_epoch(
        &self,
        min_height: BlockHeight,
    ) -> (BlockHeight, AccountId, AccountId) {
        let head = self.head();
        let epoch_manager = &self.client().epoch_manager;
        let epoch_id = epoch_manager.get_epoch_id_from_prev_block(&head.last_block_hash).unwrap();
        let head_info = epoch_manager.get_block_info(&head.last_block_hash).unwrap();
        let next_epoch_start = epoch_manager.get_estimated_next_epoch_start(&head_info).unwrap();
        let producer = |height| epoch_manager.get_block_producer(&epoch_id, height).unwrap();
        (min_height..next_epoch_start - 1)
            .map(|height| (height, producer(height), producer(height + 1)))
            .find(|(_, producer, next_producer)| producer != next_producer)
            .expect("the epoch has no height whose next height has another producer")
    }

    pub fn chunk_tail(&self) -> BlockHeight {
        self.client().chain.chain_store().chunk_tail()
    }

    pub fn head(&self) -> Arc<Tip> {
        self.client().chain.head().unwrap()
    }

    pub fn final_head(&self) -> Arc<Tip> {
        self.client().chain.final_head().unwrap()
    }

    pub fn protocol_version_at_head(&self) -> ProtocolVersion {
        let head = self.head();
        self.client().epoch_manager.get_epoch_protocol_version(&head.epoch_id).unwrap()
    }

    pub fn last_executed(&self) -> Arc<Tip> {
        if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
            self.client().chain.chain_store().spice_execution_head().unwrap()
        } else {
            self.client().chain.head().unwrap()
        }
    }

    pub fn head_block(&self) -> Arc<Block> {
        let block_hash = self.head().last_block_hash;
        self.block(block_hash)
    }

    pub fn last_executed_block(&self) -> Arc<Block> {
        let block_hash = self.last_executed().last_block_hash;
        self.block(block_hash)
    }

    pub fn last_certified_block_header(&self) -> Arc<BlockHeader> {
        let chain_store = &self.client().chain.chain_store;
        let head_hash = self.head().last_block_hash;
        get_last_certified_block_header(chain_store, &head_hash).unwrap()
    }

    /// The height of the block carrying `chunk_id`'s execution result, with every account
    /// that endorsed the chunk on chain up to and including it. `None` while the chunk is
    /// uncertified on this node's chain.
    pub fn certifying_height_and_endorsers(
        &self,
        chunk_id: &SpiceChunkId,
    ) -> Option<(BlockHeight, HashSet<AccountId>)> {
        let chain_store = self.client().chain.chain_store();
        let chunk_height = chain_store.get_block_header(&chunk_id.block_hash).unwrap().height();
        let mut endorsers = HashSet::new();
        for height in chunk_height..=self.head().height {
            let Ok(block_hash) = chain_store.get_block_hash_by_height(height) else {
                continue;
            };
            let block = self.block(block_hash);
            endorsers.extend(
                block
                    .spice_core_statements()
                    .iter_endorsements()
                    .filter(|endorsement| endorsement.chunk_id() == chunk_id)
                    .map(|endorsement| endorsement.account_id().clone()),
            );
            if block.spice_core_statements().iter_execution_results().any(|(id, _)| id == chunk_id)
            {
                return Some((height, endorsers));
            }
        }
        None
    }

    /// The last pre-spice block on this node's chain, found by walking down from the
    /// head. The head must have reached the activation boundary: it is either the last
    /// pre-spice block itself or a spice block above it.
    pub fn last_pre_spice_block_header(&self) -> Arc<BlockHeader> {
        let chain = &self.client().chain;
        let mut header = chain.get_block_header(&self.head().last_block_hash).unwrap();
        while header.is_spice() {
            header = chain.get_block_header(header.prev_hash()).unwrap();
        }
        assert!(
            is_last_pre_spice_block(chain.epoch_manager.as_ref(), header.hash()).unwrap(),
            "head at height {} has not reached the spice activation boundary",
            self.head().height,
        );
        header
    }

    pub fn block(&self, block_hash: CryptoHash) -> Arc<Block> {
        self.client().chain.get_block(&block_hash).unwrap()
    }

    pub fn block_chunks(&self, block: &Block) -> Vec<ShardChunk> {
        let chain = &self.client().chain;
        block
            .chunks()
            .iter_raw()
            .map(|chunk_header| chain.get_chunk(chunk_header.chunk_hash()).unwrap())
            .collect()
    }

    pub fn receipt(&self, receipt_id: CryptoHash) -> Arc<Receipt> {
        self.client().chain.chain_store.get_receipt(&receipt_id).unwrap()
    }

    pub fn get_execution_outcome(
        &self,
        tx_hash_or_receipt_id: &CryptoHash,
    ) -> Result<ExecutionOutcomeWithIdAndProof, Error> {
        self.client().chain.chain_store().get_execution_outcome(tx_hash_or_receipt_id)
    }

    pub fn get_final_transaction_result(
        &self,
        tx_hash: &CryptoHash,
    ) -> Result<FinalExecutionOutcomeView, Error> {
        self.client().chain.chain_store().get_final_transaction_result(tx_hash)
    }

    pub fn get_partial_transaction_result(
        &self,
        tx_hash: &CryptoHash,
    ) -> Result<FinalExecutionOutcomeView, Error> {
        self.client().chain.chain_store().get_partial_transaction_result(tx_hash)
    }

    pub fn execution_outcome_with_proof(
        &self,
        tx_hash_or_receipt_id: CryptoHash,
    ) -> ExecutionOutcomeWithIdAndProof {
        self.get_execution_outcome(&tx_hash_or_receipt_id).unwrap_or_else(|err| {
            panic!("outcome with id {tx_hash_or_receipt_id} is not available: {err}")
        })
    }

    pub fn execution_outcome(&self, tx_hash_or_receipt_id: CryptoHash) -> ExecutionOutcomeWithId {
        self.execution_outcome_with_proof(tx_hash_or_receipt_id).outcome_with_id
    }

    pub fn tx_receipt_id(&self, tx_hash: CryptoHash) -> CryptoHash {
        let tx_execution_outcome = self.execution_outcome(tx_hash);
        let [receipt_id] = tx_execution_outcome.outcome.receipt_ids[..] else {
            panic!("expected single receipt")
        };
        receipt_id
    }

    pub fn runtime_query(&self, query: QueryRequest) -> Result<QueryResponse, QueryError> {
        self.runtime_query_with_reference(BlockReference::Finality(Finality::None), query)
    }

    /// Like [`Self::runtime_query`], addressed at the state as of `block_hash`.
    pub fn runtime_query_at(
        &self,
        block_hash: CryptoHash,
        query: QueryRequest,
    ) -> Result<QueryResponse, QueryError> {
        self.runtime_query_with_reference(BlockReference::BlockId(BlockId::Hash(block_hash)), query)
    }

    fn runtime_query_with_reference(
        &self,
        block_reference: BlockReference,
        query: QueryRequest,
    ) -> Result<QueryResponse, QueryError> {
        let handle = self.node_data.view_client_sender.actor_handle();
        let view_client: &ViewClientActor = self.data.get(&handle);
        view_client.handle_query(Query::new(block_reference, query))
    }

    /// The account's balance in the state as of `block_hash`.
    pub fn view_account_balance_at(
        &self,
        block_hash: CryptoHash,
        account_id: &AccountId,
    ) -> Result<Balance, QueryError> {
        let response = self.runtime_query_at(
            block_hash,
            QueryRequest::ViewAccount { account_id: account_id.clone() },
        )?;
        let QueryResponseKind::ViewAccount(account_view) = response.kind else {
            panic!("unexpected query response type")
        };
        Ok(account_view.amount)
    }

    pub fn view_account_query(&self, account_id: &AccountId) -> Result<AccountView, QueryError> {
        let response =
            self.runtime_query(QueryRequest::ViewAccount { account_id: account_id.clone() })?;
        let QueryResponseKind::ViewAccount(account_view) = response.kind else {
            panic!("unexpected query response type")
        };
        Ok(account_view)
    }

    pub fn view_access_key_query(
        &self,
        account_id: &AccountId,
        public_key: impl Into<PublicKeyOrHandle>,
    ) -> Result<AccessKeyView, QueryError> {
        let response = self.runtime_query(QueryRequest::ViewAccessKey {
            account_id: account_id.clone(),
            public_key: public_key.into(),
        })?;
        let QueryResponseKind::AccessKey(access_key_view) = response.kind else {
            panic!("unexpected query response type")
        };
        Ok(access_key_view)
    }

    pub fn view_gas_key_nonces_query(
        &self,
        account_id: &AccountId,
        public_key: impl Into<PublicKeyOrHandle>,
    ) -> Result<Vec<Nonce>, QueryError> {
        let response = self.runtime_query(QueryRequest::ViewGasKeyNonces {
            account_id: account_id.clone(),
            public_key: public_key.into(),
        })?;
        let QueryResponseKind::GasKeyNonces(view) = response.kind else {
            panic!("unexpected query response type")
        };
        Ok(view.nonces)
    }

    pub fn query_balance(&self, account_id: &AccountId) -> Balance {
        self.view_account_query(account_id).unwrap().amount
    }

    pub fn tracked_shards(&self) -> Vec<ShardId> {
        let client = self.client();
        let head = client.chain.head().unwrap();
        let all_shard_ids = client.epoch_manager.shard_ids(&head.epoch_id).unwrap();
        let validator_signer = client.validator_signer.get().unwrap();
        let account_id = validator_signer.validator_id();
        all_shard_ids
            .into_iter()
            .filter(|shard_id| {
                client
                    .epoch_manager
                    .cares_about_shard_from_prev_block(&head.prev_block_hash, account_id, *shard_id)
                    .unwrap()
            })
            .collect()
    }

    /// Submit a signed transaction or an ECC to this node's RPC handler. Returns the transaction
    /// hash.
    pub fn submit_tx(&self, tx: impl Into<TransactionEnvelope>) -> CryptoHash {
        let tx = tx.into();
        let tx_hash = tx.get_hash();
        let process_tx_request =
            ProcessTxRequest { transaction: tx, is_forwarded: false, check_only: false };
        self.node_data.rpc_handler_sender.send(process_tx_request);
        tx_hash
    }

    /// Insert a signed transaction directly into this node's chunk producer pool,
    /// bypassing RPC validation. The shard is resolved from the signer account
    /// using the shard layout for the *next* block's epoch (matching the chunk
    /// producer's view), so the tx lands in the pool a chunk at `head+1` will
    /// draw from even across an epoch boundary with a shard-layout change.
    ///
    /// Intended for adversarial / malicious chunk producer tests that need
    /// to bypass the normal admission checks (e.g. to include a transaction
    /// that would be rejected by `check_valid_for_config`). Panics if the pool
    /// rejects the transaction so a silent `NoSpaceLeft`/`Duplicate` can't
    /// let a regression test pass vacuously (producer ships an empty chunk).
    pub fn submit_tx_pool(&self, tx: SignedTransaction) -> CryptoHash {
        let tx_hash = tx.get_hash();
        let client = self.client();
        let head = client.chain.head().unwrap();
        let next_epoch_id =
            client.epoch_manager.get_epoch_id_from_prev_block(&head.last_block_hash).unwrap();
        let shard_layout = client.epoch_manager.get_shard_layout(&next_epoch_id).unwrap();
        let shard_uid = shard_layout.account_id_to_shard_uid(tx.transaction.signer_id());
        let result = client
            .chunk_producer
            .sharded_tx_pool
            .lock()
            .insert_transaction(shard_uid, ValidatedTransaction::new_for_test(tx));
        assert_eq!(result, InsertTransactionResult::Success, "tx pool rejected submission");
        tx_hash
    }

    /// Hand a signed transaction or an ECC to this node's RPC handler and return its response
    /// right away, without running the loop.
    pub fn process_tx(
        &self,
        tx: impl Into<TransactionEnvelope>,
        is_forwarded: bool,
    ) -> ProcessTxResponse {
        let handle = self.node_data.rpc_handler_sender.actor_handle();
        self.data.get(&handle).process_tx(tx, is_forwarded, false)
    }

    /// Build a signed transaction from raw actions, auto-determining nonce,
    /// signer, and block hash from the node's current state.
    #[allow(dead_code)]
    pub fn tx_from_actions(
        &self,
        signer_id: &AccountId,
        receiver_id: &AccountId,
        actions: Vec<Action>,
    ) -> SignedTransaction {
        SignedTransaction::from_actions(
            self.get_next_nonce(signer_id),
            signer_id.clone(),
            receiver_id.clone(),
            &create_user_test_signer(signer_id),
            actions,
            self.head().last_block_hash,
        )
    }

    /// Build a transfer transaction.
    pub fn tx_send_money(
        &self,
        sender_id: &AccountId,
        receiver_id: &AccountId,
        amount: Balance,
    ) -> SignedTransaction {
        SignedTransaction::send_money(
            self.get_next_nonce(sender_id),
            sender_id.clone(),
            receiver_id.clone(),
            &create_user_test_signer(sender_id),
            amount,
            self.head().last_block_hash,
        )
    }

    /// Build a deploy-contract transaction (sender == contract account).
    pub fn tx_deploy_contract(&self, contract_id: &AccountId, code: Vec<u8>) -> SignedTransaction {
        SignedTransaction::deploy_contract(
            self.get_next_nonce(contract_id),
            contract_id,
            code,
            &create_user_test_signer(contract_id),
            self.head().last_block_hash,
        )
    }

    /// Deploy the standard test contract (`near_test_contracts::rs_contract`).
    pub fn tx_deploy_test_contract(&self, contract_id: &AccountId) -> SignedTransaction {
        self.tx_deploy_contract(contract_id, near_test_contracts::rs_contract().to_vec())
    }

    /// Build a deploy-global-contract transaction.
    pub fn tx_deploy_global_contract(
        &self,
        deployer_id: &AccountId,
        code: Vec<u8>,
        deploy_mode: GlobalContractDeployMode,
    ) -> SignedTransaction {
        SignedTransaction::deploy_global_contract(
            self.get_next_nonce(deployer_id),
            deployer_id.clone(),
            code,
            &create_user_test_signer(deployer_id),
            self.head().last_block_hash,
            deploy_mode,
        )
    }

    /// Build a use-global-contract transaction.
    pub fn tx_use_global_contract(
        &self,
        user_id: &AccountId,
        identifier: GlobalContractIdentifier,
    ) -> SignedTransaction {
        SignedTransaction::use_global_contract(
            self.get_next_nonce(user_id),
            user_id,
            &create_user_test_signer(user_id),
            self.head().last_block_hash,
            identifier,
        )
    }

    /// Build a function-call transaction.
    pub fn tx_call(
        &self,
        sender_id: &AccountId,
        contract_id: &AccountId,
        method_name: &str,
        args: Vec<u8>,
        deposit: Balance,
        gas: Gas,
    ) -> SignedTransaction {
        SignedTransaction::call(
            self.get_next_nonce(sender_id),
            sender_id.clone(),
            contract_id.clone(),
            &create_user_test_signer(sender_id),
            deposit,
            method_name.to_owned(),
            args,
            gas,
            self.head().last_block_hash,
        )
    }

    /// Build a create-account transaction.
    pub fn tx_create_account(
        &self,
        originator: &AccountId,
        new_account_id: &AccountId,
        amount: Balance,
    ) -> SignedTransaction {
        SignedTransaction::create_account(
            self.get_next_nonce(originator),
            originator.clone(),
            new_account_id.clone(),
            amount,
            create_user_test_signer(new_account_id).public_key(),
            &create_user_test_signer(originator),
            self.head().last_block_hash,
        )
    }

    /// Build a delete-account transaction.
    pub fn tx_delete_account(
        &self,
        account_id: &AccountId,
        beneficiary_id: &AccountId,
    ) -> SignedTransaction {
        SignedTransaction::delete_account(
            self.get_next_nonce(account_id),
            account_id.clone(),
            account_id.clone(),
            beneficiary_id.clone(),
            &create_user_test_signer(account_id),
            self.head().last_block_hash,
        )
    }

    /// Returns the next nonce for `account_id`, suitable for submitting
    /// multiple transactions in the same block before on-chain nonces update.
    ///
    /// Takes the maximum of the on-chain nonce and any internally tracked pending
    /// nonce, then records the result so subsequent calls keep incrementing.
    pub fn get_next_nonce(&self, account_id: &AccountId) -> Nonce {
        let signer = create_user_test_signer(account_id);
        let access_key = self.view_access_key_query(account_id, &signer.public_key()).unwrap();
        let on_chain_next = access_key.nonce + 1;
        let mut pending = self.node_data.pending_nonces.lock();
        let next = match pending.get(account_id) {
            Some(&local) => on_chain_next.max(local + 1),
            None => on_chain_next,
        };
        pending.insert(account_id.clone(), next);
        next
    }
}

/// Mutable variant of [`TestLoopNode`] for operations that require
/// `&mut TestLoopData` (e.g. accessing `ClientActor` or `ViewClientActor`).
/// Obtained via [`TestLoopEnv::node_mut`], [`TestLoopEnv::validator_mut`], etc.
pub struct TestLoopNodeMut<'a> {
    pub(crate) data: &'a mut TestLoopData,
    pub(crate) node_data: &'a NodeExecutionData,
}

impl<'a> TestLoopNodeMut<'a> {
    pub fn client_actor(&mut self) -> &mut ClientActor {
        let handle = self.node_data.client_sender.actor_handle();
        self.data.get_mut(&handle)
    }

    pub fn view_client_actor(&mut self) -> &mut ViewClientActor {
        let handle = self.node_data.view_client_sender.actor_handle();
        self.data.get_mut(&handle)
    }
}

/// Drives the test loop forward while observing a specific node.
///
/// Provides methods to advance the test loop (run until a condition,
/// produce blocks, execute transactions) with conditions evaluated against
/// the associated node. Obtained via [`TestLoopEnv::node_runner`],
/// [`TestLoopEnv::validator_runner`], etc.
pub struct NodeRunner<'a> {
    pub(crate) test_loop: &'a mut TestLoopV2,
    pub(crate) node_data: &'a NodeExecutionData,
}

impl<'a> NodeRunner<'a> {
    pub fn run_until(
        &mut self,
        mut condition: impl FnMut(&TestLoopNode<'_>) -> bool,
        maximum_duration: Duration,
    ) {
        let node_data = self.node_data;
        self.test_loop.run_until(
            |test_loop_data| {
                let node = TestLoopNode { data: test_loop_data, node_data };
                condition(&node)
            },
            maximum_duration,
        );
    }

    pub fn run_until_head_height(&mut self, height: BlockHeight) {
        let initial_height = self.head().height;
        let height_diff = height.saturating_sub(initial_height) as usize;
        let timeout = self.calculate_block_distance_timeout(height_diff);
        self.run_until(|node| node.head().height >= height, timeout);
    }

    pub fn run_until_final_head_height(&mut self, height: BlockHeight) {
        let initial_height = self.final_head().height;
        let height_diff = height.saturating_sub(initial_height) as usize;
        let timeout = self.calculate_block_distance_timeout(height_diff);
        self.run_until(|node| node.final_head().height >= height, timeout);
    }

    /// Spice only: runs until the final execution head is at `height` or above.
    pub fn run_until_final_execution_head_height(&mut self, height: BlockHeight) {
        let initial_height =
            self.client().chain.chain_store().spice_final_execution_head().unwrap().height;
        let height_diff = height.saturating_sub(initial_height) as usize;
        let extra = self.node_data.expected_execution_delay() as usize;
        let timeout = self.calculate_block_distance_timeout(height_diff + extra);
        self.run_until(
            |node| {
                node.client().chain.chain_store().spice_final_execution_head().unwrap().height
                    >= height
            },
            timeout,
        );
    }

    pub fn run_until_executed_height(&mut self, height: BlockHeight) {
        let initial_height = self.last_executed().height;
        let height_diff = height.saturating_sub(initial_height) as usize;
        let extra = self.node_data.expected_execution_delay() as usize;
        let timeout = self.calculate_block_distance_timeout(height_diff + extra);
        self.run_until(|node| node.last_executed().height >= height, timeout);
    }

    pub fn run_until_head_height_with_timeout(
        &mut self,
        height: BlockHeight,
        maximum_duration: Duration,
    ) {
        self.run_until(|node| node.head().height >= height, maximum_duration);
    }

    pub fn run_for_number_of_blocks(&mut self, num_blocks: usize) {
        let timeout = self.calculate_block_distance_timeout(num_blocks);
        self.run_for_number_of_blocks_with_timeout(num_blocks, timeout);
    }

    pub fn run_for_number_of_blocks_with_timeout(
        &mut self,
        num_blocks: usize,
        maximum_duration: Duration,
    ) {
        let initial_head_height = self.head().height;
        self.run_until(
            |node| node.head().height >= initial_head_height + num_blocks as u64,
            maximum_duration,
        );
    }

    /// Run until all given transactions appear in the head block.
    /// Returns the height of the block containing the transactions.
    pub fn run_until_included(&mut self, tx_hashes: &[CryptoHash]) -> BlockHeight {
        let tx_hashes = tx_hashes.to_vec();
        self.run_until(
            |node| {
                let head = node.head();
                let block = node.client().chain.get_block(&head.last_block_hash).unwrap();
                let mut included = HashSet::new();
                for chunk_header in block.chunks().iter() {
                    let chunk = node.client().chain.get_chunk(&chunk_header.chunk_hash()).unwrap();
                    for tx in chunk.to_transactions() {
                        included.insert(tx.get_hash());
                    }
                }
                tx_hashes.iter().all(|h| included.contains(h))
            },
            Duration::seconds(20),
        );
        self.head().height
    }

    /// Run until the last certified block height is at least `height`.
    pub fn run_until_certified(&mut self, height: BlockHeight) {
        let initial_height = self.head().height;
        let height_diff = height.saturating_sub(initial_height) as usize;
        let extra = self.node_data.expected_execution_delay() as usize;
        let timeout = self.calculate_block_distance_timeout(height_diff + extra + 1);
        self.run_until(
            |node| {
                let chain_store = &node.client().chain.chain_store;
                let head_hash = chain_store.head().unwrap().last_block_hash;
                near_chain::spice::core::get_last_certified_block_header(chain_store, &head_hash)
                    .map_or(false, |h| h.height() >= height)
            },
            timeout,
        );
    }

    pub fn run_until_new_epoch(&mut self) {
        let curr_epoch_id = self.head().epoch_id;
        let epoch_length = self.client().config.epoch_length as usize;
        let timeout = self.calculate_block_distance_timeout(epoch_length + 1);
        self.run_until(|node| node.head().epoch_id != curr_epoch_id, timeout);
    }

    pub fn run_until_outcome_available(
        &mut self,
        tx_hash_or_receipt_id: CryptoHash,
        maximum_duration: Duration,
    ) -> ExecutionOutcomeWithIdAndProof {
        let mut ret = None;
        self.run_until(
            |node| match node.get_execution_outcome(&tx_hash_or_receipt_id) {
                Ok(outcome) => {
                    ret = Some(outcome);
                    true
                }
                Err(_) => false,
            },
            maximum_duration,
        );
        ret.unwrap()
    }

    /// With spice blocks are executed separately from production so this runs until block with passed in
    /// header is executed.
    /// Without spice returns immediately.
    pub fn run_until_block_executed(
        &mut self,
        block_header: &BlockHeader,
        maximum_duration: Duration,
    ) {
        let protocol_version = self
            .client()
            .epoch_manager
            .get_epoch_protocol_version(block_header.epoch_id())
            .unwrap();
        if ProtocolFeature::Spice.enabled(protocol_version) {
            let block_height = block_header.height();
            self.run_until(
                |node| {
                    node.client().chain.chain_store().spice_execution_head().unwrap().height
                        >= block_height
                },
                maximum_duration,
            );
        }
    }

    #[track_caller]
    pub fn run_tx(&mut self, tx: SignedTransaction, maximum_duration: Duration) -> Vec<u8> {
        let outcome = self.execute_tx(tx, maximum_duration).unwrap();
        match outcome.status {
            FinalExecutionStatus::SuccessValue(res) => res,
            status @ _ => panic!("Transaction failed with status {status:?}"),
        }
    }

    pub fn execute_tx(
        &mut self,
        tx: SignedTransaction,
        maximum_duration: Duration,
    ) -> Result<FinalExecutionOutcomeView, InvalidTxError> {
        let tx_processor_sender = self.node_data.rpc_handler_sender.clone();
        let mut tx_runner = TransactionRunner::new(tx, false);
        let future_spawner = self.test_loop.future_spawner("TransactionRunner");
        let mut res = None;
        self.run_until(
            |node| match tx_runner.poll(&tx_processor_sender, node.client(), &future_spawner) {
                Poll::Pending => false,
                Poll::Ready(tx_res) => {
                    res = Some(tx_res);
                    true
                }
            },
            maximum_duration,
        );
        res.unwrap()
    }

    /// Submits all transactions and runs until each one succeeds. Panics if any fails.
    /// Unlike `run_tx`, resubmits a transaction rejected for shard congestion.
    pub fn run_txs_parallel(&mut self, txs: Vec<SignedTransaction>, maximum_duration: Duration) {
        let tx_processor_sender = self.node_data.rpc_handler_sender.clone();
        let mut tx_runners: Vec<_> =
            txs.into_iter().map(|tx| TransactionRunner::new(tx, true)).collect();
        let future_spawner = self.test_loop.future_spawner("TransactionRunner");
        self.run_until(
            |node| {
                let mut all_ready = true;
                for tx_runner in &mut tx_runners {
                    if tx_runner
                        .poll_assert_success(&tx_processor_sender, node.client(), &future_spawner)
                        .is_pending()
                    {
                        all_ready = false;
                    }
                }
                all_ready
            },
            maximum_duration,
        );
    }

    /// Run until the future is resolved, return the result.
    pub fn run_future<T: Send + 'static>(
        &mut self,
        description: &'static str,
        future: impl Future<Output = T> + Send + 'static,
        maximum_duration: Duration,
    ) -> T {
        let result = Arc::new(Mutex::new(None));
        let result_clone = result.clone();
        self.test_loop.future_spawner(&self.node_data.identifier).spawn(description, async move {
            let res = future.await;
            *result_clone.lock() = Some(res);
        });
        self.test_loop.run_until(|_data| result.lock().is_some(), maximum_duration);
        result.lock().take().unwrap()
    }

    pub fn run_with_jsonrpc_client<T>(
        &mut self,
        make_query: impl FnOnce(&JsonRpcClient) -> BoxFuture<'static, Result<T, RpcError>>,
        maximum_duration: Duration,
    ) -> Result<T, RpcError>
    where
        T: Send + 'static,
    {
        let jsonrpc_client = self.node_data.jsonrpc_client();
        self.run_future("jsonrpc_query", make_query(&jsonrpc_client), maximum_duration)
    }

    pub fn run_jsonrpc_query(
        &mut self,
        request: RpcQueryRequest,
        maximum_duration: Duration,
    ) -> Result<RpcQueryResponse, RpcError> {
        self.run_with_jsonrpc_client(|client| client.query(request), maximum_duration)
    }

    /// Runs until the node has executed its head block, so the check covers every block, then
    /// validates the store.
    pub fn validate_store(&mut self) {
        use near_async::messaging::Handler;
        use near_client::NetworkAdversarialMessage;
        self.run_until(
            |node| node.last_executed().last_block_hash == node.head().last_block_hash,
            Duration::seconds(5),
        );
        let handle = self.node_data.client_sender.actor_handle();
        let client_actor = self.test_loop.data.get_mut(&handle);
        let result = Handler::<NetworkAdversarialMessage, Option<u64>>::handle(
            client_actor,
            NetworkAdversarialMessage::AdvCheckStorageConsistency,
        );
        assert_ne!(result, Some(0), "store validation failed");
    }

    pub fn send_adversarial_message(&self, message: near_client::NetworkAdversarialMessage) {
        let client_sender = self.node_data.client_sender.clone();
        let account_id = self.node_data.account_id.clone();
        self.test_loop.send_adhoc_event(
            format!("send adversarial {:?} to {}", message, account_id),
            move |_| {
                client_sender.send(message);
            },
        );
    }

    fn client(&self) -> &Client {
        let handle = self.node_data.client_sender.actor_handle();
        &self.test_loop.data.get(&handle).client
    }

    fn head(&self) -> Arc<Tip> {
        self.client().chain.head().unwrap()
    }

    fn final_head(&self) -> Arc<Tip> {
        self.client().chain.final_head().unwrap()
    }

    fn last_executed(&self) -> Arc<Tip> {
        if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
            self.client().chain.chain_store().spice_execution_head().unwrap()
        } else {
            self.client().chain.head().unwrap()
        }
    }

    fn calculate_block_distance_timeout(&self, num_blocks: usize) -> Duration {
        self.client().config.max_block_production_delay.get() * (num_blocks as u32 + 1)
    }
}

/// Asserts that a transaction status with receipts lists the receipt of every receipt outcome,
/// except the first receipt of a transaction sent to the signer's own account, which the status
/// does not list.
pub fn assert_receipts_match_outcomes(outcome: &FinalExecutionOutcomeWithReceiptView) {
    let final_outcome = &outcome.final_outcome;
    let mut outcome_receipt_ids: HashSet<CryptoHash> =
        final_outcome.receipts_outcome.iter().map(|receipt_outcome| receipt_outcome.id).collect();
    let transaction = final_outcome.transaction.as_signed().unwrap();
    if transaction.signer_id == transaction.receiver_id {
        outcome_receipt_ids.remove(&final_outcome.transaction_outcome.outcome.receipt_ids[0]);
    }
    let receipt_ids: HashSet<CryptoHash> =
        outcome.receipts.iter().map(|receipt| receipt.receipt_id).collect();
    assert_eq!(outcome_receipt_ids, receipt_ids);
}

/// The tokens a transaction and all its receipts burnt. After its refunds land, the signer has
/// paid its deposits plus this.
pub fn total_tokens_burnt(outcome: &FinalExecutionOutcomeView) -> Balance {
    outcome
        .receipts_outcome
        .iter()
        .map(|receipt_outcome| receipt_outcome.outcome.tokens_burnt)
        .fold(outcome.transaction_outcome.outcome.tokens_burnt, |total, burnt| {
            total.checked_add(burnt).unwrap()
        })
}
