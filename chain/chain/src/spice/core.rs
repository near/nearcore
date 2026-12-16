use crate::metrics;
use crate::spice::all_stake_fallback::{
    endorsers_certify_chunk, fallback_eligible, fallback_endorsers, is_fallback_only_chunk,
};
use crate::spice::ancestry_endorsements::AncestryEndorsements;
use crate::spice::boundary::{
    boundary_uncertified_chunks, get_uncertified_chunks_of_pre_spice_block,
};
use crate::{Chain, ChainStoreAccess, ChainStoreUpdate, byzantine_assert};
use near_chain_primitives::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block::{Block, BlockHeader};
use near_primitives::block_body::{SpiceCoreStatement, SpiceCoreStatements};
use near_primitives::epoch_info::EpochInfo;
use near_primitives::errors::InvalidSpiceCoreStatementsError;
use near_primitives::gas::Gas;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::merklize;
use near_primitives::shard_layout::ShardUId;
use near_primitives::spice::chunk_endorsement::{
    SpiceEndorsementCoreStatement, SpiceEndorsementSignedData, SpiceStoredVerifiedEndorsement,
};
use near_primitives::stateless_validation::validator_assignment::ChunkValidatorAssignments;
use near_primitives::types::chunk_extra::ChunkExtra;
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{
    AccountId, BlockExecutionResults, BlockHeight, ChunkExecutionResult, ChunkExecutionResultHash,
    EpochId, ShardId, SpiceChunkEndorsementStats, SpiceChunkId, SpiceUncertifiedChunkInfo,
    ValidatorId,
};
use near_primitives::utils::{
    get_endorsements_key, get_execution_results_key, get_uncertified_execution_results_key,
};
use near_store::DBCol;
use near_store::adapter::StoreAdapter as _;
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Upper bound on the number of distinct chunks a single block's core statements may reference.
/// This bounds the maximum size of core statements in a block. It also limits how much
/// each block can advance the execution frontier on average: at most MAX_REFERENCED_CHUNKS_PER_BLOCK / num_shards
/// heights per block.
pub const MAX_REFERENCED_CHUNKS_PER_BLOCK: usize = 100;

#[derive(Clone)]
pub struct SpiceCoreReader {
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    genesis_gas_limit: Gas,
}

impl SpiceCoreReader {
    pub fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        genesis_gas_limit: Gas,
    ) -> Self {
        Self { chain_store, epoch_manager, genesis_gas_limit }
    }

    pub fn all_execution_results_exist(&self, block_header: &BlockHeader) -> Result<bool, Error> {
        let shard_layout = self.epoch_manager.get_shard_layout(block_header.epoch_id())?;
        for shard_id in shard_layout.shard_ids() {
            if self.get_execution_result(block_header, shard_id)?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn endorsement_exists(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        account_id: &AccountId,
    ) -> bool {
        self.chain_store
            .store()
            .exists(DBCol::endorsements(), &get_endorsements_key(block_hash, shard_id, account_id))
    }

    pub fn get_endorsement(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
        account_id: &AccountId,
    ) -> Option<SpiceStoredVerifiedEndorsement> {
        self.chain_store
            .store()
            .get_ser(DBCol::endorsements(), &get_endorsements_key(block_hash, shard_id, account_id))
    }

    pub fn get_uncertified_execution_result(
        &self,
        execution_result_hash: &ChunkExecutionResultHash,
    ) -> Option<Arc<ChunkExecutionResult>> {
        let key = get_uncertified_execution_results_key(execution_result_hash);
        self.chain_store.store().caching_get_ser(DBCol::uncertified_execution_results(), &key)
    }

    /// Adds to `endorsers` each validator of `assignment` whose stored endorsement attests
    /// `result_hash`.
    pub(crate) fn extend_with_stored_endorsers(
        &self,
        chunk_id: &SpiceChunkId,
        result_hash: &ChunkExecutionResultHash,
        assignment: &ChunkValidatorAssignments,
        mut endorsers: HashSet<AccountId>,
    ) -> HashSet<AccountId> {
        for (account_id, _) in assignment.assignments() {
            if endorsers.contains(account_id) {
                continue;
            }
            let Some(stored) =
                self.get_endorsement(&chunk_id.block_hash, chunk_id.shard_id, account_id)
            else {
                continue;
            };
            if stored.execution_result_hash != *result_hash {
                continue;
            }
            endorsers.insert(account_id.clone());
        }
        endorsers
    }

    fn get_execution_result(
        &self,
        block_header: &BlockHeader,
        shard_id: ShardId,
    ) -> Result<Option<Arc<ChunkExecutionResult>>, Error> {
        if block_header.is_genesis() {
            let shard_layout = self.epoch_manager.get_shard_layout(block_header.epoch_id())?;
            let chunk_extra = Chain::build_genesis_chunk_extra(
                self.chain_store.store_ref(),
                &shard_layout,
                shard_id,
                self.genesis_gas_limit,
            )?;
            Ok(Some(Arc::new(ChunkExecutionResult {
                chunk_extra,
                outgoing_receipts_root: CryptoHash::default(),
                split_children_congestion_info: None,
            })))
        } else {
            Ok(get_execution_result_from_store(&self.chain_store, block_header.hash(), shard_id))
        }
    }

    /// Returns the list of uncertified chunks as of the given block.
    /// Returns an empty vec for genesis and for pre-spice blocks other than the last
    /// pre-spice block, whose seeded row is returned.
    /// Errors if a Spice block is missing uncertified_chunks in storage.
    pub fn get_uncertified_chunks(
        &self,
        block_hash: &CryptoHash,
    ) -> Result<Vec<SpiceUncertifiedChunkInfo>, Error> {
        get_uncertified_chunks(&self.chain_store, block_hash)
    }

    /// `chunk_id`'s record as of `carrying_prev_hash`, absent once the chunk is certified there.
    pub fn uncertified_chunk_info(
        &self,
        carrying_prev_hash: &CryptoHash,
        chunk_id: &SpiceChunkId,
    ) -> Result<Option<SpiceUncertifiedChunkInfo>, Error> {
        Ok(self
            .get_uncertified_chunks(carrying_prev_hash)?
            .into_iter()
            .find(|chunk_info| &chunk_info.chunk_id == chunk_id))
    }

    /// Whether `chunk_id` may certify via the all-stake fallback in a block at `carrying_height`
    /// built on `carrying_prev_hash`. False once the chunk is certified there.
    pub fn fallback_eligible_in_carrying_block(
        &self,
        carrying_height: BlockHeight,
        carrying_prev_hash: &CryptoHash,
        chunk_id: &SpiceChunkId,
    ) -> Result<bool, Error> {
        let Some(chunk_info) = self.uncertified_chunk_info(carrying_prev_hash, chunk_id)? else {
            return Ok(false);
        };
        let chunk_block_header = self.chain_store.get_block_header(&chunk_id.block_hash)?;
        fallback_eligible(
            self.epoch_manager.as_ref(),
            &chunk_block_header,
            &chunk_info,
            carrying_height,
        )
    }

    /// Returns ChunkExtra for a given chunk, trying the ChunkExtra column first
    /// (available on tracking nodes), then falling back to execution results
    /// written by the core writer to `DBCol::execution_results`.
    fn get_trusted_chunk_extra(&self, chunk_id: &SpiceChunkId) -> Result<Arc<ChunkExtra>, Error> {
        let epoch_id = self.epoch_manager.get_epoch_id(&chunk_id.block_hash)?;
        let shard_layout = self.epoch_manager.get_shard_layout(&epoch_id)?;
        let shard_uid = ShardUId::from_shard_id_and_layout(chunk_id.shard_id, &shard_layout);
        if let Ok(chunk_extra) =
            self.chain_store.chunk_store().get_chunk_extra(&chunk_id.block_hash, &shard_uid)
        {
            return Ok(chunk_extra);
        }
        let header = self.chain_store.get_block_header(&chunk_id.block_hash)?;
        if let Some(result) = self.get_execution_result(&header, chunk_id.shard_id)? {
            return Ok(Arc::new(result.chunk_extra.clone()));
        }
        Err(Error::Other(format!("no trusted chunk extra for {:?}", chunk_id)))
    }

    /// Returns the most recent validator proposals from uncertified chunks for
    /// a given shard. These are proposals that are not yet certified on-chain
    /// at the given block hash, and need to be accounted for in
    /// `last_proposals` at epoch boundaries.
    ///
    /// Proposals are sorted ascending by block height. If multiple uncertified
    /// chunks contain proposals for the same account, the most recent one (last
    /// in iteration order) should be kept by the caller's fold/insert logic.
    pub fn get_uncertified_validator_proposals(
        &self,
        block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<Vec<ValidatorStake>, Error> {
        let uncertified_chunks = self.get_uncertified_chunks(block_hash)?;
        let shard_uncertified_chunks: Vec<_> = uncertified_chunks
            .into_iter()
            .filter(|info| info.chunk_id.shard_id == shard_id)
            .collect();
        let mut height_proposals: Vec<(BlockHeight, Vec<ValidatorStake>)> = Vec::new();
        for info in &shard_uncertified_chunks {
            let chunk_extra = self.get_trusted_chunk_extra(&info.chunk_id)?;
            let proposals: Vec<ValidatorStake> = chunk_extra.validator_proposals().collect();
            if !proposals.is_empty() {
                let height = self.chain_store.get_block_height(&info.chunk_id.block_hash)?;
                height_proposals.push((height, proposals));
            }
        }
        height_proposals.sort_by_key(|(h, _)| *h);
        debug_assert!(
            height_proposals.windows(2).all(|w| w[0].0 != w[1].0),
            "multiple uncertified chunks at the same height for shard {shard_id}"
        );
        Ok(height_proposals.into_iter().flat_map(|(_, proposals)| proposals).collect())
    }

    /// Returns validator proposals to use as `prev_validator_proposals` when
    /// constructing `NewChunkData`. At epoch boundaries, returns proposals from
    /// uncertified chunks; otherwise returns an empty vec.
    pub fn prev_validator_proposals(
        &self,
        prev_block_hash: &CryptoHash,
        shard_id: ShardId,
    ) -> Result<Vec<ValidatorStake>, Error> {
        if !self.epoch_manager.is_next_block_epoch_start(prev_block_hash)? {
            return Ok(vec![]);
        }
        // A split's child takes its parent's proposals, as its chunk extra does without spice. The
        // runtime keeps those of the child's accounts.
        let (_, prev_shard_id, _) =
            self.epoch_manager.get_prev_shard_id_from_prev_hash(prev_block_hash, shard_id)?;
        self.get_uncertified_validator_proposals(prev_block_hash, prev_shard_id)
    }

    pub fn get_execution_results_by_shard_id(
        &self,
        block_header: &BlockHeader,
    ) -> Result<HashMap<ShardId, Arc<ChunkExecutionResult>>, Error> {
        assert!(cfg!(feature = "protocol_feature_spice"));

        let mut results = HashMap::new();

        let shard_layout = self.epoch_manager.get_shard_layout(block_header.epoch_id())?;
        for shard_id in shard_layout.shard_ids() {
            let Some(result) = self.get_execution_result(block_header, shard_id)? else {
                continue;
            };
            results.insert(shard_id, result);
        }
        Ok(results)
    }

    /// Returns ChunkExecutionResult for all chunks or None if at least one execution result is
    /// missing;
    pub fn get_block_execution_results(
        &self,
        block_header: &BlockHeader,
    ) -> Result<Option<BlockExecutionResults>, Error> {
        assert!(cfg!(feature = "protocol_feature_spice"));

        let mut results = HashMap::new();

        let shard_layout = self.epoch_manager.get_shard_layout(block_header.epoch_id())?;
        for shard_id in shard_layout.shard_ids() {
            let Some(result) = self.get_execution_result(block_header, shard_id)? else {
                return Ok(None);
            };
            results.insert(shard_id, result);
        }
        Ok(Some(BlockExecutionResults(results)))
    }

    /// State root certified as of `block_hash`: the merkle root over per-shard
    /// state roots of the last fully certified block. Mirrors the non-spice
    /// `Chunks::compute_state_root`. Returns `None` when the certified block's
    /// execution results are not all available yet.
    pub fn last_certified_state_root(
        &self,
        block_hash: &CryptoHash,
    ) -> Result<Option<CryptoHash>, Error> {
        let last_certified = get_last_certified_block_header(&self.chain_store, block_hash)?;
        let shard_layout = self.epoch_manager.get_shard_layout(last_certified.epoch_id())?;
        let results = self.certified_execution_results(block_hash, &last_certified)?;
        let mut state_roots = Vec::with_capacity(shard_layout.num_shards() as usize);
        for shard_id in shard_layout.shard_ids() {
            let Some(result) = results.get(&shard_id) else {
                return Ok(None);
            };
            state_roots.push(*result.chunk_extra.state_root());
        }
        Ok(Some(merklize(&state_roots).0))
    }

    /// Execution results by shard of `certified`, a block fully certified as of `block_hash`. A
    /// shard is missing while its result is not available yet.
    fn certified_execution_results(
        &self,
        block_hash: &CryptoHash,
        certified: &BlockHeader,
    ) -> Result<HashMap<ShardId, Arc<ChunkExecutionResult>>, Error> {
        let shard_layout = self.epoch_manager.get_shard_layout(certified.epoch_id())?;

        // Fast path: `DBCol::execution_results`, written asynchronously by
        // `SpiceCoreWriterActor`. By the time a block is fully certified the writer has
        // almost always recorded its results, so this usually returns everything.
        let mut results = self.get_execution_results_by_shard_id(certified)?;

        // Slow path: when the writer has not caught up yet some shards are missing. Recover
        // them from the ancestry's block bodies, which is also the only source for shards
        // this node does not track. Genesis carries no certifying statements, so its results
        // only ever come from the fast path above.
        let all_present = shard_layout.shard_ids().all(|shard_id| results.contains_key(&shard_id));
        if !all_present && !certified.is_genesis() {
            let relevant_blocks = HashSet::from([*certified.hash()]);
            let mut results_by_block = HashMap::new();
            self.collect_certified_execution_results_from_ancestry(
                block_hash,
                certified,
                &relevant_blocks,
                &mut results_by_block,
            )?;
            for (shard_id, result) in results_by_block.remove(certified.hash()).unwrap_or_default()
            {
                results.entry(shard_id).or_insert(result);
            }
        }
        Ok(results)
    }

    /// Walks the canonical ancestry backwards from `from_hash` down to (but excluding)
    /// `stop_header`, collecting `ChunkExecutionResult` core statements whose certified
    /// chunk belongs to a block in `relevant_blocks`, grouped by block hash and shard.
    /// Reads block bodies because `DBCol::execution_results` is written asynchronously by
    /// `SpiceCoreWriterActor`. Pre-existing entries in `results_by_block` take precedence.
    fn collect_certified_execution_results_from_ancestry(
        &self,
        from_hash: &CryptoHash,
        stop_header: &BlockHeader,
        relevant_blocks: &HashSet<CryptoHash>,
        results_by_block: &mut HashMap<CryptoHash, HashMap<ShardId, Arc<ChunkExecutionResult>>>,
    ) -> Result<(), Error> {
        let mut current_hash = *from_hash;
        while current_hash != *stop_header.hash() {
            let block = self.chain_store.get_block(&current_hash)?;
            if block.header().height() <= stop_header.height() {
                break;
            }
            for (chunk_id, result) in block.spice_core_statements().iter_execution_results() {
                if !relevant_blocks.contains(&chunk_id.block_hash) {
                    continue;
                }
                results_by_block
                    .entry(chunk_id.block_hash)
                    .or_default()
                    .entry(chunk_id.shard_id)
                    .or_insert_with(|| Arc::new(result.clone()));
            }
            current_hash = *block.header().prev_hash();
        }
        Ok(())
    }

    /// The stored endorsements the producer holds for `accounts`, as endorsement core statements.
    /// Accounts whose endorsement isn't in the store are skipped.
    fn stored_endorsements<'a>(
        &'a self,
        chunk_id: &'a SpiceChunkId,
        accounts: impl IntoIterator<Item = &'a AccountId> + 'a,
    ) -> impl Iterator<Item = SpiceCoreStatement> + 'a {
        accounts.into_iter().filter_map(move |account_id| {
            let endorsement =
                self.get_endorsement(&chunk_id.block_hash, chunk_id.shard_id, account_id)?;
            Some(endorsement.into_core_statement(chunk_id.clone(), account_id.clone()))
        })
    }

    /// The not-yet-on-chain non-designated (fallback-set) endorsements. Included over successive
    /// blocks, so they accumulate toward the all-stake threshold rather than one fat
    /// certifying block.
    fn fallback_endorsements(
        &self,
        chunk_block_header: &BlockHeader,
        chunk_info: &SpiceUncertifiedChunkInfo,
    ) -> Result<Vec<SpiceCoreStatement>, Error> {
        let chunk_id = &chunk_info.chunk_id;
        let epoch_id = chunk_block_header.epoch_id();
        let endorsers = fallback_endorsers(
            self.epoch_manager.as_ref(),
            epoch_id,
            chunk_id.shard_id,
            chunk_block_header.height(),
        )?;
        let on_chain: HashSet<&AccountId> = chunk_info
            .present_fallback_endorsements
            .iter()
            .map(|(account_id, _)| account_id)
            .collect();
        let fallback_accounts =
            endorsers.iter().filter(|account_id| !on_chain.contains(account_id));
        Ok(self.stored_endorsements(chunk_id, fallback_accounts).collect())
    }

    pub fn core_statements_for_next_block(
        &self,
        prev_block_header: &BlockHeader,
        next_block_height: BlockHeight,
    ) -> Result<Vec<SpiceCoreStatement>, Error> {
        if prev_block_header.is_genesis() {
            return Ok(vec![]);
        }
        let block_hash = prev_block_header.hash();

        let uncertified_chunks = self.get_uncertified_chunks(block_hash)?;

        let mut core_statements = Vec::new();
        let mut referenced_chunks = 0;
        let mut uncertified_chunks = uncertified_chunks.into_iter();
        for chunk_info in uncertified_chunks.by_ref() {
            let statements = self.core_statements_for_chunk(next_block_height, chunk_info)?;
            if !statements.is_empty() {
                core_statements.extend(statements);
                referenced_chunks += 1;
                if referenced_chunks >= MAX_REFERENCED_CHUNKS_PER_BLOCK {
                    break;
                }
            }
        }
        let skipped = uncertified_chunks.len();
        if skipped > 0 {
            tracing::debug!(
                target: "spice_core",
                prev_hash = ?block_hash,
                skipped,
                limit = MAX_REFERENCED_CHUNKS_PER_BLOCK,
                "reached the limit on chunks referenced by core statements",
            );
        }
        Ok(core_statements)
    }

    /// Returns core statements this node can contribute for a single uncertified chunk: the
    /// endorsements it holds that are not on chain yet, and the chunk's execution result if the
    /// chunk certifies in the block at `next_block_height`. Returns none if the chunk certifies
    /// but this node lacks its execution result.
    fn core_statements_for_chunk(
        &self,
        next_block_height: BlockHeight,
        chunk_info: SpiceUncertifiedChunkInfo,
    ) -> Result<Vec<SpiceCoreStatement>, Error> {
        // +1 for the execution result
        let mut statements = Vec::with_capacity(chunk_info.missing_endorsements.len() + 1);

        // Designated endorsements the producer holds that aren't on chain yet.
        statements.extend(
            self.stored_endorsements(&chunk_info.chunk_id, &chunk_info.missing_endorsements),
        );

        // Once uncertified past the fallback window, also include the non-designated endorsements.
        let chunk_block_header =
            self.chain_store.get_block_header(&chunk_info.chunk_id.block_hash)?;
        if fallback_eligible(
            self.epoch_manager.as_ref(),
            &chunk_block_header,
            &chunk_info,
            next_block_height,
        )? {
            statements.extend(self.fallback_endorsements(&chunk_block_header, &chunk_info)?);
        }

        // Validation requires the execution result in the block once the on-chain endorsements plus
        // these ones certify the chunk, and rejects it before.
        let new_endorsements = statements.iter().filter_map(|statement| match statement {
            SpiceCoreStatement::Endorsement(endorsement) => Some((
                endorsement.account_id(),
                endorsement.unchecked_to_stored().execution_result_hash,
            )),
            SpiceCoreStatement::ChunkExecutionResult { .. } => None,
        });
        let certified_result_hashes = self.certified_result_hashes(
            &chunk_block_header,
            &chunk_info,
            next_block_height,
            new_endorsements,
        )?;
        let certified_result_hash = match certified_result_hashes.as_slice() {
            [] => return Ok(statements),
            [result_hash] => result_hash.clone(),
            _ => {
                // Validators endorsed different results and more than one certifies. Validation
                // rejects any block that references the chunk, so leave it out.
                tracing::debug!(
                    target: "spice_core",
                    chunk_id = ?chunk_info.chunk_id,
                    "chunk certifies more than one execution result",
                );
                return Ok(vec![]);
            }
        };
        let Some(execution_result) =
            self.get_execution_result_by_hash(&chunk_info.chunk_id, &certified_result_hash)
        else {
            // The certifying endorsements reached this node only through blocks, for example from
            // another fork, so it never received the result. Leave the chunk out: validation
            // rejects certifying endorsements without the result.
            tracing::debug!(
                target: "spice_core",
                chunk_id = ?chunk_info.chunk_id,
                "chunk certifies but this node lacks its execution result",
            );
            return Ok(vec![]);
        };
        statements.push(SpiceCoreStatement::ChunkExecutionResult {
            chunk_id: chunk_info.chunk_id,
            execution_result: Arc::unwrap_or_clone(execution_result),
        });
        Ok(statements)
    }

    /// The execution result hashes that `chunk_info`'s on-chain endorsements (designated and
    /// non-designated) plus `new_endorsements` certify in a block at `carrying_height`. The
    /// producer and block validation both decide certification with this, so they group the
    /// endorsements the same way. More than one hash certifies only if validators endorsed
    /// different results.
    fn certified_result_hashes<'a>(
        &self,
        chunk_block_header: &BlockHeader,
        chunk_info: &'a SpiceUncertifiedChunkInfo,
        carrying_height: BlockHeight,
        new_endorsements: impl IntoIterator<Item = (&'a AccountId, ChunkExecutionResultHash)>,
    ) -> Result<Vec<ChunkExecutionResultHash>, Error> {
        let on_chain_endorsements =
            chunk_info.all_present_endorsements().map(|(account_id, endorsement)| {
                (account_id, endorsement.execution_result_hash.clone())
            });
        let mut endorsers_by_result: HashMap<ChunkExecutionResultHash, HashSet<AccountId>> =
            HashMap::new();
        for (account_id, result_hash) in on_chain_endorsements.chain(new_endorsements) {
            endorsers_by_result.entry(result_hash).or_default().insert(account_id.clone());
        }
        let mut certified_result_hashes = Vec::new();
        for (result_hash, endorsers) in endorsers_by_result {
            if endorsers_certify_chunk(
                self.epoch_manager.as_ref(),
                chunk_block_header,
                chunk_info,
                carrying_height,
                &endorsers,
            )? {
                certified_result_hashes.push(result_hash);
            }
        }
        // Sorted so that every node reports the same error for a block that carries two results.
        certified_result_hashes.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(certified_result_hashes)
    }

    /// The execution result of `chunk_id` with `result_hash`: certified on this node, or received
    /// with an endorsement.
    fn get_execution_result_by_hash(
        &self,
        chunk_id: &SpiceChunkId,
        result_hash: &ChunkExecutionResultHash,
    ) -> Option<Arc<ChunkExecutionResult>> {
        get_execution_result_from_store(&self.chain_store, &chunk_id.block_hash, chunk_id.shard_id)
            .filter(|execution_result| execution_result.compute_hash() == *result_hash)
            .or_else(|| self.get_uncertified_execution_result(result_hash))
    }

    /// Epoch id of the last fully certified block as of `prev_hash`.
    /// Used by the block producer to populate `prev_last_certified_block_epoch_id`
    /// and by the validator to check it.
    pub fn prev_last_certified_block_epoch_id(
        &self,
        prev_hash: &CryptoHash,
    ) -> Result<EpochId, Error> {
        Ok(*get_last_certified_block_header(&self.chain_store, prev_hash)?.epoch_id())
    }

    pub fn validate_prev_last_certified_block_epoch_id(
        &self,
        header: &BlockHeader,
    ) -> Result<(), Error> {
        let actual = header.prev_last_certified_block_epoch_id().ok_or_else(|| {
            Error::InvalidPrevLastCertifiedBlockEpochId(
                "missing field on spice block header".to_string(),
            )
        })?;
        let expected = self.prev_last_certified_block_epoch_id(header.prev_hash())?;
        if &expected != actual {
            return Err(Error::InvalidPrevLastCertifiedBlockEpochId(format!(
                "expected {expected:?}, got {actual:?}"
            )));
        }
        Ok(())
    }

    /// Value for the block header's `spice_chunk_endorsement_stats` field, for a
    /// block at `height` built on `prev_header`. Non-empty only on the epoch's
    /// last block, where it carries the running per-epoch accumulator
    /// (canonicalized to empty when all-zero). Resolves the epoch and
    /// last-block-of-epoch gating from `prev_header`/`height`, so the producer
    /// and the validator derive the same value without reproducing the
    /// `last_final_block` computation.
    pub fn spice_chunk_endorsement_stats_for_next_block(
        &self,
        prev_header: &BlockHeader,
        height: BlockHeight,
    ) -> Result<Vec<SpiceChunkEndorsementStats>, Error> {
        let last_final_block = prev_header.last_final_block_for_height(height);
        let is_last_block_in_epoch = self.epoch_manager.is_produced_block_last_in_epoch(
            height,
            prev_header.hash(),
            &last_final_block,
        )?;
        if !is_last_block_in_epoch {
            return Ok(Vec::new());
        }
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(prev_header.hash())?;
        let mut stats = compute_spice_endorsement_stats(
            &self.chain_store,
            self.epoch_manager.as_ref(),
            &epoch_id,
            prev_header.hash(),
        )?;
        if stats.iter().all(|s| *s == SpiceChunkEndorsementStats::default()) {
            stats.clear();
        }
        Ok(stats)
    }

    pub fn validate_spice_chunk_endorsement_stats(
        &self,
        header: &BlockHeader,
    ) -> Result<(), Error> {
        let actual = header.spice_chunk_endorsement_stats().ok_or_else(|| {
            Error::InvalidSpiceChunkEndorsementStats(
                "missing field on spice block header".to_string(),
            )
        })?;
        let prev_header = self.chain_store.get_block_header(header.prev_hash())?;
        let expected =
            self.spice_chunk_endorsement_stats_for_next_block(&prev_header, header.height())?;
        if actual != expected.as_slice() {
            return Err(Error::InvalidSpiceChunkEndorsementStats(format!(
                "expected {expected:?}, got {actual:?}"
            )));
        }
        Ok(())
    }

    /// Value for the block header's `shard_split` field, for a block at `height` built on
    /// `prev_header`. Spice chunk headers carry no proposed splits, so they come from the
    /// certified results of the epoch's first block, the only block whose chunks propose under
    /// spice. Fails if one of those results is missing: choosing from the others could give a
    /// different split than on other nodes.
    pub fn shard_split_for_next_block(
        &self,
        prev_header: &BlockHeader,
        height: BlockHeight,
    ) -> Result<Option<(ShardId, AccountId)>, Error> {
        let last_final_block = prev_header.last_final_block_for_height(height);
        let is_last_block_in_epoch = self.epoch_manager.is_produced_block_last_in_epoch(
            height,
            prev_header.hash(),
            &last_final_block,
        )?;
        if !is_last_block_in_epoch {
            return Ok(None);
        }
        let epoch_id = self.epoch_manager.get_epoch_id_from_prev_block(prev_header.hash())?;
        let last_certified =
            get_last_certified_block_header(&self.chain_store, prev_header.hash())?;
        // Genesis shares the first epoch's id without being its first block, and proposes nothing.
        if last_certified.epoch_id() != &epoch_id || last_certified.is_genesis() {
            return Ok(None);
        }
        // Blocks are certified in chain order, so the epoch's first block is certified too.
        let first_block = self.chain_store.get_block_header(
            self.epoch_manager.get_block_info(last_certified.hash())?.epoch_first_block(),
        )?;
        let shard_layout = self.epoch_manager.get_shard_layout(last_certified.epoch_id())?;
        let results = self.certified_execution_results(prev_header.hash(), &first_block)?;
        let mut proposed_splits = HashMap::new();
        for shard_id in shard_layout.shard_ids() {
            let result = results.get(&shard_id).ok_or_else(|| {
                Error::DBNotFoundErr(format!(
                    "certified execution result of block {} shard {shard_id}",
                    first_block.hash()
                ))
            })?;
            if let Some(split) = result.chunk_extra.proposed_split() {
                proposed_splits.insert(shard_id, split.clone());
            }
        }
        let protocol_version = self.epoch_manager.get_epoch_protocol_version(&epoch_id)?;
        Ok(self.epoch_manager.get_upcoming_shard_split_from_proposals(
            protocol_version,
            prev_header.hash(),
            &proposed_splits,
        )?)
    }

    pub fn validate_shard_split(&self, header: &BlockHeader) -> Result<(), Error> {
        let prev_header = self.chain_store.get_block_header(header.prev_hash())?;
        let expected = self.shard_split_for_next_block(&prev_header, header.height())?;
        if header.shard_split() != expected.as_ref() {
            return Err(Error::InvalidBlockHeaderShardSplit(format!(
                "header has {:?}, expected {expected:?}",
                header.shard_split()
            )));
        }
        Ok(())
    }

    fn validators_len(&self, epoch_id: &EpochId) -> Result<usize, InvalidSpiceCoreStatementsError> {
        self.epoch_manager
            .get_epoch_info(epoch_id)
            .map(|epoch_info| epoch_info.validators_len())
            .map_err(|err| {
                tracing::debug!(target: "spice_core", ?epoch_id, ?err, "failed getting epoch info");
                InvalidSpiceCoreStatementsError::UnknownEpoch { epoch_id: *epoch_id }
            })
    }

    pub(crate) fn max_core_statements_per_block(
        &self,
        block_header: &BlockHeader,
    ) -> Result<usize, InvalidSpiceCoreStatementsError> {
        let epoch_id = block_header.epoch_id();
        let prev_epoch_id = self
            .epoch_manager
            .get_prev_epoch_id_from_prev_block(block_header.prev_hash())
            .map_err(|err| {
                tracing::debug!(
                    target: "spice_core",
                    prev_hash = ?block_header.prev_hash(),
                    ?err,
                    "failed getting prev epoch id",
                );
                InvalidSpiceCoreStatementsError::UnknownPrevEpoch {
                    prev_hash: *block_header.prev_hash(),
                }
            })?;

        // Blocks can carry statements for the current and the previous epoch.
        // Each validator may contribute one endorsement for every chunk.
        let validators_len =
            self.validators_len(epoch_id)?.max(self.validators_len(&prev_epoch_id)?);
        // Besides endorsements, there may be one execution result included.
        let max_statements_per_chunk = validators_len.saturating_add(1);
        Ok(MAX_REFERENCED_CHUNKS_PER_BLOCK.saturating_mul(max_statements_per_chunk))
    }

    /// Verifies `endorsement`'s signature against its signer's keys for the endorsed chunk's
    /// block, returning the signed data. The error is a reason string for `InvalidCoreStatement`.
    fn verify_endorsement_signature<'e>(
        &self,
        endorsement: &'e SpiceEndorsementCoreStatement,
    ) -> Result<&'e SpiceEndorsementSignedData, &'static str> {
        let public_keys = self
            .epoch_manager
            .get_validator_signing_keys_for_block(
                &endorsement.chunk_id().block_hash,
                endorsement.account_id(),
            )
            .map_err(|_| "endorsement from non-validator")?;
        let (signed_data, _signature) =
            endorsement.verified_signed_data(&public_keys).ok_or("invalid signature")?;
        Ok(signed_data)
    }

    pub fn validate_core_statements_in_block(
        &self,
        block: &Block,
    ) -> Result<(), InvalidSpiceCoreStatementsError> {
        use InvalidSpiceCoreStatementsError::*;

        fn get_header(
            chain_store: &ChainStoreAdapter,
            block_hash: &CryptoHash,
        ) -> Result<Arc<BlockHeader>, InvalidSpiceCoreStatementsError> {
            chain_store
                .get_block_header(block_hash)
                .map_err(|_| UnknownBlock { block_hash: *block_hash })
        }

        let prev_uncertified_chunks = self
            .get_uncertified_chunks(block.header().prev_hash())
            .map_err(|err| {
                tracing::debug!(target: "spice_core", prev_hash=?block.header().prev_hash(), ?err, "failed getting uncertified_chunks");
                NoPrevUncertifiedChunks
            })?;

        let core_statements = block.spice_core_statements();
        let max_core_statements = self.max_core_statements_per_block(block.header())?;
        if core_statements.len() > max_core_statements {
            return Err(TooManyCoreStatements { limit: max_core_statements });
        }

        let mut referenced_chunks: HashSet<&SpiceChunkId> = HashSet::new();
        for core_statement in core_statements {
            referenced_chunks.insert(core_statement.chunk_id());
            if referenced_chunks.len() > MAX_REFERENCED_CHUNKS_PER_BLOCK {
                return Err(TooManyReferencedChunks { limit: MAX_REFERENCED_CHUNKS_PER_BLOCK });
            }
        }

        let ancestry_endorsements = AncestryEndorsements::collect(&prev_uncertified_chunks);

        let mut in_block_endorsements: HashMap<
            &SpiceChunkId,
            Vec<(&AccountId, ChunkExecutionResultHash)>,
        > = HashMap::new();
        let mut endorsed_chunk_accounts: HashSet<(&SpiceChunkId, &AccountId)> = HashSet::new();
        let mut block_execution_results = HashMap::new();
        let mut max_endorsed_height_created = HashMap::new();
        // Eligibility is per chunk, while a block may carry one endorsement per validator for it.
        let mut fallback_eligible_by_chunk: HashMap<&SpiceChunkId, bool> = HashMap::new();

        for (index, core_statement) in block.spice_core_statements().iter().enumerate() {
            match core_statement {
                SpiceCoreStatement::Endorsement(endorsement) => {
                    let chunk_id = endorsement.chunk_id();
                    let account_id = endorsement.account_id();
                    // Re-inclusion of an endorsement already carried in the ancestry is invalid.
                    if ancestry_endorsements.is_on_chain(chunk_id, account_id) {
                        return Err(InvalidCoreStatement {
                            index,
                            reason: "endorsement is irrelevant",
                        });
                    }
                    let Some(chunk_info) = ancestry_endorsements.uncertified_chunk_info(chunk_id)
                    else {
                        return Err(InvalidCoreStatement {
                            index,
                            reason: "endorsement is irrelevant",
                        });
                    };
                    let endorsement_header = get_header(&self.chain_store, &chunk_id.block_hash)?;
                    // Non-designated endorsements are admissible only once the chunk is
                    // fallback-eligible.
                    if !ancestry_endorsements.is_pending_designated(chunk_id, account_id)
                        && !*fallback_eligible_by_chunk.entry(chunk_id).or_insert_with(|| {
                            fallback_eligible(
                                self.epoch_manager.as_ref(),
                                &endorsement_header,
                                chunk_info,
                                block.header().height(),
                            )
                            .expect("epoch of an uncertified chunk's block is known")
                        })
                    {
                        return Err(InvalidCoreStatement {
                            index,
                            reason: "endorsement is irrelevant",
                        });
                    }

                    let signed_data = self
                        .verify_endorsement_signature(endorsement)
                        .map_err(|reason| InvalidCoreStatement { index, reason })?;

                    // Reject more than one endorsement per (chunk, account) regardless of result
                    // hash, so an equivocating validator cannot count toward two results.
                    if !endorsed_chunk_accounts.insert((chunk_id, account_id)) {
                        return Err(InvalidCoreStatement {
                            index,
                            reason: "duplicate endorsement",
                        });
                    }

                    in_block_endorsements
                        .entry(chunk_id)
                        .or_default()
                        .push((account_id, signed_data.execution_result_hash.clone()));
                }
                SpiceCoreStatement::ChunkExecutionResult { chunk_id, execution_result } => {
                    if block_execution_results.insert(chunk_id, (execution_result, index)).is_some()
                    {
                        return Err(InvalidCoreStatement {
                            index,
                            reason: "duplicate execution result",
                        });
                    }

                    let height = get_header(&self.chain_store, &chunk_id.block_hash)?.height();

                    let max_endorsed_height =
                        max_endorsed_height_created.entry(chunk_id.shard_id).or_insert(height);
                    *max_endorsed_height = height.max(*max_endorsed_height);
                }
            };
        }

        // TODO(spice): Add validation that endorsements for blocks are included only when previous
        // block is fully endorsed (as part of block we are validating or it's ancestry).
        for chunk_id in ancestry_endorsements.uncertified_chunk_ids() {
            if block_execution_results.contains_key(chunk_id) {
                continue;
            }
            let Some(max_endorsed_height_created) =
                max_endorsed_height_created.get(&chunk_id.shard_id)
            else {
                continue;
            };
            let height = get_header(&self.chain_store, &chunk_id.block_hash)?.height();
            if height < *max_endorsed_height_created {
                // A chunk below the maximum endorsed height for its shard cannot still be
                // uncertified, or a child would be endorsed before its parent. Keyed off
                // uncertified, not off a missing designated endorsement: a fallback-only chunk
                // can hold every designated one and stay uncertified.
                return Err(SkippedExecutionResult { chunk_id: chunk_id.clone() });
            }
        }

        // A chunk can certify on its on-chain endorsements alone, for example when they hold less
        // than 2/3 of the designated stake but more than 1/3 of all stake, and the all-stake
        // fallback opens. So a block may carry an execution result with no endorsement for it.
        let mut endorsements_by_chunk = in_block_endorsements;
        for chunk_id in block_execution_results.keys() {
            endorsements_by_chunk.entry(chunk_id).or_default();
        }
        for (chunk_id, chunk_endorsements) in endorsements_by_chunk {
            let chunk_header = get_header(&self.chain_store, &chunk_id.block_hash)?;
            let Some(chunk_info) = ancestry_endorsements.uncertified_chunk_info(chunk_id) else {
                continue;
            };
            let certified_result_hashes = self
                .certified_result_hashes(
                    &chunk_header,
                    chunk_info,
                    block.header().height(),
                    chunk_endorsements,
                )
                .expect("epoch of an uncertified chunk's block is known");
            for execution_result_hash in certified_result_hashes {
                let Some((execution_result, index)) = block_execution_results.remove(chunk_id)
                else {
                    return Err(NoExecutionResultForEndorsedChunk { chunk_id: chunk_id.clone() });
                };
                if execution_result.compute_hash() != execution_result_hash {
                    return Err(InvalidCoreStatement {
                        index,
                        reason: "endorsed execution result is different from execution result in block",
                    });
                }
            }
        }

        if !block_execution_results.is_empty() {
            let (_, index) = block_execution_results.into_values().next().unwrap();
            return Err(InvalidCoreStatement {
                index,
                reason: "execution results included without enough corresponding endorsement",
            });
        }
        Ok(())
    }

    /// Returns execution results for all blocks that become newly certified when
    /// `core_statements_for_next_block` is applied to the current chain state.
    /// The results are ordered oldest-first. When no new certification frontier
    /// advancement occurs but the last certified block is genesis, returns genesis
    /// execution results to bootstrap gas price computation.
    pub fn get_newly_certified_block_execution_results_for_next_block(
        &self,
        block_header: &BlockHeader,
        core_statements_for_next_block: &SpiceCoreStatements,
    ) -> Result<Vec<BlockExecutionResults>, Error> {
        // Find old last certified (before applying new core statements).
        let old_last_certified =
            get_last_certified_block_header(&self.chain_store, block_header.hash())?;

        // Find new last certified (after applying new core statements).
        let newly_certified_chunks: HashSet<&SpiceChunkId> =
            core_statements_for_next_block.iter_execution_results().map(|(id, _)| id).collect();
        let mut uncertified_chunks =
            get_uncertified_chunks(&self.chain_store, block_header.hash())?;
        uncertified_chunks
            .retain(|chunk_info| !newly_certified_chunks.contains(&chunk_info.chunk_id));
        let oldest_uncertified_block_header =
            find_oldest_uncertified_block_header(&self.chain_store, &uncertified_chunks)?;
        let new_last_certified =
            if let Some(oldest_uncertified_block_header) = oldest_uncertified_block_header {
                self.chain_store.get_block_header(oldest_uncertified_block_header.prev_hash())?
            } else {
                // After applying new core statements, all blocks up to block_header are certified.
                Arc::new(block_header.clone())
            };

        if new_last_certified.hash() == old_last_certified.hash() {
            if old_last_certified.is_genesis() {
                // Genesis is certified by definition. Return its execution results so gas price
                // is computed from genesis gas_limit until the first real certification.
                return Ok(vec![BlockExecutionResults(
                    self.get_execution_results_by_shard_id(&old_last_certified)?,
                )]);
            }
            return Ok(vec![]);
        }
        assert!(
            old_last_certified.height() < new_last_certified.height(),
            "old last certified should be a strict ancestor of new"
        );

        // Enumerate newly certified blocks by walking backwards from new_last_certified
        // to old_last_certified (exclusive), then reverse for oldest-first order.
        let mut newly_certified_hashes = Vec::new();
        let mut current = new_last_certified;
        while current.hash() != old_last_certified.hash()
            && current.height() > old_last_certified.height()
        {
            newly_certified_hashes.push(*current.hash());
            current = self.chain_store.get_block_header(current.prev_hash())?;
        }
        newly_certified_hashes.reverse();

        // Collect execution results from core_statements_for_next_block and block ancestry,
        // grouped by block_hash.
        let newly_certified_set: HashSet<CryptoHash> =
            newly_certified_hashes.iter().copied().collect();
        let mut results_by_block: HashMap<CryptoHash, HashMap<ShardId, Arc<ChunkExecutionResult>>> =
            HashMap::new();
        for (chunk_id, result) in core_statements_for_next_block.iter_execution_results() {
            if !newly_certified_set.contains(&chunk_id.block_hash) {
                continue;
            }
            results_by_block
                .entry(chunk_id.block_hash)
                .or_default()
                .entry(chunk_id.shard_id)
                .or_insert_with(|| Arc::new(result.clone()));
        }

        // Collect execution results from the ancestry's block bodies, keeping any
        // already seeded from `core_statements_for_next_block` above.
        self.collect_certified_execution_results_from_ancestry(
            block_header.hash(),
            &old_last_certified,
            &newly_certified_set,
            &mut results_by_block,
        )?;

        // Build result for each newly certified block, oldest-first.
        let mut result = Vec::with_capacity(newly_certified_hashes.len());
        for block_hash in &newly_certified_hashes {
            let block_header = self.chain_store.get_block_header(block_hash)?;
            let num_shards = self.epoch_manager.shard_ids(block_header.epoch_id())?.len();
            let execution_results = results_by_block.remove(block_hash).unwrap_or_default();
            assert_eq!(
                execution_results.len(),
                num_shards,
                "should have found all shard's execution results for newly certified block {}",
                block_hash,
            );
            result.push(BlockExecutionResults(execution_results));
        }
        Ok(result)
    }
}

/// Reads the certified chunk execution result for `(block_hash, shard_id)` from
/// `DBCol::execution_results`, as written by the spice core writer. Returns
/// `None` when absent (e.g. the chunk is not yet certified). Does not
/// special-case genesis; callers that need genesis results should go through
/// [`SpiceCoreReader`].
pub(crate) fn get_execution_result_from_store(
    chain_store: &ChainStoreAdapter,
    block_hash: &CryptoHash,
    shard_id: ShardId,
) -> Option<Arc<ChunkExecutionResult>> {
    let key = get_execution_results_key(block_hash, shard_id);
    chain_store.store().caching_get_ser(DBCol::execution_results(), &key)
}

/// The uncertified chunks as of `block_hash`. Empty for genesis and for pre-spice blocks other
/// than the last pre-spice block, whose seeded row is returned.
pub fn get_uncertified_chunks(
    chain_store: &ChainStoreAdapter,
    block_hash: &CryptoHash,
) -> Result<Vec<SpiceUncertifiedChunkInfo>, Error> {
    let header = chain_store.get_block_header(block_hash)?;

    if header.is_genesis() {
        Ok(vec![])
    } else if !header.is_spice() {
        Ok(get_uncertified_chunks_of_pre_spice_block(chain_store, block_hash))
    } else {
        let Some(uncertified_chunks) =
            chain_store.store_ref().get_ser(DBCol::uncertified_chunks(), block_hash.as_ref())
        else {
            debug_assert!(
                false,
                "spice blocks in store should always have uncertified_chunks present"
            );
            return Err(Error::Other(format!("missing uncertified chunks for {}", block_hash)));
        };

        Ok(uncertified_chunks)
    }
}

/// Uncertified chunks for block should always be saved together with the block itself for spice.
/// Returns the certification lag: height distance from `block` to the oldest block with
/// uncertified chunks, 0 when nothing older awaits certification.
pub fn record_uncertified_chunks_for_block(
    chain_store_update: &mut ChainStoreUpdate,
    epoch_manager: &dyn EpochManagerAdapter,
    block: &Block,
) -> Result<BlockHeight, Error> {
    let prev_uncertified_chunks =
        get_uncertified_chunks(chain_store_update.chain_store(), block.header().prev_hash())?;
    let uncertified_chunks = advance_uncertified_chunks(
        chain_store_update.chain_store(),
        epoch_manager,
        block,
        prev_uncertified_chunks,
    )?;

    // `block`'s own header is not in the store yet while it is being recorded.
    let older_chunks = uncertified_chunks
        .iter()
        .filter(|chunk_info| &chunk_info.chunk_id.block_hash != block.header().hash());
    let certification_lag =
        find_oldest_uncertified_block_header(chain_store_update.chain_store(), older_chunks)?
            .map_or(0, |oldest| block.header().height().saturating_sub(oldest.height()));
    metrics::BLOCK_SPICE_UNCERTIFIED_CHUNKS.set(uncertified_chunks.len() as i64);

    let mut store_update = chain_store_update.chain_store().store_ref().store_update();
    store_update.insert_ser(
        DBCol::uncertified_chunks(),
        block.header().hash().as_ref(),
        &uncertified_chunks,
    );
    chain_store_update.merge(store_update);

    Ok(certification_lag)
}

/// Returns the uncertified chunks `block` leaves behind given its parent's.
///
/// Drops the chunks `block` certifies, credits the endorsements it carries against the rest,
/// then appends its own chunks, one per shard, awaiting that shard's validator assignment.
fn advance_uncertified_chunks(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    block: &Block,
    prev_uncertified_chunks: Vec<SpiceUncertifiedChunkInfo>,
) -> Result<Vec<SpiceUncertifiedChunkInfo>, Error> {
    let block_execution_results: HashMap<&SpiceChunkId, &ChunkExecutionResult> =
        block.spice_core_statements().iter_execution_results().collect();
    let mut block_endorsements: HashMap<
        &SpiceChunkId,
        HashMap<&AccountId, &SpiceEndorsementCoreStatement>,
    > = HashMap::new();
    for endorsement in block.spice_core_statements().iter_endorsements() {
        block_endorsements
            .entry(endorsement.chunk_id())
            .or_default()
            .insert(endorsement.account_id(), endorsement);
    }

    let prev_hash = block.header().prev_hash();
    let mut uncertified_chunks = prev_uncertified_chunks;
    // A pre-spice parent is a last pre-spice block, whose own postprocessing seeded its
    // row with one entry per shard. An empty row means the parent was committed without
    // the seeding; recording on top of it would leave its chunks uncertified for good.
    let prev_header = chain_store.get_block_header(prev_hash)?;
    if !prev_header.is_genesis() && !prev_header.is_spice() && uncertified_chunks.is_empty() {
        return Err(Error::Other(format!(
            "missing seeded uncertified chunks of last pre-spice block {prev_hash}"
        )));
    }
    uncertified_chunks
        .retain(|chunk_info| !block_execution_results.contains_key(&chunk_info.chunk_id));
    for chunk_info in &mut uncertified_chunks {
        let chunk_endorsements = block_endorsements.get(&chunk_info.chunk_id);
        for account_id in &chunk_info.missing_endorsements {
            let Some(endorsement) = chunk_endorsements.and_then(|e| e.get(account_id)) else {
                continue;
            };
            // By the time of recording block is already validated.
            chunk_info
                .present_endorsements
                .push((account_id.clone(), endorsement.unchecked_to_stored()));
        }
        chunk_info
            .missing_endorsements
            .retain(|account_id| !chunk_endorsements.is_some_and(|e| e.contains_key(account_id)));
        // A fallback-only chunk never certifies by its designated assignment, so it may hold every
        // designated endorsement and stay uncertified.
        if chunk_info.missing_endorsements.is_empty()
            && !is_fallback_only_chunk(
                epoch_manager,
                chain_store.get_block_header(&chunk_info.chunk_id.block_hash)?.as_ref(),
                chunk_info.chunk_id.shard_id,
            )?
        {
            tracing::warn!(
                target: "spice_core",
                chunk_id = ?chunk_info.chunk_id,
                "designated endorsements are split between execution results, none reached the certification threshold"
            );
            byzantine_assert!(false);
        }

        // Record non-designated endorsements (not in the designated assignment, so not tracked
        // above) for the all-stake fallback.
        let Some(chunk_endorsements) = chunk_endorsements else {
            continue;
        };
        let on_chain: HashSet<AccountId> = chunk_info
            .all_present_endorsements()
            .map(|(account_id, _)| account_id.clone())
            .collect();
        for (account_id, endorsement) in chunk_endorsements {
            if on_chain.contains(*account_id) {
                continue;
            }
            chunk_info
                .present_fallback_endorsements
                .push(((*account_id).clone(), endorsement.unchecked_to_stored()));
        }
    }

    // A chunk's parent is certified exactly when the chunk's block is the oldest still-uncertified
    // one, so its designated validators can act from this block on. Computed before this block's
    // own chunks are added: they are the oldest only when nothing carries over, and this block's
    // header is not in the store yet.
    let oldest_uncertified_header =
        find_oldest_uncertified_block_header(chain_store, &uncertified_chunks)?;
    let oldest_uncertified_block_hash =
        oldest_uncertified_header.map_or_else(|| *block.hash(), |header| *header.hash());

    let shard_layout = epoch_manager.get_shard_layout(block.header().epoch_id())?;
    uncertified_chunks.reserve_exact(shard_layout.num_shards() as usize);
    for shard_id in shard_layout.shard_ids() {
        uncertified_chunks.push(new_uncertified_chunk_info(
            epoch_manager,
            block.header(),
            shard_id,
            /*certifiable_since_height=*/ None,
        )?);
    }

    for chunk_info in &mut uncertified_chunks {
        if chunk_info.certifiable_since_height.is_none()
            && chunk_info.chunk_id.block_hash == oldest_uncertified_block_hash
        {
            chunk_info.certifiable_since_height = Some(block.header().height());
        }
    }

    Ok(uncertified_chunks)
}

/// Records `block`'s uncertified chunks by advancing its parent's, for a block this node never
/// processed but whose parent's row is already recorded.
pub(crate) fn record_uncertified_chunks_by_advancing(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    block: &Block,
) -> Result<(), Error> {
    let block_hash = block.header().hash();
    if chain_store.store_ref().exists(DBCol::uncertified_chunks(), block_hash.as_ref()) {
        return Ok(());
    }
    let prev_uncertified_chunks = get_uncertified_chunks(chain_store, block.header().prev_hash())?;
    let uncertified_chunks =
        advance_uncertified_chunks(chain_store, epoch_manager, block, prev_uncertified_chunks)?;
    let mut store_update = chain_store.store().store_update();
    store_update.insert_ser(DBCol::uncertified_chunks(), block_hash.as_ref(), &uncertified_chunks);
    store_update.commit();
    Ok(())
}

/// Computes the uncertified chunks of `block_hash` from the block bodies since the last block
/// certified as of it, without its parent's uncertified chunks, and records them.
pub(crate) fn record_uncertified_chunks_by_replaying_certification_window(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    block_hash: &CryptoHash,
) -> Result<(), Error> {
    let header = chain_store.get_block_header(block_hash)?;
    if header.is_genesis() || !header.is_spice() {
        return Ok(());
    }
    if chain_store.store_ref().exists(DBCol::uncertified_chunks(), block_hash.as_ref()) {
        return Ok(());
    }
    let uncertified_chunks =
        compute_uncertified_chunks_from_bodies(chain_store, epoch_manager, block_hash)?;
    let mut store_update = chain_store.store().store_update();
    store_update.insert_ser(DBCol::uncertified_chunks(), block_hash.as_ref(), &uncertified_chunks);
    store_update.commit();
    Ok(())
}

fn compute_uncertified_chunks_from_bodies(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    block_hash: &CryptoHash,
) -> Result<Vec<SpiceUncertifiedChunkInfo>, Error> {
    let window = match certification_window(chain_store, epoch_manager, block_hash)? {
        CertificationWindow::Complete(window) => window,
        CertificationWindow::MissingBody { missing, .. } => {
            return Err(Error::Other(format!(
                "missing the body of block {missing} in the certification window of {block_hash}"
            )));
        }
    };
    let uncertified_blocks_window = window
        .iter()
        .rev()
        .map(|hash| chain_store.get_block(hash))
        .collect::<Result<Vec<_>, _>>()?;

    let Some(first) = uncertified_blocks_window.first() else {
        return Err(Error::Other(String::from("Empty uncertified blocks window")));
    };
    let prev_to_window = chain_store.get_block_header(first.header().prev_hash())?;

    let mut uncertified_chunks = if prev_to_window.is_genesis() {
        Vec::new()
    } else if !prev_to_window.is_spice() {
        boundary_uncertified_chunks(epoch_manager, &prev_to_window)?
    } else {
        uncertified_chunks_before_window(chain_store, epoch_manager, &uncertified_blocks_window)?
    };

    for block in &uncertified_blocks_window {
        uncertified_chunks =
            advance_uncertified_chunks(chain_store, epoch_manager, block, uncertified_chunks)?;
    }

    Ok(uncertified_chunks)
}

/// The chunks still uncertified as of the block before `window`: the ones the window's bodies
/// certify that belong to older blocks, with no endorsements credited. A stand-in for that block's
/// row, so that replaying the window sets `certifiable_since_height` right.
fn uncertified_chunks_before_window(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    window: &[Arc<Block>],
) -> Result<Vec<SpiceUncertifiedChunkInfo>, Error> {
    let window_hashes: HashSet<&CryptoHash> = window.iter().map(|block| block.hash()).collect();

    window
        .iter()
        .flat_map(|block| block.spice_core_statements().iter_execution_results())
        .filter(|(chunk_id, _)| !window_hashes.contains(&chunk_id.block_hash))
        .map(|(chunk_id, _)| {
            new_uncertified_chunk_info(
                epoch_manager,
                chain_store.get_block_header(&chunk_id.block_hash)?.as_ref(),
                chunk_id.shard_id,
                /*certifiable_since_height=*/ None,
            )
        })
        .collect()
}

/// Adds `src` into `dst` element-wise, erroring on overflow. `src` may be empty
/// (treated as all-zero) or the same length as `dst`.
fn add_endorsement_stats(
    dst: &mut [SpiceChunkEndorsementStats],
    src: &[SpiceChunkEndorsementStats],
) -> Result<(), Error> {
    // Lengths are node-local (epoch validator count), so a mismatch is an internal
    // bug, not adversarial input: fail fast instead of silently truncating via zip.
    if !src.is_empty() && src.len() != dst.len() {
        debug_assert!(
            false,
            "endorsement stats length mismatch: dst {}, src {}",
            dst.len(),
            src.len()
        );
        return Err(Error::Other(format!(
            "endorsement stats length mismatch: dst {}, src {}",
            dst.len(),
            src.len()
        )));
    }
    let overflow = || Error::Other("overflow accumulating spice endorsement stats".to_string());
    for (entry, delta) in dst.iter_mut().zip(src) {
        entry.produced = entry.produced.checked_add(delta.produced).ok_or_else(overflow)?;
        entry.expected = entry.expected.checked_add(delta.expected).ok_or_else(overflow)?;
    }
    Ok(())
}

/// One block's contribution to per-validator endorsement stats: for every
/// ChunkExecutionResult in `credited_block`'s body, credits each assigned
/// validator with one expected endorsement (and one produced if it endorsed),
/// indexed by `epoch_info`'s validator id. Validators no longer in that epoch
/// are ignored. Returns an empty vec for genesis/non-spice blocks.
fn endorsement_contribution_of_block(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    epoch_info: &EpochInfo,
    credited_block_hash: &CryptoHash,
) -> Result<Vec<SpiceChunkEndorsementStats>, Error> {
    let credited_block = chain_store.get_block(credited_block_hash)?;
    if credited_block.header().is_genesis() || !credited_block.is_spice_block() {
        return Ok(vec![]);
    }
    let prev_uncertified =
        get_uncertified_chunks(chain_store, credited_block.header().prev_hash())?;
    let statements = credited_block.spice_core_statements();
    // (chunk, validator) -> the result they endorsed, from prior blocks and this one.
    // `unchecked_to_stored` is safe here: signatures are verified in
    // `validate_core_statements_in_block` before stats are computed.
    let endorsed_hash: HashMap<(&SpiceChunkId, &AccountId), ChunkExecutionResultHash> =
        prev_uncertified
            .iter()
            .flat_map(|info| {
                info.present_endorsements.iter().map(|(account, endorsement)| {
                    ((&info.chunk_id, account), endorsement.execution_result_hash.clone())
                })
            })
            .chain(statements.iter_endorsements().map(|endorsement| {
                (
                    (endorsement.chunk_id(), endorsement.account_id()),
                    endorsement.unchecked_to_stored().execution_result_hash,
                )
            }))
            .collect();

    let mut stats = vec![SpiceChunkEndorsementStats::default(); epoch_info.validators_iter().len()];
    for (chunk_id, execution_result) in statements.iter_execution_results() {
        let certified_hash = execution_result.compute_hash();
        let chunk_block = epoch_manager.get_block_info(&chunk_id.block_hash)?;
        let assignments = epoch_manager.get_chunk_validator_assignments(
            chunk_block.epoch_id(),
            chunk_id.shard_id,
            chunk_block.height(),
        )?;
        credit_chunk_endorsement_stats(
            &mut stats,
            assignments.assignments().iter().map(|(account_id, _stake)| account_id),
            |account_id| epoch_info.get_validator_id(account_id).copied(),
            |account_id| endorsed_hash.get(&(chunk_id, account_id)) == Some(&certified_hash),
        );
    }
    Ok(stats)
}

/// Credits one certified chunk's validator assignment into `stats`: each assigned
/// validator still in the current epoch (`validator_id` returns `Some`) gets one
/// expected endorsement, plus one produced if `endorsed_certified` holds for it.
/// Validators no longer in the epoch (`validator_id` returns `None`) are ignored.
pub(crate) fn credit_chunk_endorsement_stats<'a>(
    stats: &mut [SpiceChunkEndorsementStats],
    assignment: impl IntoIterator<Item = &'a AccountId>,
    validator_id: impl Fn(&AccountId) -> Option<ValidatorId>,
    endorsed_certified: impl Fn(&AccountId) -> bool,
) {
    for account_id in assignment {
        let Some(validator_id) = validator_id(account_id) else {
            continue;
        };
        let entry = &mut stats[validator_id as usize];
        entry.expected += 1;
        if endorsed_certified(account_id) {
            entry.produced += 1;
        }
    }
}

/// Reads the stored running endorsement-stats accumulator for `block_hash`.
/// Returns an empty vec for genesis/non-spice blocks.
fn get_spice_endorsement_stats(
    chain_store: &ChainStoreAdapter,
    block_hash: &CryptoHash,
) -> Result<Vec<SpiceChunkEndorsementStats>, Error> {
    let block = chain_store.get_block(block_hash)?;
    if block.header().is_genesis() || !block.is_spice_block() {
        return Ok(vec![]);
    }
    let Some(stats) =
        chain_store.store_ref().get_ser(DBCol::spice_endorsement_stats(), block_hash.as_ref())
    else {
        debug_assert!(false, "spice blocks in store should always have endorsement stats present");
        return Err(Error::Other(format!("missing spice endorsement stats for {block_hash}")));
    };
    Ok(stats)
}

/// Computes the running per-epoch accumulator for a block in `epoch_id` built
/// on `prev_hash`: the previous block's value (carried only within the same
/// epoch, reset at the boundary) plus this epoch's contribution from the
/// previous block's body. Indexed by the current epoch's validator id.
pub fn compute_spice_endorsement_stats(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    epoch_id: &EpochId,
    prev_hash: &CryptoHash,
) -> Result<Vec<SpiceChunkEndorsementStats>, Error> {
    let epoch_info = epoch_manager.get_epoch_info(epoch_id)?;
    let num_validators = epoch_info.validators_iter().len();
    let contribution =
        endorsement_contribution_of_block(chain_store, epoch_manager, &epoch_info, prev_hash)?;

    // Carry the previous block's accumulator only within the same epoch; at the
    // epoch boundary (and genesis) the per-epoch accumulator resets.
    let prev_header = chain_store.get_block_header(prev_hash)?;
    let prev_stats = if !prev_header.is_genesis() && prev_header.epoch_id() == epoch_id {
        Some(get_spice_endorsement_stats(chain_store, prev_hash)?)
    } else {
        None
    };
    fold_endorsement_stats(num_validators, prev_stats.as_deref(), &contribution)
}

/// Folds the previous block's running accumulator (`prev_stats`) and this block's
/// `contribution` into the running per-epoch value. `prev_stats` is `None` at an
/// epoch boundary or genesis, where the accumulator resets to this block's
/// contribution alone.
pub(crate) fn fold_endorsement_stats(
    num_validators: usize,
    prev_stats: Option<&[SpiceChunkEndorsementStats]>,
    contribution: &[SpiceChunkEndorsementStats],
) -> Result<Vec<SpiceChunkEndorsementStats>, Error> {
    let mut stats = vec![SpiceChunkEndorsementStats::default(); num_validators];
    if let Some(prev_stats) = prev_stats {
        add_endorsement_stats(&mut stats, prev_stats)?;
    }
    add_endorsement_stats(&mut stats, contribution)?;
    Ok(stats)
}

/// Stores the running endorsement-stats accumulator for `block`, alongside its
/// uncertified chunks. Must be called for every spice block during processing.
pub fn record_spice_endorsement_stats_for_block(
    chain_store_update: &mut ChainStoreUpdate,
    epoch_manager: &dyn EpochManagerAdapter,
    block: &Block,
) -> Result<(), Error> {
    let stats = compute_spice_endorsement_stats(
        chain_store_update.chain_store(),
        epoch_manager,
        block.header().epoch_id(),
        block.header().prev_hash(),
    )?;
    let mut store_update = chain_store_update.chain_store().store_ref().store_update();
    store_update.insert_ser(
        DBCol::spice_endorsement_stats(),
        block.header().hash().as_ref(),
        &stats,
    );
    chain_store_update.merge(store_update);
    Ok(())
}

fn find_oldest_uncertified_block_header<'a>(
    chain_store: &ChainStoreAdapter,
    uncertified_chunks: impl IntoIterator<Item = &'a SpiceUncertifiedChunkInfo>,
) -> Result<Option<Arc<BlockHeader>>, Error> {
    let uncertified_block_hashes: HashSet<_> =
        uncertified_chunks.into_iter().map(|chunk_info| chunk_info.chunk_id.block_hash).collect();
    let uncertified_block_headers: Vec<_> = uncertified_block_hashes
        .iter()
        // If this needs to be optimized SpiceUncertifiedChunkInfo can contain block height.
        .map(|block_hash| chain_store.get_block_header(block_hash))
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(uncertified_block_headers.into_iter().min_by_key(|header| header.height()))
}

/// Returns block hashes that became fully certified due to the execution results
/// in `core_statements`. A block is newly certified when all of its previously
/// uncertified chunks appear in the execution results.
pub fn find_newly_certified_block_hashes(
    prev_uncertified_chunks: &[SpiceUncertifiedChunkInfo],
    core_statements: &SpiceCoreStatements,
) -> Vec<CryptoHash> {
    let newly_certified_chunk_ids: HashSet<&SpiceChunkId> =
        core_statements.iter_execution_results().map(|(id, _)| id).collect();
    // Group uncertified chunks by block hash, tracking whether all are now certified.
    let mut blocks: HashMap<CryptoHash, bool> = HashMap::new();
    for chunk_info in prev_uncertified_chunks {
        let block_entry = blocks.entry(chunk_info.chunk_id.block_hash).or_insert(true);
        if !newly_certified_chunk_ids.contains(&chunk_info.chunk_id) {
            *block_entry = false;
        }
    }
    blocks.into_iter().filter(|(_, all_certified)| *all_certified).map(|(hash, _)| hash).collect()
}

/// Returns the header of the last fully certified block relative to the given block.
/// All chunks in blocks at or below this height have been certified.
pub fn get_last_certified_block_header(
    chain_store: &ChainStoreAdapter,
    block_hash: &CryptoHash,
) -> Result<Arc<BlockHeader>, Error> {
    let uncertified_chunks = get_uncertified_chunks(chain_store, block_hash)?;
    let oldest_uncertified =
        find_oldest_uncertified_block_header(chain_store, &uncertified_chunks)?;
    if let Some(header) = oldest_uncertified {
        Ok(chain_store.get_block_header(header.prev_hash())?)
    } else {
        // No uncertified-chunks tracking means the block has nothing to
        // certify: genesis, or a pre-spice block below the activation
        // boundary. Both are fully certified by definition.
        let header = chain_store.get_block_header(block_hash)?;
        debug_assert!(
            header.is_genesis() || !header.is_spice(),
            "post-genesis spice blocks should always have uncertified chunks"
        );
        Ok(header)
    }
}

/// An entry for `header`'s chunk of `shard_id` with no endorsements credited yet: every
/// endorsement its validator assignment designates is missing.
pub(crate) fn new_uncertified_chunk_info(
    epoch_manager: &dyn EpochManagerAdapter,
    header: &BlockHeader,
    shard_id: ShardId,
    certifiable_since_height: Option<BlockHeight>,
) -> Result<SpiceUncertifiedChunkInfo, Error> {
    let chunk_validator_assignments = epoch_manager.get_chunk_validator_assignments(
        header.epoch_id(),
        shard_id,
        header.height(),
    )?;
    Ok(SpiceUncertifiedChunkInfo {
        chunk_id: SpiceChunkId { block_hash: *header.hash(), shard_id },
        missing_endorsements: chunk_validator_assignments
            .assignments()
            .iter()
            .map(|(account_id, _)| account_id)
            .cloned()
            .collect(),
        present_endorsements: Vec::new(),
        present_fallback_endorsements: Vec::new(),
        certifiable_since_height,
    })
}

/// The blocks whose bodies the uncertified chunks of a block are computed from, newest first.
#[derive(Debug)]
pub(crate) enum CertificationWindow {
    /// Every block of the window has its body in the store.
    Complete(Vec<CryptoHash>),
    /// The walk stopped at `missing`, whose body is not in the store. `known` are the blocks above it.
    MissingBody { known: Vec<CryptoHash>, missing: CryptoHash },
}

/// The certification window of `block_hash`: `block_hash` back to, excluding, the first ancestor
/// whose chunks the window's bodies all certify, or a genesis or pre-spice block.
/// Empty for a genesis or pre-spice `block_hash`.
pub(crate) fn certification_window(
    chain_store: &ChainStoreAdapter,
    epoch_manager: &dyn EpochManagerAdapter,
    block_hash: &CryptoHash,
) -> Result<CertificationWindow, Error> {
    let header = chain_store.get_block_header(block_hash)?;
    if header.is_genesis() || !header.is_spice() {
        return Ok(CertificationWindow::Complete(Vec::new()));
    }

    let mut known = Vec::new();
    let mut certified: HashSet<SpiceChunkId> = HashSet::new();
    let mut next_hash = *block_hash;

    loop {
        let block = match chain_store.get_block(&next_hash) {
            Ok(block) => block,
            Err(Error::DBNotFoundErr(_)) => {
                return Ok(CertificationWindow::MissingBody { known, missing: next_hash });
            }
            Err(err) => return Err(err),
        };
        known.push(next_hash);
        certified.extend(
            block.spice_core_statements().iter_execution_results().map(|(id, _)| id.clone()),
        );
        next_hash = *block.header().prev_hash();

        let candidate = chain_store.get_block_header(&next_hash)?;
        if candidate.is_genesis()
            || !candidate.is_spice()
            || epoch_manager.get_shard_layout(candidate.epoch_id())?.shard_ids().all(|shard_id| {
                certified.contains(&SpiceChunkId { block_hash: next_hash, shard_id })
            })
        {
            return Ok(CertificationWindow::Complete(known));
        }
    }
}
