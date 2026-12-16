use super::network_rules::{NetworkRequestsMatcher, NetworkRules, RuleHandle};
use super::state::NodeExecutionData;
use crate::utils::network::{
    blocks_at_heights_matcher, chunk_endorsements_matcher, designated_spice_endorsement_matcher,
    endorsements_from_matcher, spice_data_request_matcher,
};
use near_async::messaging::{CanSend, LateBoundSender};
use near_async::test_loop::data::TestLoopData;
use near_async::test_loop::sender::TestLoopSender;
use near_chunks::adapter::ShardsManagerRequestFromClient;
use near_chunks::shards_manager_actor::ShardsManagerActor;
use near_epoch_manager::EpochManagerAdapter;
use near_network::types::NetworkRequests;
use near_primitives::sharding::{ChunkHash, ShardChunkHeader};
use near_primitives::types::{AccountId, BlockHeight, ShardId, ShardIndex};
use near_vm_runner::logic::ProtocolVersion;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

pub enum DropCondition {
    /// Whether test loop should drop all chunks validated by the given account.
    /// Works if number of nodes is significant enough (at least three?).
    ChunksValidatedBy(AccountId),
    /// Whether test loop should drop all endorsements from the given account.
    EndorsementsFrom(AccountId),
    /// Whether test loop should drop all chunks in the given range of heights
    /// relative to first block height where protocol version changes.
    ProtocolUpgradeChunkRange(ProtocolVersion, HashMap<ShardIndex, Range<i64>>),
    /// Specifies the chunks that should be produced by their appearance in the
    /// chain with respect to the start of an epoch. That is, a given chunk at height
    /// `height_created` for shard `shard_id` will be produced if
    /// self.0[`shard_id`][`height_created` - `epoch_start`] is true, or if
    /// `height_created` - `epoch_start` > self.0[`shard_id`].len()
    ChunksProducedByHeight(HashMap<ShardId, Vec<bool>>),
    /// Drops the broadcast of every block at a height in the set, through a network rule
    /// on every node. Peers can still fetch a dropped block by hash, as with
    /// `TestLoopNodeNetwork::drop_messages`.
    BlocksByHeight(HashSet<BlockHeight>),
    /// Drop every chunk of the given shards produced in any of the listed epoch
    /// heights. Unlike `ChunksProducedByHeight` (keyed on height-within-epoch),
    /// this is keyed on the absolute epoch height, so it silences a shard for
    /// whole specific epochs, including the first block of each such epoch.
    ChunksForShardsInEpochs { shards: HashSet<ShardId>, epoch_heights: HashSet<u64> },
    /// Drops every SPICE chunk endorsement whose sender is designated for the endorsed chunk,
    /// disabling the designated certification path so chunks can certify only via the all-stake
    /// fallback.
    DesignatedSpiceEndorsements,
    /// Drops every request for spice data, so a node can only get data that was pushed to
    /// it.
    SpiceDataRequests,
}

/// A drop condition added to the environment, with the handle over its rule on every account.
pub struct AddedDropCondition {
    pub condition: DropCondition,
    pub handle: RuleHandle,
    /// The accounts that have the condition's rule. Rules are keyed by account, so a
    /// restarted node keeps the rule and must not get it again.
    pub accounts: Mutex<HashSet<AccountId>>,
}

impl AddedDropCondition {
    pub fn new(condition: DropCondition) -> Self {
        Self { condition, handle: RuleHandle::default(), accounts: Default::default() }
    }

    /// Adds the condition's rule on `node`'s account, unless the account has it already.
    pub fn register(
        &self,
        node: &NodeExecutionData,
        test_loop_data: &mut TestLoopData,
        chunks_storage: Arc<Mutex<TestLoopChunksStorage>>,
        network_rules: &NetworkRules,
    ) {
        // Every entry of the account: the hook lives on the node's client, which a restart
        // replaces.
        #[cfg(feature = "test_features")]
        node.skip_dropped_chunks_in_blocks(test_loop_data, &self.condition);
        if !self.accounts.lock().insert(node.account_id.clone()) {
            return;
        }
        node.register_drop_condition(
            test_loop_data,
            chunks_storage,
            network_rules,
            &self.condition,
            &self.handle,
        );
    }
}

/// Stores all chunks ever observed on chain. Determines if a chunk can be
/// dropped within a test loop.
///
/// Needed to intercept network messages storing chunk hash only, while
/// interception requires more detailed information like shard id.
#[derive(Default)]
pub struct TestLoopChunksStorage {
    /// Mapping from chunk hashes to headers.
    storage: HashMap<ChunkHash, ShardChunkHeader>,
    /// Minimal chunk height ever observed.
    min_chunk_height: Option<BlockHeight>,
}

impl TestLoopChunksStorage {
    pub fn insert(&mut self, chunk_header: ShardChunkHeader) {
        let chunk_height = chunk_header.height_created();
        self.min_chunk_height = Some(
            self.min_chunk_height
                .map_or(chunk_height, |current_height| current_height.min(chunk_height)),
        );
        self.storage.insert(chunk_header.chunk_hash().clone(), chunk_header);
    }

    pub fn get(&self, chunk_hash: &ChunkHash) -> Option<&ShardChunkHeader> {
        self.storage.get(chunk_hash)
    }

    /// If chunk height is too low, don't drop chunk, allow the chain to warm
    /// up.
    pub fn can_drop_chunk(&self, chunk_header: &ShardChunkHeader) -> bool {
        self.min_chunk_height
            .is_some_and(|min_height| chunk_header.height_created() >= min_height + 3)
    }
}

/// Custom implementation of `Sender` for messages from `Client` to
/// `ShardsManagerActor` that allows to intercept all messages indicating
/// any chunk production and storing all chunks.
pub struct ClientToShardsManagerSender {
    pub sender: Arc<LateBoundSender<TestLoopSender<ShardsManagerActor>>>,
    /// Storage of chunks shared between all test loop nodes.
    pub chunks_storage: Arc<Mutex<TestLoopChunksStorage>>,
}

impl CanSend<ShardsManagerRequestFromClient> for ClientToShardsManagerSender {
    fn send(&self, message: ShardsManagerRequestFromClient) {
        // `DistributeEncodedChunk` indicates that a certain chunk was produced.
        if let ShardsManagerRequestFromClient::DistributeEncodedChunk { partial_chunk, .. } =
            &message
        {
            let mut chunks_storage = self.chunks_storage.lock();
            chunks_storage.insert(partial_chunk.cloned_header());
        }
        // After maybe storing the chunk, send the message as usual.
        self.sender.send(message);
    }
}

impl NodeExecutionData {
    /// Adds the rule of `drop_condition` on this node's account under `handle`. A restarted node keeps it.
    pub fn register_drop_condition(
        &self,
        test_loop_data: &TestLoopData,
        chunks_storage: Arc<Mutex<TestLoopChunksStorage>>,
        network_rules: &NetworkRules,
        drop_condition: &DropCondition,
        handle: &RuleHandle,
    ) {
        let client_actor = test_loop_data.get(&self.client_sender.actor_handle());
        let epoch_manager = client_actor.client.chain.epoch_manager.clone();
        let matches: Box<dyn Fn(&NetworkRequests) -> bool + Send + Sync> = match drop_condition {
            DropCondition::ChunksValidatedBy(account_id) => {
                let inner_epoch_manager = epoch_manager.clone();
                let account_id = account_id.clone();
                Box::new(chunk_endorsements_matcher(chunks_storage, epoch_manager, move |chunk| {
                    is_chunk_validated_by(inner_epoch_manager.as_ref(), chunk, account_id.clone())
                }))
            }
            DropCondition::EndorsementsFrom(account_id) => {
                Box::new(endorsements_from_matcher(account_id.clone()))
            }
            DropCondition::ProtocolUpgradeChunkRange(..)
            | DropCondition::ChunksProducedByHeight(_)
            | DropCondition::ChunksForShardsInEpochs { .. } => {
                let dropped = dropped_chunks(&epoch_manager, drop_condition)
                    .expect("the condition drops chunks");
                Box::new(chunk_endorsements_matcher(chunks_storage, epoch_manager, move |chunk| {
                    dropped(chunk)
                }))
            }
            DropCondition::BlocksByHeight(heights) => {
                Box::new(blocks_at_heights_matcher(heights.clone()))
            }
            DropCondition::DesignatedSpiceEndorsements => {
                Box::new(designated_spice_endorsement_matcher(epoch_manager))
            }
            DropCondition::SpiceDataRequests => Box::new(spice_data_request_matcher()),
        };
        network_rules.drop_messages_under(
            handle,
            &self.account_id,
            NetworkRequestsMatcher::new(matches),
        );
    }

    /// Under spice a block includes a chunk whatever its endorsements say, so block production
    /// leaves out the chunks `drop_condition` drops as well.
    #[cfg(feature = "test_features")]
    fn skip_dropped_chunks_in_blocks(
        &self,
        test_loop_data: &mut TestLoopData,
        drop_condition: &DropCondition,
    ) {
        if !cfg!(feature = "protocol_feature_spice") {
            return;
        }
        let client_actor = test_loop_data.get_mut(&self.client_sender.actor_handle());
        let epoch_manager = client_actor.client.chain.epoch_manager.clone();
        let Some(dropped) = dropped_chunks(&epoch_manager, drop_condition) else {
            return;
        };
        client_actor.client.chunk_inclusion_tracker.adv_skip_chunks =
            Some(Arc::new(move |chunk: &ShardChunkHeader| dropped(chunk.clone())));
    }
}

/// The chunks `drop_condition` drops, for the conditions that drop chunks.
fn dropped_chunks(
    epoch_manager: &Arc<dyn EpochManagerAdapter>,
    drop_condition: &DropCondition,
) -> Option<Arc<dyn Fn(ShardChunkHeader) -> bool + Send + Sync>> {
    let epoch_manager = epoch_manager.clone();
    match drop_condition {
        DropCondition::ProtocolUpgradeChunkRange(protocol_version, chunk_ranges) => {
            let protocol_version = *protocol_version;
            let chunk_ranges = chunk_ranges.clone();
            Some(Arc::new(move |chunk| {
                should_drop_chunk_for_protocol_upgrade(
                    epoch_manager.as_ref(),
                    chunk,
                    protocol_version,
                    chunk_ranges.clone(),
                )
            }))
        }
        DropCondition::ChunksProducedByHeight(chunks_produced) => {
            let chunks_produced = chunks_produced.clone();
            Some(Arc::new(move |chunk| {
                should_drop_chunk_by_height(epoch_manager.as_ref(), chunk, chunks_produced.clone())
            }))
        }
        DropCondition::ChunksForShardsInEpochs { shards, epoch_heights } => {
            let shards = shards.clone();
            let epoch_heights = epoch_heights.clone();
            Some(Arc::new(move |chunk| {
                if !shards.contains(&chunk.shard_id()) {
                    return false;
                }
                let epoch_height = epoch_manager
                    .get_epoch_height_from_prev_block(chunk.prev_block_hash())
                    .unwrap();
                epoch_heights.contains(&epoch_height)
            }))
        }
        _ => None,
    }
}

/// Checks whether chunk is validated by the given account.
fn is_chunk_validated_by(
    epoch_manager_adapter: &dyn EpochManagerAdapter,
    chunk: ShardChunkHeader,
    account_id: AccountId,
) -> bool {
    let prev_block_hash = chunk.prev_block_hash();
    let shard_id = chunk.shard_id();
    let height_created = chunk.height_created();
    let epoch_id = epoch_manager_adapter.get_epoch_id_from_prev_block(prev_block_hash).unwrap();

    let chunk_validators = epoch_manager_adapter
        .get_chunk_validator_assignments(&epoch_id, shard_id, height_created)
        .unwrap();
    return chunk_validators.contains(&account_id);
}

/// returns !chunks_produced[shard_id][height_created - epoch_start].
fn should_drop_chunk_by_height(
    epoch_manager_adapter: &dyn EpochManagerAdapter,
    chunk: ShardChunkHeader,
    chunks_produced: HashMap<ShardId, Vec<bool>>,
) -> bool {
    let prev_block_hash = chunk.prev_block_hash();
    let shard_id = chunk.shard_id();
    let height_created = chunk.height_created();

    let height_in_epoch =
        if epoch_manager_adapter.is_next_block_epoch_start(prev_block_hash).unwrap() {
            0
        } else {
            let epoch_start =
                epoch_manager_adapter.get_epoch_start_height(prev_block_hash).unwrap();
            height_created - epoch_start
        };
    let Some(chunks_produced) = chunks_produced.get(&shard_id) else {
        return false;
    };
    let Some(should_produce) = chunks_produced.get(height_in_epoch as usize) else {
        return false;
    };
    !*should_produce
}

/// Returns true if the chunk should be dropped based on the
/// `DropCondition::ProtocolUpgradeChunkRange`.
fn should_drop_chunk_for_protocol_upgrade(
    epoch_manager_adapter: &dyn EpochManagerAdapter,
    chunk: ShardChunkHeader,
    version_of_protocol_upgrade: ProtocolVersion,
    chunk_ranges: HashMap<ShardIndex, Range<i64>>,
) -> bool {
    let prev_block_hash = chunk.prev_block_hash();
    let shard_id = chunk.shard_id();
    let height_created = chunk.height_created();
    let epoch_id = epoch_manager_adapter.get_epoch_id_from_prev_block(prev_block_hash).unwrap();
    let shard_layout = epoch_manager_adapter.get_shard_layout(&epoch_id).unwrap();
    let shard_index = shard_layout.get_shard_index(shard_id).unwrap();
    // If there is no condition for the shard, all chunks
    // pass through.
    let Some(range) = chunk_ranges.get(&shard_index) else {
        return false;
    };

    let epoch_protocol_version =
        epoch_manager_adapter.get_epoch_protocol_version(&epoch_id).unwrap();
    // Drop condition for the first epoch with new protocol version.
    if epoch_protocol_version >= version_of_protocol_upgrade {
        let prev_epoch_id =
            epoch_manager_adapter.get_prev_epoch_id_from_prev_block(prev_block_hash).unwrap();
        let prev_epoch_protocol_version =
            epoch_manager_adapter.get_epoch_protocol_version(&prev_epoch_id).unwrap();
        // If this is not the first epoch with new protocol version,
        // all chunks go through.
        if prev_epoch_protocol_version >= version_of_protocol_upgrade {
            return false;
        }

        // Check the first block height in the epoch separately,
        // because the block itself is not created yet.
        // Its relative height is 0.
        if epoch_manager_adapter.is_next_block_epoch_start(prev_block_hash).unwrap() {
            return range.contains(&0);
        }

        // Otherwise we can get start height of the epoch by
        // the previous hash.
        let epoch_start_height =
            epoch_manager_adapter.get_epoch_start_height(&prev_block_hash).unwrap();
        range.contains(&(height_created as i64 - epoch_start_height as i64))
    } else if epoch_protocol_version < version_of_protocol_upgrade {
        // Drop condition for the last epoch with old protocol version.
        let maybe_upgrade_height = epoch_manager_adapter
            .get_estimated_protocol_upgrade_block_height(*prev_block_hash)
            .unwrap();

        // The protocol upgrade height is known if and only if
        // protocol upgrade happens in the next epoch.
        let Some(upgrade_height) = maybe_upgrade_height else {
            return false;
        };
        let next_epoch_id =
            epoch_manager_adapter.get_next_epoch_id_from_prev_block(prev_block_hash).unwrap();
        let next_epoch_protocol_version =
            epoch_manager_adapter.get_epoch_protocol_version(&next_epoch_id).unwrap();
        assert!(epoch_protocol_version < next_epoch_protocol_version);
        range.contains(&(height_created as i64 - upgrade_height as i64))
    } else {
        false
    }
}
