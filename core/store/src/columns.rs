use std::fmt;

/// This enum holds the information about the columns that we use within the
/// RocksDB storage.
///
/// You can think about our storage as 2-dimensional table (with key and column
/// as indexes/coordinates).
///
/// Note that the names of the variants in this enumeration correspond to the
/// name of the RocksDB column families.  As such, it is *not* safe to rename
/// a variant.
///
/// The only exception is adding an underscore at the beginning of the name to
/// indicate that the column has been deprecated.  Deprecated columns are not
/// used except for the database migration code which needs to deal with the
/// deprecation.  Make sure to add `#[strum(serialize = "OriginalName")]`
/// attribute in front of the variant when you deprecate a column.
#[derive(
    PartialEq, Copy, Clone, Debug, Hash, Eq, enum_map::Enum, strum::EnumIter, strum::IntoStaticStr,
)]
pub enum DBCol {
    /// Column to indicate which version of database this is.
    /// - *Rows*: single row `"VERSION"`
    /// - *Content type*: The version of the database (u32), serialized as JSON.
    DbVersion,
    /// Column that stores miscellaneous block-related cells.
    /// - *Rows*: multiple, for example `"GENESIS_JSON_HASH"`, `"HEAD_KEY"`, `"LATEST_KNOWN_KEY"` etc.
    /// - *Content type*: cell specific.
    BlockMisc,
    /// Column that stores Block content.
    /// - *Rows*: block hash (CryptoHash)
    /// - *Content type*: [near_primitives::block::Block]
    Block,
    /// Column that stores Block headers.
    /// - *Rows*: block hash (CryptoHash)
    /// - *Content type*: [near_primitives::block_header::BlockHeader]
    BlockHeader,
    /// Column that stores mapping from block height to block hash on the current canonical chain.
    /// (if you want to see all the blocks that we got for a given height, for example due to double signing etc,
    /// look at BlockPerHeight column).
    /// - *Rows*: height (u64)
    /// - *Content type*: block hash (CryptoHash)
    BlockHeight,
    /// Column that stores the Trie state.
    /// - *Rows*: trie_node_or_value_hash (CryptoHash)
    /// - *Content type*: Serialized RawTrieNodeWithSize or value ()
    State,
    /// Mapping from BlockChunk to ChunkExtra
    /// - *Rows*: BlockChunk (block_hash, shard_uid)
    /// - *Content type*: [near_primitives::types::chunk_extra::ChunkExtra]
    ChunkExtra,
    /// Deprecated.
    #[strum(serialize = "TransactionResult")]
    _TransactionResult,
    /// Mapping from Block + Shard to list of outgoing receipts.
    /// - *Rows*: block + shard
    /// - *Content type*: Vec of [near_primitives::receipt::Receipt]
    OutgoingReceipts,
    /// Mapping from Block + Shard to list of incoming receipt proofs.
    /// Each proof might prove multiple receipts.
    /// - *Rows*: (block, shard)
    /// - *Content type*: Vec of [near_primitives::sharding::ReceiptProof]
    IncomingReceipts,
    /// Deprecated.
    #[strum(serialize = "Peers")]
    _Peers,
    /// List of recent outbound TIER2 connections. We'll attempt to re-establish
    /// these connections after node restart or upon disconnection.
    /// - *Rows*: single row (empty row name)
    /// - *Content type*: Vec of `near_network::types::ConnectionInfo`
    RecentOutboundConnections,
    /// Mapping from EpochId to EpochInfo
    /// - *Rows*: EpochId (CryptoHash)
    /// - *Content type*: [near_primitives::epoch_info::EpochInfo]
    EpochInfo,
    /// Mapping from BlockHash to BlockInfo
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: [near_primitives::epoch_block_info::BlockInfo]
    BlockInfo,
    /// Mapping from ChunkHash to ShardChunk.
    /// - *Rows*: ChunkHash (CryptoHash)
    /// - *Content type*: [near_primitives::sharding::ShardChunk]
    Chunks,
    /// Storage for  PartialEncodedChunk.
    /// - *Rows*: ChunkHash (CryptoHash)
    /// - *Content type*: [near_primitives::sharding::PartialEncodedChunk]
    PartialChunks,
    /// Blocks for which chunks need to be applied after the state is downloaded for a particular epoch
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: Vec of BlockHash (CryptoHash)
    BlocksToCatchup,
    /// Blocks for which the state is being downloaded
    /// - *Rows*: First block of the epoch (CryptoHash)
    /// - *Content type*: StateSyncInfo
    StateDlInfos,
    /// Blocks that were ever challenged.
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: 'true' (bool)
    ChallengedBlocks,
    /// Contains all the Shard State Headers.
    /// - *Rows*: StateHeaderKey (ShardId || BlockHash)
    /// - *Content type*: ShardStateSyncResponseHeader
    StateHeaders,
    /// Contains all the invalid chunks (that we had trouble decoding or verifying).
    /// - *Rows*: ShardChunkHeader object
    /// - *Content type*: EncodedShardChunk
    InvalidChunks,
    // Deprecated.
    #[strum(serialize = "BlockExtra")]
    _BlockExtra,
    /// Store hash of all block per each height, to detect double signs.
    /// In most cases, it is better to get the value from BlockHeight column instead (which
    /// keeps the hash of the block from canonical chain)
    /// - *Rows*: int (height of the block)
    /// - *Content type*: Map: EpochId -> Set of BlockHash(CryptoHash)
    BlockPerHeight,
    /// Contains State parts that we've received.
    /// - *Rows*: StatePartKey (BlockHash || ShardId || StatePartIndex)
    /// - *Content type*: state part (bytes)
    StateParts,
    /// Contains information about which state parts we've applied.
    /// - *Rows*: StatePartKey (BlockHash || ShardId || StatePartIndex)
    /// - *Content type*: bool (just a marker that we've applied this part)
    StatePartsApplied,
    /// Contains mapping from epoch_id to epoch start (first block height of the epoch)
    /// - *Rows*: EpochId (CryptoHash)  -- TODO: where does the epoch_id come from? it looks like blockHash..
    /// - *Content type*: BlockHeight (int)
    EpochStart,
    /// Deprecated.
    #[strum(serialize = "AccountAnnouncements")]
    _AccountAnnouncements,
    /// Next block hashes in the sequence of the canonical chain blocks.
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: next block: BlockHash (CryptoHash)
    NextBlockHashes,
    /// `LightClientBlock`s corresponding to the last final block of each completed epoch.
    /// - *Rows*: EpochId (CryptoHash)
    /// - *Content type*: LightClientBlockView
    EpochLightClientBlocks,
    // Deprecated.
    #[strum(serialize = "ReceiptIdToShardId")]
    _ReceiptIdToShardId,
    // Deprecated.
    #[strum(serialize = "NextBlockWithNewChunk")]
    _NextBlockWithNewChunk,
    // Deprecated.
    #[strum(serialize = "LastBlockWithNewChunk")]
    _LastBlockWithNewChunk,
    /// Network storage:
    ///   When given edge is removed (or we didn't get any ping from it for a while), we remove it from our 'in memory'
    ///   view and persist into storage.
    ///
    ///   This is done, so that we prevent the attack, when someone tries to introduce the edge/peer again into the network,
    ///   but with the 'old' nonce.
    ///
    ///   When we write things to storage, we do it in groups (here they are called 'components') - this naming is a little bit
    ///   unfortunate, as the peers/edges that we persist don't need to be connected or form any other 'component' (in a graph theory sense).
    ///
    ///   Each such component gets a new identifier (here called 'nonce').
    ///
    ///   We store this info in the three columns below:
    ///     - LastComponentNonce: keeps info on what is the next identifier (nonce) that can be used.
    ///     - PeerComponent: keep information on mapping from the peer to the last component that it belonged to (so that if a new peer shows
    ///         up we know which 'component' to load)
    ///     - ComponentEdges: keep the info about the edges that were connecting these peers that were removed.
    ///
    /// Map each saved peer on disk with its component id (a.k.a. nonce).
    /// - *Rows*: peer_id
    /// - *Column type*:  (nonce) u64
    PeerComponent,
    /// Map component id  (a.k.a. nonce) with all edges in this component.
    /// These are all the edges that were purged and persisted to disk at the same time.
    /// - *Rows*: nonce
    /// - *Column type*: `Vec<near_network::routing::Edge>`
    ComponentEdges,
    /// Biggest component id (a.k.a nonce) used.
    /// - *Rows*: single row (empty row name)
    /// - *Column type*: (nonce) u64
    LastComponentNonce,
    /// Map of transactions
    /// - *Rows*: transaction hash
    /// - *Column type*: SignedTransaction
    Transactions,
    /// Deprecated.
    #[strum(serialize = "ChunkPerHeightShard")]
    _ChunkPerHeightShard,
    /// Changes to state (Trie) that we have recorded.
    /// - *Rows*: BlockHash || TrieKey (TrieKey is written via custom to_vec)
    /// - *Column type*: TrieKey, new value and reason for change (RawStateChangesWithTrieKey)
    StateChanges,
    /// Mapping from Block to its refcount (number of blocks that use this block as a parent). (Refcounts are used in handling chain forks).
    /// In following example:
    ///     1 -> 2 -> 3 -> 5
    ///           \ --> 4
    /// The block '2' will have a refcount equal to 2.
    ///
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Column type*: refcount (u64)
    BlockRefCount,
    /// Changes to Trie that we recorded during given block/shard processing.
    /// - *Rows*: BlockHash || ShardId
    /// - *Column type*: old root, new root, list of insertions, list of deletions (TrieChanges)
    TrieChanges,
    /// Mapping from a block hash to a merkle tree of block hashes that are in the chain before it.
    /// - *Rows*: BlockHash
    /// - *Column type*: PartialMerkleTree - MerklePath to the leaf + number of leaves in the whole tree.
    BlockMerkleTree,
    /// Mapping from height to the set of Chunk Hashes created at that height. Note: a chunk may be
    /// included in a block with `height >= chunk.height_created()`.
    /// - *Rows*: height (u64)
    /// - *Column type*: HashSet<ChunkHash (CryptoHash)>
    ChunkHashesByHeight,
    /// Mapping from block ordinal number (number of the block in the chain) to the BlockHash.
    /// Note: that it can be different than BlockHeight - if we have skipped some heights when creating the blocks.
    ///       for example in chain 1->3, the second block has height 3, but ordinal 2.
    /// - *Rows*: ordinal (u64)
    /// - *Column type*: BlockHash (CryptoHash)
    BlockOrdinal,
    /// Deprecated.
    #[strum(serialize = "GCCount")]
    _GCCount,
    /// All Outcome ids by block hash and shard id. For each shard it is ordered by execution order.
    /// - *Rows*: BlockShardId (BlockHash || ShardId) - 40 bytes
    /// - *Column type*: Vec <OutcomeId (CryptoHash)>
    OutcomeIds,
    /// Deprecated
    #[strum(serialize = "TransactionRefCount")]
    _TransactionRefCount,
    /// Heights of blocks that have been processed.
    /// - *Rows*: height (u64)
    /// - *Column type*: empty
    ProcessedBlockHeights,
    /// Mapping from receipt hash to Receipt.
    /// - *Rows*: receipt (CryptoHash)
    /// - *Column type*: Receipt
    Receipts,
    /// Precompiled machine code of the contract, used by StoreContractRuntimeCache.
    /// - *Rows*: ContractCacheKey or code hash (not sure)
    /// - *Column type*: near-vm-runner CacheRecord
    CachedContractCode,
    /// Epoch validator information used for rpc purposes.
    /// - *Rows*: epoch id (CryptoHash)
    /// - *Column type*: EpochSummary
    EpochValidatorInfo,
    /// Header Hashes indexed by Height.
    /// - *Rows*: height (u64)
    /// - *Column type*: Vec<HeaderHashes (CryptoHash)>
    HeaderHashesByHeight,
    /// State changes made by a chunk, used for resharding. Historically
    /// resharding was also called State Splitting since the name.
    /// TODO(resharding) rename to StateChangesForResharding if safe.
    /// - *Rows*: BlockShardId (BlockHash || ShardId) - 40 bytes
    /// - *Column type*: StateChangesForResharding
    StateChangesForSplitStates,
    /// Transaction or receipt outcome, by outcome ID (transaction or receipt hash) and block
    /// hash. Multiple outcomes may be stored for the same outcome ID in case of forks.
    /// *Rows*: OutcomeId (CryptoHash) || BlockHash (CryptoHash)
    /// *Column type*: ExecutionOutcomeWithProof
    TransactionResultForBlock,
    /// Flat state contents. Used to get `ValueRef` by trie key faster than doing a trie lookup.
    /// - *Rows*: `shard_uid` + trie key (Vec<u8>)
    /// - *Column type*: FlatStateValue
    FlatState,
    /// Changes for flat state delta. Stores how flat state should be updated for the given shard and block.
    /// - *Rows*: `KeyForFlatStateDelta { shard_uid, block_hash }`
    /// - *Column type*: `FlatStateChanges`
    FlatStateChanges,
    /// Metadata for flat state delta.
    /// - *Rows*: `KeyForFlatStateDelta { shard_uid, block_hash }`
    /// - *Column type*: `FlatStateDeltaMetadata`
    FlatStateDeltaMetadata,
    /// Flat storage status for the corresponding shard.
    /// - *Rows*: `shard_uid`
    /// - *Column type*: `FlatStorageStatus`
    FlatStorageStatus,
    /// Column to persist pieces of miscellaneous small data. Should only be used to store
    /// constant or small (for example per-shard) amount of data.
    /// - *Rows*: arbitrary string, see `crate::db::LATEST_WITNESSES_INFO` for example
    /// - *Column type*: arbitrary bytes
    Misc,
    /// Column to store data necessary to generate part of state witness
    /// corresponding to specific block and shard.
    /// - *Rows*: BlockShardId (BlockHash || ShardId) - 40 bytes
    /// - *Column type*: `StoredChunkStateTransitionData`
    StateTransitionData,
    /// Column to store the observed ChunkStateWitnesses.
    /// Contains both the witnesses generated by this node and the ones received from other nodes.
    /// Not necessary for stateless validation, but useful for debugging.
    /// - *Rows*: `LatestWitnessesKey`
    /// - *Column type*: `ChunkStateWitness`
    LatestChunkStateWitnesses,
    /// Each observed LatestChunkStateWitness gets an index, in increasing order.
    /// Witnesses with the lowest index are garbage collected first.
    /// u64 -> LatestWitnessesKey
    LatestWitnessesByIndex,
    /// Column to store invalid ChunkStateWitnesses received from other nodes.
    /// Not necessary for stateless validation, but useful for debugging.
    /// - *Rows*: `InvalidWitnessesKey`
    /// - *Column type*: `ChunkStateWitness`
    InvalidChunkStateWitnesses,
    /// Each observed InvalidChunkStateWitness gets an index, in increasing order.
    /// Witnesses with the lowest index are garbage collected first.
    /// u64 -> InvalidWitnessesKey
    InvalidWitnessesByIndex,
    /// A valid epoch sync proof that proves the transition from the genesis to some epoch,
    /// beyond which we keep all headers in this node. Nodes bootstrapped via Epoch Sync will
    /// have this column, which allows it to compute a more recent EpochSyncProof using block
    /// headers collected after the stored EpochSyncProof.
    /// - *Rows*: only one key with 0 bytes.
    /// - *Column type*: `EpochSyncProof`
    EpochSyncProof,
    /// Mapping of ShardUId to the ShardUId that should be used as the database key prefix for the State column.
    /// The mapped ShardUId value can be the parent shard after resharding, an ancestor shard after many resharding
    /// or just map shard to itself if there was no resharding or the mapping was removed after node stopped tracking the shard.
    /// - *Rows*: `ShardUId`
    /// - *Column type*: `ShardUId`
    StateShardUIdMapping,
    /// Stores a mapping from epoch IDs to the hash of the block that should be used as the "sync_hash" in state sync
    /// when syncing state to the current epoch after the StateSyncHashUpdate protocol feature is enabled.
    /// - *Rows*: `EpochId`
    /// - *Column type*: `CryptoHash`
    StateSyncHashes,
    /// Stores a mapping from a block's hash to a list (indexed by ShardIndex like a header's chunk_mask())
    /// of the number of new chunks up to that block after the first block in the epoch. Used in calculating
    /// the right "sync_hash" for state sync after the StateSyncHashUpdate protocol feature is enabled.
    /// - *Rows*: `CryptoHash`
    /// - *Column type*: `Vec<u8>`
    StateSyncNewChunks,
    /// Stores chunk application stats for every applied chunk.
    /// The stats can be read to analyze what happened during chunk application.
    /// - *Rows*: BlockShardId (BlockHash || ShardId) - 40 bytes
    /// - *Column type*: `ChunkApplyStats`
    ChunkApplyStats,
    /// Mapping from Block + Shard to list of processed receipt metadata.
    /// - *Rows*: block + shard
    /// - *Content type*: Vec of [near_primitives::receipt::ProcessedReceiptMetadata]
    ProcessedReceiptIds,
    /// Mapping from receipt hash to its origin information (parent receipt or originating transaction).
    /// Used to enable reverse lookups from receipt_id to the originating transaction hash.
    /// - *Rows*: receipt hash (CryptoHash)
    /// - *Content type*: [near_primitives::receipt::ReceiptToTxInfo]
    ReceiptToTx,
    /// Mapping from Block Hash + Target Shard Id + Source Shard Id to Receipt Proof.
    /// The receipts result from applying the chunk on the source shard of the corresponding block.
    /// The key includes the target shard first to enable prefix queries for retrieving all incoming
    /// receipts to the given shard.
    /// - *Rows*: (BlockHash || ShardId || ShardId)
    /// - *Content type*: `near_primitives::sharding::ReceiptProof`
    #[cfg(feature = "protocol_feature_spice")]
    ReceiptProofs,
    /// Stores witnesses produced by the SPICE executor.
    /// - *Rows*: (BlockHash || ShardId)
    /// - *Content type*: [near_primitives::spice::state_witness::SpiceChunkStateWitness]
    #[cfg(feature = "protocol_feature_spice")]
    Witnesses,
    /// All known processed next block hashes regardless of canonical chain.
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: next block: Vec<BlockHash (CryptoHash)>
    #[cfg(feature = "protocol_feature_spice")]
    AllNextBlockHashes,
    /// For spice contains execution results endorsements.
    /// - *Rows*: SpiceEndorsementKey (BlockHash || ShardId || AccountId)
    /// - *Content type*: [near_primitives::spice::chunk_endorsement::SpiceStoredVerifiedEndorsement]
    #[cfg(feature = "protocol_feature_spice")]
    Endorsements,
    /// For spice contains execution results of applying the chunk.
    /// Should only contain endorsed execution results.
    /// - *Rows*: (BlockHash || ShardId)
    /// - *Content type*: ([near_primitives::types::ChunkExecutionResult])
    #[cfg(feature = "protocol_feature_spice")]
    ExecutionResults,
    /// For each spice execution result endorsement contains corresponding execution result.
    /// May contain both certified and uncertified execution results.
    /// - *Rows*: ([near_primitives::types::ChunkExecutionResultHash])
    /// - *Content type*: ([near_primitives::types::ChunkExecutionResult])
    #[cfg(feature = "protocol_feature_spice")]
    UncertifiedExecutionResults,
    /// For spice contains uncertified chunks for this block and all it's ancestry.
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: Vec<[near_primitives::types::SpiceUncertifiedChunkInfo]>
    #[cfg(feature = "protocol_feature_spice")]
    UncertifiedChunks,
    /// For spice, the running per-epoch accumulated chunk endorsement stats as
    /// of this block, indexed by the current epoch's validator id. Reset at
    /// each epoch boundary. The epoch's last block snapshots this into its
    /// header for reward and kickout.
    /// - *Rows*: BlockHash (CryptoHash)
    /// - *Content type*: Vec<[near_primitives::types::SpiceChunkEndorsementStats]>
    // TODO(spice): each block's value is derived from its parent's, so this must
    // be seeded at the state-sync boundary block (same as UncertifiedChunks) once
    // spice state sync exists, otherwise the first post-sync block can't compute it.
    #[cfg(feature = "protocol_feature_spice")]
    SpiceEndorsementStats,
    /// Stores contract accesses (code hashes) per SPICE chunk.
    /// Used to validate the contract code requests and accompany the witness in the catch-up
    /// dataflow. Written atomically together with the witness.
    /// - *Rows*: (BlockHash || ShardId)
    /// - *Content type*: `Vec<CodeHash>`
    #[cfg(feature = "protocol_feature_spice")]
    ContractAccesses,
    /// For spice, the block that certified a chunk's execution result. Written
    /// once, when the certifying block becomes final.
    /// - *Rows*: SpiceChunkId (BlockHash || ShardId)
    /// - *Content type*: [near_primitives::hash::CryptoHash] (certifying block hash)
    #[cfg(feature = "protocol_feature_spice")]
    ChunkCertifyingBlock,
    /// For spice, chunks that failed to decode or verify. Unlike [`DBCol::InvalidChunks`], the
    /// height prefix lets garbage collection reach these rows: an invalid chunk gets no
    /// [`DBCol::Chunks`] row, so [`DBCol::ChunkHashesByHeight`] does not list it.
    /// - *Rows*: BlockHeight || ChunkHash (height_created, chunk_hash)
    /// - *Content type*: [near_primitives::sharding::EncodedShardChunk]
    #[cfg(feature = "protocol_feature_spice")]
    SpiceInvalidChunks,
    /// For spice, the ids of the incoming receipts a chunk processed. The chunk saved their bodies
    /// in [`DBCol::Receipts`]; garbage collection reads this row to remove them.
    /// - *Rows*: (BlockHash || ShardId)
    /// - *Content type*: `Vec<CryptoHash>`
    #[cfg(feature = "protocol_feature_spice")]
    SpiceIncomingReceiptIds,
    /// Pre-computed chunk producer for the chunk anchored at the given block (its
    /// grandparent), sampled at height `anchor.height+2` in the anchor's own epoch.
    /// The column family exists on every build, but rows are only populated (during
    /// header sync and block processing) once the `EarlyKickout` protocol feature is
    /// active. Authoritative source for historical chunk producer lookups.
    /// - *Rows*: BlockHash || ShardId (anchor_block_hash, shard_id) — 40 bytes
    /// - *Content type*: [near_primitives::types::validator_stake::ValidatorStake]
    ChunkProducers,
    /// The hash of the external call a copy ran, by the copy's unique id and the block that
    /// includes it, keyed like [`DBCol::TransactionResultForBlock`].
    /// - *Rows*: OutcomeId (CryptoHash) || BlockHash (CryptoHash)
    /// - *Content type*: [near_primitives::hash::CryptoHash], a key of [`DBCol::Transactions`]
    ExternalCallTransactions,
    /// Epoch statistics up to and including the given block: the parent's row plus this
    /// block, or this block alone at an epoch start. Written together with the block's
    /// `BlockInfo`.
    /// - *Rows*: BlockHash
    /// - *Content type*: `near_epoch_manager::aggregated_epoch_stats::AggregatedEpochStats`
    AggregatedEpochStats,
}

/// Defines different logical parts of a db key.
/// To access a column you can use a concatenation of several key types.
/// This is needed to define DBCol::key_type.
/// Update this enum and DBCol::key_type accordingly when creating a new column.
/// Currently only used in cold storage continuous migration.
#[derive(PartialEq, Copy, Clone, Debug, Hash, Eq, strum::EnumIter)]
pub enum DBKeyType {
    /// Empty row name. Used in DBCol::LastComponentNonce and DBCol::RecentOutboundConnections
    Empty,
    /// Set of predetermined strings. Used, for example, in DBCol::BlockMisc
    StringLiteral,
    BlockHash,
    /// Hash of the previous block. Logically different from BlockHash. Used for DBCol::NextBlockHashes.
    PreviousBlockHash,
    BlockHeight,
    BlockOrdinal,
    ShardId,
    ShardUId,
    ChunkHash,
    EpochId,
    Nonce,
    PeerId,
    AccountId,
    TrieNodeOrValueHash,
    TrieKey,
    ReceiptHash,
    TransactionHash,
    OutcomeId,
    ContractCacheKey,
    PartId,
    ColumnId,
    LatestWitnessesKey,
    LatestWitnessIndex,
    InvalidWitnessesKey,
    InvalidWitnessIndex,
    SpiceEndorsementKey,
    ChunkExecutionResultHash,
}

/// Garbage-collection policy of a column.
#[derive(PartialEq, Eq, Copy, Clone, Debug)]
pub enum GcPolicy {
    /// Deletes the key.
    Delete,
    /// Decrements the key's refcount.
    DecrementRefcount,
    /// Never collected; kept for the node's lifetime as canonical chain data.
    Permanent,
    /// Neither generically collected nor permanent: either collected through a
    /// dedicated path (e.g. state, flat storage), or node-local / operational /
    /// legacy data (networking, caches, deprecated).
    Other,
}

impl DBCol {
    /// Whether data in this column is effectively immutable.
    ///
    /// Data in such columns is never overwritten, though it can be deleted by gc
    /// eventually. Specifically, for a given key:
    ///
    /// * It's OK to insert a new value.
    /// * It's also OK to insert a value which is equal to the one already
    ///   stored.
    /// * Inserting a different value would crash the node in debug, but not in
    ///   release.
    /// * GC (and only GC) is allowed to remove any value.
    ///
    /// In some sense, insert-only column acts as an rc-column, where rc is
    /// always one.
    pub const fn is_insert_only(&self) -> bool {
        match self {
            DBCol::Block
            | DBCol::BlockHeader
            | DBCol::BlockInfo
            | DBCol::Chunks
            | DBCol::InvalidChunks
            | DBCol::PartialChunks
            | DBCol::TransactionResultForBlock
            | DBCol::ExternalCallTransactions
            | DBCol::ReceiptToTx => true,
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::UncertifiedChunks
            | DBCol::ExecutionResults
            | DBCol::UncertifiedExecutionResults
            | DBCol::SpiceEndorsementStats
            | DBCol::SpiceInvalidChunks
            | DBCol::ChunkCertifyingBlock => true,
            DBCol::ChunkProducers => true,
            _ => false,
        }
    }

    /// Whether this column is reference-counted.
    ///
    /// A reference-counted column is one where we store additional 8-byte value
    /// at the end of the payload with the current reference counter value.  For
    /// such columns you must not use `set`, `set_ser` or `delete` operations,
    /// but 'increment_refcount' and `decrement_refcount` instead.
    ///
    /// Under the hood, we’re using custom merge operator (see
    /// [`crate::db::RocksDB::refcount_merge`]) to properly ‘join’ the
    /// refcounted cells.  This means that the 'value' for a given key must
    /// never change.  The exception is `Receipts`, where the keys are chosen
    /// by chunk producers and the first value is kept.
    ///
    /// Example:
    ///
    /// ```ignore
    /// increment_refcount("foo", "bar");
    /// // good - after this call, the RC will be equal to 3.
    /// increment_refcount_by("foo", "bar", 2);
    /// // bad - the value is still 'bar'.
    /// increment_refcount("foo", "baz");
    /// // ok - the value will be removed now. (as rc == 0)
    /// decrement_refcount_by("foo", "", 3)
    /// ```
    ///
    /// Quick note on negative refcounts: if we have a key that ends up having
    /// a negative refcount, we have to store this value (negative ref) in the
    /// database.
    ///
    /// Example:
    ///
    /// ```ignore
    /// increment_refcount("a", "b");
    /// decrement_refcount_by("a", 3);
    /// // Now we have the entry in the database with key "a", empty payload and
    /// // refcount value of -2,
    /// ```
    pub const fn is_rc(&self) -> bool {
        match self {
            DBCol::State | DBCol::Transactions | DBCol::Receipts | DBCol::_ReceiptIdToShardId => {
                true
            }
            _ => false,
        }
    }

    /// Whether this column should be copied to the cold storage.
    ///
    /// This doesn't include DbVersion and BlockMisc columns which are present
    /// in the cold database but rather than being copied from hot database are
    /// maintained separately.
    pub const fn is_cold(&self) -> bool {
        // Explicitly list all columns so that if new one is added it'll need to
        // be added here as well.
        match self {
            // DBVersion and BlockMisc are maintained separately in the cold
            // storage, they should not be copied from hot.
            DBCol::DbVersion | DBCol::BlockMisc => false,
            // Most of the GC-ed columns should be copied to the cold storage.
            DBCol::Block
            | DBCol::BlockInfo
            // TODO can be reconstruction from BlockHeight instead of saving to cold storage.
            | DBCol::BlockPerHeight
            | DBCol::ChunkExtra
            // TODO can be changed to reconstruction from Block instead of saving to cold storage.
            | DBCol::ChunkHashesByHeight
            | DBCol::Chunks
            | DBCol::IncomingReceipts
            | DBCol::NextBlockHashes
            | DBCol::OutcomeIds
            | DBCol::OutgoingReceipts
            | DBCol::Receipts
            | DBCol::State
            | DBCol::StateChanges
            // TODO StateChangesForSplitStates is not GC-ed, why is it here?
            | DBCol::StateChangesForSplitStates
            | DBCol::StateHeaders
            | DBCol::TransactionResultForBlock
            | DBCol::ExternalCallTransactions
            | DBCol::Transactions
            | DBCol::StateShardUIdMapping
            | DBCol::ChunkApplyStats
            | DBCol::ReceiptToTx => true,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::ReceiptProofs => true,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::Witnesses => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::AllNextBlockHashes => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::Endorsements => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::ExecutionResults => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::UncertifiedExecutionResults => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::UncertifiedChunks => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::SpiceEndorsementStats => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::ContractAccesses => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::ChunkCertifyingBlock => false,
            #[cfg(feature = "protocol_feature_spice")]
            | DBCol::SpiceInvalidChunks => true,
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::SpiceIncomingReceiptIds => false,
            // TODO
            DBCol::ChallengedBlocks => false,
            DBCol::Misc => false,
            // BlockToCatchup is only needed while syncing and it is not immutable.
            DBCol::BlocksToCatchup => false,
            // BlockRefCount is only needed when handling forks and it is not immutable.
            DBCol::BlockRefCount => false,
            // InvalidChunks is only needed at head when accepting new chunks.
            DBCol::InvalidChunks => false,
            // StateParts, StatePartsApplied is only needed while syncing.
            DBCol::StateParts | DBCol::StatePartsApplied => false,
            // TrieChanges is only needed for GC.
            DBCol::TrieChanges => false,
            // StateDlInfos is only needed when syncing and it is not immutable.
            DBCol::StateDlInfos => false,
            // TODO
            DBCol::ProcessedBlockHeights => false,
            // HeaderHashesByHeight is only needed for GC.
            DBCol::HeaderHashesByHeight => false,
            // StateTransitionData is only needed to produce ChunkStateWitness
            DBCol::StateTransitionData => false,
            // LatestChunkStateWitnesses stores the last N observed witnesses, used only for debugging.
            DBCol::LatestChunkStateWitnesses => false,
            DBCol::LatestWitnessesByIndex => false,
            // InvalidChunkStateWitnesses stores the last N observed invalid witnesses, used only for debugging.
            DBCol::InvalidChunkStateWitnesses => false,
            DBCol::InvalidWitnessesByIndex => false,
            // Deprecated.
            DBCol::_ReceiptIdToShardId => false,
            // This can be re-constructed from the Chunks column, so no need to store in Cold DB.
            DBCol::PartialChunks => false,
            // Only needed to properly GC Receipts column.
            // TODO(#15465): the indexer reads this column too, so a split-storage
            // archival node loses it to gc and cannot serve it past the horizon.
            DBCol::ProcessedReceiptIds => false,
            DBCol::BlockHeader => true,

            // Columns that are not GC-ed need not be copied to the cold storage.
            DBCol::_BlockExtra
            | DBCol::_GCCount
            | DBCol::BlockHeight
            | DBCol::_Peers
            | DBCol::RecentOutboundConnections
            | DBCol::BlockMerkleTree
            | DBCol::_AccountAnnouncements
            | DBCol::EpochLightClientBlocks
            | DBCol::PeerComponent
            | DBCol::LastComponentNonce
            | DBCol::ComponentEdges
            | DBCol::EpochInfo
            | DBCol::EpochStart
            | DBCol::EpochValidatorInfo
            | DBCol::BlockOrdinal
            | DBCol::_ChunkPerHeightShard
            | DBCol::_NextBlockWithNewChunk
            | DBCol::_LastBlockWithNewChunk
            | DBCol::_TransactionRefCount
            | DBCol::_TransactionResult
            | DBCol::CachedContractCode
            | DBCol::FlatState
            | DBCol::FlatStateChanges
            | DBCol::FlatStateDeltaMetadata
            | DBCol::FlatStorageStatus
            | DBCol::EpochSyncProof
            | DBCol::StateSyncHashes
            | DBCol::StateSyncNewChunks
            => false,
            // Read only near the head; the epoch's summary is stored in EpochValidatorInfo.
            DBCol::AggregatedEpochStats => false,
            DBCol::ChunkProducers => true,
        }
    }

    /// This column's garbage-collection policy.
    pub const fn gc_policy(&self) -> GcPolicy {
        match self {
            DBCol::Block
            | DBCol::BlockHeader
            | DBCol::BlockInfo
            | DBCol::BlockRefCount
            | DBCol::BlocksToCatchup
            | DBCol::ChallengedBlocks
            | DBCol::ChunkApplyStats
            | DBCol::ChunkExtra
            | DBCol::ChunkHashesByHeight
            | DBCol::Chunks
            | DBCol::HeaderHashesByHeight
            | DBCol::IncomingReceipts
            | DBCol::InvalidChunks
            | DBCol::InvalidChunkStateWitnesses
            | DBCol::InvalidWitnessesByIndex
            | DBCol::LatestChunkStateWitnesses
            | DBCol::LatestWitnessesByIndex
            | DBCol::NextBlockHashes
            | DBCol::OutcomeIds
            | DBCol::PartialChunks
            | DBCol::ProcessedBlockHeights
            | DBCol::ProcessedReceiptIds
            | DBCol::ReceiptToTx
            | DBCol::StateChanges
            | DBCol::StateDlInfos
            | DBCol::StateHeaders
            | DBCol::StateParts
            | DBCol::StatePartsApplied
            | DBCol::StateSyncNewChunks
            | DBCol::StateTransitionData
            | DBCol::TransactionResultForBlock
            | DBCol::ExternalCallTransactions
            | DBCol::TrieChanges => GcPolicy::Delete,
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::AllNextBlockHashes
            | DBCol::ChunkCertifyingBlock
            | DBCol::ContractAccesses
            | DBCol::Endorsements
            | DBCol::ExecutionResults
            | DBCol::ReceiptProofs
            | DBCol::SpiceEndorsementStats
            | DBCol::UncertifiedChunks
            | DBCol::SpiceInvalidChunks
            | DBCol::SpiceIncomingReceiptIds
            | DBCol::UncertifiedExecutionResults
            | DBCol::Witnesses => GcPolicy::Delete,

            DBCol::Receipts | DBCol::Transactions => GcPolicy::DecrementRefcount,

            DBCol::BlockHeight  // block sync needs it + genesis should be accessible
            | DBCol::BlockMerkleTree
            | DBCol::BlockOrdinal
            // https://github.com/nearprotocol/nearcore/pull/2952
            | DBCol::EpochInfo
            | DBCol::EpochLightClientBlocks
            | DBCol::EpochStart
            | DBCol::EpochSyncProof
            | DBCol::EpochValidatorInfo => GcPolicy::Permanent,

            DBCol::_AccountAnnouncements
            | DBCol::_BlockExtra
            | DBCol::BlockMisc
            | DBCol::BlockPerHeight  // gc_col_block_per_height
            | DBCol::CachedContractCode
            | DBCol::_ChunkPerHeightShard
            | DBCol::ComponentEdges
            | DBCol::DbVersion
            | DBCol::FlatState
            | DBCol::FlatStateChanges
            | DBCol::FlatStateDeltaMetadata
            | DBCol::FlatStorageStatus
            | DBCol::_GCCount
            | DBCol::_LastBlockWithNewChunk
            | DBCol::LastComponentNonce
            | DBCol::Misc
            | DBCol::_NextBlockWithNewChunk
            | DBCol::OutgoingReceipts  // gc_outgoing_receipts
            | DBCol::PeerComponent
            | DBCol::_Peers
            | DBCol::_ReceiptIdToShardId
            | DBCol::RecentOutboundConnections
            | DBCol::State
            | DBCol::StateChangesForSplitStates
            | DBCol::StateShardUIdMapping
            // Unneeded keys are removed as new ones are added.
            | DBCol::StateSyncHashes
            | DBCol::_TransactionRefCount
            | DBCol::_TransactionResult => GcPolicy::Other,
            // GC'd with the anchor block/header it belongs to: a row for anchor A is dropped
            // once A falls below the GC boundary, far below the near-head consensus read
            // horizon (a chunk's grandparent anchor is head-2), so no live read is lost.
            DBCol::ChunkProducers => GcPolicy::Delete,
            DBCol::AggregatedEpochStats => GcPolicy::Delete,
        }
    }

    /// Whether this column exists in cold storage.
    pub(crate) const fn is_in_colddb(&self) -> bool {
        matches!(*self, DBCol::DbVersion | DBCol::BlockMisc) || self.is_cold()
    }

    /// Vector of DBKeyType s concatenation of which results in key for the column.
    pub fn key_type(&self) -> &'static [DBKeyType] {
        match self {
            DBCol::DbVersion => &[DBKeyType::StringLiteral],
            DBCol::BlockMisc => &[DBKeyType::StringLiteral],
            DBCol::Misc => &[DBKeyType::StringLiteral],
            DBCol::Block => &[DBKeyType::BlockHash],
            DBCol::BlockHeader => &[DBKeyType::BlockHash],
            DBCol::BlockHeight => &[DBKeyType::BlockHeight],
            DBCol::State => &[DBKeyType::ShardUId, DBKeyType::TrieNodeOrValueHash],
            DBCol::ChunkExtra => &[DBKeyType::BlockHash, DBKeyType::ShardUId],
            DBCol::_TransactionResult => &[DBKeyType::OutcomeId],
            DBCol::OutgoingReceipts => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::IncomingReceipts => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::_Peers => &[DBKeyType::PeerId],
            DBCol::RecentOutboundConnections => &[DBKeyType::Empty],
            DBCol::EpochInfo => &[DBKeyType::EpochId],
            DBCol::BlockInfo => &[DBKeyType::BlockHash],
            DBCol::Chunks => &[DBKeyType::ChunkHash],
            DBCol::PartialChunks => &[DBKeyType::ChunkHash],
            DBCol::BlocksToCatchup => &[DBKeyType::BlockHash],
            DBCol::StateDlInfos => &[DBKeyType::BlockHash],
            DBCol::ChallengedBlocks => &[DBKeyType::BlockHash],
            DBCol::StateHeaders => &[DBKeyType::ShardId, DBKeyType::BlockHash],
            DBCol::InvalidChunks => &[DBKeyType::ChunkHash],
            DBCol::_BlockExtra => &[DBKeyType::BlockHash],
            DBCol::BlockPerHeight => &[DBKeyType::BlockHeight],
            DBCol::StateParts | DBCol::StatePartsApplied => {
                &[DBKeyType::BlockHash, DBKeyType::ShardId, DBKeyType::PartId]
            }
            DBCol::EpochStart => &[DBKeyType::EpochId],
            DBCol::_AccountAnnouncements => &[DBKeyType::AccountId],
            DBCol::NextBlockHashes => &[DBKeyType::PreviousBlockHash],
            DBCol::EpochLightClientBlocks => &[DBKeyType::EpochId],
            DBCol::_ReceiptIdToShardId => &[DBKeyType::ReceiptHash],
            DBCol::_NextBlockWithNewChunk => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::_LastBlockWithNewChunk => &[DBKeyType::ShardId],
            DBCol::PeerComponent => &[DBKeyType::PeerId],
            DBCol::ComponentEdges => &[DBKeyType::Nonce],
            DBCol::LastComponentNonce => &[DBKeyType::Empty],
            DBCol::Transactions => &[DBKeyType::TransactionHash],
            DBCol::_ChunkPerHeightShard => &[DBKeyType::BlockHeight, DBKeyType::ShardId],
            DBCol::StateChanges => &[DBKeyType::BlockHash, DBKeyType::TrieKey],
            DBCol::BlockRefCount => &[DBKeyType::BlockHash],
            DBCol::TrieChanges => &[DBKeyType::BlockHash, DBKeyType::ShardUId],
            DBCol::BlockMerkleTree => &[DBKeyType::BlockHash],
            DBCol::ChunkHashesByHeight => &[DBKeyType::BlockHeight],
            DBCol::BlockOrdinal => &[DBKeyType::BlockOrdinal],
            DBCol::_GCCount => &[DBKeyType::ColumnId],
            DBCol::OutcomeIds => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::_TransactionRefCount => &[DBKeyType::TransactionHash],
            DBCol::ProcessedBlockHeights => &[DBKeyType::BlockHeight],
            DBCol::Receipts => &[DBKeyType::ReceiptHash],
            DBCol::CachedContractCode => &[DBKeyType::ContractCacheKey],
            DBCol::EpochValidatorInfo => &[DBKeyType::EpochId],
            DBCol::HeaderHashesByHeight => &[DBKeyType::BlockHeight],
            DBCol::StateChangesForSplitStates => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::TransactionResultForBlock | DBCol::ExternalCallTransactions => {
                &[DBKeyType::OutcomeId, DBKeyType::BlockHash]
            }
            DBCol::FlatState => &[DBKeyType::ShardUId, DBKeyType::TrieKey],
            DBCol::FlatStateChanges => &[DBKeyType::ShardUId, DBKeyType::BlockHash],
            DBCol::FlatStateDeltaMetadata => &[DBKeyType::ShardUId, DBKeyType::BlockHash],
            DBCol::FlatStorageStatus => &[DBKeyType::ShardUId],
            DBCol::StateTransitionData => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::LatestChunkStateWitnesses => &[DBKeyType::LatestWitnessesKey],
            DBCol::LatestWitnessesByIndex => &[DBKeyType::LatestWitnessIndex],
            DBCol::InvalidChunkStateWitnesses => &[DBKeyType::InvalidWitnessesKey],
            DBCol::InvalidWitnessesByIndex => &[DBKeyType::InvalidWitnessIndex],
            DBCol::EpochSyncProof => &[DBKeyType::StringLiteral],
            DBCol::StateShardUIdMapping => &[DBKeyType::ShardUId],
            DBCol::StateSyncHashes => &[DBKeyType::EpochId],
            DBCol::StateSyncNewChunks => &[DBKeyType::BlockHash],
            DBCol::ChunkApplyStats => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::ProcessedReceiptIds => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::ReceiptToTx => &[DBKeyType::ReceiptHash],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::ReceiptProofs => &[DBKeyType::BlockHash, DBKeyType::ShardId, DBKeyType::ShardId],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::Witnesses => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::AllNextBlockHashes => &[DBKeyType::BlockHash],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::Endorsements => &[DBKeyType::SpiceEndorsementKey],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::ExecutionResults => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::UncertifiedExecutionResults => &[DBKeyType::ChunkExecutionResultHash],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::UncertifiedChunks => &[DBKeyType::BlockHash],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::SpiceEndorsementStats => &[DBKeyType::BlockHash],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::ContractAccesses => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::ChunkCertifyingBlock => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::SpiceInvalidChunks => &[DBKeyType::BlockHeight, DBKeyType::ChunkHash],
            #[cfg(feature = "protocol_feature_spice")]
            DBCol::SpiceIncomingReceiptIds => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::ChunkProducers => &[DBKeyType::BlockHash, DBKeyType::ShardId],
            DBCol::AggregatedEpochStats => &[DBKeyType::BlockHash],
        }
    }

    pub fn spice_incoming_receipt_ids() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::SpiceIncomingReceiptIds;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn spice_invalid_chunks() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::SpiceInvalidChunks;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn witnesses() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::Witnesses;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn receipt_proofs() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::ReceiptProofs;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn all_next_block_hashes() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::AllNextBlockHashes;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn endorsements() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::Endorsements;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn execution_results() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::ExecutionResults;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn uncertified_execution_results() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::UncertifiedExecutionResults;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn uncertified_chunks() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::UncertifiedChunks;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn spice_endorsement_stats() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::SpiceEndorsementStats;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn contract_accesses() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::ContractAccesses;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }

    pub fn chunk_certifying_block() -> DBCol {
        #[cfg(feature = "protocol_feature_spice")]
        return DBCol::ChunkCertifyingBlock;
        #[cfg(not(feature = "protocol_feature_spice"))]
        panic!("Expected protocol_feature_spice to be enabled")
    }
}

impl fmt::Display for DBCol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strum::IntoEnumIterator;

    #[test]
    fn column_props_sanity() {
        for col in DBCol::iter() {
            // Check that rc and write_once are mutually exclusive.
            assert!((col.is_rc() as u32) + (col.is_insert_only() as u32) <= 1, "{col}")
        }
    }

    // In split storage archival nodes some columns are handled separately:
    // - State column uses TrieNodeOrValueHash key type
    // - StateChanges is the only cold column using TrieKey key type
    // This test asserts these key types are only used in their respective columns.
    #[test]
    fn key_type_split_storage_sanity() {
        for col in DBCol::iter() {
            if col == DBCol::State {
                continue;
            }
            let key_types = col.key_type();
            for key_type in key_types {
                assert_ne!(key_type, &DBKeyType::TrieNodeOrValueHash);
            }
        }
        for col in DBCol::iter() {
            if col == DBCol::StateChanges || !col.is_cold() {
                continue;
            }
            let key_types = col.key_type();
            for key_type in key_types {
                assert_ne!(key_type, &DBKeyType::TrieKey);
            }
        }
    }
}
