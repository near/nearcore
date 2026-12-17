use crate::adapter::StoreUpdateAdapter;
use crate::adapter::trie_store::get_shard_uid_mapping;
use crate::columns::DBKeyType;
use crate::db::{COLD_HEAD_KEY, ColdDB, HEAD_KEY};
use crate::{DBCol, DBTransaction, Database, Store, TrieChanges, metrics};
use borsh::BorshDeserialize;
use near_primitives::block::{Block, BlockHeader, Tip};
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::ProcessedReceiptMetadata;
use near_primitives::shard_layout::{ShardLayout, ShardUId};
use near_primitives::sharding::ShardChunk;
use near_primitives::types::{BlockHeight, ShardId};
use rayon::prelude::{IntoParallelIterator, ParallelIterator};
use std::collections::{HashMap, HashSet};
use std::io;
use strum::IntoEnumIterator;

type StoreKey = Vec<u8>;
type StoreValue = Option<Vec<u8>>;

/// This trait is used on top of Store to calculate cold loop specific metrics,
/// and implement conversion to errors for absent data.
pub trait ColdMigrationStore {
    fn get_for_cold(&self, column: DBCol, key: &[u8]) -> StoreValue;

    fn get_ser_for_cold<T: BorshDeserialize>(
        &self,
        column: DBCol,
        key: &[u8],
    ) -> io::Result<Option<T>>;

    fn get_or_err_for_cold(&self, column: DBCol, key: &[u8]) -> io::Result<Vec<u8>>;

    fn get_ser_or_err_for_cold<T: BorshDeserialize>(
        &self,
        column: DBCol,
        key: &[u8],
    ) -> io::Result<T>;
}

/// Updates provided cold database from provided hot store with information about block at `height`.
/// Block at `height` has to be final and present in `hot_store`.
///
/// First, we read from hot store information necessary
/// to determine all the keys that need to be updated in cold db.
/// Then we write updates to cold db column by column.
///
/// This approach is used, because a key for db often combines several parts,
/// and many of those parts are reused across several cold columns (block hash, shard id, chunk hash, tx hash, ...).
/// Rather than manually combining those parts in the right order for every cold column,
/// we define `DBCol::key_type` to determine how a key for the column is formed,
/// `get_keys_from_store` to determine all possible keys only for needed key parts,
/// and `combine_keys` to generated all possible whole keys for the column based on order of those parts.
///
/// To add a new column to cold storage, we need to
/// 1. add it to `DBCol::is_cold` list
/// 2. define `DBCol::key_type` for it (if it isn't already defined)
/// 3. add new clause in `get_keys_from_store` for new key types used for this column (if there are any)
/// The `get_keys_from_store` path derives the `ShardId` component from the copied block's own
/// epoch layout. If a column may hold rows keyed by a different layout (e.g. `ChunkProducers`
/// in DBs written before the own-epoch row writer, where reshard-boundary rows use the next
/// epoch's layout), that derivation misses those rows. Copy such a column by prefix-scanning
/// the block hash instead (see `maybe_copy_chunk_producers` and
/// `copy_state_changes_from_store`).
/// When `resharding_block_hash` is `Some`, it indicates a resharding boundary:
/// the shard UID mapping is updated for cold store and the TrieChanges from
/// the resharding block (previous block) are also copied.
pub fn update_cold_db(
    cold_db: &ColdDB,
    hot_store: &Store,
    shard_layout: &ShardLayout,
    tracked_shards: &Vec<ShardUId>,
    height: &BlockHeight,
    resharding_block_hash: Option<&CryptoHash>,
    num_threads: usize,
) -> io::Result<()> {
    let _span = tracing::debug_span!(target: "cold_store", "update cold db", height = height);
    let _timer = metrics::COLD_COPY_DURATION.start_timer();

    let height_key = height.to_le_bytes();
    let block_hash_vec = hot_store.get_or_err_for_cold(DBCol::BlockHeight, &height_key)?;
    let block_hash_key = block_hash_vec.as_slice();

    // Check before reading any keys: under spice the final head can be ahead of execution, and the
    // keys of the rows an apply writes, such as `ProcessedReceiptIds`, must not be read before it.
    check_tracked_shards_applied(
        hot_store,
        shard_layout,
        tracked_shards,
        block_hash_key,
        resharding_block_hash,
    )?;

    let key_type_to_keys =
        get_keys_from_store(&hot_store, shard_layout, tracked_shards, &height_key, block_hash_key)?;
    let columns_to_update = DBCol::iter()
        .filter(|col| {
            // DBCol::StateShardUIdMapping is handled separately
            col.is_cold() && col != &DBCol::StateShardUIdMapping
        })
        .collect::<Vec<DBCol>>();

    // Create new thread pool with `num_threads`.
    rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build()
        .map_err(|_| io::Error::new(io::ErrorKind::Other, "Failed to create rayon pool"))?
        .install(|| {
            columns_to_update
                .into_par_iter() // Process cold columns to update as a separate task in thread pool in parallel.
                // Copy column to cold db.
                .map(|col: DBCol| -> io::Result<()> {
                    if col == DBCol::State {
                        if resharding_block_hash.is_some() {
                            update_state_shard_uid_mapping(cold_db, shard_layout);
                        }
                        copy_state_from_store(
                            shard_layout,
                            &tracked_shards,
                            block_hash_key,
                            cold_db,
                            &hot_store,
                            resharding_block_hash,
                        )
                    } else if col == DBCol::StateChanges {
                        copy_state_changes_from_store(cold_db, &hot_store, block_hash_key);
                        Ok(())
                    } else if let Some(res) =
                        maybe_copy_chunk_producers(col, cold_db, &hot_store, block_hash_key)
                    {
                        res
                    } else {
                        let keys = combine_keys(&key_type_to_keys, &col.key_type());
                        copy_from_store(cold_db, &hot_store, col, keys);
                        Ok(())
                    }
                })
                // Return first found error, or Ok(())
                .reduce(
                    || Ok(()), // Ok(()) by default
                    // First found Err, or Ok(())g
                    |left, right| -> io::Result<()> {
                        vec![left, right]
                            .into_iter()
                            .filter(|res| res.is_err())
                            .next()
                            .unwrap_or(Ok(()))
                    },
                )
        })?;
    Ok(())
}

// Copy ChunkProducers by prefix-scan on the block hash. Returns Some(result) if it
// handled `col`, else None.
fn maybe_copy_chunk_producers(
    col: DBCol,
    cold_db: &ColdDB,
    hot_store: &Store,
    block_hash_key: &[u8],
) -> Option<io::Result<()>> {
    if col != DBCol::ChunkProducers {
        return None;
    }
    // Keyed (anchor_hash, shard_id). The live row writer uses the anchor's own epoch layout
    // (matching `shard_layout`), but DBs written before the own-epoch row writer hold
    // reshard-boundary rows keyed by the NEXT epoch's layout. Prefix-scan by block hash so
    // rows are copied whatever layout wrote them; the layout-derived key path would miss
    // those legacy boundary rows.
    // ChunkProducers is not rc, so write values straight from the scan (no re-read), mirroring
    // `copy_state_changes_from_store`. `into_vec` avoids copying the boxed slices.
    let mut transaction = DBTransaction::new();
    for (key, value) in hot_store.iter_prefix(col, block_hash_key) {
        metrics::COLD_MIGRATION_READS.with_label_values(&[<&str>::from(col)]).inc();
        transaction.set(col, key.into_vec(), value.into_vec());
    }
    cold_db.write(transaction);
    Some(Ok(()))
}

// Correctly set the key and value on DBTransaction, taking reference counting
// into account. For non-rc columns it just sets the value. For rc columns it
// appends rc = 1 to the value and sets it.
pub fn rc_aware_set(
    transaction: &mut DBTransaction,
    col: DBCol,
    key: Vec<u8>,
    mut value: Vec<u8>,
) -> usize {
    const ONE: &[u8] = &1i64.to_le_bytes();
    match col.is_rc() {
        false => {
            let size = key.len() + value.len();
            transaction.set(col, key, value);
            return size;
        }
        true => {
            value.extend_from_slice(&ONE);
            let size = key.len() + value.len();
            transaction.update_refcount(col, key, value);
            return size;
        }
    };
}

/// Updates the shard_uid mapping for all children of split shards to point to
/// the same shard_uid as their parent. If a parent was already mapped, the
/// children will point to the grandparent.
/// This should be called once while processing the block at the resharding
/// boundary and before calling `copy_state_from_store`.
fn update_state_shard_uid_mapping(cold_db: &ColdDB, shard_layout: &ShardLayout) {
    let _span = tracing::debug_span!(target: "cold_store", "update_state_shard_uid_mapping");
    let cold_store = cold_db.as_store();
    let mut update = cold_store.store_update();
    let split_parents = shard_layout.get_split_parent_shard_uids();
    for parent_shard_uid in split_parents {
        // Need to check if the parent itself was previously mapped.
        let mapped_shard_uid = get_shard_uid_mapping(&cold_store, parent_shard_uid);
        let children = shard_layout
            .get_children_shards_uids(parent_shard_uid.shard_id())
            .expect("get_children_shards_uids should not fail for split parents");
        for child_shard_uid in children {
            update.trie_store_update().set_shard_uid_mapping(child_shard_uid, mapped_shard_uid);
        }
    }
    update.commit();
}

// A specialized version of copy_from_store for the State column. Finds all the
/// Returns a `NotFound` error unless every tracked shard has `TrieChanges` for the block: at the
/// block itself, or, for a child shard at a resharding boundary, at the resharding block. An apply
/// writes `TrieChanges` in the same update as its other rows, so then all of them are present.
fn check_tracked_shards_applied(
    hot_store: &Store,
    shard_layout: &ShardLayout,
    tracked_shards: &[ShardUId],
    block_hash_key: &[u8],
    resharding_block_hash: Option<&CryptoHash>,
) -> io::Result<()> {
    let child_shard_uids = shard_layout.get_split_child_shard_uids();
    for tracked_shard in tracked_shards {
        let shard_uid_key = tracked_shard.to_bytes();
        let resharding_hash_for_shard = resharding_block_hash
            .filter(|_| child_shard_uids.contains(tracked_shard))
            .map(|h| h.as_bytes().as_slice());
        let applied = [Some(block_hash_key), resharding_hash_for_shard].into_iter().flatten().any(
            |hash_key| {
                hot_store.exists(DBCol::TrieChanges, &join_two_keys(hash_key, &shard_uid_key))
            },
        );
        if !applied {
            let error_message = format!("TrieChanges for {tracked_shard} not present in hot store");
            return Err(io::Error::new(io::ErrorKind::NotFound, error_message));
        }
    }
    Ok(())
}

// State nodes that were inserted at given height by reading TrieChanges from
// all shards and inserts them into the cold store. While `tracked_shards`
// determine what data must be present, we iterate over all shards as a
// precaution to avoid missing data due to unexpected issues, making the process
// more robust and future-proof.
//
// The generic implementation is not efficient for State because it would
// attempt to read every node from every shard. Here we know exactly what shard
// the node belongs to.
fn copy_state_from_store(
    shard_layout: &ShardLayout,
    tracked_shards: &Vec<ShardUId>,
    block_hash_key: &[u8],
    cold_db: &ColdDB,
    hot_store: &Store,
    resharding_block_hash: Option<&CryptoHash>,
) -> io::Result<()> {
    let col = DBCol::State;
    let _span = tracing::debug_span!(target: "cold_store", "copy_state_from_store", %col);
    let instant = std::time::Instant::now();
    let cold_store = cold_db.as_store();

    let mut total_keys = 0;
    let mut total_size = 0;
    let mut transaction = DBTransaction::new();
    let mut copied_shards = HashSet::<ShardUId>::new();
    // Only newly-created child shards have TrieChanges at the resharding block
    // that weren't copied during the previous cold loop iteration. For
    // unchanged shards the ShardUId is the same in both layouts, so their
    // TrieChanges at the previous height were already copied and re-reading
    // them would double-increment refcounts in DBCol::State.
    let child_shard_uids = shard_layout.get_split_child_shard_uids();
    for shard_uid in shard_layout.shard_uids() {
        debug_assert_eq!(
            DBCol::TrieChanges.key_type(),
            &[DBKeyType::BlockHash, DBKeyType::ShardUId]
        );

        let shard_uid_key = shard_uid.to_bytes();
        let mapped_shard_uid_key = get_shard_uid_mapping(&cold_store, shard_uid).to_bytes();

        // Look for TrieChanges at the current block hash (normal block
        // processing) and, for newly-created child shards at a resharding
        // boundary, also at the previous block hash (the resharding block
        // where child shard state was created).
        let resharding_hash_for_shard = resharding_block_hash
            .filter(|_| child_shard_uids.contains(&shard_uid))
            .map(|h| h.as_bytes().as_slice());
        let block_hashes: [Option<&[u8]>; 2] = [Some(block_hash_key), resharding_hash_for_shard];
        for hash_key in block_hashes.into_iter().flatten() {
            let key = join_two_keys(hash_key, &shard_uid_key);
            let trie_changes: Option<TrieChanges> = hot_store.get_ser(DBCol::TrieChanges, &key);
            let Some(trie_changes) = trie_changes else { continue };
            copied_shards.insert(shard_uid);
            total_keys += trie_changes.insertions().len();
            for op in trie_changes.insertions() {
                let key = join_two_keys(&mapped_shard_uid_key, op.hash().as_bytes());
                let value = op.payload().to_vec();
                total_size += value.len();
                tracing::trace!(target: "cold_store", pretty_key=?near_fmt::StorageKey(&key), "copying state node to colddb");
                rc_aware_set(&mut transaction, DBCol::State, key, value);
            }
        }
    }
    // `check_tracked_shards_applied` made sure `copied_shards` includes all `tracked_shards`.
    // Emit a warning if `copied_shards` contains any unexpected extra shards.
    if copied_shards.len() > tracked_shards.len() {
        tracing::warn!(target: "cold_store", ?copied_shards, ?tracked_shards, "copied state for shards while tracking");
    }

    let read_duration = instant.elapsed();

    let instant = std::time::Instant::now();
    cold_db.write(transaction);
    let write_duration = instant.elapsed();

    tracing::trace!(target: "cold_store", ?total_keys, ?total_size, ?read_duration, ?write_duration, "copy_state_from_store finished");

    Ok(())
}

/// Gets values for given keys in a column from provided hot_store.
/// Creates a transaction based on that values with set DBOp s.
/// Writes that transaction to cold_db.
fn copy_from_store(cold_db: &ColdDB, hot_store: &Store, col: DBCol, keys: Vec<StoreKey>) {
    debug_assert!(col.is_cold());

    // note this function should only be used for state in tests where it's
    // needed to copy state records from genesis

    let _span = tracing::debug_span!(target: "cold_store", "copy_from_store", col = %col);
    let instant = std::time::Instant::now();

    let mut transaction = DBTransaction::new();
    let mut good_keys = 0;
    let mut total_size = 0;
    let total_keys = keys.len();
    for key in keys {
        // TODO: Look into using RocksDB's multi_key function.  It
        // might speed things up.  Currently our Database abstraction
        // doesn't offer interface for it so that would need to be
        // added.
        let data = hot_store.get_for_cold(col, &key);
        if let Some(value) = data {
            // TODO: As an optimization, we might consider breaking the
            // abstraction layer.  Since we're always writing to cold database,
            // rather than using `cold_db: &dyn Database` argument we could have
            // `cold_db: &ColdDB` and then some custom function which lets us
            // write raw bytes. This would also allow us to bypass stripping and
            // re-adding the reference count.

            good_keys += 1;
            total_size += value.len();
            rc_aware_set(&mut transaction, col, key, value);
        }
    }

    let read_duration = instant.elapsed();

    let instant = std::time::Instant::now();
    cold_db.write(transaction);
    let write_duration = instant.elapsed();

    tracing::trace!(target: "cold_store", ?col, ?good_keys, ?total_keys, ?total_size, ?read_duration, ?write_duration, "copy_from_store finished");
}

fn copy_state_changes_from_store(cold_db: &ColdDB, hot_store: &Store, block_hash_key: &[u8]) {
    let col = DBCol::StateChanges;
    debug_assert!(col.is_cold() && !col.is_rc());
    let _span = tracing::debug_span!(target: "cold_store", "copy_state_changes_from_store", %col);
    let instant = std::time::Instant::now();

    let mut transaction = DBTransaction::new();
    let mut total_keys = 0;
    let mut total_size = 0;

    // Use iter_prefix to read all StateChanges for this block in one sequential scan.
    for (key, value) in hot_store.iter_prefix(col, block_hash_key) {
        metrics::COLD_MIGRATION_READS.with_label_values(&[<&str>::from(col)]).inc();
        total_keys += 1;
        total_size += value.len();
        transaction.set(col, key.to_vec(), value.to_vec());
    }

    let read_duration = instant.elapsed();

    let instant = std::time::Instant::now();
    cold_db.write(transaction);
    let write_duration = instant.elapsed();

    tracing::trace!(target: "cold_store", ?col, ?total_keys, ?total_size, ?read_duration, ?write_duration, "copy_state_changes_from_store finished");
}

/// This function sets the cold head to the Tip that reflect provided height in two places:
/// - In cold storage in HEAD key in BlockMisc column.
/// - In hot storage in COLD_HEAD key in BlockMisc column.
/// This function should be used after all of the blocks from genesis to `height` inclusive had been copied.
///
/// This method relies on the fact that BlockHeight and BlockHeader are not garbage collectable.
/// (to construct the Tip we query hot_store for block hash and block header)
/// If this is to change, caller should be careful about `height` not being garbage collected in hot storage yet.
pub fn update_cold_head(
    cold_db: &ColdDB,
    hot_store: &Store,
    height: &BlockHeight,
) -> io::Result<()> {
    tracing::debug!(target: "cold_store", %height, "update head of cold db");

    let height_key = height.to_le_bytes();
    let block_hash_key =
        hot_store.get_or_err_for_cold(DBCol::BlockHeight, &height_key)?.as_slice().to_vec();
    let tip_header =
        &hot_store.get_ser_or_err_for_cold::<BlockHeader>(DBCol::BlockHeader, &block_hash_key)?;
    let tip = Tip::from_header(tip_header);

    // Write HEAD to the cold db.
    {
        let mut transaction = DBTransaction::new();
        transaction.set(DBCol::BlockMisc, HEAD_KEY.to_vec(), borsh::to_vec(&tip).unwrap());
        cold_db.write(transaction);
    }

    // Write COLD_HEAD_KEY to the cold db.
    {
        let mut transaction = DBTransaction::new();
        transaction.set(DBCol::BlockMisc, COLD_HEAD_KEY.to_vec(), borsh::to_vec(&tip).unwrap());
        cold_db.write(transaction);
    }

    // Write COLD_HEAD to the hot db.
    {
        let mut transaction = DBTransaction::new();
        transaction.set(DBCol::BlockMisc, COLD_HEAD_KEY.to_vec(), borsh::to_vec(&tip).unwrap());
        hot_store.database().write(transaction);

        crate::metrics::COLD_HEAD_HEIGHT.set(*height as i64);
    }

    return Ok(());
}

pub fn get_cold_head(cold_db: &ColdDB) -> io::Result<Option<Tip>> {
    cold_db
        .get_raw_bytes(DBCol::BlockMisc, HEAD_KEY)
        .as_deref()
        .map(Tip::try_from_slice)
        .transpose()
}

/// Copies all State column entries from hot to cold storage.
///
/// Genesis state is written directly to the State column (not via TrieChanges),
/// so `update_cold_db`'s `copy_state_from_store` copies nothing at genesis.
/// Call this before the cold store loop processes genesis height.
pub fn copy_state_to_cold(cold_db: &ColdDB, hot_store: &Store) {
    // Matches the historical `default_cold_store_initial_migration_batch_size`
    // from the pre-`e302517b8` BatchTransaction flow.
    const BATCH_SIZE_BYTES: usize = 500_000_000;
    copy_state_to_cold_in_batches(cold_db, hot_store, BATCH_SIZE_BYTES);
}

fn copy_state_to_cold_in_batches(cold_db: &ColdDB, hot_store: &Store, batch_size_bytes: usize) {
    let _span = tracing::debug_span!(target: "cold_store", "copy_state_to_cold");
    let mut transaction = DBTransaction::new();
    let mut batch_bytes = 0;
    for (key, value) in hot_store.iter(DBCol::State) {
        metrics::COLD_MIGRATION_READS.with_label_values(&[<&str>::from(DBCol::State)]).inc();
        batch_bytes += key.len() + value.len();
        rc_aware_set(&mut transaction, DBCol::State, key.to_vec(), value.to_vec());
        if batch_bytes >= batch_size_bytes {
            let mut swap_tx = DBTransaction::new();
            std::mem::swap(&mut swap_tx, &mut transaction);
            cold_db.write(swap_tx);
            tracing::debug!(target: "cold_store", "flushing copy_state_to_cold batch");
            batch_bytes = 0;
        }
    }
    if !transaction.ops.is_empty() {
        cold_db.write(transaction);
    }
}

// The copy_state_from_store function depends on the state nodes to be present
// in the trie changes. This isn't the case for genesis so instead this method
// can be used to copy the genesis records from hot to cold.
// TODO - How did copying from genesis worked in the prod migration to split storage?
pub fn test_copy_all_data_to_cold(cold_db: &ColdDB, hot_store: &Store) {
    for col in DBCol::iter() {
        if !col.is_cold() {
            continue;
        }

        // Note that we use the generic implementation of `copy_from_store` also
        // for the State column that otherwise should be copied using the
        // specialized `copy_state_from_store`.
        copy_from_store(
            cold_db,
            &hot_store,
            col,
            hot_store.iter(col).map(|x| x.0.to_vec()).collect(),
        );
    }
}

/// Returns HashMap from DBKeyType to possible keys of that type for provided height.
/// Only constructs keys for key types that are used in cold columns.
/// The goal is to capture all changes to db made during production of the block at provided height.
/// So, for every KeyType we need to capture all the keys that are related to that block.
/// For BlockHash it is just one key -- block hash of that height.
/// But for TransactionHash, for example, it is all of the tx hashes in that block.
///
/// Although `tracked_shards` should be sufficient to determine which shards matter,
/// we process all shards as a precaution to ensure robustness and avoid
/// missing data in case `tracked_shards` are incomplete due to bugs or future
/// changes. This redundancy is acceptable because only the State column is
/// performance- and size-sensitive, and it is handled separately in `copy_state_from_store`.
fn get_keys_from_store(
    store: &Store,
    shard_layout: &ShardLayout,
    tracked_shards: &Vec<ShardUId>,
    height_key: &[u8],
    block_hash_key: &[u8],
) -> io::Result<HashMap<DBKeyType, Vec<StoreKey>>> {
    let mut key_type_to_keys = HashMap::new();
    let tracked_shards: HashSet<ShardId> =
        tracked_shards.iter().map(|shard_uid| shard_uid.shard_id()).collect();

    let block: Block = store.get_ser_or_err_for_cold(DBCol::Block, &block_hash_key)?;
    let mut chunk_hashes = vec![];
    let mut chunks = vec![];
    // TODO(cloud_archival): Maybe iterate over only new chunks?
    for chunk_header in block.chunks().iter() {
        let chunk_hash = chunk_header.chunk_hash();
        chunk_hashes.push(chunk_hash.clone());
        let chunk: Option<ShardChunk> =
            store.get_ser_for_cold(DBCol::Chunks, chunk_hash.as_bytes())?;
        let shard_id = chunk_header.shard_id();
        let Some(chunk) = chunk else {
            // TODO(cloud_archival): Uncomment the check below and cover it with test
            // if chunk_header.height_included() == block.header().height()
            //     && tracked_shards.contains(&shard_id)
            // {
            //     let error_message =
            //         format!("Chunk missing for shard {shard_id}, hash {chunk_hash:?}");
            //     return Err(io::Error::new(io::ErrorKind::NotFound, error_message));
            // }
            continue;
        };
        if !tracked_shards.contains(&shard_id) {
            tracing::warn!(target: "cold_store", %shard_id, height = block.header().height(), "copied chunk for shard which is not tracked at height");
        }
        chunks.push(chunk);
    }
    for key_type in DBKeyType::iter() {
        if key_type == DBKeyType::TrieNodeOrValueHash {
            // The TrieNodeOrValueHash is only used in the State column, which is handled separately.
            continue;
        }
        if key_type == DBKeyType::TrieKey {
            // The TrieKey is only used in the StateChanges column, which is handled separately.
            continue;
        }

        key_type_to_keys.insert(
            key_type,
            match key_type {
                DBKeyType::TrieNodeOrValueHash | DBKeyType::TrieKey => {
                    unreachable!();
                }
                DBKeyType::BlockHeight => vec![height_key.to_vec()],
                DBKeyType::BlockHash => vec![block_hash_key.to_vec()],
                DBKeyType::PreviousBlockHash => {
                    vec![block.header().prev_hash().as_bytes().to_vec()]
                }
                DBKeyType::ShardId => shard_layout
                    .shard_ids()
                    .map(|shard_id| shard_id.to_le_bytes().to_vec())
                    .collect(),
                DBKeyType::ShardUId => shard_layout
                    .shard_uids()
                    .map(|shard_uid| shard_uid.to_bytes().to_vec())
                    .collect(),
                DBKeyType::TransactionHash => chunks
                    .iter()
                    .flat_map(|c| {
                        c.to_transactions().iter().map(|t| t.get_hash().as_bytes().to_vec())
                    })
                    .collect(),
                DBKeyType::ReceiptHash => {
                    let mut receipt_ids = vec![];
                    for chunk in &chunks {
                        receipt_ids.extend(
                            chunk
                                .prev_outgoing_receipts()
                                .iter()
                                .map(|r| r.get_hash().as_bytes().to_vec()),
                        );
                    }
                    // Read by shard id, not by stored chunk: spice applies a shard whose chunk
                    // is invalid and has no stored body.
                    for shard_id in shard_layout.shard_ids() {
                        let key = join_two_keys(&block_hash_key, &shard_id.to_le_bytes());
                        let processed_receipts_metadata: Vec<ProcessedReceiptMetadata> =
                            store.get_ser(DBCol::ProcessedReceiptIds, &key).unwrap_or_default();
                        receipt_ids.extend(
                            processed_receipts_metadata
                                .iter()
                                .map(|m| m.receipt_id().as_bytes().to_vec()),
                        );
                    }
                    receipt_ids
                }
                DBKeyType::ChunkHash => {
                    chunk_hashes.iter().map(|chunk_hash| chunk_hash.as_bytes().to_vec()).collect()
                }
                DBKeyType::OutcomeId => {
                    debug_assert_eq!(
                        DBCol::OutcomeIds.key_type(),
                        &[DBKeyType::BlockHash, DBKeyType::ShardId]
                    );
                    shard_layout
                        .shard_ids()
                        .flat_map(|shard_id| {
                            store
                                .get_ser::<Vec<CryptoHash>>(
                                    DBCol::OutcomeIds,
                                    &join_two_keys(&block_hash_key, &shard_id.to_le_bytes()),
                                )
                                .unwrap_or_default()
                                .into_iter()
                                .map(|hash| hash.as_bytes().to_vec())
                        })
                        .collect()
                }
                _ => {
                    vec![]
                }
            },
        );
    }

    Ok(key_type_to_keys)
}

pub fn join_two_keys(prefix_key: &[u8], suffix_key: &[u8]) -> StoreKey {
    [prefix_key, suffix_key].concat()
}

/// Returns all possible keys for a column with key represented by a specific sequence of key types.
/// `key_type_to_value` -- result of `get_keys_from_store`, mapping from KeyType to all possible keys of that type.
/// `key_types` -- description of a final key, what sequence of key types forms a key, result of `DBCol::key_type`.
/// Basically, returns all possible combinations of keys from `key_type_to_value` for given order of key types.
pub fn combine_keys(
    key_type_to_value: &HashMap<DBKeyType, Vec<StoreKey>>,
    key_types: &[DBKeyType],
) -> Vec<StoreKey> {
    combine_keys_with_stop(key_type_to_value, key_types, key_types.len())
}

/// Recursive method to create every combination of keys values for given order of key types.
/// stop: usize -- what length of key_types to consider.
/// first generates all the key combination for first stop - 1 key types
/// then adds every key value for the last key type to every key value generated by previous call.
fn combine_keys_with_stop(
    key_type_to_keys: &HashMap<DBKeyType, Vec<StoreKey>>,
    keys_order: &[DBKeyType],
    stop: usize,
) -> Vec<StoreKey> {
    // if no key types are provided, return one empty key value
    if stop == 0 {
        return vec![StoreKey::new()];
    }
    let last_kt = &keys_order[stop - 1];
    // if one of the key types has no keys, no need to calculate anything, the result is empty
    if key_type_to_keys[last_kt].is_empty() {
        return vec![];
    }
    let all_smaller_keys = combine_keys_with_stop(key_type_to_keys, keys_order, stop - 1);
    let mut result_keys = vec![];
    for prefix_key in &all_smaller_keys {
        for suffix_key in &key_type_to_keys[last_kt] {
            result_keys.push(join_two_keys(prefix_key, suffix_key));
        }
    }
    result_keys
}

fn option_to_not_found<T, F>(res: io::Result<Option<T>>, field_name: F) -> io::Result<T>
where
    F: std::string::ToString,
{
    match res {
        Ok(Some(o)) => Ok(o),
        Ok(None) => Err(io::Error::new(io::ErrorKind::NotFound, field_name.to_string())),
        Err(e) => Err(e),
    }
}

impl ColdMigrationStore for Store {
    fn get_for_cold(&self, column: DBCol, key: &[u8]) -> StoreValue {
        crate::metrics::COLD_MIGRATION_READS.with_label_values(&[<&str>::from(column)]).inc();
        self.get(column, key).map(|x| x.as_slice().to_vec())
    }

    fn get_ser_for_cold<T: BorshDeserialize>(
        &self,
        column: DBCol,
        key: &[u8],
    ) -> io::Result<Option<T>> {
        match self.get_for_cold(column, key) {
            Some(bytes) => Ok(Some(T::try_from_slice(&bytes)?)),
            None => Ok(None),
        }
    }

    fn get_or_err_for_cold(&self, column: DBCol, key: &[u8]) -> io::Result<Vec<u8>> {
        option_to_not_found(
            Ok(self.get_for_cold(column, key)),
            format_args!("{:?}: {:?}", column, key),
        )
    }

    fn get_ser_or_err_for_cold<T: BorshDeserialize>(
        &self,
        column: DBCol,
        key: &[u8],
    ) -> io::Result<T> {
        option_to_not_found(
            self.get_ser_for_cold(column, key),
            format_args!("{:?}: {:?}", column, key),
        )
    }
}

#[cfg(test)]
mod test {
    use super::{StoreKey, combine_keys, copy_state_to_cold_in_batches};
    use crate::columns::DBKeyType;
    use crate::db::{ColdDB, Database};
    use crate::metadata::{DB_VERSION, DbKind};
    use crate::test_utils::create_test_node_storage_with_cold;
    use crate::{DBCol, Store};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    #[test]
    fn test_copy_state_to_cold_batches() {
        // 50 entries of ~100 bytes each fill several 1024-byte batches.
        let (_storage, hot, cold) = create_test_node_storage_with_cold(DB_VERSION, DbKind::Hot);
        let hot_store = Store::new(hot as Arc<dyn Database>);
        let cold_db = ColdDB::new(cold as Arc<dyn Database>);

        let n_entries = 50;
        let value_size = 100;
        let mut update = hot_store.store_update();
        for i in 0..n_entries {
            let key = format!("key{:04}", i).into_bytes();
            let value = vec![b'x'; value_size];
            update.increment_refcount(DBCol::State, &key, &value);
        }
        update.commit();

        copy_state_to_cold_in_batches(&cold_db, &hot_store, 1024);

        // Every key should be present in cold storage with matching value.
        let mut cold_keys: HashSet<Vec<u8>> = HashSet::new();
        for (key, value) in cold_db.iter(DBCol::State) {
            assert_eq!(value.as_ref(), &vec![b'x'; value_size][..]);
            cold_keys.insert(key.into_vec());
        }
        assert_eq!(cold_keys.len(), n_entries);
        for i in 0..n_entries {
            let key = format!("key{:04}", i).into_bytes();
            assert!(cold_keys.contains(&key), "missing key {:?} in cold", key);
        }
    }

    #[test]
    fn test_combine_keys() {
        // What DBKeyType s are used here does not matter
        let key_type_to_keys = HashMap::from([
            (DBKeyType::BlockHash, vec![vec![1, 2, 3], vec![2, 3]]),
            (DBKeyType::BlockHeight, vec![vec![0, 1], vec![3, 4, 5]]),
            (DBKeyType::ShardId, vec![]),
        ]);

        assert_eq!(
            HashSet::<StoreKey>::from_iter(combine_keys(
                &key_type_to_keys,
                &[DBKeyType::BlockHash, DBKeyType::BlockHeight]
            )),
            HashSet::<StoreKey>::from_iter(vec![
                vec![1, 2, 3, 0, 1],
                vec![1, 2, 3, 3, 4, 5],
                vec![2, 3, 0, 1],
                vec![2, 3, 3, 4, 5]
            ])
        );

        assert_eq!(
            HashSet::<StoreKey>::from_iter(combine_keys(
                &key_type_to_keys,
                &[DBKeyType::BlockHeight, DBKeyType::BlockHash, DBKeyType::BlockHeight]
            )),
            HashSet::<StoreKey>::from_iter(vec![
                vec![0, 1, 1, 2, 3, 0, 1],
                vec![0, 1, 1, 2, 3, 3, 4, 5],
                vec![0, 1, 2, 3, 0, 1],
                vec![0, 1, 2, 3, 3, 4, 5],
                vec![3, 4, 5, 1, 2, 3, 0, 1],
                vec![3, 4, 5, 1, 2, 3, 3, 4, 5],
                vec![3, 4, 5, 2, 3, 0, 1],
                vec![3, 4, 5, 2, 3, 3, 4, 5]
            ])
        );

        assert_eq!(
            HashSet::<StoreKey>::from_iter(combine_keys(
                &key_type_to_keys,
                &[DBKeyType::ShardId, DBKeyType::BlockHeight]
            )),
            HashSet::<StoreKey>::from_iter(vec![])
        );

        assert_eq!(
            HashSet::<StoreKey>::from_iter(combine_keys(
                &key_type_to_keys,
                &[DBKeyType::BlockHash, DBKeyType::ShardId]
            )),
            HashSet::<StoreKey>::from_iter(vec![])
        );

        assert_eq!(
            HashSet::<StoreKey>::from_iter(combine_keys(&key_type_to_keys, &[])),
            HashSet::<StoreKey>::from_iter(vec![vec![]])
        );
    }
}
