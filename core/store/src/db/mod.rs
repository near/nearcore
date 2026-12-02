use crate::{DBCol, deserialized_column};
use near_fmt::{AbbrBytes, StorageKey};
use near_primitives::types::ShardId;
use std::collections::HashSet;
use std::sync::Arc;

mod cold_column_checked;
mod colddb;
mod database_tests;
pub mod metadata;
mod mixeddb;
mod recoverydb;
pub mod refcount;
#[cfg(feature = "rocksdb")]
pub mod rocksdb;
mod slice;
mod splitdb;
mod testdb;

pub use self::cold_column_checked::ColumnCheckedColdDB;
pub use self::colddb::ColdDB;
pub use self::mixeddb::{MixedDB, ReadOrder};
pub use self::recoverydb::RecoveryDB;
#[cfg(feature = "rocksdb")]
pub use self::rocksdb::RocksDB;
pub use self::slice::DBSlice;
pub use self::splitdb::SplitDB;
pub use self::testdb::TestDB;

// `DBCol::BlockMisc` keys
pub const HEAD_KEY: &[u8; 4] = b"HEAD";
pub const TAIL_KEY: &[u8; 4] = b"TAIL";
pub const CHUNK_TAIL_KEY: &[u8; 10] = b"CHUNK_TAIL";
pub const FORK_TAIL_KEY: &[u8; 9] = b"FORK_TAIL";
pub const HEADER_HEAD_KEY: &[u8; 11] = b"HEADER_HEAD";
pub const FINAL_HEAD_KEY: &[u8; 10] = b"FINAL_HEAD";
pub const SPICE_FINAL_EXECUTION_HEAD_KEY: &[u8; 30] = b"SPICE_FINAL_EXECUTION_HEAD_KEY";
pub const SPICE_EXECUTION_HEAD_KEY: &[u8; 24] = b"SPICE_EXECUTION_HEAD_KEY";
pub const LATEST_KNOWN_KEY: &[u8; 12] = b"LATEST_KNOWN";
pub const LARGEST_TARGET_HEIGHT_KEY: &[u8; 21] = b"LARGEST_TARGET_HEIGHT";
pub const GENESIS_HEIGHT_KEY: &[u8; 18] = b"GENESIS_HEIGHT_KEY";
pub const GENESIS_STATE_ROOTS_KEY: &[u8; 19] = b"GENESIS_STATE_ROOTS";
pub const GENESIS_CONGESTION_INFO_KEY: &[u8] = b"GENESIS_CONGESTION_INFO_KEY";
pub const COLD_HEAD_KEY: &[u8; 9] = b"COLD_HEAD";
pub const STATE_SYNC_DUMP_KEY: &[u8; 15] = b"STATE_SYNC_DUMP";
pub const STATE_SNAPSHOT_KEY: &[u8; 18] = b"STATE_SNAPSHOT_KEY";
/// The shards included in the state snapshot named by `STATE_SNAPSHOT_KEY`.
pub const STATE_SNAPSHOT_SHARDS_KEY: &[u8] = b"STATE_SNAPSHOT_SHARDS";
pub const GC_STOP_HEIGHT_KEY: &[u8; 14] = b"GC_STOP_HEIGHT";
pub const CLOUD_WRITER_BLOCK_HEAD_KEY: &[u8] = b"CLOUD_WRITER_BLOCK_HEAD";
pub const CLOUD_WRITER_SHARD_HEAD_PREFIX: &[u8] = b"CLOUD_WRITER_SHARD_HEAD:";
/// Highest height every component this writer archives has reached in the
/// bucket, whoever put it there. Drives the next batch range to upload.
pub const CLOUD_WRITER_MIN_HEAD_KEY: &[u8] = b"CLOUD_WRITER_MIN_HEAD";
/// Hash of the last block of the latest epoch this writer archived its assigned
/// components for. GC stops at the start of that epoch.
pub const CLOUD_WRITER_PREV_EPOCH_END_KEY: &[u8] = b"CLOUD_WRITER_PREV_EPOCH_END";
/// Highest height a cloud-archive reader has written every component through. Present
/// only in a reader's store, which a running node refuses; only the cloud-archive
/// tool may use one.
// TODO(cloud_archival): consider supporting a normal node on a store that was a recent
// reader's. It is missing at least the epoch info for the epoch after the head; what else
// it needs is unknown.
pub const CLOUD_READER_HEAD_KEY: &[u8] = b"CLOUD_READER_HEAD";

pub fn cloud_writer_shard_head_key(shard_id: ShardId) -> Vec<u8> {
    let mut key = CLOUD_WRITER_SHARD_HEAD_PREFIX.to_vec();
    key.extend(shard_id.to_le_bytes());
    key
}

/// The shard a `cloud_writer_shard_head_key` names, or `None` when the key is not one.
pub fn cloud_writer_shard_head_key_shard_id(key: &[u8]) -> Option<ShardId> {
    let suffix: [u8; 8] = key.strip_prefix(CLOUD_WRITER_SHARD_HEAD_PREFIX)?.try_into().ok()?;
    Some(ShardId::from_le_bytes(suffix))
}

// `DBCol::Misc` keys
pub const TRIE_STATE_RESHARDING_STATUS_KEY: &[u8] = b"TRIE_STATE_RESHARDING_STATUS";
pub const LATEST_WITNESSES_INFO: &[u8] = b"LATEST_WITNESSES_INFO";
pub const INVALID_WITNESSES_INFO: &[u8] = b"INVALID_WITNESSES_INFO";

// `DBCol::EpochSyncProof` keys
pub const COMPRESSED_EPOCH_SYNC_PROOF_KEY: &[u8] = b"COMPRESSED_EPOCH_SYNC_PROOF";

#[derive(Default, Debug)]
pub struct DBTransaction {
    pub(crate) ops: Vec<DBOp>,
}

pub(crate) enum DBOp {
    /// Sets `key` to `value`, without doing any checks.
    Set { col: DBCol, key: Vec<u8>, value: Vec<u8> },
    /// Sets `key` to `value`, and additionally debug-checks that the value is
    /// not overwritten.
    Insert { col: DBCol, key: Vec<u8>, value: Vec<u8> },
    /// Modifies a reference-counted column. `value` includes both the value per
    /// se and a refcount at the end.
    UpdateRefcount { col: DBCol, key: Vec<u8>, value: Vec<u8> },
    /// Deletes specific `key`.
    Delete { col: DBCol, key: Vec<u8> },
    /// Deletes all data from a column.
    DeleteAll { col: DBCol },
    /// Deletes [`from`, `to`) key range, i.e. including `from` and excluding `to`
    DeleteRange { col: DBCol, from: Vec<u8>, to: Vec<u8> },
}

impl DBOp {
    pub fn col(&self) -> DBCol {
        *match self {
            DBOp::Set { col, .. } => col,
            DBOp::Insert { col, .. } => col,
            DBOp::UpdateRefcount { col, .. } => col,
            DBOp::Delete { col, .. } => col,
            DBOp::DeleteAll { col } => col,
            DBOp::DeleteRange { col, .. } => col,
        }
    }

    pub fn bytes(&self) -> usize {
        match self {
            DBOp::Set { key, value, .. } => key.len() + value.len(),
            DBOp::Insert { key, value, .. } => key.len() + value.len(),
            DBOp::UpdateRefcount { key, value, .. } => key.len() + value.len(),
            DBOp::Delete { key, .. } => key.len(),
            DBOp::DeleteAll { .. } => 0,
            DBOp::DeleteRange { from, to, .. } => from.len() + to.len(),
        }
    }
}

impl std::fmt::Debug for DBOp {
    // Mostly default implementation generated by vs code but with pretty keys and values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Set { col, key, value } => f
                .debug_struct("Set")
                .field("col", col)
                .field("key", &StorageKey(key))
                .field("value", &AbbrBytes(value))
                .finish(),
            Self::Insert { col, key, value } => f
                .debug_struct("Insert")
                .field("col", col)
                .field("key", &StorageKey(key))
                .field("value", &AbbrBytes(value))
                .finish(),
            Self::UpdateRefcount { col, key, value } => f
                .debug_struct("UpdateRefcount")
                .field("col", col)
                .field("key", &StorageKey(key))
                .field("value", &AbbrBytes(value))
                .finish(),
            Self::Delete { col, key } => {
                f.debug_struct("Delete").field("col", col).field("key", &StorageKey(key)).finish()
            }
            Self::DeleteAll { col } => f.debug_struct("DeleteAll").field("col", col).finish(),
            Self::DeleteRange { col, from, to } => f
                .debug_struct("DeleteRange")
                .field("col", col)
                .field("from", from)
                .field("to", to)
                .finish(),
        }
    }
}

impl DBTransaction {
    pub fn new() -> Self {
        Self { ops: Vec::new() }
    }

    pub fn set(&mut self, col: DBCol, key: Vec<u8>, value: Vec<u8>) {
        self.ops.push(DBOp::Set { col, key, value });
    }

    pub fn insert(&mut self, col: DBCol, key: Vec<u8>, value: Vec<u8>) {
        assert!(col.is_insert_only(), "can't insert: {col:?}");
        self.ops.push(DBOp::Insert { col, key, value });
    }

    pub fn update_refcount(&mut self, col: DBCol, key: Vec<u8>, value: Vec<u8>) {
        assert!(col.is_rc(), "can't update refcount: {col:?}");
        self.ops.push(DBOp::UpdateRefcount { col, key, value });
    }

    pub fn delete(&mut self, col: DBCol, key: Vec<u8>) {
        self.ops.push(DBOp::Delete { col, key });
    }

    pub fn delete_all(&mut self, col: DBCol) {
        self.ops.push(DBOp::DeleteAll { col });
    }

    pub fn delete_range(&mut self, col: DBCol, from: Vec<u8>, to: Vec<u8>) {
        self.ops.push(DBOp::DeleteRange { col, from, to });
    }

    pub fn merge(&mut self, other: DBTransaction) {
        self.ops.extend(other.ops)
    }

    /// Returns the (unique) set of columns affected by this transaction.
    pub fn columns(&self) -> HashSet<DBCol> {
        self.ops.iter().map(|op| op.col()).collect::<HashSet<_>>()
    }
}

pub type DBIteratorItem = (Box<[u8]>, Box<[u8]>);
pub type DBIterator<'a> = Box<dyn Iterator<Item = DBIteratorItem> + 'a>;

pub trait Database: Sync + Send {
    /// Returns raw bytes for given `key` ignoring any reference count decoding
    /// if any.
    ///
    /// Note that when reading reference-counted column, the reference count
    /// will not be decoded or stripped from the value.  Similarly, cells with
    /// non-positive reference count will be returned as existing.
    ///
    /// You most likely will want to use [`Self::get_with_rc_stripped`] to
    /// properly handle reference-counted columns.
    fn get_raw_bytes(&self, col: DBCol, key: &[u8]) -> Option<DBSlice<'_>>;

    /// Returns value for given `key` forcing a reference count decoding.
    ///
    /// **Panics** if the column is not reference counted.
    fn get_with_rc_stripped(&self, col: DBCol, key: &[u8]) -> Option<DBSlice<'_>> {
        assert!(col.is_rc());
        self.get_raw_bytes(col, key).and_then(DBSlice::strip_refcount)
    }

    /// Iterate over all items in given column in lexicographical order sorted
    /// by the key.
    ///
    /// When reading reference-counted column, the reference count will be
    /// correctly stripped.  Furthermore, elements with non-positive reference
    /// count will be treated as non-existing (i.e. they’re going to be
    /// skipped).  For all other columns, the value is returned directly from
    /// the database.
    fn iter<'a>(&'a self, col: DBCol) -> DBIterator<'a>;

    /// Iterate over items in given column whose keys start with given prefix.
    ///
    /// This is morally equivalent to [`Self::iter`] with a filter discarding
    /// keys which do not start with given `key_prefix` (but faster).  The items
    /// are returned in lexicographical order sorted by the key.
    fn iter_prefix<'a>(&'a self, col: DBCol, key_prefix: &'a [u8]) -> DBIterator<'a>;

    /// Iterate over items in given column whose keys are between [lower_bound, upper_bound)
    ///
    /// Upper_bound key is not included.
    /// If lower_bound is None - the iterator starts from the first key.
    /// If upper_bound is None - iterator continues to the last key.
    fn iter_range<'a>(
        &'a self,
        col: DBCol,
        lower_bound: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
    ) -> DBIterator<'a>;

    /// Iterate over items in given column bypassing reference count decoding if
    /// any.
    ///
    /// This is like [`Self::iter`] but it returns raw bytes as stored in the
    /// database.  For reference-counted columns this means that the reference
    /// count will not be decoded or stripped from returned value and elements
    /// with non-positive reference count will be included in the iterator.
    ///
    /// If in doubt, use [`Self::iter`] instead.  Unless you’re doing something
    /// low-level with the database (e.g. doing a migration), you probably don’t
    /// want this method.
    fn iter_raw_bytes<'a>(&'a self, col: DBCol) -> DBIterator<'a>;

    /// Atomically apply all operations in given batch at once.
    fn write(&self, batch: DBTransaction);

    /// Flush all in-memory data to disk.
    ///
    /// This is a no-op for in-memory databases.
    fn flush(&self);

    /// Compact database representation.
    ///
    /// If the database supports it a form of compaction, calling this function
    /// is blocking until compaction finishes. Otherwise, this is a no-op.
    fn compact(&self);

    /// Returns statistics about the database if available.
    fn get_store_statistics(&self) -> Option<StoreStatistics>;

    /// Create checkpoint in provided path
    fn create_checkpoint(
        &self,
        path: &std::path::Path,
        columns_to_keep: Option<&[DBCol]>,
    ) -> anyhow::Result<()>;

    /// If this is a test database, return a copy of the entire database.
    /// Otherwise return None.
    fn copy_if_test(&self, _columns_to_keep: Option<&[DBCol]>) -> Option<Arc<dyn Database>> {
        None
    }

    fn deserialized_column_cache(&self) -> Arc<deserialized_column::Cache> {
        deserialized_column::Cache::disabled()
    }

    /// Ingests external SST files into the specified column.
    ///
    /// This is a RocksDB-specific bulk loading optimization that bypasses the
    /// normal write path (memtable, WAL, compaction). The SST files must contain
    /// sorted keys compatible with the column's comparator.
    ///
    /// If `move_files` is true, files are moved (renamed) into the DB directory
    /// instead of copied. This is faster but requires the files to be on the
    /// same filesystem.
    fn ingest_external_sst_files(
        &self,
        _col: DBCol,
        _paths: &[std::path::PathBuf],
        _move_files: bool,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!("ingest_external_sst_files is not supported by this database"))
    }
}

fn assert_no_overwrite(col: DBCol, key: &[u8], value: &[u8], old_value: &[u8]) {
    assert!(
        value == old_value,
        "\
write once column overwritten
col: {col}
key: {key:?}
"
    )
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StatsValue {
    Count(i64),
    Sum(i64),
    Percentile(u32, f64),
    ColumnValue(DBCol, i64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoreStatistics {
    pub data: Vec<(String, Vec<StatsValue>)>,
}
