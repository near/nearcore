use super::metadata;
use crate::config::{Mode, RocksDbCfConfig, RocksDbConfig};
use crate::db::{DBIterator, DBOp, DBSlice, DBTransaction, Database, StatsValue, refcount};
use crate::metrics::{ROCKS_CURRENT_ITERATORS, ROCKS_ITERATOR_TIME_HISTOGRAM};
use crate::{DBCol, StoreConfig, StoreStatistics, Temperature, deserialized_column, metrics};
use ::rocksdb::compaction_filter::Decision;
use ::rocksdb::properties::{PropName, PropertyName};
use ::rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, DB, Env, IteratorMode, Options, ReadOptions, WriteBatch,
};
use anyhow::Context;
use itertools::Itertools;
use near_time::Instant;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use strum::IntoEnumIterator;

mod instance_tracker;
pub mod snapshot;

/// List of integer RocksDB properties we’re reading when collecting statistics.
///
/// In the end, they are exported as Prometheus metrics.
static CF_PROPERTY_NAMES: LazyLock<Vec<PropertyName>> = LazyLock::new(|| {
    use ::rocksdb::properties;
    let mut ret = Vec::new();
    ret.extend(
        [
            properties::LIVE_SST_FILES_SIZE,
            properties::ESTIMATE_LIVE_DATA_SIZE,
            properties::COMPACTION_PENDING,
            properties::NUM_RUNNING_COMPACTIONS,
            properties::ESTIMATE_PENDING_COMPACTION_BYTES,
            properties::ESTIMATE_TABLE_READERS_MEM,
            properties::BLOCK_CACHE_CAPACITY,
            properties::BLOCK_CACHE_USAGE,
            properties::CUR_SIZE_ACTIVE_MEM_TABLE,
            properties::SIZE_ALL_MEM_TABLES,
        ]
        .map(PropName::to_owned),
    );
    for level in 0..=6 {
        ret.push(properties::num_files_at_level(level));
    }
    ret
});

pub struct RocksDB {
    db: DB,
    db_opt: Options,
    cache: Arc<deserialized_column::Cache>,

    /// Map from [`DBCol`] to a column family handler in the RocksDB.
    ///
    /// Rather than accessing this field directly, use [`RocksDB::cf_handle`]
    /// method instead.  It returns `&ColumnFamily` which is what you usually
    /// want.
    cf_handles: enum_map::EnumMap<DBCol, Option<std::ptr::NonNull<ColumnFamily>>>,

    // RAII-style of keeping track of the number of instances of RocksDB and
    // counting total sum of max_open_files.
    _instance_tracker: instance_tracker::InstanceTracker,
}

// DB was already Send+Sync. cf and read_options are const pointers using only functions in
// this file and safe to share across threads.
unsafe impl Send for RocksDB {}
unsafe impl Sync for RocksDB {}

impl RocksDB {
    /// Opens the database.
    ///
    /// `path` specifies location of the database.  It’s assumed that it has
    /// been resolved based on configuration in `store_config` and thus path
    /// configuration in `store_config` is ignored.
    ///
    /// `store_config` specifies other storage configuration such open files
    /// limit or whether to enable collection of statistics.
    ///
    /// `mode` specifies whether to open the database in read/write or read-only
    /// mode.  In the latter case, the database will not be created if it
    /// doesn’t exist nor any migrations will be performed if the database has
    /// database version different than expected.
    ///
    /// `temp` specifies whether the database is cold or hot which affects
    /// whether refcount merge operator is configured on reference counted
    /// column.
    pub fn open(
        path: &Path,
        store_config: &StoreConfig,
        mode: Mode,
        temp: Temperature,
    ) -> io::Result<Self> {
        let columns = DBCol::iter().collect_vec();
        Self::open_with_columns(path, store_config, mode, temp, &columns)
    }

    /// Opens the database with given set of column families configured.
    ///
    /// With cold storage, we will need to be able to configure the database
    /// with only a subset of columns.  The `columns` argument specifies which
    /// columns to configure in the database.
    ///
    /// Note that RocksDB is weird.  It’s not possible to open database in
    /// read/write mode without specifying all the column families existing in
    /// the database.  On the other hand, it’s not possible to open database in
    /// read-only mode while specifying column families which don’t exist.
    ///
    /// Furthermore, note that when opening in read/write mode, we configure
    /// RocksDB to create missing columns.
    ///
    /// With all that, it’s actually quite messy if at some point we’ll end up
    /// opening cold storage as hot since it’ll create all the missing columns.
    fn open_with_columns(
        path: &Path,
        store_config: &StoreConfig,
        mode: Mode,
        temp: Temperature,
        columns: &[DBCol],
    ) -> io::Result<Self> {
        static MAP: Mutex<BTreeMap<PathBuf, Arc<deserialized_column::Cache>>> =
            Mutex::new(BTreeMap::new());
        let mut guard = MAP.lock();
        let cache = guard
            .entry(path.to_path_buf())
            .or_insert_with(|| Arc::new(deserialized_column::Cache::enabled()));
        let mut counter = instance_tracker::InstanceTracker::try_new(store_config.max_open_files)
            .map_err(io::Error::other)?;
        let (db, db_opt) = Self::open_db(path, store_config, mode, temp, columns)?;
        // Reaching here means the open succeeded, so log it. On failure the `?`
        // above returns early and drops `counter` without logging open or close.
        counter.mark_opened();
        let cf_handles = Self::get_cf_handles(&db, columns);
        Ok(Self { db, db_opt, cf_handles, _instance_tracker: counter, cache: Arc::clone(cache) })
    }

    /// Disables TTL and periodic compactions on all column families.
    ///
    /// RocksDB defaults `ttl` to 30 days for leveled compaction, which marks
    /// every file older than that in a non-bottom level for compaction into
    /// the next level. The cold store is append-only and nothing in it
    /// expires, so these compactions do no useful work, and on hash-keyed
    /// columns each small old file overlaps the whole level below it,
    /// rewriting gigabytes to relocate megabytes (observed read-write
    /// amplification >500x). Set via `SetOptions` because the rocksdb crate
    /// does not expose `ttl` on `Options`; both are mutable CF options.
    ///
    /// Every `SetOptions` call persists a new OPTIONS file, which costs tens
    /// of milliseconds per column family, so this is only called by the
    /// opener on the final, long-lived cold store instance and not on the
    /// short-lived instances used for metadata checks and migrations.
    pub(crate) fn disable_age_based_compactions(&self) {
        for (col, cf) in self.cf_handles() {
            if let Err(err) =
                self.db.set_options_cf(cf, &[("ttl", "0"), ("periodic_compaction_seconds", "0")])
            {
                tracing::warn!(target: "db", %col, %err, "failed to disable ttl compaction");
            }
        }
    }

    /// Opens the database with given column families configured.
    fn open_db(
        path: &Path,
        store_config: &StoreConfig,
        mode: Mode,
        temp: Temperature,
        columns: &[DBCol],
    ) -> io::Result<(DB, Options)> {
        let options = rocksdb_options(store_config, mode, temp);
        let cfs = cf_descriptors(columns, store_config, temp);
        let db = if mode.read_only() {
            DB::open_cf_descriptors_read_only(&options, path, cfs, false)
        } else {
            DB::open_cf_descriptors(&options, path, cfs)
        }
        .map_err(|error| {
            // RocksDB only surfaces a terse low level error here (e.g.
            // `While reading file sequentially: <dir>/: Is a directory`). Log the
            // CURRENT/MANIFEST pointers before returning, since a failed start is
            // often rolled back to an older binary whose successful open rewrites
            // them and heals whatever tripped us up.
            log_rocksdb_open_failure(path, mode, &error);
            // Message from RocksDB's direct I/O probe in `DB::Open`
            // (db/db_impl/db_impl_open.cc). Re-check it when upgrading the
            // rocksdb crate; see the note next to the dependency in Cargo.toml.
            if error.as_ref().contains("Direct I/O is not supported") {
                let section = if temp == Temperature::Cold { "cold_store" } else { "store" };
                return io::Error::other(format!(
                    "{error}; the filesystem under {} does not support O_DIRECT, set \
                     {section}.rocksdb.use_direct_io_for_flush_and_compaction to false \
                     in config.json",
                    path.display()
                ));
            }
            io::Error::other(error)
        })?;
        if cfg!(feature = "single_thread_rocksdb") {
            // These have to be set after open db
            let mut env = Env::new().unwrap();
            env.set_bottom_priority_background_threads(0);
            env.set_high_priority_background_threads(0);
            env.set_low_priority_background_threads(0);
            env.set_background_threads(0);
            println!("Disabled all background threads in rocksdb");
        }
        Ok((db, options))
    }

    /// Returns mapping from [`DBCol`] to cf handle used with RocksDB calls.
    ///
    /// The mapping is created for column families given in the `columns` list
    /// only.  All other columns will map to `None`.
    ///
    /// ## Safety
    ///
    /// This function is safe but using the returned mapping safely requires
    /// that it does not outlive `db` and that `db` is not modified.  The safety
    /// relies on `db` returning stable mapping for column families.
    fn get_cf_handles(
        db: &DB,
        columns: &[DBCol],
    ) -> enum_map::EnumMap<DBCol, Option<std::ptr::NonNull<ColumnFamily>>> {
        let mut cf_handles = enum_map::EnumMap::default();
        for col in columns.iter().copied() {
            let ptr = db
                .cf_handle(&col_name(col))
                .and_then(|cf| std::ptr::NonNull::new(cf as *const _ as *mut _))
                .unwrap_or_else(|| panic!("Missing cf handle for {col}"));
            cf_handles[col] = Some(ptr);
        }
        cf_handles
    }

    /// Returns column family handler to use with RocsDB for given column.
    ///
    /// If the database has not been setup to access given column, panics if
    /// debug assertions are enabled or returns an error otherwise.
    ///
    /// ## Safety
    ///
    /// This function is safe so long as `db` field has not been modified since
    /// `cf_handles` mapping has been constructed.  We technically should mark
    /// this function unsafe but to improve ergonomics we didn’t.  This is an
    /// internal method so hopefully the implementation knows what it’s doing.
    fn cf_handle(&self, col: DBCol) -> &ColumnFamily {
        if let Some(ptr) = self.cf_handles[col] {
            // SAFETY: The pointers are valid so long as self.db is valid.
            unsafe { ptr.as_ref() }
        } else if cfg!(debug_assertions) {
            panic!("The database instance isn’t setup to access {col}");
        } else {
            panic!("{col}: column family handle missing");
        }
    }

    /// Returns iterator over all column families and their handles.
    ///
    /// This is kind of like iterating over all [`DBCol`] variants and calling
    /// [`Self::cf_handle`] except this method takes care of properly filtering
    /// out column families that the database instance isn’t setup to handle.
    ///
    /// ## Safety
    ///
    /// This function is safe so long as `db` field has not been modified since
    /// `cf_handles` mapping has been constructed.  We technically should mark
    /// this function unsafe but to improve ergonomics we didn’t.  This is an
    /// internal method so hopefully the implementation knows what it’s doing.
    fn cf_handles(&self) -> impl Iterator<Item = (DBCol, &ColumnFamily)> {
        self.cf_handles.iter().filter_map(|(col, ptr)| {
            if let Some(ptr) = *ptr {
                // SAFETY: The pointers are valid so long as self.db is valid.
                Some((col, unsafe { ptr.as_ref() }))
            } else {
                None
            }
        })
    }

    /// Iterates over rocksDB storage.
    /// You can optionally specify the bounds to limit the range over which it will iterate.
    /// You can specify EITHER the prefix, OR lower/upper bounds.
    /// Upper bound value is not included in the iteration.
    /// Specifying both prefix and lower & upper bounds will result in undetermined behavior.
    fn iter_raw_bytes_internal<'a>(
        &'a self,
        col: DBCol,
        prefix: Option<&[u8]>,
        lower_bound: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
    ) -> RocksDBIterator<'a> {
        let cf_handle = self.cf_handle(col);
        let mut read_options = rocksdb_read_options();
        if prefix.is_some() && (lower_bound.is_some() || upper_bound.is_some()) {
            panic!("Cannot iterate both with prefix and lower/upper bounds at the same time.");
        }
        if let Some(prefix) = prefix {
            read_options.set_iterate_range(::rocksdb::PrefixRange(prefix));
            // Note: prefix_same_as_start doesn’t do anything for us.  It takes
            // effect only if prefix extractor is configured for the column
            // family which is something we’re not doing.  Setting this option
            // is therefore pointless.
            //     read_options.set_prefix_same_as_start(true);
        }
        if let Some(lower_bound) = lower_bound {
            read_options.set_iterate_lower_bound(lower_bound);
        }
        if let Some(upper_bound) = upper_bound {
            read_options.set_iterate_upper_bound(upper_bound);
        }
        let iter = self.db.iterator_cf_opt(cf_handle, read_options, IteratorMode::Start);
        RocksDBIterator::new(iter)
    }
}

struct RocksDBIterator<'a> {
    creation_time: Instant,
    iter: rocksdb::DBIteratorWithThreadMode<'a, DB>,
}

impl<'a> RocksDBIterator<'a> {
    fn new(iter: rocksdb::DBIteratorWithThreadMode<'a, DB>) -> Self {
        ROCKS_CURRENT_ITERATORS.inc();
        Self { creation_time: Instant::now(), iter }
    }
}

impl<'a> Drop for RocksDBIterator<'a> {
    fn drop(&mut self) {
        let elapsed = self.creation_time.elapsed().as_secs_f64();
        if elapsed > 30.0 {
            tracing::warn!(
                target: "store::db::rocksdb",
                elapsed,
                backtrace = %std::backtrace::Backtrace::force_capture(),
                "rocksdb iterator held open for a long time (may cause excessive disk usage)"
            );
        }
        ROCKS_ITERATOR_TIME_HISTOGRAM.observe(elapsed);
        ROCKS_CURRENT_ITERATORS.dec();
    }
}

impl<'a> Iterator for RocksDBIterator<'a> {
    type Item = (Box<[u8]>, Box<[u8]>);

    fn next(&mut self) -> Option<Self::Item> {
        match self.iter.next()? {
            Ok(item) => Some(item),
            Err(err) => panic!("RocksDB iterator next failed: {err}"),
        }
    }
}

impl<'a> std::iter::FusedIterator for RocksDBIterator<'a> {}

impl RocksDB {
    /// Returns ranges of keys in a given column family.
    ///
    /// In other words, returns the smallest and largest key in the column.  If
    /// the column is empty, returns `None`.
    fn get_cf_key_range(
        &self,
        cf_handle: &ColumnFamily,
    ) -> Result<Option<std::ops::RangeInclusive<Box<[u8]>>>, ::rocksdb::Error> {
        let range = {
            let mut iter = self.db.iterator_cf(cf_handle, IteratorMode::Start);
            let start = iter.next().transpose()?;
            iter.set_mode(IteratorMode::End);
            let end = iter.next().transpose()?;
            (start, end)
        };
        match range {
            (Some(start), Some(end)) => Ok(Some(start.0..=end.0)),
            (None, None) => Ok(None),
            _ => unreachable!(),
        }
    }

    pub fn compact_column(&self, col: DBCol) {
        let none = Option::<&[u8]>::None;
        tracing::info!(target: "store::db::rocksdb", col = %col, "compacting a column");
        self.db.compact_range_cf(self.cf_handle(col), none, none);
    }

    #[tracing::instrument(
        target = "store::db::rocksdb",
        level = "trace",
        "RocksDB::build_write_batch",
        skip_all,
        fields(transaction.ops.len = transaction.ops.len()),
    )]
    fn build_write_batch(&self, transaction: DBTransaction) -> WriteBatch {
        let mut batch = WriteBatch::default();
        for op in transaction.ops {
            match op {
                DBOp::Set { col, key, value } => {
                    batch.put_cf(self.cf_handle(col), key, value);
                }
                DBOp::Insert { col, key, value } => {
                    if cfg!(debug_assertions) {
                        if let Some(old_value) = self.get_raw_bytes(col, &key) {
                            super::assert_no_overwrite(col, &key, &value, &*old_value)
                        }
                    }
                    batch.put_cf(self.cf_handle(col), key, value);
                }
                DBOp::UpdateRefcount { col, key, value } => {
                    batch.merge_cf(self.cf_handle(col), key, value);
                }
                DBOp::Delete { col, key } => {
                    batch.delete_cf(self.cf_handle(col), key);
                }
                DBOp::DeleteAll { col } => {
                    let cf_handle = self.cf_handle(col);
                    let range = self
                        .get_cf_key_range(cf_handle)
                        .unwrap_or_else(|err| panic!("{col}: failed to get key range: {err}"));
                    if let Some(range) = range {
                        batch.delete_range_cf(cf_handle, range.start(), range.end());
                        // delete_range_cf deletes ["begin_key", "end_key"), so need one more delete
                        batch.delete_cf(cf_handle, range.end())
                    }
                }
                DBOp::DeleteRange { col, from, to } => {
                    batch.delete_range_cf(self.cf_handle(col), from, to);
                }
            }
        }
        batch
    }
}

impl Database for RocksDB {
    fn get_raw_bytes(&self, col: DBCol, key: &[u8]) -> Option<DBSlice<'_>> {
        let timer = metrics::DATABASE_OP_LATENCY_HIST
            .with_label_values::<&str>(&["get", col.into()])
            .start_timer();
        let read_options = rocksdb_read_options();
        let result = self
            .db
            .get_pinned_cf_opt(self.cf_handle(col), key, &read_options)
            .unwrap_or_else(|err| panic!("{col}: get_pinned_cf_opt failed: {err}"))
            .map(DBSlice::from_rocksdb_slice);
        timer.observe_duration();
        result
    }

    fn iter_raw_bytes(&self, col: DBCol) -> DBIterator<'_> {
        Box::new(self.iter_raw_bytes_internal(col, None, None, None))
    }

    fn iter(&self, col: DBCol) -> DBIterator<'_> {
        refcount::iter_with_rc_logic(col, self.iter_raw_bytes_internal(col, None, None, None))
    }

    fn iter_prefix(&self, col: DBCol, key_prefix: &[u8]) -> DBIterator<'_> {
        let iter = self.iter_raw_bytes_internal(col, Some(key_prefix), None, None);
        refcount::iter_with_rc_logic(col, iter)
    }

    fn iter_range<'a>(
        &'a self,
        col: DBCol,
        lower_bound: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
    ) -> DBIterator<'a> {
        let iter = self.iter_raw_bytes_internal(col, None, lower_bound, upper_bound);
        refcount::iter_with_rc_logic(col, iter)
    }

    #[tracing::instrument(
        target = "store::db::rocksdb",
        level = "trace",
        "RocksDB::write",
        skip_all
    )]
    fn write(&self, transaction: DBTransaction) {
        let write_batch_start = std::time::Instant::now();
        let batch = self.build_write_batch(transaction);
        let elapsed = write_batch_start.elapsed();
        if elapsed.as_secs_f32() > 0.15 {
            tracing::debug!(
                target = "store::db::rocksdb",
                message = "making a write batch took a very long time, make smaller transactions",
                ?elapsed,
                backtrace = %std::backtrace::Backtrace::force_capture()
            );
        }
        self.db.write(batch).unwrap_or_else(|err| panic!("RocksDB::write failed: {err}"));
    }

    #[tracing::instrument(
        target = "store::db::rocksdb",
        level = "info",
        "RocksDB::compact",
        skip_all
    )]
    fn compact(&self) {
        for col in DBCol::iter() {
            self.compact_column(col);
        }
    }

    #[tracing::instrument(
        target = "store::db::rocksdb",
        level = "debug",
        "RocksDB::flush",
        skip_all
    )]
    fn flush(&self) {
        // Need to iterator over all CFs because the normal `flush()` only
        // flushes the default column family.
        for col in DBCol::iter() {
            self.db
                .flush_cf(self.cf_handle(col))
                .unwrap_or_else(|err| panic!("{col}: flush_cf failed: {err}"));
        }
    }

    /// Trying to get
    /// 1. RocksDB statistics
    /// 2. Selected RocksDB properties for column families
    fn get_store_statistics(&self) -> Option<StoreStatistics> {
        let mut result = StoreStatistics { data: vec![] };
        if let Some(stats_str) = self.db_opt.get_statistics() {
            if let Err(err) = parse_statistics(&stats_str, &mut result) {
                tracing::warn!(target: "store", ?err, "failed to parse store statistics");
            }
        }
        self.get_cf_statistics(&mut result);
        if result.data.is_empty() { None } else { Some(result) }
    }

    #[tracing::instrument(
        target = "store::db::rocksdb",
        level = "debug",
        "RocksDB::create_checkpoint",
        skip_all,
        fields(path = %path.display()),
    )]
    fn create_checkpoint(
        &self,
        path: &std::path::Path,
        columns_to_keep: Option<&[DBCol]>,
    ) -> anyhow::Result<()> {
        let cp = ::rocksdb::checkpoint::Checkpoint::new(&self.db)?;
        cp.create_checkpoint(path)
            .with_context(|| format!("failed to create checkpoint at {}", path.display()))?;

        let Some(columns_to_keep) = columns_to_keep else {
            return Ok(());
        };
        // For this operation (drop CF) we use the default RocksDB configuration.
        let default_store_config = StoreConfig::default();
        let opts = common_rocksdb_options(&default_store_config.rocksdb);
        let cfs =
            cf_descriptors(&DBCol::iter().collect_vec(), &default_store_config, Temperature::Hot);
        let mut db = DB::open_cf_descriptors(&opts, path, cfs)
            .with_context(|| format!("failed to open checkpoint at {}", path.display()))?;
        for col in DBCol::iter() {
            if !columns_to_keep.contains(&col) {
                if col == DBCol::DbVersion {
                    // We need to keep DbVersion because it's expected to be there when
                    // we check the metadata in DBOpener::get_metadata()
                    tracing::debug!(
                        target: "store::db::rocksdb",
                        "create_checkpoint called with columns to keep not including DBCol::DbVersion, including it anyway"
                    );
                    continue;
                }
                db.drop_cf(col_name(col)).with_context(|| {
                    format!(
                        "failed to drop column family {:?} from checkpoint at {}",
                        col,
                        path.display()
                    )
                })?;
            }
        }
        Ok(())
    }

    fn deserialized_column_cache(&self) -> Arc<deserialized_column::Cache> {
        Arc::clone(&self.cache)
    }
}

/// Logs the `CURRENT` pointer and the `MANIFEST` it references after
/// [`RocksDB::open_db`] fails to open the instance.
///
/// RocksDB's own error is a terse low level IO error (for example
/// `While reading file sequentially: <dir>/: Is a directory`) that doesn't say
/// what is broken on disk, and a failed start is often rolled back to an older
/// binary whose successful open rewrites `CURRENT`/`MANIFEST` - healing the bad
/// state before anyone can inspect it. `CURRENT` is a tiny file naming the live
/// manifest, so reading it (and stat-ing that manifest) is cheap regardless of
/// database size and is the usual explanation for a failed open.
fn log_rocksdb_open_failure(path: &Path, mode: Mode, error: &::rocksdb::Error) {
    let current = std::fs::read_to_string(path.join("CURRENT"));
    let manifest = current.as_ref().ok().map(|content| {
        let name = content.trim_end_matches('\n');
        match std::fs::metadata(path.join(name)) {
            Ok(meta) => format!("{name:?} (len={}, is_file={})", meta.len(), meta.is_file()),
            Err(err) => format!("{name:?} (unreadable: {err})"),
        }
    });
    tracing::error!(
        target: "db",
        path = %path.display(),
        ?mode,
        %error,
        current = ?current,
        ?manifest,
        "failed to open rocksdb instance",
    );
}

fn cf_descriptors(
    columns: &[DBCol],
    store_config: &StoreConfig,
    temp: Temperature,
) -> Vec<rocksdb::ColumnFamilyDescriptor> {
    columns
        .iter()
        .copied()
        .map(|col| {
            rocksdb::ColumnFamilyDescriptor::new(
                col_name(col),
                rocksdb_column_options(col, store_config, temp),
            )
        })
        .collect::<Vec<_>>()
}

/// DB level options
fn common_rocksdb_options(rocksdb_config: &RocksDbConfig) -> Options {
    let RocksDbConfig {
        bytes_per_sync,
        wal_bytes_per_sync,
        enable_pipelined_write,
        write_buffer_size,
        max_bytes_for_level_base,
        max_total_wal_size,
        parallelism,
        use_direct_io_for_flush_and_compaction: _,
        compaction_readahead_size: _,
        soft_pending_compaction_bytes_limit: _,
        hard_pending_compaction_bytes_limit: _,
        cf_high_load_overrides: _,
        cf_medium_load_overrides: _,
        cf_low_load_overrides: _,
    } = rocksdb_config;

    let mut opts = Options::default();

    set_compression_options(&mut opts);
    opts.set_use_fsync(false);
    opts.set_keep_log_file_num(1);
    opts.set_bytes_per_sync(bytes_per_sync.as_u64());
    opts.set_wal_bytes_per_sync(wal_bytes_per_sync.as_u64());
    opts.set_enable_pipelined_write(*enable_pipelined_write);
    opts.set_write_buffer_size(write_buffer_size.as_u64() as usize);
    opts.set_max_bytes_for_level_base(max_bytes_for_level_base.as_u64());
    opts.set_max_total_wal_size(max_total_wal_size.as_u64());

    if cfg!(feature = "single_thread_rocksdb") {
        opts.set_disable_auto_compactions(true);
        opts.set_max_background_jobs(0);
        opts.set_stats_dump_period_sec(0);
        opts.set_stats_persist_period_sec(0);
        opts.set_level_zero_slowdown_writes_trigger(-1);
        opts.set_level_zero_file_num_compaction_trigger(-1);
        opts.set_level_zero_stop_writes_trigger(100000000);
    } else {
        let parallelism =
            parallelism.unwrap_or_else(|| std::cmp::max(1, num_cpus::get() as i32 / 2));
        opts.increase_parallelism(parallelism);
        // `max_subcompactions` is a DB-level option in RocksDB (it is ignored
        // on column family options). It lets a compaction out of level 0,
        // which cannot run next to another one, use several threads.
        opts.set_max_subcompactions(rocksdb_config.max_subcompactions());
    }
    opts
}

fn rocksdb_options(store_config: &StoreConfig, mode: Mode, temp: Temperature) -> Options {
    let mut opts = common_rocksdb_options(&store_config.rocksdb);
    opts.create_missing_column_families(mode.read_write());
    opts.create_if_missing(mode.can_create());
    opts.set_max_open_files(store_config.max_open_files.try_into().unwrap_or(i32::MAX));
    // TODO(mina86): Perhaps enable statistics even in read-only mode?
    if mode.read_write() && store_config.enable_statistics {
        // Rust API doesn't permit choosing stats level. The default stats level
        // is `kExceptDetailedTimers`, which is described as: "Collects all
        // stats except time inside mutex lock AND time spent on compression."
        opts.enable_statistics();
        // Disabling dumping stats to files because the stats are exported to
        // Prometheus.
        opts.set_stats_persist_period_sec(0);
        opts.set_stats_dump_period_sec(0);
    }

    // Write SST files produced by flush and compaction with O_DIRECT, keeping
    // them out of the page cache. On by default for the cold store, which is
    // append-only and typically lives on high-latency disks where the page
    // cache is of little use; off for the hot store, where freshly written
    // data is read back soon. Requires filesystem support (ext4, xfs).
    let direct_io = store_config
        .rocksdb
        .use_direct_io_for_flush_and_compaction
        .unwrap_or(temp == Temperature::Cold);
    opts.set_use_direct_io_for_flush_and_compaction(direct_io);

    // `compaction_readahead_size` is a DB-level option in RocksDB (it is
    // ignored on column family options). We don't set `use_direct_reads`, so
    // compaction input reads are buffered: RocksDB issues this as a readahead(2)
    // hint, and on Linux caps it at the device's `max_sectors_kb`. The cold
    // store defaults to 32 MiB; the hot store keeps RocksDB's default.
    let readahead = store_config
        .rocksdb
        .compaction_readahead_size
        .or_else(|| (temp == Temperature::Cold).then(|| bytesize::ByteSize::mib(32)));
    if let Some(readahead) = readahead {
        opts.set_compaction_readahead_size(readahead.as_u64() as usize);
    }

    opts
}

fn rocksdb_read_options() -> ReadOptions {
    let mut read_options = ReadOptions::default();
    read_options.set_verify_checksums(false);
    read_options
}

/// If true then we enable caching of index blocks inside block cache
fn use_block_cache_for_index_and_filter_blocks(db_col: DBCol) -> bool {
    match db_col {
        DBCol::FlatState => false,
        _ => true,
    }
}

fn rocksdb_block_based_options(store_config: &StoreConfig, db_col: DBCol) -> BlockBasedOptions {
    let cache_size = store_config.col_cache_size(db_col);

    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_block_size(store_config.block_size.as_u64().try_into().unwrap());
    // We create block_cache for each of the columns, so the total cache size is (num_of_columns - 2) * 32MiB
    // Plus the 128MiB from FlatState and 512MiB from State columns
    block_opts.set_block_cache(&Cache::new_lru_cache(cache_size.as_u64().try_into().unwrap()));
    if use_block_cache_for_index_and_filter_blocks(db_col) {
        block_opts.set_pin_l0_filter_and_index_blocks_in_cache(true);
        block_opts.set_cache_index_and_filter_blocks(true);
    } else {
        block_opts.set_cache_index_and_filter_blocks(false);
    }
    block_opts.set_bloom_filter(10.0, true);

    block_opts
}

fn rocksdb_column_options(col: DBCol, store_config: &StoreConfig, temp: Temperature) -> Options {
    let mut opts = Options::default();
    set_compression_options(&mut opts);
    opts.set_level_compaction_dynamic_level_bytes(true);
    opts.set_block_based_table_factory(&rocksdb_block_based_options(store_config, col));

    if temp == Temperature::Hot && col.is_rc() {
        let merge =
            move |key: &[u8], existing: Option<&[u8]>, operands: &::rocksdb::MergeOperands| {
                RocksDB::refcount_merge(col, key, existing, operands)
            };
        opts.set_merge_operator("refcount merge", merge, merge);
        opts.set_compaction_filter("empty value filter", RocksDB::empty_value_compaction_filter);
    }

    // Column specific settings
    let RocksDbCfConfig {
        memtable_memory_budget,
        level_zero_file_num_compaction_trigger,
        level_zero_slowdown_writes_trigger,
        level_zero_stop_writes_trigger,
        // DB-level option, set in `common_rocksdb_options`.
        max_subcompactions: _,
        target_file_size_base,
        max_write_buffer_number,
    } = RocksDbCfConfig::resolve_for_column(col, &store_config.rocksdb);

    // Note that this function changes a lot of RocksDB parameters including:
    //      write_buffer_size = memtable_memory_budget / 4
    //      min_write_buffer_number_to_merge = 2
    //      max_write_buffer_number = 6
    //      level0_file_num_compaction_trigger = 2
    //      target_file_size_base = memtable_memory_budget / 8
    //      max_bytes_for_level_base = memtable_memory_budget
    //      compaction_style = kCompactionStyleLevel
    // Also it sets compression_per_level in a way that the first 2 levels have no compression and
    // the rest use LZ4 compression.
    // See the implementation here:
    //      https://github.com/facebook/rocksdb/blob/c18c4a081c74251798ad2a1abf83bad417518481/options/options.cc#L588.
    opts.optimize_level_style_compaction(memtable_memory_budget.as_u64() as usize);
    opts.set_level_zero_file_num_compaction_trigger(level_zero_file_num_compaction_trigger);
    opts.set_level_zero_slowdown_writes_trigger(level_zero_slowdown_writes_trigger);
    opts.set_level_zero_stop_writes_trigger(level_zero_stop_writes_trigger);
    opts.set_target_file_size_base(target_file_size_base.as_u64());
    opts.set_max_write_buffer_number(max_write_buffer_number);

    // Compaction-debt write stalls. RocksDB's defaults (soft 64 GiB, hard
    // 256 GiB) are sized for OLTP-style databases and are easily exceeded on
    // the multi-TB, append-only cold store whenever the engine reshapes the
    // LSM (e.g. after a RocksDB upgrade), which freezes the cold store loop
    // for no benefit. The cold store defaults to 512 GiB / 2 TiB: a transient
    // compaction wave never stops the loop, a genuinely runaway backlog still
    // does. The hot store keeps RocksDB's defaults.
    let cold = temp == Temperature::Cold;
    let soft = store_config
        .rocksdb
        .soft_pending_compaction_bytes_limit
        .or_else(|| cold.then(|| bytesize::ByteSize::gib(512)));
    let hard = store_config
        .rocksdb
        .hard_pending_compaction_bytes_limit
        .or_else(|| cold.then(|| bytesize::ByteSize::tib(2)));
    if let Some(soft) = soft {
        opts.set_soft_pending_compaction_bytes_limit(soft.as_u64() as usize);
    }
    if let Some(hard) = hard {
        opts.set_hard_pending_compaction_bytes_limit(hard.as_u64() as usize);
    }

    opts
}

fn set_compression_options(opts: &mut Options) {
    opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
    opts.set_bottommost_compression_type(rocksdb::DBCompressionType::Zstd);
    // RocksDB documentation says that 16KB is a typical dictionary size.
    // We've empirically tuned the dictionary size to twice of that 'typical' size.
    // Having train data size x100 from dictionary size is a recommendation from RocksDB.
    // See: https://rocksdb.org/blog/2021/05/31/dictionary-compression.html?utm_source=dbplatz
    let dict_size = 2 * 16384;
    let max_train_bytes = dict_size * 100;
    // We use default parameters of RocksDB here:
    //      window_bits is -14 and is unused (Zlib-specific parameter),
    //      compression_level is 32767 meaning the default compression level for ZSTD,
    //      compression_strategy is 0 and is unused (Zlib-specific parameter).
    // See: https://github.com/facebook/rocksdb/blob/main/include/rocksdb/advanced_options.h#L176:
    opts.set_bottommost_compression_options(
        /*window_bits */ -14, /*compression_level */ 32767,
        /*compression_strategy */ 0, dict_size, /*enabled */ true,
    );
    opts.set_bottommost_zstd_max_train_bytes(max_train_bytes, true);
}

impl RocksDB {
    /// Blocks until all RocksDB instances (usually 0 or 1) gracefully shutdown.
    pub fn block_until_all_instances_are_dropped() {
        instance_tracker::block_until_all_instances_are_closed();
    }

    /// Returns metadata of the database or `None` if the db doesn’t exist.
    pub(crate) fn get_metadata(
        path: &Path,
        config: &StoreConfig,
    ) -> io::Result<Option<metadata::DbMetadata>> {
        if !path.join("CURRENT").is_file() {
            return Ok(None);
        }
        // Specify only DBCol::DbVersion.  It’s ok to open db in read-only mode
        // without specifying all column families but it’s an error to provide
        // a descriptor for a column family which doesn’t exist.  This allows us
        // to read the version without modifying the database before we figure
        // out if there are any necessary migrations to perform.
        let cols = [DBCol::DbVersion];
        let db = Self::open_with_columns(path, config, Mode::ReadOnly, Temperature::Hot, &cols)?;
        Ok(Some(metadata::DbMetadata::read(&db)))
    }

    /// Gets every int property in CF_PROPERTY_NAMES for every column in DBCol.
    fn get_cf_statistics(&self, result: &mut StoreStatistics) {
        for prop_name in &*CF_PROPERTY_NAMES {
            let values = self
                .cf_handles()
                .filter_map(|(col, handle)| {
                    let prop = self.db.property_int_value_cf(handle, prop_name);
                    Some(StatsValue::ColumnValue(col, prop.ok()?? as i64))
                })
                .collect::<Vec<_>>();
            if !values.is_empty() {
                // TODO(mina86): Once const_str_from_utf8 is stabilized we might
                // be able convert this runtime UTF-8 validation into const.
                let stat_name = prop_name.to_str().unwrap();
                result.data.push((stat_name.to_string(), values));
            }
        }
    }

    /// Deletes all data in `cols`. This should also remove all sst files
    pub fn clear_cols(&mut self, cols: &[DBCol]) -> anyhow::Result<()> {
        for col in cols {
            self.db
                .drop_cf(col_name(*col))
                .with_context(|| format!("failed to drop column family {:?}", col,))?;
        }
        Ok(())
    }
}

impl RocksDB {
    /// Merge adds refcounts, zero refcount becomes empty value.
    /// Empty values get filtered by get methods, and removed by compaction.
    pub(crate) fn refcount_merge(
        col: DBCol,
        _new_key: &[u8],
        existing: Option<&[u8]>,
        operands: &::rocksdb::MergeOperands,
    ) -> Option<Vec<u8>> {
        Some(refcount::refcount_merge(col, existing, operands))
    }

    /// Compaction filter for DBCol::State
    pub(crate) fn empty_value_compaction_filter(
        _level: u32,
        _key: &[u8],
        value: &[u8],
    ) -> Decision {
        if value.is_empty() { Decision::Remove } else { Decision::Keep }
    }
}

impl Drop for RocksDB {
    fn drop(&mut self) {
        if cfg!(feature = "single_thread_rocksdb") {
            // RocksDB with only one thread stuck on wait some condition var
            // Turn on additional threads to proceed
            let mut env = Env::new().unwrap();
            env.set_background_threads(4);
        }
        self.db.cancel_all_background_work(true);
    }
}

/// Parses a string containing RocksDB statistics.
/// Results are added into provided 'result' parameter.
fn parse_statistics(
    statistics: &str,
    result: &mut StoreStatistics,
) -> Result<(), Box<dyn std::error::Error>> {
    // Statistics are given one per line.
    for line in statistics.lines() {
        // Each line follows one of two formats:
        // 1) <stat_name> COUNT : <value>
        // 2) <stat_name> P50 : <value> P90 : <value> COUNT : <value> SUM : <value>
        // Each line gets split into words and we parse statistics according to this format.
        if let Some((stat_name, words)) = line.split_once(' ') {
            let mut values = vec![];
            let mut words = words.split(" : ").flat_map(|v| v.split(" "));
            while let (Some(key), Some(val)) = (words.next(), words.next()) {
                match key {
                    "COUNT" => values.push(StatsValue::Count(val.parse::<i64>()?)),
                    "SUM" => values.push(StatsValue::Sum(val.parse::<i64>()?)),
                    p if p.starts_with("P") => values.push(StatsValue::Percentile(
                        key[1..].parse::<u32>()?,
                        val.parse::<f64>()?,
                    )),
                    _ => {
                        tracing::warn!(target: "stats", %key, %line, "unsupported stats value");
                    }
                }
            }
            // We push some stats to result, even if later parsing will fail.
            result.data.push((stat_name.to_string(), values));
        }
    }
    Ok(())
}

/// Returns name of a RocksDB column family corresponding to given column.
///
/// Historically we used `col##` names (with `##` being index of the column).
/// We have since deprecated this convention.  All future column families are
/// named the same as the variant of the [`DBCol`] enum.
fn col_name(col: DBCol) -> &'static str {
    match col {
        DBCol::DbVersion => "col0",
        DBCol::BlockMisc => "col1",
        DBCol::Block => "col2",
        DBCol::BlockHeader => "col3",
        DBCol::BlockHeight => "col4",
        DBCol::State => "col5",
        DBCol::ChunkExtra => "col6",
        DBCol::_TransactionResult => "col7",
        DBCol::OutgoingReceipts => "col8",
        DBCol::IncomingReceipts => "col9",
        DBCol::_Peers => "col10",
        DBCol::EpochInfo => "col11",
        DBCol::BlockInfo => "col12",
        DBCol::Chunks => "col13",
        DBCol::PartialChunks => "col14",
        DBCol::BlocksToCatchup => "col15",
        DBCol::StateDlInfos => "col16",
        DBCol::ChallengedBlocks => "col17",
        DBCol::StateHeaders => "col18",
        DBCol::InvalidChunks => "col19",
        DBCol::_BlockExtra => "col20",
        DBCol::BlockPerHeight => "col21",
        DBCol::StateParts => "col22",
        DBCol::EpochStart => "col23",
        DBCol::_AccountAnnouncements => "col24",
        DBCol::NextBlockHashes => "col25",
        DBCol::EpochLightClientBlocks => "col26",
        DBCol::_ReceiptIdToShardId => "col27",
        DBCol::_NextBlockWithNewChunk => "col28",
        DBCol::_LastBlockWithNewChunk => "col29",
        DBCol::PeerComponent => "col30",
        DBCol::ComponentEdges => "col31",
        DBCol::LastComponentNonce => "col32",
        DBCol::Transactions => "col33",
        DBCol::_ChunkPerHeightShard => "col34",
        DBCol::StateChanges => "col35",
        DBCol::BlockRefCount => "col36",
        DBCol::TrieChanges => "col37",
        DBCol::BlockMerkleTree => "col38",
        DBCol::ChunkHashesByHeight => "col39",
        DBCol::BlockOrdinal => "col40",
        DBCol::_GCCount => "col41",
        DBCol::OutcomeIds => "col42",
        DBCol::_TransactionRefCount => "col43",
        DBCol::ProcessedBlockHeights => "col44",
        DBCol::Receipts => "col45",
        DBCol::CachedContractCode => "col46",
        DBCol::EpochValidatorInfo => "col47",
        DBCol::HeaderHashesByHeight => "col48",
        DBCol::StateChangesForSplitStates => "col49",
        // If you’re adding a new column, do *not* create a new case for it.
        // All new columns are handled by this default case:
        #[allow(unreachable_patterns)]
        _ => <&str>::from(col),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Database, StatsValue};
    use crate::{DBCol, NodeStorage, StoreStatistics};
    use assert_matches::assert_matches;

    unsafe fn convert_db_to_rocksdb<'a>(db: &'a dyn Database) -> &'a RocksDB {
        let ptr = db as *const _ as *const RocksDB;
        unsafe { &*ptr }
    }

    #[test]
    fn rocksdb_merge_sanity() {
        let (_tmp_dir, opener) = NodeStorage::test_opener();
        let store = opener.open().unwrap().get_hot_store();
        let database = store.database();
        let rocksdb = unsafe { convert_db_to_rocksdb(database) };
        assert_eq!(store.get(DBCol::State, &[1; 8]), None);
        {
            let mut store_update = store.store_update();
            store_update.increment_refcount(DBCol::State, &[1; 8], &[1]);
            store_update.commit();
        }
        {
            let mut store_update = store.store_update();
            store_update.increment_refcount(DBCol::State, &[1; 8], &[1]);
            store_update.commit();
        }
        assert_eq!(store.get(DBCol::State, &[1; 8]).as_deref(), Some(&[1][..]));
        assert_eq!(
            rocksdb.get_raw_bytes(DBCol::State, &[1; 8]).as_deref(),
            Some(&[1, 2, 0, 0, 0, 0, 0, 0, 0][..])
        );
        {
            let mut store_update = store.store_update();
            store_update.decrement_refcount(DBCol::State, &[1; 8]);
            store_update.commit();
        }
        assert_eq!(store.get(DBCol::State, &[1; 8]).as_deref(), Some(&[1][..]));
        assert_eq!(
            rocksdb.get_raw_bytes(DBCol::State, &[1; 8]).as_deref(),
            Some(&[1, 1, 0, 0, 0, 0, 0, 0, 0][..])
        );
        {
            let mut store_update = store.store_update();
            store_update.decrement_refcount(DBCol::State, &[1; 8]);
            store_update.commit();
        }
        // Refcount goes to 0 -> get() returns None
        assert_eq!(store.get(DBCol::State, &[1; 8]), None);
        // Internally there is an empty value
        assert_eq!(rocksdb.get_raw_bytes(DBCol::State, &[1; 8]).as_deref(), Some(&[][..]));

        // single_thread_rocksdb makes compact hang forever
        if !cfg!(feature = "single_thread_rocksdb") {
            let none = Option::<&[u8]>::None;
            let cf = rocksdb.cf_handle(DBCol::State);

            // I’m not sure why but we need to run compaction twice.  If we run
            // it only once, we end up with an empty value for the key.  This is
            // surprising because I assumed that compaction filter would discard
            // empty values.
            rocksdb.db.compact_range_cf(cf, none, none);
            assert_eq!(rocksdb.get_raw_bytes(DBCol::State, &[1; 8]).as_deref(), Some(&[][..]));
            assert_eq!(store.get(DBCol::State, &[1; 8]), None);

            rocksdb.db.compact_range_cf(cf, none, none);
            assert_eq!(rocksdb.get_raw_bytes(DBCol::State, &[1; 8]), None);
            assert_eq!(store.get(DBCol::State, &[1; 8]), None);
        }
    }

    /// Reads a DB option from the OPTIONS file RocksDB writes when it opens
    /// the database, i.e. the value the database really runs with.
    fn effective_db_option(rocksdb: &RocksDB, name: &str) -> String {
        let options_file = std::fs::read_dir(rocksdb.db.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name().unwrap().to_str().is_some_and(|name| name.starts_with("OPTIONS-"))
            })
            .max()
            .expect("no OPTIONS file");
        let options = std::fs::read_to_string(options_file).unwrap();
        let db_options = options.split("[CFOptions").next().unwrap();
        let prefix = format!("{name}=");
        db_options
            .lines()
            .find_map(|line| line.trim().strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("{name} is not in the DB options"))
            .to_string()
    }

    /// `max_subcompactions` is a DB-level option: check that the value asked
    /// for in the config reaches the open database.
    #[test]
    fn test_max_subcompactions_is_effective() {
        // Not set with single_thread_rocksdb: subcompactions are extra threads.
        if cfg!(feature = "single_thread_rocksdb") {
            return;
        }
        let open = |config: &StoreConfig| {
            let dir = tempfile::tempdir().unwrap();
            let storage = NodeStorage::opener(dir.path(), config, None, None).open().unwrap();
            let store = storage.get_hot_store();
            let rocksdb = unsafe { convert_db_to_rocksdb(store.database()) };
            effective_db_option(rocksdb, "max_subcompactions")
        };

        let mut config = StoreConfig::test_config();
        assert_eq!(open(&config), "2");

        config.rocksdb.cf_high_load_overrides = Some(crate::config::RocksDbCfOverrides {
            max_subcompactions: Some(5),
            ..Default::default()
        });
        assert_eq!(open(&config), "5");
    }

    #[test]
    fn test_parse_statistics() {
        let statistics = "rocksdb.cold.file.read.count COUNT : 999\n\
         rocksdb.db.get.micros P50 : 9.171086 P95 : 222.678751 P99 : 549.611652 P100 : 45816.000000 COUNT : 917578 SUM : 38313754";
        let mut result = StoreStatistics { data: vec![] };
        let parse_result = parse_statistics(statistics, &mut result);
        // We should be able to parse stats and the result should be Ok(()).
        parse_result.unwrap();
        assert_eq!(
            result,
            StoreStatistics {
                data: vec![
                    ("rocksdb.cold.file.read.count".to_string(), vec![StatsValue::Count(999)]),
                    (
                        "rocksdb.db.get.micros".to_string(),
                        vec![
                            StatsValue::Percentile(50, 9.171086),
                            StatsValue::Percentile(95, 222.678751),
                            StatsValue::Percentile(99, 549.611652),
                            StatsValue::Percentile(100, 45816.0),
                            StatsValue::Count(917578),
                            StatsValue::Sum(38313754)
                        ]
                    )
                ]
            }
        );
    }

    #[test]
    fn test_delete_range() {
        let store = NodeStorage::test_opener().1.open().unwrap().get_hot_store();
        let keys = [vec![0], vec![1], vec![2], vec![3]];
        let column = DBCol::Block;

        let mut store_update = store.store_update();
        for key in &keys {
            store_update.insert(column, key.clone(), vec![42]);
        }
        store_update.commit();

        let mut store_update = store.store_update();
        store_update.delete_range(column, &keys[1], &keys[3]);
        store_update.commit();

        assert_matches!(store.exists(column, &keys[0]), true);
        assert_matches!(store.exists(column, &keys[1]), false);
        assert_matches!(store.exists(column, &keys[2]), false);
        assert_matches!(store.exists(column, &keys[3]), true);
    }
}
