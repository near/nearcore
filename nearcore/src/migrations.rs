use crate::NearConfig;
use near_store::db::ColdDB;
use near_store::db::metadata::{DB_VERSION, DbVersion, MIN_SUPPORTED_DB_VERSION};
use near_store::{DBCol, Store};
use std::path::Path;

mod epoch_info_aggregator_layout;
mod epoch_info_aggregator_rows;

#[cfg(feature = "test_features")]
pub use epoch_info_aggregator_rows::test_only_migrate_54_to_55;

pub(super) struct Migrator<'a> {
    config: &'a NearConfig,
    home_dir: &'a Path,
}

impl<'a> Migrator<'a> {
    pub fn new(config: &'a NearConfig, home_dir: &'a Path) -> Self {
        Self { config, home_dir }
    }
}

impl<'a> near_store::StoreMigrator for Migrator<'a> {
    fn check_support(&self, version: DbVersion) -> Result<(), &'static str> {
        match version {
            // Each arm names the latest release that migrates these versions.
            0..=26 => Err("1.26"),
            27..=31 => Err("1.34"),
            32..=44 => Err("2.10"),
            45..MIN_SUPPORTED_DB_VERSION => Err("2.15"),
            MIN_SUPPORTED_DB_VERSION..DB_VERSION => Ok(()),
            _ => unreachable!(),
        }
    }

    fn migrate(
        &self,
        hot_store: &Store,
        _cold_db: Option<&ColdDB>,
        version: DbVersion,
        is_snapshot: bool,
    ) -> anyhow::Result<()> {
        match version {
            0..MIN_SUPPORTED_DB_VERSION => unreachable!(),
            51 => migrate_51_to_52(hot_store),
            52 => Ok(()), // DBCol::ExternalCallTransactions column added, no need to perform a migration
            53 => epoch_info_aggregator_layout::migrate_53_to_54(hot_store),
            54 => epoch_info_aggregator_rows::migrate_54_to_55(
                hot_store,
                &self.config.genesis.config,
                self.home_dir,
                is_snapshot,
            ),
            DB_VERSION.. => unreachable!(),
        }
    }
}

/// Migrates the database from version 51 to 52.
///
/// Deletes the contents of `DBCol::_AccountAnnouncements`. AnnounceAccounts were
/// removed in favor of AccountData, so the column is no longer read or written.
///
/// Hot store only: the column is not copied to cold storage.
fn migrate_51_to_52(hot_store: &Store) -> anyhow::Result<()> {
    tracing::info!(target: "migrations", "starting migration from DB version 51 to 52");

    let mut store_update = hot_store.store_update();
    store_update.delete_all(DBCol::_AccountAnnouncements);
    store_update.commit();

    tracing::info!(target: "migrations", "completed migration from DB version 51 to 52");
    Ok(())
}

/// Key of the single `AggregatedEpochStats` in `DBCol::EpochInfo` before DB version 55.
pub const AGGREGATOR_KEY: &[u8] = b"AGGREGATOR";

#[cfg(test)]
mod migrate_51_to_52_tests {
    use super::migrate_51_to_52;
    use near_store::{DBCol, NodeStorage, Store};
    use tempfile::TempDir;

    /// Backed by RocksDB rather than the in-memory test store, since only RocksDB
    /// implements `delete_all` as a range delete over the column's keys.
    fn open_hot_store() -> (TempDir, Store) {
        let (dir, opener) = NodeStorage::test_opener();
        let store = opener.open().unwrap().get_hot_store();
        (dir, store)
    }

    #[test]
    fn deletes_account_announcements() {
        let (_dir, store) = open_hot_store();
        let mut store_update = store.store_update();
        for account_id in ["alice.near", "bob.near", "carol.near"] {
            store_update.set(DBCol::_AccountAnnouncements, account_id.as_bytes(), b"announcement");
        }
        store_update.commit();

        migrate_51_to_52(&store).unwrap();

        assert_eq!(store.iter(DBCol::_AccountAnnouncements).count(), 0);
    }

    #[test]
    fn migrates_an_empty_column() {
        let (_dir, store) = open_hot_store();
        migrate_51_to_52(&store).unwrap();
    }
}

#[cfg(test)]
mod check_support_tests {
    use super::Migrator;
    use crate::config::load_test_config;
    use near_chain_configs::Genesis;
    use near_network::tcp;
    use near_store::StoreMigrator;
    use near_store::db::metadata::{DB_VERSION, MIN_SUPPORTED_DB_VERSION};

    #[test]
    fn names_the_release_that_migrates_a_too_old_version() {
        let genesis = Genesis::test(vec!["test0".parse().unwrap()], 1);
        let config = load_test_config("test0", tcp::ListenerAddr::reserve_for_test(), genesis);
        let home_dir = tempfile::tempdir().unwrap();
        let migrator = Migrator::new(&config, home_dir.path());

        assert_eq!(migrator.check_support(26), Err("1.26"));
        assert_eq!(migrator.check_support(27), Err("1.34"));
        assert_eq!(migrator.check_support(31), Err("1.34"));
        assert_eq!(migrator.check_support(32), Err("2.10"));
        assert_eq!(migrator.check_support(44), Err("2.10"));
        assert_eq!(migrator.check_support(45), Err("2.15"));
        assert_eq!(migrator.check_support(MIN_SUPPORTED_DB_VERSION - 1), Err("2.15"));
        assert_eq!(migrator.check_support(MIN_SUPPORTED_DB_VERSION), Ok(()));
        assert_eq!(migrator.check_support(DB_VERSION - 1), Ok(()));
    }
}
