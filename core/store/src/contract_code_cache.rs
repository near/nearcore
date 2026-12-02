use crate::metrics;
use near_cache::{BackgroundJobSpawner, LruFileCache};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives_core::code::ContractCode;
use std::fmt;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

/// Raw code of the contracts this node has seen, one file per code hash.
///
/// The cache is never a source of truth. The trie decides which code an
/// account has, the cache only supplies the bytes for a code hash. Every read
/// checks the bytes against the hash, so a damaged file is a miss and never
/// wrong code.
///
/// Unlike compiled contracts, raw code does not depend on the protocol or the
/// binary version, so the entries stay valid across upgrades.
///
/// Cloning is cheap, the clones share the same directory.
#[derive(Clone, Default)]
pub struct ContractCodeCache {
    /// `None` when the cache is disabled.
    files: Option<Arc<LruFileCache<CryptoHash>>>,
}

impl fmt::Debug for ContractCodeCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContractCodeCache").finish_non_exhaustive()
    }
}

impl ContractCodeCache {
    /// A cache that holds nothing.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Opens the cache in the directory at `path`, creating it if needed.
    ///
    /// `max_bytes` is the maximum total size of the code kept in the cache.
    /// Zero disables the cache.
    pub fn open(path: &Path, max_bytes: u64, bg_spawner: BackgroundJobSpawner) -> io::Result<Self> {
        if max_bytes == 0 {
            return Ok(Self::disabled());
        }
        let files = LruFileCache::open("contract_code", path, max_bytes, bg_spawner)?;
        Ok(Self { files: Some(Arc::new(files)) })
    }

    /// The code for `code_hash`, if the cache has it.
    pub fn get(&self, code_hash: &CryptoHash) -> Option<ContractCode> {
        let files = self.files.as_ref()?;
        let code = match files.read(code_hash) {
            Ok(Some(code)) => code,
            Ok(None) => {
                metrics::CONTRACT_CODE_CACHE_MISSES.inc();
                return None;
            }
            Err(err) => {
                tracing::debug!(
                    target: "store",
                    %code_hash,
                    err = &err as &dyn std::error::Error,
                    "failed to read contract code cache file"
                );
                metrics::CONTRACT_CODE_CACHE_MISSES.inc();
                return None;
            }
        };
        let actual_hash = hash(&code);
        if actual_hash != *code_hash {
            // `put` does not replace an existing file, so the file stays until
            // it is evicted or the cache is emptied.
            // TODO: remove the file here, so that the next `put` writes the
            // right code. `LruFileCache` can't remove a single file yet.
            tracing::debug!(
                target: "store",
                %code_hash,
                %actual_hash,
                "contract code cache file does not match its hash"
            );
            metrics::CONTRACT_CODE_CACHE_HASH_MISMATCHES.inc();
            metrics::CONTRACT_CODE_CACHE_MISSES.inc();
            return None;
        }
        files.touch(code_hash);
        metrics::CONTRACT_CODE_CACHE_HITS.inc();
        Some(ContractCode::new(code, Some(*code_hash)))
    }

    /// Stores `code`. If the cache already has a file for its code hash, marks
    /// it as recently used instead.
    ///
    /// Failures are logged and otherwise ignored.
    pub fn put(&self, code: &ContractCode) {
        let Some(files) = &self.files else {
            return;
        };
        let code_hash = code.hash();
        let has_file = files.has(code_hash).unwrap_or(false);
        if has_file {
            files.touch(code_hash);
            return;
        }
        if let Err(err) = write_code(files, code) {
            tracing::debug!(
                target: "store",
                code_hash = %code.hash(),
                err = &err as &dyn std::error::Error,
                "failed to write contract code cache file"
            );
            metrics::CONTRACT_CODE_CACHE_PUT_FAILURES.inc();
            return;
        }
        metrics::CONTRACT_CODE_CACHE_PUTS.inc();
    }

    /// Marks the code for `code_hash` as recently used. The cache evicts the
    /// least recently used code first.
    pub fn touch(&self, code_hash: &CryptoHash) {
        if let Some(files) = &self.files {
            files.touch(code_hash);
        }
    }
}

fn write_code(files: &LruFileCache<CryptoHash>, code: &ContractCode) -> io::Result<()> {
    let bytes = code.code();
    let weight = bytes.len() as u64;
    let mut file = files.create_file(code.hash())?;
    file.write_all(bytes)?;
    files.commit_file(file, weight)
}

#[cfg(test)]
mod tests {
    use super::*;
    use near_cache::noop_background_spawner;
    use std::fs;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn open_cache(dir: &TempDir, max_bytes: u64) -> ContractCodeCache {
        let path = dir.path().join("contract.code");
        ContractCodeCache::open(&path, max_bytes, noop_background_spawner()).unwrap()
    }

    fn code_file_path(dir: &TempDir, code: &ContractCode) -> PathBuf {
        dir.path().join("contract.code").join(code.hash().to_string())
    }

    #[test]
    fn get_returns_the_code_that_was_put() {
        let dir = TempDir::new().unwrap();
        let cache = open_cache(&dir, 1 << 20);
        let code = ContractCode::new(vec![1, 2, 3], None);
        assert!(cache.get(code.hash()).is_none());

        cache.put(&code);

        let cached = cache.get(code.hash()).unwrap();
        assert_eq!(cached.hash(), code.hash());
        assert_eq!(cached.code(), code.code());
    }

    #[test]
    fn code_survives_reopening_the_cache() {
        let dir = TempDir::new().unwrap();
        let code = ContractCode::new(vec![1, 2, 3], None);
        open_cache(&dir, 1 << 20).put(&code);

        let reopened = open_cache(&dir, 1 << 20);

        assert_eq!(reopened.get(code.hash()).unwrap().code(), code.code());
    }

    /// A file whose content does not match its name is a miss. `put` does not
    /// replace an existing file, so it stays a miss.
    #[test]
    fn damaged_file_is_a_miss_and_put_keeps_it() {
        let dir = TempDir::new().unwrap();
        let cache = open_cache(&dir, 1 << 20);
        let code = ContractCode::new(vec![1, 2, 3], None);
        cache.put(&code);
        fs::write(code_file_path(&dir, &code), [4, 5, 6]).unwrap();

        assert!(cache.get(code.hash()).is_none());

        cache.put(&code);
        assert!(cache.get(code.hash()).is_none());
    }

    #[test]
    fn least_recently_used_code_is_evicted() {
        let dir = TempDir::new().unwrap();
        // Room for two of the three contracts.
        let cache = open_cache(&dir, 250);
        let first = ContractCode::new(vec![1; 100], None);
        let second = ContractCode::new(vec![2; 100], None);
        let third = ContractCode::new(vec![3; 100], None);
        cache.put(&first);
        cache.put(&second);
        // Reading `first` makes `second` the least recently used.
        assert!(cache.get(first.hash()).is_some());

        cache.put(&third);

        assert!(cache.get(first.hash()).is_some());
        assert!(cache.get(second.hash()).is_none());
        assert!(cache.get(third.hash()).is_some());
    }

    #[test]
    fn touched_code_is_kept_over_older_code() {
        let dir = TempDir::new().unwrap();
        // Room for two of the three contracts.
        let cache = open_cache(&dir, 250);
        let first = ContractCode::new(vec![1; 100], None);
        let second = ContractCode::new(vec![2; 100], None);
        let third = ContractCode::new(vec![3; 100], None);
        cache.put(&first);
        cache.put(&second);
        cache.touch(first.hash());

        cache.put(&third);

        assert!(cache.get(first.hash()).is_some());
        assert!(cache.get(second.hash()).is_none());
        assert!(cache.get(third.hash()).is_some());
    }

    #[test]
    fn put_of_cached_code_marks_it_as_recently_used() {
        let dir = TempDir::new().unwrap();
        // Room for two of the three contracts.
        let cache = open_cache(&dir, 250);
        let first = ContractCode::new(vec![1; 100], None);
        let second = ContractCode::new(vec![2; 100], None);
        let third = ContractCode::new(vec![3; 100], None);
        cache.put(&first);
        cache.put(&second);
        cache.put(&first);

        cache.put(&third);

        assert!(cache.get(first.hash()).is_some());
        assert!(cache.get(second.hash()).is_none());
        assert!(cache.get(third.hash()).is_some());
    }

    #[test]
    fn zero_size_disables_the_cache() {
        let dir = TempDir::new().unwrap();
        let cache = open_cache(&dir, 0);
        let code = ContractCode::new(vec![1, 2, 3], None);

        cache.put(&code);

        assert!(cache.get(code.hash()).is_none());
        assert!(!dir.path().join("contract.code").exists());
    }

    #[test]
    fn disabled_cache_holds_nothing() {
        let cache = ContractCodeCache::disabled();
        let code = ContractCode::new(vec![1, 2, 3], None);

        cache.put(&code);

        assert!(cache.get(code.hash()).is_none());
    }
}
