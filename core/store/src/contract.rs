use crate::{ContractCodeCache, TrieStorage, metrics};
use near_primitives::errors::{MissingTrieValue, StorageError};
use near_primitives::hash::CryptoHash;
use near_primitives::stateless_validation::contract_distribution::{CodeHash, ContractUpdates};
use near_primitives_core::code::ContractCode;
use parking_lot::Mutex;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ContractType {
    /// Local contract, deployed to a specific account
    Local,
    /// Global contract
    Global,
}

/// Tracks deployments of this contract.
#[derive(Clone)]
struct DeployedContract {
    /// The deployed contract
    code: ContractCode,
    /// List of all types with which this contract was deployed.
    types: BTreeSet<ContractType>,
}

/// Tracks the uncommitted and committed deployments and calls to contracts, while applying the receipts in a chunk.
///
/// Provides methods to record deployments as uncommitted and then commit or rollback them.
/// Committing deployments appends them to a committed list and rollback clears the uncommitted list.
/// The contract calls and committed deployments are retrieved by calling `finalize`.
#[derive(Default)]
struct ContractsTracker {
    /// During an apply of a single chunk contracts may be deployed through the
    /// `Action::DeployContract`.
    ///
    /// Unfortunately `TrieStorage` does not have a way to write to the underlying storage, and the
    /// `TrieUpdate` will only write the contract once the whole transaction is committed at the
    /// end of the chunk's apply.
    ///
    /// As a temporary work-around while we're still involving `Trie` for `ContractCode` storage,
    /// we'll keep a list of such deployed contracts here. Once the contracts are no longer part of
    /// The State this field should be removed, and the `Storage::store` function should be
    /// adjusted to write out the contract into the relevant part of the database immediately
    /// (without going through transactional storage operations and such).
    uncommitted_deploys: BTreeMap<CodeHash, DeployedContract>,

    /// Deployments moved from `uncommitted_deploys` by calling `commit`.
    /// These are returned from `finalize`.
    committed_deploys: BTreeMap<CodeHash, DeployedContract>,

    /// List of code-hashes for the contracts called.
    ///
    /// We do not distinguish between committed and uncommitted calls, because we need
    /// to record all calls to validate both successful and failing function calls.
    contract_calls: HashSet<CodeHash>,
}

impl ContractsTracker {
    fn get(&self, code_hash: CodeHash) -> Option<ContractCode> {
        self.uncommitted_deploys
            .get(&code_hash)
            .or_else(|| self.committed_deploys.get(&code_hash))
            .map(|contract| {
                ContractCode::new(contract.code.code().to_vec(), Some(code_hash.into()))
            })
    }

    fn call(&mut self, code_hash: CodeHash) {
        self.contract_calls.insert(code_hash);
    }

    /// A tracker that has the same deployments, and no calls.
    fn clone_deploys(&self) -> Self {
        Self {
            uncommitted_deploys: self.uncommitted_deploys.clone(),
            committed_deploys: self.committed_deploys.clone(),
            contract_calls: HashSet::new(),
        }
    }

    fn deploy(&mut self, code: ContractCode, contract_type: ContractType) {
        let deployed_contract =
            DeployedContract { code, types: std::iter::once(contract_type).collect() };
        Self::add_deployed_contract(deployed_contract, &mut self.uncommitted_deploys);
    }

    /// Add a DeployedContract to the given BTreeMap.
    /// If the map already contains a DeployedContract for this contract hash, it merges the two structs by merging the `types` lists.
    fn add_deployed_contract(
        deploys: DeployedContract,
        map: &mut BTreeMap<CodeHash, DeployedContract>,
    ) {
        match map.entry((*deploys.code.hash()).into()) {
            Entry::Vacant(vacant_entry) => {
                vacant_entry.insert(deploys);
            }
            Entry::Occupied(mut occupied_entry) => {
                occupied_entry.get_mut().types.extend(deploys.types);
            }
        }
    }

    /// Rollback the uncommitted deployments.
    fn rollback_deploys(&mut self) {
        self.uncommitted_deploys.clear();
    }

    /// Commits the uncommitted deployments by moving them to the set of committed deployments and clearing the uncommitted list.
    fn commit_deploys(&mut self) {
        let deploys = std::mem::take(&mut self.uncommitted_deploys);
        for (_code_hash, deployed) in deploys {
            Self::add_deployed_contract(deployed, &mut self.committed_deploys);
        }
    }

    /// Finalizes this tracker and returns the calls and committed deployments.
    /// The contract_deploys field doesn't contain deployed global contracts, those are distributed separately.
    fn finalize(mut self) -> ContractUpdates {
        let contract_deploys = self
            .committed_deploys
            .into_values()
            .filter_map(|deployed| {
                if deployed.types.iter().all(|t| *t == ContractType::Global) {
                    // Global contracts are distributed using a different mechanism, don't include them in contract_deploys
                    None
                } else {
                    Some(deployed.code)
                }
            })
            .collect();

        ContractUpdates {
            contract_accesses: std::mem::take(&mut self.contract_calls),
            contract_deploys,
        }
    }
}

/// Reads contract code from the trie by its hash, falling back to the node's
/// contract code cache when the trie does not have it.
///
/// Cloning is cheap.
#[derive(Clone)]
pub struct ContractStorage {
    storage: Arc<dyn TrieStorage>,
    /// Cache for the raw contract code. It's useful for stateless validators,
    /// since state witnesses don't contain the code of existing contracts. The
    /// cache is populated with:
    /// * Contract Code that was requested and merged into the StateWitness
    /// * Contract Code of freshly deployed contracts that are available in the
    ///   StateWitness.
    code_cache: ContractCodeCache,
    /// Tracker that tracks the contract calls and committed/uncommitted deployments.
    ///
    /// Calling `finalize`` on any instance of `ContractStorage` will finalize the tracker and
    /// replace the value of this field with `None`, so it is not usable after that.
    tracker: Arc<Mutex<Option<ContractsTracker>>>,
}

impl ContractStorage {
    pub fn new(storage: Arc<dyn TrieStorage>, code_cache: ContractCodeCache) -> Self {
        Self {
            storage,
            code_cache,
            tracker: Arc::new(Mutex::new(Some(ContractsTracker::default()))),
        }
    }

    /// A storage over the same trie storage that sees the same contract deployments, committed or
    /// not, and has no record of calls and no link to this one. It lets the chunk producer run
    /// a contract that was deployed in a chunk that is applied, but not saved yet.
    pub fn clone_deploys(&self) -> Self {
        let tracker = self.tracker.lock().as_ref().map(ContractsTracker::clone_deploys);
        Self {
            storage: Arc::clone(&self.storage),
            code_cache: self.code_cache.clone(),
            tracker: Arc::new(Mutex::new(Some(tracker.unwrap_or_default()))),
        }
    }

    /// Retrieves the contract code by its hash.
    ///
    /// This is called when preparing (eg. compiling) the contract for execution optimistically, and
    /// the function call for the returned contract may not be included in the currently applied chunk.
    /// Thus, the `record_call` method should also be called to indicate that the calling the contract
    /// is actually included in the chunk application.
    ///
    /// The code is looked up in the uncommitted and committed deploys, then in
    /// the trie, then in the contract code cache.
    pub fn get(&self, code_hash: CryptoHash) -> Option<ContractCode> {
        {
            let guard = self.tracker.lock();
            // The tracker may be finalized before the receipt preparation pipeline calls this function.
            // In this case we should skip checking the tracker and directly read from the storage.
            // This does not affect correctness: the tracker is finalized when the chunk apply is
            // done, and the result of a pipeline task that is still running then is never used.
            if let Some(tracker) = guard.as_ref()
                && let Some(contract) = tracker.get(code_hash.into())
            {
                return Some(ContractCode::new(contract.code().to_vec(), Some(code_hash)));
            }
        }

        match self.storage.retrieve_raw_bytes(&code_hash) {
            Ok(raw_code) => {
                let code = ContractCode::new(raw_code.to_vec(), Some(code_hash));
                self.code_cache.put(&code);
                Some(code)
            }
            Err(StorageError::MissingTrieValue(MissingTrieValue { context, hash: _ })) => {
                if let Some(code) = self.code_cache.get(&code_hash) {
                    return Some(code);
                }
                metrics::STORAGE_MISSING_CONTRACTS_COUNT
                    .with_label_values(&[context.metrics_label()])
                    .inc();
                None
            }
            Err(_) => None,
        }
    }

    /// Records a call to a contract by code-hash.
    ///
    /// This is used to capture the contracts that are called when applying a chunk.
    pub fn record_call(&self, code_hash: CryptoHash) {
        let mut guard = self.tracker.lock();
        let tracker = guard.as_mut().expect("must not be called after finalizing");
        tracker.call(code_hash.into());
    }

    /// Marks the code as recently used in the contract code cache.
    pub fn touch(&self, code_hash: CryptoHash) {
        self.code_cache.touch(&code_hash);
    }

    /// Stores the contract code as an uncommitted deploy.
    ///
    /// Subsequent calls to `get` will return the code that was stored here. Calling `rollback_deploys` clears
    /// this uncommitted deploy and calling `commit_deploys` moves it to the committed list.
    pub fn record_deploy(&self, code: ContractCode) {
        let mut guard = self.tracker.lock();
        let tracker = guard.as_mut().expect("must not be called after finalizing");
        tracker.deploy(code, ContractType::Local);
    }

    /// Same as record_deploy, used for global contracts.
    pub fn record_global_contract_deploy(&self, code: ContractCode) {
        let mut guard = self.tracker.lock();
        let tracker = guard.as_mut().expect("must not be called after finalizing");
        tracker.deploy(code, ContractType::Global);
    }

    /// Commits the uncommitted recording of contract deployments.
    ///
    /// Note that there can be multiple calls to `commit_deploys`. Each commit moves the uncommitted deployments
    /// to the committed list and clears the uncommitted list.
    pub(crate) fn commit_deploys(&self) {
        let mut guard = self.tracker.lock();
        let tracker = guard.as_mut().expect("must not be called after finalizing");
        tracker.commit_deploys();
    }

    /// Rolls back the uncommitted recording of contract deployments.
    ///
    /// Note that there can be multiple calls to `rollback_deploys`. Each rollback clears the uncommitted deployments
    /// but does not modify the list of committed deployments.
    pub(crate) fn rollback_deploys(&self) {
        let mut guard = self.tracker.lock();
        let tracker = guard.as_mut().expect("must not be called after finalizing");
        tracker.rollback_deploys();
    }

    /// Finalizes this instance and returns the list of contract calls and committed deployments recorded so far.
    ///
    /// It also finalizes and destructs the inner `ContractsTracker` so there must be no other deployments or
    /// calls to contracts after this returns.
    ///
    /// NOTE: The same contract may be deployed multiple times to different accounts. Thus, if a contract that was previously
    /// deployed to an account is now deployed to a different account, we still include the contract in the list of `contracts_deployed`.
    /// This can be optimized later by checking if the deployed contract already exists in the storage and excluding from the returned list.
    /// NOTE: Contract_deploys doesn't contain deployed global contracts, those are distributed separately.
    pub(crate) fn finalize(self) -> ContractUpdates {
        let tracker = self.tracker.lock().take();
        let tracker = tracker.expect("finalize must be called only once");
        for deployed in tracker.committed_deploys.values() {
            self.code_cache.put(&deployed.code);
        }
        tracker.finalize()
    }
}

#[cfg(test)]
mod tests {
    use crate::{ContractCodeCache, TrieStorage, contract::ContractStorage};
    use itertools::Itertools;
    use near_cache::noop_background_spawner;
    use near_primitives::{
        errors::{MissingTrieValue, MissingTrieValueContext, StorageError},
        hash::CryptoHash,
        stateless_validation::contract_distribution::CodeHash,
    };
    use near_primitives_core::code::ContractCode;
    use std::{
        collections::{HashMap, HashSet},
        sync::Arc,
    };
    use tempfile::TempDir;

    struct MockTrieStorage {
        store: HashMap<CryptoHash, Arc<[u8]>>,
    }

    impl MockTrieStorage {
        fn new() -> Self {
            Self { store: HashMap::new() }
        }

        fn insert(&mut self, hash: CryptoHash, data: Arc<[u8]>) {
            self.store.insert(hash, data);
        }
    }

    impl TrieStorage for MockTrieStorage {
        fn retrieve_raw_bytes(&self, hash: &CryptoHash) -> Result<Arc<[u8]>, StorageError> {
            match self.store.get(hash) {
                Some(data) => Ok(data.clone()),
                None => Err(StorageError::MissingTrieValue(MissingTrieValue {
                    context: MissingTrieValueContext::TrieStorage,
                    hash: *hash,
                })),
            }
        }
    }

    fn empty_contract_storage() -> ContractStorage {
        ContractStorage::new(Arc::new(MockTrieStorage::new()), ContractCodeCache::disabled())
    }

    /// Tests a scenario with old (already existing in the storage) and new contracts and finalizing after rolling back some deploys and committing others.
    #[test]
    fn test_contract_storage_finalize_after_rollback_and_commit() {
        let contracts = (0..4).map(|i| ContractCode::new(vec![i], None)).collect_vec();
        let (old_contracts, new_contracts) = contracts.split_at(2);

        // Insert old contracts (already deployed contracts) into the storage.
        let mut mock_storage = MockTrieStorage::new();
        for contract in old_contracts {
            mock_storage.insert(*contract.hash(), contract.code().to_vec().into());
        }

        let contract_storage =
            ContractStorage::new(Arc::new(mock_storage), ContractCodeCache::disabled());

        contract_storage.record_deploy(old_contracts[0].clone_for_tests());
        contract_storage.record_deploy(new_contracts[0].clone_for_tests());

        contract_storage.record_call(*old_contracts[0].hash());
        contract_storage.record_call(*new_contracts[0].hash());

        contract_storage.rollback_deploys();

        contract_storage.record_deploy(old_contracts[1].clone_for_tests());
        contract_storage.record_deploy(new_contracts[1].clone_for_tests());

        contract_storage.record_call(*old_contracts[1].hash());
        contract_storage.record_call(*new_contracts[1].hash());

        contract_storage.commit_deploys();

        let updates = contract_storage.finalize();
        assert_eq!(
            updates.contract_accesses,
            HashSet::from_iter(vec![
                CodeHash(*old_contracts[0].hash()),
                CodeHash(*old_contracts[1].hash()),
                CodeHash(*new_contracts[0].hash()),
                CodeHash(*new_contracts[1].hash())
            ])
        );
        assert_eq!(
            updates.contract_deploy_hashes(),
            HashSet::from_iter(vec![
                CodeHash(*old_contracts[1].hash()),
                CodeHash(*new_contracts[1].hash())
            ])
        );
    }

    /// Tests a scenario with old (already existing in the storage) and new contracts and calling `get` after committing some deploys.
    #[test]
    fn test_contract_storage_get_after_new_deploys_and_commit() {
        let contracts = (0..4).map(|i| ContractCode::new(vec![i], None)).collect_vec();
        let (old_contracts, new_contracts) = contracts.split_at(2);

        // Insert old contracts (already deployed contracts) into the storage.
        let mut mock_storage = MockTrieStorage::new();
        for contract in old_contracts {
            mock_storage.insert(*contract.hash(), contract.code().to_vec().into());
        }

        let contract_storage =
            ContractStorage::new(Arc::new(mock_storage), ContractCodeCache::disabled());

        // Only existing contracts should be returned by `get` before deploying the new ones.
        for contract in old_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        for contract in new_contracts {
            assert!(contract_storage.get(*contract.hash()).is_none());
        }

        contract_storage.record_deploy(new_contracts[0].clone_for_tests());
        contract_storage.record_deploy(new_contracts[1].clone_for_tests());

        // Make the same `get` calls before and after commit. Both should return the same results.

        for contract in old_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        for contract in new_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }

        contract_storage.commit_deploys();

        for contract in old_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        for contract in new_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
    }

    /// A clone for the chunk producer sees the contracts deployed so far, committed or not, and
    /// has no link to the original: later deploys and calls go to one of them only.
    #[test]
    fn test_contract_storage_clone_deploys() {
        let contracts = (0..3).map(|i| ContractCode::new(vec![i], None)).collect_vec();
        let contract_storage =
            ContractStorage::new(Arc::new(MockTrieStorage::new()), ContractCodeCache::disabled());
        contract_storage.record_deploy(contracts[0].clone_for_tests());
        contract_storage.commit_deploys();
        contract_storage.record_deploy(contracts[1].clone_for_tests());
        contract_storage.record_call(*contracts[0].hash());

        let clone = contract_storage.clone_deploys();

        for contract in &contracts[..2] {
            assert_eq!(clone.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        clone.record_deploy(contracts[2].clone_for_tests());
        assert!(contract_storage.get(*contracts[2].hash()).is_none());
        // Neither the calls nor the deployments of the original are in the clone's record.
        assert!(clone.finalize().contract_accesses.is_empty());
        contract_storage.rollback_deploys();
        assert_eq!(contract_storage.finalize().contract_accesses.len(), 1);
    }

    /// Tests a scenario with old (already existing in the storage) and new contracts and calling `get` after rolling back some deploys.
    #[test]
    fn test_contract_storage_get_after_new_deploys_and_rollback() {
        let contracts = (0..4).map(|i| ContractCode::new(vec![i], None)).collect_vec();
        let (old_contracts, new_contracts) = contracts.split_at(2);

        // Insert old contracts (already deployed contracts) into the storage.
        let mut mock_storage = MockTrieStorage::new();
        for contract in old_contracts {
            mock_storage.insert(*contract.hash(), contract.code().to_vec().into());
        }

        let contract_storage =
            ContractStorage::new(Arc::new(mock_storage), ContractCodeCache::disabled());

        contract_storage.record_deploy(new_contracts[0].clone_for_tests());
        contract_storage.record_deploy(new_contracts[1].clone_for_tests());

        // Make the same `get` calls before and after rollback. Calls before rollback return the new contracts
        // but those after rollback should return only the old contracts.

        for contract in old_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        for contract in new_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }

        contract_storage.rollback_deploys();

        for contract in old_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        for contract in new_contracts {
            assert!(contract_storage.get(*contract.hash()).is_none());
        }
    }

    /// Tests a scenario with existing and missing contracts, and calling `get` after finalizing the storage.
    #[test]
    fn test_contract_storage_get_after_finalize() {
        let contracts = (0..4).map(|i| ContractCode::new(vec![i], None)).collect_vec();
        let (existing_contracts, missing_contracts) = contracts.split_at(2);

        // Insert old contracts (already deployed contracts) into the storage.
        let mut mock_storage = MockTrieStorage::new();
        for contract in existing_contracts {
            mock_storage.insert(*contract.hash(), contract.code().to_vec().into());
        }

        let contract_storage =
            ContractStorage::new(Arc::new(mock_storage), ContractCodeCache::disabled());

        // Make the same `get` calls before and after finalizing the tracker.
        // Both should return the same results for existing and missing contracts.

        for contract in existing_contracts {
            assert_eq!(contract_storage.get(*contract.hash()).unwrap().hash(), contract.hash());
        }
        for contract in missing_contracts {
            assert!(contract_storage.get(*contract.hash()).is_none());
        }

        let contract_storage_clone = contract_storage.clone();
        let _ = contract_storage.finalize();

        for contract in existing_contracts {
            assert_eq!(
                contract_storage_clone.get(*contract.hash()).unwrap().hash(),
                contract.hash()
            );
        }
        for contract in missing_contracts {
            assert!(contract_storage_clone.get(*contract.hash()).is_none());
        }
    }

    /// A global contract is recorded in ContractTracker like a local deploy, but is filtered out of
    /// the `contract_deploys` broadcast.
    #[test]
    fn test_contract_storage_filters_global_deploys_from_broadcast() {
        let local = ContractCode::new(vec![1], None);
        let global = ContractCode::new(vec![2], None);
        let contract_storage = ContractStorage::new(
            Arc::new(MockTrieStorage { store: HashMap::new() }),
            ContractCodeCache::disabled(),
        );

        contract_storage.record_deploy(local.clone_for_tests());
        contract_storage.record_global_contract_deploy(global.clone_for_tests());
        contract_storage.commit_deploys();

        // Both contracts can be accessed from the contract storage.
        assert!(contract_storage.get(*local.hash()).is_some());
        assert!(contract_storage.get(*global.hash()).is_some());

        // Only the local deploy is broadcast to chunk validators.
        let updates = contract_storage.finalize();
        assert_eq!(
            updates.contract_deploy_hashes(),
            HashSet::from([CodeHash(*local.hash())]),
            "global contracts must not be re-broadcast as deploys"
        );
    }

    /// Deploys are keyed by code hash, so the same code deployed both to an account and as a
    /// global contract shares a single entry. The local deploy still has to be broadcast, no
    /// matter which order the two are recorded in or whether they land in the same commit.
    #[test]
    fn test_contract_storage_broadcasts_code_deployed_both_locally_and_globally() {
        let code = ContractCode::new(vec![1], None);
        let expected = HashSet::from([CodeHash(*code.hash())]);

        // Same commit, local deploy recorded first.
        let contract_storage = empty_contract_storage();
        contract_storage.record_deploy(code.clone_for_tests());
        contract_storage.record_global_contract_deploy(code.clone_for_tests());
        contract_storage.commit_deploys();
        assert_eq!(contract_storage.finalize().contract_deploy_hashes(), expected);

        // Same commit, global deploy recorded first.
        let contract_storage = empty_contract_storage();
        contract_storage.record_global_contract_deploy(code.clone_for_tests());
        contract_storage.record_deploy(code.clone_for_tests());
        contract_storage.commit_deploys();
        assert_eq!(contract_storage.finalize().contract_deploy_hashes(), expected);

        // Separate commits: the global deploy is already committed when the local one arrives.
        let contract_storage = empty_contract_storage();
        contract_storage.record_global_contract_deploy(code.clone_for_tests());
        contract_storage.commit_deploys();
        contract_storage.record_deploy(code.clone_for_tests());
        contract_storage.commit_deploys();
        assert_eq!(contract_storage.finalize().contract_deploy_hashes(), expected);
    }

    fn test_code_cache(dir: &TempDir) -> ContractCodeCache {
        let path = dir.path().join("contract.code");
        ContractCodeCache::open(&path, 1 << 20, noop_background_spawner()).unwrap()
    }

    /// Code read from the trie is put in the code cache. Code of an uncommitted
    /// deploy is not, as the deploy may still be rolled back.
    #[test]
    fn test_contract_storage_puts_trie_code_in_code_cache() {
        let in_trie = ContractCode::new(vec![1], None);
        let pending = ContractCode::new(vec![2], None);
        let mut mock_storage = MockTrieStorage::new();
        mock_storage.insert(*in_trie.hash(), in_trie.code().to_vec().into());
        let dir = TempDir::new().unwrap();
        let code_cache = test_code_cache(&dir);
        let contract_storage = ContractStorage::new(Arc::new(mock_storage), code_cache.clone());
        contract_storage.record_deploy(pending.clone_for_tests());

        assert!(contract_storage.get(*pending.hash()).is_some());
        assert!(code_cache.get(pending.hash()).is_none());

        assert!(contract_storage.get(*in_trie.hash()).is_some());
        assert_eq!(code_cache.get(in_trie.hash()).unwrap().code(), in_trie.code());
    }

    /// Code that the trie does not have is read from the code cache.
    #[test]
    fn test_contract_storage_reads_code_cache_when_trie_misses() {
        let cached = ContractCode::new(vec![1], None);
        let missing = ContractCode::new(vec![2], None);
        let dir = TempDir::new().unwrap();
        let code_cache = test_code_cache(&dir);
        code_cache.put(&cached);
        let contract_storage = ContractStorage::new(Arc::new(MockTrieStorage::new()), code_cache);

        let read = contract_storage.get(*cached.hash()).unwrap();
        assert_eq!(read.hash(), cached.hash());
        assert_eq!(read.code(), cached.code());
        assert!(contract_storage.get(*missing.hash()).is_none());
    }

    /// Finalizing puts the committed deploys, local and global, in the code
    /// cache, and leaves out the rolled back one.
    #[test]
    fn test_contract_storage_finalize_puts_committed_deploys_in_code_cache() {
        let local = ContractCode::new(vec![1], None);
        let global = ContractCode::new(vec![2], None);
        let rolled_back = ContractCode::new(vec![3], None);
        let dir = TempDir::new().unwrap();
        let code_cache = test_code_cache(&dir);
        let mock_storage = Arc::new(MockTrieStorage::new());
        let contract_storage = ContractStorage::new(mock_storage, code_cache.clone());

        contract_storage.record_deploy(rolled_back.clone_for_tests());
        contract_storage.rollback_deploys();
        contract_storage.record_deploy(local.clone_for_tests());
        contract_storage.record_global_contract_deploy(global.clone_for_tests());
        contract_storage.commit_deploys();
        assert!(code_cache.get(local.hash()).is_none(), "nothing is put before finalize");

        contract_storage.finalize();

        assert!(code_cache.get(local.hash()).is_some());
        assert!(code_cache.get(global.hash()).is_some());
        assert!(code_cache.get(rolled_back.hash()).is_none());
    }

    /// Touched code outlives code that was put in the cache after it.
    #[test]
    fn test_contract_storage_touch_keeps_code_in_code_cache() {
        let touched = ContractCode::new(vec![1; 100], None);
        let untouched = ContractCode::new(vec![2; 100], None);
        let newest = ContractCode::new(vec![3; 100], None);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("contract.code");
        // Room for two of the three contracts.
        let code_cache = ContractCodeCache::open(&path, 250, noop_background_spawner()).unwrap();
        let contract_storage =
            ContractStorage::new(Arc::new(MockTrieStorage::new()), code_cache.clone());
        code_cache.put(&touched);
        code_cache.put(&untouched);

        contract_storage.touch(*touched.hash());
        code_cache.put(&newest);

        assert!(code_cache.get(touched.hash()).is_some());
        assert!(code_cache.get(untouched.hash()).is_none());
        assert!(code_cache.get(newest.hash()).is_some());
    }
}
