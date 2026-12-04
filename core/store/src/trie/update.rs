pub use self::iterator::TrieUpdateIterator;
use super::{AccessOptions, OptimizedValueRef, Trie, TrieWithReadLock};
use crate::StorageError;
use crate::contract::ContractStorage;
use crate::trie::TrieAccess;
use crate::trie::{KeyLookupMode, TrieChanges};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::stateless_validation::contract_distribution::ContractUpdates;
use near_primitives::trie_key::{SmallKeyVec, TrieKey};
use near_primitives::types::{
    AccountId, RawStateChange, RawStateChanges, RawStateChangesWithTrieKey, StateChangeCause,
    StateRoot,
};
use near_primitives_core::code::ContractCode;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};

mod iterator;

#[derive(Clone)]
pub struct TrieKeyValueUpdate {
    pub trie_key: TrieKey,
    pub value: Option<Vec<u8>>,
}

/// key that was updated -> the update.
pub type TrieUpdates = BTreeMap<Vec<u8>, TrieKeyValueUpdate>;

/// Provides a way to access Storage and record changes with future commit.
/// TODO (#7327): rename to StateUpdate
pub struct TrieUpdate {
    pub trie: Trie,
    contract_storage: ContractStorage,
    contract_compilation_tracker: ContractCompilationTracker,
    committed: RawStateChanges,
    prospective: TrieUpdates,
}

static_assertions::assert_impl_all!(TrieUpdate: Send, Sync);

#[derive(Default, Clone)]
/// Code admitted during this chunk, including deferred or failed receipts.
///
/// Admission itself happens per receipt, pre-flight. This shared chunk-level
/// tracker carries the remaining budget between receipts and is used for
/// persisting the compilation status per hash, after all receipts of the chunk
/// were processed. Unlike deployments, compilation status updates are not
/// rolled back on failing receipts.
///
/// External calls have a budget of their own, so that calls that their
/// contracts refuse, which pay nothing, cannot use up the receipts' budget.
/// Admitted code is shared: code admitted for one is free for the other.
struct ContractCompilationTracker {
    compilations: BTreeSet<CryptoHash>,
    /// Bytes admitted for receipts.
    receipt_bytes: u64,
    /// Bytes admitted for external calls.
    external_call_bytes: u64,
    /// Whether a receipt was deferred for the receipts' budget. External calls
    /// that do not fit theirs leave it unset, as receipts still have their own.
    limit_reached: bool,
    allow_one_overrun: bool,
}

/// The compilations admitted in a chunk at some point, to go back to with
/// [`TrieUpdate::restore_contract_compilations`].
pub struct ContractCompilationCheckpoint(ContractCompilationTracker);

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ContractCompilationAdmission {
    Admitted,
    Deferred,
}

pub enum TrieUpdateValuePtr<'a> {
    Ref(&'a Trie, OptimizedValueRef),
    MemoryRef(&'a [u8]),
}

impl<'a> TrieUpdateValuePtr<'a> {
    /// Returns the length (in num bytes) of the value pointed by this pointer.
    pub fn len(&self) -> u32 {
        match self {
            TrieUpdateValuePtr::MemoryRef(value) => value.len() as u32,
            TrieUpdateValuePtr::Ref(_, value_ref) => value_ref.len() as u32,
        }
    }

    /// Returns the hash of the value pointed by this pointer.
    pub fn value_hash(&self) -> CryptoHash {
        match self {
            TrieUpdateValuePtr::MemoryRef(value) => hash(*value),
            TrieUpdateValuePtr::Ref(_, value_ref) => value_ref.value_hash(),
        }
    }

    pub fn deref_value(&self, opts: AccessOptions) -> Result<Vec<u8>, StorageError> {
        match self {
            TrieUpdateValuePtr::MemoryRef(value) => Ok(value.to_vec()),
            TrieUpdateValuePtr::Ref(trie, value_ref) => Ok(trie.deref_optimized(opts, value_ref)?),
        }
    }
}

/// Contains the result of trie updates generated during the finalization of [`TrieUpdate`].
pub struct TrieUpdateResult {
    pub trie: Trie,
    pub trie_changes: TrieChanges,
    pub state_changes: Vec<RawStateChangesWithTrieKey>,
    /// Contracts accessed and deployed while applying the chunk.
    pub contract_updates: ContractUpdates,
}

/// A `TrieUpdate` whose trie has a recording budget set, from
/// `TrieUpdate::with_recording_budget`. Clears the budget when dropped, however the scope is
/// left.
pub struct RecordingBudget<'a> {
    trie_update: &'a mut TrieUpdate,
}

impl Deref for RecordingBudget<'_> {
    type Target = TrieUpdate;

    fn deref(&self) -> &TrieUpdate {
        self.trie_update
    }
}

impl DerefMut for RecordingBudget<'_> {
    fn deref_mut(&mut self) -> &mut TrieUpdate {
        self.trie_update
    }
}

impl Drop for RecordingBudget<'_> {
    fn drop(&mut self) {
        self.trie_update.trie.clear_recording_budget();
    }
}

impl TrieUpdate {
    pub fn new(trie: Trie) -> Self {
        let trie_storage = trie.storage.clone();
        Self {
            trie,
            contract_storage: ContractStorage::new(trie_storage),
            contract_compilation_tracker: Default::default(),
            committed: Default::default(),
            prospective: Default::default(),
        }
    }

    /// Clones the `TrieUpdate` for transaction preparation.
    /// The cloned `TrieUpdate` will have a new recorder for trie reads,
    /// while sharing the same underlying committed and prospective changes.
    /// It sees the contracts deployed in them too, so the producer can run those contracts.
    pub fn clone_for_tx_preparation(&self) -> TrieUpdate {
        Self {
            trie: self.trie.recording_reads_new_recorder(),
            contract_storage: self.contract_storage.clone_deploys(),
            contract_compilation_tracker: Default::default(),
            committed: self.committed.clone(),
            prospective: self.prospective.clone(),
        }
    }

    pub fn committed_len(&self) -> usize {
        self.committed.len()
    }

    pub fn prospective_len(&self) -> usize {
        self.prospective.len()
    }

    pub fn trie(&self) -> &Trie {
        &self.trie
    }

    /// Caps what the trie may record at `limit` more bytes until the returned guard is dropped,
    /// as `Trie::set_recording_budget` describes. Reads go through the guard, which derefs to
    /// this update.
    ///
    /// Returns `None` if the trie doesn't record: the budget counts recorded bytes, so it would
    /// cap nothing, and reads would go on uncapped.
    #[must_use = "the budget is cleared when the guard is dropped"]
    pub fn with_recording_budget(&mut self, limit: usize) -> Option<RecordingBudget<'_>> {
        self.trie.recorder.as_ref()?;
        self.trie.set_recording_budget(limit);
        Some(RecordingBudget { trie_update: self })
    }

    pub fn contract_storage(&self) -> &ContractStorage {
        &self.contract_storage
    }

    /// Attempts to admit a deterministic compilation, not a local cache miss or
    /// speculative background preparation. Repeated uses of the same code count
    /// once for both deduplication and byte accounting.
    pub fn try_admit_contract_compilation(
        &mut self,
        code_hash: CryptoHash,
        code_len: u64,
        limit: u64,
    ) -> ContractCompilationAdmission {
        self.contract_compilation_tracker.try_admit(code_hash, code_len, limit)
    }

    /// Like [`Self::try_admit_contract_compilation`], but against the budget
    /// of the chunk's external calls, which has no overrun and does not stop
    /// the chunk's receipts when it runs out.
    pub fn try_admit_external_call_compilation(
        &mut self,
        code_hash: CryptoHash,
        code_len: u64,
        limit: u64,
    ) -> ContractCompilationAdmission {
        self.contract_compilation_tracker.try_admit_external_call(code_hash, code_len, limit)
    }

    pub fn is_contract_compilation_admitted(&self, code_hash: &CryptoHash) -> bool {
        self.contract_compilation_tracker.compilations.contains(code_hash)
    }

    /// Only the first delayed receipt may admit one cold hash beyond the chunk budget.
    pub fn set_contract_compilation_overrun_allowed(&mut self, allowed: bool) {
        self.contract_compilation_tracker.allow_one_overrun = allowed;
    }

    pub fn contract_compilation_limit_reached(&self) -> bool {
        self.contract_compilation_tracker.limit_reached
    }

    /// The hashes admitted in the chunk and their total bytes, for receipts
    /// and external calls together.
    pub fn take_contract_compilations(&mut self) -> (BTreeSet<CryptoHash>, u64) {
        self.contract_compilation_tracker.take()
    }

    /// The compilations admitted so far. Unlike state changes, admissions survive `rollback`, so
    /// a caller that must forget some of them, like a chunk producer that leaves a call it ran
    /// out of the chunk, restores them with [`Self::restore_contract_compilations`].
    pub fn contract_compilation_checkpoint(&self) -> ContractCompilationCheckpoint {
        ContractCompilationCheckpoint(self.contract_compilation_tracker.clone())
    }

    /// Forgets the compilations admitted since `checkpoint` was taken.
    pub fn restore_contract_compilations(&mut self, checkpoint: ContractCompilationCheckpoint) {
        self.contract_compilation_tracker = checkpoint.0;
    }

    pub fn get_ref(
        &self,
        key: &TrieKey,
        mode: KeyLookupMode,
        opts: AccessOptions,
    ) -> Result<Option<TrieUpdateValuePtr<'_>>, StorageError> {
        let mut key_buf = SmallKeyVec::new_const();
        key.append_into(&mut key_buf);
        if let Some(value_ref) = self.get_ref_from_updates(&key_buf) {
            return Ok(value_ref);
        }
        let result = self
            .trie
            .get_optimized_ref(&key_buf, mode, opts)?
            .map(|optimized_value_ref| TrieUpdateValuePtr::Ref(&self.trie, optimized_value_ref));
        Ok(result)
    }

    fn get_ref_from_updates(&self, key: &[u8]) -> Option<Option<TrieUpdateValuePtr<'_>>> {
        if let Some(key_value) = self.prospective.get(key) {
            return Some(key_value.value.as_deref().map(TrieUpdateValuePtr::MemoryRef));
        } else if let Some(changes_with_trie_key) = self.committed.get(key) {
            if let Some(RawStateChange { data, .. }) = changes_with_trie_key.changes.last() {
                return Some(data.as_deref().map(TrieUpdateValuePtr::MemoryRef));
            }
        }
        None
    }

    pub fn contains_key(&self, key: &TrieKey, opts: AccessOptions) -> Result<bool, StorageError> {
        let mut key_buf = SmallKeyVec::new_const();
        key.append_into(&mut key_buf);
        if let Some(data) = self.prospective.get(&*key_buf) {
            return Ok(data.value.is_some());
        } else if let Some(changes_with_trie_key) = self.committed.get(&*key_buf) {
            if let Some(RawStateChange { data, .. }) = changes_with_trie_key.changes.last() {
                return Ok(data.is_some());
            }
        }
        self.trie.contains_key(&*key_buf, opts)
    }

    pub fn set(&mut self, trie_key: TrieKey, value: Vec<u8>) {
        // NOTE: Converting `TrieKey` to a `Vec<u8>` is useful here for 2 reasons:
        // - Using `Vec<u8>` for sorting `BTreeMap` in the same order as a `Trie` and
        //   avoid recomputing `Vec<u8>` every time. It helps for merging iterators.
        // - Using `TrieKey` later for `RawStateChangesWithTrieKey` for State changes RPCs.
        self.prospective
            .insert(trie_key.to_vec(), TrieKeyValueUpdate { trie_key, value: Some(value) });
    }

    pub fn remove(&mut self, trie_key: TrieKey) {
        // We count removals performed by the contracts and charge extra for them.
        // A malicious contract could generate a lot of storage proof by a removal,
        // charging extra provides a safe upper bound. (https://github.com/near/nearcore/issues/10890)
        // This only applies to removals performed by the contracts. Removals performed
        // by the runtime are assumed to be non-malicious and we don't charge extra for them.
        if let Some(recorder) = &self.trie.recorder {
            if matches!(trie_key, TrieKey::ContractData { .. }) {
                recorder.record_key_removal();
            }
        }

        self.prospective.insert(trie_key.to_vec(), TrieKeyValueUpdate { trie_key, value: None });
    }

    /// Returns the size (in num bytes) of the contract code for the given account.
    ///
    /// This is different from `get_code` in that it does not read the code from storage.
    /// However, the trie nodes traversed to get the code size are recorded.
    pub fn get_code_len(
        &self,
        account_id: AccountId,
        code_hash: CryptoHash,
    ) -> Result<Option<usize>, StorageError> {
        let key = TrieKey::ContractCode { account_id };
        let value_ptr =
            self.get_ref(&key, KeyLookupMode::MemOrFlatOrTrie, AccessOptions::DEFAULT)?;
        if let Some(value_ptr) = value_ptr {
            debug_assert_eq!(
                code_hash,
                value_ptr.value_hash(),
                "Code-hash in trie does not match code-hash in account"
            );
            Ok(Some(value_ptr.len() as usize))
        } else {
            Ok(None)
        }
    }

    pub fn set_code(&mut self, account_id: AccountId, code: &ContractCode) {
        let key = TrieKey::ContractCode { account_id };
        self.set(key, code.code().to_vec());
    }

    pub fn commit(&mut self, event: StateChangeCause) {
        let prospective = std::mem::take(&mut self.prospective);
        for (raw_key, TrieKeyValueUpdate { trie_key, value }) in prospective {
            self.committed
                .entry(raw_key)
                .or_insert_with(|| RawStateChangesWithTrieKey { trie_key, changes: Vec::new() })
                .changes
                .push(RawStateChange { cause: event.clone(), data: value });
        }
        self.contract_storage.commit_deploys();
    }

    pub fn rollback(&mut self) {
        self.prospective.clear();
        self.contract_storage.rollback_deploys();
    }

    /// Prepare the accumulated state changes to be applied to the underlying storage.
    ///
    /// This Function returns the [`Trie`] with which the [`TrieUpdate`] has been initially
    /// constructed. It can be reused to construct another `TrieUpdate` or to operate with `Trie`
    /// in any other way as desired.
    #[tracing::instrument(
        level = "debug",
        target = "store::trie",
        "TrieUpdate::finalize",
        skip_all,
        fields(committed.len = self.committed.len(), tag_block_production = true)
    )]
    pub fn finalize(self) -> Result<TrieUpdateResult, StorageError> {
        assert!(self.prospective.is_empty(), "Finalize cannot be called with uncommitted changes.");
        let TrieUpdate { trie, committed, contract_storage, .. } = self;
        let mut state_changes = Vec::with_capacity(committed.len());
        let trie_changes = trie.update(
            committed.into_iter().map(|(k, changes_with_trie_key)| {
                let data = changes_with_trie_key
                    .changes
                    .last()
                    .expect("Committed entry should have at least one change")
                    .data
                    .clone();
                state_changes.push(changes_with_trie_key);
                (k, data)
            }),
            AccessOptions::DEFAULT,
        )?;
        let contract_updates = contract_storage.finalize();
        Ok(TrieUpdateResult { trie, trie_changes, state_changes, contract_updates })
    }

    /// Returns Error if the underlying storage fails
    pub fn iter(&self, key_prefix: &[u8]) -> Result<TrieUpdateIterator<'_>, StorageError> {
        TrieUpdateIterator::new(self, key_prefix, None)
    }

    pub fn locked_iter<'a>(
        &'a self,
        key_prefix: &[u8],
        lock: &'a TrieWithReadLock<'_>,
    ) -> Result<TrieUpdateIterator<'a>, StorageError> {
        TrieUpdateIterator::new(self, key_prefix, Some(lock))
    }

    pub fn get_root(&self) -> &StateRoot {
        self.trie.get_root()
    }

    pub fn get_from_updates(
        &self,
        key: &TrieKey,
        fallback: impl FnOnce(&[u8]) -> Result<Option<Vec<u8>>, StorageError>,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let mut key_buf = SmallKeyVec::new_const();
        key.append_into(&mut key_buf);
        if let Some(key_value) = self.prospective.get(&*key_buf) {
            return Ok(key_value.value.as_ref().map(<Vec<u8>>::clone));
        } else if let Some(changes_with_trie_key) = self.committed.get(&*key_buf) {
            if let Some(RawStateChange { data, .. }) = changes_with_trie_key.changes.last() {
                return Ok(data.as_ref().map(<Vec<u8>>::clone));
            }
        }
        fallback(&*key_buf)
    }

    /// Records deployment of a contract due to a deploy-contract action.
    pub fn record_contract_deploy(&self, code: ContractCode) {
        self.contract_storage.record_deploy(code);
    }

    pub fn record_global_contract_deploy(&self, code: ContractCode) {
        self.contract_storage.record_global_contract_deploy(code);
    }
}

impl TrieAccess for TrieUpdate {
    fn get(&self, key: &TrieKey, opts: AccessOptions) -> Result<Option<Vec<u8>>, StorageError> {
        self.get_from_updates(key, |_| TrieAccess::get(&self.trie, key, opts))
    }

    fn contains_key(&self, key: &TrieKey, opts: AccessOptions) -> Result<bool, StorageError> {
        TrieUpdate::contains_key(&self, key, opts)
    }
}

impl ContractCompilationTracker {
    fn try_admit(
        &mut self,
        code_hash: CryptoHash,
        code_len: u64,
        limit: u64,
    ) -> ContractCompilationAdmission {
        if self.compilations.contains(&code_hash) {
            return ContractCompilationAdmission::Admitted;
        }
        if code_len > limit.saturating_sub(self.receipt_bytes) {
            self.limit_reached = true;
            if !std::mem::take(&mut self.allow_one_overrun) {
                return ContractCompilationAdmission::Deferred;
            }
        }
        self.receipt_bytes = self.receipt_bytes.saturating_add(code_len);
        self.compilations.insert(code_hash);
        ContractCompilationAdmission::Admitted
    }

    fn try_admit_external_call(
        &mut self,
        code_hash: CryptoHash,
        code_len: u64,
        limit: u64,
    ) -> ContractCompilationAdmission {
        if self.compilations.contains(&code_hash) {
            return ContractCompilationAdmission::Admitted;
        }
        if code_len > limit.saturating_sub(self.external_call_bytes) {
            return ContractCompilationAdmission::Deferred;
        }
        self.external_call_bytes = self.external_call_bytes.saturating_add(code_len);
        self.compilations.insert(code_hash);
        ContractCompilationAdmission::Admitted
    }

    fn take(&mut self) -> (BTreeSet<CryptoHash>, u64) {
        let tracker = std::mem::take(self);
        let total_bytes = tracker.receipt_bytes.saturating_add(tracker.external_call_bytes);
        (tracker.compilations, total_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ShardUId;
    use crate::test_utils::TestTriesBuilder;
    use crate::trie::NewTrieNodes;
    use near_primitives::hash::CryptoHash;
    use near_primitives::shard_layout::ShardLayout;
    const SHARD_VERSION: u32 = 1;

    fn test_key(key: Vec<u8>) -> TrieKey {
        TrieKey::ContractData { account_id: "alice".parse().unwrap(), key }
    }

    #[test]
    fn contract_compilation_tracker_admission_boundary() {
        let mut tracker = ContractCompilationTracker::default();
        let first = hash(b"first");
        let second = hash(b"second");

        assert_eq!(tracker.try_admit(first, 4, 10), ContractCompilationAdmission::Admitted);
        assert_eq!(tracker.try_admit(first, 4, 10), ContractCompilationAdmission::Admitted);
        assert_eq!(tracker.try_admit(second, 6, 10), ContractCompilationAdmission::Admitted);
        assert!(!tracker.limit_reached);

        let third = hash(b"third");
        assert_eq!(tracker.try_admit(third, 1, 10), ContractCompilationAdmission::Deferred);
        assert!(tracker.limit_reached);
        let (compilations, total_bytes) = tracker.take();
        assert_eq!(compilations, BTreeSet::from([first, second]));
        assert_eq!(total_bytes, 10);
        assert!(!tracker.limit_reached);
    }

    #[test]
    fn contract_compilation_tracker_external_calls_have_their_own_budget() {
        let mut tracker = ContractCompilationTracker::default();
        let first = hash(b"first");
        let second = hash(b"second");
        let third = hash(b"third");

        // External calls fill their budget, with no overrun, and leave the receipts' untouched.
        tracker.allow_one_overrun = true;
        let admitted = tracker.try_admit_external_call(first, 6, 10);
        assert_eq!(admitted, ContractCompilationAdmission::Admitted);
        let deferred = tracker.try_admit_external_call(second, 6, 10);
        assert_eq!(deferred, ContractCompilationAdmission::Deferred);
        assert!(!tracker.limit_reached);
        assert!(tracker.allow_one_overrun);
        assert_eq!(tracker.try_admit(second, 10, 10), ContractCompilationAdmission::Admitted);
        assert!(!tracker.limit_reached);

        // Admitted code is free for both.
        let shared = tracker.try_admit_external_call(second, 6, 10);
        assert_eq!(shared, ContractCompilationAdmission::Admitted);
        assert_eq!(tracker.try_admit(first, 6, 10), ContractCompilationAdmission::Admitted);
        let deferred = tracker.try_admit_external_call(third, 5, 10);
        assert_eq!(deferred, ContractCompilationAdmission::Deferred);

        let (compilations, total_bytes) = tracker.take();
        assert_eq!(compilations, BTreeSet::from([first, second]));
        assert_eq!(total_bytes, 16);
    }

    #[test]
    fn contract_compilation_checkpoint_forgets_later_admissions() {
        let tries = TestTriesBuilder::new().build();
        let mut trie_update = tries.new_trie_update(ShardUId::single_shard(), Trie::EMPTY_ROOT);
        let first = hash(b"first");
        let second = hash(b"second");
        let admit = |trie_update: &mut TrieUpdate, code_hash| {
            trie_update.try_admit_contract_compilation(code_hash, 6, 10)
        };

        assert_eq!(admit(&mut trie_update, first), ContractCompilationAdmission::Admitted);
        let checkpoint = trie_update.contract_compilation_checkpoint();
        assert_eq!(admit(&mut trie_update, second), ContractCompilationAdmission::Deferred);
        assert!(trie_update.contract_compilation_limit_reached());
        trie_update.restore_contract_compilations(checkpoint);
        assert!(!trie_update.contract_compilation_limit_reached());

        // A rollback keeps an admission, a restore forgets it.
        let checkpoint = trie_update.contract_compilation_checkpoint();
        assert_eq!(
            trie_update.try_admit_contract_compilation(second, 4, 10),
            ContractCompilationAdmission::Admitted
        );
        trie_update.rollback();
        assert!(trie_update.is_contract_compilation_admitted(&second));
        trie_update.restore_contract_compilations(checkpoint);
        assert!(trie_update.is_contract_compilation_admitted(&first));
        assert!(!trie_update.is_contract_compilation_admitted(&second));
        assert_eq!(trie_update.take_contract_compilations(), (BTreeSet::from([first]), 6));
    }

    #[test]
    fn trie() {
        let shard_layout = ShardLayout::multi_shard(2, SHARD_VERSION);
        let shard_uid = shard_layout.shard_uids().next().unwrap();

        let tries = TestTriesBuilder::new().with_shard_layout(shard_layout).build();
        let root = Trie::EMPTY_ROOT;
        let mut trie_update = tries.new_trie_update(shard_uid, root);
        trie_update.set(test_key(b"dog".to_vec()), b"puppy".to_vec());
        trie_update.set(test_key(b"dog2".to_vec()), b"puppy".to_vec());
        trie_update.set(test_key(b"xxx".to_vec()), b"puppy".to_vec());
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        let trie_changes = trie_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let new_root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        let trie_update2 = tries.new_trie_update(shard_uid, new_root);
        assert_eq!(
            trie_update2.get(&test_key(b"dog".to_vec()), AccessOptions::DEFAULT),
            Ok(Some(b"puppy".to_vec()))
        );
        let values = trie_update2
            .iter(&test_key(b"dog".to_vec()).to_vec())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            values,
            vec![test_key(b"dog".to_vec()).to_vec(), test_key(b"dog2".to_vec()).to_vec()]
        );
    }

    /// A trie over the nodes that a chunk added reads what the chunk's state holds before the
    /// changes are in the store, and records what the trie of the stored changes does, so a call
    /// run on it reads and records as it does in apply.
    #[test]
    fn trie_with_new_nodes_reads_and_records_like_the_stored_trie() {
        let shard_layout = ShardLayout::multi_shard(2, SHARD_VERSION);
        let shard_uid = shard_layout.shard_uids().next().unwrap();
        let tries = TestTriesBuilder::new()
            .with_shard_layout(shard_layout)
            .with_flat_storage(true)
            .with_in_memory_tries(true)
            .build();
        let key = |index: u32| test_key(format!("key{index:04}").into_bytes());
        let cause = StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() };

        // A state in the store with enough keys for a trie of some depth.
        let mut update = tries.new_trie_update(shard_uid, Trie::EMPTY_ROOT);
        (0..300).for_each(|index| update.set(key(index), vec![1; 100]));
        update.commit(cause.clone());
        let trie_changes = update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let old_root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        tries.apply_memtrie_changes(&trie_changes, shard_uid, 1);

        // A chunk that overwrites a key with a large value, adds a key and removes one.
        let mut update = tries.new_trie_update(shard_uid, old_root);
        update.set(key(7), vec![2; 5000]);
        update.set(key(1000), vec![3; 100]);
        update.remove(key(8));
        update.commit(cause);
        let trie_changes = update.finalize().unwrap().trie_changes;
        let new_root = trie_changes.new_root;
        let new_nodes = NewTrieNodes::from_changes(&trie_changes);
        assert!(!new_nodes.is_empty());
        let with_new_nodes = tries.get_trie_with_new_nodes(shard_uid, new_root, new_nodes);

        // What a read finds and records.
        let read = |trie: &Trie, key: &TrieKey| {
            let update = TrieUpdate::new(trie.recording_reads_new_recorder());
            let value = update.get(key, AccessOptions::DEFAULT).unwrap();
            (value, update.trie.recorded_storage_size_upper_bound())
        };
        let keys = (0..300).chain([1000]).map(key).collect::<Vec<_>>();

        // The changes are not in the store yet, and the store alone can't read them: only the
        // trie that has the new nodes does.
        let store_only = tries.get_view_trie_for_shard(shard_uid, new_root);
        let store_only = TrieUpdate::new(store_only.recording_reads_new_recorder());
        assert!(store_only.get(&key(1000), AccessOptions::DEFAULT).is_err());
        let before_store = keys.iter().map(|key| read(&with_new_nodes, key)).collect::<Vec<_>>();
        assert_eq!(before_store[7].0, Some(vec![2; 5000]));
        assert_eq!(before_store[8].0, None);
        assert_eq!(before_store[300].0, Some(vec![3; 100]));

        // Once they are stored, every key reads the same from the trie that has them in memory
        // and from the stored one, and records the same.
        let mut store_update = tries.store_update();
        assert_eq!(tries.apply_all(&trie_changes, shard_uid, &mut store_update), new_root);
        store_update.commit();
        tries.apply_memtrie_changes(&trie_changes, shard_uid, 2);
        let stored = tries.get_trie_for_shard(shard_uid, new_root);
        for (index, key) in keys.iter().enumerate() {
            assert_eq!(before_store[index], read(&stored, key), "key {index}");
        }
    }

    #[test]
    fn trie_remove() {
        let shard_layout = ShardLayout::multi_shard(2, SHARD_VERSION);
        let shard_uid = shard_layout.shard_uids().next().unwrap();

        let tries = TestTriesBuilder::new().with_shard_layout(shard_layout).build();

        // Delete non-existing element.
        let mut trie_update = tries.new_trie_update(shard_uid, Trie::EMPTY_ROOT);
        trie_update.remove(test_key(b"dog".to_vec()));
        trie_update.commit(StateChangeCause::TransactionProcessing { tx_hash: Trie::EMPTY_ROOT });
        let trie_changes = trie_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let new_root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        assert_eq!(new_root, Trie::EMPTY_ROOT);

        // Add and right away delete element.
        let mut trie_update = tries.new_trie_update(shard_uid, Trie::EMPTY_ROOT);
        trie_update.set(test_key(b"dog".to_vec()), b"puppy".to_vec());
        trie_update.remove(test_key(b"dog".to_vec()));
        assert!(
            trie_update.get(&test_key(b"dog".to_vec()), AccessOptions::DEFAULT).unwrap().is_none()
        );
        assert!(
            !trie_update.contains_key(&test_key(b"dog".to_vec()), AccessOptions::DEFAULT).unwrap()
        );
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        let trie_changes = trie_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let new_root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        assert_eq!(new_root, Trie::EMPTY_ROOT);

        // Add, apply changes and then delete element.
        let mut trie_update = tries.new_trie_update(shard_uid, Trie::EMPTY_ROOT);
        trie_update.set(test_key(b"dog".to_vec()), b"puppy".to_vec());
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        let trie_changes = trie_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let new_root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        assert_ne!(new_root, Trie::EMPTY_ROOT);
        let mut trie_update = tries.new_trie_update(shard_uid, new_root);
        trie_update.remove(test_key(b"dog".to_vec()));
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        let trie_changes = trie_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let new_root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();
        assert_eq!(new_root, Trie::EMPTY_ROOT);
    }

    #[test]
    fn trie_iter() {
        let tries = TestTriesBuilder::new().build();
        let mut trie_update = tries.new_trie_update(ShardUId::single_shard(), Trie::EMPTY_ROOT);
        trie_update.set(test_key(b"dog".to_vec()), b"puppy".to_vec());
        trie_update.set(test_key(b"aaa".to_vec()), b"puppy".to_vec());
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        let trie_changes = trie_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let new_root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        let mut trie_update = tries.new_trie_update(ShardUId::single_shard(), new_root);
        trie_update.set(test_key(b"dog2".to_vec()), b"puppy".to_vec());
        trie_update.set(test_key(b"xxx".to_vec()), b"puppy".to_vec());

        let values: Result<Vec<Vec<u8>>, _> =
            trie_update.iter(&test_key(b"dog".to_vec()).to_vec()).unwrap().collect();
        assert_eq!(
            values.unwrap(),
            vec![test_key(b"dog".to_vec()).to_vec(), test_key(b"dog2".to_vec()).to_vec()]
        );

        trie_update.rollback();

        let values: Result<Vec<Vec<u8>>, _> =
            trie_update.iter(&test_key(b"dog".to_vec()).to_vec()).unwrap().collect();
        assert_eq!(values.unwrap(), vec![test_key(b"dog".to_vec()).to_vec()]);

        let mut trie_update = tries.new_trie_update(ShardUId::single_shard(), new_root);
        trie_update.remove(test_key(b"dog".to_vec()));

        let values: Result<Vec<Vec<u8>>, _> =
            trie_update.iter(&test_key(b"dog".to_vec()).to_vec()).unwrap().collect();
        assert_eq!(values.unwrap().len(), 0);

        let mut trie_update = tries.new_trie_update(ShardUId::single_shard(), new_root);
        trie_update.set(test_key(b"dog2".to_vec()), b"puppy".to_vec());
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        trie_update.remove(test_key(b"dog2".to_vec()));

        let values: Result<Vec<Vec<u8>>, _> =
            trie_update.iter(&test_key(b"dog".to_vec()).to_vec()).unwrap().collect();
        assert_eq!(values.unwrap(), vec![test_key(b"dog".to_vec()).to_vec()]);

        let mut trie_update = tries.new_trie_update(ShardUId::single_shard(), new_root);
        trie_update.set(test_key(b"dog2".to_vec()), b"puppy".to_vec());
        trie_update
            .commit(StateChangeCause::TransactionProcessing { tx_hash: CryptoHash::default() });
        trie_update.set(test_key(b"dog3".to_vec()), b"puppy".to_vec());

        let values: Result<Vec<Vec<u8>>, _> =
            trie_update.iter(&test_key(b"dog".to_vec()).to_vec()).unwrap().collect();
        assert_eq!(
            values.unwrap(),
            vec![
                test_key(b"dog".to_vec()).to_vec(),
                test_key(b"dog2".to_vec()).to_vec(),
                test_key(b"dog3".to_vec()).to_vec()
            ]
        );
    }
}
