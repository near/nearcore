//! The contract code cache on Windows, where `near_cache::LruFileCache` does
//! not exist: it holds nothing.

use near_primitives::hash::CryptoHash;
use near_primitives_core::code::ContractCode;

/// A contract code cache that is always disabled: every `get` misses and every
/// `put` is dropped. It cannot be opened.
#[derive(Clone, Debug, Default)]
pub struct ContractCodeCache;

impl ContractCodeCache {
    /// A cache that holds nothing.
    pub fn disabled() -> Self {
        Self
    }

    /// Always `None`.
    pub fn get(&self, _code_hash: &CryptoHash) -> Option<ContractCode> {
        None
    }

    /// Does nothing.
    pub fn put(&self, _code: &ContractCode) {}

    /// Does nothing.
    pub fn touch(&self, _code_hash: &CryptoHash) {}
}
