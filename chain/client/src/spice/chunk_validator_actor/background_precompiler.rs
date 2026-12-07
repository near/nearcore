use crate::metrics;
use bytesize::ByteSize;
use near_async::futures::{AsyncComputationSpawner, AsyncComputationSpawnerExt as _};
use near_parameters::vm::Config as VmConfig;
use near_primitives::stateless_validation::contract_distribution::{CodeBytes, CodeHash};
use near_vm_runner::{
    CompilePriority, ContractCode, ContractRuntimeCache, try_precompile_contract_with_priority,
};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;

/// Compiles contract code into the compiled contract cache at background priority off the
/// calling thread, with at most a fixed number of bytes of code queued or compiling.
pub(super) struct BackgroundPrecompiler {
    spawner: Arc<dyn AsyncComputationSpawner>,
    cache: Box<dyn ContractRuntimeCache>,
    budget: CompileBudget,
}

impl BackgroundPrecompiler {
    pub(super) fn new(
        spawner: Arc<dyn AsyncComputationSpawner>,
        cache: &dyn ContractRuntimeCache,
        cap: ByteSize,
    ) -> Self {
        Self { spawner, cache: cache.handle(), budget: CompileBudget::new(cap.as_u64()) }
    }

    /// Queues `code` for compiling under `config`. Skips it when the same hash is already queued
    /// or compiling, and skips it counting its bytes when the queued code is at the cap.
    pub(super) fn submit(&self, config: Arc<VmConfig>, code_hash: CodeHash, code: CodeBytes) {
        let code_len = code.0.len() as u64;
        let ticket = match self.budget.try_reserve(code_hash.clone(), code_len) {
            Reservation::Reserved(ticket) => ticket,
            Reservation::AlreadyQueued => {
                tracing::trace!(target: "spice_chunk_validator", ?code_hash, "contract code already queued for compiling");
                return;
            }
            Reservation::AtCap => {
                tracing::debug!(target: "spice_chunk_validator", ?code_hash, code_len, "queued compiles at their cap; not compiling contract code early");
                metrics::SPICE_PRECOMPILE_SKIPPED_BYTES.inc_by(code_len);
                return;
            }
        };
        let cache = self.cache.handle();
        self.spawner.spawn("spice_precompile_contract", move || {
            let _ticket = ticket;
            let CodeBytes(shared) = code;
            let contract = ContractCode::new(shared.to_vec(), Some(code_hash.0));
            drop(shared);
            match try_precompile_contract_with_priority(
                &contract,
                config,
                Some(&*cache),
                CompilePriority::Background,
            ) {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    tracing::debug!(target: "spice_chunk_validator", ?err, ?code_hash, "contract code does not compile");
                }
                Err(err) => {
                    tracing::debug!(target: "spice_chunk_validator", ?err, ?code_hash, "failed to precompile contract code");
                }
            }
        });
    }
}

/// Contract code queued or compiling: at most `cap` bytes, at most one compile per hash.
struct CompileBudget {
    queued: Arc<Mutex<QueuedCode>>,
    cap: u64,
}

#[derive(Debug, Default)]
struct QueuedCode {
    bytes: u64,
    hashes: HashSet<CodeHash>,
}

/// Outcome of reserving one compile.
#[derive(Debug)]
#[must_use]
enum Reservation {
    Reserved(CompileTicket),
    /// A compile of the same hash holds a ticket.
    AlreadyQueued,
    /// The bytes do not fit what is left of the cap.
    AtCap,
}

/// One compile's hash and bytes, released from the budget when dropped.
#[derive(Debug)]
struct CompileTicket {
    queued: Arc<Mutex<QueuedCode>>,
    code_hash: CodeHash,
    bytes: u64,
}

impl CompileBudget {
    fn new(cap: u64) -> Self {
        Self { queued: Arc::new(Mutex::new(QueuedCode::default())), cap }
    }

    fn try_reserve(&self, code_hash: CodeHash, bytes: u64) -> Reservation {
        let mut queued = self.queued.lock();
        if queued.hashes.contains(&code_hash) {
            return Reservation::AlreadyQueued;
        }
        let Some(total) = queued.bytes.checked_add(bytes).filter(|total| *total <= self.cap) else {
            return Reservation::AtCap;
        };
        queued.bytes = total;
        queued.hashes.insert(code_hash.clone());
        Reservation::Reserved(CompileTicket { queued: self.queued.clone(), code_hash, bytes })
    }
}

impl Drop for CompileTicket {
    fn drop(&mut self) {
        let mut queued = self.queued.lock();
        queued.bytes -= self.bytes;
        queued.hashes.remove(&self.code_hash);
    }
}

#[cfg(test)]
mod tests {
    use super::{BackgroundPrecompiler, CompileBudget, Reservation};
    use assert_matches::assert_matches;
    use bytesize::ByteSize;
    use near_async::futures::AsyncComputationSpawner;
    use near_parameters::RuntimeConfig;
    use near_primitives::hash::CryptoHash;
    use near_primitives::stateless_validation::contract_distribution::{CodeBytes, CodeHash};
    use near_vm_runner::NoContractRuntimeCache;
    use parking_lot::Mutex;
    use std::sync::Arc;

    /// Holds every job without running it.
    #[derive(Default)]
    struct HoldingSpawner {
        jobs: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    }

    impl AsyncComputationSpawner for HoldingSpawner {
        fn spawn_boxed(&self, _name: &str, f: Box<dyn FnOnce() + Send>) {
            self.jobs.lock().push(f);
        }
    }

    #[test]
    fn submit_skips_code_past_the_cap_until_a_queued_compile_finishes() {
        let spawner = Arc::new(HoldingSpawner::default());
        let precompiler =
            BackgroundPrecompiler::new(spawner.clone(), &NoContractRuntimeCache, ByteSize::b(10));
        let config = RuntimeConfig::test().wasm_config;
        let submit = |len: usize| {
            let code = CodeBytes(vec![0; len].into());
            let code_hash = CodeHash(CryptoHash::hash_bytes(&code.0));
            precompiler.submit(config.clone(), code_hash, code);
        };

        submit(6);
        assert_eq!(spawner.jobs.lock().len(), 1);
        submit(5);
        assert_eq!(spawner.jobs.lock().len(), 1);
        drop(spawner.jobs.lock().pop());
        submit(10);
        assert_eq!(spawner.jobs.lock().len(), 1);
    }

    #[test]
    fn a_hash_is_queued_once_until_its_job_runs_or_is_dropped() {
        let spawner = Arc::new(HoldingSpawner::default());
        let precompiler =
            BackgroundPrecompiler::new(spawner.clone(), &NoContractRuntimeCache, ByteSize::b(10));
        let config = RuntimeConfig::test().wasm_config;
        let submit = |code: &[u8]| {
            let code_hash = CodeHash(CryptoHash::hash_bytes(code));
            precompiler.submit(config.clone(), code_hash, CodeBytes(code.to_vec().into()));
        };
        let held = || spawner.jobs.lock().len();
        let take = || spawner.jobs.lock().pop().unwrap();
        let code = [1; 4];

        submit(&code);
        submit(&code);
        assert_eq!(held(), 1);
        take()();
        submit(&code);
        assert_eq!(held(), 1);
        drop(take());
        submit(&code);
        assert_eq!(held(), 1);
        drop(take());

        submit(&[2; 10]);
        submit(&code);
        assert_eq!(held(), 1);
        drop(take());
        submit(&code);
        assert_eq!(held(), 1);
    }

    #[test]
    fn a_dropped_ticket_returns_its_bytes_to_the_budget() {
        let budget = CompileBudget::new(10);
        let hash = |n: u8| CodeHash(CryptoHash::hash_bytes(&[n]));
        let Reservation::Reserved(first) = budget.try_reserve(hash(1), 6) else {
            panic!("6 bytes fit an empty budget of 10");
        };
        assert_matches!(budget.try_reserve(hash(2), 5), Reservation::AtCap);
        assert_matches!(budget.try_reserve(hash(2), u64::MAX), Reservation::AtCap);
        drop(first);
        let second = budget.try_reserve(hash(2), 10);
        assert_matches!(second, Reservation::Reserved(_));
        assert_matches!(budget.try_reserve(hash(3), 1), Reservation::AtCap);
    }
}
