//! Integration test for the out-of-process compiler daemon.
//!
//! This executable serves as both parent and child, matching how neard starts
//! compiler workers without requiring a second binary.

// cspell:words sandboxed

use assert_matches::assert_matches;
use near_parameters::vm::VMKind;
use near_vm_runner::CompilePriority;
use near_vm_runner::logic::errors::CompilationError;
#[cfg(feature = "test_features")]
use near_vm_runner::logic::errors::VMRunnerError;
use near_vm_runner::prepare;
#[cfg(feature = "test_features")]
use near_vm_runner::{
    ContractCode, ContractRuntimeCache, MockContractRuntimeCache, precompile_contract,
    precompile_contract_with_priority,
};
use std::env;
use std::sync::Arc;
#[cfg(feature = "test_features")]
use std::thread::{sleep, spawn};
#[cfg(feature = "test_features")]
use std::time::{Duration, Instant};

mod compiler_daemon {
    use near_parameters::vm::LimitConfig;
    use near_vm_runner::CompilePriority;
    use near_vm_runner::compiler_daemon as implementation;
    pub use near_vm_runner::compiler_daemon::*;
    use near_vm_runner::logic::errors::{CompilationError, VMRunnerError};

    pub fn compile_in_subprocess(
        prepared_code: &[u8],
        limit_config: &LimitConfig,
        priority: CompilePriority,
    ) -> Result<Result<Vec<u8>, CompilationError>, VMRunnerError> {
        compile_in_subprocess_for_version(
            prepared_code,
            limit_config,
            priority,
            protocol::WasmtimeVersion::V48,
        )
    }

    pub fn compile_in_subprocess_for_version(
        prepared_code: &[u8],
        limit_config: &LimitConfig,
        priority: CompilePriority,
        version: protocol::WasmtimeVersion,
    ) -> Result<Result<Vec<u8>, CompilationError>, VMRunnerError> {
        let priority = SharedPriority::new(priority);
        implementation::compile_in_subprocess(prepared_code, limit_config, &priority, version)
    }
}

const TEST_POOL_SIZE: usize = 4;

/// Name under which the whole scenario is reported to nextest.
const TEST_NAME: &str = "compiler_daemon";

fn main() {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "compile-wasm") {
        compiler_daemon::daemon_main();
    }
    // Nextest discovers tests by running every test binary with
    // `--list --format terse`, once more with `--ignored`, and that phase has
    // no timeout. Answer the listing instead of running the scenario there, so
    // it runs as a regular test under the configured timeouts and retries.
    let has_arg = |name: &str| args.iter().any(|arg| arg == name);
    if has_arg("--list") {
        if !has_arg("--ignored") {
            println!("{TEST_NAME}: test");
        }
        return;
    }

    compiler_daemon::set_daemon_binary(env::current_exe().unwrap());
    compiler_daemon::set_daemon_pool_size(TEST_POOL_SIZE);

    test_startup_probe();
    test_basic_compilation();
    #[cfg(all(target_os = "linux", feature = "test_features"))]
    test_landlock_sandbox();
    test_invalid_wasm();
    test_parallel_compilation();
    test_mixed_priority_compilation();
    #[cfg(feature = "test_features")]
    test_blocked_caller_raises_priority_of_pending_compilation();
    #[cfg(feature = "test_features")]
    test_worker_timeout_is_unknown_compilation_error();
    #[cfg(feature = "test_features")]
    test_worker_crash_is_unknown_compilation_error();
    #[cfg(feature = "test_features")]
    test_engine_creation_failure_is_not_cached();
}

fn test_startup_probe() {
    let status = compiler_daemon::start_daemon().unwrap();
    assert!(status.compiler_compatibility_hashes.into_iter().all(|hash| hash != 0));
    #[cfg(target_os = "linux")]
    assert_matches!(
        status.isolation,
        compiler_daemon::protocol::IsolationStatus::LinuxLandlock { abi: 1.. }
    );
    #[cfg(not(target_os = "linux"))]
    assert_eq!(status.isolation, compiler_daemon::protocol::IsolationStatus::Unavailable);
}

fn test_config() -> near_parameters::vm::Config {
    let config_store = near_parameters::RuntimeConfigStore::new();
    let runtime_config = config_store.get_config(near_primitives_core::version::PROTOCOL_VERSION);
    (*runtime_config.wasm_config).clone()
}

/// Build a distinct, non-trivial WASM module.
///
/// - Change `seed` makes unique artifacts.
/// - Increase `num_funcs` to make compilation take long enough that concurrent callers actually overlap.
fn prepared_module(config: &near_parameters::vm::Config, seed: usize, num_funcs: usize) -> Vec<u8> {
    let mut wat = String::from("(module\n");
    for i in 0..num_funcs {
        let value = (seed as i64) * 1_000_000 + i as i64;
        wat.push_str(&format!("(func (export \"f{i}\") (result i64) (i64.const {value}))\n"));
    }
    wat.push_str(")\n");
    let wasm = wat::parse_str(&wat).unwrap();
    prepare::prepare_contract(&wasm, config, VMKind::Wasmtime).unwrap()
}

fn test_basic_compilation() {
    let config = test_config();
    let wasm = wat::parse_str(r#"(module (func (export "main")))"#).unwrap();
    let prepared = prepare::prepare_contract(&wasm, &config, VMKind::Wasmtime).unwrap();

    for version in [
        compiler_daemon::protocol::WasmtimeVersion::V45,
        compiler_daemon::protocol::WasmtimeVersion::V48,
    ] {
        let result = compiler_daemon::compile_in_subprocess_for_version(
            &prepared,
            &config.limit_config,
            CompilePriority::Critical,
            version,
        );
        let compiled = result.unwrap().unwrap();
        assert!(!compiled.is_empty());
    }
}

fn test_invalid_wasm() {
    let config = test_config();
    let result = compiler_daemon::compile_in_subprocess(
        b"this is not valid wasm",
        &config.limit_config,
        CompilePriority::Critical,
    );
    assert_matches!(result, Ok(Err(CompilationError::WasmtimeCompileError { .. })));
}

/// Hammer the daemon from many threads compiling a mix of distinct modules.
/// Asserts every compile succeeds, that output is deterministic across workers,
/// and that more than one worker subprocess was actually spawned (i.e. real
/// parallelism occurred, not just serial reuse of a single worker).
fn test_parallel_compilation() {
    const VARIANTS: usize = 4;
    const THREADS: usize = 16;
    const ITERS: usize = 8;
    let config = Arc::new(test_config());

    // Reference artifacts: compile each variant once up front.
    let prepared: Vec<Vec<u8>> = (0..VARIANTS).map(|s| prepared_module(&config, s, 300)).collect();
    let reference: Vec<Vec<u8>> = prepared
        .iter()
        .map(|p| {
            compiler_daemon::compile_in_subprocess(
                p,
                &config.limit_config,
                CompilePriority::Critical,
            )
            .unwrap()
            .unwrap()
        })
        .collect();
    let prepared = Arc::new(prepared);
    let reference = Arc::new(reference);

    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let config = Arc::clone(&config);
            let prepared = Arc::clone(&prepared);
            let reference = Arc::clone(&reference);
            std::thread::spawn(move || {
                for i in 0..ITERS {
                    let variant = (t + i) % VARIANTS;
                    let compiled = compiler_daemon::compile_in_subprocess(
                        &prepared[variant],
                        &config.limit_config,
                        CompilePriority::Critical,
                    )
                    .unwrap()
                    .unwrap();
                    assert!(!compiled.is_empty());
                    // Daemon output must be deterministic regardless of which
                    // worker served the request.
                    assert_eq!(compiled, reference[variant], "nondeterministic artifact");
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }

    let high_water = compiler_daemon::spawned_worker_high_water();
    assert!(high_water >= 2, "expected >1 worker to spawn under load, got {high_water}");
    assert!(high_water <= TEST_POOL_SIZE, "spawned more workers than the pool cap: {high_water}");
}

/// Concurrent compilations across all three priority classes must all succeed.
/// Exercises `checkout` with mixed priorities and contention without relying on
/// timing-sensitive ordering assertions (the ordering decision is unit-tested
/// separately in `parent.rs`).
fn test_mixed_priority_compilation() {
    const THREADS: usize = 12;
    let config = Arc::new(test_config());
    let prepared = Arc::new(prepared_module(&config, 42, 200));

    let priorities =
        [CompilePriority::Critical, CompilePriority::Interactive, CompilePriority::Background];

    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let config = Arc::clone(&config);
            let prepared = Arc::clone(&prepared);
            let priority = priorities[t % priorities.len()];
            std::thread::spawn(move || {
                let compiled = compiler_daemon::compile_in_subprocess(
                    &prepared,
                    &config.limit_config,
                    priority,
                )
                .unwrap()
                .unwrap();
                assert!(!compiled.is_empty());
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

/// A caller that needs a contract which a less urgent caller is already
/// compiling shares that compilation. While the compilation waits for a worker,
/// it must do so with the priority of the more urgent caller.
#[cfg(feature = "test_features")]
fn test_blocked_caller_raises_priority_of_pending_compilation() {
    use CompilePriority::{Background, Critical, Interactive};

    let config = Arc::new(test_config());
    for (first, second) in
        [(Background, Critical), (Background, Interactive), (Interactive, Critical)]
    {
        let cache = MockContractRuntimeCache::default();
        let precompile = |export, priority| {
            let wat = format!(r#"(module (func (export "{export}")))"#);
            let code = ContractCode::new(wat::parse_str(&wat).unwrap(), None);
            let (config, cache) = (Arc::clone(&config), cache.handle());
            spawn(move || {
                precompile_contract_with_priority(&code, config, Some(cache.as_ref()), priority)
                    .unwrap()
                    .unwrap();
            })
        };

        // Without a free worker, the first caller keeps the compilation lock
        // while it waits, and the second caller blocks on that lock. Another
        // contract waits in the same queue and must keep its priority.
        let workers = compiler_daemon::occupy_all_workers();
        let other_contract = precompile("other", first);
        wait_until(|| compiler_daemon::waiting_callers(first) == 1);
        let first_caller = precompile("main", first);
        wait_until(|| compiler_daemon::waiting_callers(first) == 2);
        let second_caller = precompile("main", second);
        wait_until(|| compiler_daemon::waiting_callers(second) == 1);
        assert_eq!(compiler_daemon::waiting_callers(first), 1);

        workers.release();
        for caller in [other_contract, first_caller, second_caller] {
            caller.join().unwrap();
        }
        assert_eq!(cache.put_count(), 2, "should have compiled each contract once");
    }
}

#[cfg(feature = "test_features")]
fn wait_until(condition: impl Fn() -> bool) {
    let started = Instant::now();
    while !condition() {
        assert!(started.elapsed() < Duration::from_secs(10), "condition not reached in time");
        sleep(Duration::from_millis(1));
    }
}

/// Verify that a sandboxed worker cannot access filesystem paths and, on
/// kernels supporting Landlock ABI v4, cannot bind a TCP socket. Successful
/// compilation in the other tests proves that IPC and Wasmtime still work.
#[cfg(all(target_os = "linux", feature = "test_features"))]
fn test_landlock_sandbox() {
    let config = test_config();
    compiler_daemon::set_test_action_for_next_request(
        compiler_daemon::protocol::TestAction::LandlockProbe,
    );
    let result = compiler_daemon::compile_in_subprocess(
        &[],
        &config.limit_config,
        CompilePriority::Critical,
    )
    .unwrap()
    .unwrap();
    assert!(result.is_empty());
}

/// A worker that stops responding is killed and its request is reported as an
/// unknown compilation error. A subsequent compile proves the pool remains usable.
#[cfg(feature = "test_features")]
fn test_worker_timeout_is_unknown_compilation_error() {
    let config = test_config();
    let started = Instant::now();
    compiler_daemon::set_test_action_for_next_request(
        compiler_daemon::protocol::TestAction::Timeout,
    );
    let result = compiler_daemon::compile_in_subprocess(
        &[],
        &config.limit_config,
        CompilePriority::Critical,
    );
    let Err(VMRunnerError::WasmCompilationUnknownError { debug_message }) = result else {
        panic!("expected unknown compilation error after daemon timeout");
    };
    assert!(debug_message.contains("timed out during compilation request"), "{debug_message}");
    assert!(started.elapsed() < Duration::from_secs(5), "daemon timeout took too long");
    let state = compiler_daemon::worker_pool_state();
    assert_eq!(state.live, state.idle, "timeout leaked a worker permit: {state:?}");

    let prepared = prepared_module(&config, 99, 1);
    let compiled = compiler_daemon::compile_in_subprocess(
        &prepared,
        &config.limit_config,
        CompilePriority::Critical,
    )
    .unwrap()
    .unwrap();
    assert!(!compiled.is_empty());
}

/// A worker crash is reported as an unknown compilation error. The runtime
/// handles this like an unknown execution error when producing the outcome.
#[cfg(feature = "test_features")]
fn test_worker_crash_is_unknown_compilation_error() {
    let config = test_config();
    compiler_daemon::set_test_action_for_next_request(compiler_daemon::protocol::TestAction::Abort);
    let result = compiler_daemon::compile_in_subprocess(
        &[],
        &config.limit_config,
        CompilePriority::Critical,
    );
    assert_matches!(result, Err(VMRunnerError::WasmCompilationUnknownError { .. }));
    let state = compiler_daemon::worker_pool_state();
    assert_eq!(state.live, state.idle, "worker crash leaked a worker permit: {state:?}");
}

/// Engine construction depends on local process resources and configuration.
/// Its failure must remain an unavailable error and must not be persisted as a
/// deterministic contract compilation error.
#[cfg(feature = "test_features")]
fn test_engine_creation_failure_is_not_cached() {
    let config = Arc::new(test_config());
    let code =
        ContractCode::new(wat::parse_str(r#"(module (func (export "main")))"#).unwrap(), None);
    let cache = MockContractRuntimeCache::default();

    compiler_daemon::set_test_action_for_next_request(
        compiler_daemon::protocol::TestAction::EngineCreationFailure,
    );
    let result = precompile_contract(&code, config, Some(&cache));

    assert_matches!(result, Err(VMRunnerError::WasmCompilationUnknownError { .. }));
    assert_eq!(cache.len(), 0, "daemon-local failure was cached");
    assert_eq!(cache.put_count(), 0, "daemon-local failure attempted a cache write");
}
