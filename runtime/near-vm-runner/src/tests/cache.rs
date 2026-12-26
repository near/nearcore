use super::{create_context, test_vm_config, with_vm_variants};
use crate::cache::{CompiledContractInfo, ContractRuntimeCache};
use crate::logic::Config;
use crate::logic::errors::VMRunnerError;
use crate::logic::mocks::mock_external::MockedExternal;
use crate::runner::{VMKindExt, VMResult};
use crate::{ContractCode, MockContractRuntimeCache};
use assert_matches::assert_matches;
use near_parameters::RuntimeFeesConfig;
use near_parameters::vm::VMKind;
use near_primitives_core::hash::CryptoHash;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn test_caches_compilation_error() {
    with_vm_variants(|vm_kind: VMKind| {
        let config = Arc::new(test_vm_config(Some(vm_kind)));
        // The cache is currently properly implemented only for Wasmtime
        match vm_kind {
            VMKind::Wasmtime => {}
            VMKind::Wasmer0 | VMKind::Wasmer2 | VMKind::NearVm => return,
        }
        let cache = MockContractRuntimeCache::default();
        let code = [42; 1000];
        let code = ContractCode::new(code.to_vec(), None);
        let terragas = 1000000000000u64;
        assert_eq!(cache.len(), 0);
        let outcome1 = make_cached_contract_call_vm(
            Arc::clone(&config),
            &cache,
            &code,
            Some(&code),
            "method_name1",
            terragas,
            vm_kind,
        )
        .expect("bad failure");
        println!("{:?}", cache);
        assert_eq!(cache.len(), 1);
        let outcome2 = make_cached_contract_call_vm(
            Arc::clone(&config),
            &cache,
            &code,
            None,
            "method_name2",
            terragas,
            vm_kind,
        )
        .expect("bad failure");
        assert_eq!(outcome1.aborted.as_ref(), outcome2.aborted.as_ref());
    })
}

#[test]
fn test_does_not_cache_io_error() {
    with_vm_variants(|vm_kind: VMKind| {
        let config = Arc::new(test_vm_config(Some(vm_kind)));
        match vm_kind {
            VMKind::Wasmtime => {}
            VMKind::Wasmer0 | VMKind::Wasmer2 | VMKind::NearVm => return,
        }

        let code = near_test_contracts::trivial_contract();
        let code = ContractCode::new(code.to_vec(), None);
        let prepaid_gas = 10u64.pow(12);
        let cache = FaultingContractRuntimeCache::default();

        cache.set_read_fault(true);
        let result = make_cached_contract_call_vm(
            Arc::clone(&config),
            &cache,
            &code,
            None,
            "main",
            prepaid_gas,
            vm_kind,
        );
        assert_matches!(
            result.err(),
            Some(VMRunnerError::CacheError(crate::logic::errors::CacheError::ReadError(_)))
        );
        cache.set_read_fault(false);

        cache.set_write_fault(true);
        let result = make_cached_contract_call_vm(
            Arc::clone(&config),
            &cache,
            &code,
            Some(&code),
            "main",
            prepaid_gas,
            vm_kind,
        );
        assert_matches!(
            result.err(),
            Some(VMRunnerError::CacheError(crate::logic::errors::CacheError::WriteError(_)))
        );
        cache.set_write_fault(false);
    })
}

fn make_cached_contract_call_vm(
    config: Arc<Config>,
    cache: &dyn ContractRuntimeCache,
    source: &ContractCode,
    code: Option<&ContractCode>,
    method_name: &str,
    prepaid_gas: u64,
    vm_kind: VMKind,
) -> VMResult {
    // Pay for the known source length even when a cache hit needs no source body.
    let code_hash = *source.hash();
    let mut fake_external = if let Some(code) = code {
        MockedExternal::with_code_and_hash(code_hash, code.clone_for_tests())
    } else {
        MockedExternal::new()
    };
    fake_external.code_hash = code_hash;
    let mut context = create_context(vec![]);
    let fees = Arc::new(RuntimeFeesConfig::test());
    context.prepaid_gas = near_primitives_core::types::Gas::from_gas(prepaid_gas);
    let gas_counter = context
        .make_gas_counter(&config)
        .prepare_for_contract(&config, method_name, source.code().len() as u64)
        .expect("contract loading charge failed");
    let runtime = vm_kind.runtime(config).expect("runtime has not been compiled");
    runtime.prepare(&fake_external, Some(cache), gas_counter, method_name).run(
        &mut fake_external,
        &context,
        fees,
    )
}

#[test]
#[cfg(all(feature = "wasmtime_vm", target_arch = "x86_64"))]
fn test_wasmtime_45_artifact_output_stability() {
    use crate::prepare;
    use crate::wasmtime_45_runner::WasmtimeVM;
    // If this test has failed, you want to adjust the necessary constants so that `cache::vm_hash`
    // changes (and only then the hashes here).
    //
    // Note that this test is a best-effort fish net. Some changes that should modify the hash will
    // fall through the cracks here, but hopefully it should catch most of the fish just fine.
    //
    // Additionally, note that changing some dependencies can change the hashes here without
    // needing to update the VM hash (such as updating the version of wasm-smith,) but updating the
    // vm_hash version is relatively harmless and safe thing to do regardless.
    let seeds = [2, 3, 5, 7, 11, 13, 17];
    let prepared_hashes = [
        // See the above comment if you want to change this
        12449640751251113238,
        6667984442121282965,
        5326763896713807329,
        7732431717957140339,
        3109521814084239259,
        10353595027846323532,
        10277454382572670711,
    ];
    let compiled_hashes = [
        // See the above comment if you want to change this
        18398657297136652288,
        4395750759731964238,
        10687058908676857485,
        4083849490329627831,
        4083953055971019092,
        12127869056073181342,
        8546304616986758203,
    ];
    let mut got_prepared_hashes = Vec::with_capacity(seeds.len());
    let mut got_compiled_hashes = Vec::with_capacity(seeds.len());
    for seed in seeds {
        let contract = ContractCode::new(near_test_contracts::arbitrary_contract(seed), None);
        let config = test_vm_config(Some(VMKind::Wasmtime));
        let prepared_code =
            prepare::prepare_contract(contract.code(), &config, VMKind::Wasmtime).unwrap();
        let this_hash = crate::utils::stable_hash((&contract.code(), &prepared_code));
        got_prepared_hashes.push(this_hash);
        if std::env::var_os("NEAR_STABILITY_TEST_WRITE").is_some() {
            std::fs::write(format!("prepared{}", this_hash), prepared_code).unwrap();
        }
        let vm = WasmtimeVM::new_for_target(Arc::new(config), Some("x86_64-unknown-none".into()))
            .unwrap();
        let serialized = vm.compile_uncached(&contract).unwrap().unwrap();
        let this_hash = crate::utils::stable_hash(&serialized);
        got_compiled_hashes.push(this_hash);

        if std::env::var_os("NEAR_STABILITY_TEST_WRITE").is_some() {
            let _ = std::fs::write(format!("artifact{}", this_hash), serialized);
        }
    }

    // These asserts have failed as a result of some change and the following text describes what
    // the implications of the change.
    //
    // Changes to `prepared_hashes` need a protocol version change, and definitely wants a
    // `vm_hash()` version update too. Maybe something else too.
    //
    // If only `compiled_hashes` change you will only need to adjust the `vm_hash()`
    // version so that the previously cached contracts are evicted from the contract cache.
    assert!(
        got_prepared_hashes == prepared_hashes && got_compiled_hashes == compiled_hashes,
        "let prepared_hashes = {:#?};\nlet compiled_hashes = {:#?};",
        got_prepared_hashes,
        got_compiled_hashes
    );
    // Once it has been confirmed that these steps have been done, the expected hashes in this test
    // can be adjusted.
}

#[test]
#[cfg(all(feature = "wasmtime_vm", target_arch = "x86_64"))]
fn test_wasmtime_48_artifact_output_stability() {
    use crate::prepare;
    use crate::wasmtime_48_runner::WasmtimeVM;

    let seeds = [2, 3, 5, 7, 11, 13, 17];
    let prepared_hashes = [
        12449640751251113238,
        6667984442121282965,
        5326763896713807329,
        7732431717957140339,
        3109521814084239259,
        10353595027846323532,
        10277454382572670711,
    ];
    let compiled_hashes = [
        5407437248829208952,
        17495812854276031755,
        8229477883158190378,
        1079208463753391441,
        15496791674279700297,
        17298792398375088095,
        6525013745090710537,
    ];
    let mut got_prepared_hashes = Vec::with_capacity(seeds.len());
    let mut got_compiled_hashes = Vec::with_capacity(seeds.len());
    for seed in seeds {
        let contract = ContractCode::new(near_test_contracts::arbitrary_contract(seed), None);
        let config = test_vm_config(Some(VMKind::Wasmtime));
        let prepared_code =
            prepare::prepare_contract(contract.code(), &config, VMKind::Wasmtime).unwrap();
        got_prepared_hashes.push(crate::utils::stable_hash((&contract.code(), &prepared_code)));
        let vm = WasmtimeVM::new_for_target(Arc::new(config), Some("x86_64-unknown-none".into()))
            .unwrap();
        let serialized = vm.compile_uncached(&contract).unwrap().unwrap();
        got_compiled_hashes.push(crate::utils::stable_hash(&serialized));
    }

    assert!(
        got_prepared_hashes == prepared_hashes && got_compiled_hashes == compiled_hashes,
        "let prepared_hashes = {:#?};\nlet compiled_hashes = {:#?};",
        got_prepared_hashes,
        got_compiled_hashes
    );
}

#[cfg(feature = "wasmtime_vm")]
fn sparse_wasm_contract() -> Vec<u8> {
    // A tiny contract declaring 1 MiB of linear memory with data bytes at
    // the extremes. Without segment-by-segment initialization, the dense
    // image would blow the compiled artifact up by ~1 MiB.
    near_test_contracts::wat_contract(
        r#"(module
            (memory (export "memory") 16 32)
            (func (export "main"))
            (data (i32.const 0) "\01")
            (data (i32.const 1048575) "\01")
        )"#,
    )
}

#[test]
#[cfg(feature = "wasmtime_vm")]
fn test_wasmtime_45_sparse_contract_compiled_size() {
    use crate::wasmtime_45_runner::WasmtimeVM;
    let contract = ContractCode::new(sparse_wasm_contract(), None);
    let config = test_vm_config(Some(VMKind::Wasmtime));
    let vm = WasmtimeVM::new_for_target(Arc::new(config), None).unwrap();
    let serialized = vm.compile_uncached(&contract).unwrap().unwrap();
    assert!(
        serialized.len() < 500_000,
        "sparse contract compiled to {} bytes; check memory_guaranteed_dense_image_size",
        serialized.len(),
    );
}

#[test]
#[cfg(feature = "wasmtime_vm")]
fn test_wasmtime_48_sparse_contract_compiled_size() {
    use crate::wasmtime_48_runner::WasmtimeVM;
    let contract = ContractCode::new(sparse_wasm_contract(), None);
    let config = test_vm_config(Some(VMKind::Wasmtime));
    let vm = WasmtimeVM::new_for_target(Arc::new(config), None).unwrap();
    let serialized = vm.compile_uncached(&contract).unwrap().unwrap();
    assert!(
        serialized.len() < 500_000,
        "sparse contract compiled to {} bytes; check memory_guaranteed_dense_image_size",
        serialized.len(),
    );
}

#[test]
#[cfg(all(feature = "wasmtime_vm", target_arch = "x86_64"))]
fn test_wasmtime_45_sparse_contract_stability() {
    use crate::prepare;
    use crate::wasmtime_45_runner::WasmtimeVM;
    // Companion to `test_wasmtime_artifact_output_stability`: exercises the
    // sparse-data-segment case that `arbitrary_contract` does not cover.
    // See comments on that test for how to update these hashes.
    let expected_prepared_hash: u64 = 16694328674582109973;
    let expected_compiled_hash: u64 = 8715696257019775285;

    let contract = ContractCode::new(sparse_wasm_contract(), None);
    let config = test_vm_config(Some(VMKind::Wasmtime));
    let prepared_code =
        prepare::prepare_contract(contract.code(), &config, VMKind::Wasmtime).unwrap();
    let prepared_hash = crate::utils::stable_hash((&contract.code(), &prepared_code));
    let vm =
        WasmtimeVM::new_for_target(Arc::new(config), Some("x86_64-unknown-none".into())).unwrap();
    let serialized = vm.compile_uncached(&contract).unwrap().unwrap();
    let compiled_hash = crate::utils::stable_hash(&serialized);

    assert!(
        prepared_hash == expected_prepared_hash && compiled_hash == expected_compiled_hash,
        "let expected_prepared_hash: u64 = {};\nlet expected_compiled_hash: u64 = {};",
        prepared_hash,
        compiled_hash
    );
}

#[test]
#[cfg(all(feature = "wasmtime_vm", target_arch = "x86_64"))]
fn test_wasmtime_48_sparse_contract_stability() {
    use crate::prepare;
    use crate::wasmtime_48_runner::WasmtimeVM;

    let expected_prepared_hash: u64 = 16694328674582109973;
    let expected_compiled_hash: u64 = 8557412820178962891;
    let contract = ContractCode::new(sparse_wasm_contract(), None);
    let config = test_vm_config(Some(VMKind::Wasmtime));
    let prepared_code =
        prepare::prepare_contract(contract.code(), &config, VMKind::Wasmtime).unwrap();
    let prepared_hash = crate::utils::stable_hash((&contract.code(), &prepared_code));
    let vm =
        WasmtimeVM::new_for_target(Arc::new(config), Some("x86_64-unknown-none".into())).unwrap();
    let serialized = vm.compile_uncached(&contract).unwrap().unwrap();
    let compiled_hash = crate::utils::stable_hash(&serialized);

    assert!(
        prepared_hash == expected_prepared_hash && compiled_hash == expected_compiled_hash,
        "let expected_prepared_hash: u64 = {};\nlet expected_compiled_hash: u64 = {};",
        prepared_hash,
        compiled_hash
    );
}

#[cfg(feature = "wasmtime_vm")]
macro_rules! impl_cached_artifact_unwrap {
    ($cached_artifact:path) => {
        impl $cached_artifact {
            /// Convenience helper for tests.
            fn unwrap(self) -> Vec<u8> {
                match self {
                    Self::CompiledBytes(bytes) => bytes,
                    Self::CompilerError(_) => {
                        panic!("contract compilation failed")
                    }
                }
            }
        }
    };
}

#[cfg(feature = "wasmtime_vm")]
impl_cached_artifact_unwrap!(crate::wasmtime_45_runner::CachedArtifact);
#[cfg(feature = "wasmtime_vm")]
impl_cached_artifact_unwrap!(crate::wasmtime_48_runner::CachedArtifact);

/// [`ContractRuntimeCache`] which simulates failures in the underlying
/// database.
#[derive(Default, Clone)]
struct FaultingContractRuntimeCache {
    read_fault: Arc<AtomicBool>,
    write_fault: Arc<AtomicBool>,
    inner: MockContractRuntimeCache,
}

impl FaultingContractRuntimeCache {
    fn set_read_fault(&self, yes: bool) {
        self.read_fault.store(yes, Ordering::SeqCst);
    }

    fn set_write_fault(&self, yes: bool) {
        self.write_fault.store(yes, Ordering::SeqCst);
    }
}

impl ContractRuntimeCache for FaultingContractRuntimeCache {
    fn put(&self, key: &CryptoHash, value: CompiledContractInfo) -> std::io::Result<()> {
        if self.write_fault.swap(false, Ordering::Relaxed) {
            return Err(io::ErrorKind::Other.into());
        }
        self.inner.put(key, value)
    }

    fn get(&self, key: &CryptoHash) -> std::io::Result<Option<CompiledContractInfo>> {
        if self.read_fault.swap(false, Ordering::Relaxed) {
            return Err(io::ErrorKind::Other.into());
        }
        self.inner.get(key)
    }

    fn handle(&self) -> Box<dyn ContractRuntimeCache> {
        Box::new(self.clone())
    }
}

/// Verify that two threads racing to compile the same contract only produce one
/// compilation, and that no lock entries leak in the global map.
#[cfg(feature = "wasmtime_vm")]
#[test]
fn test_no_duplicate_compilation() {
    use crate::cache::get_contract_cache_key;
    use crate::runner::VM;
    use crate::wasmtime_48_runner::{WasmtimeVM, compilation_locks};

    let config = test_vm_config(Some(VMKind::Wasmtime));
    let cache = MockContractRuntimeCache::default();
    let wasm = wat::parse_str(r#"(module (func (export "main")))"#).unwrap();
    let code = ContractCode::new(wasm, None);
    let vm = Arc::new(WasmtimeVM::new_for_target(Arc::new(config.clone()), None).unwrap());
    let cache_key = get_contract_cache_key(*code.hash(), &config, vm.vm_hash());

    // Spawn two threads that both try to precompile the same contract.
    let handles: Vec<_> = (0..2)
        .map(|_| {
            let vm = vm.clone();
            let code = code.clone();
            let cache = cache.handle();
            std::thread::spawn(move || vm.precompile(&code, cache.as_ref()))
        })
        .collect();
    for h in handles {
        h.join().unwrap().unwrap().unwrap();
    }

    assert_eq!(cache.put_count(), 1, "should have compiled only once");
    assert!(
        !compilation_locks().contains_key(&cache_key),
        "lock entry for this contract should be cleaned up"
    );
}

/// Changing runtime-only VM parameters (host function availability, `ext_costs`, runtime limits)
/// must not invalidate on-disk compiled contracts or change `config_cache_key_signature`.
#[cfg(feature = "wasmtime_vm")]
#[test]
fn test_runtime_only_config_changes_reuse_compiled_cache() {
    let base_config = Arc::new(test_vm_config(Some(VMKind::Wasmtime)));
    let mut updated = (*base_config).clone();
    updated.make_free();
    updated.regular_op_cost = base_config.regular_op_cost;
    updated.linear_op_base_cost = base_config.linear_op_base_cost;
    updated.linear_op_unit_cost = base_config.linear_op_unit_cost;
    updated.fix_contract_loading_cost = !base_config.fix_contract_loading_cost;
    updated.fix_contract_loading_error = !base_config.fix_contract_loading_error;
    updated.sha3_host_fns = !base_config.sha3_host_fns;
    updated.universal_accounts = !base_config.universal_accounts;
    updated.limit_config.max_total_log_length += 1;
    let updated_config = Arc::new(updated);

    assert_eq!(
        crate::cache::config_cache_key_signature(Arc::clone(&base_config)),
        crate::cache::config_cache_key_signature(Arc::clone(&updated_config)),
    );

    let cache = MockContractRuntimeCache::default();
    let wasm = wat::parse_str(r#"(module (func (export "main")))"#).unwrap();
    let code = ContractCode::new(wasm, None);
    let prepaid_gas = 10u64.pow(12);

    let outcome1 = make_cached_contract_call_vm(
        base_config,
        &cache,
        &code,
        Some(&code),
        "main",
        prepaid_gas,
        VMKind::Wasmtime,
    )
    .unwrap();
    assert!(outcome1.aborted.is_none());
    assert_eq!(cache.put_count(), 1);

    // Passing `code = None` proves the second call hits the compiled cache under `updated_config`.
    let outcome2 = make_cached_contract_call_vm(
        updated_config,
        &cache,
        &code,
        None,
        "main",
        prepaid_gas,
        VMKind::Wasmtime,
    )
    .unwrap();
    assert!(outcome2.aborted.is_none());
    assert_eq!(cache.put_count(), 1);
}

/// Enabling a host function must allow reusing the on-disk compiled ELF without serving a stale
/// `LinkError` / unlinked `InstancePre` from the in-memory `AnyCache`.
#[cfg(feature = "wasmtime_vm")]
#[test]
fn test_memory_cache_separates_linked_imports() {
    use crate::cache::FilesystemContractRuntimeCache;
    use crate::logic::errors::FunctionCallError;

    let mut disabled = test_vm_config(Some(VMKind::Wasmtime));
    disabled.sha3_host_fns = false;
    let disabled = Arc::new(disabled);

    let mut enabled = (*disabled).clone();
    enabled.sha3_host_fns = true;
    let enabled = Arc::new(enabled);

    let tempdir = tempfile::TempDir::new().unwrap();
    let cache = FilesystemContractRuntimeCache::with_memory_cache(
        tempdir.path(),
        None::<&str>,
        "contract.cache",
        10,
        None,
        16 * 1024 * 1024,
        std::sync::Arc::new(|task| task()),
    )
    .unwrap();

    let wasm = wat::parse_str(
        r#"(module
            (import "env" "sha3_256" (func $sha3_256 (param i64 i64 i64)))
            (memory 1)
            (func (export "main")
                (call $sha3_256 (i64.const 0) (i64.const 0) (i64.const 0)))
        )"#,
    )
    .unwrap();
    let code = ContractCode::new(wasm, None);
    let prepaid_gas = 10u64.pow(12);

    // Populate both disk cache and memory cache under `sha3_host_fns = false` (must fail linking).
    let outcome1 = make_cached_contract_call_vm(
        Arc::clone(&disabled),
        &cache,
        &code,
        Some(&code),
        "main",
        prepaid_gas,
        VMKind::Wasmtime,
    )
    .unwrap();
    assert_matches!(outcome1.aborted, Some(FunctionCallError::LinkError { .. }));

    // With `sha3_host_fns = true`, on-disk ELF is reused (`code = None`), while memory cache
    // misses and re-links cleanly so the call succeeds.
    assert!(crate::contract_cached(Arc::clone(&enabled), &cache, *code.hash()).unwrap());
    let outcome2 = make_cached_contract_call_vm(
        enabled,
        &cache,
        &code,
        None,
        "main",
        prepaid_gas,
        VMKind::Wasmtime,
    )
    .unwrap();
    assert!(
        outcome2.aborted.is_none(),
        "expected LinkError not to poison memory cache: {:?}",
        outcome2.aborted
    );
}
