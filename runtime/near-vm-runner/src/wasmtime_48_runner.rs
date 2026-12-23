use crate::compiler_daemon::protocol::WasmtimeVersion;
pub(crate) use implementation::*;
use wasmtime::WasmFeatures;
pub(super) use wasmtime_48 as wasmtime;

// Shared code with other wasmtime versions
#[path = "wasmtime_runner/implementation.rs"]
mod implementation;
#[cfg(test)]
#[path = "wasmtime_runner/test_logic.rs"]
pub(crate) mod test_logic;

const WASMTIME_VERSION: WasmtimeVersion = WasmtimeVersion::V48;

fn apply_version_specific_config(config: &mut wasmtime::Config) {
    // Wasmtime 48 validates this relationship even when async support is disabled.
    config.async_stack_size(1024 * 1024 * 1024);
    // Explicitly turn these off, independent of cargo features and wasmtime defaults.
    config.gc_support(false).wasm_features(
        WasmFeatures::EXCEPTIONS
            | WasmFeatures::THREADS
            | WasmFeatures::SHARED_EVERYTHING_THREADS
            | WasmFeatures::CM_ASYNC,
        false,
    );
}

fn compilation_strategy() -> wasmtime::Strategy {
    wasmtime::Strategy::Winch
}

// TODO: Move these cases into the shared trap match once Wasmtime 45 is dropped.
fn is_disabled_feature_trap(trap: wasmtime::Trap) -> bool {
    // These require component-model async or exception-handling features, which NEAR disables.
    matches!(trap, wasmtime::Trap::WaitableSyncAndAsync | wasmtime::Trap::UncaughtException)
}
