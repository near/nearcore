use crate::compiler_daemon::protocol::WasmtimeVersion;
pub(crate) use implementation::*;
pub(super) use wasmtime_45 as wasmtime;

// Shared code with other wasmtime versions
#[path = "wasmtime_runner/implementation.rs"]
mod implementation;

const WASMTIME_VERSION: WasmtimeVersion = WasmtimeVersion::V45;

fn apply_version_specific_config(_config: &mut wasmtime::Config) {}

// Winch in Wasmtime 45 lacks wide-arithmetic on aarch64.
fn compilation_strategy() -> wasmtime::Strategy {
    if cfg!(target_arch = "x86_64") {
        wasmtime::Strategy::Winch
    } else {
        wasmtime::Strategy::Cranelift
    }
}

fn is_disabled_feature_trap(_trap: wasmtime::Trap) -> bool {
    false
}
