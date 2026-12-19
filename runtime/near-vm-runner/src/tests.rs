mod cache;
mod chain_id_integration;
mod compile_errors;
#[cfg(feature = "wasmtime_vm")]
mod compiler_daemon;
mod external_call_deposit;
mod external_call_gas_limit;
#[cfg(feature = "wasmtime_vm")]
mod external_call_host_functions;
#[cfg(feature = "prepare")]
mod fuzzers;
mod ml_dsa_verify_integration;
mod p256_verify_integration;
mod regression_tests;
mod rs_contract;
mod runtime_errors;
pub(crate) mod test_builder;
mod ts_contract;
mod universal_state_init_to_account_id_integration;
mod view_call_gas_limit;
mod wasm_validation;

use crate::logic::{ExecutionMode, VMContext};
use near_parameters::RuntimeConfigStore;
use near_parameters::vm::VMKind;
use near_primitives_core::types::{Balance, Gas};
use near_primitives_core::version::PROTOCOL_VERSION;

const CURRENT_ACCOUNT_ID: &str = "alice";
const SIGNER_ACCOUNT_ID: &str = "bob";
const SIGNER_ACCOUNT_PK: [u8; 3] = [0, 1, 2];
const PREDECESSOR_ACCOUNT_ID: &str = "carol";
const REFUND_TO_ACCOUNT_ID: &str = "david";

pub(crate) fn test_vm_config(vm_kind: Option<VMKind>) -> near_parameters::vm::Config {
    let store = RuntimeConfigStore::test();
    let config = store.get_config(PROTOCOL_VERSION).wasm_config.clone();
    near_parameters::vm::Config {
        vm_kind: vm_kind.unwrap_or_else(|| config.vm_kind.replace_with_wasmtime_if_unsupported()),
        ..near_parameters::vm::Config::clone(&config)
    }
}

pub(crate) fn with_vm_variants(runner: impl Fn(VMKind) -> ()) {
    #[allow(unused)]
    let run = move |kind| {
        println!("running test with {kind:?}");
        runner(kind)
    };

    #[cfg(feature = "wasmtime_vm")]
    run(VMKind::Wasmtime);
}

#[cfg(feature = "wasmtime_vm")]
#[test]
fn loaded_module_weight_covers_the_retained_heap() {
    let config = RuntimeConfigStore::new().get_config(PROTOCOL_VERSION).wasm_config.clone();
    // Use the engine selected by this protocol config, not both engines with the same limits.
    // Wasmtime48 without the limits of the newer protocol version is known to be too slow on some contracts.
    if config.wasmtime_48_0_11 {
        crate::wasmtime_48_runner::test_loaded_module_weight::check_loaded_module_weight(config);
    } else {
        crate::wasmtime_45_runner::test_loaded_module_weight::check_loaded_module_weight(config);
    }
}

pub(crate) fn create_context(input: Vec<u8>) -> VMContext {
    VMContext {
        current_account_id: CURRENT_ACCOUNT_ID.parse().unwrap(),
        signer_account_id: SIGNER_ACCOUNT_ID.parse().unwrap(),
        signer_account_pk: Some(Vec::from(&SIGNER_ACCOUNT_PK[..])),
        predecessor_account_id: PREDECESSOR_ACCOUNT_ID.parse().unwrap(),
        refund_to_account_id: REFUND_TO_ACCOUNT_ID.parse().unwrap(),
        input: std::rc::Rc::from(input),
        promise_results: Vec::new().into(),
        block_height: 10,
        block_timestamp: 42,
        epoch_height: 1,
        account_balance: Balance::from_yoctonear(2),
        account_locked_balance: Balance::ZERO,
        storage_usage: 12,
        account_contract: near_primitives_core::account::AccountContract::None,
        attached_deposit: Balance::from_yoctonear(2),
        prepaid_gas: Gas::from_teragas(100),
        random_seed: vec![0, 1, 2],
        execution_mode: ExecutionMode::Internal,
        output_data_receivers: vec![],
    }
}
