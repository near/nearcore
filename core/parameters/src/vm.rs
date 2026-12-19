use crate::cost::{ExtCostsConfig, ParameterCost};
use borsh::BorshSerialize;
use near_primitives_core::hash::CryptoHash;
use near_primitives_core::types::Gas;
use near_primitives_core::universal_state_init::DecodeMode;
use near_schema_checker_lib::ProtocolSchema;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

// NOTE that VMKind is part of serialization protocol, so we cannot remove entries from this list
// if particular VM reached publicly visible networks.
//
// Additionally, this is public only for the purposes of internal tools like the estimator. This
// API should otherwise be considered a private configuration of the `near-vm-runner`
// crate.
#[derive(
    Clone,
    Copy,
    Debug,
    Hash,
    BorshSerialize,
    PartialEq,
    Eq,
    strum::EnumString,
    serde::Serialize,
    serde::Deserialize,
    ProtocolSchema,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
pub enum VMKind {
    /// Wasmer 0.17.x VM. Gone now.
    Wasmer0,
    /// Wasmtime VM.
    Wasmtime,
    /// Wasmer 2.x VM.
    Wasmer2,
    /// NearVM.
    NearVm,
}

impl VMKind {
    pub fn replace_with_wasmtime_if_unsupported(self) -> Self {
        if cfg!(not(target_arch = "x86_64")) { Self::Wasmtime } else { self }
    }
}

/// Describes limits for VM and Runtime.
/// TODO #4139: consider switching to strongly-typed wrappers instead of raw quantities
#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, Hash, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LimitConfig {
    /// Max amount of gas that can be used, excluding gas attached to promises.
    pub max_gas_burnt: Gas,
    /// Max amount of gas that can be burnt by an external contract call,
    /// excluding gas attached to promises.
    pub max_gas_burnt_external: Gas,

    /// How tall the stack is allowed to grow?
    ///
    /// See <https://wiki.parity.io/WebAssembly-StackHeight> to find out how the stack frame cost
    /// is calculated.
    pub max_stack_height: u32,

    /// The initial number of memory pages.
    /// NOTE: It's not a limiter itself, but it's a value we use for initial_memory_pages.
    pub initial_memory_pages: u32,
    /// What is the maximal memory pages amount is allowed to have for a contract.
    pub max_memory_pages: u32,

    /// Limit of memory used by registers.
    pub registers_memory_limit: u64,
    /// Maximum number of bytes that can be stored in a single register.
    pub max_register_size: u64,
    /// Maximum number of registers that can be used simultaneously.
    ///
    /// Note that due to an implementation quirk [read: a bug] in VMLogic, if we
    /// have this number of registers, no subsequent writes to the registers
    /// will succeed even if they replace an existing register.
    pub max_number_registers: u64,

    /// Maximum number of log entries.
    pub max_number_logs: u64,
    /// Maximum total length in bytes of all log messages.
    pub max_total_log_length: u64,
    /// Max total prepaid gas for all function call actions per receipt.
    pub max_total_prepaid_gas: Gas,
    /// Max number of actions per receipt.
    pub max_actions_per_receipt: u64,
    /// Max number of `DeployContract` and `DeployGlobalContract` actions
    /// combined within a single receipt.
    pub max_deploy_actions_per_receipt: u64,
    /// Max total length of all method names (including terminating character) for a function call
    /// permission access key.
    pub max_number_bytes_method_names: u64,
    /// Max length of any method name (without terminating character).
    pub max_length_method_name: u64,
    /// Max length of arguments in a function call action.
    pub max_arguments_length: u64,
    /// Max length of returned data
    pub max_length_returned_data: u64,
    /// Max contract size
    pub max_contract_size: u64,
    /// Max transaction size
    pub max_transaction_size: u64,
    /// Max receipt size
    pub max_receipt_size: u64,
    /// Max storage key size
    pub max_length_storage_key: u64,
    /// Max storage value size
    pub max_length_storage_value: u64,
    /// Max number of promises that a function call can create
    pub max_promises_per_function_call_action: u64,
    /// Max number of input data dependencies
    pub max_number_input_data_dependencies: u64,
    /// Max combined size (in bytes) of the resolved promise inputs a single
    /// receipt may consume.
    pub max_receipt_total_input_size: u64,
    /// Max number of access keys the `UniversalStateInit` actions in one receipt
    /// may commit to, in total.
    ///
    /// Each committed key is priced as a full `AddKey`, at the send rate, so the
    /// whole cost lands when a transaction is converted to a receipt. Without a
    /// cap one transaction converts for more gas than a chunk has, and since
    /// conversion happens before anything is charged, transaction selection
    /// admits it anyway. The bound is per receipt because a receipt can carry
    /// many byte-identical copies of a state init and pays for each of them.
    pub max_universal_state_init_keys: u64,
    /// Max number of storage entries the `DeterministicStateInit` and
    /// `UniversalStateInit` actions in one receipt may carry, in total.
    ///
    /// Each entry costs `..._state_init_per_entry` to execute, which is counted
    /// into the receipt's congestion gas whether or not it is ever burnt. Without
    /// a cap one receipt reserves several times `max_congestion_outgoing_gas`,
    /// pinning the sending shard at full outgoing congestion, which stops it
    /// accepting transactions.
    pub max_state_init_entries: u64,
    /// Max number of gas key nonces the `AddKey` actions in one receipt may add,
    /// in total, including the actions inside a delegate action.
    ///
    /// Each nonce adds to the receipt's execution fees and so to its congestion
    /// gas, but the send fee does not depend on the number of nonces.
    pub max_gas_key_nonces_added_per_receipt: u64,
    /// Max number of gas key nonces the actions in one receipt may remove, in
    /// total. Checked at execution, because the count comes from state.
    ///
    /// Removals are charged as compute only, and the chunk compute limit is
    /// checked between receipts, so without this bound one receipt can use
    /// many times the chunk compute limit.
    pub max_gas_key_nonces_removed_per_receipt: u64,
    /// If present, stores max number of functions in one contract
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_functions_number_per_contract: Option<u64>,
    /// If present, stores max number of locals declared globally in one contract
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_locals_per_contract: Option<u64>,
    /// If present, requires at least this many bytes of contract code per local.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_contract_size_per_local: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_params_per_contract: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_params_per_function: Option<u64>,
    /// If present, stores the max operand stack size (in bytes) at any point
    /// during the execution of a single function. Per-function: not summed
    /// across recursion. Computed by `finite_wasm::max_stack`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_operand_stack_bytes_per_function: Option<u64>,
    /// If present, stores max number of tables declared globally in one contract
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tables_per_contract: Option<u32>,
    /// If present, stores max number of elements in a single contract's table
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_elements_per_contract_table: Option<usize>,
    /// If present, stores max byte size of a single function body in a contract
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_function_body_size: Option<u64>,
    /// If present, stores max byte size of the wasm code after gas instrumentation.
    /// This prevents Cranelift's 24-bit SSA counter from overflowing on
    /// pathologically large contracts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_instrumented_code_size: Option<u64>,
    /// If present, stores max number of basic blocks (block/loop/if) in a single function.
    /// This caps per-function compilation time in Cranelift.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_blocks_per_function: Option<u64>,
    /// If present, stores max total number of basic blocks across all functions in a contract.
    /// This caps total compilation time for a contract.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_blocks_per_contract: Option<u64>,
    /// If present, stores max number of entries in the wasm type section that
    /// a contract may declare.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_types_per_contract: Option<u64>,
    /// If present, stores max number of globals (entries in the wasm global
    /// section) a contract may declare.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_globals_per_contract: Option<u64>,
    /// If present, stores the maximum sum of entries across all element
    /// segments in a contract. Repeated and overlapping entries are counted
    /// individually.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_element_segment_entries_per_contract: Option<u64>,
    /// If present, stores max number of element segments in a contract,
    /// including empty segments.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_element_segments_per_contract: Option<u64>,
    /// Number of blocks after which a yielded promise times out.
    pub yield_timeout_length_in_blocks: u64,
    /// Maximum number of bytes for payload passed over a yield resume.
    pub max_yield_payload_size: u64,
    /// Hard limit on the size of storage proof generated while executing a single receipt.
    pub per_receipt_storage_proof_size_limit: usize,
}

/// Dynamic configuration parameters required for the WASM runtime to
/// execute a smart contract.
///
/// This (`VMConfig`) and `RuntimeFeesConfig` combined are sufficient to define
/// protocol specific behavior of the contract runtime. The former contains
/// configuration for the WASM runtime specifically, while the latter contains
/// configuration for the transaction runtime and WASM runtime.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Config {
    /// Costs for runtime externals
    pub ext_costs: ExtCostsConfig,

    /// Gas cost of a growing memory by single page.
    pub grow_mem_cost: u32,

    /// Gas cost of a regular operation.
    pub regular_op_cost: u32,

    /// Base gas cost of a bulk memory/table operation.
    pub linear_op_base_cost: u64,

    /// Gas cost per unit of a bulk memory/table operation.
    pub linear_op_unit_cost: u64,

    /// The kind of the VM implementation to use
    pub vm_kind: VMKind,

    /// Enable the `FixContractLoadingCost` protocol feature.
    pub fix_contract_loading_cost: bool,

    /// Enable the `FixContractLoadingError` protocol feature: charge the
    /// contract-loading fee and finalize as a gas-bearing abort (instead of a
    /// zero-gas nop) when a compiled module fails to load at
    /// `Module::deserialize`.
    pub fix_contract_loading_error: bool,

    /// Use Wasmtime 48.0.11 instead of the older Wasmtime 45 engine.
    pub wasmtime_48_0_11: bool,

    /// Enable the `UniversalAccounts` protocol feature, which makes `0u` ids
    /// implicit so a transfer can fund one before its state init is applied.
    // TODO(universal-accounts): delete this once MIN_SUPPORTED_PROTOCOL_VERSION is
    // past protocol version 88, where the feature is enabled.
    pub universal_accounts: bool,

    /// Enable the `CanonicalUniversalStateInit` protocol feature: a universal state init is
    /// accepted only in its canonical borsh encoding, which is also what its fees are counted
    /// on. Turns on the check behind the status of `universal_state_init_to_account_id`.
    // TODO(universal-accounts): delete this once MIN_SUPPORTED_PROTOCOL_VERSION is
    // past protocol version 88, where the feature is enabled.
    pub canonical_universal_state_init: bool,

    /// Enable the `FixMlDsaCostCharging` protocol feature, which fixes two
    /// related ML-DSA-65 cost-charging issues:
    /// - gas keys: price the exec (storage) fee on the on-trie identifier length
    ///   (`trie_id_len()`) and the send (transmission) fee on the wire length
    ///   (`len()`), rather than pricing the exec fee on the wire length;
    /// - meta transactions: meter the inner delegate signature verification
    ///   compute on the receiver shard (which runs the verify) instead of the
    ///   signer shard.
    pub fix_ml_dsa_cost_charging: bool,

    /// Enable the `FixRegisterInputCharging` protocol feature. The BLS12-381
    /// host functions with a per-element cost and the yield resume host
    /// functions charge from the length of the input they read, as all other
    /// host functions do. Before, they charged from the `len` argument, which
    /// is `u64::MAX` for register input.
    pub fix_register_input_charging: bool,

    /// Whether to enable the ML-DSA-65 (FIPS 204) signature verification host
    /// function.
    pub ml_dsa_verify_host_fn: bool,

    /// Whether to enable the `sha3_256`, `sha3_384` and `sha3_512` (FIPS-202)
    /// host functions.
    pub sha3_host_fns: bool,

    /// Fix the `(0, ±2)` corner case in BLS12-381 sum and decompress host
    /// functions. These points lie on the curve but outside the G1/G2
    /// subgroup; previously the host function returned an error for them,
    /// now they are handled correctly as required by NEP-488. All other
    /// inputs were already handled correctly.
    pub bls12381_not_in_group_fix: bool,

    /// Describes limits for VM and Runtime.
    pub limit_config: LimitConfig,
}

impl Config {
    /// Computes non-cryptographically-proof hash. The computation is fast but not cryptographically
    /// secure.
    pub fn non_crypto_hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.hash(&mut s);
        s.finish()
    }

    /// Computes a deterministic hash of only the configuration parameters that affect
    /// contract preparation or compiled machine code.
    ///
    /// Runtime-only fields (`ext_costs`, runtime feature flags, runtime limits) are excluded so
    /// adding or changing them never invalidates the compiled-contract cache.
    ///
    /// Optional (`Option<_>`) and feature-gated (`bool`) compile-time fields are hashed with a
    /// field-name tag *only* when active (`Some(_)` / `true`), and skipped when `None` / `false`.
    /// This keeps the hash stable across binary upgrades that introduce new disabled
    /// compile-time options. Preserve existing tags and encodings when adding new fields.
    pub fn compilation_hash(&self) -> u64 {
        fn push_tag(buf: &mut Vec<u8>, tag: &str) {
            buf.extend_from_slice(&(tag.len() as u32).to_le_bytes());
            buf.extend_from_slice(tag.as_bytes());
        }
        fn push_u32(buf: &mut Vec<u8>, tag: &str, value: u32) {
            push_tag(buf, tag);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        fn push_u64(buf: &mut Vec<u8>, tag: &str, value: u64) {
            push_tag(buf, tag);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        fn push_opt_u32(buf: &mut Vec<u8>, tag: &str, value: Option<u32>) {
            if let Some(v) = value {
                push_u32(buf, tag, v);
            }
        }
        fn push_opt_u64(buf: &mut Vec<u8>, tag: &str, value: Option<u64>) {
            if let Some(v) = value {
                push_u64(buf, tag, v);
            }
        }

        // Exhaustive destructuring ensures every new field is explicitly classified as either
        // runtime-only (ignored) or compile-time (hashed below).
        let Self {
            // Runtime-only / link-time-only fields (do not affect compiled WASM artifacts):
            ext_costs: _,
            grow_mem_cost: _,
            fix_contract_loading_cost: _,
            fix_contract_loading_error: _,
            universal_accounts: _,
            canonical_universal_state_init: _,
            fix_ml_dsa_cost_charging: _,
            fix_register_input_charging: _,
            ml_dsa_verify_host_fn: _,
            sha3_host_fns: _,
            bls12381_not_in_group_fix: _,
            // Compile-time fields:
            regular_op_cost,
            linear_op_base_cost,
            linear_op_unit_cost,
            vm_kind,
            wasmtime_48_0_11,
            limit_config,
        } = self;

        let LimitConfig {
            // Runtime-only limits (do not affect compiled WASM artifacts):
            max_gas_burnt: _,
            max_gas_burnt_external: _,
            registers_memory_limit: _,
            max_register_size: _,
            max_number_registers: _,
            max_number_logs: _,
            max_total_log_length: _,
            max_total_prepaid_gas: _,
            max_actions_per_receipt: _,
            max_deploy_actions_per_receipt: _,
            max_number_bytes_method_names: _,
            max_length_method_name: _,
            max_arguments_length: _,
            max_length_returned_data: _,
            max_contract_size: _,
            max_transaction_size: _,
            max_receipt_size: _,
            max_length_storage_key: _,
            max_length_storage_value: _,
            max_promises_per_function_call_action: _,
            max_number_input_data_dependencies: _,
            max_receipt_total_input_size: _,
            max_universal_state_init_keys: _,
            max_state_init_entries: _,
            max_gas_key_nonces_added_per_receipt: _,
            max_gas_key_nonces_removed_per_receipt: _,
            yield_timeout_length_in_blocks: _,
            max_yield_payload_size: _,
            per_receipt_storage_proof_size_limit: _,
            // Always-active compile-time limits:
            max_stack_height,
            initial_memory_pages,
            max_memory_pages,
            // Optional compile-time limits (skipped when `None` for forward compatibility):
            max_functions_number_per_contract,
            max_locals_per_contract,
            min_contract_size_per_local,
            max_params_per_contract,
            max_params_per_function,
            max_operand_stack_bytes_per_function,
            max_tables_per_contract,
            max_elements_per_contract_table,
            max_function_body_size,
            max_instrumented_code_size,
            max_blocks_per_function,
            max_blocks_per_contract,
            max_types_per_contract,
            max_globals_per_contract,
            max_element_segment_entries_per_contract,
            max_element_segments_per_contract,
        } = limit_config;

        let mut buf = Vec::with_capacity(512);
        push_tag(&mut buf, "vm_kind");
        vm_kind.serialize(&mut buf).expect("VMKind serialization into Vec cannot fail");
        push_u32(&mut buf, "regular_op_cost", *regular_op_cost);
        push_u64(&mut buf, "linear_op_base_cost", *linear_op_base_cost);
        push_u64(&mut buf, "linear_op_unit_cost", *linear_op_unit_cost);
        push_u32(&mut buf, "max_stack_height", *max_stack_height);
        push_u32(&mut buf, "initial_memory_pages", *initial_memory_pages);
        push_u32(&mut buf, "max_memory_pages", *max_memory_pages);

        push_opt_u64(
            &mut buf,
            "max_functions_number_per_contract",
            *max_functions_number_per_contract,
        );
        push_opt_u64(&mut buf, "max_locals_per_contract", *max_locals_per_contract);
        push_opt_u64(&mut buf, "min_contract_size_per_local", *min_contract_size_per_local);
        push_opt_u64(&mut buf, "max_params_per_contract", *max_params_per_contract);
        push_opt_u64(&mut buf, "max_params_per_function", *max_params_per_function);
        push_opt_u64(
            &mut buf,
            "max_operand_stack_bytes_per_function",
            *max_operand_stack_bytes_per_function,
        );
        push_opt_u32(&mut buf, "max_tables_per_contract", *max_tables_per_contract);
        push_opt_u64(
            &mut buf,
            "max_elements_per_contract_table",
            max_elements_per_contract_table
                .map(|v| u64::try_from(v).expect("max_elements_per_contract_table fits u64")),
        );
        push_opt_u64(&mut buf, "max_function_body_size", *max_function_body_size);
        push_opt_u64(&mut buf, "max_instrumented_code_size", *max_instrumented_code_size);
        push_opt_u64(&mut buf, "max_blocks_per_function", *max_blocks_per_function);
        push_opt_u64(&mut buf, "max_blocks_per_contract", *max_blocks_per_contract);
        push_opt_u64(&mut buf, "max_types_per_contract", *max_types_per_contract);
        push_opt_u64(&mut buf, "max_globals_per_contract", *max_globals_per_contract);
        if *wasmtime_48_0_11 {
            push_tag(&mut buf, "wasmtime_48_0_11");
        }
        push_opt_u64(
            &mut buf,
            "max_element_segment_entries_per_contract",
            *max_element_segment_entries_per_contract,
        );
        push_opt_u64(
            &mut buf,
            "max_element_segments_per_contract",
            *max_element_segments_per_contract,
        );

        let digest = CryptoHash::hash_bytes(&buf);
        u64::from_le_bytes(digest.0[..8].try_into().expect("8-byte prefix"))
    }

    /// How the host function `universal_state_init_to_account_id` checks its bytes: `Strict`
    /// once `canonical_universal_state_init` is on, and `Lenient` before.
    pub fn state_init_decode_mode(&self) -> DecodeMode {
        DecodeMode::strict_if(self.canonical_universal_state_init)
    }

    pub fn make_free(&mut self) {
        self.ext_costs = ExtCostsConfig {
            costs: near_primitives_core::enum_map::enum_map! {
                _ => ParameterCost { gas: Gas::ZERO, compute: 0 }
            },
        };
        self.grow_mem_cost = 0;
        self.regular_op_cost = 0;
        self.linear_op_base_cost = 0;
        self.linear_op_unit_cost = 0;
        self.limit_config.max_gas_burnt = Gas::MAX;
        self.limit_config.max_gas_burnt_external = Gas::MAX;
    }

    /// Enable all protocol features. Only used for gas cost estimations.
    pub fn enable_all_features(&mut self) {
        self.universal_accounts = true;
        self.canonical_universal_state_init = true;
        self.fix_ml_dsa_cost_charging = true;
        self.fix_register_input_charging = true;
        self.ml_dsa_verify_host_fn = true;
        self.sha3_host_fns = true;
        self.bls12381_not_in_group_fix = true;
    }
}

/// Our original code for limiting WASM stack was buggy. We fixed that, but we
/// still have to use old (`V0`) limiter for old protocol versions.
///
/// This struct here exists to enforce that the value in the config is either
/// `0` or `1`. We could have used a `bool` instead, but there's a chance that
/// our current impl isn't perfect either and would need further tweaks in the
/// future.
#[derive(
    Debug,
    Clone,
    Copy,
    Hash,
    PartialEq,
    Eq,
    serde_repr::Serialize_repr,
    serde_repr::Deserialize_repr,
)]
#[repr(u8)]
pub enum ContractPrepareVersion {
    /// Oldest, buggiest version.
    ///
    /// Don't use it unless specifically to support old protocol version.
    V0,
    /// Old, slow and buggy version.
    ///
    /// Better than V0, but don’t use this nevertheless.
    V1,
    /// finite-wasm 0.3.0 based contract preparation code.
    V2,
}

impl ContractPrepareVersion {
    pub fn v0() -> ContractPrepareVersion {
        ContractPrepareVersion::V0
    }
}

#[cfg(test)]
mod tests {
    use super::Config;
    use crate::config::RuntimeConfig;

    #[test]
    fn compilation_hash_ignores_runtime_only_fields() {
        let base = Config::clone(&RuntimeConfig::test().wasm_config);
        let baseline = base.compilation_hash();

        let mut modified = base.clone();
        modified.make_free();
        // `make_free` zeroes `regular_op_cost`/`linear_op_*`, so restore compile-time gas costs
        // and verify `ext_costs`, `grow_mem_cost`, and `max_gas_burnt*` do not change the hash.
        modified.regular_op_cost = base.regular_op_cost;
        modified.linear_op_base_cost = base.linear_op_base_cost;
        modified.linear_op_unit_cost = base.linear_op_unit_cost;
        modified.enable_all_features();
        modified.fix_contract_loading_cost = !base.fix_contract_loading_cost;
        modified.fix_contract_loading_error = !base.fix_contract_loading_error;
        modified.limit_config.max_total_log_length += 1;
        modified.limit_config.max_contract_size += 1;
        modified.limit_config.per_receipt_storage_proof_size_limit += 1;

        assert_eq!(modified.compilation_hash(), baseline);
        assert_ne!(modified.non_crypto_hash(), base.non_crypto_hash());
    }

    #[test]
    fn compilation_hash_changes_on_compile_time_fields() {
        let base = Config::clone(&RuntimeConfig::test().wasm_config);
        let baseline = base.compilation_hash();

        let mut mod_op_cost = base.clone();
        mod_op_cost.regular_op_cost += 1;
        assert_ne!(mod_op_cost.compilation_hash(), baseline);

        let mut mod_stack = base.clone();
        mod_stack.limit_config.max_stack_height += 1;
        assert_ne!(mod_stack.compilation_hash(), baseline);

        let mut mod_globals = base.clone();
        mod_globals.limit_config.max_globals_per_contract =
            Some(mod_globals.limit_config.max_globals_per_contract.unwrap_or(0) + 1);
        assert_ne!(mod_globals.compilation_hash(), baseline);

        let mut mod_wasmtime = base.clone();
        mod_wasmtime.wasmtime_48_0_11 = !mod_wasmtime.wasmtime_48_0_11;
        assert_ne!(mod_wasmtime.compilation_hash(), baseline);

        let mut mod_elem_segments = base.clone();
        mod_elem_segments.limit_config.max_element_segments_per_contract =
            Some(mod_elem_segments.limit_config.max_element_segments_per_contract.unwrap_or(0) + 1);
        assert_ne!(mod_elem_segments.compilation_hash(), baseline);

        let mut mod_elem_entries = base;
        mod_elem_entries.limit_config.max_element_segment_entries_per_contract = Some(
            mod_elem_entries.limit_config.max_element_segment_entries_per_contract.unwrap_or(0) + 1,
        );
        assert_ne!(mod_elem_entries.compilation_hash(), baseline);
    }

    #[test]
    fn compilation_hash_skips_none_optional_limits() {
        let mut config = Config::clone(&RuntimeConfig::test().wasm_config);
        config.limit_config.max_globals_per_contract = None;
        let without_globals = config.compilation_hash();

        config.limit_config.max_globals_per_contract = Some(65_536);
        let with_globals = config.compilation_hash();

        assert_ne!(without_globals, with_globals);
    }

    #[test]
    fn compilation_hash_matches_pinned_golden_value() {
        let mut config = Config::clone(&RuntimeConfig::test().wasm_config);
        config.vm_kind = super::VMKind::Wasmtime;
        config.wasmtime_48_0_11 = false;
        config.regular_op_cost = 822_756;
        config.linear_op_base_cost = 648;
        config.linear_op_unit_cost = 64;
        config.limit_config.max_stack_height = 16_384;
        config.limit_config.initial_memory_pages = 1024;
        config.limit_config.max_memory_pages = 2048;
        config.limit_config.max_functions_number_per_contract = Some(10_000);
        config.limit_config.max_locals_per_contract = Some(1_000_000);
        config.limit_config.min_contract_size_per_local = None;
        config.limit_config.max_params_per_contract = None;
        config.limit_config.max_params_per_function = Some(256);
        config.limit_config.max_operand_stack_bytes_per_function = None;
        config.limit_config.max_tables_per_contract = Some(1);
        config.limit_config.max_elements_per_contract_table = Some(10_000);
        config.limit_config.max_function_body_size = Some(4_194_304);
        config.limit_config.max_instrumented_code_size = Some(6_291_456);
        config.limit_config.max_blocks_per_function = None;
        config.limit_config.max_blocks_per_contract = None;
        config.limit_config.max_types_per_contract = Some(16_384);
        config.limit_config.max_globals_per_contract = None;
        config.limit_config.max_element_segment_entries_per_contract = None;
        config.limit_config.max_element_segments_per_contract = None;

        // Pinned digest guards against accidental tag, field-order, or encoding drift.
        assert_eq!(config.compilation_hash(), 1_396_867_495_547_672_563);
    }
}
