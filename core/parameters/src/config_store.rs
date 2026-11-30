use crate::config::{
    BandwidthSchedulerConfig, CongestionControlConfig, RuntimeConfig, WitnessConfig,
};
use crate::parameter_table::{ParameterTable, ParameterTableDiff};
use crate::vm;
use near_primitives_core::types::{ProtocolVersion, VmGeneration};
use near_primitives_core::version::{MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

macro_rules! include_config {
    ($file:expr) => {
        include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/res/runtime_configs/", $file))
    };
}

/// The base config file with all initial parameter values defined.
/// Later version are calculated by applying diffs to this base.
static BASE_CONFIG: &str = include_config!("parameters.yaml");

/// Protocol versions that change the consensus VM generation.
///
/// Add a version whenever its VM config changes. Do not immediately remove
/// deployed versions from this when they fall below `MIN_SUPPORTED_PROTOCOL_VERSION`.
/// At least one vm generation below `MIN_SUPPORTED_PROTOCOL_VERSION` must be
/// maintained, older entries may be removed safely.
const VM_GENERATION_VERSIONS: &[ProtocolVersion] = &[0, 85, 87, 88, 89, 157];

/// Stores pairs of protocol versions for which runtime config was updated and
/// the file containing the diffs in bytes.
static CONFIG_DIFFS: &[(ProtocolVersion, &str)] = &[
    (87, include_config!("87.yaml")),
    (88, include_config!("88.yaml")),
    (89, include_config!("89.yaml")),
    (157, include_config!("157.yaml")),
    (158, include_config!("158.yaml")),
];

/// Stores runtime config for each protocol version where it was updated.
#[derive(Clone, Debug)]
pub struct RuntimeConfigStore {
    /// Maps protocol version to the config.
    store: BTreeMap<ProtocolVersion, Arc<RuntimeConfig>>,
}

impl RuntimeConfigStore {
    /// Constructs a new store.
    pub fn new() -> Self {
        let mut params: ParameterTable =
            BASE_CONFIG.parse().expect("Failed parsing base parameter file.");

        let mut store = BTreeMap::new();
        let initial_config = RuntimeConfig::new(&params).unwrap_or_else(|err| {
            panic!(
                "Failed generating `RuntimeConfig` from parameters for base parameter file. \
                 Error: {err:?}"
            )
        });
        store.insert(0, Arc::new(initial_config));

        for (protocol_version, diff_bytes) in CONFIG_DIFFS {
            let diff: ParameterTableDiff = diff_bytes.parse().unwrap_or_else(|err| {
                panic!(
                    "Failed parsing runtime parameters diff for version {protocol_version}. \
                     Error: {err:?}"
                )
            });
            params.apply_diff(diff).unwrap_or_else(|err| {
                panic!(
                    "Failed applying diff to `RuntimeConfig` for version {protocol_version}. \
                     Error: {err}"
                )
            });
            store.insert(
                *protocol_version,
                Arc::new(RuntimeConfig::new(&params).unwrap_or_else(|err| {
                    panic!(
                        "Failed generating `RuntimeConfig` from parameters for \
                         version {protocol_version}. Error: {err:?}"
                    )
                })),
            );
        }

        Self { store }
    }

    /// Create store of runtime configs for the given chain id.
    ///
    /// In benchmarknet, we are measuring the peak throughput that the NEAR network can handle while still being stable.
    /// This requires increasing the limits below that are set too conservatively.
    pub fn for_chain_id(chain_id: &str) -> Self {
        match chain_id {
            near_primitives_core::chains::BENCHMARKNET => {
                let mut config_store = Self::new();
                let mut config = RuntimeConfig::clone(config_store.get_config(PROTOCOL_VERSION));
                config.congestion_control_config = CongestionControlConfig::test_disabled();
                config.bandwidth_scheduler_config = BandwidthSchedulerConfig::test_disabled();
                config.witness_config = WitnessConfig::test_disabled();
                // Limit chunk size to 4MB (~30k transactions)
                // TODO - make this configurable in the cases json.
                config.witness_config.combined_transactions_size_limit = 4_000_000;
                let mut wasm_config = vm::Config::clone(&config.wasm_config);
                wasm_config.limit_config.per_receipt_storage_proof_size_limit = usize::MAX;
                config.wasm_config = Arc::new(wasm_config);
                config_store.store.insert(PROTOCOL_VERSION, Arc::new(config));
                config_store
            }
            near_primitives_core::chains::CONGESTION_CONTROL_TEST => {
                let mut config_store = Self::new();

                // The nayduck tests are tuned to the original congestion control config.
                let mut config = RuntimeConfig::clone(config_store.get_config(PROTOCOL_VERSION));
                config.congestion_control_config = CongestionControlConfig::test_original();

                config_store.store.insert(PROTOCOL_VERSION, Arc::new(config));
                config_store
            }
            _ => Self::new(),
        }
    }

    /// Constructs test store.
    pub fn with_one_config(runtime_config: RuntimeConfig) -> Self {
        Self::new_custom(BTreeMap::from([(0, Arc::new(runtime_config))]))
    }

    /// Constructs store with custom configs. This should only be used for testing.
    pub fn new_custom(store: BTreeMap<ProtocolVersion, Arc<RuntimeConfig>>) -> Self {
        Self { store }
    }

    /// Constructs test store.
    pub fn test() -> Self {
        Self::with_one_config(RuntimeConfig::test())
    }

    /// Constructs test store.
    pub fn test_congestion_control_disabled() -> Self {
        let mut config = RuntimeConfig::test();
        config.congestion_control_config = CongestionControlConfig::test_disabled();

        Self::with_one_config(config)
    }

    /// Constructs store with a single config with zero costs.
    pub fn free() -> Self {
        Self::with_one_config(RuntimeConfig::free())
    }

    /// Returns a `RuntimeConfig` for the corresponding protocol version.
    ///
    /// Protocol versions below `MIN_SUPPORTED_PROTOCOL_VERSION` are clamped up: the current
    /// binary no longer carries the per-version diffs for those versions (they were folded
    /// into the base config), so an exact historical replay is not possible. Archival callers
    /// that replay very old blocks should run a binary that still supports those protocol
    /// versions.
    pub fn get_config(&self, protocol_version: ProtocolVersion) -> &Arc<RuntimeConfig> {
        let protocol_version = protocol_version.max(MIN_SUPPORTED_PROTOCOL_VERSION);
        self.store
            .range((Bound::Unbounded, Bound::Included(protocol_version)))
            .next_back()
            .unwrap_or_else(|| {
                panic!("Not found RuntimeConfig for protocol version {}", protocol_version)
            })
            .1
    }

    /// Protocol version of the most recent VM configuration change.
    pub fn vm_generation(&self, protocol_version: ProtocolVersion) -> VmGeneration {
        // requirement for `partition_point`: strictly increasing numbers,
        // guaranteed by the static-check-1.
        let index = VM_GENERATION_VERSIONS.partition_point(|&version| version <= protocol_version);
        VmGeneration(VM_GENERATION_VERSIONS[index - 1])
    }

    /// Returns a mutable borrow of `RuntimeConfig` for the corresponding protocol version.
    /// See [`Self::get_config`] for the clamping behavior.
    pub fn get_config_mut(&mut self, protocol_version: ProtocolVersion) -> &mut Arc<RuntimeConfig> {
        let protocol_version = protocol_version.max(MIN_SUPPORTED_PROTOCOL_VERSION);
        self.store
            .range_mut((Bound::Unbounded, Bound::Included(protocol_version)))
            .next_back()
            .unwrap_or_else(|| {
                panic!("Not found RuntimeConfig for protocol version {}", protocol_version)
            })
            .1
    }
}

/// static-check-1: a zero baseline and strictly increasing entries cover every
/// protocol version.
const _: () = {
    assert!(VM_GENERATION_VERSIONS[0] == 0);
    let mut index = 1;
    while index < VM_GENERATION_VERSIONS.len() {
        assert!(VM_GENERATION_VERSIONS[index - 1] < VM_GENERATION_VERSIONS[index]);
        index += 1;
    }
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cost::ActionCosts, parameter_table::FeeComponent};
    use near_primitives_core::types::Gas;
    use near_primitives_core::version::{MIN_SUPPORTED_PROTOCOL_VERSION, ProtocolFeature};
    use num_rational::Rational32;
    use std::collections::HashSet;

    #[test]
    fn all_configs_are_specified() {
        let file_versions =
            std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/res/runtime_configs/"))
                .expect("can open config directory");
        let mut files = file_versions
            .into_iter()
            .map(|de| {
                de.expect("dir entry should read successfully")
                    .path()
                    .file_name()
                    .expect("dir entry should have a filename")
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<HashSet<_>>();

        for (ver, _) in super::CONFIG_DIFFS {
            assert!(files.remove(&format!("{ver}.yaml")), "{ver}.yaml file is missing?");
        }

        for file in files {
            let Some((name, "yaml")) = file.rsplit_once(".") else { continue };
            let Ok(version_num) = name.parse::<u32>() else { continue };
            panic!("CONFIG_DIFFS does not contain reference to the {version_num}.yaml file!");
        }
    }

    #[test]
    fn test_parameter_merging() {
        let mut base_params: ParameterTable = BASE_CONFIG.parse().unwrap();
        let base_config = RuntimeConfig::new(&base_params).unwrap();

        let mock_diff_str = r#"
        max_length_storage_key: { old: 2_048, new: 42 }
        action_receipt_creation: {
          old: {
            send_sir: 108_059_500_000,
            send_not_sir: 108_059_500_000,
            execution: 108_059_500_000,
          },
          new: {
            send_sir: 100000000,
            send_not_sir: 108_059_500_000,
            execution: 108_059_500_000,
          },
        }
        "#;

        let mock_diff: ParameterTableDiff = mock_diff_str.parse().unwrap();

        base_params.apply_diff(mock_diff).unwrap();
        let modified_config = RuntimeConfig::new(&base_params).unwrap();

        assert_eq!(modified_config.wasm_config.limit_config.max_length_storage_key, 42);
        assert_eq!(
            modified_config.fees.fee(ActionCosts::new_action_receipt).send_sir,
            FeeComponent::Gas(Gas::from_gas(100000000)),
        );

        assert_eq!(
            base_config.storage_amount_per_byte(),
            modified_config.storage_amount_per_byte()
        );
    }

    /// The signature-verification cost accepts the `{gas, compute}` form, so
    /// its compute cost can be set independently of the gas cost.
    #[test]
    fn test_signature_verification_compute_cost_override() {
        use crate::cost::{ParameterCost, SignatureKind};

        let mut base_params: ParameterTable = BASE_CONFIG.parse().unwrap();
        let mock_diff_str = r#"
        ml_dsa_65_verification_cost: {
          old: 100_000_000_000,
          new: { gas: 200_000_000_000, compute: 300_000_000_000 },
        }
        "#;
        base_params.apply_diff(mock_diff_str.parse().unwrap()).unwrap();
        let modified_config = RuntimeConfig::new(&base_params).unwrap();

        assert_eq!(
            modified_config.fees.signature_verification_costs[SignatureKind::MlDsa65],
            ParameterCost::new(Gas::from_gas(200_000_000_000), 300_000_000_000),
        );
    }

    /// Use snapshot testing to check that the JSON representation of the configurations of each version is unchanged.
    /// If tests fail after an intended change, follow the steps below to update the config files:
    /// 1) Run the following to run tests with cargo insta so it generates all the file differences:
    ///    cargo insta test  -p near-parameters -- tests::test_json_unchanged
    /// 2) Run the following to examine the diffs at each file and see if the changes make sense:
    ///    cargo insta review
    ///    If the changes make sense, accept the changes per file (by responding to the prompts from the command).
    /// Alternatively, add --accept to the first command so that it automatically does step 2.
    #[test]
    #[cfg(not(feature = "nightly"))]
    fn test_json_unchanged() {
        use crate::view::RuntimeConfigView;
        use near_primitives_core::version::PROTOCOL_VERSION;

        let store = RuntimeConfigStore::new();
        let mut any_failure = false;

        for version in store.store.keys() {
            let snapshot_name = format!("{version}.json");
            let config_view = RuntimeConfigView::from(store.get_config(*version).as_ref().clone());
            any_failure |= std::panic::catch_unwind(|| {
                insta::assert_json_snapshot!(snapshot_name, config_view, { ".wasm_config.vm_kind" => "<REDACTED>"});
            })
            .is_err();
        }

        // Store the latest values of parameters in a human-readable snapshot.
        {
            let mut params: ParameterTable = BASE_CONFIG.parse().unwrap();
            for (_, diff_bytes) in
                CONFIG_DIFFS.iter().filter(|(version, _)| *version <= PROTOCOL_VERSION)
            {
                params.apply_diff(diff_bytes.parse().unwrap()).unwrap();
            }
            insta::with_settings!({
                snapshot_path => "../res/runtime_configs",
                prepend_module_to_snapshot => false,
                description => "THIS IS AN AUTOGENERATED FILE. DO NOT EDIT THIS FILE DIRECTLY.",
                omit_expression => true,
            }, {
                any_failure |= std::panic::catch_unwind(|| {
                    insta::assert_snapshot!("parameters", params);
                }).is_err();
            });
        }
        if any_failure {
            panic!("some snapshot assertions failed");
        }
    }

    #[test]
    fn test_benchmarknet_config() {
        let store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::BENCHMARKNET);
        let config = store.get_config(PROTOCOL_VERSION);
        assert_eq!(config.witness_config.main_storage_proof_size_soft_limit, u64::MAX);
    }

    #[test]
    fn testnet_config_matches_mainnet_config_for_supported_versions() {
        let testnet_store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::TESTNET);
        let mainnet_store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::MAINNET);
        for version in MIN_SUPPORTED_PROTOCOL_VERSION..=PROTOCOL_VERSION {
            assert_eq!(
                testnet_store.get_config(version),
                mainnet_store.get_config(version),
                "protocol version {version}"
            );
        }
    }

    /// Make sure that protocol feature flag and runtime config are in sync for universal accounts.
    #[test]
    fn test_universal_accounts_enabled() {
        let store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::MAINNET);
        let version = ProtocolFeature::UniversalAccounts.protocol_version();
        assert!(store.get_config(version).wasm_config.universal_accounts);
        // Checking the version before is what actually pins the two together. Diffs
        // accumulate, so if the feature moved to a later version and the diff stayed
        // put, the flag would still read as on at the feature's own version.
        assert!(!store.get_config(version - 1).wasm_config.universal_accounts);
    }

    /// Make sure that protocol feature flag and runtime config are in sync for
    /// the external contract calls gas budget.
    #[test]
    fn test_external_contract_calls_budget() {
        let store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::MAINNET);
        let version = ProtocolFeature::ExternalContractCalls.protocol_version();
        let budget =
            |version| store.get_config(version).wasm_config.limit_config.max_gas_burnt_external;
        assert_eq!(budget(version), Gas::from_teragas(20));
        assert_eq!(budget(version - 1), Gas::ZERO);

        let limits = |version| store.get_config(version).external_calls_config;
        let after = limits(version);
        assert_eq!(after.max_call_size, 20_480);
        assert_eq!(after.max_call_recorded_size, 51_200);
        assert_eq!(after.chunk_compute_share, Rational32::new(2, 5));
        assert_eq!(after.chunk_storage_proof_share, Rational32::new(1, 10));
        assert_eq!(after.chunk_transactions_size_share, Rational32::new(1, 40));
        assert_eq!(after.max_calls_per_chunk, 100);
        let before = limits(version - 1);
        assert_eq!(before.max_call_size, 0);
        assert_eq!(before.max_call_recorded_size, 0);
        assert_eq!(before.chunk_compute_share, Rational32::from_integer(0));
        assert_eq!(before.chunk_storage_proof_share, Rational32::from_integer(0));
        assert_eq!(before.chunk_transactions_size_share, Rational32::from_integer(0));
        assert_eq!(before.max_calls_per_chunk, 0);
    }

    /// Same pairing for the canonical universal state init: the flag and the fees it comes
    /// with must switch on at the version of the protocol feature, and not before.
    #[test]
    fn test_canonical_universal_state_init_enabled() {
        let store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::MAINNET);
        let version = ProtocolFeature::CanonicalUniversalStateInit.protocol_version();
        let before = store.get_config(version - 1);
        let after = store.get_config(version);
        assert!(!before.wasm_config.canonical_universal_state_init);
        assert!(after.wasm_config.canonical_universal_state_init);
        // The fees are repriced for the check, in the same version.
        let per_entry = ActionCosts::universal_state_init_entry;
        assert_eq!(before.fees.fee(per_entry).send_sir.gas(), Gas::ZERO);
        assert_ne!(after.fees.fee(per_entry).send_sir.gas(), Gas::ZERO);
    }

    #[test]
    fn test_max_storage_value_fits_receipt_storage_proof() {
        // Room for the trie path to the value and the receipt's other reads.
        const MARGIN: u64 = 128 * 1024;

        let store = RuntimeConfigStore::for_chain_id(near_primitives_core::chains::MAINNET);
        let feature_version = ProtocolFeature::RaisePerReceiptStorageProofLimit.protocol_version();
        for version in feature_version..=feature_version.max(PROTOCOL_VERSION) {
            let limits = &store.get_config(version).wasm_config.limit_config;
            assert!(
                limits.max_length_storage_value + limits.max_length_storage_key + MARGIN
                    <= limits.per_receipt_storage_proof_size_limit as u64,
                "max storage value does not fit at protocol version {version}"
            );
        }
    }

    /// Tests th validity of `VM_GENERATION_VERSIONS`.
    ///
    /// If this fails, you have probably made a change that requires the
    /// consensus-level Wasm code cache to be invalidated on a protocol upgrade.
    /// If so, simply add the protocol version to `VM_GENERATION_VERSIONS`.
    #[test]
    fn vm_generation_versions_match_vm_config_changes() {
        let store = RuntimeConfigStore::new();
        // The first generation is a historical identity: its defining diff may
        // already have been folded away. Validate every subsequent version.
        let mut expected = store.vm_generation(MIN_SUPPORTED_PROTOCOL_VERSION);
        // Include scheduled diffs and listed generations, even in stable builds.
        // This catches both missing transitions and entries without a VM change.
        let last_version = PROTOCOL_VERSION
            .max(CONFIG_DIFFS.last().unwrap().0)
            .max(*VM_GENERATION_VERSIONS.last().unwrap());
        for version in MIN_SUPPORTED_PROTOCOL_VERSION + 1..=last_version {
            if store.get_config(version).wasm_config != store.get_config(version - 1).wasm_config {
                expected = VmGeneration(version);
            }
            assert_eq!(store.vm_generation(version), expected, "protocol version {version}");
        }
    }

    /// Makes sure yaml files are properly cleaned up for the no longer supported protocol versions
    #[test]
    fn test_no_deprecated_config() {
        let min_config_protocol_version = CONFIG_DIFFS[0].0;
        assert!(
            min_config_protocol_version > MIN_SUPPORTED_PROTOCOL_VERSION,
            "CONFIG_DIFFS includes protocol version {} ≤ MIN_SUPPORTED_PROTOCOL_VERSION ({})",
            min_config_protocol_version,
            MIN_SUPPORTED_PROTOCOL_VERSION
        );
    }

    /// External calls take the size of their contract's code from the loading fee's charge, which
    /// only `fix_contract_loading_cost` makes, and apply panics without it.
    #[test]
    fn test_external_calls_have_contract_loading_cost_fix() {
        let store = RuntimeConfigStore::new();
        for version in MIN_SUPPORTED_PROTOCOL_VERSION..=PROTOCOL_VERSION {
            if ProtocolFeature::ExternalContractCalls.enabled(version) {
                let config = store.get_config(version);
                assert!(
                    config.wasm_config.fix_contract_loading_cost,
                    "external calls without fix_contract_loading_cost at protocol version {version}"
                );
            }
        }
    }

    /// The largest contract fits both the receipts' and the external calls' compilation budget.
    /// External calls get no overrun, so without this a contract that is not compiled yet, as
    /// every contract is after a VM config change, and that only external calls run, could never
    /// run.
    #[test]
    fn test_largest_contract_fits_compilation_budget() {
        let store = RuntimeConfigStore::new();
        for version in MIN_SUPPORTED_PROTOCOL_VERSION..=PROTOCOL_VERSION {
            let config = store.get_config(version);
            let max_contract_size = config.wasm_config.limit_config.max_contract_size;
            let budgets = [
                ("receipts", config.max_cold_contract_bytes_per_chunk),
                ("external calls", config.external_calls_config.max_cold_contract_bytes_per_chunk),
            ];
            for (name, budget) in budgets {
                assert!(
                    budget >= max_contract_size,
                    "{name}: {budget} >= {max_contract_size} failed for version {version}"
                );
            }
        }
    }
}
