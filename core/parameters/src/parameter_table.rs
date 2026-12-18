use super::config::{AccountCreationConfig, RuntimeConfig};
use crate::config::{
    BandwidthSchedulerConfig, CongestionControlConfig, ExternalCallsConfig, WitnessConfig,
};
use crate::cost::{
    ActionCosts, ExtCostsConfig, Fee, ParameterCost, RuntimeFeesConfig, SignatureKind,
    StorageUsageConfig,
};
use crate::parameter::{FeeParameter, Parameter};
use crate::vm::{Config, VMKind};
use near_primitives_core::account::id::ParseAccountError;
use near_primitives_core::types::{AccountId, Balance, Compute, Gas, ShardId};
use num_rational::Rational32;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Represents values supported by parameter config.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
#[serde(untagged)]
pub(crate) enum ParameterValue {
    U64(u64),
    Rational { numerator: i32, denominator: i32 },
    ParameterCost { gas: u64, compute: u64 },
    Fee { send_sir: FeeComponent, send_not_sir: FeeComponent, execution: FeeComponent },
    // Can be used to store either a string or u128. Ideally, we would use a dedicated enum member
    // for u128, but this is currently impossible to express in YAML (see
    // `canonicalize_yaml_string`).
    String(String),
    Flag(bool),
    Vec(Vec<ParameterValue>),
}

/// A single component of a `Fee` (send_sir, send_not_sir, exec), specified as
/// either a plain gas value or as separate gas and compute costs.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Hash, PartialEq, Eq)]
#[serde(untagged)]
pub enum FeeComponent {
    Gas(Gas),
    GasAndCompute { gas: Gas, compute: Compute },
}

impl FeeComponent {
    pub fn gas(&self) -> Gas {
        match self {
            FeeComponent::Gas(gas) => *gas,
            FeeComponent::GasAndCompute { gas, .. } => *gas,
        }
    }

    pub fn compute(&self) -> Compute {
        match self {
            // if not specified separately, compute = gas
            FeeComponent::Gas(gas) => Compute::from(gas.as_gas()),
            FeeComponent::GasAndCompute { compute, .. } => *compute,
        }
    }

    pub fn cost(&self) -> ParameterCost {
        ParameterCost::new(self.gas(), self.compute())
    }
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum ValueConversionError {
    #[error("expected a value of type `{0}`, but could not parse it from `{1:?}`")]
    ParseType(&'static str, ParameterValue),

    #[error("expected an integer of type `{1}` but could not parse it from `{2:?}`")]
    ParseInt(#[source] std::num::ParseIntError, &'static str, ParameterValue),

    #[error("expected an integer of type `{1}` but could not parse it from `{2:?}`")]
    TryFromInt(#[source] std::num::TryFromIntError, &'static str, ParameterValue),

    #[error("expected an account id, but could not parse it from `{1}`")]
    ParseAccountId(#[source] ParseAccountError, String),

    #[error("expected a VM kind, but could not parse it from `{1}`")]
    ParseVmKind(#[source] strum::ParseError, String),

    #[error("invalid rational `{0} / {1}`, the denominator must be non-zero")]
    ZeroDenominator(i32, i32),
}

macro_rules! implement_conversion_to {
    ($($ty: ty),*) => {
        $(impl TryFrom<&ParameterValue> for $ty {
            type Error = ValueConversionError;
            fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
                match value {
                    ParameterValue::U64(v) => <$ty>::try_from(*v).map_err(|err| {
                        ValueConversionError::TryFromInt(
                            err.into(),
                            std::any::type_name::<$ty>(),
                            value.clone(),
                        )
                    }),
                    _ => Err(ValueConversionError::ParseType(
                            std::any::type_name::<$ty>(), value.clone()
                    )),
                }
            }
        })*
    }
}

implement_conversion_to!(u32, u16, u8, i64, i32, i16, i8, usize, isize);

// Not part of `implement_conversion_to!`: its `TryFromInt` branch is unreachable
// for `u64`, because the conversion from `u64` to `u64` cannot fail.
impl TryFrom<&ParameterValue> for u64 {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::U64(v) => Ok(*v),
            _ => Err(ValueConversionError::ParseType(std::any::type_name::<u64>(), value.clone())),
        }
    }
}

impl TryFrom<&ParameterValue> for u128 {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::U64(v) => Ok(u128::from(*v)),
            ParameterValue::String(s) => s.parse().map_err(|err| {
                ValueConversionError::ParseInt(err, std::any::type_name::<u128>(), value.clone())
            }),
            _ => Err(ValueConversionError::ParseType(std::any::type_name::<u128>(), value.clone())),
        }
    }
}

impl TryFrom<&ParameterValue> for bool {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::Flag(b) => Ok(*b),
            ParameterValue::String(s) => match &**s {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(ValueConversionError::ParseType("bool", value.clone())),
            },
            _ => Err(ValueConversionError::ParseType("bool", value.clone())),
        }
    }
}

impl TryFrom<&ParameterValue> for Rational32 {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            &ParameterValue::Rational { numerator, denominator } => {
                if denominator == 0 {
                    return Err(ValueConversionError::ZeroDenominator(numerator, denominator));
                }
                Ok(Rational32::new(numerator, denominator))
            }
            _ => Err(ValueConversionError::ParseType(
                std::any::type_name::<Rational32>(),
                value.clone(),
            )),
        }
    }
}

impl TryFrom<&ParameterValue> for ParameterCost {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::ParameterCost { gas, compute } => {
                Ok(ParameterCost { gas: Gas::from_gas(*gas), compute: *compute })
            }
            // If not specified, compute costs default to gas costs.
            &ParameterValue::U64(v) => Ok(ParameterCost { gas: Gas::from_gas(v), compute: v }),
            _ => Err(ValueConversionError::ParseType(
                std::any::type_name::<ParameterCost>(),
                value.clone(),
            )),
        }
    }
}

impl TryFrom<&ParameterValue> for Gas {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::U64(v) => Ok(Gas::from_gas(u64::from(*v))),
            _ => Err(ValueConversionError::ParseType(std::any::type_name::<Gas>(), value.clone())),
        }
    }
}

impl TryFrom<&ParameterValue> for Balance {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::U64(v) => Ok(Balance::from_yoctonear(u128::from(*v))),
            ParameterValue::String(s) => s.parse::<Balance>().map_err(|_err| {
                ValueConversionError::ParseType(std::any::type_name::<Balance>(), value.clone())
            }),
            _ => Err(ValueConversionError::ParseType(
                std::any::type_name::<Balance>(),
                value.clone(),
            )),
        }
    }
}

impl TryFrom<&ParameterValue> for Fee {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            &ParameterValue::Fee { send_sir, send_not_sir, execution } => {
                Ok(Fee { send_sir: send_sir, send_not_sir: send_not_sir, execution: execution })
            }
            _ => Err(ValueConversionError::ParseType(std::any::type_name::<Fee>(), value.clone())),
        }
    }
}

impl<'a> TryFrom<&'a ParameterValue> for &'a str {
    type Error = ValueConversionError;

    fn try_from(value: &'a ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::String(v) => Ok(v),
            _ => {
                Err(ValueConversionError::ParseType(std::any::type_name::<String>(), value.clone()))
            }
        }
    }
}

impl TryFrom<&ParameterValue> for AccountId {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        let value: &str = value.try_into()?;
        value.parse().map_err(|err| ValueConversionError::ParseAccountId(err, value.to_string()))
    }
}

impl TryFrom<&ParameterValue> for VMKind {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::String(v) => v
                .parse()
                .map(|v: VMKind| v.replace_with_wasmtime_if_unsupported())
                .map_err(|e| ValueConversionError::ParseVmKind(e, value.to_string())),
            _ => {
                Err(ValueConversionError::ParseType(std::any::type_name::<VMKind>(), value.clone()))
            }
        }
    }
}

impl TryFrom<&ParameterValue> for ShardId {
    type Error = ValueConversionError;

    fn try_from(value: &ParameterValue) -> Result<Self, Self::Error> {
        let value = value.try_into()?;
        Ok(ShardId::new(value))
    }
}

impl<'a, T> TryFrom<&'a ParameterValue> for Vec<T>
where
    T: TryFrom<&'a ParameterValue, Error = ValueConversionError>,
{
    type Error = ValueConversionError;

    fn try_from(value: &'a ParameterValue) -> Result<Self, Self::Error> {
        match value {
            ParameterValue::Vec(v) => v.iter().map(|v| T::try_from(v)).collect(),
            _ => {
                Err(ValueConversionError::ParseType(std::any::type_name::<Vec<T>>(), value.clone()))
            }
        }
    }
}

struct FormattedNumber(u64);

impl fmt::Display for FormattedNumber {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut n = self.0;
        let mut parts = Vec::new();
        while n >= 1000 {
            parts.push(format!("{:03}", n % 1000));
            n /= 1000;
        }
        parts.push(n.to_string());
        parts.reverse();
        f.pad(&parts.join("_"))
    }
}

struct FormattedGasComputePair {
    gas: u64,
    compute: u64,
}

impl fmt::Display for FormattedGasComputePair {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{:>20}, compute: {:>20}",
            FormattedNumber(self.gas),
            FormattedNumber(self.compute)
        )
    }
}

struct FormattedFeeComponent(FeeComponent);

impl fmt::Display for FormattedFeeComponent {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.0 {
            FeeComponent::Gas(gas) => write!(f, "{:>20}", FormattedNumber(gas.as_gas())),
            FeeComponent::GasAndCompute { gas, compute } => {
                write!(f, "{}", FormattedGasComputePair { gas: gas.as_gas(), compute })
            }
        }
    }
}

impl core::fmt::Display for ParameterValue {
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        match self {
            ParameterValue::U64(v) => write!(f, "{:>20}", FormattedNumber(*v)),
            ParameterValue::Rational { numerator, denominator } => {
                write!(f, "{numerator} / {denominator}")
            }
            ParameterValue::ParameterCost { gas, compute } => {
                write!(f, "{}", FormattedGasComputePair { gas: *gas, compute: *compute })
            }
            ParameterValue::Fee { send_sir, send_not_sir, execution } => {
                write!(
                    f,
                    "\n- send_sir:     {}\
                    \n- send_not_sir: {}\
                    \n- execution:    {}",
                    FormattedFeeComponent(*send_sir),
                    FormattedFeeComponent(*send_not_sir),
                    FormattedFeeComponent(*execution),
                )
            }
            ParameterValue::String(v) => write!(f, "{v}"),
            ParameterValue::Flag(b) => write!(f, "{b:?}"),
            ParameterValue::Vec(v) => write!(f, "{v:?}"),
        }
    }
}

pub(crate) struct ParameterTable {
    parameters: BTreeMap<Parameter, ParameterValue>,
}

/// Formats `ParameterTable` in human-readable format which is a subject to change and is not
/// intended to be parsed back.
impl core::fmt::Display for ParameterTable {
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        for (key, value) in &self.parameters {
            write!(f, "{key:40}{value}\n")?
        }
        Ok(())
    }
}

/// Changes made to parameters between versions.
pub(crate) struct ParameterTableDiff {
    parameters: BTreeMap<Parameter, (Option<ParameterValue>, Option<ParameterValue>)>,
}

/// Error returned by ParameterTable::from_str() that parses a runtime configuration YAML file.
#[derive(thiserror::Error, Debug)]
pub(crate) enum InvalidConfigError {
    #[error("could not parse `{1}` as a parameter")]
    UnknownParameter(#[source] strum::ParseError, String),
    #[error("could not parse `{1}` as a value")]
    ValueParseError(#[source] serde_yaml::Error, String),
    #[error("could not parse YAML that defines the structure of the config")]
    InvalidYaml(#[source] serde_yaml::Error),
    #[error("config diff expected to contain old value `{1:?}` for parameter `{0}`")]
    OldValueExists(Parameter, Box<ParameterValue>),
    #[error(
        "unexpected old value `{1:?}` for parameter `{0}` in config diff, previous version does not have such a value"
    )]
    NoOldValueExists(Parameter, Box<ParameterValue>),
    #[error("expected old value `{1:?}` but found `{2:?}` for parameter `{0}` in config diff")]
    WrongOldValue(Parameter, Box<ParameterValue>, Box<ParameterValue>),
    #[error("expected a value for `{0}` but found none")]
    MissingParameter(Parameter),
    #[error("failed to convert a value for `{1}`")]
    ValueConversionError(#[source] ValueConversionError, Parameter),
}

impl std::str::FromStr for ParameterTable {
    type Err = InvalidConfigError;
    fn from_str(arg: &str) -> Result<ParameterTable, InvalidConfigError> {
        let yaml_map: BTreeMap<String, serde_yaml::Value> =
            serde_yaml::from_str(arg).map_err(|err| InvalidConfigError::InvalidYaml(err))?;

        let parameters = yaml_map
            .iter()
            .map(|(key, value)| {
                let typed_key: Parameter = key
                    .parse()
                    .map_err(|err| InvalidConfigError::UnknownParameter(err, key.to_owned()))?;
                Ok((typed_key, parse_parameter_value(value)?))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;

        Ok(ParameterTable { parameters })
    }
}

impl TryFrom<&ParameterTable> for RuntimeConfig {
    type Error = InvalidConfigError;

    fn try_from(params: &ParameterTable) -> Result<Self, Self::Error> {
        Ok(RuntimeConfig {
            fees: Arc::new(RuntimeFeesConfig {
                action_fees: enum_map::enum_map! {
                    action_cost => params.get_fee(action_cost)?
                },
                burnt_gas_reward: params.get(Parameter::BurntGasReward)?,
                pessimistic_gas_price_inflation_ratio: params
                    .get(Parameter::PessimisticGasPriceInflation)?,
                gas_refund_penalty: params.get(Parameter::GasRefundPenalty)?,
                min_gas_refund_penalty: params.get(Parameter::MinGasRefundPenalty)?,
                storage_usage_config: StorageUsageConfig {
                    storage_amount_per_byte: params.get(Parameter::StorageAmountPerByte)?,
                    num_bytes_account: params.get(Parameter::StorageNumBytesAccount)?,
                    num_extra_bytes_record: params.get(Parameter::StorageNumExtraBytesRecord)?,
                    global_contract_storage_amount_per_byte: params
                        .get(Parameter::GlobalContractStorageAmountPerByte)?,
                },
                deploy_global_contract_execution_base: params
                    .get(Parameter::DeployGlobalContractExecutionBase)?,
                deploy_global_contract_execution_per_byte: params
                    .get(Parameter::DeployGlobalContractExecutionPerByte)?,
                signature_verification_costs: enum_map::enum_map! {
                    // Extra verification cost relative to the classical
                    // schemes, whose base verification cost is already part of
                    // `action_receipt_creation`. They stay 0 for backwards
                    // compatibility; only ML-DSA-65 carries a charge. Adding a
                    // new `SignatureKind` variant forces a decision here.
                    SignatureKind::Ed25519 | SignatureKind::Secp256k1 => ParameterCost::ZERO,
                    SignatureKind::MlDsa65 => params.get(Parameter::MlDsa65VerificationCost)?,
                },
            }),
            wasm_config: Arc::new(Config {
                ext_costs: ExtCostsConfig {
                    costs: enum_map::enum_map! {
                        cost => params.get(cost.param())?
                    },
                },
                vm_kind: params.get(Parameter::VmKind)?,
                grow_mem_cost: params.get(Parameter::WasmGrowMemCost)?,
                regular_op_cost: params.get(Parameter::WasmRegularOpCost)?,
                linear_op_base_cost: params.get(Parameter::WasmLinearOpBaseCost)?,
                linear_op_unit_cost: params.get(Parameter::WasmLinearOpUnitCost)?,
                limit_config: serde_yaml::from_value(params.yaml_map(Parameter::vm_limits()))
                    .map_err(InvalidConfigError::InvalidYaml)?,
                fix_contract_loading_cost: params.get(Parameter::FixContractLoadingCost)?,
                fix_contract_loading_error: params.get(Parameter::FixContractLoadingError)?,
                wasmtime_48_0_11: params.get(Parameter::Wasmtime48_0_11)?,
                universal_accounts: params.get(Parameter::UniversalAccounts)?,
                canonical_universal_state_init: params
                    .get(Parameter::CanonicalUniversalStateInit)?,
                fix_ml_dsa_cost_charging: params.get(Parameter::FixMlDsaCostCharging)?,
                fix_register_input_charging: params.get(Parameter::FixRegisterInputCharging)?,
                ml_dsa_verify_host_fn: params.get(Parameter::MlDsaVerifyHostFn)?,
                sha3_host_fns: params.get(Parameter::Sha3HostFns)?,
                bls12381_not_in_group_fix: params.get(Parameter::Bls12381NotInGroupFix)?,
            }),
            account_creation_config: AccountCreationConfig {
                min_allowed_top_level_account_length: params
                    .get(Parameter::MinAllowedTopLevelAccountLength)?,
                registrar_account_id: params.get(Parameter::RegistrarAccountId)?,
            },
            congestion_control_config: get_congestion_control_config(params)?,
            witness_config: WitnessConfig {
                main_storage_proof_size_soft_limit: params
                    .get(Parameter::MainStorageProofSizeSoftLimit)?,
                combined_transactions_size_limit: params
                    .get(Parameter::CombinedTransactionsSizeLimit)?,
                new_transactions_validation_state_size_soft_limit: params
                    .get(Parameter::NewTransactionsValidationStateSizeSoftLimit)?,
            },
            external_calls_config: ExternalCallsConfig {
                max_call_size: params.get(Parameter::MaxExternalCallSize)?,
                max_call_recorded_size: params.get(Parameter::MaxExternalCallRecordedSize)?,
                chunk_compute_share: params.get(Parameter::ExternalCallsChunkComputeShare)?,
                chunk_storage_proof_share: params
                    .get(Parameter::ExternalCallsChunkStorageProofShare)?,
                chunk_transactions_size_share: params
                    .get(Parameter::ExternalCallsChunkTransactionsSizeShare)?,
                max_calls_per_chunk: params.get(Parameter::MaxExternalCallsPerChunk)?,
            },
            bandwidth_scheduler_config: BandwidthSchedulerConfig {
                max_shard_bandwidth: params.get(Parameter::MaxShardBandwidth)?,
                max_single_grant: params.get(Parameter::MaxSingleGrant)?,
                max_allowance: params.get(Parameter::MaxAllowance)?,
                max_base_bandwidth: params.get(Parameter::MaxBaseBandwidth)?,
            },
            min_gas_purchase_price: params.get(Parameter::MinGasPurchasePrice)?,
            account_creation_charge: params.get(Parameter::AccountCreationCharge)?,
            max_cold_contract_bytes_per_chunk: params
                .get(Parameter::MaxColdContractBytesPerChunk)?,
        })
    }
}

fn get_congestion_control_config(
    params: &ParameterTable,
) -> Result<CongestionControlConfig, <RuntimeConfig as TryFrom<&ParameterTable>>::Error> {
    let congestion_control_config = CongestionControlConfig {
        max_congestion_incoming_gas: params.get(Parameter::MaxCongestionIncomingGas)?,
        max_congestion_outgoing_gas: params.get(Parameter::MaxCongestionOutgoingGas)?,
        max_congestion_memory_consumption: params.get(Parameter::MaxCongestionMemoryConsumption)?,
        max_congestion_missed_chunks: params.get(Parameter::MaxCongestionMissedChunks)?,
        max_outgoing_gas: params.get(Parameter::MaxOutgoingGas)?,
        min_outgoing_gas: params.get(Parameter::MinOutgoingGas)?,
        allowed_shard_outgoing_gas: params.get(Parameter::AllowedShardOutgoingGas)?,
        max_tx_gas: params.get(Parameter::MaxTxGas)?,
        min_tx_gas: params.get(Parameter::MinTxGas)?,
        reject_tx_congestion_threshold: {
            let rational: Rational32 = params.get(Parameter::RejectTxCongestionThreshold)?;
            *rational.numer() as f64 / *rational.denom() as f64
        },
        min_receipt_congestion_size: params.get(Parameter::MinReceiptCongestionSize)?,
    };
    Ok(congestion_control_config)
}

impl ParameterTable {
    pub(crate) fn apply_diff(
        &mut self,
        diff: ParameterTableDiff,
    ) -> Result<(), InvalidConfigError> {
        for (key, (before, after)) in diff.parameters {
            let old_value = self.parameters.get(&key);
            if old_value != before.as_ref() {
                if old_value.is_none() {
                    return Err(InvalidConfigError::NoOldValueExists(
                        key,
                        Box::new(before.unwrap()),
                    ));
                }
                if before.is_none() {
                    return Err(InvalidConfigError::OldValueExists(
                        key,
                        Box::new(old_value.unwrap().clone()),
                    ));
                }
                return Err(InvalidConfigError::WrongOldValue(
                    key,
                    Box::new(old_value.unwrap().clone()),
                    Box::new(before.unwrap()),
                ));
            }

            if let Some(new_value) = after {
                self.parameters.insert(key, new_value);
            } else {
                self.parameters.remove(&key);
            }
        }
        Ok(())
    }

    fn yaml_map(&self, params: impl Iterator<Item = &'static Parameter>) -> serde_yaml::Value {
        // All parameter values can be serialized as YAML, so we don't ever expect this to fail.
        serde_yaml::to_value(
            params
                .filter_map(|param| Some((param.to_string(), self.parameters.get(param)?)))
                .collect::<BTreeMap<_, _>>(),
        )
        .expect("failed to convert parameter values to YAML")
    }

    /// Read and parse a typed parameter from the `ParameterTable`.
    fn get<'a, T>(&'a self, key: Parameter) -> Result<T, InvalidConfigError>
    where
        T: TryFrom<&'a ParameterValue, Error = ValueConversionError>,
    {
        let value = self.parameters.get(&key).ok_or(InvalidConfigError::MissingParameter(key))?;
        value.try_into().map_err(|err| InvalidConfigError::ValueConversionError(err, key))
    }

    /// Access action fee by `ActionCosts`.
    fn get_fee(&self, cost: ActionCosts) -> Result<Fee, InvalidConfigError> {
        let key: Parameter = format!("{}", FeeParameter::from(cost)).parse().unwrap();
        self.get(key)
    }
}

/// Represents values supported by parameter diff config.
#[derive(serde::Deserialize, Clone, Debug)]
struct ParameterDiffConfigValue {
    old: Option<serde_yaml::Value>,
    new: Option<serde_yaml::Value>,
}

impl std::str::FromStr for ParameterTableDiff {
    type Err = InvalidConfigError;
    fn from_str(arg: &str) -> Result<ParameterTableDiff, InvalidConfigError> {
        let yaml_map: BTreeMap<String, ParameterDiffConfigValue> =
            serde_yaml::from_str(arg).map_err(|err| InvalidConfigError::InvalidYaml(err))?;

        let parameters = yaml_map
            .iter()
            .map(|(key, value)| {
                let typed_key: Parameter = key
                    .parse()
                    .map_err(|err| InvalidConfigError::UnknownParameter(err, key.to_owned()))?;

                let old_value =
                    if let Some(s) = &value.old { Some(parse_parameter_value(s)?) } else { None };

                let new_value =
                    if let Some(s) = &value.new { Some(parse_parameter_value(s)?) } else { None };

                Ok((typed_key, (old_value, new_value)))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        Ok(ParameterTableDiff { parameters })
    }
}

/// Parses a value from YAML to a more restricted type of parameter values.
fn parse_parameter_value(value: &serde_yaml::Value) -> Result<ParameterValue, InvalidConfigError> {
    Ok(serde_yaml::from_value(canonicalize_yaml_value(value)?)
        .map_err(|err| InvalidConfigError::InvalidYaml(err))?)
}

/// Recursively canonicalizes values inside of the YAML structure.
fn canonicalize_yaml_value(
    value: &serde_yaml::Value,
) -> Result<serde_yaml::Value, InvalidConfigError> {
    Ok(match value {
        serde_yaml::Value::String(s) => canonicalize_yaml_string(s)?,
        serde_yaml::Value::Mapping(m) => serde_yaml::Value::Mapping(
            m.iter()
                .map(|(key, value)| {
                    let canonical_value = canonicalize_yaml_value(value)?;
                    Ok((key.clone(), canonical_value))
                })
                .collect::<Result<_, _>>()?,
        ),
        _ => value.clone(),
    })
}

/// Parses a value from the custom format for runtime parameter definitions.
///
/// A value can be a positive integer or a string, with or without quotes.
/// Integers can use underlines as separators (for readability).
///
/// The main purpose of this function is to add support for integers with underscore digit
/// separators which we use in the config but are not supported in YAML.
fn canonicalize_yaml_string(value: &str) -> Result<serde_yaml::Value, InvalidConfigError> {
    if value.is_empty() {
        return Ok(serde_yaml::Value::Null);
    }
    if value.bytes().all(|c| c.is_ascii_digit() || c == '_' as u8) {
        let mut raw_number = value.to_owned();
        raw_number.retain(char::is_numeric);
        // We do not have "arbitrary_precision" serde feature enabled, thus we
        // can only represent integers up to `u64::MAX` as numbers, and
        // `u64::MAX` has 20 digits, so the decision must be made by parsing
        // the value rather than by its length. Larger values, such as `u128`
        // balances, stay strings and are parsed by the parameter consumers.
        if raw_number.parse::<u64>().is_ok() || raw_number.is_empty() {
            serde_yaml::from_str(&raw_number)
                .map_err(|err| InvalidConfigError::ValueParseError(err, value.to_owned()))
        } else {
            Ok(serde_yaml::Value::String(raw_number))
        }
    } else {
        Ok(serde_yaml::Value::String(value.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        InvalidConfigError, ParameterTable, ParameterTableDiff, ParameterValue,
        ValueConversionError, parse_parameter_value,
    };
    use crate::{Parameter, RuntimeConfig};
    use assert_matches::assert_matches;
    use std::collections::BTreeMap;

    #[track_caller]
    fn check_parameter_table(
        base_config: &str,
        diffs: &[&str],
        expected: impl IntoIterator<Item = (Parameter, &'static str)>,
    ) {
        let mut params: ParameterTable = base_config.parse().unwrap();
        for diff in diffs {
            let diff: ParameterTableDiff = diff.parse().unwrap();
            params.apply_diff(diff).unwrap();
        }

        let expected_map = BTreeMap::from_iter(expected.into_iter().map(|(param, value)| {
            (param, {
                assert!(!value.is_empty(), "omit the parameter in the test instead");
                parse_parameter_value(
                    &serde_yaml::from_str(value).expect("Test data has invalid YAML"),
                )
                .unwrap()
            })
        }));

        assert_eq!(params.parameters, expected_map);
    }

    #[track_caller]
    fn check_invalid_parameter_table(base_config: &str, diffs: &[&str]) -> InvalidConfigError {
        let params = base_config.parse();

        let result = params.and_then(|params: ParameterTable| {
            diffs.iter().try_fold(params, |mut params, diff| {
                params.apply_diff(diff.parse()?)?;
                Ok(params)
            })
        });

        match result {
            Ok(_) => panic!("Input should have parser error"),
            Err(err) => err,
        }
    }

    static BASE_0: &str = include_str!("fixture_base_0.yml");
    static BASE_1: &str = include_str!("fixture_base_1.yml");
    static DIFF_0: &str = include_str!("fixture_diff_0.yml");
    static DIFF_1: &str = include_str!("fixture_diff_1.yml");

    // Tests synthetic small example configurations.

    /// Check empty input
    #[test]
    fn test_empty_parameter_table() {
        check_parameter_table("", &[], []);
    }

    /// Reading a normally formatted base parameter file with no diffs
    #[test]
    fn test_basic_parameter_table() {
        check_parameter_table(
            BASE_0,
            &[],
            [
                (Parameter::RegistrarAccountId, "\"registrar\""),
                (Parameter::MinAllowedTopLevelAccountLength, "32"),
                (Parameter::StorageAmountPerByte, "\"0.0001 N\""),
                (Parameter::StorageNumBytesAccount, "100"),
                (Parameter::StorageNumExtraBytesRecord, "40"),
                (Parameter::BurntGasReward, "{ numerator: 1_000_000, denominator: 300 }"),
                (
                    Parameter::WasmStorageReadBase,
                    "{ gas: 50_000_000_000, compute: 100_000_000_000 }",
                ),
            ],
        );
    }

    /// Reading a slightly funky formatted base parameter file with no diffs
    #[test]
    fn test_basic_parameter_table_weird_syntax() {
        check_parameter_table(
            BASE_1,
            &[],
            [
                (Parameter::RegistrarAccountId, "\"registrar\""),
                (Parameter::MinAllowedTopLevelAccountLength, "32"),
                (Parameter::StorageAmountPerByte, "\"0.0001 N\""),
                (Parameter::StorageNumBytesAccount, "100"),
                (Parameter::StorageNumExtraBytesRecord, "40"),
            ],
        );
    }

    /// Apply one diff
    #[test]
    fn test_parameter_table_with_diff() {
        check_parameter_table(
            BASE_0,
            &[DIFF_0],
            [
                (Parameter::RegistrarAccountId, "\"near\""),
                (Parameter::MinAllowedTopLevelAccountLength, "32000"),
                (Parameter::StorageAmountPerByte, "\"0.0001 N\""),
                (Parameter::StorageNumBytesAccount, "100"),
                (Parameter::StorageNumExtraBytesRecord, "40"),
                (Parameter::WasmRegularOpCost, "3856371"),
                (Parameter::BurntGasReward, "{ numerator: 2_000_000, denominator: 500 }"),
                (
                    Parameter::WasmStorageReadBase,
                    "{ gas: 50_000_000_000, compute: 200_000_000_000 }",
                ),
            ],
        );
    }

    /// Apply two diffs
    #[test]
    fn test_parameter_table_with_diffs() {
        check_parameter_table(
            BASE_0,
            &[DIFF_0, DIFF_1],
            [
                (Parameter::RegistrarAccountId, "\"registrar\""),
                (Parameter::MinAllowedTopLevelAccountLength, "32000"),
                (Parameter::StorageAmountPerByte, "\"0.0001 N\""),
                (Parameter::StorageNumBytesAccount, "100"),
                (Parameter::StorageNumExtraBytesRecord, "77"),
                (Parameter::WasmRegularOpCost, "0"),
                (Parameter::MaxMemoryPages, "512"),
                (Parameter::BurntGasReward, "{ numerator: 3_000_000, denominator: 800 }"),
                (
                    Parameter::WasmStorageReadBase,
                    "{ gas: 50_000_000_000, compute: 200_000_000_000 }",
                ),
            ],
        );
    }

    #[test]
    fn test_parameter_table_with_empty_value() {
        let diff_with_empty_value = "min_allowed_top_level_account_length: { old: 32 }";
        check_parameter_table(
            BASE_0,
            &[diff_with_empty_value],
            [
                (Parameter::RegistrarAccountId, "\"registrar\""),
                (Parameter::StorageAmountPerByte, "\"0.0001 N\""),
                (Parameter::StorageNumBytesAccount, "100"),
                (Parameter::StorageNumExtraBytesRecord, "40"),
                (Parameter::BurntGasReward, "{ numerator: 1_000_000, denominator: 300 }"),
                (
                    Parameter::WasmStorageReadBase,
                    "{ gas: 50_000_000_000, compute: 100_000_000_000 }",
                ),
            ],
        );
    }

    #[test]
    fn test_parameter_table_invalid_key() {
        // Key that is not a `Parameter`
        assert_matches!(
            check_invalid_parameter_table("invalid_key: 100", &[]),
            InvalidConfigError::UnknownParameter(_, _)
        );
    }

    #[test]
    fn test_parameter_table_invalid_key_in_diff() {
        assert_matches!(
            check_invalid_parameter_table(
                "wasm_regular_op_cost: 100",
                &["invalid_key: { new: 100 }"]
            ),
            InvalidConfigError::UnknownParameter(_, _)
        );
    }

    #[test]
    fn test_parameter_table_no_key() {
        assert_matches!(
            check_invalid_parameter_table(": 100", &[]),
            InvalidConfigError::InvalidYaml(_)
        );
    }

    #[test]
    fn test_parameter_table_no_key_in_diff() {
        assert_matches!(
            check_invalid_parameter_table("wasm_regular_op_cost: 100", &[": 100"]),
            InvalidConfigError::InvalidYaml(_)
        );
    }

    #[test]
    fn test_parameter_table_wrong_separator() {
        assert_matches!(
            check_invalid_parameter_table("wasm_regular_op_cost=100", &[]),
            InvalidConfigError::InvalidYaml(_)
        );
    }

    #[test]
    fn test_parameter_table_wrong_separator_in_diff() {
        assert_matches!(
            check_invalid_parameter_table(
                "wasm_regular_op_cost: 100",
                &["wasm_regular_op_cost=100"]
            ),
            InvalidConfigError::InvalidYaml(_)
        );
    }

    #[test]
    fn test_parameter_table_wrong_old_value() {
        assert_matches!(
            check_invalid_parameter_table(
                "min_allowed_top_level_account_length: 3_200_000_000",
                &["min_allowed_top_level_account_length: { old: 3_200_000, new: 1_600_000 }"]
            ),
            InvalidConfigError::WrongOldValue(
                Parameter::MinAllowedTopLevelAccountLength,
                expected,
                found
            ) => {
                assert_eq!(expected, Box::new(ParameterValue::U64(3200000000)));
                assert_eq!(found, Box::new(ParameterValue::U64(3200000)));
            }
        );
    }

    #[test]
    fn test_parameter_table_no_old_value() {
        assert_matches!(
            check_invalid_parameter_table(
                "min_allowed_top_level_account_length: 3_200_000_000",
                &["min_allowed_top_level_account_length: { new: 1_600_000 }"]
            ),
            InvalidConfigError::OldValueExists(Parameter::MinAllowedTopLevelAccountLength, expected) => {
                assert_eq!(expected, Box::new(ParameterValue::U64(3200000000)));
            }
        );
    }

    #[test]
    fn test_parameter_table_old_parameter_undefined() {
        assert_matches!(
            check_invalid_parameter_table(
                "min_allowed_top_level_account_length: 3_200_000_000",
                &["wasm_regular_op_cost: { old: 3_200_000, new: 1_600_000 }"]
            ),
            InvalidConfigError::NoOldValueExists(Parameter::WasmRegularOpCost, found) => {
                assert_eq!(found, Box::new(ParameterValue::U64(3200000)));
            }
        );
    }

    /// Fee with specified compute limits.
    #[test]
    fn test_fee_gas_and_compute_format() {
        check_parameter_table(
            "action_receipt_creation: {
                send_sir: { gas: 10_000, compute: 20_000 },
                send_not_sir: { gas: 30_000, compute: 40_000 },
                execution: { gas: 50_000, compute: 60_000 }
            }",
            &[],
            [(
                Parameter::ActionReceiptCreation,
                "{ 
                    send_sir: { gas: 10_000, compute: 20_000 },
                    send_not_sir: { gas: 30_000, compute: 40_000 },
                    execution: { gas: 50_000, compute: 60_000 }
                }",
            )],
        );
    }

    /// Change a fee from gas only to new value with specified compute limits.
    #[test]
    fn test_fee_diff_plain_to_gas_and_compute() {
        check_parameter_table(
            "action_receipt_creation: { send_sir: 10_000, send_not_sir: 10_000, execution: 10_000 }",
            &["action_receipt_creation: {
                    old: { send_sir: 10_000, send_not_sir: 10_000, execution: 10_000 },
                    new: {
                        send_sir: { gas: 10_000, compute: 20_000 },
                        send_not_sir: { gas: 10_000, compute: 20_000 },
                        execution: { gas: 10_000, compute: 20_000 }
                    }
                }"],
            [(
                Parameter::ActionReceiptCreation,
                "{ send_sir: { gas: 10_000, compute: 20_000 },
                   send_not_sir: { gas: 10_000, compute: 20_000 },
                   execution: { gas: 10_000, compute: 20_000 }
                }",
            )],
        );
    }

    /// Fee diff with a mix of specified compute limits and plain gas values.
    #[test]
    fn test_fee_diff_gas_and_compute_to_gas_and_compute() {
        check_parameter_table(
            "action_receipt_creation: {
                send_sir: { gas: 10_000, compute: 20_000 },
                send_not_sir: { gas: 30_000, compute: 40_000 },
                execution: 50_000
            }",
            &["action_receipt_creation: {
                old: {
                    send_sir: { gas: 10_000, compute: 20_000 },
                    send_not_sir: { gas: 30_000, compute: 40_000 },
                    execution: 50_000
                },
                new: {
                    send_sir: { gas: 100_000, compute: 200_000 },
                    send_not_sir: { gas: 300_000, compute: 400_000 },
                    execution: { gas: 500_000, compute: 600_000 }
                }
            }"],
            [(
                Parameter::ActionReceiptCreation,
                "{ 
                    send_sir: { gas: 100_000, compute: 200_000 },
                    send_not_sir: { gas: 300_000, compute: 400_000 },
                    execution: { gas: 500_000, compute: 600_000 }
                }",
            )],
        );
    }

    #[test]
    fn test_parameter_table_yaml_map() {
        let params: ParameterTable = BASE_0.parse().unwrap();
        let yaml = params.yaml_map(
            [
                Parameter::RegistrarAccountId,
                Parameter::MinAllowedTopLevelAccountLength,
                Parameter::StorageAmountPerByte,
                Parameter::StorageNumBytesAccount,
                Parameter::StorageNumExtraBytesRecord,
                Parameter::BurntGasReward,
                Parameter::WasmStorageReadBase,
            ]
            .iter(),
        );
        assert_eq!(
            yaml,
            serde_yaml::to_value(
                params
                    .parameters
                    .iter()
                    .map(|(key, value)| (key.to_string(), value))
                    .collect::<BTreeMap<_, _>>()
            )
            .unwrap()
        );
    }

    #[test]
    fn test_production_config_builds() {
        let params: ParameterTable =
            include_str!("../res/runtime_configs/parameters.yaml").parse().unwrap();
        RuntimeConfig::try_from(&params).unwrap();
    }

    /// A 20-digit value that fits into `u64` parses as a number, not a string.
    #[test]
    fn test_20_digit_u64_parameter_value_is_numeric() {
        let config = include_str!("../res/runtime_configs/parameters.yaml").replace(
            "storage_num_bytes_account: 100",
            "storage_num_bytes_account: \"10_000_000_000_000_000_000\"",
        );
        let params: ParameterTable = config.parse().unwrap();
        RuntimeConfig::try_from(&params).unwrap();
    }

    /// Values that fit into `u64` stay numeric, larger values stay strings.
    #[test]
    fn test_canonicalize_yaml_string_u64_boundary() {
        let parse = |yaml: &str| {
            parse_parameter_value(&serde_yaml::from_str::<serde_yaml::Value>(yaml).unwrap())
                .unwrap()
        };
        // 20 digits, fits into u64 (10^19)
        assert!(matches!(
            parse("\"10_000_000_000_000_000_000\""),
            ParameterValue::U64(10_000_000_000_000_000_000)
        ));
        // 20 digits, exactly u64::MAX
        assert!(matches!(parse("\"18_446_744_073_709_551_615\""), ParameterValue::U64(u64::MAX)));
        // 19 digits still numeric
        assert!(matches!(parse("\"9_999_999_999_999_999_999\""), ParameterValue::U64(_)));
        // 2^64 overflows u64: stays a string (e.g. for u128 balances)
        assert!(matches!(parse("\"18_446_744_073_709_551_616\""), ParameterValue::String(_)));
        // far beyond u64: stays a string
        assert!(matches!(
            parse("\"10_000_000_000_000_000_000_000_000_000_000_000_000_000\""),
            ParameterValue::String(_)
        ));
    }

    /// A zero denominator is rejected with the typed error instead of a panic.
    #[test]
    fn test_zero_denominator_returns_typed_error() {
        let config = include_str!("../res/runtime_configs/parameters.yaml")
            .replace("denominator: 10,", "denominator: 0,");
        let params: ParameterTable = config.parse().unwrap();
        match RuntimeConfig::try_from(&params) {
            Err(InvalidConfigError::ValueConversionError(source, parameter)) => {
                assert_eq!(parameter, Parameter::BurntGasReward);
                assert!(
                    matches!(source, ValueConversionError::ZeroDenominator(3, 0)),
                    "expected ZeroDenominator(3, 0), got: {source:?}"
                );
            }
            other => panic!("expected a typed conversion error, got: {other:?}"),
        }
    }
}
