//! Code to estimate each specific cost.
//!
//! Each cost is registered in `ALL_COSTS` array, together with a
//! cost-estimation function. Function can be arbitrary. Most, but not all,
//! costs are estimated using roughly the following algorithm:
//!
//!   * Create an instance of near starting with specific fixture with many
//!     accounts deployed.
//!   * Create a template transaction, like transfer from a to b.
//!   * Create a bunch of blocks stuffed with copies of this template
//!     transaction.
//!   * Measure the "time" it takes to process the blocks (including all
//!     generated receipts)
//!   * Divide the total time by number of blocks * number of transactions in a
//!     block.
//!
//! Some common variations:
//!
//!   * As we measure "the whole thing", we deduct base costs from composite
//!     measurements. For example, when estimating cost of transfer action we
//!     deduct the cost of an empty transaction, as that is accounted for
//!     separately.
//!   * For "per byte" costs, like `ActionDeployContractPerByte`, we estimate
//!     the time required for a "large" input, for an empty input, and divide
//!     the difference by the number of bytes. As an alternative, least squares
//!     method is used for cases where we have several interesting inputs with
//!     different sizes.
//!   * For host functions, use few blocks of transactions. Instead, each
//!     transaction calls host function from `wasm` in a loop.
//!   * Some costs are measured more directly. For example, to measure cost of
//!     wasm opcode we call vm_runner directly, bypassing the rest of runtime
//!     machinery.
//!   * Some RocksDB related estimations avoid nearcore entirely and run on
//!     completely independent database instances. This DB is controlled by the
//!     `rdb-` prefixed flags which are combined in `RocksDBTestConfig`.
//!
//! Some costs depend on each other. As we want to allow estimating a subset of
//! costs and don't want to just run everything in order (as that would be to
//! slow), we have a very simple manual caching infrastructure in place.
//!
//! To run estimations on a non-empty DB with standardized content, we first
//! dump all records to a `StateDump` written to a file. Then for each
//! iteration of an estimation, we first load the records from this dump into
//! a fresh database. Afterwards, it is crucial to run compaction on RocksDB
//! before starting measurements. Otherwise, the SST file layout can be very
//! inefficient, as there was no time to restructure them. We assume that in
//! production, the inflow of new data is not as bulky and therefore it should
//! always be reasonably compacted. Also, without forcing it before
//! measurements start, compaction may start during the measurement and makes
//! the results unstable.
//!
//! Notes on code architecture:
//!
//! To keep estimations comprehensible, each estimation has a simple function
//! here in the top-level module. Calls to code in submodules should have a
//! descriptive function names so that it is obvious what it does without
//! digging deeper.
//!

mod action_costs;
mod cost;
mod cost_table;
mod costs_to_runtime_config;
// Encapsulates the runtime so that it can be run separately from the rest of the node.
mod estimator_context;
mod gas_cost;
mod qemu;
mod rocksdb;
mod transaction_builder;

pub(crate) mod estimator_params;
pub(crate) mod least_squares;

// Helper functions shared between modules
pub mod utils;

// Runs a VM (Default: Wasmer) on the given contract and measures the time it takes to do a single operation.
pub mod vm_estimator;
// Prepares transactions and feeds them to the testbed in batches. Performs the warm up, takes care
// of nonces.
pub mod config;
mod function_call;
mod gas_metering;
mod trie;

use crate::action_costs::det_state_init_action;
use crate::config::Config;
pub use crate::cost::Cost;
pub use crate::cost_table::CostTable;
use crate::cost_table::format_gas;
pub use crate::costs_to_runtime_config::costs_to_runtime_config;
use crate::estimator_context::{BlockLatency, EstimatorContext};
use crate::gas_cost::GasCost;
pub use crate::qemu::QemuCommandBuilder;
pub use crate::rocksdb::RocksDBTestConfig;
use crate::rocksdb::{rocks_db_inserts_cost, rocks_db_read_cost};
use crate::transaction_builder::TransactionBuilder;
use crate::vm_estimator::create_context;
use estimator_params::sha256_cost;
use gas_cost::{LeastSquaresTolerance, NonNegativeTolerance};
use gas_metering::gas_metering_cost;
use near_crypto::{KeyType, SecretKey};
use near_parameters::{ExtCosts, RuntimeConfigStore, RuntimeFeesConfig};
use near_primitives::account::{AccessKey, AccessKeyPermission, FunctionCallPermission};
use near_primitives::transaction::{
    Action, AddKeyAction, CreateAccountAction, DeleteAccountAction, DeleteKeyAction,
    DeployContractAction, SignedTransaction, TransferAction,
};
use near_primitives::types::{AccountId, Balance, Gas};
use near_primitives::version::PROTOCOL_VERSION;
use near_vm_runner::ContractCode;
use near_vm_runner::MockContractRuntimeCache;
use near_vm_runner::internal::VMKindExt;
use near_vm_runner::logic::mocks::mock_external::MockedExternal;
use serde_json::json;
use std::convert::TryFrom;
use std::iter;
use std::sync::Arc;
use std::time::Instant;
use utils::{
    average_cost, extra_refund_block_latency, fn_cost, fn_cost_count, fn_cost_in_contract,
    fn_cost_with_setup, generate_data_only_contract, generate_fn_name, noop_function_call_cost,
    read_resource, transaction_cost, transaction_cost_ext,
};
use vm_estimator::{compile_single_contract_cost, compute_compile_cost_vm};

static ALL_COSTS: &[(Cost, fn(&mut EstimatorContext) -> GasCost)] = &[
    (Cost::Bls12381MapFpToG1Base, bls12381_map_fp_to_g1_base),
    (Cost::Bls12381MapFpToG1Element, bls12381_map_fp_to_g1_element),
    (Cost::Bls12381MapFp2ToG2Base, bls12381_map_fp2_to_g2_base),
    (Cost::Bls12381MapFp2ToG2Element, bls12381_map_fp2_to_g2_element),
    (Cost::Bls12381PairingBase, bls12381_pairing_base),
    (Cost::Bls12381PairingElement, bls12381_pairing_element),
    (Cost::Bls12381P1SumBase, bls12381_p1_sum_base),
    (Cost::Bls12381P1SumElement, bls12381_p1_sum_element),
    (Cost::Bls12381P2SumBase, bls12381_p2_sum_base),
    (Cost::Bls12381P2SumElement, bls12381_p2_sum_element),
    (Cost::Bls12381G1MultiexpBase, bls12381_g1_multiexp_base),
    (Cost::Bls12381G1MultiexpElement, bls12381_g1_multiexp_element),
    (Cost::Bls12381G2MultiexpBase, bls12381_g2_multiexp_base),
    (Cost::Bls12381G2MultiexpElement, bls12381_g2_multiexp_element),
    (Cost::Bls12381P1DecompressBase, bls12381_p1_decompress_base),
    (Cost::Bls12381P1DecompressElement, bls12381_p1_decompress_element),
    (Cost::Bls12381P2DecompressBase, bls12381_p2_decompress_base),
    (Cost::Bls12381P2DecompressElement, bls12381_p2_decompress_element),
    (Cost::ActionReceiptCreation, action_receipt_creation),
    (Cost::ActionSirReceiptCreation, action_sir_receipt_creation),
    (Cost::ActionReceiptCreationSendSir, action_costs::new_action_receipt_send_sir),
    (Cost::ActionReceiptCreationSendNotSir, action_costs::new_action_receipt_send_not_sir),
    (Cost::ActionReceiptCreationExec, action_costs::new_action_receipt_exec),
    (Cost::ActionTransfer, action_transfer),
    (Cost::ActionTransferSendSir, action_costs::transfer_send_sir),
    (Cost::ActionTransferSendNotSir, action_costs::transfer_send_not_sir),
    (Cost::ActionTransferExec, action_costs::transfer_exec),
    (Cost::ActionCreateAccount, action_create_account),
    (Cost::ActionCreateAccountSendSir, action_costs::create_account_send_sir),
    (Cost::ActionCreateAccountSendNotSir, action_costs::create_account_send_not_sir),
    (Cost::ActionCreateAccountExec, action_costs::create_account_exec),
    (Cost::ActionDeleteAccount, action_delete_account),
    (Cost::ActionDeleteAccountSendSir, action_costs::delete_account_send_sir),
    (Cost::ActionDeleteAccountSendNotSir, action_costs::delete_account_send_not_sir),
    (Cost::ActionDeleteAccountExec, action_costs::delete_account_exec),
    (Cost::ActionAddFullAccessKey, action_add_full_access_key),
    (Cost::ActionAddFullAccessKeySendSir, action_costs::add_full_access_key_send_sir),
    (Cost::ActionAddFullAccessKeySendNotSir, action_costs::add_full_access_key_send_not_sir),
    (Cost::ActionAddFullAccessKeyExec, action_costs::add_full_access_key_exec),
    (Cost::ActionAddFunctionAccessKeyBase, action_add_function_access_key_base),
    (
        Cost::ActionAddFunctionAccessKeyBaseSendSir,
        action_costs::add_function_call_key_base_send_sir,
    ),
    (
        Cost::ActionAddFunctionAccessKeyBaseSendNotSir,
        action_costs::add_function_call_key_base_send_not_sir,
    ),
    (Cost::ActionAddFunctionAccessKeyBaseExec, action_costs::add_function_call_key_base_exec),
    (Cost::ActionAddFunctionAccessKeyPerByte, action_add_function_access_key_per_byte),
    (
        Cost::ActionAddFunctionAccessKeyPerByteSendSir,
        action_costs::add_function_call_key_byte_send_sir,
    ),
    (
        Cost::ActionAddFunctionAccessKeyPerByteSendNotSir,
        action_costs::add_function_call_key_byte_send_not_sir,
    ),
    (Cost::ActionAddFunctionAccessKeyPerByteExec, action_costs::add_function_call_key_byte_exec),
    (Cost::ActionDeleteKey, action_delete_key),
    (Cost::ActionDeleteKeySendSir, action_costs::delete_key_send_sir),
    (Cost::ActionDeleteKeySendNotSir, action_costs::delete_key_send_not_sir),
    (Cost::ActionDeleteKeyExec, action_costs::delete_key_exec),
    (Cost::ActionStake, action_stake),
    (Cost::ActionStakeSendNotSir, action_costs::stake_send_not_sir),
    (Cost::ActionStakeSendSir, action_costs::stake_send_sir),
    (Cost::ActionStakeExec, action_costs::stake_exec),
    (Cost::ActionDeployContractBase, action_deploy_contract_base),
    (Cost::ActionDeployContractBaseSendNotSir, action_costs::deploy_contract_base_send_not_sir),
    (Cost::ActionDeployContractBaseSendSir, action_costs::deploy_contract_base_send_sir),
    (Cost::ActionDeployContractBaseExec, action_costs::deploy_contract_base_exec),
    (Cost::ActionDeployContractPerByte, action_deploy_contract_per_byte),
    (Cost::ActionDeployContractPerByteSendNotSir, action_costs::deploy_contract_byte_send_not_sir),
    (Cost::ActionDeployContractPerByteSendSir, action_costs::deploy_contract_byte_send_sir),
    (Cost::ActionDeployContractPerByteExec, action_costs::deploy_contract_byte_exec),
    (Cost::ActionFunctionCallBase, action_function_call_base),
    (Cost::ActionFunctionCallBaseSendNotSir, action_costs::function_call_base_send_not_sir),
    (Cost::ActionFunctionCallBaseSendSir, action_costs::function_call_base_send_sir),
    (Cost::ActionFunctionCallBaseExec, action_costs::function_call_base_exec),
    (Cost::ActionFunctionCallPerByte, action_function_call_per_byte),
    (Cost::ActionFunctionCallPerByteSendNotSir, action_costs::function_call_byte_send_not_sir),
    (Cost::ActionFunctionCallPerByteSendSir, action_costs::function_call_byte_send_sir),
    (Cost::ActionFunctionCallPerByteExec, action_costs::function_call_byte_exec),
    (Cost::ActionDelegate, action_delegate_base),
    (Cost::ActionDelegateSendNotSir, action_costs::delegate_send_not_sir),
    (Cost::ActionDelegateSendSir, action_costs::delegate_send_sir),
    (Cost::ActionDelegateExec, action_costs::delegate_exec),
    (Cost::ActionDeterministicStateInitBase, action_deterministic_state_init_base),
    (Cost::ActionDeterministicStateInitBaseExec, action_costs::deterministic_state_init_base_exec),
    (
        Cost::ActionDeterministicStateInitBaseSendSir,
        action_costs::deterministic_state_init_base_send,
    ),
    (
        Cost::ActionDeterministicStateInitBaseSendNotSir,
        action_costs::deterministic_state_init_base_send,
    ),
    (Cost::ActionDeterministicStateInitPerEntry, action_deterministic_state_init_per_entry),
    (
        Cost::ActionDeterministicStateInitPerEntryExec,
        action_costs::deterministic_state_init_entry_exec,
    ),
    (
        Cost::ActionDeterministicStateInitPerEntrySendSir,
        action_costs::deterministic_state_init_entry_send,
    ),
    (
        Cost::ActionDeterministicStateInitPerEntrySendNotSir,
        action_costs::deterministic_state_init_entry_send,
    ),
    (Cost::ActionDeterministicStateInitPerByte, action_deterministic_state_init_per_byte),
    (
        Cost::ActionDeterministicStateInitPerByteExec,
        action_costs::deterministic_state_init_byte_exec,
    ),
    (
        Cost::ActionDeterministicStateInitPerByteSendSir,
        action_costs::deterministic_state_init_byte_send,
    ),
    (
        Cost::ActionDeterministicStateInitPerByteSendNotSir,
        action_costs::deterministic_state_init_byte_send,
    ),
    (Cost::ActionUniversalStateInitPerByte, action_costs::universal_state_init_byte_total),
    (Cost::ActionUniversalStateInitPerByteExec, action_costs::universal_state_init_byte_exec),
    (Cost::ActionUniversalStateInitPerByteSendSir, action_costs::universal_state_init_byte_send),
    (Cost::ActionUniversalStateInitPerByteSendNotSir, action_costs::universal_state_init_byte_send),
    (Cost::ActionUniversalStateInitPerEntry, action_costs::universal_state_init_entry_total),
    (Cost::ActionUniversalStateInitPerEntryExec, action_costs::universal_state_init_entry_exec),
    (Cost::ActionUniversalStateInitPerEntrySendSir, action_costs::universal_state_init_entry_send),
    (
        Cost::ActionUniversalStateInitPerEntrySendNotSir,
        action_costs::universal_state_init_entry_send,
    ),
    (Cost::HostFunctionCall, host_function_call),
    (Cost::WasmInstruction, wasm_instruction),
    (Cost::OpFloat, adversarial_float_nan_canonicalization),
    (Cost::OpInt, op_int),
    (Cost::OpWideArithmetic, op_wide_arithmetic),
    (Cost::DataReceiptCreationBase, data_receipt_creation_base),
    (Cost::DataReceiptCreationPerByte, data_receipt_creation_per_byte),
    (Cost::ReadMemoryBase, read_memory_base),
    (Cost::ReadMemoryByte, read_memory_byte),
    (Cost::WriteMemoryBase, write_memory_base),
    (Cost::WriteMemoryByte, write_memory_byte),
    (Cost::ReadRegisterBase, read_register_base),
    (Cost::ReadRegisterByte, read_register_byte),
    (Cost::WriteRegisterBase, write_register_base),
    (Cost::WriteRegisterByte, write_register_byte),
    (Cost::LogBase, log_base),
    (Cost::LogByte, log_byte),
    (Cost::Utf8DecodingBase, utf8_decoding_base),
    (Cost::Utf8DecodingByte, utf8_decoding_byte),
    (Cost::Utf16DecodingBase, utf16_decoding_base),
    (Cost::Utf16DecodingByte, utf16_decoding_byte),
    (Cost::Sha256Base, sha256_base),
    (Cost::Sha256Byte, sha256_byte),
    (Cost::Keccak256Base, keccak256_base),
    (Cost::Keccak256Byte, keccak256_byte),
    (Cost::Keccak512Base, keccak512_base),
    (Cost::Keccak512Byte, keccak512_byte),
    (Cost::UniversalStateInitToAccountIdBase, universal_state_init_to_account_id_base),
    (Cost::UniversalStateInitToAccountIdByte, universal_state_init_to_account_id_byte),
    (Cost::Sha3256Base, sha3_256_base),
    (Cost::Sha3256Byte, sha3_256_byte),
    (Cost::Sha3384Base, sha3_384_base),
    (Cost::Sha3384Byte, sha3_384_byte),
    (Cost::Sha3512Base, sha3_512_base),
    (Cost::Sha3512Byte, sha3_512_byte),
    (Cost::Ripemd160Base, ripemd160_base),
    (Cost::Ripemd160Block, ripemd160_block),
    (Cost::EcrecoverBase, ecrecover_base),
    (Cost::Ed25519VerifyBase, ed25519_verify_base),
    (Cost::Ed25519VerifyByte, ed25519_verify_byte),
    (Cost::P256VerifyBase, p256_verify_base),
    (Cost::P256VerifyByte, p256_verify_byte),
    (Cost::MlDsaVerifyBase, ml_dsa_verify_base),
    (Cost::MlDsaVerifyByte, ml_dsa_verify_byte),
    (Cost::AltBn128G1MultiexpBase, alt_bn128g1_multiexp_base),
    (Cost::AltBn128G1MultiexpElement, alt_bn128g1_multiexp_element),
    (Cost::AltBn128G1SumBase, alt_bn128g1_sum_base),
    (Cost::AltBn128G1SumElement, alt_bn128g1_sum_element),
    (Cost::AltBn128PairingCheckBase, alt_bn128_pairing_check_base),
    (Cost::AltBn128PairingCheckElement, alt_bn128_pairing_check_element),
    (Cost::StorageHasKeyBase, storage_has_key_base),
    (Cost::StorageHasKeyByte, storage_has_key_byte),
    (Cost::StorageReadBase, storage_read_base),
    (Cost::StorageReadKeyByte, storage_read_key_byte),
    (Cost::StorageReadValueByte, storage_read_value_byte),
    (Cost::StorageWriteBase, storage_write_base),
    (Cost::StorageWriteKeyByte, storage_write_key_byte),
    (Cost::StorageWriteValueByte, storage_write_value_byte),
    (Cost::StorageWriteEvictedByte, storage_write_evicted_byte),
    (Cost::StorageRemoveBase, storage_remove_base),
    (Cost::StorageRemoveKeyByte, storage_remove_key_byte),
    (Cost::StorageRemoveRetValueByte, storage_remove_ret_value_byte),
    (Cost::TouchingTrieNode, touching_trie_node),
    (Cost::ReadCachedTrieNode, read_cached_trie_node),
    (Cost::ReadTrieNodeEstimateByIteration, read_trie_node_estimate_by_iteration),
    (Cost::ApplyBlock, apply_block_cost),
    (Cost::ContractCompileBase, contract_compile_base),
    (Cost::ContractCompileBytes, contract_compile_bytes),
    (Cost::ContractCompileBaseV2, contract_compile_base_v2),
    (Cost::ContractCompileBytesV2, contract_compile_bytes_v2),
    (Cost::DeployBytes, pure_deploy_bytes),
    (Cost::AdversarialCompileMaxBlocks, adversarial_compile_max_blocks),
    (Cost::ContractLoadingBase, contract_loading_base),
    (Cost::ContractLoadingPerByte, contract_loading_per_byte),
    (Cost::ContractCompileEmpty, contract_compile_empty),
    (Cost::ContractCompileMinimal, contract_compile_minimal),
    (Cost::AdversarialCompileManyGlobals, adversarial_compile_many_globals),
    (Cost::AdversarialLoadManyGlobals, adversarial_load_many_globals),
    (Cost::AdversarialLoadManyDataSegments, adversarial_load_many_data_segments),
    (Cost::AdversarialCompileManyElementSegments, adversarial_compile_many_element_segments),
    (Cost::AdversarialLoadManyElementSegments, adversarial_load_many_element_segments),
    (
        Cost::AdversarialCompileSparseFallbackElements,
        adversarial_compile_fallback_elements::<1_000, 1>,
    ),
    (Cost::AdversarialLoadSparseFallbackElements, adversarial_load_fallback_elements::<1_000, 1>),
    (
        Cost::AdversarialCompileFullTableFallbackElements,
        adversarial_compile_fallback_elements::<1, 10_000>,
    ),
    (
        Cost::AdversarialLoadFullTableFallbackElements,
        adversarial_load_fallback_elements::<1, 10_000>,
    ),
    (Cost::AdversarialCompileFallbackElements, adversarial_compile_fallback_elements::<1_000, 10>),
    (Cost::AdversarialLoadFallbackElements, adversarial_load_fallback_elements::<1_000, 10>),
    (Cost::FunctionCallPerStorageByte, function_call_per_storage_byte),
    (Cost::GasMeteringBase, gas_metering_base),
    (Cost::GasMeteringOp, gas_metering_op),
    (Cost::RocksDbInsertValueByte, rocks_db_insert_value_byte),
    (Cost::RocksDbReadValueByte, rocks_db_read_value_byte),
    (Cost::YieldCreateBase, yield_create_base),
    (Cost::YieldCreateByte, yield_create_byte),
    (Cost::YieldCreateWithIdBase, yield_create_with_id_base),
    (Cost::YieldResumeBase, yield_resume_base),
    (Cost::YieldResumeByte, yield_resume_byte),
    (Cost::CpuBenchmarkSha256, cpu_benchmark_sha256),
    (Cost::OneCPUInstruction, one_cpu_instruction),
    (Cost::OneNanosecond, one_nanosecond),
];

// We use core-contracts, e2f60b5b0930a9df2c413e1460e179c65c8876e3.
static REAL_CONTRACTS_SAMPLE: [(&str, &str); 4] = [
    // File 341191, code 279965, data 56627.
    ("res/lockup_contract.wasm", "terminate_vesting"),
    // File 257516, code 203545, data 50419.
    ("res/staking_pool.wasm", "ping"),
    // File 135358, code 113152, data 19520.
    ("res/voting_contract.wasm", "ping"),
    // File 124250, code 103473, data 18176.
    ("res/whitelist.wasm", "add_staking_pool"),
];

pub fn run(config: Config) -> CostTable {
    let mut ctx = EstimatorContext::new(&config);
    let mut res = CostTable::default();

    for (cost, f) in ALL_COSTS.iter().copied() {
        if let Some(costs) = &ctx.config.costs_to_measure {
            if !costs.contains(&cost) {
                continue;
            }
        }

        let start = Instant::now();
        let measurement = f(&mut ctx);
        let time = start.elapsed();
        let name = cost.to_string();
        let uncertain = if measurement.is_uncertain() { "UNCERTAIN " } else { "" };
        let gas = measurement.to_gas();
        res.add(cost, gas);

        eprintln!(
            "{:<40} {:>25} gas [{:>25}] {:<10}(computed in {:.2?}) {}",
            name,
            format_gas(gas),
            format!("{:?}", measurement),
            uncertain,
            time,
            measurement.uncertain_message().unwrap_or_default(),
        );

        if config.json_output {
            let json = json! ({
                "name": name,
                "result": measurement.to_json(),
                "computed_in": time,
            });
            println!("{json}");
        }
    }
    eprintln!();

    res
}

fn action_receipt_creation(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cached) = ctx.cached.action_receipt_creation.clone() {
        return cached;
    }

    let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
        let (sender, receiver) = tb.random_account_pair();

        tb.transaction_from_actions(sender, receiver, vec![])
    };
    let block_size = 100;
    // Sender != Receiver means this will be executed over two blocks.
    let block_latency = 1 + extra_refund_block_latency();
    let cost = transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency).0;

    ctx.cached.action_receipt_creation = Some(cost.clone());
    cost
}

fn action_sir_receipt_creation(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cached) = ctx.cached.action_sir_receipt_creation.clone() {
        return cached;
    }

    let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
        let sender = tb.random_account();
        let receiver = sender.clone();

        tb.transaction_from_actions(sender, receiver, vec![])
    };
    let cost = transaction_cost(ctx, &mut make_transaction);

    ctx.cached.action_sir_receipt_creation = Some(cost.clone());
    cost
}

fn action_transfer(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let (sender, receiver) = tb.random_account_pair();

            let actions =
                vec![Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) })];
            tb.transaction_from_actions(sender, receiver, actions)
        };
        let block_size = 100;
        // Transferring from one account to another may touch two shards, thus executes over two blocks.
        let block_latency = 1 + extra_refund_block_latency();
        transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency).0
    };

    let base_cost = action_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_create_account(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            // derive a non-existing account id
            let new_account = AccountId::try_from(format!("{sender}_x")).unwrap();

            let actions = vec![
                Action::CreateAccount(CreateAccountAction {}),
                Action::Transfer(TransferAction { deposit: Balance::from_near(100) }),
            ];
            tb.transaction_from_actions(sender, new_account, actions)
        };
        let block_size = 100;
        // Creating a new account is initiated by an account that potentially is on a different shard. Thus, it executes over two blocks.
        let block_latency = 1 + extra_refund_block_latency();
        transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency).0
    };

    let base_cost = action_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_delete_account(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            let receiver = sender.clone();
            let beneficiary_id = tb.random_unused_account();

            let actions = vec![Action::DeleteAccount(DeleteAccountAction { beneficiary_id })];
            tb.transaction_from_actions(sender, receiver, actions)
        };
        let block_size = 100;
        // Deleting an account is initiated by an account that potentially is on a different shard. Thus, it executes over two blocks.
        let block_latency = 1;
        transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency).0
    };

    let base_cost = action_sir_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_add_full_access_key(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();

            add_key_transaction(tb, sender, AccessKeyPermission::FullAccess)
        };
        transaction_cost(ctx, &mut make_transaction)
    };

    let base_cost = action_sir_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_add_function_access_key_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = ctx.cached.action_add_function_access_key_base.clone() {
        return cost;
    }

    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            let receiver_id = tb.account(0).to_string();

            let permission = AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: Some(Balance::from_yoctonear(100)),
                receiver_id,
                method_names: vec!["m".to_string()],
            });
            add_key_transaction(tb, sender, permission)
        };
        transaction_cost(ctx, &mut make_transaction)
    };

    let base_cost = action_sir_receipt_creation(ctx);

    let cost = total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE);
    ctx.cached.action_add_function_access_key_base = Some(cost.clone());
    cost
}

fn action_add_function_access_key_per_byte(ctx: &mut EstimatorContext) -> GasCost {
    let base_cost = action_add_function_access_key_base(ctx) + action_sir_receipt_creation(ctx);

    // Set up estimation with varying method length and total bytes.
    let mut estimate = |method_len: usize, total_len: usize| {
        // Nothing prevents a key to list the same method many times. Performance should not be affected.
        let method_name = "x".repeat(method_len);
        let num_methods = total_len / (method_len + 1);
        let method_names = vec![method_name; num_methods];

        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            let receiver_id = tb.account(0).to_string();

            let permission = AccessKeyPermission::FunctionCall(FunctionCallPermission {
                allowance: Some(Balance::from_yoctonear(100)),
                receiver_id,
                method_names: method_names.clone(),
            });
            add_key_transaction(tb, sender, permission)
        };

        let total_cost = transaction_cost(ctx, &mut make_transaction);
        // +1 for null-terminator
        let actual_total_len = num_methods * (method_len + 1);
        let per_byte_cost = total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
            / actual_total_len as u64;

        if ctx.config.debug {
            eprintln!("{num_methods}x{method_len}: {per_byte_cost:?}");
        }
        per_byte_cost
    };

    // A single action can have up to 2kB bytes of comma-separated method names.
    // As defined by the parameter `max_number_bytes_method_names`.
    let max_bytes = 2_000;
    // Methods name lengths are limited by the runtime parameter `max_length_method_name`.
    let max_method_len = 256;

    // Try a couple of combinations that could potentially be the worst-case.
    let cost_a = estimate(max_method_len, max_bytes);
    let cost_b = estimate(1, max_bytes); // This is the worst at time of writing.
    let cost_c = estimate(8, max_bytes);
    let cost_d = estimate(max_method_len, max_method_len + 1);
    let cost_e = estimate(max_method_len / 2, max_bytes / 2);

    [cost_a, cost_b, cost_c, cost_d, cost_e].into_iter().max().unwrap()
}

fn add_key_transaction(
    tb: &mut TransactionBuilder,
    sender: AccountId,
    permission: AccessKeyPermission,
) -> SignedTransaction {
    let receiver = sender.clone();

    let public_key = "ed25519:DcA2MzgpJbrUATQLLceocVckhhAqrkingax4oJ9kZ847".parse().unwrap();
    let access_key = AccessKey { nonce: 0, permission };

    tb.transaction_from_actions(
        sender,
        receiver,
        vec![Action::AddKey(Box::new(AddKeyAction { public_key, access_key }))],
    )
}

fn action_delete_key(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            let receiver = sender.clone();

            let actions = vec![Action::DeleteKey(Box::new(DeleteKeyAction {
                public_key: SecretKey::from_seed(KeyType::ED25519, sender.as_ref()).public_key(),
            }))];
            tb.transaction_from_actions(sender, receiver, actions)
        };
        transaction_cost(ctx, &mut make_transaction)
    };

    let base_cost = action_sir_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_stake(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            let receiver = sender.clone();

            let actions = vec![Action::stake(
                Balance::from_yoctonear(1),
                "22skMptHjFWNyuEWY22ftn2AbLPSYpmYwGJRGwpNHbTV"
                    .parse::<near_crypto::PublicKey>()
                    .unwrap(),
            )];
            tb.transaction_from_actions(sender, receiver, actions)
        };
        transaction_cost(ctx, &mut make_transaction)
    };

    let base_cost = action_sir_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_deploy_contract_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = ctx.cached.deploy_contract_base.clone() {
        return cost;
    }

    let cost = {
        let code = near_test_contracts::smallest_rs_contract();
        deploy_contract_cost(ctx, code.to_vec(), Some(b"sum"))
    };

    ctx.cached.deploy_contract_base = Some(cost.clone());
    cost
}
fn action_deploy_contract_per_byte(ctx: &mut EstimatorContext) -> GasCost {
    let mut xs = vec![];
    let mut ys = vec![];

    for (contract, pivot_fn) in REAL_CONTRACTS_SAMPLE {
        let code = read_resource(contract);
        xs.push(code.len() as u64);
        let cost = deploy_contract_cost(ctx, code, Some(pivot_fn.as_bytes()));
        // The sampled contracts are about 80% code. Since the deployment cost
        // is heavily dominated by compilation, we therefore use a multiplier of
        // 5/4 to guess what a contract with 100% code would cost to deploy.
        ys.push(cost * 5 / 4);
    }

    // We do linear regression on a cost curve that is mostly flat for small
    // contracts and steeper for larger contracts. Thus, the fitted linear
    // function usually crosses the y-axis somewhere in the negative. The
    // tolerance is chosen, quite arbitrarily, as a full base cost from protocol
    // v50. Values further in the negative indicate that the estimation error is
    // out of proportion.
    let negative_base_tolerance = Gas::from_gas(369_531_500_000u64);
    // For icount-based measurements, since we start compilation after the full
    // contract is already loaded into memory, it is possible that IO costs per
    // byte are essentially 0 and sometimes negative in the fitted curve. If
    // this negative value is small enough, this can be tolerated and the
    // parameter is clamped to 0 without marking the result as uncertain.
    let rel_factor_tolerance = 0.001;
    let (_base, per_byte) = GasCost::least_squares_method_gas_cost(
        &xs,
        &ys,
        &LeastSquaresTolerance::default()
            .base_abs_nn_tolerance(negative_base_tolerance)
            .factor_rel_nn_tolerance(rel_factor_tolerance),
        ctx.config.debug,
    );
    per_byte
}

/// Cost for deploying a specific contract.
///
/// This function will run however many iterations of the transaction as has
/// been defined in the config.
/// To avoid hitting the contract code cache, a pivot function name can be
/// provided. This must be a name of an exported function in the WASM module. It
/// will be dynamically modified on every iteration to a unique name. This
/// ensures a different code hash every time, without logical changes to the
/// contract.
fn deploy_contract_cost(
    ctx: &mut EstimatorContext,
    code: Vec<u8>,
    pivot_fn_name: Option<&[u8]>,
) -> GasCost {
    let mut code_num = 0;
    let mut code_factory = || {
        let mut code = code.clone();
        if let Some(pivot_fn_name) = pivot_fn_name {
            let unique_name = generate_fn_name(code_num, pivot_fn_name.len());
            code_num += 1;

            let start =
                code.windows(pivot_fn_name.len()).position(|slice| slice == pivot_fn_name).unwrap();
            code[start..(start + pivot_fn_name.len())].copy_from_slice(&unique_name);
        }
        code
    };

    let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
        let sender = tb.random_unused_account();
        let receiver = sender.clone();

        let actions = vec![Action::DeployContract(DeployContractAction { code: code_factory() })];
        tb.transaction_from_actions(sender, receiver, actions)
    };
    // Use a small block size since deployments are gas heavy.
    let block_size = 5;
    let (total_cost, _ext) =
        transaction_cost_ext(ctx, block_size, &mut make_transaction, extra_refund_block_latency());
    let base_cost = action_sir_receipt_creation(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}
fn contract_compile_base(ctx: &mut EstimatorContext) -> GasCost {
    compilation_cost_base_per_byte(ctx).0
}
fn contract_compile_bytes(ctx: &mut EstimatorContext) -> GasCost {
    compilation_cost_base_per_byte(ctx).1
}

fn adversarial_compile_max_blocks(ctx: &mut EstimatorContext) -> GasCost {
    vm_estimator::adversarial_compile_max_blocks(ctx.config.metric, ctx.config.vm_kind)
}

/// Average fresh-cache pre-compilations, excluding the requested warmup samples.
fn repeated_compile_cost(ctx: &EstimatorContext, code: &[u8]) -> GasCost {
    let iters = ctx.config.iter_per_block;
    assert!(iters > 0, "compilation measurements require --iters > 0");
    let measure = || compile_single_contract_cost(ctx.config.metric, ctx.config.vm_kind, code);
    for _ in 0..ctx.config.warmup_iters_per_block {
        measure();
    }
    let mut total = GasCost::zero();
    for _ in 0..iters {
        total = total + measure();
    }
    total / iters as u64
}

fn contract_compile_empty(ctx: &mut EstimatorContext) -> GasCost {
    // The Wasm header alone is a valid empty module.
    repeated_compile_cost(ctx, b"\0asm\x01\0\0\0")
}

fn contract_compile_minimal(ctx: &mut EstimatorContext) -> GasCost {
    let code = near_test_contracts::contract_with_num_globals(0);
    repeated_compile_cost(ctx, &code)
}

fn adversarial_compile_many_globals(ctx: &mut EstimatorContext) -> GasCost {
    measure_globals(ctx, Cost::AdversarialCompileManyGlobals, repeated_compile_cost)
}

fn adversarial_load_many_globals(ctx: &mut EstimatorContext) -> GasCost {
    measure_globals(ctx, Cost::AdversarialLoadManyGlobals, measure_cached_load)
}

fn measure_globals(
    ctx: &EstimatorContext,
    cost: Cost,
    measure: fn(&EstimatorContext, &[u8]) -> GasCost,
) -> GasCost {
    let store = RuntimeConfigStore::new();
    let limits = &store.get_config(PROTOCOL_VERSION).wasm_config.limit_config;
    let limit = u32::try_from(limits.max_globals_per_contract.expect("missing globals limit"))
        .expect("globals limit exceeds u32");
    let measure_count = |count| {
        let code = near_test_contracts::contract_with_num_globals(count);
        let average = measure(ctx, &code);
        if ctx.config.debug {
            eprintln!("{cost} with {count} globals: {} gas ({average:?})", average.to_gas());
        }
        average
    };

    // Keep the historical 50k workload for comparisons, and always include the limit once.
    [0, 1, 100, 1_000, 10_000, 50_000]
        .into_iter()
        .filter(|&count| count < limit)
        .chain(iter::once(limit))
        .map(measure_count)
        .max()
        .unwrap()
}

fn adversarial_load_many_data_segments(ctx: &mut EstimatorContext) -> GasCost {
    vm_estimator::adversarial_load_many_data_segments(
        ctx.config.metric,
        ctx.config.vm_kind,
        ctx.config.warmup_iters_per_block,
        ctx.config.iter_per_block,
    )
}

fn many_element_segments_benchmark_contract() -> Vec<u8> {
    let store = RuntimeConfigStore::new();
    let limits = &store.get_config(PROTOCOL_VERSION).wasm_config.limit_config;
    // Each segment contains one entry, so both limits can cap the segment count.
    let segments = 10_000_u64
        .min(limits.max_element_segments_per_contract.unwrap_or(u64::MAX))
        .min(limits.max_element_segment_entries_per_contract.unwrap_or(u64::MAX));
    near_test_contracts::many_element_segments_contract(segments as u32)
}

fn adversarial_compile_many_element_segments(ctx: &mut EstimatorContext) -> GasCost {
    let code = many_element_segments_benchmark_contract();
    repeated_compile_cost(ctx, &code)
}

fn adversarial_load_many_element_segments(ctx: &mut EstimatorContext) -> GasCost {
    let code = many_element_segments_benchmark_contract();
    measure_cached_load(ctx, &code)
}

fn adversarial_compile_fallback_elements<const SEGMENTS: u32, const ENTRIES_PER_SEGMENT: u32>(
    ctx: &mut EstimatorContext,
) -> GasCost {
    let code = near_test_contracts::fallback_elements_contract(SEGMENTS, ENTRIES_PER_SEGMENT);
    repeated_compile_cost(ctx, &code)
}

fn adversarial_load_fallback_elements<const SEGMENTS: u32, const ENTRIES_PER_SEGMENT: u32>(
    ctx: &mut EstimatorContext,
) -> GasCost {
    let code = near_test_contracts::fallback_elements_contract(SEGMENTS, ENTRIES_PER_SEGMENT);
    measure_cached_load(ctx, &code)
}

fn measure_cached_load(ctx: &EstimatorContext, code: &[u8]) -> GasCost {
    vm_estimator::measure_instantiation_overhead(
        ctx.config.metric,
        ctx.config.vm_kind,
        code,
        ctx.config.warmup_iters_per_block,
        ctx.config.iter_per_block,
    )
}

fn adversarial_float_nan_canonicalization(ctx: &mut EstimatorContext) -> GasCost {
    vm_estimator::op_float_nan_canonicalization(ctx.config.metric, ctx.config.vm_kind)
}

fn op_int(ctx: &mut EstimatorContext) -> GasCost {
    vm_estimator::op_int_baseline(ctx.config.metric, ctx.config.vm_kind)
}

fn op_wide_arithmetic(ctx: &mut EstimatorContext) -> GasCost {
    vm_estimator::op_wide_arithmetic(ctx.config.metric, ctx.config.vm_kind)
}

fn compilation_cost_base_per_byte(ctx: &mut EstimatorContext) -> (GasCost, GasCost) {
    if let Some(base_byte_cost) = ctx.cached.compile_cost_base_per_byte.clone() {
        return base_byte_cost;
    }

    let verbose = ctx.config.debug;
    let base_byte_cost = compute_compile_cost_vm(ctx.config.metric, ctx.config.vm_kind, verbose);

    ctx.cached.compile_cost_base_per_byte = Some(base_byte_cost.clone());
    base_byte_cost
}
fn contract_compile_base_v2(ctx: &mut EstimatorContext) -> GasCost {
    contract_compile_base_per_byte_v2(ctx).0
}
fn contract_compile_bytes_v2(ctx: &mut EstimatorContext) -> GasCost {
    contract_compile_base_per_byte_v2(ctx).1
}
fn contract_compile_base_per_byte_v2(ctx: &mut EstimatorContext) -> (GasCost, GasCost) {
    if let Some(costs) = ctx.cached.compile_cost_base_per_byte_v2.clone() {
        return costs;
    }

    let smallest_contract = near_test_contracts::smallest_rs_contract();
    let smallest_cost = repeated_compile_cost(ctx, smallest_contract);
    let smallest_size = smallest_contract.len() as u64;

    let mut samples = vec![json!({
        "contract": "smallest_rs_contract",
        "size_bytes": smallest_size,
        "cost": smallest_cost.to_json(),
    })];
    let mut selected_contract = None;
    let mut max_bytes_cost = GasCost::zero();
    for (contract, _) in REAL_CONTRACTS_SAMPLE {
        let binary = read_resource(contract);
        let cost = repeated_compile_cost(ctx, &binary);
        let bytes_cost = cost.saturating_sub(&smallest_cost, &NonNegativeTolerance::PER_MILLE)
            / (binary.len() as u64 - smallest_size);
        samples.push(json!({
            "contract": contract,
            "size_bytes": binary.len(),
            "cost": cost.to_json(),
            "candidate_per_byte": bytes_cost.to_json(),
        }));
        if bytes_cost >= max_bytes_cost {
            selected_contract = Some(contract);
            max_bytes_cost = bytes_cost;
        }
    }

    let base_cost = smallest_cost.saturating_sub(
        &(max_bytes_cost.clone() * smallest_size),
        &NonNegativeTolerance::PER_MILLE,
    );
    if ctx.config.debug {
        eprintln!(
            "{}",
            json!({
                "diagnostic": "compile_v2",
                "iters": ctx.config.iter_per_block,
                "warmup_iters": ctx.config.warmup_iters_per_block,
                "samples": samples,
                "selected_contract": selected_contract,
                "per_byte": max_bytes_cost.to_json(),
                "base": base_cost.to_json(),
            })
        );
    }
    let costs = (base_cost, max_bytes_cost);

    ctx.cached.compile_cost_base_per_byte_v2 = Some(costs.clone());
    costs
}

fn pure_deploy_bytes(ctx: &mut EstimatorContext) -> GasCost {
    let config_store = RuntimeConfigStore::new();
    let vm_config = config_store.get_config(PROTOCOL_VERSION).wasm_config.clone();
    let small_code = generate_data_only_contract(0, &vm_config);
    let large_code = generate_data_only_contract(
        vm_config.limit_config.max_transaction_size as usize - 2000,
        &vm_config,
    );
    let small_code_len = small_code.len();
    let large_code_len = large_code.len();
    let cost_empty = deploy_contract_cost(ctx, small_code, Some(b"main"));
    let cost_max = deploy_contract_cost(ctx, large_code, Some(b"main"));

    (cost_max - cost_empty) / (large_code_len - small_code_len) as u64
}

/// Base cost for a fn call action, without receipt creation or contract loading.
fn action_function_call_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = &ctx.cached.function_call_base {
        return cost.clone();
    }
    let config_store = RuntimeConfigStore::new();
    let vm_config = config_store.get_config(PROTOCOL_VERSION).wasm_config.clone();
    let n_actions = 100;
    let code = generate_data_only_contract(0, &vm_config);
    // This returns a cost without block/transaction/receipt overhead.
    let base_cost = fn_cost_in_contract(ctx, "main", &code, n_actions);
    // Executable loading is a separately charged step, so it must be subtracted on the action cost.
    let executable_loading_cost = contract_loading_base(ctx);
    let cost = base_cost.saturating_sub(&executable_loading_cost, &NonNegativeTolerance::PER_MILLE);
    ctx.cached.function_call_base.insert(cost).clone()
}

fn action_function_call_per_byte(ctx: &mut EstimatorContext) -> GasCost {
    // X values below 1M have a rather high variance. Therefore, use one small X
    // value and two larger values to fit a curve that gets the slope about
    // right.
    let xs = [1, 1_000_000, 1_500_000];
    let ys: Vec<GasCost> = xs
        .iter()
        .map(|&arg_len| inner_action_function_call_per_byte(ctx, arg_len as usize))
        .collect();

    let (_base, per_byte) = GasCost::least_squares_method_gas_cost(
        &xs,
        &ys,
        &LeastSquaresTolerance::default().factor_rel_nn_tolerance(0.001),
        ctx.config.debug,
    );
    per_byte
}

fn inner_action_function_call_per_byte(ctx: &mut EstimatorContext, arg_len: usize) -> GasCost {
    let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
        let sender = tb.random_unused_account();
        let args = utils::random_vec(arg_len);
        tb.transaction_from_function_call(sender, "noop", args)
    };
    let block_size = 5;
    let block_latency = extra_refund_block_latency();
    transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency).0
}

fn contract_loading_base(ctx: &mut EstimatorContext) -> GasCost {
    let (base, _per_byte) = contract_loading_base_per_byte(ctx);
    base
}
fn contract_loading_per_byte(ctx: &mut EstimatorContext) -> GasCost {
    let (_base, per_byte) = contract_loading_base_per_byte(ctx);
    per_byte
}
fn contract_loading_base_per_byte(ctx: &mut EstimatorContext) -> (GasCost, GasCost) {
    if let Some(base_byte_cost) = ctx.cached.contract_loading_base_per_byte.clone() {
        return base_byte_cost;
    }

    let (base, per_byte) = crate::function_call::contract_loading_cost(ctx.config);
    ctx.cached.contract_loading_base_per_byte = Some((base.clone(), per_byte.clone()));
    (base, per_byte)
}
fn function_call_per_storage_byte(ctx: &mut EstimatorContext) -> GasCost {
    let config_store = RuntimeConfigStore::new();
    let vm_config = config_store.get_config(PROTOCOL_VERSION).wasm_config.clone();
    let n_actions = 5;

    let small_code = generate_data_only_contract(0, &vm_config);
    let small_cost = fn_cost_in_contract(ctx, "main", &small_code, n_actions);

    let large_code = generate_data_only_contract(1_500_000, &vm_config);
    let large_cost = fn_cost_in_contract(ctx, "main", &large_code, n_actions);

    large_cost.saturating_sub(&small_cost, &NonNegativeTolerance::PER_MILLE)
        / (large_code.len() - small_code.len()) as u64
}

fn data_receipt_creation_base(ctx: &mut EstimatorContext) -> GasCost {
    // NB: there isn't `ExtCosts` for data receipt creation, so we ignore (`_`) the counts.
    // The function returns a chain of two promises.
    let block_latency = 2 + extra_refund_block_latency();
    let (total_cost, _) =
        fn_cost_count(ctx, "data_receipt_10b_1000", ExtCosts::base, block_latency);
    // The function returns a promise.
    let block_latency = 1 + extra_refund_block_latency();
    let (base_cost, _) =
        fn_cost_count(ctx, "data_receipt_base_10b_1000", ExtCosts::base, block_latency);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE) / 1000
}

/// Number of receipts might be too small here, see https://github.com/near/nearcore/issues/12781
fn data_receipt_creation_per_byte(ctx: &mut EstimatorContext) -> GasCost {
    // NB: there isn't `ExtCosts` for data receipt creation, so we ignore (`_`) the counts.
    // The function returns a chain of two promises.
    let block_latency = 2 + extra_refund_block_latency();
    let (total_cost, _) =
        fn_cost_count(ctx, "data_receipt_100kib_40", ExtCosts::base, block_latency);
    // The function returns a chain of two promises.
    let block_latency = 2 + extra_refund_block_latency();
    let (base_cost, _) = fn_cost_count(ctx, "data_receipt_10b_40", ExtCosts::base, block_latency);

    let bytes_per_transaction = 1000 * 100 * 1024;

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE) / bytes_per_transaction
}

fn action_delegate_base(ctx: &mut EstimatorContext) -> GasCost {
    let total_cost = {
        let mut nonce = 1;
        let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
            let sender = tb.random_unused_account();
            let receiver = tb.random_unused_account();

            let action =
                action_costs::empty_delegate_action(nonce, sender.clone(), receiver.clone());
            nonce += 1;
            tb.transaction_from_actions(sender, receiver, vec![action])
        };
        // meta tx is delayed by 2 block compared to local receipt
        let block_latency = 2 + extra_refund_block_latency();
        let block_size = 100;
        let (gas_cost, _ext_costs) =
            transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency);
        gas_cost
    };

    // action receipt creation send cost is paid twice for meta transactions,
    // exec only once, thus we want to subtract this cost 1.5 times
    let base_cost = action_receipt_creation(ctx) * 3 / 2;

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE)
}

fn action_deterministic_state_init_base(ctx: &mut EstimatorContext) -> GasCost {
    let (base, _per_entry, _per_byte) =
        action_deterministic_state_init_base_per_entry_per_byte(ctx);
    base
}
fn action_deterministic_state_init_per_byte(ctx: &mut EstimatorContext) -> GasCost {
    let (_base, _per_entry, per_byte) =
        action_deterministic_state_init_base_per_entry_per_byte(ctx);
    per_byte
}
fn action_deterministic_state_init_per_entry(ctx: &mut EstimatorContext) -> GasCost {
    let (_base, per_entry, _per_byte) =
        action_deterministic_state_init_base_per_entry_per_byte(ctx);
    per_entry
}
fn action_deterministic_state_init_base_per_entry_per_byte(
    ctx: &mut EstimatorContext,
) -> (GasCost, GasCost, GasCost) {
    if let Some(base_byte_cost) =
        ctx.cached.action_deterministic_state_init_base_per_entry_per_byte.clone()
    {
        return base_byte_cost;
    }

    let block_size = 100;
    let base = deterministic_state_init_cost(ctx, block_size, 0, 0, 0);

    let per_byte = {
        // reduce number of receipts per block to stay within one block
        let block_size = 30;
        let num_entries = 1;
        let key_size = 1000;
        let value_size = 100_000;
        let one_large_entry_cost =
            deterministic_state_init_cost(ctx, block_size, num_entries, key_size, value_size);
        one_large_entry_cost / (num_entries * (key_size + value_size)) as u64
    };

    let per_entry = {
        let block_size = 20;
        let num_entries = 10_000;
        let key_size = 7;
        let value_size = 1;
        let many_entries_cost =
            deterministic_state_init_cost(ctx, block_size, num_entries, key_size, value_size);
        many_entries_cost / num_entries as u64
    };

    ctx.cached.action_deterministic_state_init_base_per_entry_per_byte =
        Some((base.clone(), per_entry.clone(), per_byte.clone()));
    (base, per_entry, per_byte)
}

fn deterministic_state_init_cost(
    ctx: &mut EstimatorContext<'_>,
    block_size: usize,
    num_entries: usize,
    key_size: usize,
    value_size: usize,
) -> GasCost {
    let mut seed = 0;
    let mut make_transaction = |tb: &mut TransactionBuilder| -> SignedTransaction {
        let sender = tb.random_unused_account();
        let (receiver, action) = det_state_init_action(seed, num_entries, key_size, value_size);
        seed += 1;

        tb.transaction_from_actions(sender, receiver, vec![action])
    };
    // send -> exec -> refund (3 blocks => delay is 2)
    let block_latency = 2;
    let (gas_cost, _ext_costs) =
        transaction_cost_ext(ctx, block_size, &mut make_transaction, block_latency);
    gas_cost
}

fn host_function_call(ctx: &mut EstimatorContext) -> GasCost {
    let block_latency = extra_refund_block_latency();
    let (total_cost, count) = fn_cost_count(ctx, "base_1M", ExtCosts::base, block_latency);
    assert_eq!(count, 1_000_000);

    let base_cost = noop_function_call_cost(ctx);

    total_cost.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE) / count
}

fn wasm_instruction(ctx: &mut EstimatorContext) -> GasCost {
    let vm_kind = ctx.config.vm_kind;

    let code = near_test_contracts::estimator_contract();

    let n_iters = 10;

    let code = ContractCode::new(code.to_vec(), None);
    let mut fake_external = MockedExternal::with_code(code.clone_for_tests());
    let config_store = RuntimeConfigStore::new();
    let mut config = config_store.get_config(PROTOCOL_VERSION).wasm_config.as_ref().clone();
    config.vm_kind = vm_kind;
    // The soak test contract is a finite loop that must exhaust gas to abort.
    // Cap max_gas_burnt so it reliably runs out of gas.
    config.limit_config.max_gas_burnt = Gas::from_teragas(300);
    let config = Arc::new(config);
    let fees = Arc::new(RuntimeFeesConfig::test());
    let cache = MockContractRuntimeCache::default();

    let mut run = || {
        let context = create_context(vec![]);
        let gas_counter = context
            .make_gas_counter(&config)
            .prepare_for_contract(&config, "cpu_ram_soak_test", fake_external.code_len())
            .expect("contract loading charge failed");
        let vm_result = vm_kind
            .runtime(config.clone())
            .unwrap()
            .prepare(&fake_external, Some(&cache), gas_counter, "cpu_ram_soak_test")
            .run(&mut fake_external, &context, Arc::clone(&fees))
            .expect("fatal_error");
        assert!(vm_result.aborted.is_some());
        vm_result
    };

    let warmup_outcome = run();

    let total = {
        let start = GasCost::measure(ctx.config.metric);
        for _ in 0..n_iters {
            run();
        }
        start.elapsed()
    };

    let instructions_per_iter = {
        let op_cost = config.regular_op_cost as u64;
        warmup_outcome.burnt_gas.as_gas() / op_cost
    };

    let per_instruction = total / (instructions_per_iter * n_iters);
    per_instruction
}

fn read_memory_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "read_memory_10b_10k", ExtCosts::read_memory_base, 10_000)
}
fn read_memory_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "read_memory_1Mib_10k", ExtCosts::read_memory_byte, 1024 * 1024 * 10_000)
}

fn write_memory_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "write_memory_10b_10k", ExtCosts::write_memory_base, 10_000)
}
fn write_memory_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "write_memory_1Mib_10k", ExtCosts::write_memory_byte, 1024 * 1024 * 10_000)
}

fn read_register_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "read_register_10b_10k", ExtCosts::read_register_base, 10_000)
}
fn read_register_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "read_register_1Mib_10k", ExtCosts::read_register_byte, 1024 * 1024 * 10_000)
}

fn write_register_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "write_register_10b_10k", ExtCosts::write_register_base, 10_000)
}
fn write_register_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "write_register_1Mib_10k", ExtCosts::write_register_byte, 1024 * 1024 * 10_000)
}

fn log_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "utf16_log_10b_10k", ExtCosts::log_base, 10_000)
}
fn log_byte(ctx: &mut EstimatorContext) -> GasCost {
    // NOTE: We are paying per *output* byte here, hence 3/2 multiplier.
    fn_cost(ctx, "utf16_log_10kib_1k", ExtCosts::log_byte, (10 * 1024 * 3 / 2) * 1_000)
}

fn utf8_decoding_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "utf8_log_10b_10k", ExtCosts::utf8_decoding_base, 10_000)
}
fn utf8_decoding_byte(ctx: &mut EstimatorContext) -> GasCost {
    let no_nul = fn_cost(ctx, "utf8_log_10kib_1k", ExtCosts::utf8_decoding_byte, 10 * 1024 * 1_000);
    let nul = fn_cost(
        ctx,
        "nul_utf8_log_10kib_1k",
        ExtCosts::utf8_decoding_byte,
        (10 * 1024 - 1) * 1_000,
    );
    nul.max(no_nul)
}

fn utf16_decoding_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "utf16_log_10b_10k", ExtCosts::utf16_decoding_base, 10_000)
}
fn utf16_decoding_byte(ctx: &mut EstimatorContext) -> GasCost {
    let no_nul =
        fn_cost(ctx, "utf16_log_10kib_1k", ExtCosts::utf16_decoding_byte, 10 * 1024 * 1_000);
    let nul = fn_cost(
        ctx,
        "nul_utf16_log_10kib_1k",
        ExtCosts::utf16_decoding_byte,
        (10 * 1024 - 2) * 1_000,
    );
    nul.max(no_nul)
}

fn sha256_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha256_10b_10k", ExtCosts::sha256_base, 10_000)
}
fn sha256_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha256_10kib_10k", ExtCosts::sha256_byte, 10 * 1024 * 10_000)
}

fn keccak256_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "keccak256_10b_10k", ExtCosts::keccak256_base, 10_000)
}
fn keccak256_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "keccak256_10kib_10k", ExtCosts::keccak256_byte, 10 * 1024 * 10_000)
}

fn keccak512_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "keccak512_10b_10k", ExtCosts::keccak512_base, 10_000)
}
fn keccak512_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "keccak512_10kib_10k", ExtCosts::keccak512_byte, 10 * 1024 * 10_000)
}

fn universal_state_init_to_account_id_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = &ctx.cached.universal_state_init_to_account_id_base {
        return cost.clone();
    }
    let cost = fn_cost(
        ctx,
        "universal_state_init_to_account_id_10b_10k",
        ExtCosts::universal_state_init_to_account_id_base,
        10_000,
    );
    ctx.cached.universal_state_init_to_account_id_base.insert(cost).clone()
}
/// The length of the state init that the dense functions of the estimator contract derive an
/// id from, see `dense_state_init` there.
const UNIVERSAL_STATE_INIT_DENSE_BYTES: u64 = 2 + 4 + 852 * 12 + 4;

fn universal_state_init_to_account_id_byte(ctx: &mut EstimatorContext) -> GasCost {
    let base = universal_state_init_to_account_id_base(ctx);
    // inside the WASM function, there are 10k calls to the host function.
    let base_call_num = 10_000;
    let total_bytes = base_call_num * UNIVERSAL_STATE_INIT_DENSE_BYTES;
    // Two shapes of the same entries. The sorted payload is canonical, so it is decoded,
    // re-encoded and hashed. The unsorted one is also sorted while it is decoded, and
    // rejected before it is hashed. Neither is the slower one for certain, so charge for
    // whichever is.
    let mut byte = |method: &str| {
        let cost =
            fn_cost(ctx, method, ExtCosts::universal_state_init_to_account_id_byte, total_bytes);
        // subtract the base cost, which `fn_cost` has already spread over the bytes
        cost - base.clone() / UNIVERSAL_STATE_INIT_DENSE_BYTES
    };
    let sorted = byte("universal_state_init_to_account_id_10kib_10k");
    let unsorted = byte("universal_state_init_to_account_id_10kib_10k_unsorted");
    std::cmp::max(sorted, unsorted)
}

fn sha3_256_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha3_256_10b_10k", ExtCosts::sha3_256_base, 10_000)
}
fn sha3_256_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha3_256_10kib_10k", ExtCosts::sha3_256_byte, 10 * 1024 * 10_000)
}

fn sha3_384_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha3_384_10b_10k", ExtCosts::sha3_384_base, 10_000)
}
fn sha3_384_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha3_384_10kib_10k", ExtCosts::sha3_384_byte, 10 * 1024 * 10_000)
}

fn sha3_512_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha3_512_10b_10k", ExtCosts::sha3_512_base, 10_000)
}
fn sha3_512_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "sha3_512_10kib_10k", ExtCosts::sha3_512_byte, 10 * 1024 * 10_000)
}

fn ripemd160_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "ripemd160_10b_10k", ExtCosts::ripemd160_base, 10_000)
}
fn ripemd160_block(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "ripemd160_10kib_10k", ExtCosts::ripemd160_block, (10 * 1024 / 64 + 1) * 10_000)
}

fn ecrecover_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "ecrecover_10k", ExtCosts::ecrecover_base, 10_000)
}

fn ed25519_verify_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = &ctx.cached.ed25519_verify_base {
        return cost.clone();
    }
    let cost = fn_cost(ctx, "ed25519_verify_32b_500", ExtCosts::ed25519_verify_base, 500);
    ctx.cached.ed25519_verify_base.insert(cost).clone()
}

fn ed25519_verify_byte(ctx: &mut EstimatorContext) -> GasCost {
    let base = ed25519_verify_base(ctx);
    // inside the WASM function, there are 64 calls to `ed25519_verify`.
    let base_call_num = 64;
    // each call checks a message of size 16kiB
    let iteration_bytes = 16384;
    let total_bytes = base_call_num * iteration_bytes;
    let byte = fn_cost(ctx, "ed25519_verify_16kib_64", ExtCosts::ed25519_verify_byte, total_bytes);
    // need to subtract the base cost, which has already been divided by the number of bytes per iteration
    byte - base / iteration_bytes
}

fn p256_verify_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = &ctx.cached.p256_verify_base {
        return cost.clone();
    }
    let cost = fn_cost(ctx, "p256_verify_32b_500", ExtCosts::p256_verify_base, 500);
    ctx.cached.p256_verify_base.insert(cost).clone()
}

fn p256_verify_byte(ctx: &mut EstimatorContext) -> GasCost {
    let base = p256_verify_base(ctx);
    // inside the WASM function, there are 64 calls to `p256_verify`.
    let base_call_num = 64;
    // each call checks a message of size 16kiB
    let iteration_bytes = 16384;
    let total_bytes = base_call_num * iteration_bytes;
    let byte = fn_cost(ctx, "p256_verify_16kib_64", ExtCosts::p256_verify_byte, total_bytes);
    // need to subtract the base cost, which has already been divided by the number of bytes per iteration
    byte - base / iteration_bytes
}

fn ml_dsa_verify_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = &ctx.cached.ml_dsa_verify_base {
        return cost.clone();
    }
    let cost = fn_cost(ctx, "ml_dsa_verify_32b_500", ExtCosts::ml_dsa_verify_base, 500);
    ctx.cached.ml_dsa_verify_base.insert(cost).clone()
}

fn ml_dsa_verify_byte(ctx: &mut EstimatorContext) -> GasCost {
    let base = ml_dsa_verify_base(ctx);
    // inside the WASM function, there are 64 calls to `ml_dsa_verify`.
    let base_call_num = 64;
    // each call checks a message of size 16kiB
    let iteration_bytes = 16384;
    let total_bytes = base_call_num * iteration_bytes;
    let byte = fn_cost(ctx, "ml_dsa_verify_16kib_64", ExtCosts::ml_dsa_verify_byte, total_bytes);
    // need to subtract the base cost, which has already been divided by the number of bytes per iteration
    byte - base / iteration_bytes
}

fn alt_bn128g1_multiexp_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "alt_bn128_g1_multiexp_1_10", ExtCosts::alt_bn128_g1_multiexp_base, 10)
}
fn alt_bn128g1_multiexp_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "alt_bn128_g1_multiexp_10_10", ExtCosts::alt_bn128_g1_multiexp_element, 10 * 10)
}

fn alt_bn128g1_sum_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "alt_bn128_g1_sum_1_1k", ExtCosts::alt_bn128_g1_sum_base, 1000)
}
fn alt_bn128g1_sum_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "alt_bn128_g1_sum_10_1k", ExtCosts::alt_bn128_g1_sum_element, 10 * 1000)
}

fn alt_bn128_pairing_check_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "alt_bn128_pairing_check_1_10", ExtCosts::alt_bn128_pairing_check_base, 10)
}
fn alt_bn128_pairing_check_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(
        ctx,
        "alt_bn128_pairing_check_10_10",
        ExtCosts::alt_bn128_pairing_check_element,
        10 * 10,
    )
}

fn bls12381_p1_sum_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p1_sum_0_100", ExtCosts::bls12381_p1_sum_base, 100)
}

fn bls12381_p1_sum_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p1_sum_50_100", ExtCosts::bls12381_p1_sum_element, 5000)
}

fn bls12381_p2_sum_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p2_sum_0_100", ExtCosts::bls12381_p2_sum_base, 100)
}

fn bls12381_p2_sum_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p2_sum_50_100", ExtCosts::bls12381_p2_sum_element, 5000)
}

fn bls12381_g1_multiexp_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_g1_multiexp_0_100", ExtCosts::bls12381_g1_multiexp_base, 100)
}

fn bls12381_g1_multiexp_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_g1_multiexp_50_100", ExtCosts::bls12381_g1_multiexp_element, 50 * 100)
}

fn bls12381_g2_multiexp_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_g2_multiexp_0_100", ExtCosts::bls12381_g2_multiexp_base, 100)
}

fn bls12381_g2_multiexp_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_g2_multiexp_50_100", ExtCosts::bls12381_g2_multiexp_element, 50 * 100)
}

fn bls12381_map_fp_to_g1_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_map_fp_to_g1_0_100", ExtCosts::bls12381_map_fp_to_g1_base, 100)
}

fn bls12381_map_fp_to_g1_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_map_fp_to_g1_50_100", ExtCosts::bls12381_map_fp_to_g1_element, 50 * 100)
}

fn bls12381_map_fp2_to_g2_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_map_fp2_to_g2_0_100", ExtCosts::bls12381_map_fp2_to_g2_base, 100)
}

fn bls12381_map_fp2_to_g2_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(
        ctx,
        "bls12381_map_fp2_to_g2_10_100",
        ExtCosts::bls12381_map_fp2_to_g2_element,
        10 * 100,
    )
}

fn bls12381_pairing_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_pairing_0_100", ExtCosts::bls12381_pairing_base, 100)
}

fn bls12381_pairing_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_pairing_5_100", ExtCosts::bls12381_pairing_element, 5 * 100)
}

fn bls12381_p1_decompress_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p1_decompress_0_100", ExtCosts::bls12381_p1_decompress_base, 100)
}

fn bls12381_p1_decompress_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p1_decompress_50_100", ExtCosts::bls12381_p1_decompress_element, 5000)
}

fn bls12381_p2_decompress_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p2_decompress_0_100", ExtCosts::bls12381_p2_decompress_base, 100)
}

fn bls12381_p2_decompress_element(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "bls12381_p2_decompress_50_100", ExtCosts::bls12381_p2_decompress_element, 5000)
}

fn storage_has_key_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10b_key_10kib_value_1k",
        "storage_has_key_10b_key_1k",
        ExtCosts::storage_has_key_base,
        1000,
        BlockLatency::Uniform(0),
    )
}
fn storage_has_key_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10kib_key_10kib_value_1k",
        "storage_has_key_10kib_key_1k",
        ExtCosts::storage_has_key_byte,
        10 * 1024 * 1000,
        BlockLatency::Uniform(0),
    )
}

fn storage_read_base(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = &ctx.cached.storage_read_base {
        return cost.clone();
    }
    let cost = fn_cost_with_setup(
        ctx,
        "storage_write_10b_key_10kib_value_1k",
        "storage_read_10b_key_1k",
        ExtCosts::storage_read_base,
        1000,
        BlockLatency::Uniform(0),
    );
    ctx.cached.storage_read_base.insert(cost).clone()
}
fn storage_read_key_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10kib_key_10kib_value_1k",
        "storage_read_10kib_key_1k",
        ExtCosts::storage_read_key_byte,
        10 * 1024 * 1000,
        BlockLatency::Uniform(0),
    )
}
fn storage_read_value_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10b_key_100kib_value_1k",
        "storage_read_10b_key_1k",
        ExtCosts::storage_read_value_byte,
        100 * 1024 * 1000,
        BlockLatency::Uniform(0),
    )
}

fn storage_write_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(ctx, "storage_write_10b_key_10b_value_1k", ExtCosts::storage_write_base, 1000)
}
fn storage_write_key_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(
        ctx,
        "storage_write_10kib_key_10b_value_1k",
        ExtCosts::storage_write_key_byte,
        10 * 1024 * 1000,
    )
}
fn storage_write_value_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost(
        ctx,
        "storage_write_10b_key_10kib_value_1k",
        ExtCosts::storage_write_value_byte,
        10 * 1024 * 1000,
    )
}
fn storage_write_evicted_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10b_key_10kib_value_1k",
        "storage_write_10b_key_10kib_value_1k",
        ExtCosts::storage_write_evicted_byte,
        10 * 1024 * 1000,
        BlockLatency::Uniform(0),
    )
}

fn storage_remove_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10b_key_10b_value_1k",
        "storage_remove_10b_key_1k",
        ExtCosts::storage_remove_base,
        1000,
        BlockLatency::Uniform(0),
    )
}
fn storage_remove_key_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10kib_key_10b_value_1k",
        "storage_remove_10kib_key_1k",
        ExtCosts::storage_remove_key_byte,
        10 * 1024 * 1000,
        BlockLatency::Uniform(0),
    )
}
fn storage_remove_ret_value_byte(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "storage_write_10b_key_10kib_value_1k",
        "storage_remove_10b_key_1k",
        ExtCosts::storage_remove_ret_value_byte,
        10 * 1024 * 1000,
        BlockLatency::Uniform(0),
    )
}

fn touching_trie_node(ctx: &mut EstimatorContext) -> GasCost {
    // TTN write cost = TTN cost because we no longer charge it on reads since
    // flat storage for reads was introduced
    touching_trie_node_write(ctx)
}

fn touching_trie_node_write(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = ctx.cached.touching_trie_node_write.clone() {
        return cost;
    }
    let warmup_iters = ctx.config.warmup_iters_per_block;
    let measured_iters = ctx.config.iter_per_block;
    // Number of bytes in the final key. Will create 2x that many nodes.
    // Picked somewhat arbitrarily, balancing estimation time vs accuracy.
    let final_key_len = 1000;
    let cost = trie::write_node(ctx, warmup_iters, measured_iters, final_key_len);

    ctx.cached.touching_trie_node_write = Some(cost.clone());
    cost
}

fn read_cached_trie_node(ctx: &mut EstimatorContext) -> GasCost {
    let warmup_iters = ctx.config.warmup_iters_per_block;
    let iters = ctx.config.iter_per_block;
    let mut testbed = ctx.testbed();

    let results = (0..(warmup_iters + iters))
        .map(|_| trie::read_node_from_accounting_cache(&mut testbed))
        .skip(warmup_iters)
        .collect::<Vec<_>>();
    average_cost(results)
}

fn read_trie_node_estimate_by_iteration(ctx: &mut EstimatorContext) -> GasCost {
    let warmup_iters = ctx.config.warmup_iters_per_block;
    let iters = ctx.config.iter_per_block;
    let max_read_bytes = 1024 * 1024;
    let mut testbed = ctx.testbed();

    let results = (0..(warmup_iters + iters))
        .map(|_| trie::read_trie_node_estimate_by_iteration(&mut testbed, max_read_bytes))
        .skip(warmup_iters)
        .collect::<Vec<_>>();
    average_cost(results)
}

fn apply_block_cost(ctx: &mut EstimatorContext) -> GasCost {
    if let Some(cost) = ctx.cached.apply_block.clone() {
        return cost;
    }

    let mut testbed = ctx.testbed();

    let n_warmup = testbed.config.warmup_iters_per_block;
    // Inner + outer iterations such that a single measurement is reasonably stable.
    let n_blocks = 10;
    let outer_iterations = testbed.config.iter_per_block;

    // Warmup inner and outer loop, to make sure this estimation is not
    // overestimated. This value is subtracted from other measurements,
    // overestimating is more of a concern than usual.
    let blocks = vec![vec![]; n_blocks + n_warmup];
    let measurements = iter::repeat_with(|| {
        testbed
            .measure_blocks(blocks.clone(), BlockLatency::Uniform(0))
            .into_iter()
            .skip(n_warmup)
            .map(|(gas, _ext)| gas)
            .sum::<GasCost>()
            / n_blocks as u64
    })
    .skip(n_warmup)
    .take(outer_iterations)
    .collect::<Vec<_>>();

    let gas_cost = average_cost(measurements);

    ctx.cached.apply_block = Some(gas_cost.clone());

    gas_cost
}

fn gas_metering_base(ctx: &mut EstimatorContext) -> GasCost {
    gas_metering(ctx).0
}

fn gas_metering_op(ctx: &mut EstimatorContext) -> GasCost {
    gas_metering(ctx).1
}

fn rocks_db_insert_value_byte(ctx: &mut EstimatorContext) -> GasCost {
    let total_bytes = ctx.config.rocksdb_test_config.op_count as u64
        * ctx.config.rocksdb_test_config.value_size as u64;
    rocks_db_inserts_cost(&ctx.config) / total_bytes
}

fn rocks_db_read_value_byte(ctx: &mut EstimatorContext) -> GasCost {
    let total_bytes = ctx.config.rocksdb_test_config.op_count as u64
        * ctx.config.rocksdb_test_config.value_size as u64;
    rocks_db_read_cost(&ctx.config) / total_bytes
}

fn yield_create_base(ctx: &mut EstimatorContext) -> GasCost {
    let base_cost = noop_function_call_cost(ctx);
    let result = if let Some(cost) = &ctx.cached.yield_create_base {
        cost.clone()
    } else {
        let (result, count) = fn_cost_count(
            ctx,
            "yield_create_base",
            ExtCosts::yield_create_base,
            extra_refund_block_latency(),
        );
        assert_eq!(count, 1000);
        let result = result / count;
        ctx.cached.yield_create_base.insert(result).clone()
    };
    result.saturating_sub(&(base_cost / 1000), &NonNegativeTolerance::PER_MILLE)
}

fn yield_create_byte(ctx: &mut EstimatorContext) -> GasCost {
    let noop_function_call = noop_function_call_cost(ctx);
    let base_cost = yield_create_base(ctx);
    let method_cost = fn_cost_count(
        ctx,
        "yield_create_byte_100b_method_length",
        ExtCosts::yield_create_base,
        extra_refund_block_latency(),
    );
    let argument_cost = fn_cost_count(
        ctx,
        "yield_create_byte_1000b_argument_length",
        ExtCosts::yield_create_base,
        extra_refund_block_latency(),
    );
    let compute = |(cost, count): (GasCost, u64), bytes: u64| -> GasCost {
        let it = cost.saturating_sub(&noop_function_call, &NonNegativeTolerance::PER_MILLE) / count;
        it.saturating_sub(&base_cost, &NonNegativeTolerance::PER_MILLE) / bytes
    };
    std::cmp::max(compute(method_cost, 100), compute(argument_cost, 1001))
}

fn yield_create_with_id_base(ctx: &mut EstimatorContext) -> GasCost {
    let base_cost = noop_function_call_cost(ctx);
    let result = if let Some(cost) = &ctx.cached.yield_create_with_id_base {
        cost.clone()
    } else {
        let (result, count) = fn_cost_count(
            ctx,
            "yield_create_with_id_base",
            ExtCosts::yield_create_with_id_base,
            extra_refund_block_latency(),
        );
        assert_eq!(count, 1000);
        let result = result / count;
        ctx.cached.yield_create_with_id_base.insert(result).clone()
    };
    result.saturating_sub(&(base_cost / 1000), &NonNegativeTolerance::PER_MILLE)
}

fn yield_resume_base(ctx: &mut EstimatorContext) -> GasCost {
    fn_cost_with_setup(
        ctx,
        "yield_resume_base_prepare",
        "yield_resume_base",
        ExtCosts::yield_resume_base,
        255,
        BlockLatency::SetupAndMeasured { setup: 0, measured: 1 },
    )
}

fn yield_resume_byte(ctx: &mut EstimatorContext) -> GasCost {
    let baseline = fn_cost_with_setup(
        ctx,
        "yield_resume_base_prepare",
        "yield_resume_base",
        ExtCosts::yield_resume_base,
        255,
        BlockLatency::SetupAndMeasured { setup: 0, measured: 1 },
    );
    let with_payload = fn_cost_with_setup(
        ctx,
        "yield_resume_base_prepare",
        "yield_resume_payload",
        ExtCosts::yield_resume_base,
        255,
        BlockLatency::SetupAndMeasured { setup: 0, measured: 1 },
    );
    with_payload.saturating_sub(&baseline, &NonNegativeTolerance::PER_MILLE) / 1000
}

fn gas_metering(ctx: &mut EstimatorContext) -> (GasCost, GasCost) {
    if let Some(cached) = ctx.cached.gas_metering_cost_base_per_op.clone() {
        return cached;
    }
    let (base, byte) = gas_metering_cost(&ctx.config);
    ctx.cached.gas_metering_cost_base_per_op = Some((base.clone(), byte.clone()));
    (base, byte)
}

fn cpu_benchmark_sha256(ctx: &mut EstimatorContext) -> GasCost {
    const REPEATS: u64 = 1_000_000;
    sha256_cost(ctx.config.metric, REPEATS)
}

/// Estimate how much gas is charged for 1 CPU instruction. (Using given runtime parameters, on the specific system this is being run on.)
fn one_cpu_instruction(ctx: &mut EstimatorContext) -> GasCost {
    eprintln!(
        "Cannot estimate ONE_CPU_INSTRUCTION like any other cost. The result will only show the constant value currently used in the estimator."
    );
    GasCost::from_gas(estimator_params::GAS_IN_INSTR, ctx.config.metric)
}

/// Estimate how much gas is charged for 1 nanosecond of computation. (Using given runtime parameters, on the specific system this is being run on.)
fn one_nanosecond(ctx: &mut EstimatorContext) -> GasCost {
    // Currently we don't have a test for this, yet. 1 gas has just always been 1ns.
    // But it would be useful to go backwards and see how expensive computation time is on specific hardware.
    eprintln!(
        "Cannot estimate ONE_NANOSECOND like any other cost. The result will only show the constant value currently used in the estimator."
    );
    GasCost::from_gas(estimator_params::GAS_IN_NS, ctx.config.metric)
}
