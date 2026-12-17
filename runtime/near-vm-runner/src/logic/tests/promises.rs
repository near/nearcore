use crate::logic::HostError;
use crate::logic::mocks::mock_external::MockAction;
use crate::logic::tests::helpers::*;
use crate::logic::tests::vm_logic_builder::VMLogicBuilder;
use crate::logic::types::{GlobalContractDeployMode, GlobalContractIdentifier, PromiseResult};
use crate::map;
use near_crypto::PublicKey;
use near_parameters::{ActionCosts, ExtCosts, Fee};
use near_primitives_core::deterministic_account_id::{
    DeterministicAccountStateInit, DeterministicAccountStateInitV1,
};
use near_primitives_core::hash::CryptoHash;
use near_primitives_core::types::{Balance, Gas, GasWeight};
use near_primitives_core::universal_state_init::DecodeMode;

fn test_public_key() -> PublicKey {
    "ed25519:5do5nkAEVhL8iteDvXNgxi4pWK78Y7DDadX11ArFNyrf".parse().unwrap()
}

/// Asserts the common promise_create preamble (CreateReceipt + FunctionCallWeight) in the
/// action log. Returns the remaining actions after the preamble.
#[track_caller]
fn assert_promise_create_preamble<'a>(
    action_log: &'a [MockAction],
    expected_receiver: &str,
) -> &'a [MockAction] {
    assert!(action_log.len() >= 2, "expected at least 2 actions, got {}", action_log.len());
    assert_eq!(
        action_log[0],
        MockAction::CreateReceipt {
            receipt_indices: vec![],
            receiver_id: expected_receiver.parse().unwrap(),
        }
    );
    assert_eq!(
        action_log[1],
        MockAction::FunctionCallWeight {
            receipt_index: 0,
            method_name: b"promise_create".to_vec(),
            args: b"args".to_vec(),
            attached_deposit: Balance::ZERO,
            prepaid_gas: Gas::ZERO,
            gas_weight: GasWeight(0),
        }
    );
    &action_log[2..]
}

#[test]
fn test_promise_results() {
    let promise_results = [
        PromiseResult::Successful(b"test".to_vec().into()),
        PromiseResult::Failed,
        PromiseResult::NotReady,
    ];

    let mut logic_builder = VMLogicBuilder::default();
    logic_builder.context.promise_results = promise_results.into();
    let mut logic = logic_builder.build();

    assert_eq!(logic.promise_results_count(), Ok(3), "Total count of registers must be 3");
    assert_eq!(logic.promise_result(0, 0), Ok(1), "Must return code 1 on success");
    assert_eq!(logic.promise_result(1, 0), Ok(2), "Failed promise must return code 2");
    assert_eq!(logic.promise_result(2, 0), Ok(0), "Pending promise must return 0");

    // Only promise with result should write data into register
    logic.assert_read_register(b"test", 0);
}

#[test]
fn test_promise_result_per_byte_gas_fee() {
    const RESULT_SIZE: usize = 100;
    let promise_results = [PromiseResult::Successful([0u8; RESULT_SIZE].into())];

    let mut logic_builder = VMLogicBuilder::default();
    logic_builder.context.promise_results = promise_results.into();
    let mut logic = logic_builder.build();

    logic.promise_result(0, 0).expect("promise_result should succeed");

    assert_costs(map! {
      ExtCosts::base: 1,
      ExtCosts::write_register_base: 1,
    });
}

#[test]
fn test_promise_batch_action_function_call() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;

    promise_batch_action_function_call(&mut logic, 123, 0, Gas::ZERO)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    promise_batch_action_function_call(&mut logic, non_receipt, 0, Gas::ZERO)
        .expect_err("shouldn't accept non-receipt promise index");

    promise_batch_action_function_call(&mut logic, index, 0, Gas::ZERO)
        .expect("should add an action to receipt");
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::FunctionCallWeight {
            receipt_index: 0,
            method_name: b"promise_batch_action".to_vec(),
            args: b"promise_batch_action_args".to_vec(),
            attached_deposit: Balance::ZERO,
            prepaid_gas: Gas::ZERO,
            gas_weight: GasWeight(0),
        }]
    );
}

#[test]
fn test_promise_batch_action_use_global_contract_by_account_id_with_invalid_account() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    let invalid_account_id = logic.internal_mem_write(b"not a valid account id");

    let err = logic
        .promise_batch_action_use_global_contract_by_account_id(
            index,
            invalid_account_id.len,
            invalid_account_id.ptr,
        )
        .expect_err("should reject invalid account id when strict validation is enabled");

    assert!(matches!(
        err,
        crate::logic::VMLogicError::HostError(crate::logic::HostError::InvalidAccountId)
    ));
}

#[test]
fn test_promise_batch_action_create_account() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;

    logic
        .promise_batch_action_create_account(123)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_create_account(non_receipt)
        .expect_err("shouldn't accept non-receipt promise index");
    logic
        .promise_batch_action_create_account(index)
        .expect("should add an action to create account");
    assert_eq!(logic.used_gas().unwrap(), 12578263688564);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(actions, &[MockAction::CreateAccount { receipt_index: 0 }]);
}

#[test]
fn test_promise_batch_action_deploy_contract() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let code = logic.internal_mem_write(b"sample");

    logic
        .promise_batch_action_deploy_contract(123, code.len, code.ptr)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_deploy_contract(non_receipt, code.len, code.ptr)
        .expect_err("shouldn't accept non-receipt promise index");

    logic
        .promise_batch_action_deploy_contract(index, code.len, code.ptr)
        .expect("should add an action to deploy contract");
    assert_eq!(logic.used_gas().unwrap(), 5255774958146);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::DeployContract { receipt_index: 0, code: b"sample".to_vec() }]
    );
}

#[test]
fn test_promise_batch_action_deploy_global_contract() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let code = logic.internal_mem_write(b"sample");

    logic
        .promise_batch_action_deploy_global_contract(123, code.len, code.ptr)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_deploy_global_contract(non_receipt, code.len, code.ptr)
        .expect_err("shouldn't accept non-receipt promise index");

    logic
        .promise_batch_action_deploy_global_contract(index, code.len, code.ptr)
        .expect("should add an action to deploy contract");
    assert_eq!(logic.used_gas().unwrap(), 5256154080152);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::DeployGlobalContract {
            receipt_index: 0,
            code: b"sample".to_vec(),
            mode: GlobalContractDeployMode::CodeHash,
        }]
    );
}

#[test]
fn test_promise_batch_action_use_global_contract() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let code_hash = logic.internal_mem_write(CryptoHash::hash_bytes(b"arbitrary").as_bytes());
    let malformed_code_hash = logic.internal_mem_write(b"not a valid CryptoHash repr");

    logic
        .promise_batch_action_use_global_contract(123, code_hash.len, code_hash.ptr)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_use_global_contract(non_receipt, code_hash.len, code_hash.ptr)
        .expect_err("shouldn't accept non-receipt promise index");
    logic
        .promise_batch_action_use_global_contract(
            123,
            malformed_code_hash.len,
            malformed_code_hash.ptr,
        )
        .expect_err("shouldn't accept malformed code hash");

    logic
        .promise_batch_action_use_global_contract(index, code_hash.len, code_hash.ptr)
        .expect("should add an action to deploy contract");
    assert_eq!(logic.used_gas().unwrap(), 5262559186522);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::UseGlobalContract {
            receipt_index: 0,
            contract_id: GlobalContractIdentifier::CodeHash(CryptoHash::hash_bytes(b"arbitrary")),
        }]
    );
}

#[test]
fn test_promise_batch_action_transfer() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let num_110u128 = logic.internal_mem_write(&110u128.to_le_bytes());
    let num_1u128 = logic.internal_mem_write(&1u128.to_le_bytes());

    logic
        .promise_batch_action_transfer(123, num_110u128.ptr)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_transfer(non_receipt, num_110u128.ptr)
        .expect_err("shouldn't accept non-receipt promise index");

    logic
        .promise_batch_action_transfer(index, num_110u128.ptr)
        .expect("should add an action to transfer money");
    logic.promise_batch_action_transfer(index, num_1u128.ptr).expect_err("not enough money");
    assert_eq!(logic.used_gas().unwrap(), 5349703444787);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::Transfer { receipt_index: 0, deposit: Balance::from_yoctonear(110) }]
    );
}

#[test]
fn test_promise_batch_action_transfer_to_gas_key() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let key = borsh::to_vec(&test_public_key()).unwrap();

    let key = logic.internal_mem_write(&key);
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let num_110u128 = logic.internal_mem_write(&110u128.to_le_bytes());
    let num_1u128 = logic.internal_mem_write(&1u128.to_le_bytes());

    logic
        .promise_batch_action_transfer_to_gas_key(123, key.len, key.ptr, num_110u128.ptr)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_transfer_to_gas_key(non_receipt, key.len, key.ptr, num_110u128.ptr)
        .expect_err("shouldn't accept non-receipt promise index");

    logic
        .promise_batch_action_transfer_to_gas_key(index, key.len, key.ptr, num_110u128.ptr)
        .expect("should add an action to transfer to gas key");
    logic
        .promise_batch_action_transfer_to_gas_key(index, key.len, key.ptr, num_1u128.ptr)
        .expect_err("not enough money");
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::TransferToGasKey {
            receipt_index: 0,
            public_key: test_public_key(),
            deposit: Balance::from_yoctonear(110),
        }]
    );
}

#[test]
fn test_promise_batch_action_stake() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let key = borsh::to_vec(&test_public_key()).unwrap();

    let key = logic.internal_mem_write(&key);
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let num_110u128 = logic.internal_mem_write(&110u128.to_le_bytes());

    logic
        .promise_batch_action_stake(123, num_110u128.ptr, key.len, key.ptr)
        .expect_err("shouldn't accept not existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_stake(non_receipt, num_110u128.ptr, key.len, key.ptr)
        .expect_err("shouldn't accept non-receipt promise index");

    logic
        .promise_batch_action_stake(index, num_110u128.ptr, key.len, key.ptr)
        .expect("should add an action to stake");
    assert_eq!(logic.used_gas().unwrap(), 5138414976215);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::Stake {
            receipt_index: 0,
            stake: Balance::from_yoctonear(110),
            public_key: test_public_key(),
        }]
    );
}

/// The hybrid staking key (an Ed25519 key followed by a hash) is passed in the encoding of a
/// SECP256K1 key, so that contracts that do not know about it can pass it on.
#[test]
fn test_promise_batch_action_stake_hybrid_key() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let mut key = vec![1u8];
    key.extend_from_slice(&[7; 32]);
    key.extend_from_slice(&[8; 32]);

    let key_mem = logic.internal_mem_write(&key);
    let num_110u128 = logic.internal_mem_write(&110u128.to_le_bytes());
    logic
        .promise_batch_action_stake(index, num_110u128.ptr, key_mem.len, key_mem.ptr)
        .expect("should add an action to stake");
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::Stake {
            receipt_index: 0,
            stake: Balance::from_yoctonear(110),
            public_key: borsh::from_slice(&key).unwrap(),
        }]
    );
    assert!(matches!(borsh::from_slice::<PublicKey>(&key).unwrap(), PublicKey::SECP256K1(_)));
}

#[test]
fn test_promise_batch_action_add_key_with_function_call() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let key = borsh::to_vec(&test_public_key()).unwrap();
    let nonce = 1;
    let allowance = 999u128;
    let receiver_id = b"sam";
    let method_names = b"foo,bar";

    promise_batch_action_add_key_with_function_call(
        &mut logic,
        123,
        &key,
        nonce,
        allowance,
        receiver_id,
        method_names,
    )
    .expect_err("shouldn't accept non-existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    promise_batch_action_add_key_with_function_call(
        &mut logic,
        non_receipt,
        &key,
        nonce,
        allowance,
        receiver_id,
        method_names,
    )
    .expect_err("shouldn't accept non-receipt promise index");

    promise_batch_action_add_key_with_function_call(
        &mut logic,
        index,
        &key,
        nonce,
        allowance,
        receiver_id,
        method_names,
    )
    .expect("should add allowance");
    assert_eq!(logic.used_gas().unwrap(), 5126680499695);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::AddKeyWithFunctionCall {
            receipt_index: 0,
            public_key: test_public_key(),
            nonce: 1,
            allowance: Some(Balance::from_yoctonear(999)),
            receiver_id: "sam".parse().unwrap(),
            method_names: vec![b"foo".to_vec(), b"bar".to_vec()],
        }]
    );
}

#[test]
fn test_promise_batch_then() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();

    let account_id = b"rick.test";
    let index = promise_create(&mut logic, account_id, 0, 0).expect("should create a promise");

    let account_id = logic.internal_mem_write(&account_id[..]);
    let index_slice = logic.internal_mem_write(&index.to_le_bytes());

    logic
        .promise_batch_then(123, account_id.len, account_id.ptr)
        .expect_err("shouldn't accept non-existent promise index");
    let non_receipt =
        logic.promise_and(index_slice.ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_then(non_receipt, account_id.len, account_id.ptr)
        .expect("should accept non-receipt promise index");

    logic
        .promise_batch_then(index, account_id.len, account_id.ptr)
        .expect("promise batch should run ok");
    assert_eq!(logic.used_gas().unwrap(), 24124999601771);
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    let expected_receipt = MockAction::CreateReceipt {
        receipt_indices: vec![0],
        receiver_id: "rick.test".parse().unwrap(),
    };
    assert_eq!(actions, &[expected_receipt.clone(), expected_receipt]);
}

/// The smallest well-formed `UniversalStateInit::V1`: version tag, `code: None`,
/// an empty data map and an empty access-key set, all borsh zeroes.
const EMPTY_STATE_INIT: [u8; 10] = [0; 10];

#[test]
fn test_promise_batch_action_universal_state_init() {
    let mut logic_builder = VMLogicBuilder::default();
    // The mock cannot decode the payload, so the entry and key counts are dialled
    // in here. Without them the per-entry and per-key terms are pinned nowhere.
    logic_builder.ext.universal_state_init_entries = 2;
    logic_builder.ext.universal_state_init_keys = 1;
    let mut logic = logic_builder.build();

    // The receiver is not the account this state init identifies. The VM does not
    // check that; validating the receipt it creates does.
    let receiver = "rick.test";
    let index = promise_batch_create(&mut logic, &receiver).expect("should create a promise");

    let state_init = logic.internal_mem_write(&EMPTY_STATE_INIT);
    let amount = logic.internal_mem_write(&110u128.to_le_bytes());

    logic
        .promise_batch_action_universal_state_init(123, state_init.len, state_init.ptr, amount.ptr)
        .expect_err("shouldn't accept a non-existent promise index");
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    logic
        .promise_batch_action_universal_state_init(
            non_receipt,
            state_init.len,
            state_init.ptr,
            amount.ptr,
        )
        .expect_err("shouldn't accept a joint promise index");

    reset_costs_counter();

    logic
        .promise_batch_action_universal_state_init(
            index,
            state_init.len,
            state_init.ptr,
            amount.ptr,
        )
        .expect("should append a universal state init action");

    assert_costs(map! {
      ExtCosts::base: 1,
      ExtCosts::read_memory_base: 2,
      ExtCosts::read_memory_byte: state_init.len + amount.len,
    });

    let profile = logic.gas_counter().profile_data();
    // action_universal_state_init
    //    send 0.50 Tgas
    //    exec 7.43 Tgas
    assert_eq!(
        profile.actions_profile[ActionCosts::universal_state_init_base].as_gigagas(),
        500,
        "unexpected action gas usage {profile:?}"
    );
    // action_universal_state_init_per_byte, over the payload's own length
    //    send 0.000_078 per byte
    //    exec 0.000_074 per byte
    assert_eq!(
        profile.actions_profile[ActionCosts::universal_state_init_byte].as_gas(),
        78_000_000 * EMPTY_STATE_INIT.len() as u64,
        "unexpected action gas usage {profile:?}"
    );
    // action_add_full_access_key, one per installed key
    //    send 0.101_765_125 Tgas
    //    exec 0.101_765_125 Tgas
    assert_eq!(
        profile.actions_profile[ActionCosts::add_full_access_key].as_gas(),
        101_765_125_000,
        "unexpected action gas usage {profile:?}"
    );
    // action_universal_state_init_per_entry, one send fee per entry (two here)
    //    send 3.1 Ggas
    //    exec 200 Ggas, which shows up in `used_gas` below
    assert_eq!(
        profile.actions_profile[ActionCosts::universal_state_init_entry].as_gas(),
        2 * 3_100_000_000,
        "unexpected action gas usage {profile:?}"
    );
    // Pins the exec halves too, including the two per-entry terms the burnt
    // profile cannot show. The action terms account for
    //   base  7.930 Tgas + byte 1.52 Ggas + entry 406.2 Ggas + key 203.53 Ggas
    //   = 8_541_250_250_000
    // and the remaining ~246 Ggas is the ext costs of getting here.
    assert_eq!(logic.used_gas().unwrap(), 8_787_442_525_081, "{profile:?}");

    assert_eq!(
        logic_builder.ext.action_log,
        &[
            MockAction::CreateReceipt {
                receipt_indices: vec![],
                receiver_id: "rick.test".parse().unwrap(),
            },
            MockAction::UniversalStateInit {
                receipt_index: 0,
                state_init: EMPTY_STATE_INIT.to_vec(),
                amount: Balance::from_yoctonear(110),
            },
        ]
    );
}

/// The payload's own length is paid for before the host is handed the payload, so
/// a call that cannot afford the per-byte fee never reaches the decode. Charging
/// the other way round would leave the decode bounded only by the much cheaper
/// cost of reading the bytes in.
#[test]
fn test_promise_batch_action_universal_state_init_pays_before_decoding() {
    let gas_limit = 10u64.pow(13);
    let mut logic_builder = VMLogicBuilder::default();
    logic_builder.config.limit_config.max_gas_burnt = Gas::from_gas(gas_limit);
    logic_builder.context.prepaid_gas = Gas::from_gas(gas_limit);
    // Priced so that the payload's ten bytes alone exhaust the whole limit.
    let per_byte = gas_limit / EMPTY_STATE_INIT.len() as u64 + 1;
    logic_builder.fees_config.action_fees[ActionCosts::universal_state_init_byte] =
        Fee::new(per_byte, per_byte, 1);
    let mut logic = logic_builder.build();

    let index = promise_batch_create(&mut logic, &"rick.test").expect("should create a promise");
    let state_init = logic.internal_mem_write(&EMPTY_STATE_INIT);
    let amount = logic.internal_mem_write(&0u128.to_le_bytes());

    logic
        .promise_batch_action_universal_state_init(
            index,
            state_init.len,
            state_init.ptr,
            amount.ptr,
        )
        .expect_err("the per-byte fee should exhaust the gas");

    assert_eq!(
        logic_builder.ext.action_log,
        &[MockAction::CreateReceipt {
            receipt_indices: vec![],
            receiver_id: "rick.test".parse().unwrap(),
        }],
        "the state init must not reach the host before its bytes are paid for"
    );
    assert_eq!(
        logic_builder.ext.state_init_send_counts_calls.get(),
        0,
        "the host must not be asked to decode before the bytes are paid for"
    );
}

/// The host asks for the counts in the mode its protocol version calls for, so the
/// charge for a payload that is not canonical changes only when the feature does.
#[test]
fn test_promise_batch_action_universal_state_init_asks_for_the_configured_mode() {
    for (canonical, expected_mode) in [(false, DecodeMode::Lenient), (true, DecodeMode::Strict)] {
        let mut logic_builder = VMLogicBuilder::default();
        logic_builder.config.canonical_universal_state_init = canonical;
        let mut logic = logic_builder.build();

        let index =
            promise_batch_create(&mut logic, &"rick.test").expect("should create a promise");
        let state_init = logic.internal_mem_write(&EMPTY_STATE_INIT);
        let amount = logic.internal_mem_write(&0u128.to_le_bytes());
        logic
            .promise_batch_action_universal_state_init(
                index,
                state_init.len,
                state_init.ptr,
                amount.ptr,
            )
            .expect("should attach the action");

        assert_eq!(
            logic_builder.ext.state_init_send_counts_mode.get(),
            Some(expected_mode),
            "canonical_universal_state_init: {canonical}"
        );
    }
}

#[test]
fn test_promise_batch_action_universal_state_init_prohibited_in_view() {
    let mut logic_builder = VMLogicBuilder::view();
    let mut logic = logic_builder.build();

    let state_init = logic.internal_mem_write(&EMPTY_STATE_INIT);
    let amount = logic.internal_mem_write(&0u128.to_le_bytes());

    assert_eq!(
        logic
            .promise_batch_action_universal_state_init(
                0,
                state_init.len,
                state_init.ptr,
                amount.ptr
            )
            .unwrap_err(),
        HostError::ProhibitedInView {
            method_name: "promise_batch_action_universal_state_init".to_string()
        }
        .into()
    );
}

#[test]
fn test_promise_batch_action_state_init() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();

    // Note: Sending to an invalid receiver here, "rick.test" is not a
    // deterministic account id. On the VM level, that won't be caught. But the
    // outgoing receipt will fail validation. Tests for that case are in
    // `runtime/runtime/src/verifier.rs`.
    let receiver = "rick.test";
    let index = promise_batch_create(&mut logic, &receiver).expect("should create a promise");

    // check setup costs are as expected and reset the counter (reset happens inside `assert_costs`)
    assert_costs(map! {
      ExtCosts::base: 1,
      ExtCosts::read_memory_base: 1,
      ExtCosts::read_memory_byte: receiver.len() as u64,
      ExtCosts::utf8_decoding_base: 1,
      ExtCosts::utf8_decoding_byte: receiver.len() as u64,
    });

    let account_id = logic.internal_mem_write(b"global.near");
    let key = logic.internal_mem_write(b"key");
    let value = logic.internal_mem_write(b"value");
    let amount = logic.internal_mem_write(&110u128.to_le_bytes());
    let key2_register = 0;
    let value2_register = 1;
    let key2 = b"key2";
    logic.wrapped_internal_write_register(key2_register, key2).unwrap();
    let value2 = b"value2";
    logic.wrapped_internal_write_register(value2_register, value2).unwrap();
    reset_costs_counter();

    let action_index = logic
        .promise_batch_action_state_init_by_account_id(
            index,
            account_id.len,
            account_id.ptr,
            amount.ptr,
        )
        .expect("should successfully add state init action");

    assert_costs(map! {
      ExtCosts::base: 1,
      ExtCosts::read_memory_base: 2,
      ExtCosts::read_memory_byte: account_id.len + amount.len,
      ExtCosts::utf8_decoding_base: 1,
      ExtCosts::utf8_decoding_byte: account_id.len,
    });

    logic
        .set_state_init_data_entry(index, action_index, key.len, key.ptr, value.len, value.ptr)
        .expect("should successfully add data to state init action");

    assert_costs(map! {
      ExtCosts::base: 1,
      ExtCosts::read_memory_base: 2,
      ExtCosts::read_memory_byte: key.len + value.len,
    });

    // also set by register
    logic
        .set_state_init_data_entry(
            index,
            action_index,
            u64::MAX,
            key2_register,
            u64::MAX,
            value2_register,
        )
        .expect("should successfully add data to state init action");

    assert_costs(map! {
      ExtCosts::base: 1,
      ExtCosts::read_register_base: 2,
      ExtCosts::read_register_byte: (key2.len() + value2.len()) as u64,
    });

    let profile = logic.gas_counter().profile_data();
    assert_eq!(logic.used_gas().unwrap(), 8_586_074_959_513, "unexpected gas usage {profile:?}");

    // Check that all send costs have been charged as expected

    // action_deterministic_state_init
    //    send 3.85 Tgas
    //    exec 4.00 Tgas
    assert_eq!(
        profile.actions_profile[ActionCosts::deterministic_state_init_base].as_gigagas(),
        3850,
        "unexpected action gas usage {profile:?}"
    );
    // action_deterministic_state_init_per_entry
    //    exec 0.20 Tgas
    assert_eq!(
        profile.actions_profile[ActionCosts::deterministic_state_init_entry].as_gigagas(),
        0,
        "unexpected action gas usage {profile:?}"
    );
    // action_deterministic_state_init_per_byte
    //    send 0.000_072 per byte
    //    exec 0.000_070 per byte
    assert_eq!(
        profile.actions_profile[ActionCosts::deterministic_state_init_byte].as_gas(),
        1_296_000_000,
        "unexpected action gas usage {profile:?}"
    );
    // action_receipt_creation
    //    send 0.108 Tgas
    //    exec 0.108 Tgas
    assert_eq!(
        profile.actions_profile[ActionCosts::new_action_receipt].as_gigagas(),
        108,
        "unexpected action gas usage {profile:?}"
    );

    assert_eq!(
        logic_builder.ext.action_log,
        &[
            MockAction::CreateReceipt {
                receipt_indices: vec![],
                receiver_id: "rick.test".parse().unwrap(),
            },
            MockAction::DeterministicStateInit {
                receipt_index: 0,
                state_init: DeterministicAccountStateInit::V1(DeterministicAccountStateInitV1 {
                    code:
                        near_primitives_core::global_contract::GlobalContractIdentifier::AccountId(
                            "global.near".parse().unwrap(),
                        ),
                    data: [
                        (b"key".to_vec(), b"value".to_vec()),
                        (b"key2".to_vec(), b"value2".to_vec()),
                    ]
                    .into(),
                }),
                amount: Balance::from_yoctonear(110),
            },
        ]
    );
}

#[test]
fn test_promise_batch_action_add_gas_key_with_full_access() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let key = borsh::to_vec(&test_public_key()).unwrap();
    let num_nonces = 4u64;

    promise_batch_action_add_gas_key_with_full_access(&mut logic, 123, &key, num_nonces)
        .expect_err("shouldn't accept non-existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    promise_batch_action_add_gas_key_with_full_access(&mut logic, non_receipt, &key, num_nonces)
        .expect_err("shouldn't accept non-receipt promise index");

    promise_batch_action_add_gas_key_with_full_access(&mut logic, index, &key, num_nonces)
        .expect("should add gas key");
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::AddGasKeyWithFullAccess {
            receipt_index: 0,
            public_key: test_public_key(),
            num_nonces: 4,
        }]
    );
}

#[test]
fn test_promise_batch_action_add_gas_key_with_function_call() {
    let mut logic_builder = VMLogicBuilder::default();
    let mut logic = logic_builder.build();
    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");
    let index_ptr = logic.internal_mem_write(&index.to_le_bytes()).ptr;
    let key = borsh::to_vec(&test_public_key()).unwrap();
    let num_nonces = 2u64;
    let allowance = 999u128;
    let receiver_id = b"sam";
    let method_names = b"foo,bar";

    promise_batch_action_add_gas_key_with_function_call(
        &mut logic,
        123,
        &key,
        num_nonces,
        allowance,
        receiver_id,
        method_names,
    )
    .expect_err("shouldn't accept non-existent promise index");
    let non_receipt =
        logic.promise_and(index_ptr, 1u64).expect("should create a non-receipt promise");
    promise_batch_action_add_gas_key_with_function_call(
        &mut logic,
        non_receipt,
        &key,
        num_nonces,
        allowance,
        receiver_id,
        method_names,
    )
    .expect_err("shouldn't accept non-receipt promise index");

    promise_batch_action_add_gas_key_with_function_call(
        &mut logic,
        index,
        &key,
        num_nonces,
        allowance,
        receiver_id,
        method_names,
    )
    .expect("should add gas key");
    let actions = assert_promise_create_preamble(&logic_builder.ext.action_log, "rick.test");
    assert_eq!(
        actions,
        &[MockAction::AddGasKeyWithFunctionCall {
            receipt_index: 0,
            public_key: test_public_key(),
            num_nonces: 2,
            allowance: Some(Balance::from_yoctonear(999)),
            receiver_id: "sam".parse().unwrap(),
            method_names: vec![b"foo".to_vec(), b"bar".to_vec()],
        }]
    );
}

#[test]
fn test_one_yocto_on_promise_enabled() {
    let mut logic_builder = VMLogicBuilder::default();
    logic_builder.context.account_balance = Balance::ZERO;
    logic_builder.context.attached_deposit = Balance::ZERO;
    let mut logic = logic_builder.build();

    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    // 1 yoctoNEAR should succeed even with zero balance
    promise_batch_action_function_call_weight(&mut logic, index, 1, Gas::ZERO, 0)
        .expect("1 yoctoNEAR should succeed with feature enabled");

    // 2 yoctoNEAR should still fail
    promise_batch_action_function_call_weight(&mut logic, index, 2, Gas::ZERO, 0)
        .expect_err("2 yoctoNEAR should fail with zero balance");

    // Transfer with 1 yoctoNEAR should still fail (feature only applies to function calls)
    let num_1u128 = logic.internal_mem_write(&1u128.to_le_bytes());
    logic
        .promise_batch_action_transfer(index, num_1u128.ptr)
        .expect_err("transfer should still fail with zero balance");

    assert_eq!(
        logic.result_state().subsidized_amount,
        Balance::from_yoctonear(1),
        "subsidized_amount should track the skipped deduction"
    );
}

/// When the contract has non-zero balance, 1 yoctoNEAR is deducted normally.
#[test]
fn test_one_yocto_on_promise_deducts_with_nonzero_balance() {
    let mut logic_builder = VMLogicBuilder::default();
    logic_builder.context.account_balance = Balance::from_yoctonear(1);
    logic_builder.context.attached_deposit = Balance::ZERO;
    let mut logic = logic_builder.build();

    let index = promise_create(&mut logic, b"rick.test", 0, 0).expect("should create a promise");

    // Deducts the 1 yoctoNEAR from balance
    promise_batch_action_function_call_weight(&mut logic, index, 1, Gas::ZERO, 0)
        .expect("should succeed with sufficient balance");
    assert!(
        logic.result_state().current_account_balance.is_zero(),
        "balance should be zero after deduction"
    );
    assert_eq!(
        logic.result_state().subsidized_amount,
        Balance::ZERO,
        "the first call should not be subsidized"
    );

    // Balance is now zero, so the skip kicks in
    promise_batch_action_function_call_weight(&mut logic, index, 1, Gas::ZERO, 0)
        .expect("should succeed via zero-balance exemption");

    assert_eq!(
        logic.result_state().subsidized_amount,
        Balance::from_yoctonear(1),
        "subsidized balance should be tracked correctly"
    );
}
