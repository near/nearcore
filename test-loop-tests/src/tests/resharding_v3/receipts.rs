use super::{
    DEFAULT_EPOCH_LENGTH, GC_NUM_EPOCHS_TO_KEEP, INCREASED_EPOCH_LENGTH, NEW_BOUNDARY_ACCOUNT,
    TestReshardingParametersBuilder, get_base_shard_layout, test_resharding_v3_base,
};
use crate::utils::receipts::{
    ReceiptKind, check_receipts_presence_after_resharding_block,
    check_receipts_presence_at_resharding_block,
};
use crate::utils::resharding::{
    call_burn_gas_contract, call_promise_yield, call_promise_yield_with_id,
    delayed_receipts_repro_missing_trie_value, promise_yield_repro_missing_trie_value,
    send_large_cross_shard_receipts,
};
use near_primitives::action::{GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::{AccountId, Gas};

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_delayed_receipts_left_child() {
    let account: AccountId = "account4".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account.clone()],
            vec![account.clone()],
            Gas::from_teragas(275),
            DEFAULT_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account],
            ReceiptKind::Delayed,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_global_contract_by_hash() {
    let code_hash =
        CryptoHash::hash_bytes(&near_test_contracts::backwards_compatible_rs_contract());
    test_resharding_v3_global_contract_base(
        GlobalContractIdentifier::CodeHash(code_hash),
        GlobalContractDeployMode::CodeHash,
    );
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_global_contract_by_account_id() {
    test_resharding_v3_global_contract_base(
        GlobalContractIdentifier::AccountId("account4".parse().unwrap()),
        GlobalContractDeployMode::AccountId,
    );
}

fn test_resharding_v3_global_contract_base(
    identifier: GlobalContractIdentifier,
    deploy_mode: GlobalContractDeployMode,
) {
    let global_contract_deployer: AccountId = "account4".parse().unwrap();
    let caller_accounts = vec![
        "account0".parse().unwrap(),
        "account1".parse().unwrap(),
        "account3".parse().unwrap(),
        "account5".parse().unwrap(),
        "account7".parse().unwrap(),
    ];
    let global_contract_user: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_global_contract(global_contract_deployer, deploy_mode)
        .use_test_global_contract(global_contract_user.clone(), identifier)
        .add_loop_action(call_burn_gas_contract(
            caller_accounts,
            vec![global_contract_user.clone()],
            Gas::from_teragas(275),
            INCREASED_EPOCH_LENGTH,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![global_contract_user],
            ReceiptKind::Delayed,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_delayed_receipts_right_child() {
    let account: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account.clone()],
            vec![account.clone()],
            Gas::from_teragas(275),
            INCREASED_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account],
            ReceiptKind::Delayed,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_split_parent_buffered_receipts() {
    let receiver_account: AccountId = "account0".parse().unwrap();
    let account_in_parent: AccountId = "account4".parse().unwrap();
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(receiver_account.clone())
        .limit_outgoing_gas(true)
        .add_loop_action(call_burn_gas_contract(
            vec![account_in_left_child.clone(), account_in_right_child],
            vec![receiver_account],
            Gas::from_teragas(10),
            INCREASED_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_parent],
            ReceiptKind::Buffered,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child],
            ReceiptKind::Buffered,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_buffered_receipts_towards_splitted_shard() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let account_in_stable_shard: AccountId = "account1".parse().unwrap();

    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .limit_outgoing_gas(true)
        .add_loop_action(call_burn_gas_contract(
            vec![account_in_stable_shard.clone()],
            vec![account_in_left_child, account_in_right_child],
            Gas::from_teragas(10),
            DEFAULT_EPOCH_LENGTH,
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_stable_shard.clone()],
            ReceiptKind::Buffered,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_stable_shard],
            ReceiptKind::Buffered,
        ))
        .build();
    test_resharding_v3_base(params);
}

/// This test sends large (3MB) receipts from a stable shard to shard that will be split into two.
/// These large receipts are buffered and at the resharding boundary the stable shard's outgoing
/// buffer contains receipts to the shard that was split. Bandwidth requests to the child where the
/// receipts will be sent must include the receipts stored in outgoing buffer to the parent shard,
/// otherwise there will be no bandwidth grants to send them.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_large_receipts_towards_splitted_shard() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let account_in_stable_shard: AccountId = "account1".parse().unwrap();

    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .deploy_test_contract(account_in_stable_shard.clone())
        .add_loop_action(send_large_cross_shard_receipts(
            vec![account_in_stable_shard.clone()],
            vec![account_in_left_child, account_in_right_child],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_stable_shard.clone()],
            ReceiptKind::Buffered,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_stable_shard],
            ReceiptKind::Buffered,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_outgoing_receipts_towards_splitted_shard() {
    let receiver_account: AccountId = "account4".parse().unwrap();
    let account_1_in_stable_shard: AccountId = "account1".parse().unwrap();
    let account_2_in_stable_shard: AccountId = "account2".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(receiver_account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account_1_in_stable_shard, account_2_in_stable_shard],
            vec![receiver_account],
            Gas::from_teragas(5),
            DEFAULT_EPOCH_LENGTH,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_outgoing_receipts_from_splitted_shard() {
    let receiver_account: AccountId = "account0".parse().unwrap();
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(receiver_account.clone())
        .add_loop_action(call_burn_gas_contract(
            vec![account_in_left_child, account_in_right_child],
            vec![receiver_account],
            Gas::from_teragas(5),
            INCREASED_EPOCH_LENGTH,
        ))
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_yield_resume() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .add_loop_action(call_promise_yield(
            true,
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            ReceiptKind::PromiseYield,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child, account_in_right_child],
            ReceiptKind::PromiseYield,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_yield_resume_with_id() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        // yield_create_with_id / yield_resume_with_yield_id are only available in
        // the latest stable protocol, so we need the latest-protocol contract build.
        .deploy_latest_protocol_test_contract(true)
        .add_loop_action(call_promise_yield_with_id(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            ReceiptKind::PromiseYield,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child, account_in_right_child],
            ReceiptKind::PromiseYield,
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_yield_timeout() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .short_yield_timeout(true)
        .add_loop_action(call_promise_yield(
            false,
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
        ))
        .add_loop_action(check_receipts_presence_at_resharding_block(
            vec![account_in_left_child.clone(), account_in_right_child.clone()],
            ReceiptKind::PromiseYield,
        ))
        .add_loop_action(check_receipts_presence_after_resharding_block(
            vec![account_in_left_child, account_in_right_child],
            ReceiptKind::PromiseYield,
        ))
        .build();
    test_resharding_v3_base(params);
}

/// Check that adding a new promise yield after resharding in one child doesn't
/// leave the other child's promise yield indices with a dangling trie value.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_promise_yield_indices_gc_correctness() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let shard_layout_after_resharding =
        ShardLayout::derive_shard_layout(&base_shard_layout, NEW_BOUNDARY_ACCOUNT.parse().unwrap());
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .add_loop_action(promise_yield_repro_missing_trie_value(
            account_in_left_child,
            account_in_right_child,
            shard_layout_after_resharding,
            GC_NUM_EPOCHS_TO_KEEP,
            DEFAULT_EPOCH_LENGTH,
        ))
        .build();
    test_resharding_v3_base(params);
}

/// Check that accumulating new delayed receipts after resharding in one child doesn't
/// leave the other child's delayed receipts indices with a dangling trie value.
#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_delayed_receipts_gc_correctness() {
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let base_shard_layout = get_base_shard_layout();
    let shard_layout_after_resharding =
        ShardLayout::derive_shard_layout(&base_shard_layout, NEW_BOUNDARY_ACCOUNT.parse().unwrap());
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_left_child.clone())
        .deploy_test_contract(account_in_right_child.clone())
        .add_loop_action(delayed_receipts_repro_missing_trie_value(
            account_in_left_child,
            account_in_right_child,
            shard_layout_after_resharding,
            GC_NUM_EPOCHS_TO_KEEP,
            DEFAULT_EPOCH_LENGTH,
        ))
        .build();
    test_resharding_v3_base(params);
}
