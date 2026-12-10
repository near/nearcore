use super::{
    INCREASED_EPOCH_LENGTH, INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT, TestReshardingParametersBuilder,
    get_base_shard_layout, test_resharding_v3_base,
};
use crate::utils::resharding::{
    assert_after_resharding, execute_storage_operations, gas_key_signer_for_account,
};
use near_primitives::types::{AccountId, Nonce};

/// Executes storage operations at every block height.
/// In particular, checks that storage gas costs are computed correctly during
/// resharding. Caught a bug with invalid storage costs computed during flat
/// storage resharding.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_storage_operations() {
    let sender_account: AccountId = "account1".parse().unwrap();
    let account_in_parent: AccountId = "account4".parse().unwrap();
    let params = TestReshardingParametersBuilder::default()
        .deploy_test_contract(account_in_parent.clone())
        .add_loop_action(execute_storage_operations(sender_account, account_in_parent))
        .all_chunks_expected(true)
        .delay_flat_state_resharding(2)
        .epoch_length(13)
        .build();
    test_resharding_v3_base(params);
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_gas_key() {
    let left_account: AccountId = "account4".parse().unwrap();
    let right_account: AccountId = "account7".parse().unwrap();
    let left_nonces: Vec<Nonce> = vec![1, 2];
    let right_nonces: Vec<Nonce> = vec![3, 4];
    let num_blocks_after_resharding_to_check = 3;

    let params = TestReshardingParametersBuilder::default()
        .gas_key_account(&left_account, &left_nonces)
        .gas_key_account(&right_account, &right_nonces)
        .add_loop_action(assert_after_resharding(
            num_blocks_after_resharding_to_check,
            move |node| {
                let base_layout = get_base_shard_layout();
                let new_layout =
                    node.client().epoch_manager.get_shard_layout(&node.head().epoch_id).unwrap();
                assert_eq!(
                    base_layout.account_id_to_shard_id(&left_account),
                    base_layout.account_id_to_shard_id(&right_account),
                    "left/right accounts must share the pre-split parent shard",
                );
                assert_ne!(
                    new_layout.account_id_to_shard_id(&left_account),
                    new_layout.account_id_to_shard_id(&right_account),
                    "left/right accounts must land on different child shards after the split",
                );

                for (account, expected) in
                    [(&left_account, &left_nonces), (&right_account, &right_nonces)]
                {
                    let gas_key = gas_key_signer_for_account(account);
                    let nonces = node
                        .view_gas_key_nonces_query(account, &gas_key.public_key())
                        .unwrap_or_else(|err| {
                            panic!("gas-key row missing after resharding for {account}: {err:?}")
                        });
                    assert_eq!(
                        &nonces, expected,
                        "gas-key nonces for {account} changed across resharding",
                    );
                }
            },
        ))
        .build();
    test_resharding_v3_base(params);
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_load_memtrie() {
    let params =
        TestReshardingParametersBuilder::default().load_memtries_for_tracked_shards(false).build();
    test_resharding_v3_base(params);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_slower_post_processing_tasks() {
    // When there's a resharding task delay and single-shard tracking, the delay might be pushed out
    // even further because the resharding task might have to wait for the state snapshot to be made
    // before it can proceed, which might mean that flat storage won't be ready for the child shard for a whole epoch.
    // So we extend the epoch length a bit in this case.
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .delay_flat_state_resharding(2)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_shard_shuffling_slower_post_processing_tasks() {
    let params = TestReshardingParametersBuilder::default()
        .shuffle_shard_assignment_for_chunk_producers(true)
        .num_epochs_to_wait(INCREASED_TESTLOOP_NUM_EPOCHS_TO_WAIT)
        .delay_flat_state_resharding(2)
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build();
    test_resharding_v3_base(params);
}
