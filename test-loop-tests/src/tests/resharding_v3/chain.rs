use super::{
    INCREASED_EPOCH_LENGTH, TWO_RESHARDINGS_EPOCH_LENGTH, TestReshardingParametersBuilder,
    test_resharding_v3_base,
};
#[cfg(feature = "test_features")]
use crate::utils::resharding::fork_before_resharding_block;
use std::collections::HashMap;

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3() {
    test_resharding_v3_base(TestReshardingParametersBuilder::default().build());
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_two_independent_splits() {
    let second_resharding_boundary_account = "account2".parse().unwrap();
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .second_resharding_boundary_account(Some(second_resharding_boundary_account))
            // TODO(resharding) Adjust temporary account test to work with two reshardings.
            .disable_temporary_account_test(true)
            .epoch_length(TWO_RESHARDINGS_EPOCH_LENGTH)
            .build(),
    );
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_before() {
    let chunk_ranges_to_drop = HashMap::from([(1, -2..0)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_after() {
    let chunk_ranges_to_drop = HashMap::from([(2, 0..2)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .build(),
    );
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_before_and_after() {
    let chunk_ranges_to_drop = HashMap::from([(0, -2..2)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_drop_chunks_all() {
    let chunk_ranges_to_drop = HashMap::from([(0, -1..2), (1, -3..0), (2, 0..3), (3, 0..1)]);
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .chunk_ranges_to_drop(chunk_ranges_to_drop)
            .epoch_length(INCREASED_EPOCH_LENGTH)
            .build(),
    );
}

#[test]
#[cfg(feature = "test_features")]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_resharding_block_in_fork() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(1)
            .num_producers(1)
            .num_validators(0)
            .num_rpcs(0)
            .num_archivals(0)
            .add_loop_action(fork_before_resharding_block(false, 3))
            .build(),
    );
}

#[test]
// Scenario:
// Two double signed blocks B(height=15) and B'(height=15) processed in the order B -> B'.
// In this scenario the chain discards the resharding at B' and performs resharding at B.
#[cfg(feature = "test_features")]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_double_sign_resharding_block_first_fork() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(1)
            .num_producers(1)
            .num_validators(0)
            .num_rpcs(0)
            .num_archivals(0)
            .add_loop_action(fork_before_resharding_block(true, 1))
            .build(),
    );
}

#[test]
// Scenario:
// Two double signed blocks B(height=15) and B'(height=15) and a third block C(height=19)
// processed in the order B -> B' -> C.
// In this scenario the chain discards the reshardings at B and B' and performs resharding at C.
#[cfg(feature = "test_features")]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_double_sign_resharding_block_last_fork() {
    test_resharding_v3_base(
        TestReshardingParametersBuilder::default()
            .num_clients(1)
            .num_producers(1)
            .num_validators(0)
            .num_rpcs(0)
            .num_archivals(0)
            .add_loop_action(fork_before_resharding_block(true, 3))
            .build(),
    );
}
