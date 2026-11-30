use crate::setup::builder::TestLoopBuilder;
use crate::utils::rotating_validators_runner::RotatingValidatorsRunner;
use near_async::time::Duration;
use near_epoch_manager::EpochManagerAdapter;
use near_o11y::testonly::init_test_logger;
use near_primitives::types::{AccountId, Balance, EpochId, NumSeats};
use std::collections::BTreeSet;

fn block_producers(
    epoch_manager: &dyn EpochManagerAdapter,
    epoch_id: &EpochId,
) -> BTreeSet<AccountId> {
    epoch_manager
        .get_epoch_block_producers_ordered(epoch_id)
        .unwrap()
        .into_iter()
        .map(|producer| producer.take_account_id())
        .collect()
}

#[test]
fn test_epoch_switch_blocks_carry_approvals_of_both_epochs() {
    init_test_logger();

    // Setup: two pairs of validators take turns as block producers, one epoch each.
    let validators: Vec<Vec<AccountId>> = [["test1.1", "test1.2"], ["test2.1", "test2.2"]]
        .iter()
        .map(|set| set.iter().map(|account| account.parse().unwrap()).collect())
        .collect();
    let seats: NumSeats = 2;
    let stake = Balance::from_near(1);
    let mut runner = RotatingValidatorsRunner::new(stake, validators);

    let accounts = runner.all_validators_accounts();
    let epoch_length = 10;
    let num_epochs = 7;
    let genesis = TestLoopBuilder::new_genesis_builder()
        .epoch_length(epoch_length)
        .validators_spec(runner.genesis_validators_spec(seats, seats, seats))
        .add_user_accounts_simple(&accounts, stake.checked_add(Balance::from_near(1)).unwrap())
        .build();
    let mut env = TestLoopBuilder::new()
        .genesis(genesis)
        .clients(accounts)
        // Keep every block so the whole chain can be checked at the end.
        .gc_num_epochs_to_keep(num_epochs + 1)
        .build();

    // Apply: run while the runner rotates the validators every epoch.
    let target_height = num_epochs * epoch_length;
    let client_handle = env.node_datas[0].client_sender.actor_handle();
    runner.run_until(
        &mut env,
        |data| data.get(&client_handle).client.chain.head().unwrap().height > target_height,
        Duration::seconds(10 * target_height as i64),
    );

    // Check: walk the chain from the head back to genesis.
    let client = env.node(0).client();
    let chain = &client.chain;
    let epoch_manager = client.epoch_manager.as_ref();
    let mut block = chain.get_block(&chain.head().unwrap().last_block_hash).unwrap();
    // Whether the block after `block` is the last block of its epoch.
    let mut next_is_last_in_epoch = false;
    let mut num_rotations = 0;
    while !block.header().is_genesis() {
        let header = block.header();
        let prev = chain.get_block(header.prev_hash()).unwrap();
        // No height is skipped.
        assert_eq!(prev.header().height() + 1, header.height());

        let is_last_in_epoch = epoch_manager.is_next_block_epoch_start(header.hash()).unwrap();
        let current_producers = block_producers(epoch_manager, header.epoch_id());
        let next_producers = block_producers(epoch_manager, header.next_epoch_id());

        let approvers =
            epoch_manager.get_epoch_block_approvers_ordered(header.prev_hash()).unwrap();
        assert_eq!(approvers.len(), header.approvals().len());
        let signers: BTreeSet<AccountId> = approvers
            .into_iter()
            .zip(header.approvals())
            .filter(|(_, approval)| approval.is_some())
            .map(|(approver, _)| approver.account_id)
            .collect();

        // The last two blocks of an epoch carry approvals from the block
        // producers of this epoch and of the next one. Every other block
        // carries approvals from this epoch's block producers only.
        let expected_signers = if is_last_in_epoch || next_is_last_in_epoch {
            current_producers.union(&next_producers).cloned().collect()
        } else {
            current_producers.clone()
        };
        assert_eq!(signers, expected_signers, "approvals at height {}", header.height());

        if is_last_in_epoch && current_producers.is_disjoint(&next_producers) {
            num_rotations += 1;
        }
        next_is_last_in_epoch = is_last_in_epoch;
        block = prev;
    }
    // The block producers changed at almost every epoch switch.
    assert!(num_rotations >= num_epochs - 2, "only {num_rotations} rotations");
}
