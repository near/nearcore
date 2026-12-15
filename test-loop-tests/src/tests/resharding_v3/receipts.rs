use super::{
    ChainStateDebugPrint, DEFAULT_EPOCH_LENGTH, GC_NUM_EPOCHS_TO_KEEP, GLOBAL_CONTRACT_DEPLOY_WAIT,
    INCREASED_EPOCH_LENGTH, InitialShardChecks, NEW_BOUNDARY_ACCOUNT, ReshardingTest,
    TestReshardingParametersBuilder, TrieSanityChecks, account_in_right_child,
    get_base_shard_layout,
};
use crate::utils::node::TestLoopNode;
use crate::utils::resharding::{
    AccountDeletedAfterSplit, BurnGasTraffic, IndicesTrieNodeReadableCheck,
    OutgoingReceiptBufferCheck,
};
use crate::utils::sharding::get_memtrie_for_shard;
use assert_matches::assert_matches;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as STANDARD_BASE64;
use near_chain::ChainStoreAccess;
use near_chain::types::Tip;
use near_client::Client;
use near_crypto::Signer;
use near_epoch_manager::shard_assignment::account_id_to_shard_id;
use near_o11y::testonly::init_test_logger;
use near_primitives::action::{GlobalContractDeployMode, GlobalContractIdentifier};
use near_primitives::hash::CryptoHash;
use near_primitives::receipt::{
    BufferedReceiptIndices, DelayedReceiptIndices, PromiseYieldIndices,
};
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::create_user_test_signer;
use near_primitives::transaction::SignedTransaction;
use near_primitives::trie_key::TrieKey;
use near_primitives::types::{AccountId, Balance, Gas, Nonce};
use near_primitives::views::FinalExecutionStatus;
use near_store::ShardUId;

enum ReceiptKind {
    Delayed,
    Buffered,
    PromiseYield,
}

/// Asserts that the shards of `accounts` have a non empty set of receipts of type `kind` at the
/// node's head.
fn assert_receipts_present(node: &TestLoopNode<'_>, accounts: &[&AccountId], kind: ReceiptKind) {
    let tip = node.head();
    for account in accounts {
        check_receipts_at_block(node.client(), account, &kind, &tip);
    }
}

/// Asserts the presence of any receipt of type `kind` at the provided chain `tip`.
fn check_receipts_at_block(client: &Client, account: &AccountId, kind: &ReceiptKind, tip: &Tip) {
    let epoch_manager = &client.epoch_manager;
    let shard_layout = epoch_manager.get_shard_layout(&tip.epoch_id).unwrap();
    let shard_id = account_id_to_shard_id(epoch_manager.as_ref(), &account, &tip.epoch_id).unwrap();
    let shard_uid = &ShardUId::from_shard_id_and_layout(shard_id, &shard_layout);
    let congestion_info = &client
        .chain
        .chain_store()
        .get_chunk_extra(&tip.last_block_hash, shard_uid)
        .unwrap()
        .congestion_info();

    let num_shards = shard_layout.shard_ids().count();
    let has_delayed = congestion_info.delayed_receipts_gas() != 0;
    let has_buffered = congestion_info.buffered_receipts_gas() != 0;
    tracing::info!(target: "test", height=tip.height, num_shards, %shard_id, has_delayed, has_buffered, "checking receipts");
    match kind {
        ReceiptKind::Delayed => {
            assert!(has_delayed);
            check_delayed_receipts_exist_in_memtrie(client, &shard_uid, &tip.prev_block_hash);
        }
        ReceiptKind::Buffered => {
            assert!(has_buffered);
            check_buffered_receipts_exist_in_memtrie(client, &shard_uid, &tip.prev_block_hash);
        }
        ReceiptKind::PromiseYield => {
            check_promise_yield_receipts_exist_in_memtrie(client, &shard_uid, &tip.prev_block_hash)
        }
    }
}

/// Asserts that a non zero amount of delayed receipts exist in MemTrie for the given shard.
fn check_delayed_receipts_exist_in_memtrie(
    client: &Client,
    shard_uid: &ShardUId,
    prev_block_hash: &CryptoHash,
) {
    let memtrie = get_memtrie_for_shard(client, shard_uid, prev_block_hash);
    let indices: DelayedReceiptIndices =
        near_store::get(&memtrie, &TrieKey::DelayedReceiptIndices).unwrap().unwrap();
    assert_ne!(indices.len(), 0);
}

/// Asserts that a non zero amount of buffered receipts exist in MemTrie for the given shard.
fn check_buffered_receipts_exist_in_memtrie(
    client: &Client,
    shard_uid: &ShardUId,
    prev_block_hash: &CryptoHash,
) {
    let memtrie = get_memtrie_for_shard(client, shard_uid, prev_block_hash);
    let indices: BufferedReceiptIndices =
        near_store::get(&memtrie, &TrieKey::BufferedReceiptIndices).unwrap().unwrap();
    // There should be at least one buffered receipt going to some other shard. It's not very precise but good enough.
    assert_ne!(indices.shard_buffers.values().fold(0, |acc, buffer| acc + buffer.len()), 0);
}

/// Asserts that a non zero amount of promise yield receipts exist in MemTrie for the given shard.
fn check_promise_yield_receipts_exist_in_memtrie(
    client: &Client,
    shard_uid: &ShardUId,
    prev_block_hash: &CryptoHash,
) {
    let memtrie = get_memtrie_for_shard(client, shard_uid, prev_block_hash);
    let indices: PromiseYieldIndices =
        near_store::get(&memtrie, &TrieKey::PromiseYieldIndices).unwrap().unwrap();
    assert_ne!(indices.len(), 0);
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_delayed_receipts_left_child() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let account: AccountId = "account4".parse().unwrap();
    let burn_gas_traffic =
        BurnGasTraffic::new(vec![account.clone()], vec![account.clone()], Gas::from_teragas(275));

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&account),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &[&account], ReceiptKind::Delayed);

    // Wait long enough for the transactions from the past epoch to be settled.
    let tx_check_height = resharding_height + DEFAULT_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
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
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let global_contract_deployer: AccountId = "account4".parse().unwrap();
    let caller_accounts: Vec<AccountId> =
        ["account0", "account1", "account3", "account5", "account7"]
            .iter()
            .map(|account| account.parse().unwrap())
            .collect();
    let global_contract_user: AccountId = "account6".parse().unwrap();
    let burn_gas_traffic = BurnGasTraffic::new(
        caller_accounts,
        vec![global_contract_user.clone()],
        Gas::from_teragas(275),
    );

    let mut test = TestReshardingParametersBuilder::default()
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build_test();

    // The global contract has to be deployed before the account that uses it sends its first call.
    test.wait_for_setup_transactions_for(
        &[test.submit_deploy_global_contract(&global_contract_deployer, deploy_mode)],
        GLOBAL_CONTRACT_DEPLOY_WAIT,
    );
    test.wait_for_setup_transactions(&[
        test.submit_use_global_contract(&global_contract_user, identifier),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &[&global_contract_user], ReceiptKind::Delayed);

    let tx_check_height = resharding_height + INCREASED_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_delayed_receipts_right_child() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let account: AccountId = "account6".parse().unwrap();
    let burn_gas_traffic =
        BurnGasTraffic::new(vec![account.clone()], vec![account.clone()], Gas::from_teragas(275));

    let mut test = TestReshardingParametersBuilder::default()
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&account),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &[&account], ReceiptKind::Delayed);

    // Wait long enough for the transactions from the past epoch to be settled.
    let tx_check_height = resharding_height + INCREASED_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_split_parent_buffered_receipts() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let receiver_account: AccountId = "account0".parse().unwrap();
    let account_in_parent: AccountId = "account4".parse().unwrap();
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let burn_gas_traffic = BurnGasTraffic::new(
        vec![account_in_left_child.clone(), account_in_right_child],
        vec![receiver_account.clone()],
        Gas::from_teragas(10),
    );

    let mut test = TestReshardingParametersBuilder::default()
        .limit_outgoing_gas(true)
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&receiver_account),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &[&account_in_parent], ReceiptKind::Buffered);
    test.run_until_first_block_after_resharding();
    assert_receipts_present(&test.request_node(), &[&account_in_left_child], ReceiptKind::Buffered);

    let tx_check_height = resharding_height + INCREASED_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_buffered_receipts_towards_splitted_shard() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let account_in_stable_shard: AccountId = "account1".parse().unwrap();
    let burn_gas_traffic = BurnGasTraffic::new(
        vec![account_in_stable_shard.clone()],
        vec![account_in_left_child.clone(), account_in_right_child.clone()],
        Gas::from_teragas(10),
    );

    let mut test = TestReshardingParametersBuilder::default().limit_outgoing_gas(true).build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&account_in_left_child),
        test.submit_deploy_test_contract(&account_in_right_child),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(
        &test.request_node(),
        &[&account_in_stable_shard],
        ReceiptKind::Buffered,
    );
    test.run_until_first_block_after_resharding();
    assert_receipts_present(
        &test.request_node(),
        &[&account_in_stable_shard],
        ReceiptKind::Buffered,
    );

    let tx_check_height = resharding_height + DEFAULT_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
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
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let contract_in_left_child: AccountId = "account4".parse().unwrap();
    let contract_in_right_child: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let contract_in_stable_shard: AccountId = "account1".parse().unwrap();
    let receipt_size = 3_000_000;
    let num_heights_sending_receipts = 3;

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&contract_in_left_child),
        test.submit_deploy_test_contract(&contract_in_right_child),
        test.submit_deploy_test_contract(&contract_in_stable_shard),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(OutgoingReceiptBufferCheck::new());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let request_node_index = test.request_node_index();
    let mut calls = ContractCalls::new();
    let num_blocks_before_epoch_end_to_send = 5;
    test.run_until_blocks_before_resharding_epoch_ends(num_blocks_before_epoch_end_to_send);
    let first_height_sending_receipts =
        test.height_blocks_before_resharding_epoch_ends(num_blocks_before_epoch_end_to_send);
    let mut txs = Vec::new();
    for height_offset in 0..num_heights_sending_receipts {
        test.run_until_node_height_exactly(
            request_node_index,
            first_height_sending_receipts + height_offset,
        );
        for receiver_id in [&contract_in_left_child, &contract_in_right_child] {
            txs.push(calls.submit_large_receipt(
                &test,
                &contract_in_stable_shard,
                receiver_id,
                receipt_size,
            ));
        }
    }

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(
        &test.request_node(),
        &[&contract_in_stable_shard],
        ReceiptKind::Buffered,
    );

    test.run_until_first_block_after_resharding();
    assert_receipts_present(
        &test.request_node(),
        &[&contract_in_stable_shard],
        ReceiptKind::Buffered,
    );

    test.run_until_node_height(request_node_index, resharding_height + 3);
    test.run_until_final_outcomes_succeeded(&txs);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_outgoing_receipts_towards_splitted_shard() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let receiver_account: AccountId = "account4".parse().unwrap();
    let account_1_in_stable_shard: AccountId = "account1".parse().unwrap();
    let account_2_in_stable_shard: AccountId = "account2".parse().unwrap();
    let burn_gas_traffic = BurnGasTraffic::new(
        vec![account_1_in_stable_shard, account_2_in_stable_shard],
        vec![receiver_account.clone()],
        Gas::from_teragas(5),
    );

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&receiver_account),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    let tx_check_height = resharding_height + DEFAULT_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_outgoing_receipts_from_splitted_shard() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let receiver_account: AccountId = "account0".parse().unwrap();
    let account_in_left_child: AccountId = "account4".parse().unwrap();
    let account_in_right_child: AccountId = "account6".parse().unwrap();
    let burn_gas_traffic = BurnGasTraffic::new(
        vec![account_in_left_child, account_in_right_child],
        vec![receiver_account.clone()],
        Gas::from_teragas(5),
    );

    let mut test = TestReshardingParametersBuilder::default()
        .epoch_length(INCREASED_EPOCH_LENGTH)
        .build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&receiver_account),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(burn_gas_traffic.block_action());
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let resharding_height = test.run_until_resharding_block();
    let tx_check_height = resharding_height + INCREASED_EPOCH_LENGTH;
    test.run_until_node_height(test.request_node_index(), tx_check_height);
    test.run_until_txs_succeeded(&burn_gas_traffic.submitted_txs());

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

/// Payload of the yield calls that pass one.
const YIELD_PAYLOAD: [u8; 3] = [6, 6, 6];

/// Yield ids of the contracts of the left and the right child, so that the create call and the
/// resume call of a contract agree on it.
const YIELD_ID_IN_LEFT_CHILD: [u8; 32] = [1; 32];

const YIELD_ID_IN_RIGHT_CHILD: [u8; 32] = [2; 32];

/// Contract calls that a test body submits. All calls share the nonce counter, which starts above
/// the nonces the setup transactions use.
struct ContractCalls {
    next_nonce: Nonce,
}

impl ContractCalls {
    fn new() -> Self {
        Self { next_nonce: 103 }
    }

    fn submit_yield_create(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        contract_id: &AccountId,
    ) -> CryptoHash {
        self.submit_call(
            test,
            signer_id,
            contract_id,
            "call_yield_create_return_promise",
            Vec::new(),
            Balance::ZERO,
            Gas::from_teragas(300),
        )
    }

    fn submit_yield_resume(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        contract_id: &AccountId,
    ) -> CryptoHash {
        self.submit_call(
            test,
            signer_id,
            contract_id,
            "call_yield_resume_read_data_id_from_storage",
            Vec::new(),
            Balance::from_yoctonear(1),
            Gas::from_teragas(300),
        )
    }

    fn submit_yield_create_with_id(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        contract_id: &AccountId,
        yield_id: [u8; 32],
    ) -> CryptoHash {
        let args = serde_json::to_vec(&serde_json::json!([{
            "yield_create_with_id": {
                "method_name": "check_promise_result_return_value",
                "arguments": encode_base64(&YIELD_PAYLOAD),
                "gas": 0,
                "gas_weight": 1,
                "yield_id": encode_base64(&yield_id),
            },
            "id": 0,
        }]))
        .unwrap();
        self.submit_call(
            test,
            signer_id,
            contract_id,
            "call_promise",
            args,
            Balance::ZERO,
            Gas::from_teragas(300),
        )
    }

    fn submit_yield_resume_with_id(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        contract_id: &AccountId,
        yield_id: [u8; 32],
    ) -> CryptoHash {
        let args = serde_json::to_vec(&serde_json::json!([{
            "yield_resume_with_yield_id": {
                "yield_id": encode_base64(&yield_id),
                "payload": encode_base64(&YIELD_PAYLOAD),
            },
            "id": 1,
        }]))
        .unwrap();
        self.submit_call(
            test,
            signer_id,
            contract_id,
            "call_promise",
            args,
            Balance::from_yoctonear(1),
            Gas::from_teragas(300),
        )
    }

    /// Submits `num_calls` calls that each burn `gas_to_burn`, to pile up delayed receipts.
    fn submit_burn_gas(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        contract_id: &AccountId,
        num_calls: usize,
        gas_to_burn: Gas,
    ) -> Vec<CryptoHash> {
        let args = gas_to_burn.as_gas().to_le_bytes().to_vec();
        let attached_gas = gas_to_burn.checked_add(Gas::from_teragas(10)).unwrap();
        (0..num_calls)
            .map(|_| {
                self.submit_call(
                    test,
                    signer_id,
                    contract_id,
                    "burn_gas_raw",
                    args.clone(),
                    Balance::from_yoctonear(1),
                    attached_gas,
                )
            })
            .collect()
    }

    /// The signer's contract sends a receipt of `total_args_size` bytes to `receiver_id`.
    fn submit_large_receipt(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        receiver_id: &AccountId,
        total_args_size: usize,
    ) -> CryptoHash {
        let args = format!(
            "{{\"account_id\": \"{receiver_id}\", \"method_name\": \"noop\", \"total_args_size\": {total_args_size}}}"
        );
        self.submit_call(
            test,
            signer_id,
            signer_id,
            "generate_large_receipt",
            args.into(),
            Balance::from_yoctonear(1),
            Gas::from_teragas(300),
        )
    }

    fn submit_call(
        &mut self,
        test: &ReshardingTest,
        signer_id: &AccountId,
        contract_id: &AccountId,
        method_name: &str,
        args: Vec<u8>,
        deposit: Balance,
        gas: Gas,
    ) -> CryptoHash {
        let node = test.request_node();
        let head = node.head();
        let signer: Signer = create_user_test_signer(signer_id).into();
        let tx = SignedTransaction::call(
            self.next_nonce,
            signer_id.clone(),
            contract_id.clone(),
            &signer,
            deposit,
            method_name.to_owned(),
            args,
            gas,
            head.last_block_hash,
        );
        self.next_nonce += 1;
        let tx_hash = node.submit_tx(tx);
        tx_hash
    }
}

fn assert_transactions_succeeded(node: &TestLoopNode<'_>, tx_hashes: &[CryptoHash]) {
    for tx_hash in tx_hashes {
        let outcome = node.client().chain.chain_store().get_partial_transaction_result(tx_hash);
        let status = outcome.as_ref().map(|outcome| outcome.status.clone());
        assert_matches!(status, Ok(FinalExecutionStatus::SuccessValue(_)));
    }
}

/// The chain keeps the outcome of a transaction only while its block is within the GC window, so
/// garbage collection is the expected reason the outcomes of these transactions are gone.
fn assert_transaction_outcomes_unavailable(node: &TestLoopNode<'_>, tx_hashes: &[CryptoHash]) {
    for tx_hash in tx_hashes {
        let outcome = node.client().chain.chain_store().get_partial_transaction_result(tx_hash);
        let status = outcome.as_ref().map(|outcome| outcome.status.clone());
        assert_matches!(status, Err(_));
    }
}

fn encode_base64(bytes: &[u8]) -> String {
    STANDARD_BASE64.encode(bytes)
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_yield_resume() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let contract_in_left_child: AccountId = "account4".parse().unwrap();
    let contract_in_right_child: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let contracts = [&contract_in_left_child, &contract_in_right_child];

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&contract_in_left_child),
        test.submit_deploy_test_contract(&contract_in_right_child),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let mut calls = ContractCalls::new();
    test.run_until_blocks_before_resharding_epoch_ends(5);
    let mut txs = vec![
        calls.submit_yield_create(&test, &contract_in_left_child, &contract_in_left_child),
        calls.submit_yield_create(&test, &contract_in_right_child, &contract_in_right_child),
    ];

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &contracts, ReceiptKind::PromiseYield);

    test.run_until_first_block_after_resharding();
    assert_receipts_present(&test.request_node(), &contracts, ReceiptKind::PromiseYield);

    // The first block of the new epoch is skipped, because the request node may see it before the
    // chunk producers do, which makes them reject the forwarded transaction as expired.
    test.run_until_node_height_exactly(test.request_node_index(), resharding_height + 2);
    txs.extend([
        calls.submit_yield_resume(&test, &contract_in_left_child, &contract_in_left_child),
        calls.submit_yield_resume(&test, &contract_in_right_child, &contract_in_right_child),
    ]);

    test.run_until_node_height(test.request_node_index(), resharding_height + 4);
    test.run_until_txs_succeeded(&txs);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_yield_resume_with_id() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let contract_in_left_child: AccountId = "account4".parse().unwrap();
    let contract_in_right_child: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let contracts = [&contract_in_left_child, &contract_in_right_child];

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_latest_protocol_test_contract(&contract_in_left_child),
        test.submit_deploy_latest_protocol_test_contract(&contract_in_right_child),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let mut calls = ContractCalls::new();
    test.run_until_blocks_before_resharding_epoch_ends(5);
    let mut txs = vec![
        calls.submit_yield_create_with_id(
            &test,
            &contract_in_left_child,
            &contract_in_left_child,
            YIELD_ID_IN_LEFT_CHILD,
        ),
        calls.submit_yield_create_with_id(
            &test,
            &contract_in_right_child,
            &contract_in_right_child,
            YIELD_ID_IN_RIGHT_CHILD,
        ),
    ];

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &contracts, ReceiptKind::PromiseYield);

    test.run_until_first_block_after_resharding();
    assert_receipts_present(&test.request_node(), &contracts, ReceiptKind::PromiseYield);

    test.run_until_node_height_exactly(test.request_node_index(), resharding_height + 2);
    txs.extend([
        calls.submit_yield_resume_with_id(
            &test,
            &contract_in_left_child,
            &contract_in_left_child,
            YIELD_ID_IN_LEFT_CHILD,
        ),
        calls.submit_yield_resume_with_id(
            &test,
            &contract_in_right_child,
            &contract_in_right_child,
            YIELD_ID_IN_RIGHT_CHILD,
        ),
    ]);

    test.run_until_node_height(test.request_node_index(), resharding_height + 4);
    test.run_until_txs_succeeded(&txs);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_yield_timeout() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let contract_in_left_child: AccountId = "account4".parse().unwrap();
    let contract_in_right_child: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let contracts = [&contract_in_left_child, &contract_in_right_child];

    let mut test =
        TestReshardingParametersBuilder::default().short_yield_timeout(true).build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&contract_in_left_child),
        test.submit_deploy_test_contract(&contract_in_right_child),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let mut calls = ContractCalls::new();
    test.run_until_blocks_before_resharding_epoch_ends(5);
    let txs = [
        calls.submit_yield_create(&test, &contract_in_left_child, &contract_in_left_child),
        calls.submit_yield_create(&test, &contract_in_right_child, &contract_in_right_child),
    ];

    let resharding_height = test.run_until_resharding_block();
    assert_receipts_present(&test.request_node(), &contracts, ReceiptKind::PromiseYield);

    test.run_until_first_block_after_resharding();
    assert_receipts_present(&test.request_node(), &contracts, ReceiptKind::PromiseYield);

    test.run_until_node_height(test.request_node_index(), resharding_height + 4);
    test.run_until_txs_succeeded(&txs);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

/// Check that adding a new promise yield after resharding in one child doesn't
/// leave the other child's promise yield indices with a dangling trie value.
#[test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_promise_yield_indices_gc_correctness() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let contract_in_left_child: AccountId = "account4".parse().unwrap();
    let contract_in_right_child: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let shard_layout_after_resharding = ShardLayout::derive_shard_layout(
        &get_base_shard_layout(),
        NEW_BOUNDARY_ACCOUNT.parse().unwrap(),
    );

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&contract_in_left_child),
        test.submit_deploy_test_contract(&contract_in_right_child),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(IndicesTrieNodeReadableCheck::<PromiseYieldIndices>::new(
        TrieKey::PromiseYieldIndices,
        &shard_layout_after_resharding,
        &contract_in_left_child,
        &contract_in_right_child,
    ));
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let request_node_index = test.request_node_index();
    let mut calls = ContractCalls::new();
    test.run_until_blocks_before_resharding_epoch_ends(5);
    let create_before_resharding =
        calls.submit_yield_create(&test, &contract_in_left_child, &contract_in_right_child);

    let resharding_height = test.run_until_resharding_block();
    test.run_until_node_height_exactly(request_node_index, resharding_height + 2);
    let create_after_resharding =
        calls.submit_yield_create(&test, &contract_in_left_child, &contract_in_right_child);

    // Height at which the epoch of the old shard layout is garbage collected.
    let gc_height = resharding_height + GC_NUM_EPOCHS_TO_KEEP * DEFAULT_EPOCH_LENGTH + 5;
    test.run_until_node_height_exactly(request_node_index, gc_height);
    let create_after_gc =
        calls.submit_yield_create(&test, &contract_in_right_child, &contract_in_left_child);

    // The promise yield receipt takes one more block when it goes to another shard.
    test.run_until_node_height_exactly(request_node_index, gc_height + 2);
    let resume_after_gc =
        calls.submit_yield_resume(&test, &contract_in_right_child, &contract_in_left_child);

    test.run_until_node_height_exactly(request_node_index, gc_height + 7);
    assert_transaction_outcomes_unavailable(
        &test.request_node(),
        &[create_before_resharding, create_after_resharding],
    );
    assert_transactions_succeeded(&test.request_node(), &[create_after_gc, resume_after_gc]);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}

/// Check that accumulating new delayed receipts after resharding in one child doesn't
/// leave the other child's delayed receipts indices with a dangling trie value.
#[test]
#[cfg_attr(not(feature = "test_features"), ignore)]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
fn slow_test_resharding_v3_delayed_receipts_gc_correctness() {
    init_test_logger();
    let initial_num_shards = get_base_shard_layout().num_shards();
    let expected_num_shards = initial_num_shards + 1;
    let trie_sanity_checks = TrieSanityChecks::new(expected_num_shards);
    let deleted_account = AccountDeletedAfterSplit::new(account_in_right_child());
    let contract_in_left_child: AccountId = "account4".parse().unwrap();
    let contract_in_right_child: AccountId = NEW_BOUNDARY_ACCOUNT.parse().unwrap();
    let shard_layout_after_resharding = ShardLayout::derive_shard_layout(
        &get_base_shard_layout(),
        NEW_BOUNDARY_ACCOUNT.parse().unwrap(),
    );
    let num_calls_per_height = 5;
    let gas_to_burn_per_call = Gas::from_teragas(275);

    let mut test = TestReshardingParametersBuilder::default().build_test();

    test.wait_for_setup_transactions(&[
        test.submit_deploy_test_contract(&contract_in_left_child),
        test.submit_deploy_test_contract(&contract_in_right_child),
        deleted_account.submit_create_transaction(&test.env, &test.request_node_account_id),
    ]);
    test.on_each_request_node_block(IndicesTrieNodeReadableCheck::<DelayedReceiptIndices>::new(
        TrieKey::DelayedReceiptIndices,
        &shard_layout_after_resharding,
        &contract_in_left_child,
        &contract_in_right_child,
    ));
    test.on_each_request_node_block(deleted_account.block_action());
    test.on_each_slowest_node_block(InitialShardChecks::new(initial_num_shards));
    test.on_each_slowest_node_block(ChainStateDebugPrint::new());
    test.on_each_slowest_node_block(trie_sanity_checks.block_action());
    test.on_each_slowest_node_block(test.split_tracking());
    test.on_each_slowest_node_block(test.parent_mapping_check());

    let request_node_index = test.request_node_index();
    let mut calls = ContractCalls::new();
    test.run_until_blocks_before_resharding_epoch_ends(5);
    let mut txs = calls.submit_burn_gas(
        &test,
        &contract_in_left_child,
        &contract_in_right_child,
        num_calls_per_height,
        gas_to_burn_per_call,
    );

    // The calls after the split lower the refcount of the delayed receipts indices node the two
    // children share.
    let resharding_height = test.run_until_resharding_block();
    test.run_until_node_height_exactly(request_node_index, resharding_height + 2);
    txs.extend(calls.submit_burn_gas(
        &test,
        &contract_in_left_child,
        &contract_in_right_child,
        num_calls_per_height,
        gas_to_burn_per_call,
    ));

    test.run_until_node_height_exactly(request_node_index, resharding_height + 10);
    assert_transactions_succeeded(&test.request_node(), &txs);

    let gc_height = resharding_height + GC_NUM_EPOCHS_TO_KEEP * DEFAULT_EPOCH_LENGTH + 10;
    test.run_until_node_height_exactly(request_node_index, gc_height);

    test.run_until_resharding_mapping_removed();

    trie_sanity_checks.assert_all_epochs_checked(&test.request_node());
    deleted_account.assert_deleted_and_state_garbage_collected();
}
