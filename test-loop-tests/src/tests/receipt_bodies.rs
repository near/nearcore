use crate::setup::builder::{MIN_BLOCK_PROD_TIME, TestLoopBuilder};
use crate::utils::account::create_account_id;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_jsonrpc_primitives::types::receipts::{ReceiptReference, RpcReceiptRequest};
use near_jsonrpc_primitives::types::transactions::{RpcTransactionStatusRequest, TransactionInfo};
use near_o11y::testonly::init_test_logger;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::types::Balance;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives::views::{FinalExecutionOutcomeViewEnum, TxExecutionStatus};
use near_store::{DBCol, ShardUId};
use std::collections::HashSet;

#[test]
fn test_tx_status_lists_receipts_of_cross_shard_transfer() {
    init_test_logger();

    // Setup: two shards, with the sender and the receiver on different ones, and an RPC node that
    // tracks both.
    let sender = create_account_id("account0");
    let receiver = create_account_id("account9");
    let shard_layout = ShardLayout::multi_shard_custom(vec![create_account_id("account5")], 1);
    assert_ne!(
        shard_layout.account_id_to_shard_id(&sender),
        shard_layout.account_id_to_shard_id(&receiver)
    );
    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        .enable_rpc()
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(10))
        .build();

    // Apply: transfer between the shards and wait until it is executed.
    let tx = env.rpc_node().tx_send_money(&sender, &receiver, Balance::from_near(1));
    let tx_hash = tx.get_hash();
    env.rpc_runner().run_tx(tx, Duration::seconds(10));

    // Check: `tx_status` returns the body of every receipt the transfer led to, including the ones
    // each shard received from the other.
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(
            |client| {
                client.tx_status(RpcTransactionStatusRequest {
                    transaction_info: TransactionInfo::TransactionId {
                        tx_hash,
                        sender_account_id: sender,
                    },
                    wait_until: TxExecutionStatus::Final,
                })
            },
            Duration::seconds(10),
        )
        .unwrap();
    let Some(FinalExecutionOutcomeViewEnum::FinalExecutionOutcomeWithReceipt(outcome)) =
        response.final_execution_outcome
    else {
        panic!("tx_status returned no outcome with receipts");
    };
    let outcome_receipt_ids: HashSet<_> = outcome
        .final_outcome
        .receipts_outcome
        .iter()
        .map(|receipt_outcome| receipt_outcome.id)
        .collect();
    let receipt_ids: HashSet<_> =
        outcome.receipts.iter().map(|receipt| receipt.receipt_id).collect();
    assert_eq!(receipt_ids, outcome_receipt_ids);
}

#[test]
fn test_receipt_rpc_on_node_tracking_only_receiver_shard() {
    init_test_logger();

    // Setup: two shards, with the sender and the receiver on different ones, and an observer that
    // tracks only the receiver's shard.
    let sender = create_account_id("account0");
    let receiver = create_account_id("account9");
    let observer = create_account_id("observer");
    let shard_layout = ShardLayout::multi_shard_custom(vec![create_account_id("account5")], 1);
    let receiver_shard_uid = ShardUId::from_shard_id_and_layout(
        shard_layout.account_id_to_shard_id(&receiver),
        &shard_layout,
    );
    assert_ne!(shard_layout.account_id_to_shard_id(&sender), receiver_shard_uid.shard_id());
    let epoch_length = 5;
    let gc_num_epochs_to_keep = 3;
    let mut env = TestLoopBuilder::new()
        .shard_layout(shard_layout)
        .epoch_length(epoch_length)
        .gc_num_epochs_to_keep(gc_num_epochs_to_keep)
        .add_user_account(&sender, Balance::from_near(10))
        .add_user_account(&receiver, Balance::from_near(10))
        .add_non_validator_client(&observer)
        .config_modifier(move |config, client_index| {
            if client_index == 0 {
                config.tracked_shards_config = TrackedShardsConfig::AllShards;
            } else {
                config.tracked_shards_config =
                    TrackedShardsConfig::Shards(vec![receiver_shard_uid]);
                // Collect garbage every block, so the check below does not wait for it.
                config.gc.gc_step_period = Duration::milliseconds(MIN_BLOCK_PROD_TIME as i64);
            }
        })
        .build();

    // Apply: transfer from the sender's shard and run until the observer has applied the receipt
    // its shard received.
    let tx = env.validator().tx_send_money(&sender, &receiver, Balance::from_near(1));
    let tx_hash = env.validator().submit_tx(tx);
    env.validator_runner().run_until_outcome_available(tx_hash, Duration::seconds(10));
    let receipt_id = env.validator().tx_receipt_id(tx_hash);
    env.runner_for_account(&observer)
        .run_until_outcome_available(receipt_id, Duration::seconds(10));

    // Check: the observer returns the body of that receipt.
    let receipt = env
        .runner_for_account(&observer)
        .run_with_jsonrpc_client(
            |client| {
                client.EXPERIMENTAL_receipt(RpcReceiptRequest {
                    receipt_reference: ReceiptReference { receipt_id },
                })
            },
            Duration::seconds(5),
        )
        .unwrap()
        .receipt_view;
    assert_eq!(receipt.receipt_id, receipt_id);
    assert_eq!(receipt.receiver_id, receiver);
    env.runner_for_account(&observer).validate_store();

    // Check: once the block is garbage collected, the body is gone and the receipt refcounts still
    // match what the store references. Outside spice the node saves the body with the sender
    // shard's partial chunk, which it never collects (#15356).
    env.runner_for_account(&observer)
        .run_for_number_of_blocks(((gc_num_epochs_to_keep + 1) * epoch_length) as usize);
    if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
        let observer_store = env.node_for_account(&observer).store();
        assert!(observer_store.get(DBCol::Receipts, receipt_id.as_ref()).is_none());
    }
    env.runner_for_account(&observer).validate_store();
}
