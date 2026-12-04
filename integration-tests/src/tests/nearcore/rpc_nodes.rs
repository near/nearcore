use crate::tests::nearcore::node_cluster::NodeCluster;
use crate::utils::genesis_helpers::genesis_block;
use futures::TryFutureExt;
use near_async::messaging::CanSendAsync;
use near_client::{GetBlock, GetValidatorInfo};
use near_crypto::InMemorySigner;
use near_jsonrpc::client::new_client;
use near_jsonrpc_primitives::types::transactions::{RpcTransactionStatusRequest, TransactionInfo};
use near_network::test_utils::wait_or_timeout;
use near_o11y::testonly::init_integration_logger;
use near_parameters::{RuntimeConfigStore, RuntimeConfigView};
use near_primitives::serialize::to_base64;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, BlockId, EpochId, EpochReference, Finality};
use near_primitives::version::PROTOCOL_VERSION;
use near_primitives::views::TxExecutionStatus;
use std::ops::ControlFlow;
use tokio::time::sleep;

#[tokio::test]
async fn test_get_validator_info_rpc() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(1)
        .set_num_validator_seats(1)
        .set_num_lightclients(0)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|_, rpc_addrs, clients| async move {
            wait_or_timeout(100, 40000, move || {
                let rpc_addrs_copy = rpc_addrs.clone();
                let view_client = clients[0].1.clone();
                async move {
                    let block_view = view_client.send_async(GetBlock::latest()).await.unwrap();
                    if let Err(err) = block_view {
                        println!("Failed to get the latest block: {:?}", err);
                        return ControlFlow::Continue(());
                    }
                    let block_view = block_view.unwrap();
                    if block_view.header.height > 1 {
                        let client = new_client(&format!("http://{}", rpc_addrs_copy[0]));
                        let block_hash = block_view.header.hash;
                        let invalid_res = client
                            .validators(Some(EpochReference::BlockId(BlockId::Hash(block_hash))))
                            .await;
                        assert!(invalid_res.is_err());
                        let res = client.validators(None).await.unwrap();
                        assert_eq!(res.current_validators.len(), 1);
                        assert!(res.current_validators.iter().any(|r| r.account_id == "near.0"));
                        return ControlFlow::Break(());
                    }
                    ControlFlow::Continue(())
                }
            })
            .await
            .unwrap();
        })
        .await;
}

#[tokio::test]
async fn test_protocol_config_rpc() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(1)
        .set_num_validator_seats(1)
        .set_num_lightclients(0)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|_, rpc_addrs, _| async move {
            let client = new_client(&format!("http://{}", rpc_addrs[0]));
            let config_response = client
                .EXPERIMENTAL_protocol_config(
                    near_jsonrpc_primitives::types::config::RpcProtocolConfigRequest {
                        block_reference: near_primitives::types::BlockReference::Finality(
                            Finality::None,
                        ),
                    },
                )
                .await
                .unwrap();

            let runtime_config_store = RuntimeConfigStore::new();
            let latest_runtime_config = runtime_config_store.get_config(PROTOCOL_VERSION);
            assert_eq!(
                serde_json::json!(config_response.config_view.runtime_config),
                serde_json::json!(RuntimeConfigView::from(latest_runtime_config.as_ref().clone()))
            );
        })
        .await;
}

#[tokio::test]
// TODO(spice-test): Assess if this test is relevant for spice and if yes fix it.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
async fn slow_test_tx_not_enough_balance_must_return_error() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(1)
        .set_num_validator_seats(2)
        .set_num_lightclients(0)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|genesis, rpc_addrs, clients| async move {
            let view_client = clients[0].1.clone();

            let genesis_hash = *genesis_block(&genesis).hash();
            let signer = InMemorySigner::test_signer(&"near.0".parse().unwrap());
            let transaction = SignedTransaction::send_money(
                1,
                "near.0".parse().unwrap(),
                "near.1".parse().unwrap(),
                &signer,
                Balance::from_near(1100000000),
                genesis_hash,
            );

            let client = new_client(&format!("http://{}", rpc_addrs[0]));
            let bytes = borsh::to_vec(&transaction).unwrap();

            loop {
                let res = view_client.send_async(GetBlock::latest()).await;
                if let Ok(Ok(block)) = res {
                    if block.header.height > 10 {
                        break;
                    }
                }
                sleep(std::time::Duration::from_millis(500)).await;
            }
            let res = client.broadcast_tx_commit(to_base64(&bytes)).await;
            match res {
                Ok(_) => panic!("Transaction must not succeed"),
                Err(err) => {
                    println!("testing: {:?}", err.data);
                    // The receipt gas is purchased at min_gas_purchase_price instead of the
                    // current gas price, which increases the cost of sending a transaction.
                    let expected_cost = "1100000000000245500818750000000000";
                    assert_eq!(
                        *err.data.unwrap(),
                        serde_json::json!({"TxExecutionError": {
                            "InvalidTxError": {
                                "NotEnoughBalance": {
                                    "signer_id": "near.0",
                                    "balance": "950000000000000000000000000000000", // If something changes in setup just update this value
                                    "cost": expected_cost,
                                }
                            }
                        }})
                    );
                }
            }
        })
        .await;
}

#[tokio::test]
async fn slow_test_check_unknown_tx_must_return_error() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(1)
        .set_num_nodes(1)
        .set_num_validator_seats(1)
        .set_num_lightclients(0)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|genesis, rpc_addrs, clients| async move {
            let view_client = clients[0].1.clone();

            let genesis_hash = *genesis_block(&genesis).hash();
            let signer = InMemorySigner::test_signer(&"near.0".parse().unwrap());
            let transaction = SignedTransaction::send_money(
                1,
                "near.0".parse().unwrap(),
                "near.0".parse().unwrap(),
                &signer,
                Balance::from_yoctonear(10000),
                genesis_hash,
            );

            let client = new_client(&format!("http://{}", rpc_addrs[0]));
            let tx_hash = transaction.get_hash();

            loop {
                let res = view_client.send_async(GetBlock::latest()).await;
                if let Ok(Ok(block)) = res {
                    if block.header.height > 10 {
                        let _ = client
                            .tx_status(RpcTransactionStatusRequest {
                                transaction_info: TransactionInfo::TransactionId {
                                    tx_hash,
                                    sender_account_id: transaction.transaction.signer_id().clone(),
                                },
                                wait_until: TxExecutionStatus::None,
                            })
                            .map_err(|err| {
                                assert_eq!(
                                    *err.data.unwrap(),
                                    serde_json::json!(format!(
                                        "Transaction {} doesn't exist",
                                        tx_hash
                                    ))
                                );
                                near_async::shutdown_all_actors();
                            })
                            .map_ok(|_| panic!("Transaction must be unknown"))
                            .await;
                        break;
                    }
                }
                sleep(std::time::Duration::from_millis(500)).await;
            }
        })
        .await;
}

#[tokio::test]
async fn test_validators_by_epoch_id_current_epoch_not_fails() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(1)
        .set_num_validator_seats(1)
        .set_num_lightclients(0)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|_genesis, _rpc_addrs, clients| async move {
            let view_client = clients[0].1.clone();

            let final_block = loop {
                let res = view_client.send_async(GetBlock::latest()).await;
                if let Ok(Ok(block)) = res {
                    if block.header.height > 1 {
                        break block;
                    }
                }
            };

            let res = view_client
                .send_async(GetValidatorInfo {
                    epoch_reference: EpochReference::EpochId(EpochId(final_block.header.epoch_id)),
                })
                .await;

            match res {
                Ok(Ok(validators)) => {
                    assert_eq!(validators.current_validators.len(), 1);
                    near_async::shutdown_all_actors();
                }
                err => panic!("Validators list by EpochId must succeed: {:?}", err),
            }
        })
        .await;
}
