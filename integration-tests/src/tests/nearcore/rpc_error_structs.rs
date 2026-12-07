use crate::tests::nearcore::node_cluster::NodeCluster;
use near_async::messaging::CanSendAsync;
use near_client::GetBlock;
use near_jsonrpc::client::new_client;
use near_network::test_utils::wait_or_timeout;
use near_o11y::testonly::init_integration_logger;
use near_primitives::types::BlockId;
use std::ops::ControlFlow;

// Queries json-rpc block that doesn't exists
// Checks if the struct is expected and contains the proper data
#[tokio::test]
async fn slow_test_block_unknown_block_error() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(4)
        .set_num_validator_seats(2)
        .set_num_lightclients(2)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|_genesis, rpc_addrs, clients| async move {
            let view_client = clients[0].1.clone();

            wait_or_timeout(100, 40000, move || {
                let rpc_addrs_copy = rpc_addrs.clone();
                let view_client = view_client.clone();
                async move {
                    // Retry the request until the node is past the warm up period.
                    // Stop after the first expected error.
                    if let Ok(Ok(block)) = view_client.send_async(GetBlock::latest()).await {
                        if block.header.height > 1 {
                            let client = new_client(&format!("http://{}", rpc_addrs_copy[2]));
                            match client
                                .block_by_id(BlockId::Height(block.header.height + 100))
                                .await
                            {
                                Err(err) => {
                                    let error_json = serde_json::to_value(err).unwrap();
                                    assert_eq!(
                                        error_json["name"],
                                        serde_json::json!("HANDLER_ERROR")
                                    );
                                    assert_eq!(
                                        error_json["cause"]["name"],
                                        serde_json::json!("UNKNOWN_BLOCK")
                                    );
                                    return ControlFlow::Break(());
                                }
                                Ok(_) => panic!("The block mustn't be found"),
                            }
                        }
                    }
                    ControlFlow::Continue(())
                }
            })
            .await
            .unwrap();
        })
        .await;
}

// Queries json-rpc EXPERIMENTAL_protocol_config that doesn't exists
// Checks if the struct is expected and contains the proper data
#[tokio::test]
async fn slow_test_protocol_config_unknown_block_error() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(4)
        .set_num_validator_seats(2)
        .set_num_lightclients(2)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|_genesis, rpc_addrs, clients| async move {
            let view_client = clients[0].1.clone();

            wait_or_timeout(100, 40000, move || {
                let rpc_addrs_copy = rpc_addrs.clone();
                let view_client = view_client.clone();
                async move {
                    // Retry the request until the node is past the warm up period.
                    // Stop after the first expected error.
                    if let Ok(Ok(block)) = view_client.send_async(GetBlock::latest()).await {
                        if block.header.height > 1 {
                            let client = new_client(&format!("http://{}", rpc_addrs_copy[2]));
                            match client
                            .EXPERIMENTAL_protocol_config(
                                near_jsonrpc_primitives::types::config::RpcProtocolConfigRequest {
                                    block_reference:
                                        near_primitives::types::BlockReference::BlockId(
                                            BlockId::Height(block.header.height + 100),
                                        ),
                                },
                            )
                            .await
                        {
                            Err(err) => {
                                let error_json = serde_json::to_value(err).unwrap();

                                assert_eq!(error_json["name"], serde_json::json!("HANDLER_ERROR"));
                                assert_eq!(
                                    error_json["cause"]["name"],
                                    serde_json::json!("UNKNOWN_BLOCK")
                                );
                                return ControlFlow::Break(());
                            }
                            Ok(_) => panic!("The block mustn't be found"),
                        }
                        }
                    }
                    ControlFlow::Continue(())
                }
            })
            .await
            .unwrap();
        })
        .await;
}

// Queries json-rpc gas_price that doesn't exists
// Checks if the struct is expected and contains the proper data
#[tokio::test]
async fn slow_test_gas_price_unknown_block_error() {
    init_integration_logger();

    let cluster = NodeCluster::default()
        .set_num_shards(4)
        .set_num_validator_seats(2)
        .set_num_lightclients(2)
        .set_epoch_length(10)
        .set_genesis_height(0);

    cluster
        .run_and_then_shutdown(|_genesis, rpc_addrs, clients| async move {
            let view_client = clients[0].1.clone();

            wait_or_timeout(100, 40000, move || {
                let rpc_addrs_copy = rpc_addrs.clone();
                let view_client = view_client.clone();
                async move {
                    // Retry the request until the node is past the warm up period.
                    // Stop after the first expected error.
                    if let Ok(Ok(block)) = view_client.send_async(GetBlock::latest()).await {
                        if block.header.height > 1 {
                            let client = new_client(&format!("http://{}", rpc_addrs_copy[2]));
                            match client
                                .gas_price(Some(BlockId::Height(block.header.height + 100)))
                                .await
                            {
                                Err(err) => {
                                    let error_json = serde_json::to_value(err).unwrap();

                                    assert_eq!(
                                        error_json["name"],
                                        serde_json::json!("HANDLER_ERROR")
                                    );
                                    assert_eq!(
                                        error_json["cause"]["name"],
                                        serde_json::json!("UNKNOWN_BLOCK")
                                    );
                                    return ControlFlow::Break(());
                                }
                                Ok(_) => panic!("The block mustn't be found"),
                            }
                        }
                    }
                    ControlFlow::Continue(())
                }
            })
            .await
            .unwrap();
        })
        .await;
}
