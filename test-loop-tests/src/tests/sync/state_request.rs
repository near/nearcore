// Tests that call the state request handler directly, without running state sync.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::tests::sync::state_sync::get_boundary_accounts;
use crate::utils::account::create_account_id;
use crate::utils::certification::assert_certification_kept_up;
use crate::utils::execution::{assert_caught_up_shards_applied, assert_execution_kept_up};
use near_async::messaging::Handler;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_network::client::{
    StatePartOrHeader, StateRequestHeader, StateRequestPart, StateRequestResponse,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::state_sync::ShardStateSyncResponseHeader;
use near_primitives::types::{BlockHeightDelta, ShardId};

const EPOCH_LENGTH: BlockHeightDelta = 10;

fn await_sync_hash(env: &mut TestLoopEnv) -> CryptoHash {
    env.node_runner(0).run_until(
        |node| {
            let tip = node.head();
            if tip.epoch_id == Default::default() {
                return false;
            }
            node.client().chain.get_sync_hash(&tip.last_block_hash).unwrap().is_some()
        },
        Duration::seconds(20),
    );
    let client = env.node(0).client();
    let tip = client.chain.head().unwrap();
    client.chain.get_sync_hash(&tip.last_block_hash).unwrap().unwrap()
}

/// Waits until node 0 can build the state sync header and returns it. Under SPICE the header
/// needs the sync block's chunk to be certified.
fn await_state_response_header(
    env: &mut TestLoopEnv,
    shard_id: ShardId,
    sync_hash: CryptoHash,
) -> ShardStateSyncResponseHeader {
    let mut header = None;
    env.node_runner(0).run_until(
        |node| {
            header = node
                .client()
                .chain
                .state_sync_adapter
                .get_state_response_header(shard_id, sync_hash)
                .ok();
            header.is_some()
        },
        Duration::seconds(10),
    );
    header.unwrap()
}

fn spam_state_header_requests(env: &mut TestLoopEnv) {
    let sync_hash = await_sync_hash(env);

    let state_request_handle = env.node_datas[0].state_request_sender.actor_handle();
    let state_request = env.test_loop.data.get_mut(&state_request_handle);

    for _ in 0..30 {
        let res = state_request.handle(StateRequestHeader { shard_id: ShardId::new(0), sync_hash });
        assert!(!matches!(res, StateRequestResponse::Busy));
    }

    // Immediately query again, should be rejected due to rate limit.
    let shard_id = ShardId::new(0);
    let res = state_request.handle(StateRequestHeader { shard_id, sync_hash });
    assert!(matches!(res, StateRequestResponse::Busy));

    env.test_loop.run_for(Duration::seconds(40));

    let sync_hash = await_sync_hash(env);
    let state_request_handle = env.node_datas[0].state_request_sender.actor_handle();
    let state_request = env.test_loop.data.get_mut(&state_request_handle);

    // After the rate limit window resets, requests shouldn't be throttled anymore.
    let res = state_request.handle(StateRequestHeader { shard_id, sync_hash });
    assert!(!matches!(res, StateRequestResponse::Busy));
}

// Tests rate limiting of StateRequestHeader responses. Sends 30 requests (none should be
// throttled), then one more (should be throttled), waits for the rate limit to reset, then
// sends one more (shouldn't be throttled).
#[test]
fn test_state_request() {
    init_test_logger();
    let mut env = TestLoopBuilder::new()
        .epoch_length(EPOCH_LENGTH)
        .shard_layout(ShardLayout::multi_shard_custom(get_boundary_accounts(4), 1))
        .validators(4, 0)
        .shuffle_shard_assignment_for_chunk_producers(true)
        .build();
    spam_state_header_requests(&mut env);
    assert_execution_kept_up(&env);
    assert_caught_up_shards_applied(&env);
    assert_certification_kept_up(&env);
}

#[test]
fn test_state_request_returns_header_and_part() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().epoch_length(EPOCH_LENGTH).build();
    let sync_hash = await_sync_hash(&mut env);
    let shard_id = ShardId::new(0);
    let expected_header = await_state_response_header(&mut env, shard_id, sync_hash);
    let expected_part = env
        .node_mut(0)
        .client_actor()
        .client
        .chain
        .state_sync_adapter
        .get_state_response_part(shard_id, 0, sync_hash)
        .unwrap();

    let state_request_handle = env.node_datas[0].state_request_sender.actor_handle();
    let state_request = env.test_loop.data.get_mut(&state_request_handle);

    let StateRequestResponse::Respond(StatePartOrHeader(info)) =
        state_request.handle(StateRequestHeader { shard_id, sync_hash })
    else {
        panic!("the node tracks the shard, so it must return the header");
    };
    let response = info.take_state_response();
    assert!(response.clone().take_part().is_none());
    assert_eq!(response.take_header(), Some(expected_header));

    let StateRequestResponse::Respond(StatePartOrHeader(info)) =
        state_request.handle(StateRequestPart { shard_id, sync_hash, part_idx: 0 })
    else {
        panic!("the node tracks the shard, so it must return the part");
    };
    let response = info.take_state_response();
    assert!(response.clone().take_header().is_none());
    assert_eq!(response.take_part(), Some((0, expected_part)));
}

#[test]
fn test_state_request_errors_on_node_without_tracked_shards() {
    init_test_logger();
    let no_shards_node = create_account_id("no_shards_node");
    let mut env = TestLoopBuilder::new()
        .epoch_length(EPOCH_LENGTH)
        .add_non_validator_client(&no_shards_node)
        .config_modifier(|config, idx| {
            // The non-validator is the client after the validator.
            if idx == 1 {
                config.tracked_shards_config = TrackedShardsConfig::NoShards;
            }
        })
        .build();
    let sync_hash = await_sync_hash(&mut env);
    let shard_id = ShardId::new(0);
    // The validator tracks the shard and can build the header.
    await_state_response_header(&mut env, shard_id, sync_hash);
    // Catch the node without shards up to the validator, so it has the sync block and, under
    // SPICE, the block certifying its chunk. Then tracking no shards is the only reason to fail.
    let idx = env.account_data_idx(&no_shards_node);
    let validator_head = env.node(0).head().height;
    env.node_runner(idx).run_until_head_height(validator_head);

    let state_request_handle = env.node_datas[idx].state_request_sender.actor_handle();
    let state_request = env.test_loop.data.get_mut(&state_request_handle);

    let header = state_request.handle(StateRequestHeader { shard_id, sync_hash });
    assert_eq!(header, StateRequestResponse::Error);
    let part = state_request.handle(StateRequestPart { shard_id, sync_hash, part_idx: 0 });
    assert_eq!(part, StateRequestResponse::Error);
}
