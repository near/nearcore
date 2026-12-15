use crate::setup::env::TestLoopEnv;
use crate::setup::peer_manager_actor::{HandlerResult, Outgoing};
use crate::setup::state::{NodeExecutionData, SharedState};
use crate::utils::node::TestLoopNode;
use near_async::futures::{FutureSpawner, FutureSpawnerExt};
use near_async::messaging::CanSendAsync;
use near_async::test_loop::TestLoopV2;
use near_async::test_loop::data::TestLoopData;
use near_async::time::Duration;
use near_client::QueryError;
use near_network::client::{BlockHeadersRequest, BlockHeadersResponse};
use near_network::types::{NetworkRequests, NetworkResponses, ReasonForBan};
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt;
use near_primitives::block_header::BlockHeader;
use near_primitives::hash::CryptoHash;
use near_primitives::types::AccountId;
use parking_lot::Mutex;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

/// Epoch sync horizon used across sync tests. Explicitly configured on each
/// test's syncing node to avoid depending on the production default.
pub const TEST_EPOCH_SYNC_HORIZON: u64 = 2;

/// Height past the epoch sync horizon for far-horizon tests.
/// Nodes at genesis need to be this far behind to trigger far-horizon sync.
pub fn far_horizon_height(epoch_length: u64) -> u64 {
    (TEST_EPOCH_SYNC_HORIZON + 3) * epoch_length
}

/// Set up sync status tracking for a node. Returns the history vector.
///
/// Installs an `every_event_callback` on the test loop that records each
/// distinct sync status transition. Consecutive identical statuses are
/// deduplicated.
///
/// Note: Overwrites any previously installed `every_event_callback`.
pub fn track_sync_status(
    test_loop: &mut TestLoopV2,
    node_datas: &[NodeExecutionData],
    node_idx: usize,
) -> Rc<RefCell<Vec<String>>> {
    let history: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let history_clone = history.clone();
    let node_handle = node_datas[node_idx].client_sender.actor_handle();
    test_loop.set_every_event_callback(move |test_loop_data| {
        let client = &test_loop_data.get(&node_handle).client;
        let status = client.sync_handler.sync_status.as_variant_name();
        let mut h = history_clone.borrow_mut();
        if h.last().map(|s| s.as_str()) != Some(status) {
            h.push(status.to_string());
        }
    });
    history
}

/// Verify that a synced node's account balances match the source validators.
///
/// For each account, queries the balance on a source node (any node except
/// the synced one) and compares with the synced node's view.
///
/// The synced node must track all shards (`TrackedShardsConfig::AllShards`).
/// If any account query returns `UnavailableShard` on the synced node, the
/// function panics — callers must ensure all shards are tracked.
///
/// TODO(sync-v2): support querying accounts from the correct node based on shard
/// tracking, so we don't need AllShards on the synced node.
pub fn verify_balances_on_synced_node(
    test_loop_data: &TestLoopData,
    node_datas: &[NodeExecutionData],
    synced_node_idx: usize,
    accounts: &[AccountId],
) {
    let synced_node =
        TestLoopNode { data: test_loop_data, node_data: &node_datas[synced_node_idx] };
    let source_nodes: Vec<_> = node_datas
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != synced_node_idx)
        .map(|(_, nd)| nd)
        .collect();

    for account in accounts {
        // Get reference balance from any source node that tracks the shard.
        let reference_balance = source_nodes
            .iter()
            .find_map(|nd| {
                let node = TestLoopNode { data: test_loop_data, node_data: nd };
                match node.view_account_query(account) {
                    Ok(view) => Some(view.amount),
                    Err(QueryError::UnavailableShard { .. }) => None,
                    Err(err) => panic!("unexpected query error for {account}: {err:?}"),
                }
            })
            .unwrap_or_else(|| panic!("no source node tracks shard for {account}"));

        let synced_view = synced_node
            .view_account_query(account)
            .unwrap_or_else(|err| panic!("query failed for {account} on synced node: {err:?}"));
        assert_eq!(
            synced_view.amount, reference_balance,
            "balance mismatch for {account} on synced node"
        );
    }
    tracing::debug!(total = accounts.len(), "balance verification complete");
}

/// Expected V2 far-horizon sync status sequence.
const FAR_HORIZON_SYNC_SEQUENCE: &[&str] =
    &["AwaitingPeers", "NoSync", "EpochSync", "HeaderSync", "StateSync", "BlockSync", "NoSync"];

/// Expected V2 near-horizon sync status sequence.
const NEAR_HORIZON_SYNC_SEQUENCE: &[&str] = &["AwaitingPeers", "NoSync", "BlockSync", "NoSync"];

/// Assert that the sync status history matches the expected V2 far-horizon sequence.
pub fn assert_far_horizon_sync_sequence(history: &[String]) {
    let expected: Vec<String> =
        FAR_HORIZON_SYNC_SEQUENCE.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(history, expected.as_slice(), "unexpected sync status history");
}

/// Assert that the sync status history matches the expected V2 near-horizon sequence.
pub fn assert_near_horizon_sync_sequence(history: &[String]) {
    let expected: Vec<String> =
        NEAR_HORIZON_SYNC_SEQUENCE.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(history, expected.as_slice(), "unexpected sync status history");
}

/// Run until two nodes have equal head heights (30s timeout).
pub fn run_until_synced(
    test_loop: &mut TestLoopV2,
    node_datas: &[NodeExecutionData],
    syncing_node_idx: usize,
    source_node_idx: usize,
) {
    let syncing_handle = node_datas[syncing_node_idx].client_sender.actor_handle();
    let source_handle = node_datas[source_node_idx].client_sender.actor_handle();
    test_loop.run_until(
        |data| {
            let syncing_client = &data.get(&syncing_handle).client;
            let syncing_h = syncing_client.chain.head().unwrap().height;
            let source_h = data.get(&source_handle).client.chain.head().unwrap().height;
            syncing_h == source_h && !syncing_client.sync_handler.sync_status.is_syncing()
        },
        Duration::seconds(30),
    );
}

/// Restrict a node to only communicate with a single source peer.
///
/// Blocks bidirectional traffic between `new_node_idx` and every node
/// except `source_node_idx`. Reconnects every cut link first to clear
/// any previous restrictions.
pub fn restrict_to_single_peer(
    shared_state: &SharedState,
    node_datas: &[NodeExecutionData],
    new_node_idx: usize,
    source_node_idx: usize,
) {
    let rules = shared_state.network_shared_state.rules();
    rules.reconnect_all();
    let others: Vec<_> = node_datas
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != new_node_idx && *i != source_node_idx)
        .map(|(_, data)| data.account_id.clone())
        .collect();
    rules.disconnect(&node_datas[new_node_idx].account_id, &others);
}

/// Throttle header sync on a node by limiting the number of headers returned
/// per request.
///
/// Registers an override handler on the node's peer manager that intercepts
/// outgoing `BlockHeadersRequest` messages, routes them to the peer's
/// ViewClient (same as the default handler), but truncates the response to
/// `max_headers` before sending it back.
///
/// This is needed because `MAX_BLOCK_HEADERS = 512` far exceeds typical test
/// chain lengths (~27 headers), causing header sync to complete in a single
/// event. With truncation, header sync takes multiple events, creating
/// observable intermediate states for `run_until` conditions.
pub fn throttle_header_sync(
    test_loop: &mut TestLoopV2,
    shared_state: &SharedState,
    node_data: &NodeExecutionData,
    max_headers: usize,
) {
    modify_header_responses(test_loop, shared_state, node_data, move |headers| {
        headers.into_iter().take(max_headers).collect()
    });
}

/// Answers a node's header requests from the peer's ViewClient (same as the default handler), but
/// passes each answer through `modify_headers` before sending it back. Returns the client's result
/// for each answer, in order; an `Err` is the reason the network layer would ban the peer for.
pub fn modify_header_responses(
    test_loop: &mut TestLoopV2,
    shared_state: &SharedState,
    node_data: &NodeExecutionData,
    modify_headers: impl Fn(Vec<Arc<BlockHeader>>) -> Vec<Arc<BlockHeader>> + Send + Sync + 'static,
) -> Arc<Mutex<Vec<Result<(), ReasonForBan>>>> {
    let network_shared_state = shared_state.network_shared_state.clone();
    let account_id = node_data.account_id.clone();
    let future_spawner: Arc<dyn FutureSpawner> =
        Arc::new(test_loop.future_spawner(&node_data.identifier));
    let modify_headers = Arc::new(modify_headers);
    let results = Arc::new(Mutex::new(Vec::new()));
    let results_clone = results.clone();

    node_data.register_override_handler(&mut test_loop.data, move |request| {
        let outgoing = network_shared_state.outgoing(&account_id, &request);
        let NetworkRequests::BlockHeadersRequest { hashes, peer_id } = request else {
            return HandlerResult::Unhandled(request);
        };
        let my_peer_id = network_shared_state.account_to_peer_id(&account_id);
        let answer = Outgoing::without_request(peer_id.clone());
        let responder =
            network_shared_state.senders_for_peer(&answer, &my_peer_id).client_sender.clone();
        let future = network_shared_state
            .senders_for_peer(&outgoing, &peer_id)
            .view_client_sender
            .send_async(BlockHeadersRequest(hashes));
        let modify_headers = modify_headers.clone();
        let results = results_clone.clone();
        future_spawner.spawn("modified header response", async move {
            let headers = modify_headers(future.await.unwrap().unwrap());
            // The node may be killed before it answers.
            let response = BlockHeadersResponse(headers, peer_id).span_wrap();
            if let Ok(result) = responder.send_async(response).await {
                results.lock().push(result);
            }
        });
        HandlerResult::Handled(NetworkResponses::NoResponse)
    });
    results
}

/// Runs node 0 until its head's epoch has a sync hash, and returns it. Waits past the genesis
/// epoch, so lookups by the sync block's epoch use a real epoch id.
pub fn await_sync_hash(env: &mut TestLoopEnv) -> CryptoHash {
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
    let node = env.node(0);
    node.client().chain.get_sync_hash(&node.head().last_block_hash).unwrap().unwrap()
}
