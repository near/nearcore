//! Network rules: what the network drops or reports of the requests a node sends or receives,
//! switched on and off while the test runs. A test that wants a request late drops it and
//! sends a copy later as the node.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::network_rules::NetworkRequestsMatcher;
use near_async::time::Duration;
use near_network::types::{
    AccountIdOrPeerTrackingShard, NetworkRequests, PartialEncodedChunkRequestMsg,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::hash;
use near_primitives::sharding::ChunkHash;
use near_primitives::types::{AccountId, ShardId};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;

fn approvals() -> NetworkRequestsMatcher {
    NetworkRequestsMatcher::new(|request| matches!(request, NetworkRequests::Approval { .. }))
}

fn approvals_from(account_id: &AccountId) -> NetworkRequestsMatcher {
    let account_id = account_id.clone();
    NetworkRequestsMatcher::new(move |request| match request {
        NetworkRequests::Approval { approval_message } => {
            approval_message.approval.account_id == account_id
        }
        _ => false,
    })
}

fn block_broadcasts() -> NetworkRequestsMatcher {
    NetworkRequestsMatcher::new(|request| matches!(request, NetworkRequests::Block { .. }))
}

fn counter() -> (Arc<Mutex<u64>>, impl Fn(&NetworkRequests) + Send + Sync + 'static) {
    let count = Arc::new(Mutex::new(0));
    let count_clone = count.clone();
    (count, move |_: &NetworkRequests| *count_clone.lock() += 1)
}

/// Node 0 drops the approvals it sends from now on. Rules run in the order they were added, so
/// an observer added after the drop sees none of them until the drop is removed.
#[test]
fn test_drop_messages_from_node() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();

    let dropped = env.node_network(0).drop_messages(approvals());
    let (passed, count) = counter();
    env.node_network(0).observe_messages(approvals(), count);

    env.node_runner(1).run_for_number_of_blocks(5);
    assert!(dropped.matched() > 0, "node 0 sent no approval to drop");
    assert_eq!(*passed.lock(), 0, "a dropped approval went on to the next rule");

    dropped.remove();
    env.node_runner(1).run_for_number_of_blocks(5);
    assert!(*passed.lock() > 0, "node 0 sent no approval once the drop was removed");
}

/// Node 0 sends its approvals a second late: an observer added before the drop sends a copy of
/// each one later, as node 0, past its outgoing rules. The copies still reach the other nodes.
#[test]
fn test_delay_messages_from_node() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();
    let node0 = env.node_datas[0].account_id.clone();

    let sender = env.node_network(0).sender();
    env.node_network(0).observe_messages(approvals(), move |request| {
        sender.send_after(request.clone(), Duration::seconds(1))
    });
    let delayed = env.node_network(0).drop_messages(approvals());
    let received: Vec<_> = (1..4)
        .map(|index| env.node_network(index).observe_incoming(approvals_from(&node0), |_| {}))
        .collect();

    env.node_runner(1).run_for_number_of_blocks(10);
    assert!(delayed.matched() > 0, "node 0 sent no approval to delay");
    let received: u64 = received.iter().map(|rule| rule.matched()).sum();
    assert!(received > 0, "no delayed approval of node 0 arrived");
}

/// Node 0 holds its approvals back, then lets the held ones go at once. Only those arrive: the
/// drop stays on.
#[test]
fn test_hold_and_release_messages_from_node() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();
    let node0 = env.node_datas[0].account_id.clone();

    let held = Arc::new(Mutex::new(Vec::new()));
    let held_clone = held.clone();
    env.node_network(0)
        .observe_messages(approvals(), move |request| held_clone.lock().push(request.clone()));
    env.node_network(0).drop_messages(approvals());
    let received: Vec<_> = (1..4)
        .map(|index| env.node_network(index).observe_incoming(approvals_from(&node0), |_| {}))
        .collect();

    env.node_runner(1).run_for_number_of_blocks(5);
    let held: Vec<_> = held.lock().drain(..).collect();
    assert!(!held.is_empty(), "node 0 sent no approval to hold");
    let released = held.len() as u64;
    for request in held {
        env.node_network(0).send(request);
    }
    env.test_loop.run_for(Duration::milliseconds(100));

    let received: u64 = received.iter().map(|rule| rule.matched()).sum();
    assert_eq!(received, released, "not exactly the released approvals of node 0 arrived");
}

/// An incoming rule is asked once for each request on its way to its node, from any sender:
/// node 3's rule sees every block the other nodes broadcast, and none node 3 broadcasts.
#[test]
fn test_incoming_rule_sees_each_sender() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();

    let received = env.node_network(3).observe_incoming(block_broadcasts(), |_| {});
    let sent: Vec<_> = (0..3)
        .map(|index| env.node_network(index).observe_messages(block_broadcasts(), |_| {}))
        .collect();

    env.node_runner(0).run_for_number_of_blocks(10);
    let sent: u64 = sent.iter().map(|rule| rule.matched()).sum();
    assert!(sent > 0, "nodes 0 to 2 broadcast no block");
    assert_eq!(received.matched(), sent, "node 3's rule missed a broadcast or saw its own");
}

/// Node 3 gets no block broadcast while its incoming rule drops them; once the rule is removed
/// it catches up.
#[test]
fn test_drop_incoming_messages() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();

    let dropped = env.node_network(3).drop_incoming(block_broadcasts());
    env.node_runner(0).run_for_number_of_blocks(5);
    assert!(dropped.matched() > 0, "no block broadcast reached node 3's rule");

    dropped.remove();
    env.node_runner(0).run_for_number_of_blocks(3);
    assert_eq!(env.node(3).head().height, env.node(0).head().height);
}

/// A rule between two nodes: node 3 gets no block node 0 broadcasts, and every block nodes 1
/// and 2 broadcast. The other nodes get node 0's blocks as usual.
#[test]
fn test_drop_messages_to_node() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();
    let to = env.node_datas[3].account_id.clone();

    let dropped = env.node_network(0).drop_messages_to(&to, block_broadcasts());
    let received = env.node_network(3).observe_incoming(block_broadcasts(), |_| {});
    let sent: Vec<_> = (0..3)
        .map(|index| env.node_network(index).observe_messages(block_broadcasts(), |_| {}))
        .collect();

    env.node_runner(1).run_for_number_of_blocks(10);
    assert!(sent[0].matched() > 0, "node 0 broadcast no block");
    assert_eq!(dropped.matched(), sent[0].matched(), "a block of node 0 reached node 3");
    let sent_by_others = sent[1].matched() + sent[2].matched();
    assert_eq!(received.matched(), sent_by_others, "a block of node 1 or 2 missed node 3");
}

/// Node 3's direct links to the others are cut, both ways, so it gets no blocks and cannot fetch
/// the ones it missed either. Once reconnected it catches up. Routed messages such as chunk part
/// requests still get through, see `disconnect`.
#[test]
fn test_disconnect_node() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();
    let others: Vec<_> = env.node_datas[..3].iter().map(|data| data.account_id.clone()).collect();

    let height = env.node(3).head().height;
    let disconnected = env.node_network(3).disconnect(&others);
    env.node_runner(0).run_for_number_of_blocks(5);
    assert!(env.node(3).head().height <= height + 1, "node 3 kept up while cut off");

    disconnected.remove();
    env.node_runner(0).run_for_number_of_blocks(5);
    assert_eq!(env.node(3).head().height, env.node(0).head().height);
}

/// A chunk part request and its answer get past a cut link, but not past a rule that matches the
/// request.
#[test]
fn test_routed_request_passes_cut_link_but_not_matching_rule() {
    init_test_logger();
    let mut env = TestLoopBuilder::new().validators(4, 0).build();
    let node1 = env.node_datas[1].account_id.clone();

    // No node has this chunk, so only the requests sent below match. Node 1 answers with no parts.
    let chunk_hash = ChunkHash(hash(b"unknown chunk"));
    let request = NetworkRequests::PartialEncodedChunkRequest {
        target: AccountIdOrPeerTrackingShard {
            account_id: Some(node1.clone()),
            prefer_peer: false,
            shard_id: ShardId::new(0),
            only_archival: false,
            min_height: 0,
        },
        request: PartialEncodedChunkRequestMsg {
            chunk_hash: chunk_hash.clone(),
            part_ords: vec![0],
            tracking_shards: HashSet::new(),
        },
        create_time: env.test_loop.clock().now(),
    };
    let requested_hash = chunk_hash.clone();
    let requests = NetworkRequestsMatcher::new(move |request| {
        matches!(request, NetworkRequests::PartialEncodedChunkRequest { request, .. }
            if request.chunk_hash == requested_hash)
    });
    let answers = NetworkRequestsMatcher::new(move |request| {
        matches!(request, NetworkRequests::PartialEncodedChunkResponse { response, .. }
            if response.chunk_hash == chunk_hash)
    });
    let answered = env.node_network(0).observe_incoming(answers, |_| {});

    env.node_network(0).disconnect(&[node1]);
    env.node_network(0).send(request.clone());
    env.node_runner(2).run_for_number_of_blocks(2);
    assert_eq!(answered.matched(), 1, "the request or its answer did not get past the cut link");

    let dropped = env.node_network(1).drop_incoming(requests);
    env.node_network(0).send(request);
    env.node_runner(2).run_for_number_of_blocks(2);
    assert_eq!(dropped.matched(), 1, "node 1's rule did not see the request");
    assert_eq!(answered.matched(), 1, "node 1 got a request its rule drops");
}
