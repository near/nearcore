use super::hold_other_outgoing_permits;
use crate::broadcast;
use crate::concurrency::MessageSemaphoreKind;
use crate::concurrency::MessageSemaphoreKind::{TrustedOutbound, Untrusted};
use crate::concurrency::outgoing_queue_limiter::OutgoingPermit;
use crate::network_protocol::testonly::{self as data, Chain};
use crate::network_protocol::{Encoding, PeerMessage, PeersRequest, PeersResponse};
use crate::peer_manager::connection_store::STORED_CONNECTIONS_MIN_DURATION;
use crate::peer_manager::network_state::RECONNECT_ATTEMPT_INTERVAL;
use crate::peer_manager::peer_manager_actor::Event;
use crate::peer_manager::peer_manager_actor::POLL_CONNECTION_STORE_INTERVAL;
use crate::peer_manager::testonly::ActorHandler;
use crate::peer_manager::testonly::start as start_pm;
use crate::tcp;
use crate::tcp::Tier::T2;
use crate::testonly::AsSet;
use crate::testonly::make_rng;
use near_async::time::{self, FakeClock};
use near_o11y::testonly::init_test_logger;
use near_primitives::network::PeerId;
use near_store::db::TestDB;
use std::sync::Arc;
use std::time::Duration;
use tokio::test as tokio_test;
use tokio::time::timeout;

/// The two ends of the same TIER2 connection have different outgoing budgets.
#[tokio_test]
async fn tier2_outgoing_permits_follow_connection_direction() {
    let rng = &mut make_rng(921853233);
    let clock = FakeClock::default();
    let chain = Arc::new(Chain::make(&clock, rng, 10));
    // The connection has no allowance, so every message needs permits of an
    // outgoing semaphore.
    let mut dialer_cfg = chain.make_config(rng);
    dialer_cfg.outgoing_connection_allowance_bytes = 0;
    let mut listener_cfg = chain.make_config(rng);
    listener_cfg.outgoing_connection_allowance_bytes = 0;
    let dialer = start_pm(clock.clock(), TestDB::new(), dialer_cfg, chain.clone()).await;
    let listener = start_pm(clock.clock(), TestDB::new(), listener_cfg, chain.clone()).await;
    let _dialer_permits = hold_other_outgoing_permits(&dialer, TrustedOutbound).await;
    let _listener_permits = hold_other_outgoing_permits(&listener, Untrusted).await;

    let wait = Duration::from_secs(5);
    timeout(wait, dialer.connect_to(&listener.peer_info(), T2)).await.expect("handshake stalled");
    for (from, to) in [(&dialer, &listener), (&listener, &dialer)] {
        let mut events = to.events.from_now();
        let block = chain.blocks[3].clone();
        let hash = *block.hash();
        from.with_state_and_transport(move |_, transport| async move {
            transport.broadcast_message(Arc::new(PeerMessage::Block(block)));
        })
        .await;
        timeout(
            wait,
            events.recv_until(|event| match event {
                Event::MessageProcessed(T2, PeerMessage::Block(got)) if got.hash() == &hash => {
                    Some(())
                }
                _ => None,
            }),
        )
        .await
        .expect("block stalled");
    }
}

async fn check_recent_outbound_connections(pm: &ActorHandler, want: Vec<PeerId>) {
    let got: Vec<PeerId> = pm
        .with_state(move |s| async move {
            s.connection_store
                .get_recent_outbound_connections()
                .iter()
                .map(|c| c.peer_info.id.clone())
                .collect()
        })
        .await;

    assert_eq!(got.as_set(), want.as_set());
}

async fn wait_for_connection_closed(events: &mut broadcast::Receiver<Event>) {
    events
        .recv_until(|ev| match ev {
            Event::ConnectionClosed(_) => Some(()),
            _ => None,
        })
        .await
}

#[tokio::test]
async fn test_store_outbound_connection() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm2 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let id0 = pm0.cfg.node_id();
    let id1 = pm1.cfg.node_id();

    tracing::info!(target:"test", "connect pm0 to pm1");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    pm2.connect_to(&pm0.peer_info(), tcp::Tier::T2).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connection to pm1");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;

    tracing::info!(target:"test", "check that pm1 does not store anything, as it has no outbound connections");
    check_recent_outbound_connections(&pm1, vec![]).await;

    tracing::info!(target:"test", "check that pm2 stores the outbound connection to pm0");
    pm2.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm2, vec![id0.clone()]).await;
}

#[tokio::test]
async fn test_storage_after_disconnect() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let id0 = pm0.cfg.node_id();
    let id1 = pm1.cfg.node_id();

    tracing::info!(target:"test", "connect pm0 to pm1");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connection to pm1");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;

    tracing::info!(target:"test", "have pm1 disconnect from pm0");
    let mut pm0_ev = pm0.events.from_now();
    pm1.disconnect(&id0).await;
    wait_for_connection_closed(&mut pm0_ev).await;

    tracing::info!(target:"test", "check that pm0 retains the stored outbound connection to pm1 after disconnect");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;
}

#[tokio::test]
async fn test_reconnect_after_restart_outbound_side() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0_db = TestDB::new();
    let pm0 = start_pm(clock.clock(), pm0_db.clone(), chain.make_config(rng), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let id1 = pm1.cfg.node_id();

    tracing::info!(target:"test", "connect pm0 to pm1");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connection to pm1");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;

    tracing::info!(target:"test", "drop pm0 and start it again with the same db");
    drop(pm0);
    let pm0 = start_pm(clock.clock(), pm0_db, chain.make_config(rng), chain.clone()).await;

    tracing::info!(target:"test", "check that pm0 reconnects to pm1");
    pm0.wait_for_direct_connection(id1.clone()).await;
}

#[tokio::test]
async fn test_skip_reconnect_after_restart_outbound_side() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0_db = TestDB::new();
    let mut pm0_cfg = chain.make_config(rng);
    pm0_cfg.connect_to_reliable_peers_on_startup = false;

    let pm0 = start_pm(clock.clock(), pm0_db.clone(), pm0_cfg.clone(), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let id1 = pm1.cfg.node_id();

    tracing::info!(target:"test", "connect pm0 to pm1");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connection to pm1");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;

    tracing::info!(target:"test", "drop pm0 and start it again with the same db");
    drop(pm0);
    let pm0 = start_pm(clock.clock(), pm0_db.clone(), pm0_cfg.clone(), chain.clone()).await;

    tracing::info!(target:"test", "check that pm0 starts without attempting to reconnect to pm1");
    let mut pm0_ev = pm0.events.clone();
    pm0_ev
        .recv_until(|ev| match ev {
            Event::ReconnectLoopSpawned(_) => {
                panic!("PeerManager spawned a reconnect loop during startup");
            }
            Event::PeerManagerStarted => Some(()),
            _ => None,
        })
        .await;

    tracing::info!(target:"test", "check that pm0 has pm1 as a recent connection");
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;
}

#[tokio::test]
async fn test_reconnect_after_restart_inbound_side() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let pm1_cfg = chain.make_config(rng);
    let pm1 = start_pm(clock.clock(), TestDB::new(), pm1_cfg.clone(), chain.clone()).await;

    let id1 = pm1.cfg.node_id().clone();

    tracing::info!(target:"test", "connect pm0 to pm1");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connection to pm1");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;

    tracing::info!(target:"test", "drop pm1");
    let mut pm0_ev = pm0.events.from_now();
    drop(pm1);
    wait_for_connection_closed(&mut pm0_ev).await;

    tracing::info!(target:"test", "start pm1 again with the same config, check that pm0 reconnects");
    let _pm1 = start_pm(clock.clock(), TestDB::new(), pm1_cfg.clone(), chain.clone()).await;
    clock.advance(POLL_CONNECTION_STORE_INTERVAL + RECONNECT_ATTEMPT_INTERVAL);
    pm0.wait_for_direct_connection(id1.clone()).await;
}

#[tokio::test]
async fn test_reconnect_after_disconnect_inbound_side() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let pm1_cfg = chain.make_config(rng);
    let pm1 = start_pm(clock.clock(), TestDB::new(), pm1_cfg.clone(), chain.clone()).await;

    let id0 = pm0.cfg.node_id().clone();
    let id1 = pm1.cfg.node_id().clone();

    tracing::info!(target:"test", "connect pm0 to pm1");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connection to pm1");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(&pm0, vec![id1.clone()]).await;

    tracing::info!(target:"test", "have pm1 disconnect gracefully from pm0");
    let mut pm0_ev = pm0.events.from_now();
    pm1.disconnect(&id0).await;
    wait_for_connection_closed(&mut pm0_ev).await;

    tracing::info!(target:"test", "check that pm0 reconnects");
    clock.advance(POLL_CONNECTION_STORE_INTERVAL + RECONNECT_ATTEMPT_INTERVAL);
    pm0.wait_for_direct_connection(id1.clone()).await;
}

#[tokio::test]
async fn test_reconnect_after_restart_outbound_side_multi() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0_db = TestDB::new();
    let pm0 = start_pm(clock.clock(), pm0_db.clone(), chain.make_config(rng), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm2 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm3 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm4 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;

    let id1 = pm1.cfg.node_id();
    let id2 = pm2.cfg.node_id();
    let id3 = pm3.cfg.node_id();
    let id4 = pm4.cfg.node_id();

    tracing::info!(target:"test", "connect pm0 to other pms");
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;
    pm0.wait_for_direct_connection(id1.clone()).await;
    pm0.connect_to(&pm2.peer_info(), tcp::Tier::T2).await;
    pm0.wait_for_direct_connection(id2.clone()).await;
    pm0.connect_to(&pm3.peer_info(), tcp::Tier::T2).await;
    pm0.wait_for_direct_connection(id3.clone()).await;
    pm0.connect_to(&pm4.peer_info(), tcp::Tier::T2).await;
    pm0.wait_for_direct_connection(id4.clone()).await;
    clock.advance(STORED_CONNECTIONS_MIN_DURATION);

    tracing::info!(target:"test", "check that pm0 stores the outbound connections");
    pm0.update_connection_store(&clock.clock()).await;
    check_recent_outbound_connections(
        &pm0,
        vec![id1.clone(), id2.clone(), id3.clone(), id4.clone()],
    )
    .await;

    tracing::info!(target:"test", "drop pm0 and start it again with the same db");
    drop(pm0);
    let pm0 = start_pm(clock.clock(), pm0_db, chain.make_config(rng), chain.clone()).await;

    tracing::info!(target:"test", "wait for pm0 to reconnect to the other nodes");
    pm0.wait_for_direct_connection(id1.clone()).await;
    pm0.wait_for_direct_connection(id2.clone()).await;
    pm0.wait_for_direct_connection(id3.clone()).await;
    pm0.wait_for_direct_connection(id4.clone()).await;
}

async fn wait_for_all_outgoing_queue_limiter_permits(pm: &ActorHandler) -> Vec<OutgoingPermit> {
    let limiter_capacity_bytes = pm.cfg.outgoing_queue_limiter_capacity_bytes;
    pm.with_state(move |s| async move {
        let mut all_permits = vec![];
        for kind in MessageSemaphoreKind::ALL {
            let limiter = &s.outgoing_queue_limiter;
            all_permits.push(limiter.acquire_for_test(kind, limiter_capacity_bytes).await);
        }
        all_permits
    })
    .await
}

#[tokio::test]
async fn message_within_outgoing_connection_allowance_is_sent_without_limiter_permits() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let pm0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "take all the permits of the outgoing queue limiter of pm0");
    let _all_limiter_permits = wait_for_all_outgoing_queue_limiter_permits(&pm0).await;

    tracing::info!(target:"test", "pm0 sends a request which fits in the allowance");
    let mut events = pm1.events.from_now();
    // pm0 sends no other request with this `max_peers`.
    let request = PeersRequest { max_peers: Some(1), max_direct_peers: None };
    let message = Arc::new(PeerMessage::PeersRequest(request.clone()));
    assert!(pm0.tcp.tier2.send_message(pm1.cfg.node_id(), message));
    events
        .recv_until(|ev| match ev {
            Event::MessageProcessed(tcp::Tier::T2, PeerMessage::PeersRequest(got)) => {
                (got == request).then_some(())
            }
            _ => None,
        })
        .await;
}

#[tokio::test]
async fn message_larger_than_outgoing_connection_allowance_needs_limiter_permits() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let outgoing_connection_allowance_bytes = 128;
    let mut cfg = chain.make_config(rng);
    cfg.outgoing_connection_allowance_bytes = outgoing_connection_allowance_bytes;
    let pm0 = start_pm(clock.clock(), TestDB::new(), cfg, chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "take all the permits of the outgoing queue limiter of pm0");
    let _all_limiter_permits = wait_for_all_outgoing_queue_limiter_permits(&pm0).await;

    tracing::info!(target:"test", "pm0 drops a response which is larger than the allowance");
    let mut events = pm1.events.from_now();
    let num_peers = 10;
    let peers: Vec<_> = (0..num_peers).map(|_| data::make_peer_info(rng)).collect();
    let dropped_response = PeersResponse { peers, direct_peers: vec![] };
    let dropped_message = Arc::new(PeerMessage::PeersResponse(dropped_response.clone()));
    // pm0 sends no other request with this `max_peers`.
    let delivered_request = PeersRequest { max_peers: Some(1), max_direct_peers: None };
    let delivered_message = Arc::new(PeerMessage::PeersRequest(delivered_request.clone()));
    for encoding in [Encoding::Proto, Encoding::Borsh] {
        let dropped_message_bytes = dropped_message.serialize_with_encoding(encoding).len();
        assert!(dropped_message_bytes > outgoing_connection_allowance_bytes);
        let delivered_message_bytes = delivered_message.serialize_with_encoding(encoding).len();
        assert!(delivered_message_bytes <= outgoing_connection_allowance_bytes);
    }
    assert!(pm0.tcp.tier2.send_message(pm1.cfg.node_id(), dropped_message));
    assert!(pm0.tcp.tier2.send_message(pm1.cfg.node_id(), delivered_message));
    // pm1 handles both kinds of message in the order in which pm0 sent them,
    // so it would handle the dropped response before the delivered request.
    events
        .recv_until(|ev| match ev {
            Event::MessageProcessed(tcp::Tier::T2, PeerMessage::PeersResponse(got)) => {
                assert_ne!(got, dropped_response);
                None
            }
            Event::MessageProcessed(tcp::Tier::T2, PeerMessage::PeersRequest(got)) => {
                (got == delivered_request).then_some(())
            }
            _ => None,
        })
        .await;
}

#[tokio::test]
async fn message_needs_limiter_permits_without_outgoing_connection_allowance() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let mut cfg = chain.make_config(rng);
    cfg.outgoing_connection_allowance_bytes = 0;
    let pm0 = start_pm(clock.clock(), TestDB::new(), cfg, chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "take all the permits of the outgoing queue limiter of pm0");
    // pm0 dialed the connection, so its messages use the trusted outbound semaphore.
    let limiter_capacity_bytes = pm0.cfg.outgoing_queue_limiter_capacity_bytes;
    let delivered_request_reserved_bytes = 128;
    let (delivered_request_permit, _rest_of_limiter_permits) = pm0
        .with_state(move |s| async move {
            let limiter = &s.outgoing_queue_limiter;
            let reserved =
                limiter.acquire_for_test(TrustedOutbound, delivered_request_reserved_bytes).await;
            let mut rest = vec![];
            for kind in MessageSemaphoreKind::ALL {
                let reserved_bytes =
                    if kind == TrustedOutbound { delivered_request_reserved_bytes } else { 0 };
                let rest_of_semaphore_bytes = limiter_capacity_bytes - reserved_bytes;
                rest.push(limiter.acquire_for_test(kind, rest_of_semaphore_bytes).await);
            }
            (reserved, rest)
        })
        .await;

    tracing::info!(target:"test", "pm0 drops a request because it has no allowance");
    let mut events = pm1.events.from_now();
    // pm0 sends no other request with this `max_peers`.
    let dropped_request = PeersRequest { max_peers: Some(1), max_direct_peers: None };
    let dropped_message = Arc::new(PeerMessage::PeersRequest(dropped_request.clone()));
    assert!(pm0.tcp.tier2.send_message(pm1.cfg.node_id(), dropped_message));
    let delivered_request = PeersRequest { max_peers: Some(2), max_direct_peers: None };
    let delivered_message = Arc::new(PeerMessage::PeersRequest(delivered_request.clone()));
    for encoding in [Encoding::Proto, Encoding::Borsh] {
        let delivered_message_bytes = delivered_message.serialize_with_encoding(encoding).len();
        assert!(delivered_message_bytes <= delivered_request_reserved_bytes);
    }
    // A message with a reserved permit of its semaphore needs no other permits.
    assert!(pm0.tcp.tier2.send_message_with_permit(
        pm1.cfg.node_id(),
        delivered_message,
        Some(delivered_request_permit),
    ));
    // pm1 handles the requests in the order in which pm0 sent them, so it
    // would handle the dropped request before the delivered one.
    events
        .recv_until(|ev| match ev {
            Event::MessageProcessed(tcp::Tier::T2, PeerMessage::PeersRequest(got)) => {
                assert_ne!(got, dropped_request);
                (got == delivered_request).then_some(())
            }
            _ => None,
        })
        .await;
}
