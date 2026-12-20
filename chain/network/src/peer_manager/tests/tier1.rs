use super::hold_other_outgoing_permits;
use crate::concurrency::MessageSemaphoreKind::TrustedTier1;
use crate::config;
use crate::config::PEERS_RESPONSE_MAX_PEERS;
use crate::network_protocol::testonly::{self as data, Chain};
use crate::network_protocol::{
    PeerAddr, PeerIdOrHash, PeerMessage, PeersRequest, PeersResponse, RawRoutedMessage,
    T1MessageBody, TieredMessageBody,
};
use crate::peer::peer_actor::ClosingReason;
use crate::peer_manager;
use crate::peer_manager::network_state::INCOMING_SEMAPHORE_PERMITS;
use crate::peer_manager::peer_manager_actor::Event;
use crate::peer_manager::testonly::{make_chain_info, start as start_pm};
use crate::stun;
use crate::tcp;
use crate::tcp::Tier::T1;
use crate::testonly::{Rng, make_rng};
use crate::types::ReasonForBan;
use near_async::time::{self, FakeClock};
use near_o11y::testonly::init_test_logger;
use near_primitives::block_header::{Approval, ApprovalInner};
use near_primitives::validator_signer::ValidatorSigner;
use near_store::db::TestDB;
use rand::Rng as _;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::test as tokio_test;
use tokio::time::timeout;

/// Constructs a random TIER1 message.
fn make_block_approval(rng: &mut Rng, signer: &ValidatorSigner) -> Approval {
    let inner = ApprovalInner::Endorsement(data::make_hash(rng));
    let target_height = rng.gen_range(0..100000);
    Approval {
        signature: signer.sign_bytes(&Approval::get_data_for_sig(&inner, target_height)),
        account_id: signer.validator_id().clone(),
        target_height,
        inner,
    }
}

async fn establish_connections(clock: &time::Clock, pms: &[&peer_manager::testonly::ActorHandler]) {
    // Make TIER1 validators connect to proxies.
    let mut data = HashSet::new();
    for pm in pms {
        data.extend(pm.tier1_advertise_proxies(clock).await);
    }
    tracing::info!(target:"test", "tier1_advertise_proxies() done");

    // Wait for accounts data to propagate.
    for pm in pms {
        tracing::info!(target:"test", node_id = %pm.cfg.node_id(), "wait_for_accounts_data()");
        pm.wait_for_accounts_data(&data).await;
        tracing::info!(target:"test", node_id = %pm.cfg.node_id(), "wait_for_accounts_data() done");
        pm.tier1_connect(clock).await;
        tracing::info!(target:"test", node_id = %pm.cfg.node_id(), "tier1_connect() done");
    }
}

// Sends a routed TIER1 message from `from` to `to`.
// Returns the message body that was sent, or None if the routing information was missing.
async fn send_tier1_message(
    rng: &mut Rng,
    clock: &time::Clock,
    from: &peer_manager::testonly::ActorHandler,
    to: &peer_manager::testonly::ActorHandler,
) -> Option<TieredMessageBody> {
    let from_signer = from.cfg.validator.signer.get().unwrap();
    let to_signer = to.cfg.validator.signer.get().unwrap();
    let target = to_signer.validator_id().clone();
    let want: TieredMessageBody =
        T1MessageBody::BlockApproval(make_block_approval(rng, from_signer.as_ref())).into();
    let clock = clock.clone();
    from.with_state_and_transport(move |s, transport| async move {
        if s.send_message_to_account(&clock, &target, want.clone(), &*transport) {
            Some(want)
        } else {
            None
        }
    })
    .await
}

// Sends a routed TIER1 message from `from` to `to`, then waits until `to` receives it.
// `recv_tier` specifies over which network the message is expected to be actually delivered.
async fn send_and_recv_tier1_message(
    rng: &mut Rng,
    clock: &time::Clock,
    from: &peer_manager::testonly::ActorHandler,
    to: &peer_manager::testonly::ActorHandler,
    recv_tier: tcp::Tier,
) {
    let mut events = to.events.from_now();
    let want = send_tier1_message(rng, clock, from, to).await.expect("routing info not available");
    let got = events
        .recv_until(|ev| match ev {
            Event::MessageProcessed(tier, PeerMessage::Routed(got)) if tier == recv_tier => {
                Some(got)
            }
            _ => None,
        })
        .await;
    assert_eq!(from.cfg.node_id(), got.author().clone());
    assert_eq!(want, got.body_owned());
}

/// Send a message over each connection.
async fn test_clique(
    rng: &mut Rng,
    clock: &time::Clock,
    pms: &[&peer_manager::testonly::ActorHandler],
) {
    for from in pms {
        for to in pms {
            if from.cfg.node_id() == to.cfg.node_id() {
                continue;
            }
            send_and_recv_tier1_message(rng, clock, from, to, tcp::Tier::T1).await;
        }
    }
}

// In case a node is its own proxy, it should advertise its address as soon as
// it becomes a TIER1 node.
#[tokio::test]
async fn first_proxy_advertisement() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let pm = start_pm(
        clock.clock(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&pm.cfg]);
    tracing::info!(target:"test", "set_chain_info()");
    // TODO(gprusak): The default config constructed via chain.make_config(),
    // currently returns a validator config with its own server addr in the list of TIER1 proxies.
    // You might want to set it explicitly within this test to not rely on defaults.
    pm.set_chain_info(chain_info).await;
    let got = pm.tier1_advertise_proxies(&clock.clock()).await;
    assert_eq!(
        got.unwrap().proxies,
        vec![PeerAddr { peer_id: pm.cfg.node_id(), addr: **pm.cfg.node_addr.as_ref().unwrap() }]
    );
}

#[tokio::test]
async fn direct_connections() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let mut pms = vec![];
    for _ in 0..5 {
        pms.push(
            start_pm(
                clock.clock(),
                near_store::db::TestDB::new(),
                chain.make_config(rng),
                chain.clone(),
            )
            .await,
        );
    }
    let pms: Vec<_> = pms.iter().collect();

    tracing::info!(target:"test", "connect peers serially");
    for i in 1..pms.len() {
        pms[i - 1].connect_to(&pms[i].peer_info(), tcp::Tier::T2).await;
    }

    tracing::info!(target:"test", "set chain info");
    let chain_info = peer_manager::testonly::make_chain_info(
        &chain,
        &pms.iter().map(|pm| &pm.cfg).collect::<Vec<_>>(),
    );
    for pm in &pms {
        pm.set_chain_info(chain_info.clone()).await;
    }
    tracing::info!(target:"test", "establish connections");
    establish_connections(&clock.clock(), &pms[..]).await;
    tracing::info!(target:"test", "test clique");
    test_clique(rng, &clock.clock(), &pms[..]).await;
}

/// TIER1 messages are delivered while only the trusted TIER1 incoming
/// semaphores of the validators have permits, both over the TIER1 connections
/// which the receiver has dialed and over the ones which the sender has dialed.
#[tokio::test]
async fn tier1_messages_use_only_tier1_incoming_permits() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let mut pms = vec![];
    for _ in 0..3 {
        // The connections have no allowance, so every message needs permits
        // of an incoming semaphore.
        let mut cfg = chain.make_config(rng);
        cfg.incoming_connection_allowance_bytes = 0;
        let pm = start_pm(clock.clock(), near_store::db::TestDB::new(), cfg, chain.clone()).await;
        pms.push(pm);
    }
    let pms: Vec<_> = pms.iter().collect();

    tracing::info!(target:"test", "connect peers serially");
    for i in 1..pms.len() {
        pms[i - 1].connect_to(&pms[i].peer_info(), tcp::Tier::T2).await;
    }

    tracing::info!(target:"test", "set chain info");
    let chain_info = peer_manager::testonly::make_chain_info(
        &chain,
        &pms.iter().map(|pm| &pm.cfg).collect::<Vec<_>>(),
    );
    for pm in &pms {
        pm.set_chain_info(chain_info.clone()).await;
    }
    tracing::info!(target:"test", "establish connections");
    establish_connections(&clock.clock(), &pms[..]).await;

    tracing::info!(target:"test", "take all the incoming permits which are not for TIER1");
    for pm in &pms {
        let semaphores =
            pm.with_state(|s| async move { s.incoming_message_semaphores.clone() }).await;
        let all_permits = INCOMING_SEMAPHORE_PERMITS as u32;
        let untrusted_semaphore = semaphores.untrusted.clone();
        let untrusted_permits = untrusted_semaphore.acquire_many_owned(all_permits).await.unwrap();
        untrusted_permits.forget();
        let outbound_semaphore = semaphores.trusted_outbound.clone();
        let outbound_permits = outbound_semaphore.acquire_many_owned(all_permits).await.unwrap();
        outbound_permits.forget();
    }

    tracing::info!(target:"test", "test clique");
    let clique_timeout = std::time::Duration::from_secs(10);
    let test_clock = clock.clock();
    let clique = test_clique(rng, &test_clock, &pms[..]);
    let clique_result = tokio::time::timeout(clique_timeout, clique).await;
    clique_result.expect("TIER1 messages are not delivered");
}

/// The dialer's first handshake and the registered validator's reply both
/// use TIER1 permits. Approvals can then travel in either direction.
#[tokio_test]
async fn tier1_messages_use_only_tier1_outgoing_permits() {
    let rng = &mut make_rng(921853233);
    let clock = FakeClock::default();
    let chain = Arc::new(Chain::make(&clock, rng, 10));
    // The connections have no allowance, so every message needs permits of
    // an outgoing semaphore.
    let mut a_cfg = chain.make_config(rng);
    a_cfg.outgoing_connection_allowance_bytes = 0;
    let mut b_cfg = chain.make_config(rng);
    b_cfg.outgoing_connection_allowance_bytes = 0;
    let a = start_pm(clock.clock(), TestDB::new(), a_cfg, chain.clone()).await;
    let b = start_pm(clock.clock(), TestDB::new(), b_cfg, chain.clone()).await;
    let info = make_chain_info(&chain, &[&a.cfg, &b.cfg]);
    a.set_chain_info(info.clone()).await;
    b.set_chain_info(info).await;
    let _a_permits = hold_other_outgoing_permits(&a, TrustedTier1).await;
    let _b_permits = hold_other_outgoing_permits(&b, TrustedTier1).await;

    let wait = Duration::from_secs(5);
    timeout(wait, a.connect_to(&b.peer_info(), T1)).await.expect("handshake stalled");
    for (from, to) in [(&a, &b), (&b, &a)] {
        let mut events = to.events.from_now();
        let signer = from.cfg.validator.signer.get().unwrap();
        let body: TieredMessageBody =
            T1MessageBody::BlockApproval(make_block_approval(rng, signer.as_ref())).into();
        let target = to.cfg.node_id();
        let msg =
            RawRoutedMessage { target: PeerIdOrHash::PeerId(target.clone()), body: body.clone() };
        let now = clock.clock();
        from.with_state_and_transport(move |state, transport| async move {
            let signed = PeerMessage::Routed(state.sign_message(&now, msg));
            assert!(transport.send_message(T1, target, Arc::new(signed)));
        })
        .await;
        timeout(
            wait,
            events.recv_until(|event| match event {
                Event::MessageProcessed(T1, PeerMessage::Routed(got)) if got.body() == &body => {
                    Some(())
                }
                _ => None,
            }),
        )
        .await
        .expect("approval stalled");
    }
}

/// Test which spawns N validators, each with 1 proxy.
/// All the nodes are connected in TIER2 star topology.
/// Then all validators connect to the proxy of each other validator.
#[tokio::test]
async fn proxy_connections() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    const N: usize = 5;

    let mut proxies = vec![];
    for _ in 0..N {
        proxies.push(
            start_pm(
                clock.clock(),
                near_store::db::TestDB::new(),
                chain.make_config(rng),
                chain.clone(),
            )
            .await,
        );
    }
    let proxies: Vec<_> = proxies.iter().collect();

    let mut validators = vec![];
    for i in 0..N {
        let mut cfg = chain.make_config(rng);
        cfg.validator.proxies = config::ValidatorProxies::Static(vec![PeerAddr {
            peer_id: proxies[i].cfg.node_id(),
            addr: **proxies[i].cfg.node_addr.as_ref().unwrap(),
        }]);
        validators
            .push(start_pm(clock.clock(), near_store::db::TestDB::new(), cfg, chain.clone()).await);
    }
    let validators: Vec<_> = validators.iter().collect();

    // Connect validators and proxies in a star topology. Any connected graph would do.
    let hub = start_pm(
        clock.clock(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;
    for pm in &validators {
        pm.connect_to(&hub.peer_info(), tcp::Tier::T2).await;
    }
    for pm in &proxies {
        pm.connect_to(&hub.peer_info(), tcp::Tier::T2).await;
    }

    let mut all = vec![];
    all.extend(validators.clone());
    all.extend(proxies.clone());
    all.push(&hub);

    let chain_info = peer_manager::testonly::make_chain_info(
        &chain,
        &validators.iter().map(|pm| &pm.cfg).collect::<Vec<_>>(),
    );
    for pm in &all {
        pm.set_chain_info(chain_info.clone()).await;
    }
    establish_connections(&clock.clock(), &all[..]).await;
    test_clique(rng, &clock.clock(), &validators[..]).await;
}

#[tokio::test]
async fn account_keys_change() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    let v0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v2 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let hub = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    hub.connect_to(&v0.peer_info(), tcp::Tier::T2).await;
    hub.connect_to(&v1.peer_info(), tcp::Tier::T2).await;
    hub.connect_to(&v2.peer_info(), tcp::Tier::T2).await;

    // TIER1 nodes in 1st epoch are {v0,v1}.
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg, &v1.cfg]);
    for pm in [&v0, &v1, &v2, &hub] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    establish_connections(&clock.clock(), &[&v0, &v1, &v2, &hub]).await;
    test_clique(rng, &clock.clock(), &[&v0, &v1]).await;

    // TIER1 nodes in 2nd epoch are {v0,v2}.
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg, &v2.cfg]);
    for pm in [&v0, &v1, &v2, &hub] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    establish_connections(&clock.clock(), &[&v0, &v1, &v2, &hub]).await;
    test_clique(rng, &clock.clock(), &[&v0, &v2]).await;

    drop(v0);
    drop(v1);
    drop(v2);
    drop(hub);
}

// Let's say that a validator has 2 proxies configured. At first proxy0 is available and proxy1 is not,
// then proxy1 is available and proxy0 is not. In both situations validator should be reachable,
// as long as it manages to advertise the currently available proxy and the TIER1 nodes connect to
// that proxy.
#[allow(clippy::large_stack_frames)]
#[tokio::test]
async fn proxy_change() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    // v0 has proxies {p0,p1}
    // v1 has no proxies.
    let p0cfg = chain.make_config(rng);
    let p1cfg = chain.make_config(rng);
    let mut v0cfg = chain.make_config(rng);
    v0cfg.validator.proxies = config::ValidatorProxies::Static(vec![
        PeerAddr { peer_id: p0cfg.node_id(), addr: **p0cfg.node_addr.as_ref().unwrap() },
        PeerAddr { peer_id: p1cfg.node_id(), addr: **p1cfg.node_addr.as_ref().unwrap() },
    ]);
    let mut v1cfg = chain.make_config(rng);
    v1cfg.validator.proxies = config::ValidatorProxies::Static(vec![]);

    tracing::info!(target:"test", "start all nodes");
    let p0 = start_pm(clock.clock(), TestDB::new(), p0cfg.clone(), chain.clone()).await;
    let p1 = start_pm(clock.clock(), TestDB::new(), p1cfg.clone(), chain.clone()).await;
    let v0 = start_pm(clock.clock(), TestDB::new(), v0cfg.clone(), chain.clone()).await;
    let v1 = start_pm(clock.clock(), TestDB::new(), v1cfg.clone(), chain.clone()).await;
    let hub = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    hub.connect_to(&p0.peer_info(), tcp::Tier::T2).await;
    hub.connect_to(&p1.peer_info(), tcp::Tier::T2).await;
    hub.connect_to(&v0.peer_info(), tcp::Tier::T2).await;
    hub.connect_to(&v1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "p0 goes down");
    drop(p0);
    tracing::info!(target:"test", "remaining nodes learn that [v0,v1] are TIER1 nodes");
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg, &v1.cfg]);
    for pm in [&v0, &v1, &p1, &hub] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    tracing::info!(target:"test", "TIER1 connections get established: v0 -> p1 <- v1");
    establish_connections(&clock.clock(), &[&v0, &v1, &p1, &hub]).await;
    tracing::info!(target:"test", "send message v1 -> v0 over tier1");
    send_and_recv_tier1_message(rng, &clock.clock(), &v1, &v0, tcp::Tier::T1).await;

    // Advance time, so that the new AccountsData has newer timestamp.
    clock.advance(time::Duration::hours(1));

    tracing::info!(target:"test", "p1 goes down");
    drop(p1);
    tracing::info!(target:"test", "p0 goes up and learns that [v0,v1] are TIER1 nodes");
    let p0 = start_pm(clock.clock(), TestDB::new(), p0cfg.clone(), chain.clone()).await;
    p0.set_chain_info(chain_info).await;
    hub.connect_to(&p0.peer_info(), tcp::Tier::T2).await;
    tracing::info!(target:"test", "TIER1 connections get established: v0 -> p0 <- v1");
    establish_connections(&clock.clock(), &[&v0, &v1, &p0, &hub]).await;
    tracing::info!(target:"test", "send message v1 -> v0 over tier1");
    send_and_recv_tier1_message(rng, &clock.clock(), &v1, &v0, tcp::Tier::T1).await;

    drop(hub);
    drop(v0);
    drop(v1);
    drop(p0);
}

// When a node leaves the TIER1 set, a TIER1 node closes its TIER1 connection
// to that node and keeps the TIER2 connection between them.
#[tokio::test]
async fn leaving_tier1_keeps_tier2_connection() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();

    let v0 = start_pm(clock.clone(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v1 = start_pm(clock.clone(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v1_id = v1.cfg.node_id();
    let tier2_stream = v0.connect_to(&v1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "v0 and v1 are TIER1 nodes and connect over TIER1");
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg, &v1.cfg]);
    for pm in [&v0, &v1] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    establish_connections(&clock, &[&v0, &v1]).await;
    assert!(v0.tcp.tier1.load().ready.contains_key(&v1_id));

    tracing::info!(target:"test", "v1 leaves the TIER1 set, so v0 closes its TIER1 connection to v1");
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg]);
    for pm in [&v0, &v1] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    let mut events = v0.events.from_now();
    v0.tier1_connect(&clock).await;
    while v0.tcp.tier1.load().ready.contains_key(&v1_id) {
        events
            .recv_until(|ev| match ev {
                Event::ConnectionClosed(_) => Some(()),
                _ => None,
            })
            .await;
    }

    tracing::info!(target:"test", "v0 exchanges a PeersRequest and PeersResponse with v1 over TIER2");
    // Each connection handles its messages in order, so a close of the TIER2
    // connection issued by tier1_connect() takes effect before this request.
    let mut events = v0.events.from_now();
    let sent = v0
        .with_state_and_transport(move |_, transport| async move {
            let msg =
                PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });
            transport.send_message(tcp::Tier::T2, v1_id, Arc::new(msg))
        })
        .await;
    assert!(sent, "v0 has no TIER2 connection to v1");
    events
        .recv_until(|ev| match ev {
            Event::MessageProcessed(tcp::Tier::T2, PeerMessage::PeersResponse(_)) => Some(()),
            Event::ConnectionClosed(ev) if ev.stream_id == tier2_stream => {
                panic!("the TIER2 connection closed: {}", ev.reason)
            }
            _ => None,
        })
        .await;
}

// Banning a peer whose only connection to this node is over TIER1 closes that
// connection and records the ban.
#[tokio::test]
async fn ban_closes_tier1_connection() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();

    let v0 = start_pm(clock.clone(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v1 = start_pm(clock.clone(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v1_id = v1.cfg.node_id();
    v0.connect_to(&v1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "v0 and v1 are TIER1 nodes and connect over TIER1");
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg, &v1.cfg]);
    for pm in [&v0, &v1] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    establish_connections(&clock, &[&v0, &v1]).await;
    assert!(v0.tcp.tier1.load().ready.contains_key(&v1_id));

    tracing::info!(target:"test", "the TIER2 connection between v0 and v1 closes");
    let mut events = v0.events.from_now();
    v0.disconnect(&v1_id).await;
    events
        .recv_until(|ev| match ev {
            Event::ConnectionClosed(_) => Some(()),
            _ => None,
        })
        .await;
    assert!(!v0.tcp.tier2.load().ready.contains_key(&v1_id));
    assert!(v0.tcp.tier1.load().ready.contains_key(&v1_id));

    tracing::info!(target:"test", "v0 bans v1 and closes its TIER1 connection to v1");
    let reason = ReasonForBan::Abusive;
    let mut events = v0.events.from_now();
    v0.disconnect_and_ban(&clock, &v1_id, reason).await;
    events
        .recv_until(|ev| match ev {
            Event::ConnectionClosed(ev) if ev.reason == ClosingReason::Ban(reason) => Some(()),
            _ => None,
        })
        .await;
    assert!(!v0.tcp.tier1.load().ready.contains_key(&v1_id));
    assert!(v0.with_state(move |s| async move { s.peer_store.is_banned(&v1_id) }).await);
}

// A ban for a message received over TIER2 closes the peer's TIER1 connection
// too, and records the ban.
#[tokio::test]
async fn ban_on_tier2_closes_tier1_connection() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();

    let v0 = start_pm(clock.clone(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v1 = start_pm(clock.clone(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let v0_id = v0.cfg.node_id();
    let v1_id = v1.cfg.node_id();
    v0.connect_to(&v1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "v0 and v1 are TIER1 nodes and connect over TIER1");
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&v0.cfg, &v1.cfg]);
    for pm in [&v0, &v1] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    establish_connections(&clock, &[&v0, &v1]).await;
    assert!(v0.tcp.tier1.load().ready.contains_key(&v1_id));

    tracing::info!(target:"test", "v1 sends v0 a PeersResponse over the size limit");
    let peers = (0..=PEERS_RESPONSE_MAX_PEERS).map(|_| data::make_peer_info(rng)).collect();
    let msg = PeerMessage::PeersResponse(PeersResponse { peers, direct_peers: vec![] });
    let mut events = v0.events.from_now();
    let sent = v1
        .with_state_and_transport(move |_, transport| async move {
            transport.send_message(tcp::Tier::T2, v0_id, Arc::new(msg))
        })
        .await;
    assert!(sent, "v1 has no TIER2 connection to v0");

    tracing::info!(target:"test", "v0 bans v1 and closes its TIER1 and TIER2 connections to v1");
    while v0.tcp.tier1.load().ready.contains_key(&v1_id)
        || v0.tcp.tier2.load().ready.contains_key(&v1_id)
    {
        events
            .recv_until(|ev| match ev {
                Event::ConnectionClosed(_) => Some(()),
                _ => None,
            })
            .await;
    }
    assert!(v0.with_state(move |s| async move { s.peer_store.is_banned(&v1_id) }).await);
}

#[tokio::test]
async fn tier2_routing_using_accounts_data() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    tracing::info!(target:"test", "start 2 nodes and connect them");
    let pm0 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    let pm1 = start_pm(clock.clock(), TestDB::new(), chain.make_config(rng), chain.clone()).await;
    pm0.connect_to(&pm1.peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "try to send a routed message pm0 -> pm1 over tier2");
    // It should fail due to missing routing information: AccountData is not broadcasted by
    // default in tests.
    // TODO(gprusak): send_tier1_message sends an Approval message, which is not a valid message to
    // be sent from a non-TIER1 node. Make it more realistic by sending a Transaction message.
    assert!(send_tier1_message(rng, &clock.clock(), &pm0, &pm1).await.is_none());

    tracing::info!(target:"test", "propagate accounts data");
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&pm1.cfg]);
    for pm in [&pm0, &pm1] {
        pm.set_chain_info(chain_info.clone()).await;
    }
    let data: HashSet<_> = pm1.tier1_advertise_proxies(&clock.clock()).await.into_iter().collect();
    pm0.wait_for_accounts_data(&data).await;

    tracing::info!(target:"test", "send a routed message pm0 -> pm1 over tier2");
    send_and_recv_tier1_message(rng, &clock.clock(), &pm0, &pm1, tcp::Tier::T2).await;
}

#[tokio::test]
async fn stun_self_discovery() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    tracing::info!(target:"test", "configure tier1 self discovery to use 2 local stun servers");
    let stun_server1 = stun::testonly::Server::new().await;
    let stun_server2 = stun::testonly::Server::new().await;
    let mut cfg = chain.make_config(rng);
    cfg.validator.proxies = config::ValidatorProxies::Dynamic(vec![
        stun_server1.addr().to_string(),
        stun_server2.addr().to_string(),
    ]);

    tracing::info!(target:"test", "spawn a node and advertize account data");
    let pm = start_pm(clock.clock(), TestDB::new(), cfg, chain.clone()).await;
    let chain_info = peer_manager::testonly::make_chain_info(&chain, &[&pm.cfg]);
    pm.set_chain_info(chain_info).await;
    let got = pm.tier1_advertise_proxies(&clock.clock()).await.unwrap();
    let want = vec![PeerAddr { peer_id: pm.cfg.node_id(), addr: *pm.cfg.node_addr.unwrap() }];
    assert_eq!(want, got.proxies);

    tracing::info!(target:"test", "close the stun servers");
    drop(pm);
    stun_server1.close().await;
    stun_server2.close().await;
}
