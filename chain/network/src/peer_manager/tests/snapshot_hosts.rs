use crate::config::NetworkConfig;
use crate::network_protocol::MAX_SHARDS_PER_SNAPSHOT_HOST_INFO;
use crate::network_protocol::SnapshotHostInfo;
use crate::network_protocol::SyncSnapshotHosts;
use crate::peer_manager;
use crate::peer_manager::peer_manager_actor::Event;
use crate::tcp;
use crate::testonly::{AsSet as _, make_rng};
use crate::types::NetworkRequests;
use crate::types::PeerManagerMessageRequest;
use crate::types::PeerMessage;
use crate::types::SnapshotHostEvent;
use crate::{network_protocol::testonly as data, peer::testonly::PeerHandle};
use itertools::Itertools;
use near_async::messaging::CanSendAsync;
use near_async::time;
use near_crypto::SecretKey;
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::types::EpochHeight;
use near_primitives::types::ShardId;
use peer_manager::testonly::FDS_PER_PEER;
use pretty_assertions::assert_eq;
use rand::Rng;
use rand::seq::IteratorRandom;
use std::collections::HashSet;
use std::sync::Arc;

/// Create an instance of SnapshotHostInfo for testing purposes
fn make_snapshot_host_info(
    peer_id: &PeerId,
    secret_key: &SecretKey,
    rng: &mut impl Rng,
) -> Arc<SnapshotHostInfo> {
    let epoch_height: EpochHeight = rng.r#gen::<EpochHeight>();
    let max_shard_id = 32;
    let shards_num: usize = rng.gen_range(1..16);
    let shards = (0..max_shard_id).choose_multiple(rng, shards_num);
    let shards = shards.into_iter().sorted().map(ShardId::new).collect();
    let sync_hash = CryptoHash::hash_borsh(epoch_height);
    let signer = PeerId::new(secret_key.public_key());
    let addr = data::make_addr(rng);
    Arc::new(
        SnapshotHostInfo::new(signer, sync_hash, epoch_height, shards, addr, secret_key)
            .with_peer_id_unchecked(peer_id.clone()),
    )
}

/// Makes the config of a peer manager that advertises snapshots. Hosts advertise snapshots
/// only once they know their public address, so it is configured rather than learned from
/// peers at some point during the test.
fn make_host_config(chain: &data::Chain, rng: &mut impl Rng) -> NetworkConfig {
    let mut cfg = chain.make_config(rng);
    cfg.tier3_public_addr = Some(**cfg.node_addr.as_ref().unwrap());
    cfg
}

/// Used to consume peer events until there's an event of type SyncSnapshotHosts
fn take_sync_snapshot_msg(event: Event) -> Option<SyncSnapshotHosts> {
    match event {
        Event::MessageProcessed(tcp::Tier::T2, PeerMessage::SyncSnapshotHosts(msg)) => Some(msg),
        _ => None,
    }
}

/// Receives events from the given PeerHandle until the desired target_info is found
/// Ignores infos defined in allowed_ignorable_infos. Any other unexpected info will trigger a panic.
async fn wait_for_host_info(
    peer: &mut PeerHandle,
    target_info: &SnapshotHostInfo,
    allowed_ignorable_infos: &[Arc<SnapshotHostInfo>],
) {
    loop {
        let msg = peer.events.recv_until(take_sync_snapshot_msg).await;
        for info in msg.hosts {
            if info.as_ref() == target_info {
                return;
            } else if !allowed_ignorable_infos.contains(&info) {
                panic!("wait_for_host_info: received unexpected SnapshotHostInfo: {:?}", info);
            }
        }
    }
}

/// Test that PeerManager broadcasts SnapshotHostInfo messages to all connected peers
#[allow(clippy::large_stack_frames)]
#[tokio::test]
async fn broadcast() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect a peer, expect initial sync to be empty");
    let peer1_config = chain.make_config(rng);
    let mut peer1 =
        pm.start_inbound(chain.clone(), peer1_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "connect two more peers");
    let peer2_config = chain.make_config(rng);
    let mut peer2 =
        pm.start_inbound(chain.clone(), peer2_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer2.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let mut peer3 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer3.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "send a sync snapshot hosts message from peer1, make sure that all peers receive it");

    let info1 = make_snapshot_host_info(&peer1_config.node_id(), &peer1_config.node_key, rng);

    peer1
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![info1.clone()] }))
        .await;

    let got1 = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(got1.hosts, vec![info1.clone()]);

    let got2 = peer2.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(got2.hosts, vec![info1.clone()]);

    let got3 = peer3.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(got3.hosts, vec![info1.clone()]);

    tracing::info!(target:"test", "connect another peer, make sure that it receives the correct information on joining");
    let mut peer4 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let peer4_sync_msg = peer4.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(peer4_sync_msg.hosts, vec![info1.clone()]);

    tracing::info!(target:"test", "publish another piece of snapshot information, check that it's also broadcasted");
    let info2 = make_snapshot_host_info(&peer2_config.node_id(), &peer2_config.node_key, rng);

    peer2
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![info2.clone()] }))
        .await;

    let got1 = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(got1.hosts, vec![info2.clone()]);

    tracing::info!(target:"test", "connect another peer, check that it receives all of the published information");
    let mut peer5 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let peer5_sync_msg = peer5.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(peer5_sync_msg.hosts.as_set(), vec![info1, info2].as_set());
}

/// Test that a SyncSnapshotHosts message with an invalid signature isn't broadcast by PeerManager.
#[tokio::test]
async fn invalid_signature_not_broadcast() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect peers, expect initial sync to be empty");
    let peer1_config = chain.make_config(rng);
    let mut peer1 =
        pm.start_inbound(chain.clone(), peer1_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let peer2_config = chain.make_config(rng);
    let mut peer2 =
        pm.start_inbound(chain.clone(), peer2_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer2.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let mut peer3 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer3.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "send an invalid sync snapshot hosts message from peer1, one of the host infos has an invalid signature");
    let random_secret_key = SecretKey::from_random(near_crypto::KeyType::ED25519);
    let invalid_info = make_snapshot_host_info(&peer1_config.node_id(), &random_secret_key, rng);

    let ok_info_a = make_snapshot_host_info(&peer1_config.node_id(), &peer1_config.node_key, rng);
    let ok_info_b = make_snapshot_host_info(&peer1_config.node_id(), &peer1_config.node_key, rng);

    let invalid_message = PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts {
        hosts: vec![ok_info_a.clone(), invalid_info, ok_info_b.clone()],
    });
    peer1.send(invalid_message).await;

    tracing::info!(target:"test", "send a valid message from peer2 (as peer1 got banned), it should reach peer3");

    let info2 = make_snapshot_host_info(&peer2_config.node_id(), &peer2_config.node_key, rng);

    peer2
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![info2.clone()] }))
        .await;

    tracing::info!(target:"test", "make sure that only the valid messages are broadcast");

    // Wait until peer2 receives info2. Ignore ok_info_a and ok_info_b,
    // as the PeerManager could accept and broadcast them despite the neighboring invalid_info.
    wait_for_host_info(&mut peer2, &info2, &[ok_info_a, ok_info_b]).await;
}

/// Test that a SnapshotHostInfo message with more shards than allowed isn't broadcast by PeerManager.
#[tokio::test]
async fn too_many_shards_not_broadcast() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect peers, expect initial sync to be empty");
    let peer1_config = chain.make_config(rng);
    let mut peer1 =
        pm.start_inbound(chain.clone(), peer1_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let peer2_config = chain.make_config(rng);
    let mut peer2 =
        pm.start_inbound(chain.clone(), peer2_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer2.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let mut peer3 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer3.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "send an invalid sync snapshot hosts message from peer1, one of the host infos has more shard ids than allowed");
    let too_many_shards: Vec<ShardId> =
        (0..(MAX_SHARDS_PER_SNAPSHOT_HOST_INFO as u64 + 1)).map(Into::into).collect();
    let invalid_info = Arc::new(SnapshotHostInfo::new(
        peer1_config.node_id(),
        CryptoHash::hash_borsh(rng.r#gen::<u64>()),
        rng.r#gen(),
        too_many_shards,
        data::make_addr(rng),
        &peer1_config.node_key,
    ));

    let ok_info_a = make_snapshot_host_info(&peer1_config.node_id(), &peer1_config.node_key, rng);
    let ok_info_b = make_snapshot_host_info(&peer1_config.node_id(), &peer1_config.node_key, rng);

    let invalid_message = PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts {
        hosts: vec![ok_info_a.clone(), invalid_info, ok_info_b.clone()],
    });
    peer1.send(invalid_message).await;

    tracing::info!(target:"test", "send a valid message from peer2 (as peer1 got banned), it should reach peer3");

    let info2 = make_snapshot_host_info(&peer2_config.node_id(), &peer2_config.node_key, rng);

    peer2
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![info2.clone()] }))
        .await;

    tracing::info!(target:"test", "make sure that only valid messages are broadcast");

    // Wait until peer2 receives info2. Ignore ok_info_a and ok_info_b,
    // as the PeerManager could accept and broadcast them despite the neighboring invalid_info.
    wait_for_host_info(&mut peer2, &info2, &[ok_info_a, ok_info_b]).await;
}

/// Test that SyncSnapshotHosts message is propagated between many PeerManager instances.
/// Four peer managers are connected into a ring:
/// [0] - [1]
///  |     |
/// [2] - [3]
/// And then the managers propagate messages among themselves.
#[tokio::test]
async fn propagate() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));

    // Adjust the file descriptors limit, so that we can create many connection in the test.
    const MAX_CONNECTIONS: usize = 2;
    let limit = rlimit::Resource::NOFILE.get().unwrap();
    rlimit::Resource::NOFILE
        .set(std::cmp::min(limit.1, (1000 + 4 * FDS_PER_PEER * MAX_CONNECTIONS) as u64), limit.1)
        .unwrap();

    tracing::info!(target:"test", "create four peer manager instances");
    let mut pms = vec![];
    for _ in 0..4 {
        pms.push(
            peer_manager::testonly::start(
                clock.clock(),
                near_store::db::TestDB::new(),
                make_host_config(&chain, rng),
                chain.clone(),
            )
            .await,
        );
    }

    tracing::info!(target:"test", "connect the four peer managers into a ring");
    // [0] - [1]
    //  |     |
    // [2] - [3]
    pms[0].connect_to(&pms[1].peer_info(), tcp::Tier::T2).await;
    pms[0].connect_to(&pms[2].peer_info(), tcp::Tier::T2).await;
    pms[1].connect_to(&pms[3].peer_info(), tcp::Tier::T2).await;
    pms[2].connect_to(&pms[3].peer_info(), tcp::Tier::T2).await;

    tracing::info!(target:"test", "send a snapshot host info message from peer manager #1");
    let info1 = make_snapshot_host_info(&pms[1].peer_info().id, &pms[1].cfg.node_key, rng);
    let new_epoch_event =
        PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SnapshotHostEvent(
            SnapshotHostEvent::ChainProgressed { epoch_height: info1.epoch_height() },
        ));
    let message = PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SnapshotHostEvent(
        SnapshotHostEvent::SnapshotCreated {
            sync_hash: info1.sync_hash(),
            epoch_height: info1.epoch_height(),
            shards: info1.shards().to_vec(),
        },
    ));
    let _: () = pms[1].actor.send_async(new_epoch_event).await.unwrap();
    let _: () = pms[1].actor.send_async(message).await.unwrap();

    tracing::info!(target:"test", "make sure that the message sent from #1 reaches #2 on the other side of the ring");
    // #1 signs its public address into the info, and the relays preserve it.
    let info1 = Arc::new(SnapshotHostInfo::new(
        info1.peer_id().clone(),
        info1.sync_hash(),
        info1.epoch_height(),
        info1.shards().to_vec(),
        pms[1].cfg.tier3_public_addr.unwrap(),
        &pms[1].cfg.node_key,
    ));
    let want: HashSet<Arc<SnapshotHostInfo>> = std::iter::once(info1).collect();
    pms[2].wait_for_snapshot_hosts(&want).await;
}

/// Send a SyncSnapshotHosts message with very large shard ids.
/// Makes sure that PeerManager processes large shard ids without any problems.
#[tokio::test]
async fn large_shard_id_in_cache() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    tracing::info!(target:"test", "create a peer manager");
    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect a peer");
    let peer1_config = chain.make_config(rng);
    let peer1 = pm.start_inbound(chain.clone(), peer1_config.clone()).await.handshake(clock).await;

    tracing::info!(target:"test", "send a snapshot host info message with very large shard ids");
    let large_shard_id_1 = ShardId::new(u64::MAX - 1);
    let large_shard_id_2 = ShardId::new(u64::MAX);
    let big_shard_info = Arc::new(SnapshotHostInfo::new(
        peer1_config.node_id(),
        CryptoHash::hash_borsh(1234_u64),
        1234,
        vec![ShardId::new(0), ShardId::new(1232232), large_shard_id_1, large_shard_id_2]
            .into_iter()
            .collect(),
        data::make_addr(rng),
        &peer1_config.node_key,
    ));

    peer1
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts {
            hosts: vec![big_shard_info.clone()],
        }))
        .await;

    tracing::info!(target:"test", "make sure that the message is received and processed without any problems");
    let want: HashSet<Arc<SnapshotHostInfo>> = std::iter::once(big_shard_info).collect();
    pm.wait_for_snapshot_hosts(&want).await;
}

// When PeerManager receives a request to share SnapshotHostInfo with more than MAX_SHARDS_PER_SNAPSHOT_HOST_INFO
// shards it should truncate the list of shards to prevent being banned for abusive behavior by other peers.
// Truncation is done by choosing a random subset from the original list of shards.
#[tokio::test]
async fn too_many_shards_truncate() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    tracing::info!(target:"test", "create a single peer manager");
    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        make_host_config(&chain, rng),
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect a peer, expect initial sync message to be empty");
    let mut peer1 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "ask peer manager to send out an invalid sync snapshot hosts message, the info has more shard ids than allowed");
    // Create a list of shards with twice as many shard ids as is allowed
    let too_many_shards: Vec<ShardId> =
        (0..(2 * MAX_SHARDS_PER_SNAPSHOT_HOST_INFO as u64)).map(Into::into).collect();

    let sync_hash = CryptoHash::hash_borsh(rng.r#gen::<u64>());
    let epoch_height: EpochHeight = rng.r#gen();

    let new_epoch_event = PeerManagerMessageRequest::NetworkRequests(
        NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::ChainProgressed { epoch_height }),
    );
    let message = PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SnapshotHostEvent(
        SnapshotHostEvent::SnapshotCreated {
            sync_hash,
            epoch_height,
            shards: too_many_shards.clone(),
        },
    ));

    let _: () = pm.actor.send_async(new_epoch_event).await.unwrap();
    let _: () = pm.actor.send_async(message).await.unwrap();

    tracing::info!(target:"test", "receive the truncated snapshot host info message on peer1, make sure that the contents are correct");
    let msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(msg.hosts.len(), 1);
    let info: &SnapshotHostInfo = &msg.hosts[0];
    assert_eq!(info.peer_id(), &pm.peer_info().id);
    assert_eq!(info.epoch_height(), epoch_height);
    assert_eq!(info.sync_hash(), sync_hash);

    // The list of shards should contain MAX_SHARDS_PER_SNAPSHOT_HOST_INFO randomly sampled, unique shard ids taken from too_many_shards
    assert_eq!(info.shards().len(), MAX_SHARDS_PER_SNAPSHOT_HOST_INFO);
    for &shard_id in info.shards() {
        // Shard ids are taken from the original vector
        let shard_id: usize = shard_id.into();
        assert!(shard_id < 2 * MAX_SHARDS_PER_SNAPSHOT_HOST_INFO);
    }
    // The shard_ids are sorted and unique (no two elements are equal, hence the < condition instead of <=)
    // cspell:ignore twoelems
    assert!(info.shards().windows(2).all(|twoelems| twoelems[0] < twoelems[1]));
    // The list isn't truncated by choosing the first half of the shards vec, it should be chosen randomly.
    // MAX_SHARDS_PER_SNAPSHOT_HOST_INFO is at least 128, so the chance of this check failing due to randomness is extremely low.
    assert_ne!(info.shards(), &too_many_shards[..MAX_SHARDS_PER_SNAPSHOT_HOST_INFO]);
}

/// Test that a SnapshotHostInfo message with no shards isn't broadcast by PeerManager.
#[tokio::test]
async fn no_shards_not_broadcast() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect peers, expect initial sync to be empty");
    let peer1_config = chain.make_config(rng);
    let mut peer1 =
        pm.start_inbound(chain.clone(), peer1_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let peer2_config = chain.make_config(rng);
    let mut peer2 =
        pm.start_inbound(chain.clone(), peer2_config.clone()).await.handshake(clock).await;
    let empty_sync_msg = peer2.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "send an empty sync snapshot host message from peer1, the host info has no shards");
    let no_shards_info = Arc::new(SnapshotHostInfo::new(
        peer1_config.node_id(),
        CryptoHash::hash_borsh(rng.r#gen::<u64>()),
        rng.r#gen(),
        vec![],
        data::make_addr(rng),
        &peer1_config.node_key,
    ));

    let no_shards_message =
        PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![no_shards_info.clone()] });
    peer1.send(no_shards_message).await;

    tracing::info!(target:"test", "send a valid message from peer2");

    let info2 = make_snapshot_host_info(&peer2_config.node_id(), &peer2_config.node_key, rng);

    peer2
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![info2.clone()] }))
        .await;

    tracing::info!(target:"test", "make sure that only valid messages are broadcast");

    // Wait until peer2 receives info2. No other messages should be broadcast.
    wait_for_host_info(&mut peer2, &info2, &[]).await;
}

/// Test that PeerManager forwards only the hosts it stored, and that hosts which got no slot
/// in its cache are neither admitted nor forwarded when they arrive again.
#[tokio::test]
async fn full_cache_forwards_only_stored_hosts() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    let mut pm_config = chain.make_config(rng);
    pm_config.snapshot_hosts.snapshot_hosts_cache_size = 2;
    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        pm_config,
        chain.clone(),
    )
    .await;

    tracing::info!(target:"test", "connect peers, expect initial sync to be empty");
    let mut peer1 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let mut peer2 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer2.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    let addr = data::make_addr(rng);
    let make_info = |key: &SecretKey, epoch_height: EpochHeight| {
        Arc::new(SnapshotHostInfo::new(
            PeerId::new(key.public_key()),
            CryptoHash::hash_borsh(epoch_height),
            epoch_height,
            vec![ShardId::new(0)],
            addr,
            key,
        ))
    };
    let keys = (0..5).map(|_| data::make_secret_key(rng)).collect_vec();
    let hosts = keys.iter().map(|key| make_info(key, 1)).collect_vec();
    let msg = PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: hosts.clone() });
    let mut pm_events = pm.events.from_now();

    tracing::info!(target:"test", "send more hosts than the cache has slots for, only the stored ones are forwarded");
    peer1.send(msg.clone()).await;
    let got = peer2.events.recv_until(take_sync_snapshot_msg).await;
    let want = vec![hosts[0].clone(), hosts[1].clone()];
    assert_eq!(got.hosts.as_set(), want.as_set());
    pm_events.recv_until(|ev| take_sync_snapshot_msg(ev).filter(|m| m.hosts == hosts)).await;

    tracing::info!(target:"test", "send the same hosts again, then renew a stored host");
    peer1.send(msg).await;
    pm_events.recv_until(|ev| take_sync_snapshot_msg(ev).filter(|m| m.hosts == hosts)).await;
    let renewed = make_info(&keys[0], 2);
    peer1
        .send(PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![renewed.clone()] }))
        .await;

    // The renewal is the next host peer2 hears about, so nothing from the repeated message
    // was forwarded.
    wait_for_host_info(&mut peer2, &renewed, &[]).await;
}

/// Test that PeerManager doesn't advertise a snapshot until it knows its own public address.
#[tokio::test]
async fn no_public_addr_not_broadcast() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    tracing::info!(target:"test", "create a peer manager without peers, so that it doesn't know its public address");
    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;
    assert_eq!(pm.with_state(|s| async move { *s.my_public_addr.read() }).await, None);

    tracing::info!(target:"test", "create a snapshot, it must not be advertised");
    let sync_hash = CryptoHash::hash_borsh(rng.r#gen::<u64>());
    let epoch_height: EpochHeight = rng.r#gen();
    let shards = vec![ShardId::new(0)];
    let snapshot_created = || {
        PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SnapshotHostEvent(
            SnapshotHostEvent::SnapshotCreated { sync_hash, epoch_height, shards: shards.clone() },
        ))
    };
    let new_epoch_event = PeerManagerMessageRequest::NetworkRequests(
        NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::ChainProgressed { epoch_height }),
    );
    let _: () = pm.actor.send_async(new_epoch_event).await.unwrap();
    let _: () = pm.actor.send_async(snapshot_created()).await.unwrap();

    tracing::info!(target:"test", "connect a peer, expect initial sync to be empty");
    let mut pm_events = pm.events.from_now();
    let mut peer1 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "learn the public address from the peer, expect the snapshot to be advertised with it");
    pm_events
        .recv_until(|ev| match ev {
            Event::MessageProcessed(tcp::Tier::T2, PeerMessage::PeersResponse(_)) => Some(()),
            _ => None,
        })
        .await;
    // The peer reports the address it dialed.
    let addr = **pm.cfg.node_addr.as_ref().unwrap();
    assert_eq!(pm.with_state(|s| async move { *s.my_public_addr.read() }).await, Some(addr));
    let _: () = pm.actor.send_async(snapshot_created()).await.unwrap();
    let want = SnapshotHostInfo::new(
        pm.peer_info().id,
        sync_hash,
        epoch_height,
        shards,
        addr,
        &pm.cfg.node_key,
    );
    wait_for_host_info(&mut peer1, &want, &[]).await;
}

/// Test that a snapshot created before the public address is known is advertised once the
/// address is learned, without another `SnapshotCreated`. This happens at startup, when the
/// client announces the snapshot it already holds before any peer has voted on the address.
#[tokio::test]
async fn snapshot_advertised_once_public_addr_known() {
    init_test_logger();
    let mut rng = make_rng(921853233);
    let rng = &mut rng;
    let mut clock = time::FakeClock::default();
    let chain = Arc::new(data::Chain::make(&mut clock, rng, 10));
    let clock = clock.clock();
    let clock = &clock;

    tracing::info!(target:"test", "create a peer manager without peers, so that it doesn't know its public address");
    let pm = peer_manager::testonly::start(
        clock.clone(),
        near_store::db::TestDB::new(),
        chain.make_config(rng),
        chain.clone(),
    )
    .await;
    assert_eq!(pm.with_state(|s| async move { *s.my_public_addr.read() }).await, None);

    tracing::info!(target:"test", "create a snapshot once, before the address is known");
    let sync_hash = CryptoHash::hash_borsh(rng.r#gen::<u64>());
    let epoch_height: EpochHeight = rng.r#gen();
    let shards = vec![ShardId::new(0)];
    let new_epoch_event = PeerManagerMessageRequest::NetworkRequests(
        NetworkRequests::SnapshotHostEvent(SnapshotHostEvent::ChainProgressed { epoch_height }),
    );
    let snapshot_created =
        PeerManagerMessageRequest::NetworkRequests(NetworkRequests::SnapshotHostEvent(
            SnapshotHostEvent::SnapshotCreated { sync_hash, epoch_height, shards: shards.clone() },
        ));
    let _: () = pm.actor.send_async(new_epoch_event).await.unwrap();
    let _: () = pm.actor.send_async(snapshot_created).await.unwrap();

    tracing::info!(target:"test", "connect a peer, the peer manager learns its public address from it");
    let mut peer1 =
        pm.start_inbound(chain.clone(), chain.make_config(rng)).await.handshake(clock).await;
    let empty_sync_msg = peer1.events.recv_until(take_sync_snapshot_msg).await;
    assert_eq!(empty_sync_msg.hosts, vec![]);

    tracing::info!(target:"test", "expect the snapshot to be advertised with the learned address");
    // The retry runs on a real timer, so this waits up to `SNAPSHOT_CREATED_RETRY_PERIOD`.
    let addr = **pm.cfg.node_addr.as_ref().unwrap();
    let want = SnapshotHostInfo::new(
        pm.peer_info().id,
        sync_hash,
        epoch_height,
        shards,
        addr,
        &pm.cfg.node_key,
    );
    wait_for_host_info(&mut peer1, &want, &[]).await;
}
