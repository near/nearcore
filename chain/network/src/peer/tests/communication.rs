use crate::broadcast;
use crate::config::{DecodeMemoryLimits, PEERS_RESPONSE_MAX_PEERS};
use crate::network_protocol::testonly as data;
use crate::network_protocol::{
    Encoding, Handshake, HandshakeFailureReason, PartialEdgeInfo, PeerMessage, PeerMessageKind,
    PeersRequest, PeersResponse, T2MessageBody,
};
use crate::peer::peer_actor::ClosingReason;
use crate::peer::testonly::{PeerConfig, PeerHandle};
use crate::peer_manager::peer_manager_actor::Event;
use crate::tcp;
use crate::testonly::make_rng;
use crate::testonly::stream::Stream;
use crate::types::{
    Edge, PartialEncodedChunkRequestMsg, PartialEncodedChunkResponseMsg, ReasonForBan,
};
use assert_matches::assert_matches;
use near_async::{ActorSystem, time};
use near_crypto::InMemorySigner;
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::AccountId;
use near_primitives::version::{MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION};
use std::sync::Arc;
use std::time::Duration;

#[allow(clippy::large_stack_frames)]
#[tokio::test]
async fn test_peer_communication() -> anyhow::Result<()> {
    init_test_logger();
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();

    let chain = Arc::new(data::Chain::make(&mut clock, &mut rng, 12));
    let inbound_cfg = PeerConfig { chain: chain.clone(), network: chain.make_config(&mut rng) };
    let outbound_cfg = PeerConfig { chain: chain.clone(), network: chain.make_config(&mut rng) };
    let (outbound_stream, inbound_stream) =
        tcp::Stream::loopback(inbound_cfg.id(), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let mut inbound = PeerHandle::start_endpoint(
        clock.clock(),
        actor_system.clone(),
        inbound_cfg,
        inbound_stream,
    );
    let mut outbound =
        PeerHandle::start_endpoint(clock.clock(), actor_system, outbound_cfg, outbound_stream);

    outbound.complete_handshake().await;
    inbound.complete_handshake().await;

    let message_processed = |want| {
        move |ev| match ev {
            Event::MessageProcessed(_, got) if got == want => Some(()),
            _ => None,
        }
    };

    tracing::info!(target:"test", "request update nonce");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::RequestUpdateNonce(PartialEdgeInfo::new(
        &outbound.cfg.network.node_id(),
        &inbound.cfg.network.node_id(),
        clock.now_utc().unix_timestamp() as u64,
        &outbound.cfg.network.node_key,
    ));
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "peers request");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "peers response");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::PeersResponse(PeersResponse {
        peers: (0..5).map(|_| data::make_peer_info(&mut rng)).collect(),
        direct_peers: vec![],
    });
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "block request");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::BlockRequest(*chain.blocks[5].hash());
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target: "test", "block");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::Block(chain.blocks[5].clone());
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "block headers request");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::BlockHeadersRequest(chain.blocks.iter().map(|b| *b.hash()).collect());
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "block headers");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::BlockHeaders(chain.get_block_headers().map(Into::into).collect());
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "sync routing table");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::SyncRoutingTable(data::make_routing_table(&mut rng));
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "partial encoded chunk request");
    let mut events = inbound.events.from_now();
    let want = PeerMessage::Routed(Box::new(
        outbound.routed_message(
            T2MessageBody::PartialEncodedChunkRequest(PartialEncodedChunkRequestMsg {
                chunk_hash: chain.blocks[5].chunks()[2].chunk_hash().clone(),
                part_ords: vec![],
                tracking_shards: Default::default(),
            })
            .into(),
            inbound.cfg.id(),
            1, // ttl
            Some(clock.now_utc()),
        ),
    ));
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target:"test", "partial encoded chunk response");
    let mut events = inbound.events.from_now();
    let want_hash = chain.blocks[3].chunks()[0].chunk_hash().clone();
    let want_parts = data::make_chunk_parts(chain.chunks[&want_hash].clone());
    let want = PeerMessage::Routed(Box::new(
        outbound.routed_message(
            T2MessageBody::PartialEncodedChunkResponse(PartialEncodedChunkResponseMsg {
                chunk_hash: want_hash,
                parts: want_parts.clone(),
                receipts: vec![],
            })
            .into(),
            inbound.cfg.id(),
            1, // ttl
            Some(clock.now_utc()),
        ),
    ));
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    tracing::info!(target: "test", "transaction");
    let mut events = inbound.events.from_now();
    let want = data::make_signed_transaction(&mut rng);
    let want = PeerMessage::Transaction(want);
    outbound.send(want.clone()).await;
    events.recv_until(message_processed(want)).await;

    // TODO:
    // LastEdge, HandshakeFailure, Disconnect - affect the state of the PeerActor and are
    // observable only under specific conditions.
    Ok(())
}

#[tokio::test]
async fn test_request_update_nonce_rejects_invalid_nonce() -> anyhow::Result<()> {
    init_test_logger();
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();

    let chain = Arc::new(data::Chain::make(&mut clock, &mut rng, 12));
    let inbound_cfg = PeerConfig { chain: chain.clone(), network: chain.make_config(&mut rng) };
    let outbound_cfg = PeerConfig { chain: chain.clone(), network: chain.make_config(&mut rng) };
    let (outbound_stream, inbound_stream) =
        tcp::Stream::loopback(inbound_cfg.id(), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let mut inbound = PeerHandle::start_endpoint(
        clock.clock(),
        actor_system.clone(),
        inbound_cfg,
        inbound_stream,
    );
    let mut outbound =
        PeerHandle::start_endpoint(clock.clock(), actor_system, outbound_cfg, outbound_stream);

    outbound.complete_handshake().await;
    inbound.complete_handshake().await;

    let mut events = inbound.events.from_now();
    let msg = PeerMessage::RequestUpdateNonce(PartialEdgeInfo::new(
        &outbound.cfg.network.node_id(),
        &inbound.cfg.network.node_id(),
        u64::MAX,
        &outbound.cfg.network.node_key,
    ));
    outbound.send(msg).await;

    events
        .recv_until(|ev| match ev {
            Event::ConnectionClosed(ev)
                if ev.reason == ClosingReason::Ban(ReasonForBan::InvalidEdge) =>
            {
                Some(())
            }
            _ => None,
        })
        .await;

    Ok(())
}

#[tokio::test]
async fn test_oversized_peers_response_bans_without_adding_to_peer_store() -> anyhow::Result<()> {
    init_test_logger();
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();

    let chain = Arc::new(data::Chain::make(&mut clock, &mut rng, 12));
    let inbound_cfg = PeerConfig { chain: chain.clone(), network: chain.make_config(&mut rng) };
    let outbound_cfg = PeerConfig { chain: chain.clone(), network: chain.make_config(&mut rng) };
    let (outbound_stream, inbound_stream) =
        tcp::Stream::loopback(inbound_cfg.id(), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let mut inbound = PeerHandle::start_endpoint(
        clock.clock(),
        actor_system.clone(),
        inbound_cfg,
        inbound_stream,
    );
    let mut outbound =
        PeerHandle::start_endpoint(clock.clock(), actor_system, outbound_cfg, outbound_stream);

    outbound.complete_handshake().await;
    inbound.complete_handshake().await;

    let store_size_before = inbound.network_state.peer_store.len();

    let fake_peers: Vec<_> =
        (0..PEERS_RESPONSE_MAX_PEERS + 1).map(|_| data::make_peer_info(&mut rng)).collect();
    let msg = PeerMessage::PeersResponse(PeersResponse { peers: fake_peers, direct_peers: vec![] });

    let mut events = inbound.events.from_now();
    outbound.send(msg).await;

    events
        .recv_until(|ev| match ev {
            Event::ConnectionClosed(ev)
                if ev.reason == ClosingReason::Ban(ReasonForBan::Abusive) =>
            {
                Some(())
            }
            _ => None,
        })
        .await;

    assert_eq!(
        inbound.network_state.peer_store.len(),
        store_size_before,
        "peer store should not be modified by an oversized PeersResponse"
    );
    Ok(())
}

#[tokio::test]
// Verifies that HandshakeFailures are served correctly.
async fn test_handshake() {
    for encoding in [Encoding::Proto, Encoding::Borsh] {
        test_handshake_with_encoding(encoding).await;
    }
}

async fn test_handshake_with_encoding(encoding: Encoding) {
    init_test_logger();
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();

    let chain = Arc::new(data::Chain::make(&mut clock, &mut rng, 12));
    let inbound_cfg = PeerConfig { network: chain.make_config(&mut rng), chain: chain.clone() };
    let outbound_cfg = PeerConfig { network: chain.make_config(&mut rng), chain: chain.clone() };
    let (outbound_stream, inbound_stream) =
        tcp::Stream::loopback(inbound_cfg.id(), tcp::Tier::T2).await;
    let inbound =
        PeerHandle::start_endpoint(clock.clock(), ActorSystem::new(), inbound_cfg, inbound_stream);
    let outbound_port = outbound_stream.local_addr.port();
    let mut outbound = Stream::new_with_encoding(outbound_stream, encoding);

    // Send too old PROTOCOL_VERSION, expect ProtocolVersionMismatch
    let mut handshake = Handshake {
        protocol_version: MIN_SUPPORTED_PROTOCOL_VERSION - 1,
        oldest_supported_version: MIN_SUPPORTED_PROTOCOL_VERSION - 1,
        sender_peer_id: outbound_cfg.id(),
        target_peer_id: inbound.cfg.id(),
        sender_listen_port: Some(outbound_port),
        sender_chain_info: outbound_cfg.chain.get_peer_chain_info(),
        partial_edge_info: outbound_cfg
            .partial_edge_info(&inbound.cfg.id(), Edge::create_fresh_nonce(&clock.clock())),
        owned_account: None,
    };
    // We will also introduce chain_id mismatch, but ProtocolVersionMismatch is expected to take priority.
    handshake.sender_chain_info.genesis_id.chain_id = "unknown_chain".to_string();
    outbound.write(&PeerMessage::Tier2Handshake(handshake.clone())).await;
    let resp = outbound.read().await.unwrap();
    assert_matches!(
        resp,
        PeerMessage::HandshakeFailure(_, HandshakeFailureReason::ProtocolVersionMismatch { .. })
    );

    // Send too new PROTOCOL_VERSION, expect ProtocolVersionMismatch
    handshake.protocol_version = PROTOCOL_VERSION + 1;
    handshake.oldest_supported_version = PROTOCOL_VERSION + 1;
    outbound.write(&PeerMessage::Tier2Handshake(handshake.clone())).await;
    let resp = outbound.read().await.unwrap();
    assert_matches!(
        resp,
        PeerMessage::HandshakeFailure(_, HandshakeFailureReason::ProtocolVersionMismatch { .. })
    );

    // Send mismatching chain_id, expect GenesisMismatch.
    // We fix protocol_version, but chain_id is still mismatching.
    handshake.protocol_version = PROTOCOL_VERSION;
    handshake.oldest_supported_version = PROTOCOL_VERSION;
    outbound.write(&PeerMessage::Tier2Handshake(handshake.clone())).await;
    let resp = outbound.read().await.unwrap();
    assert_matches!(
        resp,
        PeerMessage::HandshakeFailure(_, HandshakeFailureReason::GenesisMismatch(_))
    );

    // Send a correct Handshake, expect a matching Handshake response.
    handshake.sender_chain_info = chain.get_peer_chain_info();
    outbound.write(&PeerMessage::Tier2Handshake(handshake.clone())).await;
    let resp = outbound.read().await.unwrap();
    assert_matches!(resp, PeerMessage::Tier2Handshake(_));
}

#[tokio::test]
async fn test_handshake_response() {
    for encoding in [Encoding::Proto, Encoding::Borsh] {
        connect_raw_stream(encoding, DecodeMemoryLimits::default()).await;
    }
}

/// Starts a peer with `decode_memory_limits` and completes a handshake with it over a raw stream
/// which speaks `encoding`.
async fn connect_raw_stream(
    encoding: Encoding,
    decode_memory_limits: DecodeMemoryLimits,
) -> (PeerHandle, Stream) {
    let (mut inbound, mut outbound, handshake) =
        open_raw_stream(encoding, decode_memory_limits).await;
    outbound.write(&handshake).await;
    complete_raw_handshake(&mut inbound, &mut outbound).await;
    (inbound, outbound)
}

/// Starts a peer with `decode_memory_limits` and opens a raw stream to it which speaks
/// `encoding`. Returns the handshake that the stream has to send.
async fn open_raw_stream(
    encoding: Encoding,
    decode_memory_limits: DecodeMemoryLimits,
) -> (PeerHandle, Stream, PeerMessage) {
    init_test_logger();
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();

    let chain = Arc::new(data::Chain::make(&mut clock, &mut rng, 12));
    let mut network = chain.make_config(&mut rng);
    network.decode_memory_limits = decode_memory_limits;
    let inbound_cfg = PeerConfig { network, chain: chain.clone() };
    let outbound_cfg = PeerConfig { network: chain.make_config(&mut rng), chain: chain.clone() };
    let (outbound_stream, inbound_stream) =
        tcp::Stream::loopback(inbound_cfg.id(), tcp::Tier::T2).await;
    let inbound =
        PeerHandle::start_endpoint(clock.clock(), ActorSystem::new(), inbound_cfg, inbound_stream);
    let outbound_port = outbound_stream.local_addr.port();
    let outbound = Stream::new_with_encoding(outbound_stream, encoding);

    let handshake = PeerMessage::Tier2Handshake(Handshake {
        protocol_version: PROTOCOL_VERSION,
        oldest_supported_version: MIN_SUPPORTED_PROTOCOL_VERSION,
        sender_peer_id: outbound_cfg.id(),
        target_peer_id: inbound.cfg.id(),
        sender_listen_port: Some(outbound_port),
        sender_chain_info: chain.get_peer_chain_info(),
        partial_edge_info: outbound_cfg
            .partial_edge_info(&inbound.cfg.id(), Edge::create_fresh_nonce(&clock.clock())),
        owned_account: None,
    });
    assert!(data::decode_charged_bytes(&handshake) <= decode_memory_limits.low_bytes);
    (inbound, outbound, handshake)
}

/// Waits until the handshake written to `outbound` completes.
async fn complete_raw_handshake(inbound: &mut PeerHandle, outbound: &mut Stream) {
    // The inbound side responds with a handshake in the negotiated encoding.
    let resp = outbound.read().await.unwrap();
    assert_matches!(resp, PeerMessage::Tier2Handshake(_));
    inbound.complete_handshake().await;
}

fn peers_request() -> PeerMessage {
    PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None })
}

/// A message of a small kind that is charged much more than the handshake.
fn big_block_headers_request() -> PeerMessage {
    PeerMessage::BlockHeadersRequest(vec![CryptoHash::default(); 10_000])
}

/// A message of a medium kind that is charged much more than the handshake.
fn big_transaction() -> PeerMessage {
    let account_id: AccountId = "test".parse().unwrap();
    let signer = InMemorySigner::test_signer(&account_id);
    let code = vec![0; 10_000];
    PeerMessage::Transaction(SignedTransaction::deploy_contract(
        1,
        &account_id,
        code,
        &signer,
        CryptoHash::default(),
    ))
}

/// Limits under which `msg` is one byte over the limit of small kinds.
fn limits_below(msg: &PeerMessage) -> DecodeMemoryLimits {
    let low_bytes = data::decode_charged_bytes(msg) - 1;
    DecodeMemoryLimits { low_bytes, ..DecodeMemoryLimits::default() }
}

/// Kinds of the messages dropped for exceeding the decode memory limit before `want` is
/// processed. Panics if the connection is closed first.
async fn dropped_before_processed(
    events: &mut broadcast::Receiver<Event>,
    want: &PeerMessage,
) -> Vec<PeerMessageKind> {
    let mut dropped = vec![];
    events
        .recv_until(|ev| match ev {
            Event::DecodeMemoryLimitExceeded(kind) => {
                dropped.push(kind);
                None
            }
            Event::MessageProcessed(_, got) if got == *want => Some(()),
            Event::ConnectionClosed(ev) => panic!("connection closed: {}", ev.reason),
            _ => None,
        })
        .await;
    dropped
}

/// Panics if a message is processed first or the connection stays open for 10 seconds.
async fn closing_reason(events: &mut broadcast::Receiver<Event>) -> ClosingReason {
    let closed = events.recv_until(|ev| match ev {
        Event::ConnectionClosed(ev) => Some(ev.reason),
        Event::MessageProcessed(_, msg) => panic!("message processed: {msg}"),
        _ => None,
    });
    tokio::time::timeout(Duration::from_secs(10), closed).await.expect("connection must close")
}

#[tokio::test]
async fn test_message_over_decode_memory_limit_is_dropped() {
    let (inbound, mut outbound) =
        connect_raw_stream(Encoding::Borsh, limits_below(&big_block_headers_request())).await;
    let mut events = inbound.events.from_now();
    outbound.write(&big_block_headers_request()).await;
    outbound.write(&big_block_headers_request()).await;
    outbound.write(&peers_request()).await;
    assert_eq!(
        dropped_before_processed(&mut events, &peers_request()).await,
        [PeerMessageKind::BlockHeadersRequest; 2]
    );
}

/// Before the handshake completes, a message of any kind gets the limit of small kinds.
#[tokio::test]
async fn test_message_before_handshake_gets_low_limit() {
    let (mut inbound, mut outbound, handshake) =
        open_raw_stream(Encoding::Borsh, limits_below(&big_transaction())).await;
    let mut events = inbound.events.from_now();
    outbound.write(&big_transaction()).await;
    outbound.write(&handshake).await;
    complete_raw_handshake(&mut inbound, &mut outbound).await;
    outbound.write(&big_transaction()).await;
    outbound.write(&peers_request()).await;
    assert_eq!(
        dropped_before_processed(&mut events, &peers_request()).await,
        [PeerMessageKind::Transaction]
    );
}

/// A message sent right after the handshake can arrive while the peer is registering. It gets the
/// limit of its kind, because it is decoded once the peer is ready.
#[tokio::test]
async fn test_message_during_registration_gets_its_limit() {
    let (mut inbound, mut outbound, handshake) =
        open_raw_stream(Encoding::Borsh, limits_below(&big_transaction())).await;
    let mut events = inbound.events.from_now();
    outbound.write(&handshake).await;
    outbound.write(&big_transaction()).await;
    outbound.write(&peers_request()).await;
    complete_raw_handshake(&mut inbound, &mut outbound).await;
    assert_eq!(dropped_before_processed(&mut events, &peers_request()).await, []);
}

#[tokio::test]
async fn test_mismatched_header_kind_closes_connection() {
    let (inbound, mut outbound) =
        connect_raw_stream(Encoding::Borsh, DecodeMemoryLimits::default()).await;
    let mut events = inbound.events.from_now();
    let kind = PeerMessageKind::VersionedStateResponse;
    outbound.write_frames(data::borsh_frames_with_kind(&peers_request(), kind)).await;
    assert_eq!(closing_reason(&mut events).await, ClosingReason::StreamError);
}

/// A body over the limit of its header kind is dropped even if it has a different kind from its
/// header, and the connection stays open.
#[tokio::test]
async fn test_mismatched_over_limit_body_is_dropped() {
    let (inbound, mut outbound) =
        connect_raw_stream(Encoding::Borsh, limits_below(&big_block_headers_request())).await;
    let mut events = inbound.events.from_now();
    let kind = PeerMessageKind::PeersRequest;
    outbound.write_frames(data::borsh_frames_with_kind(&big_block_headers_request(), kind)).await;
    outbound.write(&peers_request()).await;
    assert_eq!(dropped_before_processed(&mut events, &peers_request()).await, [kind]);
}

/// The stream never delivers a borsh message without a header, so the frame is handed to the
/// actor directly.
#[tokio::test]
async fn test_borsh_frame_without_header_closes_connection() {
    let (inbound, _outbound) =
        connect_raw_stream(Encoding::Borsh, DecodeMemoryLimits::default()).await;
    let mut events = inbound.events.from_now();
    let mut frames = peers_request().serialize_with_encoding(Encoding::Borsh);
    frames.header = None;
    inbound.receive_frames(frames).await;
    assert_eq!(closing_reason(&mut events).await, ClosingReason::StreamError);
}
