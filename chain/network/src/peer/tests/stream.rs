use crate::auto_stop::AutoStopActor;
use crate::concurrency::outgoing_queue_limiter::OutgoingPermit;
use crate::config::DEFAULT_MAX_WRITE_BUFFER_CAPACITY_BYTES;
use crate::network_protocol::testonly as data;
use crate::network_protocol::{Disconnect, Encoding, PeerMessage, PeersRequest};
use crate::peer::stream::{self, IncomingMessage, OutgoingMessage, PeerStream};
use crate::peer_manager::network_state::INCOMING_SEMAPHORE_PERMITS;
use crate::tcp;
use crate::testonly::make_rng;
use near_async::messaging::{IntoAsyncSender, IntoSender};
use near_async::tokio::TokioRuntimeHandle;
use near_async::{ActorSystem, messaging, time};
use rand::Rng as _;
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};

struct Actor {
    handle: TokioRuntimeHandle<Self>,
    queue_send: mpsc::UnboundedSender<IncomingMessage>,
}

impl messaging::Actor for Actor {}

impl messaging::Handler<IncomingMessage> for Actor {
    fn handle(&mut self, msg: IncomingMessage) {
        self.queue_send.send(msg).ok().unwrap();
    }
}

impl messaging::Handler<stream::Error> for Actor {
    fn handle(&mut self, _err: stream::Error) {
        self.handle.stop();
    }
}

struct Handler {
    stream: PeerStream,
    queue_recv: mpsc::UnboundedReceiver<IncomingMessage>,
    _system: AutoStopActor<Actor>,
}

impl Handler {
    fn send(&self, msg: &PeerMessage, encoding: Encoding) {
        let (header, body) = msg.serialize_with_encoding(encoding).unwrap();
        self.send_raw(header, body);
    }

    fn send_raw(&self, header: Option<Vec<u8>>, body: Vec<u8>) {
        self.stream.send(OutgoingMessage {
            header,
            body,
            _permit: OutgoingPermit::fake_for_test(),
        });
    }

    async fn recv(&mut self) -> IncomingMessage {
        self.queue_recv.recv().await.unwrap()
    }
}

impl Actor {
    fn spawn(actor_system: ActorSystem, s: tcp::Stream) -> Handler {
        let (queue_send, queue_recv) = mpsc::unbounded_channel();
        let builder = actor_system.new_tokio_builder();
        let handle = builder.handle();
        let stream = PeerStream::spawn(
            time::Clock::real(),
            handle.clone().into_sender(),
            handle.clone().into_async_sender(),
            &*handle.future_spawner(),
            s,
            Arc::default(),
            Arc::default(),
            Arc::new(Semaphore::new(INCOMING_SEMAPHORE_PERMITS)),
            &[Encoding::Borsh, Encoding::Proto],
            DEFAULT_MAX_WRITE_BUFFER_CAPACITY_BYTES,
        );
        let actor = Actor { handle: handle.clone(), queue_send };
        builder.spawn_tokio_actor(actor);
        Handler { stream, queue_recv, _system: AutoStopActor(handle) }
    }
}

#[tokio::test]
async fn send_recv() {
    let mut rng = make_rng(98324532);
    for encoding in [Encoding::Borsh, Encoding::Proto] {
        let (s1, s2) = tcp::Stream::loopback(data::make_peer_id(&mut rng), tcp::Tier::T2).await;
        let actor_system = ActorSystem::new();
        let a1 = Actor::spawn(actor_system.clone(), s1);
        let mut a2 = Actor::spawn(actor_system, s2);

        for _ in 0..5 {
            let n = rng.gen_range(1..10);
            let msgs: Vec<PeerMessage> = (0..n)
                .map(|_| {
                    let hashes = rng.gen_range(1..300);
                    PeerMessage::BlockHeadersRequest(
                        (0..hashes).map(|_| data::make_hash(&mut rng)).collect(),
                    )
                })
                .collect();
            for msg in &msgs {
                a1.send(msg, encoding);
            }
            for want in &msgs {
                let got = a2.recv().await;
                assert_eq!(got.encoding, encoding);
                assert_eq!(&got.body, want);
            }
        }
    }
}

/// A node which supports both encodings sends its first handshake in borsh and then in
/// protobuf. The receiver of the borsh handshake ignores the protobuf copy.
#[tokio::test]
async fn skip_protobuf_copy_of_borsh_handshake() {
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();
    let chain = data::Chain::make(&mut clock, &mut rng, 2);
    let handshake = PeerMessage::Tier2Handshake(data::make_handshake(&mut rng, &chain));
    let msg = PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });

    let (s1, s2) = tcp::Stream::loopback(data::make_peer_id(&mut rng), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let a1 = Actor::spawn(actor_system.clone(), s1);
    let mut a2 = Actor::spawn(actor_system, s2);

    a1.send(&handshake, Encoding::Borsh);
    a1.send(&handshake, Encoding::Proto);
    a1.send(&msg, Encoding::Borsh);

    let got = a2.recv().await;
    assert_eq!(got.encoding, Encoding::Borsh);
    assert_eq!(got.body, handshake);
    // The protobuf copy of the handshake is skipped.
    let got = a2.recv().await;
    assert_eq!(got.encoding, Encoding::Borsh);
    assert_eq!(got.body, msg);
}

/// A frame which does not parse as a borsh header is treated as a protobuf-encoded message.
/// Messages which can't be parsed are dropped.
#[tokio::test]
async fn non_borsh_first_frame_is_treated_as_protobuf() {
    let mut rng = make_rng(89028037453);
    let msg = PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });

    let (s1, s2) = tcp::Stream::loopback(data::make_peer_id(&mut rng), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let a1 = Actor::spawn(actor_system.clone(), s1);
    let mut a2 = Actor::spawn(actor_system, s2);

    // Parses neither as a borsh header nor as a protobuf message.
    a1.send_raw(None, vec![0]);
    a1.send(&msg, Encoding::Proto);

    let got = a2.recv().await;
    assert_eq!(got.encoding, Encoding::Proto);
    assert_eq!(got.body, msg);
}

/// A borsh-encoded body which can't be deserialized is a network protocol violation, which
/// closes the connection.
#[tokio::test]
async fn invalid_borsh_body_closes_connection() {
    let mut rng = make_rng(89028037453);
    let msg = PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });

    let (s1, s2) = tcp::Stream::loopback(data::make_peer_id(&mut rng), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let a1 = Actor::spawn(actor_system.clone(), s1);
    let mut a2 = Actor::spawn(actor_system, s2);

    // Borsh rejects trailing bytes.
    let (header, mut body) = msg.serialize_with_encoding(Encoding::Borsh).unwrap();
    body.push(0);
    a1.send_raw(header, body);
    a1.send(&msg, Encoding::Borsh);

    // The actor stops on the error, so no message is received.
    assert!(a2.queue_recv.recv().await.is_none());
}

/// A borsh-encoded body which doesn't match the kind in its header is a network protocol
/// violation, which closes the connection.
#[tokio::test]
async fn header_kind_mismatch_closes_connection() {
    let mut rng = make_rng(89028037453);
    let msg = PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });
    let other = PeerMessage::Disconnect(Disconnect { remove_from_connection_store: false });

    let (s1, s2) = tcp::Stream::loopback(data::make_peer_id(&mut rng), tcp::Tier::T2).await;
    let actor_system = ActorSystem::new();
    let a1 = Actor::spawn(actor_system.clone(), s1);
    let mut a2 = Actor::spawn(actor_system, s2);

    let (header, _) = other.serialize_with_encoding(Encoding::Borsh).unwrap();
    let (_, body) = msg.serialize_with_encoding(Encoding::Borsh).unwrap();
    a1.send_raw(header, body);
    a1.send(&msg, Encoding::Borsh);

    // The actor stops on the error, so no message is received.
    assert!(a2.queue_recv.recv().await.is_none());
}
