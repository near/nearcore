use crate::accounts_data::AccountDataError;
use crate::concurrency::MessageSemaphoreKind;
use crate::concurrency::atomic_cell::AtomicCell;
use crate::concurrency::outgoing_queue_limiter::OutgoingPermit;
use crate::config::PEERS_RESPONSE_MAX_PEERS;
use crate::network_protocol::{
    Edge, EdgeState, Encoding, MAX_TRACKED_SHARDS_PER_PEER, OwnedAccount, PartialEdgeInfo,
    PeerChainInfoV2, PeerIdOrHash, PeerInfo, PeerMessageFrames, PeerMessageHeader, PeersRequest,
    PeersResponse, RoutingTableUpdate, SnapshotHostInfoVerificationError, SyncAccountsData,
    SyncSnapshotHosts, T2MessageBody, TieredMessageBody, from_unix_nanos, to_unix_nanos,
};
use crate::peer::stream;
use crate::peer::stream::IncomingFrame;
use crate::peer::tracker::Tracker;
use crate::peer_manager::connection;
use crate::peer_manager::network_state::{
    EdgesWithSource, NetworkState, PRUNE_EDGES_AFTER, RoutedAction,
};
#[cfg(test)]
use crate::peer_manager::peer_manager_actor::Event;
use crate::peer_manager::peer_manager_actor::MAX_TIER2_PEERS;
use crate::peer_manager::tcp_transport::TcpTransport;
use crate::private_messages::{RegisterPeerError, SendMessage};
use crate::rate_limits::messages_limits;
use crate::recv_permit::RecvMessagePermit;
use crate::routing::edge::verify_nonce;
use crate::snapshot_hosts::SnapshotHostInfoError;
use crate::stats::metrics;
use crate::tcp;
use crate::types::{
    BlockInfo, Disconnect, Handshake, HandshakeFailureReason, PeerMessage, PeerType, ReasonForBan,
};
use ::time::Duration;
use lru::LruCache;
use near_async::futures::{DelayedActionRunner, DelayedActionRunnerExt, FutureSpawnerExt};
use near_async::messaging::{self, IntoAsyncSender, IntoSender};
use near_async::tokio::TokioRuntimeHandle;
use near_async::{ActorSystem, time};
use near_crypto::Signature;
use near_o11y::log_assert;
use near_o11y::log_assert_fail;
use near_o11y::span_wrapped_msg::SpanWrapped;
use near_primitives::network::PeerId;
use near_primitives::utils::DisplayOption;
use near_primitives::version::{MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION, ProtocolVersion};
use parking_lot::Mutex;
use rand::seq::IteratorRandom;
use rand::thread_rng;
use std::cmp::min;
use std::fmt::Debug;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::Semaphore;
use tracing::Instrument as _;

/// How often to request peers from active peers.
const REQUEST_PEERS_INTERVAL: time::Duration = time::Duration::seconds(60);

/// Maximal allowed UTC clock skew between this node and the peer.
const MAX_CLOCK_SKEW: time::Duration = time::Duration::minutes(30);

/// Limit cache size of 1000 messages
const ROUTED_MESSAGE_CACHE_SIZE: usize = 1000;
/// Duplicated messages will be dropped if routed through the same peer multiple times.
pub(crate) const DROP_DUPLICATED_MESSAGES_PERIOD: time::Duration = time::Duration::milliseconds(50);
/// How often to send the latest block to peers.
const SYNC_LATEST_BLOCK_INTERVAL: time::Duration = time::Duration::seconds(60);
/// How often to perform a full sync of AccountsData with the peer.
const ACCOUNTS_DATA_FULL_SYNC_INTERVAL: time::Duration = time::Duration::minutes(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionClosedEvent {
    pub(crate) stream_id: tcp::StreamId,
    pub(crate) reason: ClosingReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeStartedEvent {
    pub(crate) stream_id: tcp::StreamId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeCompletedEvent {
    pub(crate) stream_id: tcp::StreamId,
    pub(crate) edge: Edge,
    pub(crate) tier: tcp::Tier,
}

#[derive(thiserror::Error, Clone, PartialEq, Eq, Debug)]
pub(crate) enum ClosingReason {
    #[error("too many inbound connections in connecting state")]
    TooManyInbound,
    #[error("outbound not allowed: {0}")]
    OutboundNotAllowed(connection::PoolError),

    #[error("peer banned: {0:?}")]
    Ban(ReasonForBan),
    #[error("handshake failed")]
    HandshakeFailed,
    #[error("rejected by PeerManager: {0:?}")]
    RejectedByPeerManager(RegisterPeerError),
    #[error("stream error")]
    StreamError,
    /// Read through `tcp::Tier::is_allowed()` to see which message types
    /// are allowed for a connection of each tier.
    #[error("Received a message of type not allowed on this connection.")]
    DisallowedMessage,
    #[error("PeerManager requested to close the connection")]
    PeerManagerRequest,
    #[error("Received DisconnectMessage from peer")]
    DisconnectMessage,
    #[error("Peer clock skew exceeded {MAX_CLOCK_SKEW}")]
    TooLargeClockSkew,
    #[error("owned_account.peer_id doesn't match handshake.sender_peer_id")]
    OwnedAccountMismatch,
    #[error("owned_account is signed in an encoding that is not accepted")]
    OwnedAccountDisallowedEncoding,
    #[error("actor system shutting down")]
    ActorSystemShutdown,
}

impl ClosingReason {
    /// Used upon closing an outbound connection to decide whether to remove it from the ConnectionStore.
    /// If the inbound side is the one closing the connection, it evaluates this function on the closing
    /// reason and includes the result in the Disconnect message.
    pub(crate) fn remove_from_connection_store(&self) -> bool {
        match self {
            ClosingReason::TooManyInbound => false, // outbound may be still be OK
            ClosingReason::OutboundNotAllowed(_) => true, // outbound not allowed
            ClosingReason::Ban(_) => true,          // banned
            ClosingReason::HandshakeFailed => false, // handshake may simply time out
            ClosingReason::RejectedByPeerManager(_) => true, // rejected by peer manager
            ClosingReason::StreamError => false,    // connection issue
            ClosingReason::DisallowedMessage => true, // misbehaving peer
            ClosingReason::PeerManagerRequest => false, // closed intentionally but not for misbehavior
            ClosingReason::DisconnectMessage => false,  // graceful disconnect
            ClosingReason::TooLargeClockSkew => true,   // reconnect will fail for the same reason
            ClosingReason::OwnedAccountMismatch => true, // misbehaving peer
            ClosingReason::OwnedAccountDisallowedEncoding => false, // peer may get upgraded
            ClosingReason::ActorSystemShutdown => false, // node shutting down
        }
    }
}

pub(crate) struct PeerActor {
    clock: time::Clock,
    handle: TokioRuntimeHandle<Self>,

    /// Shared state of the network module.
    network_state: Arc<NetworkState>,
    /// Transport for sending/broadcasting messages.
    tcp: Arc<TcpTransport>,
    /// This node's id and address (either listening or socket address).
    my_node_info: PeerInfo,

    /// TEST-ONLY. Identity of the underlying stream; surfaced only in
    /// `#[cfg(test)]` event emissions. NetworkState no longer receives
    /// it.
    #[allow(dead_code)]
    stream_id: crate::tcp::StreamId,
    /// Peer address from connection.
    peer_addr: SocketAddr,
    /// Peer type.
    peer_type: PeerType,

    /// Framed wrapper to send messages through the TCP connection.
    framed: stream::FramedStream,
    /// Allowance of the connection for outgoing messages, with as many permits
    /// as `NetworkConfig::outgoing_connection_allowance_bytes`.
    outgoing_connection_allowance: Arc<Semaphore>,
    /// Encoding of the messages exchanged with the peer.
    /// `None` until the first message from the peer is successfully decoded.
    encoding: Option<Encoding>,

    /// Tracker for requests and responses.
    tracker: Arc<Mutex<Tracker>>,
    /// Network bandwidth stats.
    stats: Arc<connection::Stats>,
    /// Cache of recently routed messages, this allows us to drop duplicates
    routed_message_cache: LruCache<(PeerId, PeerIdOrHash, Signature), time::Instant>,

    /// Peer status.
    peer_status: PeerStatus,
    closing_reason: Option<ClosingReason>,
    /// Peer id and info. Present when Ready,
    /// or (for outbound only) when Connecting.
    // TODO: move it to ConnectingStatus::Outbound.
    // When ready, use connection.peer_info instead.
    peer_info: DisplayOption<PeerInfo>,

    /// Per-message rate limits for incoming messages.
    received_messages_rate_limits: messages_limits::RateLimits,

    /// See the comment on RegistrationBufferedActions.
    registration_buffered_actions: RegistrationBufferedActions,
}

/// While registering a peer (which is an async operation), we are in an incomplete
/// internal state, so we do not want to handle any actions. So instead we buffer them
/// until registration is complete.
#[derive(Default)]
enum RegistrationBufferedActions {
    /// Not currently registering, so execute all actions immediately.
    #[default]
    NotRegistering,
    /// Currently registering, buffer all actions until registration is complete.
    /// Each item stores a closure to execute once registration is complete.
    Registering(Vec<Box<dyn FnOnce(&mut PeerActor) + Send>>),
}

impl Debug for PeerActor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(f, "{:?}", self.my_node_info)
    }
}

#[derive(Clone, Debug)]
struct HandshakeSpec {
    /// ID of the peer on the other side of the connection.
    peer_id: PeerId,
    tier: tcp::Tier,
    protocol_version: ProtocolVersion,
    partial_edge_info: PartialEdgeInfo,
}

type HandshakeSignalSender = tokio::sync::oneshot::Sender<std::convert::Infallible>;
pub type HandshakeSignal = tokio::sync::oneshot::Receiver<std::convert::Infallible>;

impl PeerActor {
    /// Spawns a PeerActor on a separate tokio runtime and awaits for the
    /// handshake to succeed/fail. The actual result is not returned because we do not yet
    /// implement a mechanism to propagate handshake result.
    pub(crate) async fn spawn_and_handshake(
        clock: time::Clock,
        actor_system: ActorSystem,
        stream: tcp::Stream,
        network_state: Arc<NetworkState>,
        tcp: Arc<TcpTransport>,
    ) -> anyhow::Result<TokioRuntimeHandle<Self>> {
        let (addr, handshake_signal) =
            Self::spawn(clock, actor_system, stream, network_state, tcp)?;
        // Await for the handshake to complete, by awaiting the handshake_signal channel.
        // This is a receiver of Infallible, so it only completes when the channel is closed.
        handshake_signal.await.err().unwrap();
        Ok(addr)
    }

    /// Spawns a PeerActor on a separate tokio runtime.
    /// Returns the actor address and a HandshakeSignal: an asynchronous channel
    /// which will be closed as soon as the handshake is finished (successfully or not).
    /// You can asynchronously await the returned HandshakeSignal.
    pub(crate) fn spawn(
        clock: time::Clock,
        actor_system: ActorSystem,
        stream: tcp::Stream,
        network_state: Arc<NetworkState>,
        tcp: Arc<TcpTransport>,
    ) -> anyhow::Result<(TokioRuntimeHandle<Self>, HandshakeSignal)> {
        #[cfg(test)]
        let stream_id = stream.id();
        #[cfg(test)]
        let network_state_clone = network_state.clone();
        match Self::spawn_inner(clock, actor_system, stream, network_state, tcp) {
            Ok(it) => Ok(it),
            Err(reason) => {
                #[cfg(test)]
                network_state_clone.config.event_sink.send(Event::ConnectionClosed(
                    ConnectionClosedEvent { stream_id, reason: reason.clone() },
                ));
                Err(reason.into())
            }
        }
    }

    fn spawn_inner(
        clock: time::Clock,
        actor_system: ActorSystem,
        stream: tcp::Stream,
        network_state: Arc<NetworkState>,
        tcp: Arc<TcpTransport>,
    ) -> Result<(TokioRuntimeHandle<Self>, HandshakeSignal), ClosingReason> {
        let connecting_status = match &stream.type_ {
            tcp::StreamType::Inbound => ConnectingStatus::Inbound(
                tcp.inbound_handshake_permits
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ClosingReason::TooManyInbound)?,
            ),
            tcp::StreamType::Outbound { tier, peer_id } => ConnectingStatus::Outbound {
                _permit: match tier {
                    tcp::Tier::T1 => tcp
                        .tier1
                        .start_outbound(peer_id.clone())
                        .map_err(ClosingReason::OutboundNotAllowed)?,
                    tcp::Tier::T2 => {
                        // A loop connection is not allowed on TIER2
                        // (it is allowed on TIER1 to verify node's public IP).
                        // TODO(gprusak): try to make this more consistent.
                        if peer_id == &network_state.config.node_id() {
                            return Err(ClosingReason::OutboundNotAllowed(
                                connection::PoolError::UnexpectedLoopConnection,
                            ));
                        }
                        tcp.tier2
                            .start_outbound(peer_id.clone())
                            .map_err(ClosingReason::OutboundNotAllowed)?
                    }
                    tcp::Tier::T3 => {
                        // Loop connections are allowed only on T1; see comment above
                        if peer_id == &network_state.config.node_id() {
                            return Err(ClosingReason::OutboundNotAllowed(
                                connection::PoolError::UnexpectedLoopConnection,
                            ));
                        }
                        tcp.tier3
                            .start_outbound(peer_id.clone())
                            .map_err(ClosingReason::OutboundNotAllowed)?
                    }
                },
                handshake_spec: HandshakeSpec {
                    partial_edge_info: network_state.propose_edge(&clock, peer_id, None),
                    protocol_version: PROTOCOL_VERSION,
                    tier: *tier,
                    peer_id: peer_id.clone(),
                },
            },
        };
        let my_node_info = PeerInfo {
            id: network_state.config.node_id(),
            addr: network_state.config.node_addr.as_ref().map(|a| **a),
            // TODO(validator-key-hot-swap) Consider using mutable validator signer instead of PeerInfo.account_id ?
            // That likely requires bigger changes and account_id here is later used for debug / logging purposes only.
            account_id: network_state.config.validator.account_id(),
        };
        let received_messages_rate_limits = messages_limits::RateLimits::from_config(
            &network_state.config.received_messages_rate_limits,
            clock.now(),
        );
        // recv is the HandshakeSignal returned by this spawn_inner() call.
        let (send, recv): (HandshakeSignalSender, HandshakeSignal) =
            tokio::sync::oneshot::channel();
        // Start PeerActor on separate tokio runtime.
        let builder = actor_system.new_tokio_builder();
        let handle = builder.handle();
        let stream_id = stream.id();
        let peer_addr = stream.peer_addr;
        let stream_type = stream.type_.clone();
        let stats = Arc::new(connection::Stats::default());
        let framed = stream::FramedStream::spawn(
            handle.clone().into_sender(),
            handle.clone().into_async_sender(),
            &*handle.future_spawner(),
            stream,
            stats.clone(),
            network_state.incoming_message_semaphores.clone(),
            network_state.config.transition.connection_encodings(),
            network_state.config.max_write_buffer_capacity_bytes,
        );
        let outgoing_connection_allowance_bytes =
            network_state.config.outgoing_connection_allowance_bytes;
        let outgoing_connection_allowance =
            Arc::new(Semaphore::new(outgoing_connection_allowance_bytes));
        let actor = Self {
            closing_reason: None,
            clock,
            handle: handle.clone(),
            my_node_info,
            stream_id,
            peer_addr,
            peer_type: match &stream_type {
                tcp::StreamType::Inbound => PeerType::Inbound,
                tcp::StreamType::Outbound { .. } => PeerType::Outbound,
            },
            peer_status: PeerStatus::Connecting(send, connecting_status),
            framed,
            outgoing_connection_allowance,
            encoding: None,
            tracker: Default::default(),
            stats,
            routed_message_cache: LruCache::new(
                NonZeroUsize::new(ROUTED_MESSAGE_CACHE_SIZE).unwrap(),
            ),
            peer_info: match &stream_type {
                tcp::StreamType::Inbound => None,
                tcp::StreamType::Outbound { peer_id, .. } => {
                    Some(PeerInfo { id: peer_id.clone(), addr: Some(peer_addr), account_id: None })
                }
            }
            .into(),
            network_state,
            tcp,
            received_messages_rate_limits,
            registration_buffered_actions: RegistrationBufferedActions::NotRegistering,
        };
        builder.spawn_tokio_actor(actor);
        Ok((handle, recv))
    }

    /// If registration is in progress, queue up execution of `f` until it is complete.
    /// Otherwise, executes `f` immediately.
    fn delay_if_registering(&mut self, f: impl FnOnce(&mut Self) + Send + 'static) {
        if let RegistrationBufferedActions::Registering(buffered_actions) =
            &mut self.registration_buffered_actions
        {
            buffered_actions.push(Box::new(f));
        } else {
            f(self);
        }
    }

    fn send_message(&self, msg: &PeerMessage) {
        self.send_message_inner(msg, None, None);
    }

    fn send_message_inner(
        &self,
        msg: &PeerMessage,
        reserved_permit: Option<OutgoingPermit>,
        forwarded_from: Option<MessageSemaphoreKind>,
    ) {
        if let (PeerStatus::Ready(conn), PeerMessage::PeersRequest(_)) = (&self.peer_status, msg) {
            conn.last_time_peer_requested.store(Some(self.clock.now()));
        }
        // Skip sending block and headers if we received it or header from this peer.
        // Record block requests in tracker.
        match msg {
            // Temporarily disable this check because now the node needs to send block to its
            // peers to update its height at the peer. In the future we will introduce a new
            // peer message type for that and then we can enable this check again.
            //PeerMessage::Block(b) if self.tracker.lock().has_received(b.hash()) => return,
            PeerMessage::BlockRequest(h) => self.tracker.lock().push_request(*h),
            PeerMessage::SyncAccountsData(d) => metrics::SYNC_ACCOUNTS_DATA
                .with_label_values(&[
                    "sent",
                    metrics::bool_to_str(d.incremental),
                    metrics::bool_to_str(d.requesting_full_sync),
                ])
                .inc(),
            PeerMessage::SyncSnapshotHosts(_) => {
                metrics::SYNC_SNAPSHOT_HOSTS.with_label_values(&["sent"]).inc()
            }
            PeerMessage::Routed(routed) => {
                tracing::debug!(target: "network", source = ?routed.author(), target = ?routed.target(), message = ?routed.body(), "send routed message");
            }
            _ => (),
        };

        // Messages are sent in the negotiated encoding, which is the encoding of the first
        // message received from the peer. The peer accepts only that encoding, see
        // `FramedStream::run_recv_loop`. Before it is known, the only message which is sent is
        // the first handshake, see `send_handshake`.
        let Some(encoding) = self.encoding else {
            tracing::debug!(
                target: "network",
                msg_type = msg.msg_variant(),
                peer = %self.peer_info,
                "dropping message sent before the encoding of the connection is negotiated",
            );
            return;
        };
        let frames = msg.serialize_with_encoding(encoding);
        self.send_frames(msg, frames, reserved_permit, forwarded_from);
    }

    /// Returns the kind of the outgoing semaphore which limits a message sent
    /// on this connection.
    ///
    /// It is the semaphore of the class of the connection, except for a
    /// routed message which this node forwards for another peer and which
    /// was received on an untrusted connection (`forwarded_from`). Such a
    /// message is limited by the untrusted semaphore on any connection, so
    /// that untrusted peers cannot use up the outgoing budget of the trusted
    /// connections with messages addressed to the peers behind them.
    fn outgoing_semaphore_kind(
        &self,
        forwarded_from: Option<MessageSemaphoreKind>,
    ) -> MessageSemaphoreKind {
        match forwarded_from {
            Some(MessageSemaphoreKind::Untrusted) => MessageSemaphoreKind::Untrusted,
            Some(MessageSemaphoreKind::TrustedTier1 | MessageSemaphoreKind::TrustedOutbound)
            | None => self.framed.semaphore_kind(),
        }
    }

    fn send_frames(
        &self,
        msg: &PeerMessage,
        frames: PeerMessageFrames,
        reserved_permit: Option<OutgoingPermit>,
        forwarded_from: Option<MessageSemaphoreKind>,
    ) {
        if frames.body.len() > msg.max_size() {
            metrics::MessageDropped::TooLargeForType.inc_msg_type(msg.msg_variant());
            log_assert_fail!(
                "dropping outgoing {} message of {} bytes exceeding the size limit of {} bytes for its type",
                msg.msg_variant(),
                frames.body.len(),
                msg.max_size(),
            );
            return;
        }
        let bytes_len = frames.len();
        let kind = self.outgoing_semaphore_kind(forwarded_from);
        // A message without a reserved permit takes its permits from the allowance of the
        // connection if the allowance has room.
        let allowance_permit = if reserved_permit.is_none() {
            OutgoingPermit::try_acquire_from_connection_allowance(
                &self.outgoing_connection_allowance,
                bytes_len,
            )
        } else {
            None
        };
        let outgoing_queue_limiter = &self.network_state.outgoing_queue_limiter;
        let permit = allowance_permit.or_else(|| {
            outgoing_queue_limiter.try_acquire_for_frame(kind, bytes_len, reserved_permit)
        });
        let Some(permit) = permit else {
            metrics::MessageDropped::OutgoingQueueLimitExceeded.inc_msg_type(msg.msg_variant());
            tracing::warn!(
                target: "network",
                msg_type = msg.msg_variant(),
                bytes_len,
                peer = %self.peer_info,
                semaphore = kind.metric_label(),
                "dropping outgoing message: outgoing queue limit reached",
            );
            return;
        };
        self.tracker.lock().increment_sent(&self.clock, bytes_len as u64);
        tracing::trace!(target: "network", msg_len = bytes_len);
        self.framed.send(stream::Frame::with_permit(frames, permit));
        if let PeerStatus::Ready(conn) = &self.peer_status {
            conn.last_time_sent_message.store(self.clock.now());
        }
        metrics::PEER_DATA_SENT_BYTES.inc_by(bytes_len as u64);
        let msg_type = msg.msg_variant();
        metrics::PEER_MESSAGE_SENT_BY_TYPE_TOTAL.with_label_values(&[msg_type]).inc();
        metrics::PEER_MESSAGE_SENT_BY_TYPE_BYTES
            .with_label_values(&[msg_type])
            .inc_by(bytes_len as u64);
    }

    fn send_handshake(&self, spec: HandshakeSpec) {
        let (height, tracked_shards) =
            if let Some(chain_info) = self.network_state.chain_info.load().as_ref() {
                (chain_info.block.header().height(), chain_info.tracked_shards.clone())
            } else {
                (0, vec![])
            };
        let handshake = Handshake {
            protocol_version: spec.protocol_version,
            oldest_supported_version: MIN_SUPPORTED_PROTOCOL_VERSION,
            sender_peer_id: self.network_state.config.node_id(),
            target_peer_id: spec.peer_id,
            sender_listen_port: self.network_state.config.node_addr.as_ref().map(|a| a.port()),
            sender_chain_info: PeerChainInfoV2 {
                genesis_id: self.network_state.genesis_id.clone(),
                // TODO: remove `height` from PeerChainInfo
                height,
                tracked_shards,
                archival: self.network_state.config.archive,
            },
            partial_edge_info: spec.partial_edge_info,
            owned_account: self.network_state.config.validator.signer.get().map(|signer| {
                OwnedAccount {
                    account_key: signer.public_key(),
                    peer_id: self.network_state.config.node_id(),
                    timestamp: to_unix_nanos(self.clock.now_utc()),
                }
                .sign(&signer, self.network_state.config.transition.signing_encoding())
            }),
        };
        let msg = match spec.tier {
            tcp::Tier::T1 => PeerMessage::Tier1Handshake(handshake),
            tcp::Tier::T2 => PeerMessage::Tier2Handshake(handshake),
            tcp::Tier::T3 => PeerMessage::Tier3Handshake(handshake),
        };
        match self.encoding {
            Some(_) => self.send_message(&msg),
            // The first handshake is sent in all the encodings which this node accepts, in the
            // order of preference. The peer handles the first one that it accepts (see
            // `FramedStream::run_recv_loop`), and both sides use its encoding from then on.
            // This is the only message sent in more than one encoding, and the only message sent
            // before the encoding is negotiated.
            None => {
                for &encoding in self.network_state.config.transition.connection_encodings() {
                    self.send_frames(&msg, msg.serialize_with_encoding(encoding), None, None);
                }
            }
        }
    }

    fn stop(&mut self, reason: ClosingReason) {
        // Only the first call to stop sets the closing_reason.
        if self.closing_reason.is_none() {
            self.closing_reason = Some(reason);
        }
        self.handle.stop();
    }

    /// Bans `peer_id`: records the ban and closes the peer's connections on
    /// every tier, including this one.
    fn ban(&mut self, peer_id: &PeerId, reason: ReasonForBan) {
        self.network_state.disconnect_and_ban(&self.clock, peer_id, reason, self.tcp.as_ref());
        self.stop(ClosingReason::Ban(reason));
    }

    /// `PeerId` of the current node.
    fn my_node_id(&self) -> &PeerId {
        &self.my_node_info.id
    }

    /// `PeerId` of the other node.
    fn other_peer_id(&self) -> Option<&PeerId> {
        self.peer_info.as_ref().as_ref().map(|peer_info| &peer_info.id)
    }

    fn process_handshake(&mut self, tier: tcp::Tier, handshake: Handshake) {
        tracing::debug!(target: "network", my_node_id = ?self.my_node_info.id, ?handshake, "received handshake");
        let cs = match &self.peer_status {
            PeerStatus::Connecting(_, it) => it,
            _ => panic!("process_handshake called in non-connecting state"),
        };
        if handshake.sender_chain_info.tracked_shards.len() > MAX_TRACKED_SHARDS_PER_PEER {
            tracing::debug!(
                target: "network",
                peer_id = %handshake.sender_peer_id,
                tracked_shards = handshake.sender_chain_info.tracked_shards.len(),
                "handshake has too many tracked shards, dropping message",
            );
            self.stop(ClosingReason::HandshakeFailed);
            return;
        }
        match cs {
            ConnectingStatus::Outbound { handshake_spec: spec, .. } => {
                if handshake.protocol_version != spec.protocol_version {
                    tracing::warn!(target: "network", peer_id = %handshake.sender_peer_id, "protocol version mismatch, disconnecting peer");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
                if handshake.sender_chain_info.genesis_id != self.network_state.genesis_id {
                    tracing::warn!(target: "network", peer_id = %handshake.sender_peer_id, "genesis mismatch, disconnecting peer");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
                if handshake.sender_peer_id != spec.peer_id {
                    tracing::warn!(target: "network", peer_id = %handshake.sender_peer_id, "peer id mismatch, disconnecting peer");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
                // This can happen only in case of a malicious node.
                // Outbound peer requests a connection of a given TIER, the inbound peer can just
                // confirm the TIER or drop connection. TIER is not negotiable during handshake.
                if tier != spec.tier {
                    tracing::warn!(target: "network", peer_id = %handshake.sender_peer_id, "connection tier mismatch, disconnecting peer");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
                if handshake.partial_edge_info.nonce != spec.partial_edge_info.nonce {
                    tracing::warn!(target: "network", peer_id = %handshake.sender_peer_id, "nonce mismatch, disconnecting peer");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
            }
            ConnectingStatus::Inbound { .. } => {
                if MIN_SUPPORTED_PROTOCOL_VERSION > handshake.protocol_version
                    || handshake.protocol_version > PROTOCOL_VERSION
                {
                    tracing::debug!(
                        target: "network",
                        version = handshake.protocol_version,
                        "received connection from node with unsupported protocol version");
                    self.send_message(&PeerMessage::HandshakeFailure(
                        self.my_node_info.clone(),
                        HandshakeFailureReason::ProtocolVersionMismatch {
                            version: PROTOCOL_VERSION,
                            oldest_supported_version: MIN_SUPPORTED_PROTOCOL_VERSION,
                        },
                    ));
                    return;
                }
                let genesis_id = self.network_state.genesis_id.clone();
                if handshake.sender_chain_info.genesis_id != genesis_id {
                    tracing::debug!(target: "network", "received connection from node with different genesis");
                    self.send_message(&PeerMessage::HandshakeFailure(
                        self.my_node_info.clone(),
                        HandshakeFailureReason::GenesisMismatch(genesis_id),
                    ));
                    return;
                }
                if handshake.target_peer_id != self.my_node_info.id {
                    tracing::debug!(target: "network", peer_id = ?handshake.sender_peer_id, intended_handshake_with = ?handshake.target_peer_id, my_node_id = ?self.my_node_info.id, "peer handshaking with a wrong node, disconnecting peer");
                    self.send_message(&PeerMessage::HandshakeFailure(
                        self.my_node_info.clone(),
                        HandshakeFailureReason::InvalidTarget,
                    ));
                    return;
                }

                // Verify if nonce is sane.
                if let Err(err) = verify_nonce(&self.clock, handshake.partial_edge_info.nonce) {
                    tracing::debug!(target: "network", nonce = ?handshake.partial_edge_info.nonce, my_node_id = ?self.my_node_id(), peer_id = ?handshake.sender_peer_id, %err, "bad nonce, disconnecting");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
                // Check that the received nonce is greater than the current nonce of this connection.
                // If not (and this is an inbound connection) propose a new nonce.
                if let Some(last_edge) =
                    self.network_state.graph.load().local_edges.get(&handshake.sender_peer_id)
                {
                    if last_edge.nonce() >= handshake.partial_edge_info.nonce {
                        tracing::debug!(target: "network", my_node_id = ?self.my_node_id(), peer_addr = ?self.peer_addr, "received too low nonce from peer, sending evidence");
                        self.send_message(&PeerMessage::LastEdge(last_edge.clone()));
                        return;
                    }
                }
            }
        }

        // Verify that handshake.owned_account is valid.
        if let Some(owned_account) = &handshake.owned_account {
            let transition = &self.network_state.config.transition;
            // The peer isn't banned for an encoding which is not accepted: it might be running
            // another release. It has to be checked here, as `verify` rejects such an encoding.
            if !transition.accepts_signed_encoding(owned_account.encoding()) {
                self.stop(ClosingReason::OwnedAccountDisallowedEncoding);
                return;
            }
            if let Err(_) = owned_account.verify(transition) {
                // Bans need a verified peer id. `sender_peer_id` is verified later, when
                // registration checks the edge signature, so this just closes the connection.
                self.stop(ClosingReason::HandshakeFailed);
                return;
            }
            if owned_account.peer_id != handshake.sender_peer_id {
                self.stop(ClosingReason::OwnedAccountMismatch);
                return;
            }
            if (from_unix_nanos(owned_account.timestamp) - self.clock.now_utc()).abs()
                >= MAX_CLOCK_SKEW
            {
                self.stop(ClosingReason::TooLargeClockSkew);
                return;
            }
        }

        // Merge partial edges.
        let nonce = handshake.partial_edge_info.nonce;
        let partial_edge_info = match cs {
            ConnectingStatus::Outbound { handshake_spec, .. } => {
                handshake_spec.partial_edge_info.clone()
            }
            ConnectingStatus::Inbound { .. } => {
                self.network_state.propose_edge(&self.clock, &handshake.sender_peer_id, Some(nonce))
            }
        };
        let edge = Edge::new(
            self.my_node_id().clone(),
            handshake.sender_peer_id.clone(),
            nonce,
            partial_edge_info.signature.clone(),
            handshake.partial_edge_info.signature.clone(),
        );

        // TODO(gprusak): not enabling a port for listening is also a valid setup.
        // In that case peer_info.addr should be None (same as now), however
        // we still should do the check against the PeerStore::blacklist.
        // Currently PeerManager is rejecting connections with peer_info.addr == None
        // preemptively.
        let maybe_peer_addr = match handshake.sender_listen_port {
            None => None,
            Some(0) => None, // Protobuf serialization mapped 0 to None, keep for compatibility.
            Some(port) => Some(SocketAddr::new(self.peer_addr.ip(), port)),
        };
        let peer_info = PeerInfo {
            id: handshake.sender_peer_id.clone(),
            addr: maybe_peer_addr,
            account_id: None,
        };

        let now = self.clock.now();
        let peer_connections_metric = metrics::PEER_CONNECTIONS.new_point(&metrics::Connection {
            tier,
            type_: self.peer_type,
            encoding: self.encoding,
        });
        let conn = Arc::new(connection::Connection {
            tier,
            handle: self.handle.clone(),
            peer_info: peer_info.clone(),
            owned_account: handshake.owned_account.clone(),
            tracked_shards: handshake.sender_chain_info.tracked_shards.clone(),
            archival: handshake.sender_chain_info.archival,
            last_block: Default::default(),
            peer_type: self.peer_type,
            // Inbound Tier3 connections come from peers requesting state from us, or from hosts
            // answering our own state requests. The pending request isn't removed, so that the
            // host can connect again if the first connection was closed (e.g. idle) before a
            // later response was ready.
            tier3_requester: tier == tcp::Tier::T3
                && self.peer_type == PeerType::Inbound
                && !self.network_state.pending_tier3_requests.contains_key(&peer_info.id),
            stats: self.stats.clone(),
            _peer_connections_metric: peer_connections_metric,
            last_time_peer_requested: AtomicCell::new(None),
            last_time_received_message: AtomicCell::new(now),
            last_time_sent_message: AtomicCell::new(now),
            established_time: now,
        });

        let tracker = self.tracker.clone();
        let clock = self.clock.clone();

        let mut interval =
            time::Interval::new(clock.now(), self.network_state.config.peer_stats_period);
        self.handle.spawn("export peer stats", {
            let conn = conn.clone();
            async move {
                loop {
                    interval.tick(&clock).await;
                    let sent = tracker.lock().sent_bytes.minute_stats(&clock);
                    let received = tracker.lock().received_bytes.minute_stats(&clock);
                    conn.stats
                        .received_bytes_per_sec
                        .store(received.bytes_per_min / 60, Ordering::Relaxed);
                    conn.stats
                        .received_messages_per_sec
                        .store((received.count_per_min / 60) as u64, Ordering::Relaxed);
                    conn.stats.sent_bytes_per_sec.store(sent.bytes_per_min / 60, Ordering::Relaxed);
                }
            }
        });

        // This time is used to figure out when the first run of the callbacks it run.
        // It is important that it is set here (rather than calling clock.now() within the future) - as it makes testing a lot easier (and more deterministic).

        let start_time = self.clock.now();

        #[cfg(test)]
        let edge_clone = edge.clone();
        // Here we stop processing any PeerActor events until PeerManager
        // decides whether to accept the connection or not: ctx.wait makes
        // the actor event loop poll on the future until it completes before
        // processing any other events.
        debug_assert!(
            matches!(
                self.registration_buffered_actions,
                RegistrationBufferedActions::NotRegistering
            ),
            "registration_buffered_actions should be NotRegistering when starting registration"
        );
        self.registration_buffered_actions = RegistrationBufferedActions::Registering(Vec::new());
        self.handle.spawn("register peer", {
            let network_state = self.network_state.clone();
            let clock = self.clock.clone();
            let handle = self.handle.clone();
            let tcp = self.tcp.clone();
            async move {
                // Register flow (3 steps):
                //   1. validate_new_connection (pure, no side effects)
                //   2. tcp.pool_insert (Pool write, transport-internal)
                //   3. on_peer_connected (business logic writes + edge
                //      broadcast + peer_store)
                // Each step can fail independently; nothing is written until
                // the preceding step succeeds, so no rollback is needed.
                let register_result: Result<(), RegisterPeerError> = async {
                    let info: crate::peer_manager::network_state::PeerConnectionInfo =
                        conn.as_ref().into();
                    network_state.validate_new_connection(&info, &edge, &*tcp)?;
                    tcp.pool_insert(conn.tier, conn.clone())?;
                    network_state.on_peer_connected(&clock, edge, info, tcp.clone()).await;
                    Ok(())
                }
                .await;
                handle.clone().run_later("register peer followup", Duration::ZERO, move |act, _| {
                    match register_result {
                        Ok(()) => {
                            act.peer_info = Some(peer_info).into();
                            act.peer_status = PeerStatus::Ready(conn.clone());
                            // The peer of a registered TIER1 connection is a
                            // validator.
                            if conn.tier == tcp::Tier::T1 {
                                act.framed.mark_registered_tier1();
                            }
                            // Respond to handshake if it's inbound and connection was consolidated.
                            if act.peer_type == PeerType::Inbound {
                                act.send_handshake(HandshakeSpec{
                                    peer_id: handshake.sender_peer_id.clone(),
                                    tier,
                                    protocol_version: handshake.protocol_version,
                                    partial_edge_info,
                                });
                            }
                            // TIER1 is strictly reserved for BFT consensus messages,
                            // so all kinds of periodical syncs happen only on TIER2 connections.
                            if tier==tcp::Tier::T2 {
                                // Trigger a full accounts data sync periodically.
                                // Note that AccountsData is used to establish TIER1 network,
                                // it is broadcasted over TIER2 network. This is a bootstrapping
                                // mechanism, because TIER2 is established before TIER1.
                                //
                                // TODO(gprusak): consider whether it wouldn't be more uniform to just
                                // send full sync from both sides of the connection independently. Or
                                // perhaps make the full sync request a separate message which doesn't
                                // carry the accounts_data at all.
                                if conn.peer_type == PeerType::Outbound {
                                    handle.spawn("accounts data full sync", {
                                        let clock = act.clock.clone();
                                        let conn = conn.clone();
                                        let network_state = act.network_state.clone();
                                        let mut interval = time::Interval::new(clock.now(),ACCOUNTS_DATA_FULL_SYNC_INTERVAL);
                                        async move {
                                            loop {
                                                interval.tick(&clock).await;
                                                conn.send_message(Arc::new(PeerMessage::SyncAccountsData(SyncAccountsData{
                                                    accounts_data: network_state.accounts_data.load().data.values().cloned().collect(),
                                                    incremental: false,
                                                    requesting_full_sync: true,
                                                })));
                                            }
                                        }
                                    });
                                }
                                // Exchange peers periodically.
                                handle.spawn("exchange peers", {
                                    let clock = act.clock.clone();
                                    let conn = conn.clone();
                                    let mut interval = time::Interval::new(clock.now(),REQUEST_PEERS_INTERVAL);
                                    async move {
                                        loop {
                                            interval.tick(&clock).await;
                                            conn.send_message(Arc::new(PeerMessage::PeersRequest( PeersRequest{
                                                max_peers: Some(PEERS_RESPONSE_MAX_PEERS as u32),
                                                max_direct_peers: Some(MAX_TIER2_PEERS as u32),
                                            })));
                                        }
                                    }
                                });
                                // Send latest block periodically
                                handle.spawn("send latest block", {
                                    let clock = act.clock.clone();
                                    let conn = conn.clone();
                                    let state = act.network_state.clone();
                                    let mut interval = time::Interval::new(clock.now(), SYNC_LATEST_BLOCK_INTERVAL);
                                    async move {
                                        loop {
                                            interval.tick(&clock).await;
                                            if let Some(chain_info) = state.chain_info.load().as_ref() {
                                                conn.send_message(Arc::new(PeerMessage::Block(
                                                    chain_info.block.clone(),
                                                )));
                                            }
                                        }
                                    }
                                });

                                // Refresh connection nonces but only if we're outbound. For inbound connection, the other party should
                                // take care of nonce refresh.
                                if act.peer_type == PeerType::Outbound {
                                    handle.spawn("refresh connection nonces", {
                                        let conn = conn.clone();
                                        let network_state = act.network_state.clone();
                                        let clock = act.clock.clone();
                                        // How often should we refresh a nonce from a peer.
                                        // It should be smaller than PRUNE_EDGES_AFTER.
                                        let mut interval = time::Interval::new(start_time + PRUNE_EDGES_AFTER / 3, PRUNE_EDGES_AFTER / 3);
                                        async move {
                                            loop {
                                                interval.tick(&clock).await;
                                                let nonce_request = PeerMessage::RequestUpdateNonce(
                                                    PartialEdgeInfo::new(
                                                        &network_state.config.node_id(),
                                                        &conn.peer_info.id,
                                                        Edge::create_fresh_nonce(&clock),
                                                        &network_state.config.node_key,
                                                    ),
                                                );
                                                conn.send_message(Arc::new(nonce_request));

                                            }
                                        }
                                    });
                                }
                                // Sync the RoutingTable.
                                act.sync_routing_table();
                                // Sync snapshot hosts
                                act.sync_snapshot_hosts();
                            }

                            #[cfg(test)]
                            act.network_state.config.event_sink.send(Event::HandshakeCompleted(HandshakeCompletedEvent{
                                stream_id: act.stream_id,
                                edge: edge_clone,
                                tier: conn.tier,
                            }));
                        },
                        Err(err) => {
                            tracing::info!(target: "network", my_node_id = ?act.my_node_id(), peer_id = ?conn.peer_info.id, ?err, "connection rejected by peer manager");
                            act.stop(ClosingReason::RejectedByPeerManager(err));
                        }
                    }

                    // Execute all actions that were delayed while registration was in progress.
                    // Technically this should always be Registering, but let's be defensive.
                    if let RegistrationBufferedActions::Registering(buffered_actions) = std::mem::take(&mut act.registration_buffered_actions) {
                        for f in buffered_actions {
                            f(act);
                        }
                    }
                });
            }});
    }

    // Send full RoutingTable.
    fn sync_routing_table(&self) {
        let mut known_edges: Vec<Edge> =
            self.network_state.graph.load().edges.values().cloned().collect();
        if self.network_state.config.skip_tombstones.is_some() {
            known_edges.retain(|edge| edge.removal_info().is_none());
            metrics::EDGE_TOMBSTONE_SENDING_SKIPPED.inc();
        }
        self.send_message(&PeerMessage::SyncRoutingTable(RoutingTableUpdate::from_edges(
            known_edges,
        )));
    }

    // Send all known snapshot hosts.
    fn sync_snapshot_hosts(&self) {
        let hosts = self.network_state.snapshot_hosts.get_hosts();
        self.send_message(&PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts }));
    }

    fn handle_msg_connecting(&mut self, msg: PeerMessage) {
        match (&mut self.peer_status, msg) {
            (
                PeerStatus::Connecting(_, ConnectingStatus::Outbound { handshake_spec, .. }),
                PeerMessage::HandshakeFailure(peer_info, reason),
            ) => {
                match reason {
                    HandshakeFailureReason::GenesisMismatch(genesis) => {
                        tracing::warn!(target: "network", %peer_info, our_genesis = ?self.network_state.genesis_id, their_genesis = ?genesis, "attempting to connect to a node with a different genesis block");
                        self.stop(ClosingReason::HandshakeFailed);
                    }
                    HandshakeFailureReason::ProtocolVersionMismatch {
                        version,
                        oldest_supported_version,
                    } => {
                        // Retry the handshake with the common protocol version.
                        let common_version = std::cmp::min(version, PROTOCOL_VERSION);
                        if common_version < oldest_supported_version
                            || common_version < MIN_SUPPORTED_PROTOCOL_VERSION
                        {
                            tracing::warn!(target: "network",
                            %peer_info,
                            our_version.current = PROTOCOL_VERSION,
                            our_version.min = MIN_SUPPORTED_PROTOCOL_VERSION,
                            their_version.current = version,
                            their_version.min = oldest_supported_version,
                            "unable to connect to a node due to a network protocol version mismatch",);
                            self.stop(ClosingReason::HandshakeFailed);
                            return;
                        }
                        handshake_spec.protocol_version = common_version;
                        let spec = handshake_spec.clone();
                        self.handle.run_later("send_handshake", Duration::ZERO, move |act, _| {
                            act.send_handshake(spec);
                        });
                    }
                    HandshakeFailureReason::InvalidTarget => {
                        tracing::debug!(target: "network", ?peer_info, "peer found was not what expected, updating peer info");
                        self.network_state.peer_store.add_direct_peer(&self.clock, peer_info);
                        self.stop(ClosingReason::HandshakeFailed);
                    }
                }
            }
            // TODO(gprusak): LastEdge should rather be a variant of HandshakeFailure.
            // Clean this up (you don't have to modify the proto, just the translation layer).
            (
                PeerStatus::Connecting(_, ConnectingStatus::Outbound { handshake_spec, .. }),
                PeerMessage::LastEdge(edge),
            ) => {
                // Check that the edge provided:
                let ok =
                    // - is for the relevant pair of peers
                    edge.key()==&Edge::make_key(self.my_node_info.id.clone(),handshake_spec.peer_id.clone()) &&
                    // - is not younger than what we proposed originally. This protects us from
                    //   a situation in which the peer presents us with a very outdated edge e,
                    //   and then we sign a new edge with nonce e.nonce+1 which is also outdated.
                    //   It may still happen that an edge with an old nonce gets signed, but only
                    //   if both nodes not know about the newer edge. We don't defend against that.
                    //   Also a malicious peer might send the LastEdge with the edge we just
                    //   signed (pretending that it is old) but we cannot detect that, because the
                    //   signatures are currently deterministic.
                    edge.nonce() >= handshake_spec.partial_edge_info.nonce &&
                    // - is a correctly signed edge
                    edge.verify();
                // Disconnect if neighbor sent an invalid edge.
                if !ok {
                    tracing::info!(target: "network", my_node_id = ?self.my_node_id(), peer_addr = %self.peer_addr, "peer sent invalid edge, disconnecting");
                    self.stop(ClosingReason::HandshakeFailed);
                    return;
                }
                // Recreate the edge with a newer nonce.
                handshake_spec.partial_edge_info = self.network_state.propose_edge(
                    &self.clock,
                    &handshake_spec.peer_id,
                    Some(std::cmp::max(edge.next(), Edge::create_fresh_nonce(&self.clock))),
                );
                let spec = handshake_spec.clone();
                self.handle.run_later("send_handshake", Duration::ZERO, move |act, _| {
                    act.send_handshake(spec);
                });
            }
            (PeerStatus::Connecting { .. }, PeerMessage::Tier1Handshake(msg)) => {
                self.process_handshake(tcp::Tier::T1, msg)
            }
            (PeerStatus::Connecting { .. }, PeerMessage::Tier2Handshake(msg)) => {
                self.process_handshake(tcp::Tier::T2, msg)
            }
            (PeerStatus::Connecting { .. }, PeerMessage::Tier3Handshake(msg)) => {
                self.process_handshake(tcp::Tier::T3, msg)
            }
            (PeerStatus::Connecting { .. }, PeerMessage::Disconnect(_)) => {
                // peer disconnected while connecting, ignore.
            }
            (_, msg) => {
                tracing::warn!(target:"network",%msg,"unexpected message during handshake")
            }
        }
    }

    fn receive_message(
        &self,
        conn: &connection::Connection,
        msg: PeerMessage,
        recv_permit: RecvMessagePermit,
    ) {
        let _span = tracing::trace_span!(target: "network", "receive_message").entered();
        #[cfg(test)]
        let message_processed_event = {
            let sink = self.network_state.config.event_sink.clone();
            let msg = msg.clone();
            let tier = conn.tier;
            move || {
                sink.send(Event::MessageProcessed(tier, msg));
            }
        };
        let was_requested = match &msg {
            PeerMessage::Block(block) => {
                self.network_state.forwarded_txs.reset();
                let hash = *block.hash();
                let height = block.header().height();
                conn.last_block.rcu(|last_block| {
                    if last_block.is_none() || last_block.unwrap().height <= height {
                        Arc::new(Some(BlockInfo { height, hash }))
                    } else {
                        last_block.clone()
                    }
                });
                let mut tracker = self.tracker.lock();
                tracker.push_received(hash);
                tracker.has_request(&hash)
            }
            _ => false,
        };
        let clock = self.clock.clone();
        let network_state = self.network_state.clone();
        let peer_id = conn.peer_info.id.clone();
        let semaphore_kind = self.framed.semaphore_kind();

        let mut handle = self.handle.clone();
        self.handle.spawn(
            "handle message",
            async move {
                let result = network_state
                    .handle_peer_message(
                        &clock,
                        peer_id.clone(),
                        msg,
                        was_requested,
                        recv_permit,
                        semaphore_kind,
                    )
                    .await;
                handle.run_later("message handle result", Duration::ZERO, move |act, _| {
                    match result {
                        // TODO(gprusak): make sure that for routed messages we drop routeback info correctly.
                        Ok(Some(resp)) => act.send_message(&resp),
                        Ok(None) => {}
                        Err(ban_reason) => act.ban(&peer_id, ban_reason),
                    }
                    #[cfg(test)]
                    message_processed_event();
                });
            }
            .in_current_span(),
        );
    }

    #[tracing::instrument(
        level = "trace",
        target = "network",
        "handle_msg_ready",
        skip_all,
        fields(msg_type = <&'static str>::from(&peer_msg)),
    )]
    fn handle_msg_ready(
        &mut self,
        conn: Arc<connection::Connection>,
        peer_msg: PeerMessage,
        recv_permit: RecvMessagePermit,
    ) {
        #[cfg(test)]
        let message_processed_event = {
            let sink = self.network_state.config.event_sink.clone();
            let msg = peer_msg.clone();
            let tier = conn.tier;
            move || {
                sink.send(Event::MessageProcessed(tier, msg));
            }
        };

        match peer_msg {
            PeerMessage::Disconnect(d) => {
                tracing::debug!(target: "network", my_node_id = ?self.my_node_info.id, peer_id = ?self.other_peer_id(), remove_from_store = %d.remove_from_connection_store, "disconnect signal");

                if d.remove_from_connection_store {
                    self.network_state
                        .connection_store
                        .remove_from_connection_store(self.other_peer_id().unwrap())
                }

                self.stop(ClosingReason::DisconnectMessage);
            }
            PeerMessage::Tier1Handshake(_)
            | PeerMessage::Tier2Handshake(_)
            | PeerMessage::Tier3Handshake(_) => {
                // Handshakes should not appear after the session is established.
                tracing::debug!(target: "network", peer_info = %self.peer_info, "duplicate handshake, closing");
                self.stop(ClosingReason::DisallowedMessage);
            }
            PeerMessage::PeersRequest(PeersRequest { max_peers, max_direct_peers }) => {
                let mut num_peers = self.network_state.config.max_send_peers;
                if let Some(max_peers) = max_peers {
                    num_peers = min(num_peers, max_peers);
                }
                let peers = self.network_state.peer_store.healthy_peers(num_peers as usize);

                let mut direct_peers = self.network_state.get_direct_peers();
                if let Some(max_direct_peers) = max_direct_peers {
                    if direct_peers.len() > max_direct_peers as usize {
                        direct_peers = direct_peers
                            .into_iter()
                            .choose_multiple(&mut thread_rng(), max_direct_peers as usize);
                    }
                }

                if !peers.is_empty() || !direct_peers.is_empty() {
                    tracing::debug!(target: "network", peer_info = %self.peer_info, peers_count = %peers.len(), direct_peers_count = %direct_peers.len(), "peers request, sending peers and direct peers");
                    self.send_message(&PeerMessage::PeersResponse(PeersResponse {
                        peers,
                        direct_peers,
                    }));
                }
                #[cfg(test)]
                message_processed_event();
            }
            PeerMessage::PeersResponse(PeersResponse { peers, direct_peers }) => {
                tracing::debug!(target: "network", peer_info = %self.peer_info, peers_count = %peers.len(), direct_peers_count = %direct_peers.len(), "received peers and direct peers");

                // Check for abusive behavior (sending too many peers)
                if peers.len() > PEERS_RESPONSE_MAX_PEERS.try_into().unwrap() {
                    self.ban(&conn.peer_info.id, ReasonForBan::Abusive);
                    return;
                }
                // Check for abusive behavior (sending too many direct peers)
                if direct_peers.len() > MAX_TIER2_PEERS {
                    self.ban(&conn.peer_info.id, ReasonForBan::Abusive);
                    return;
                }

                let node_id = self.network_state.config.node_id();

                // Record our own IP address as observed by the peer.
                if let Some(addr) = direct_peers
                    .iter()
                    .find(|peer_info| peer_info.id == node_id)
                    .and_then(|peer_info| peer_info.addr)
                {
                    self.network_state.record_my_reported_ip(&conn.peer_info.id, addr.ip());
                }
                // Add received indirect peers to the peer store
                self.network_state.peer_store.add_indirect_peers(
                    &self.clock,
                    peers.into_iter().filter(|peer_info| peer_info.id != node_id),
                );
                // Direct peers of the responding peer are still indirect peers for this node.
                // However, we may treat them with more trust in the future.
                self.network_state.peer_store.add_indirect_peers(
                    &self.clock,
                    direct_peers.into_iter().filter(|peer_info| peer_info.id != node_id),
                );
                #[cfg(test)]
                message_processed_event();
            }
            PeerMessage::RequestUpdateNonce(edge_info) => {
                let clock = self.clock.clone();
                let network_state = self.network_state.clone();
                let transport = self.tcp.clone();
                self.handle.spawn("handle request update nonce", async move {
                    // capture recv_permit for the whole duration of message handling
                    let _recv_permit = recv_permit;

                    if let Err(err) = verify_nonce(&clock, edge_info.nonce) {
                        tracing::debug!(
                            target: "network",
                            nonce = ?edge_info.nonce,
                            peer_id = ?conn.peer_info.id,
                            %err,
                            "bad nonce, disconnecting"
                        );
                        network_state.disconnect_and_ban(
                            &clock,
                            &conn.peer_info.id,
                            ReasonForBan::InvalidEdge,
                            transport.as_ref(),
                        );
                        return;
                    }
                    let peer_id = &conn.peer_info.id;
                    match network_state.graph.load().local_edges.get(peer_id) {
                        Some(cur_edge)
                            if cur_edge.edge_type() == EdgeState::Active
                                && cur_edge.nonce() >= edge_info.nonce =>
                        {
                            // Found a newer local edge, so just send it to the peer.
                            conn.send_message(Arc::new(PeerMessage::SyncRoutingTable(
                                RoutingTableUpdate::from_edges(vec![cur_edge.clone()]),
                            )));
                        }
                        // Sign the edge and broadcast it to everyone (finalize_edge does both).
                        _ => {
                            if let Err(ban_reason) = network_state
                                .finalize_edge(
                                    &clock,
                                    peer_id.clone(),
                                    edge_info,
                                    transport.clone(),
                                )
                                .await
                            {
                                network_state.disconnect_and_ban(
                                    &clock,
                                    peer_id,
                                    ban_reason,
                                    transport.as_ref(),
                                );
                            }
                        }
                    };
                    #[cfg(test)]
                    message_processed_event();
                });
            }
            PeerMessage::SyncRoutingTable(rtu) => {
                let clock = self.clock.clone();
                let network_state = self.network_state.clone();
                let transport = self.tcp.clone();
                self.handle.spawn("handle sync routing table", async move {
                    // capture recv_permit for the whole duration of message handling
                    let _recv_permit = recv_permit;
                    Self::handle_sync_routing_table(
                        &clock,
                        &network_state,
                        conn.clone(),
                        rtu,
                        transport,
                    )
                    .await;
                    #[cfg(test)]
                    message_processed_event();
                });
            }
            PeerMessage::SyncAccountsData(msg) => {
                metrics::SYNC_ACCOUNTS_DATA
                    .with_label_values(&[
                        "received",
                        metrics::bool_to_str(msg.incremental),
                        metrics::bool_to_str(msg.requesting_full_sync),
                    ])
                    .inc();
                let network_state = self.network_state.clone();
                // In case a full sync is requested, immediately send what we got.
                // It is a micro optimization: we do not send back the data we just received.
                if msg.requesting_full_sync {
                    self.send_message(&PeerMessage::SyncAccountsData(SyncAccountsData {
                        requesting_full_sync: false,
                        incremental: false,
                        accounts_data: network_state
                            .accounts_data
                            .load()
                            .data
                            .values()
                            .cloned()
                            .collect(),
                    }));
                }
                // Early exit, if there is no data in the message.
                if msg.accounts_data.is_empty() {
                    #[cfg(test)]
                    message_processed_event();
                    return;
                }
                let network_state = self.network_state.clone();
                let clock = self.clock.clone();
                let tcp = self.tcp.clone();
                self.handle.spawn("handle sync accounts data", async move {
                    // capture recv_permit for the whole duration of message handling
                    let _recv_permit = recv_permit;
                    if let Some(err) = network_state
                        .add_accounts_data(&clock, msg.accounts_data, tcp.clone())
                        .await
                    {
                        let ban_reason = match err {
                            AccountDataError::InvalidSignature => ReasonForBan::InvalidSignature,
                            AccountDataError::DataTooLarge => ReasonForBan::Abusive,
                            AccountDataError::SingleAccountMultipleData => ReasonForBan::Abusive,
                        };
                        network_state.disconnect_and_ban(
                            &clock,
                            &conn.peer_info.id,
                            ban_reason,
                            tcp.as_ref(),
                        );
                    }
                    #[cfg(test)]
                    message_processed_event();
                });
            }
            PeerMessage::SyncSnapshotHosts(msg) => {
                metrics::SYNC_SNAPSHOT_HOSTS.with_label_values(&["received"]).inc();
                // Early exit, if there is no data in the message.
                if msg.hosts.is_empty() {
                    #[cfg(test)]
                    message_processed_event();
                    return;
                }
                let network_state = self.network_state.clone();
                let clock = self.clock.clone();
                let tcp = self.tcp.clone();
                self.handle.spawn("handle sync snapshot hosts", async move {
                    // capture recv_permit for the whole duration of message handling
                    let _recv_permit = recv_permit;
                    if let Some(err) =
                        network_state.add_snapshot_hosts(msg.hosts, tcp.clone()).await
                    {
                        let ban_reason = match err {
                            SnapshotHostInfoError::VerificationError(
                                SnapshotHostInfoVerificationError::InvalidSignature,
                            ) => ReasonForBan::InvalidSignature,
                            SnapshotHostInfoError::VerificationError(
                                SnapshotHostInfoVerificationError::TooManyShards(_),
                            )
                            | SnapshotHostInfoError::DuplicatePeerId => ReasonForBan::Abusive,
                        };
                        network_state.disconnect_and_ban(
                            &clock,
                            &conn.peer_info.id,
                            ban_reason,
                            tcp.as_ref(),
                        );
                    }
                    #[cfg(test)]
                    message_processed_event();
                });
            }
            PeerMessage::Routed(msg) => {
                tracing::trace!(
                    target: "network",
                    peer_info = %self.peer_info,
                    target = ?msg.target(),
                    "received routed message");

                // Drop duplicated messages routed within DROP_DUPLICATED_MESSAGES_PERIOD ms
                let key = (msg.author().clone(), msg.target().clone(), msg.signature().clone());
                let now = self.clock.now();
                if let Some(&t) = self.routed_message_cache.get(&key) {
                    if now <= t + DROP_DUPLICATED_MESSAGES_PERIOD {
                        metrics::MessageDropped::Duplicate.inc(msg.body());
                        #[cfg(test)]
                        self.network_state.config.event_sink.send(Event::RoutedMessageDropped);
                        tracing::debug!(target: "network", author = ?msg.author(), target = ?msg.target(), "dropping duplicated message");
                        return;
                    }
                }
                self.routed_message_cache.put(key, now);

                if let TieredMessageBody::T2(t2) = msg.body() {
                    if let T2MessageBody::ForwardTx(tx) = t2.as_ref() {
                        // Check whenever we exceeded number of transactions (or of ECCs, which
                        // have a limit of their own) we got since last block. If so, drop the
                        // transaction.
                        // TODO(gprusak): this constraint doesn't take into consideration such
                        // parameters as number of nodes or number of shards. Reconsider why do we need
                        // this and whether this is really the right way of handling it.
                        if let Err(reason) = self.network_state.forwarded_txs.try_count(tx) {
                            reason.inc(msg.body());
                            #[cfg(test)]
                            self.network_state.config.event_sink.send(Event::RoutedMessageDropped);
                            return;
                        }
                    }
                }

                if !msg.verify() {
                    // Received invalid routed message from peer.
                    self.ban(&conn.peer_info.id, ReasonForBan::InvalidSignature);
                    return;
                }
                match self.network_state.process_incoming_routed(
                    &self.clock,
                    &conn.peer_info.id,
                    conn.tier,
                    msg,
                ) {
                    RoutedAction::ForMe(msg) => {
                        // Handle Ping and Pong message if they are for us without sending
                        // to client. i.e. Return false in case of Ping and Pong
                        match msg.body() {
                            TieredMessageBody::T2(t2) => match t2.as_ref() {
                                T2MessageBody::Ping(ping) => {
                                    self.network_state.send_pong(
                                        &self.clock,
                                        conn.tier,
                                        ping.nonce,
                                        msg.hash(),
                                        &*self.tcp,
                                    );
                                    // TODO(gprusak): deprecate Event::Ping/Pong in favor of
                                    // MessageProcessed.
                                    #[cfg(test)]
                                    self.network_state
                                        .config
                                        .event_sink
                                        .send(Event::Ping(ping.clone()));
                                    #[cfg(test)]
                                    message_processed_event();
                                }
                                T2MessageBody::Pong(_pong) => {
                                    #[cfg(test)]
                                    self.network_state
                                        .config
                                        .event_sink
                                        .send(Event::Pong(_pong.clone()));
                                    #[cfg(test)]
                                    message_processed_event();
                                }
                                _ => self.receive_message(
                                    &conn,
                                    PeerMessage::Routed(msg),
                                    recv_permit,
                                ),
                            },
                            _ => self.receive_message(&conn, PeerMessage::Routed(msg), recv_permit),
                        }
                    }
                    RoutedAction::Forward(msg) => {
                        let received_on = self.framed.semaphore_kind();
                        self.network_state.forward_message_to_peer(
                            &self.clock,
                            conn.tier,
                            msg,
                            &*self.tcp,
                            received_on,
                        );
                    }
                    RoutedAction::Dropped => {}
                }
            }
            msg => self.receive_message(&conn, msg, recv_permit),
        }
    }

    #[tracing::instrument(
        level = "trace",
        target = "network",
        "handle_sync_routing_table",
        skip_all
    )]
    async fn handle_sync_routing_table(
        clock: &time::Clock,
        network_state: &Arc<NetworkState>,
        conn: Arc<connection::Connection>,
        rtu: RoutingTableUpdate,
        tcp: Arc<TcpTransport>,
    ) {
        // Ingress cap: check BEFORE dedup/verification to avoid wasted work.
        let max_edges = network_state.config.routing_graph_max_edges_per_message;
        if rtu.edges.len() > max_edges {
            tracing::warn!(
                target: "network",
                peer_id = %conn.peer_info.id,
                edges_count = rtu.edges.len(),
                limit = max_edges,
                "too many edges in SyncRoutingTable message, dropping edges"
            );
            metrics::EDGE_DROPPED.inc_by(rtu.edges.len() as u64);
        } else if let Err(ban_reason) = network_state
            .add_edges(
                &clock,
                EdgesWithSource::Remote { edges: rtu.edges, source: conn.peer_info.id.clone() },
                tcp.clone(),
            )
            .await
        {
            network_state.disconnect_and_ban(clock, &conn.peer_info.id, ban_reason, tcp.as_ref());
        }
    }
}

impl messaging::Actor for PeerActor {
    fn start_actor(&mut self, _ctx: &mut dyn DelayedActionRunner<Self>) {
        metrics::PEER_CONNECTIONS_TOTAL.inc();
        tracing::debug!(target: "network", my_node_id = ?self.my_node_info.id, peer_addr = %self.peer_addr, peer_type = ?self.peer_type, "peer started");
        // Set Handshake timeout for stopping actor if peer is not ready after given period of time.

        self.handle.run_later("handshake_timeout",
            self.network_state.config.handshake_timeout.try_into().unwrap(),
            move |act, _| {
                act.delay_if_registering(|act| {
                    if let PeerStatus::Connecting { .. } = act.peer_status {
                        tracing::info!(target: "network", peer_info = %act.peer_info, "handshake timeout expired");
                        act.stop(ClosingReason::HandshakeFailed);
                    }
                })
            },
        );

        // If outbound peer, initiate handshake.
        if let PeerStatus::Connecting(_, ConnectingStatus::Outbound { handshake_spec, .. }) =
            &self.peer_status
        {
            self.send_handshake(handshake_spec.clone());
        }
        #[cfg(test)]
        self.network_state
            .config
            .event_sink
            .send(Event::HandshakeStarted(HandshakeStartedEvent { stream_id: self.stream_id }));
    }

    fn stop_actor(&mut self) {
        metrics::PEER_CONNECTIONS_TOTAL.dec();
        let closing_reason =
            self.closing_reason.take().unwrap_or(ClosingReason::ActorSystemShutdown);

        tracing::debug!(target: "network", my_node_id = ?self.my_node_info.id, peer_info = %self.peer_info, %closing_reason, "peer disconnected");

        // If we are on the inbound side of the connection, set a flag in the disconnect
        // message advising the outbound side whether to attempt to re-establish the connection.
        let remove_from_connection_store =
            self.peer_type == PeerType::Inbound && closing_reason.remove_from_connection_store();
        self.send_message(&PeerMessage::Disconnect(Disconnect { remove_from_connection_store }));

        match &self.peer_status {
            // If PeerActor is in Connecting state, then
            // it was not registered in the NetworkState,
            // so there is nothing to be done — emit the test event
            // synchronously here (the Ready path's emission happens
            // inside on_peer_disconnected so it follows peer_store
            // updates).
            //
            // TODO(gprusak): ConnectionClosed reporting is still split
            // across two sites — synchronously here for Connecting, and
            // asynchronously from on_peer_disconnected for Ready.
            // Centralize once we get rid of actix.
            PeerStatus::Connecting(..) => {
                #[cfg(test)]
                self.network_state.config.event_sink.send(Event::ConnectionClosed(
                    ConnectionClosedEvent { stream_id: self.stream_id, reason: closing_reason },
                ));
            }
            // Clean up the Connection from the NetworkState. The
            // test-only ConnectionClosed event is emitted inside
            // on_peer_disconnected after all state updates.
            PeerStatus::Ready(conn) => {
                // Unregister flow (2 steps):
                //   1. tcp.pool_remove (synchronous — stopping() is synchronous)
                //   2. Fire-and-forget spawn of on_peer_disconnected (async
                //      because it calls add_edges for edge removal broadcast)
                let network_state = self.network_state.clone();
                let clock = self.clock.clone();
                let conn = conn.clone();
                let tcp = self.tcp.clone();
                tcp.pool_remove(conn.tier, &conn);
                let info: crate::peer_manager::network_state::PeerDisconnectInfo =
                    conn.as_ref().into();
                #[cfg(test)]
                let stream_id = self.stream_id;
                network_state.clone().spawn("on_peer_disconnected", async move {
                    network_state
                        .on_peer_disconnected(
                            &clock,
                            &info,
                            closing_reason,
                            #[cfg(test)]
                            stream_id,
                            tcp,
                        )
                        .await;
                });
            }
        }
    }
}

impl messaging::Handler<stream::Error> for PeerActor {
    fn handle(&mut self, err: stream::Error) {
        self.delay_if_registering(move |this| {
            let expected = match &err {
                // It is expected in a sense that the peer might be just slow.
                stream::Error::Send(stream::SendError::QueueOverflow { .. }) => true,
                // A peer might be malicious and send bad data, so a protocol violation is
                // expected.
                stream::Error::Recv(stream::RecvError::NetworkProtocolViolation(_)) => true,
                // The incoming semaphore can be closed when neard is shutting down.
                stream::Error::Recv(stream::RecvError::IncomingSemaphoreClosed) => true,
                stream::Error::Recv(stream::RecvError::IO(err))
                | stream::Error::Send(stream::SendError::IO(err)) => match err.kind() {
                // Connection has been closed.
                io::ErrorKind::UnexpectedEof
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
                // cspell:ignore libc TIMEDOUT
                // libc::TIMEDOUT = 110, translates to io::ErrorKind::TimedOut.
                | io::ErrorKind::TimedOut => true,
                // When stopping tokio runtime, an "IO driver has terminated" is sometimes
                // returned.
                io::ErrorKind::Other => true,
                // It is unexpected in a sense that stream got broken in an unexpected way.
                // In case you encounter an error that was actually to be expected,
                // please add it here and document.
                _ => false,
            },
            };
            log_assert!(expected, "unexpected closing reason: {err}");
            tracing::debug!(target: "network", ?err, peer_info = %this.peer_info, "closing connection");
            this.stop(ClosingReason::StreamError);
        });
    }
}

/// Checks that the parsed header of a received borsh-encoded message matches its decoded body.
fn check_header_matches_body(
    encoding: Encoding,
    header: Option<&PeerMessageHeader>,
    msg: &PeerMessage,
) -> Result<(), stream::NetworkProtocolViolation> {
    if encoding != Encoding::Borsh {
        return Ok(());
    }
    let header =
        header.ok_or_else(|| stream::NetworkProtocolViolation::MissingHeader(msg.kind()))?;
    if header.kind() != msg.kind() {
        return Err(stream::NetworkProtocolViolation::KindMismatch {
            header: header.kind(),
            body: msg.kind(),
        });
    }
    Ok(())
}

impl messaging::Handler<IncomingFrame> for PeerActor {
    fn handle(&mut self, IncomingFrame { message: msg, recv_permit }: IncomingFrame) {
        self.delay_if_registering(move |this| {
            let _span = tracing::debug_span!(
                target: "network",
                "handle",
                handler = "bytes",
                actor = "PeerActor",
                msg_len = msg.len(),
                peer = %this.peer_info)
            .entered();

            if this.closing_reason.is_some() {
                tracing::warn!(target: "network", peer_type = ?this.peer_type, "received message from closing connection, ignoring");
                return;
            }

            // Message type agnostic stats.
            {
                metrics::PEER_DATA_RECEIVED_BYTES.inc_by(msg.len() as u64);
                tracing::trace!(target: "network", msg_len=msg.len());
                this.tracker.lock().increment_received(&this.clock, msg.len() as u64);
            }

            let (header, mut peer_msg) = match PeerMessage::deserialize_frames(&msg) {
                Ok(parsed) => parsed,
                Err(err) => {
                    tracing::debug!(
                        target: "network",
                        header = %near_fmt::AbbrBytes(msg.header.as_ref().map(|h| h.as_slice())),
                        body = %near_fmt::AbbrBytes(&msg.body),
                        peer_info = %this.peer_info,
                        %err,
                        "can't parse PeerMessage frames");
                    return;
                }
            };
            if let Err(err) = check_header_matches_body(msg.encoding, header.as_ref(), &peer_msg) {
                tracing::debug!(target: "network", peer_info = %this.peer_info, %err, "header kind doesn't match body kind");
                this.stop(ClosingReason::StreamError);
                return;
            }
            if this.encoding.is_none() {
                // The stream accepts messages only in the encoding of the first one, see
                // `FramedStream::run_recv_loop`.
                this.encoding = Some(msg.encoding);
                tracing::debug!(target: "network", encoding = ?msg.encoding, peer_info = %this.peer_info, "negotiated encoding");
            }

            // Enforce a per-message-type size limit.
            // The body of a borsh-encoded message is checked before it is read, see `stream`.
            let max_size = peer_msg.max_size();
            if msg.body.len() > max_size {
                let msg_variant = peer_msg.msg_variant();
                metrics::MessageDropped::TooLargeForType.inc_msg_type(msg_variant);
                tracing::debug!(
                    target: "network",
                    peer_info = %this.peer_info,
                    %msg_variant,
                    msg_len = msg.body.len(),
                    max_size,
                    "received a message exceeding the size limit for its type, dropping it",
                );
                return;
            }

            tracing::trace!(target: "network", %peer_msg, "received message");

            let now = this.clock.now();
            {
                let labels = [peer_msg.msg_variant()];
                metrics::PEER_MESSAGE_RECEIVED_BY_TYPE_TOTAL.with_label_values(&labels).inc();
                metrics::PEER_MESSAGE_RECEIVED_BY_TYPE_BYTES
                    .with_label_values(&labels)
                    .inc_by(msg.len() as u64);
                if !this.received_messages_rate_limits.is_allowed(&peer_msg, now) {
                    metrics::PEER_MESSAGE_RATE_LIMITED_BY_TYPE_TOTAL.with_label_values(&labels).inc();
                    tracing::debug!(target: "network", peer_info = %this.peer_info, msg_variant = %peer_msg.msg_variant(), "peer is being rate limited for message");
                    return;
                }
            }
            match &this.peer_status {
                PeerStatus::Connecting { .. } => this.handle_msg_connecting(peer_msg),
                PeerStatus::Ready(conn) => {
                    if this.closing_reason.is_some() {
                        tracing::warn!(target: "network", %peer_msg, peer_type = ?this.peer_type, "received message from closing connection, ignoring");
                        return;
                    }
                    conn.last_time_received_message.store(now);
                    // Check if the message type is allowed given the TIER of the connection:
                    // TIER1 connections are reserved exclusively for BFT consensus messages.
                    if !conn.tier.is_allowed_receive(&peer_msg) {
                        tracing::warn!(target: "network", msg_variant = %peer_msg.msg_variant(), tier = ?conn.tier, "received message on connection, disconnecting");
                        // TODO(gprusak): this is abusive behavior. Consider banning for it.
                        this.stop(ClosingReason::DisallowedMessage);
                        return;
                    }

                    // Optionally, ignore any received tombstones after startup. This is to
                    // prevent overload from too much accumulated deleted edges.
                    //
                    // We have similar code to skip sending tombstones, here we handle the
                    // case when our peer doesn't use that logic yet.
                    if let Some(skip_tombstones) = this.network_state.config.skip_tombstones {
                        if let PeerMessage::SyncRoutingTable(routing_table) = &mut peer_msg {
                            if conn.established_time + skip_tombstones > now {
                                routing_table
                                    .edges
                                    .retain(|edge| edge.edge_type() == EdgeState::Active);
                                metrics::EDGE_TOMBSTONE_RECEIVING_SKIPPED.inc();
                            }
                        }
                    }
                    // Handle the message.
                    this.handle_msg_ready(conn.clone(), peer_msg, recv_permit);
                }
            }
        });
    }
}

impl messaging::Handler<SpanWrapped<SendMessage>> for PeerActor {
    fn handle(&mut self, msg: SpanWrapped<SendMessage>) {
        self.delay_if_registering(move |this| {
            let msg = msg.span_unwrap();
            this.send_message_inner(&msg.message, msg.reserved_permit, msg.forwarded_from);
        });
    }
}

/// Messages from PeerManager to Peer
#[derive(Debug)]
pub(crate) struct Stop {
    pub ban_reason: Option<ReasonForBan>,
}

impl messaging::Handler<SpanWrapped<Stop>> for PeerActor {
    fn handle(&mut self, msg: SpanWrapped<Stop>) {
        self.delay_if_registering(move |this| {
            let msg = msg.span_unwrap();
            this.stop(match msg.ban_reason {
                Some(reason) => ClosingReason::Ban(reason),
                None => ClosingReason::PeerManagerRequest,
            });
        });
    }
}

type InboundHandshakePermit = tokio::sync::OwnedSemaphorePermit;

#[derive(Debug)]
#[allow(dead_code)]
enum ConnectingStatus {
    Inbound(InboundHandshakePermit),
    Outbound { _permit: connection::OutboundHandshakePermit, handshake_spec: HandshakeSpec },
}

/// State machine of the PeerActor.
/// The transition graph for inbound connection is:
/// Connecting(Inbound) -> Ready
/// for outbound connection is:
/// Connecting(Outbound) -> Ready
///
/// From every state the PeerActor can be immediately shut down.
/// In the Connecting state only Handshake-related messages are allowed.
/// All the other messages can be exchanged only in the Ready state.
///
/// For the exact process of establishing a connection between peers,
/// see PoolSnapshot in chain/network/src/peer_manager/connection.rs.
#[derive(Debug)]
#[allow(dead_code)]
enum PeerStatus {
    /// Handshake in progress.
    Connecting(HandshakeSignalSender, ConnectingStatus),
    /// Ready to go.
    Ready(Arc<connection::Connection>),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The parsed header must match the decoded body.
    #[test]
    fn check_borsh_frames_matches_header_and_body() {
        let msg =
            PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });
        let frames = msg.serialize_with_encoding(Encoding::Borsh);
        let (header, decoded) = PeerMessage::deserialize_frames(&frames).unwrap();
        assert_eq!(decoded, msg);
        assert!(check_header_matches_body(Encoding::Borsh, header.as_ref(), &decoded).is_ok());

        let other = PeerMessage::Disconnect(Disconnect { remove_from_connection_store: false });
        assert!(check_header_matches_body(Encoding::Borsh, header.as_ref(), &other).is_err());

        // Make a bad message with PeersRequest header and Disconnect body.
        // A header and body of different kinds parse fine, but the check rejects them.
        let mut mismatched_frames = msg.serialize_with_encoding(Encoding::Borsh);
        mismatched_frames.header = other.serialize_with_encoding(Encoding::Borsh).header;
        let (header, decoded) = PeerMessage::deserialize_frames(&mismatched_frames).unwrap();
        assert_eq!(decoded, msg);
        assert!(matches!(
            check_header_matches_body(Encoding::Borsh, header.as_ref(), &decoded),
            Err(stream::NetworkProtocolViolation::KindMismatch { .. })
        ));

        let mut frames_without_header = frames;
        frames_without_header.header = None;
        let (header, decoded) = PeerMessage::deserialize_frames(&frames_without_header).unwrap();
        assert!(header.is_none());
        assert!(check_header_matches_body(Encoding::Borsh, header.as_ref(), &decoded).is_err());

        // Protobuf messages have no header and are not checked.
        let proto = msg.serialize_with_encoding(Encoding::Proto);
        let (header, decoded) = PeerMessage::deserialize_frames(&proto).unwrap();
        assert!(header.is_none());
        assert!(check_header_matches_body(Encoding::Proto, header.as_ref(), &decoded).is_ok());
    }
}
