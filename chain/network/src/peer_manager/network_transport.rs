use crate::concurrency::MessageSemaphoreKind;
use crate::concurrency::outgoing_queue_limiter::OutgoingPermit;
use crate::network_protocol::PeerInfo;
use crate::tcp;
use crate::types::{PeerMessage, ReasonForBan};
use near_async::time;
use near_primitives::network::PeerId;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::oneshot;

/// The narrow interface between business logic (NetworkState) and message
/// delivery. This is the ONLY thing that differs between production
/// (TcpTransport) and testloop (TestLoopTransport).
///
/// NetworkState receives `&dyn NetworkTransport` (or `Arc<dyn>` for
/// closures) as a method parameter. PMA holds `Arc<dyn NetworkTransport>`.
#[allow(dead_code)]
pub trait NetworkTransport: Send + Sync + 'static {
    /// Deliver a message to a specific peer over the given tier.
    /// Returns true if the message was enqueued; false if not connected.
    fn send_message(&self, tier: tcp::Tier, peer_id: PeerId, msg: Arc<PeerMessage>) -> bool;

    /// Like `send_message`, but the caller has already reserved bytes
    /// against the outgoing queue limiter (e.g. before producing a state-sync
    /// or epoch-sync response). The sender adjusts the reservation to the
    /// actual connection and frame size and releases it when the frame drains. Returns
    /// false if the peer isn't connected; the permit is dropped in that case.
    fn send_message_with_permit(
        &self,
        tier: tcp::Tier,
        peer_id: PeerId,
        msg: Arc<PeerMessage>,
        permit: OutgoingPermit,
    ) -> bool {
        // Default impl ignores the permit and falls back to plain send_message.
        // TestLoopTransport overrides this if it needs to track permits.
        let _ = permit;
        self.send_message(tier, peer_id, msg)
    }

    /// Like `send_message`, for a routed message which this node forwards for
    /// another peer. `received_on` is the class of the connection the message
    /// was received on. A message received on an untrusted connection uses the
    /// untrusted outgoing budget, whatever the class of the connection it is
    /// sent on.
    fn send_forwarded_message(
        &self,
        tier: tcp::Tier,
        peer_id: PeerId,
        msg: Arc<PeerMessage>,
        received_on: MessageSemaphoreKind,
    ) -> bool {
        // Default impl is for transports without outgoing budgets.
        let _ = received_on;
        self.send_message(tier, peer_id, msg)
    }

    /// Broadcast a message to all connected TIER2 peers. T1 and T3 do
    /// not have broadcast semantics. Must be synchronous (enqueue-only)
    /// — stop_actor calls this and is itself synchronous.
    fn broadcast_message(&self, msg: Arc<PeerMessage>);

    /// Initiate a connection to a peer. Returns a ConnectHandle that can
    /// be awaited or dropped (fire-and-forget).
    /// Idempotent: no-op if already connected or handshaking.
    fn connect_to_peer(
        &self,
        _clock: &time::Clock,
        _peer_info: PeerInfo,
        _tier: tcp::Tier,
    ) -> ConnectHandle {
        ConnectHandle::noop()
    }

    /// Closes the connection to a peer on the given tier.
    fn disconnect_peer(&self, _tier: tcp::Tier, _peer_id: &PeerId) {}

    /// Closes the connections to a peer on every tier, with `ban_reason`
    /// as the closing reason.
    fn ban_peer(&self, _peer_id: &PeerId, _ban_reason: ReasonForBan) {}

    /// Close the Tier3 connections on which nothing has been sent or received for longer than
    /// `idle_timeout`.
    fn stop_idle_tier3_connections(&self, _now: time::Instant, _idle_timeout: time::Duration) {}

    /// Graceful shutdown.
    fn shutdown(&self) {}

    /// Snapshot of transport-level state for monitoring, eviction, and
    /// capacity checks. Read-only, no side effects.
    ///
    /// Production: reads Pool snapshots and Connection atomics.
    /// Testloop: returns default (0 pending, empty tier2_peer_stats).
    fn transport_info(&self) -> TransportInfo {
        TransportInfo::default()
    }
}

/// Transport-level snapshot returned by `transport_info()`.
#[derive(Default)]
pub struct TransportInfo {
    /// Set of peer IDs with in-flight outbound handshakes (not yet connected).
    /// Used by validate_new_connection for capacity checks AND by
    /// monitor_peers_trigger to skip peers we are already trying to connect to.
    pub pending_outbound: HashSet<PeerId>,
    /// Per-peer transport stats keyed by peer_id. Only data that lives
    /// on the transport layer (bandwidth rates, timing). Business logic
    /// metadata (block_info, archival, etc.) is on ConnectedPeerState.
    pub tier2_peer_stats: HashMap<PeerId, PeerTransportStats>,
}

/// Per-peer transport-level stats (read-only, no side effects).
pub struct PeerTransportStats {
    pub last_time_received_message: time::Instant,
    pub last_time_peer_requested: Option<time::Instant>,
    pub received_bytes_per_sec: u64,
    pub received_messages_per_sec: u64,
    pub sent_bytes_per_sec: u64,
}

/// Error returned by connect_to_peer.
#[derive(Debug)]
pub enum ConnectError {
    /// The connection attempt failed (TCP dial, handshake, or register).
    Failed,
    /// The sender was dropped before a result was sent.
    Cancelled,
}

/// Handle returned by `connect_to_peer`. Implements `Future` so callers
/// can `.await` it directly, or drop it for fire-and-forget. The
/// spawned dial + handshake task lives on the transport's spawner
/// independently of the handle — dropping the handle doesn't cancel
/// the work, it only stops listening for the result.
#[allow(dead_code)]
pub struct ConnectHandle {
    rx: oneshot::Receiver<Result<(), ConnectError>>,
}

impl ConnectHandle {
    pub(crate) fn new(rx: oneshot::Receiver<Result<(), ConnectError>>) -> Self {
        Self { rx }
    }

    pub fn noop() -> Self {
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(Ok(()));
        Self { rx }
    }
}

impl Future for ConnectHandle {
    type Output = Result<(), ConnectError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.rx).poll(cx).map(|r| r.unwrap_or(Err(ConnectError::Cancelled)))
    }
}
