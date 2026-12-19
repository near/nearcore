use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Semaphores which limit the total size of the incoming messages held in
/// memory at the same time. A message acquires as many permits as it has
/// bytes, from the semaphore of the connection it arrives on.
///
/// The semaphores are independent, so the connections limited by one of them
/// can't use up the permits of the connections limited by another.
///
/// Every connection also has an allowance of its own, which no other
/// connection can use up. A message which fits in the allowance takes its
/// permits from the allowance, or from the semaphore of its connection,
/// whichever has room first. A larger message always takes its permits from
/// the semaphore of its connection.
#[derive(Clone, Debug)]
pub(crate) struct IncomingMessageSemaphores {
    /// Limits the messages from the TIER1 connections, whose peers are
    /// validators: the ones which this node has dialed, and the inbound ones
    /// once they are registered.
    pub trusted_tier1: Arc<Semaphore>,
    /// Limits the messages from the TIER2 connections which this node has
    /// dialed.
    pub trusted_outbound: Arc<Semaphore>,
    /// Limits the messages from all the other connections: the inbound TIER2
    /// connections, the TIER3 connections and the inbound connections which
    /// have not completed their handshake yet.
    pub untrusted: Arc<Semaphore>,
    /// Number of permits in the allowance of every connection.
    pub connection_allowance_bytes: usize,
}

/// Selects one of the `IncomingMessageSemaphores`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IncomingMessageSemaphoreKind {
    TrustedTier1,
    TrustedOutbound,
    Untrusted,
}

impl IncomingMessageSemaphores {
    /// Creates the semaphores with `num_permits` permits each, for
    /// connections with an allowance of `connection_allowance_bytes` permits.
    pub fn new(num_permits: usize, connection_allowance_bytes: usize) -> Self {
        let trusted_tier1 = Arc::new(Semaphore::new(num_permits));
        let trusted_outbound = Arc::new(Semaphore::new(num_permits));
        let untrusted = Arc::new(Semaphore::new(num_permits));
        Self { trusted_tier1, trusted_outbound, untrusted, connection_allowance_bytes }
    }

    /// Returns the semaphore selected by `kind`.
    pub fn get(&self, kind: IncomingMessageSemaphoreKind) -> Arc<Semaphore> {
        match kind {
            IncomingMessageSemaphoreKind::TrustedTier1 => self.trusted_tier1.clone(),
            IncomingMessageSemaphoreKind::TrustedOutbound => self.trusted_outbound.clone(),
            IncomingMessageSemaphoreKind::Untrusted => self.untrusted.clone(),
        }
    }
}

/// A permit obtained when receiving a message from the network.
/// Held alive for as long as the message exists, to limit total
/// memory consumed by incoming messages.
#[derive(Debug)]
#[must_use]
pub struct RecvMessagePermit {
    _permit: Option<OwnedSemaphorePermit>,
}

impl RecvMessagePermit {
    pub fn new(permit: OwnedSemaphorePermit) -> Self {
        Self { _permit: Some(permit) }
    }

    /// For locally-generated messages that don't come from the network.
    pub fn none() -> Self {
        Self { _permit: None }
    }
}
