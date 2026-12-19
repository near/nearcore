use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Semaphores which limit the total size of the incoming messages held in
/// memory at the same time. A message acquires as many permits as it has
/// bytes, from the semaphore of the connection it arrives on.
///
/// The two semaphores are independent, so the connections limited by one of
/// them can't use up the permits of the connections limited by the other.
#[derive(Clone, Debug)]
pub(crate) struct IncomingMessageSemaphores {
    /// Limits the messages from the TIER1 and TIER2 connections which this
    /// node has dialed and from the inbound TIER1 connections, whose peers are
    /// validators.
    pub trusted: Arc<Semaphore>,
    /// Limits the messages from all the other connections: the inbound TIER2
    /// connections, the TIER3 connections and the inbound connections which
    /// have not completed their handshake yet.
    pub untrusted: Arc<Semaphore>,
}

impl IncomingMessageSemaphores {
    /// Creates the semaphores with `num_permits` permits each.
    pub fn new(num_permits: usize) -> Self {
        let trusted = Arc::new(Semaphore::new(num_permits));
        let untrusted = Arc::new(Semaphore::new(num_permits));
        Self { trusted, untrusted }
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
