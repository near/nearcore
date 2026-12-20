use enum_map::Enum;

pub mod arc_mutex;
pub mod atomic_cell;
pub mod demux;
pub mod outgoing_queue_limiter;
pub mod rate;
pub mod rayon;

#[cfg(test)]
mod tests;

/// A connection uses the same trust classification for incoming and outgoing
/// messages. Each direction has its own independent set of semaphores.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub(crate) enum MessageSemaphoreKind {
    TrustedTier1,
    TrustedOutbound,
    Untrusted,
}

impl MessageSemaphoreKind {
    pub const ALL: [Self; 3] = [Self::TrustedTier1, Self::TrustedOutbound, Self::Untrusted];

    /// Label of the semaphore in the metrics.
    pub fn metric_label(self) -> &'static str {
        match self {
            Self::TrustedTier1 => "trusted_tier1",
            Self::TrustedOutbound => "trusted_outbound",
            Self::Untrusted => "untrusted",
        }
    }
}
