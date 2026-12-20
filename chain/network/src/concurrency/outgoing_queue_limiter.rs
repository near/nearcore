use crate::concurrency::MessageSemaphoreKind;
use crate::stats::metrics;
use enum_map::{EnumMap, enum_map};
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Each connection class has its own outgoing byte limit. Exhausting one
/// semaphore drops new messages for that class without affecting the others.
/// Messages which take their permits from the allowance of their connection
/// don't count towards these limits.
pub(crate) struct OutgoingQueueLimiter {
    semaphores: EnumMap<MessageSemaphoreKind, Arc<Semaphore>>,
}

impl OutgoingQueueLimiter {
    pub fn new(capacity_bytes: usize) -> Self {
        let semaphores = enum_map! { _ => Arc::new(Semaphore::new(capacity_bytes)) };
        for (kind, semaphore) in &semaphores {
            record_available_permits(kind, semaphore);
        }
        Self { semaphores }
    }

    /// Reserve space before producing a response or enqueueing a frame.
    pub fn try_acquire(&self, kind: MessageSemaphoreKind, bytes: usize) -> Option<OutgoingPermit> {
        let n = u32::try_from(bytes).ok()?;
        let permit = self.semaphores[kind].clone().try_acquire_many_owned(n).ok()?;
        record_available_permits(kind, permit.semaphore());
        Some(OutgoingPermit { permit: Some(permit), kind: Some(kind) })
    }

    /// Reuse a reservation only if it covers the frame on this connection.
    /// A peer can reconnect in the other direction while we prepare a response.
    pub fn try_acquire_for_frame(
        &self,
        kind: MessageSemaphoreKind,
        bytes: usize,
        reserved: Option<OutgoingPermit>,
    ) -> Option<OutgoingPermit> {
        if let Some(mut permit) = reserved {
            if permit.kind == Some(kind) && permit.bytes() >= bytes {
                permit.shrink_to(bytes);
                return Some(permit);
            }
            // Return the estimate before trying to reserve the full frame.
            drop(permit);
        }
        self.try_acquire(kind, bytes)
    }

    /// Test-only. Waits until the semaphore of `kind` has `bytes` worth of permits.
    #[cfg(test)]
    pub async fn acquire_for_test(
        &self,
        kind: MessageSemaphoreKind,
        bytes: usize,
    ) -> OutgoingPermit {
        let n = u32::try_from(bytes).unwrap();
        let permit = self.semaphores[kind].clone().acquire_many_owned(n).await.unwrap();
        OutgoingPermit { permit: Some(permit), kind: Some(kind) }
    }
}

fn record_available_permits(kind: MessageSemaphoreKind, semaphore: &Semaphore) {
    metrics::OUTGOING_QUEUE_AVAILABLE_PERMITS
        .with_label_values(&[kind.metric_label()])
        .set(semaphore.available_permits() as i64);
}

/// Memory permit taken from one of the outgoing messages semaphores or from
/// the allowance of a connection.
pub struct OutgoingPermit {
    /// Always `Some`, except in `drop`.
    permit: Option<OwnedSemaphorePermit>,
    /// `None` for a permit of a connection allowance and for a fake permit,
    /// which have no metric.
    kind: Option<MessageSemaphoreKind>,
}

impl Debug for OutgoingPermit {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("OutgoingPermit").field("bytes", &self.bytes()).finish()
    }
}

impl OutgoingPermit {
    /// Takes `bytes` worth of permits from `connection_allowance`, if it has
    /// room. A message larger than the allowance never fits in it.
    pub(crate) fn try_acquire_from_connection_allowance(
        connection_allowance: &Arc<Semaphore>,
        bytes: usize,
    ) -> Option<Self> {
        let n = u32::try_from(bytes).ok()?;
        let permit = connection_allowance.clone().try_acquire_many_owned(n).ok()?;
        Some(Self { permit: Some(permit), kind: None })
    }

    pub fn bytes(&self) -> usize {
        let Some(permit) = &self.permit else {
            return 0;
        };
        permit.num_permits() as usize
    }

    /// Reduce this reservation down to `new_bytes`, releasing the surplus
    /// back to the semaphore it came from. No-op if `new_bytes >= self.bytes()`. Used
    /// when a message turns out to be smaller than the upper bound we
    /// reserved.
    pub fn shrink_to(&mut self, new_bytes: usize) {
        let cur = self.bytes();
        if new_bytes >= cur {
            return;
        }
        let to_release = cur - new_bytes;
        // `split` peels `to_release` permits off into a fresh OwnedSemaphorePermit.
        // Dropping that returns the bytes to the semaphore.
        let Some(permit) = &mut self.permit else {
            return;
        };
        if let Some(released) = permit.split(to_release) {
            drop(released);
            if let Some(kind) = self.kind {
                record_available_permits(kind, permit.semaphore());
            }
        }
    }

    /// Test-only constructor.
    pub fn fake_for_test() -> Self {
        let sem = Arc::new(Semaphore::new(1));
        let permit = sem.try_acquire_owned().expect("fresh semaphore has capacity");
        Self { permit: Some(permit), kind: None }
    }
}

impl Drop for OutgoingPermit {
    fn drop(&mut self) {
        if let (Some(permit), Some(kind)) = (self.permit.take(), self.kind) {
            let semaphore = permit.semaphore().clone();
            drop(permit);
            record_available_permits(kind, &semaphore);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use MessageSemaphoreKind::{TrustedOutbound, TrustedTier1, Untrusted};

    #[test]
    fn try_acquire_succeeds_under_capacity() {
        let limiter = OutgoingQueueLimiter::new(1000);
        let p = limiter.try_acquire(Untrusted, 400).unwrap();
        assert_eq!(p.bytes(), 400);
    }

    #[test]
    fn try_acquire_fails_over_capacity() {
        let limiter = OutgoingQueueLimiter::new(1000);
        let _p = limiter.try_acquire(Untrusted, 800).unwrap();
        assert!(limiter.try_acquire(Untrusted, 300).is_none());
    }

    #[test]
    fn permit_release_on_drop() {
        let limiter = OutgoingQueueLimiter::new(1000);
        {
            let _p = limiter.try_acquire(Untrusted, 800).unwrap();
            assert!(limiter.try_acquire(Untrusted, 300).is_none());
        }
        assert!(limiter.try_acquire(Untrusted, 300).is_some());
    }

    #[test]
    fn shrink_releases_surplus() {
        let limiter = OutgoingQueueLimiter::new(1000);
        let mut p = limiter.try_acquire(Untrusted, 800).unwrap();
        assert!(limiter.try_acquire(Untrusted, 300).is_none());
        p.shrink_to(100);
        assert_eq!(p.bytes(), 100);
        // 1000 - 100 = 900 available now
        let _q = limiter.try_acquire(Untrusted, 800).unwrap();
    }

    #[test]
    fn shrink_to_larger_is_noop() {
        let limiter = OutgoingQueueLimiter::new(1000);
        let mut p = limiter.try_acquire(Untrusted, 500).unwrap();
        p.shrink_to(800);
        assert_eq!(p.bytes(), 500);
    }

    #[test]
    fn fake_for_test_does_not_touch_real_limiter() {
        let limiter = OutgoingQueueLimiter::new(100);
        let _exhaust = limiter.try_acquire(Untrusted, 100).unwrap();
        // The untrusted queue is fully reserved, but the fake permit comes
        // from its own semaphore so construction still succeeds.
        let _fake = OutgoingPermit::fake_for_test();
    }

    #[test]
    fn message_within_connection_allowance_takes_allowance_permits() {
        let connection_allowance_bytes = 100;
        let connection_allowance = Arc::new(Semaphore::new(connection_allowance_bytes));
        let message_bytes = 60;
        let permit = OutgoingPermit::try_acquire_from_connection_allowance(
            &connection_allowance,
            message_bytes,
        )
        .unwrap();
        assert!(permit.kind.is_none());
        assert_eq!(permit.bytes(), message_bytes);
        assert_eq!(
            connection_allowance.available_permits(),
            connection_allowance_bytes - message_bytes
        );
        // A second message doesn't fit in the rest of the allowance.
        let second_permit = OutgoingPermit::try_acquire_from_connection_allowance(
            &connection_allowance,
            message_bytes,
        );
        assert!(second_permit.is_none());
        drop(permit);
        assert_eq!(connection_allowance.available_permits(), connection_allowance_bytes);
    }

    #[test]
    fn message_larger_than_connection_allowance_takes_no_allowance_permits() {
        let connection_allowance_bytes = 100;
        let connection_allowance = Arc::new(Semaphore::new(connection_allowance_bytes));
        let message_bytes = connection_allowance_bytes + 1;
        let permit = OutgoingPermit::try_acquire_from_connection_allowance(
            &connection_allowance,
            message_bytes,
        );
        assert!(permit.is_none());
        assert_eq!(connection_allowance.available_permits(), connection_allowance_bytes);
    }

    #[test]
    fn message_takes_no_permits_from_connection_without_allowance() {
        let connection_allowance = Arc::new(Semaphore::new(0));
        let message_bytes = 1;
        let permit = OutgoingPermit::try_acquire_from_connection_allowance(
            &connection_allowance,
            message_bytes,
        );
        assert!(permit.is_none());
    }

    #[test]
    fn queues_have_independent_capacity() {
        let limiter = OutgoingQueueLimiter::new(100);
        let untrusted = limiter.try_acquire(Untrusted, 100).unwrap();
        assert!(limiter.try_acquire(Untrusted, 1).is_none());
        let outbound = limiter.try_acquire(TrustedOutbound, 100).unwrap();
        assert!(limiter.try_acquire(TrustedOutbound, 1).is_none());
        let _tier1 = limiter.try_acquire(TrustedTier1, 100).unwrap();
        assert!(limiter.try_acquire(TrustedTier1, 1).is_none());

        drop(outbound);
        assert!(limiter.try_acquire(TrustedOutbound, 100).is_some());
        assert!(limiter.try_acquire(Untrusted, 1).is_none());
        drop(untrusted);
        assert!(limiter.try_acquire(Untrusted, 100).is_some());
        assert!(limiter.try_acquire(TrustedTier1, 1).is_none());
    }

    #[test]
    fn response_is_charged_to_the_sending_connection() {
        let limiter = OutgoingQueueLimiter::new(100);
        let reservation = limiter.try_acquire(TrustedOutbound, 100).unwrap();
        let frame = limiter.try_acquire_for_frame(Untrusted, 60, Some(reservation)).unwrap();
        assert_eq!(frame.bytes(), 60);
        assert!(limiter.try_acquire(Untrusted, 41).is_none());
        let reservation = limiter.try_acquire(TrustedOutbound, 100).unwrap();
        assert!(limiter.try_acquire_for_frame(Untrusted, 41, Some(reservation)).is_none());
        assert!(limiter.try_acquire(TrustedOutbound, 100).is_some());
    }

    #[test]
    fn response_is_charged_for_its_serialized_size() {
        let limiter = OutgoingQueueLimiter::new(100);
        let reservation = limiter.try_acquire(Untrusted, 100).unwrap();
        let frame = limiter.try_acquire_for_frame(Untrusted, 60, Some(reservation)).unwrap();
        assert_eq!(frame.bytes(), 60);
        let reservation = limiter.try_acquire(Untrusted, 40).unwrap();
        assert!(limiter.try_acquire_for_frame(Untrusted, 41, Some(reservation)).is_none());
        drop(frame);
        let reservation = limiter.try_acquire(Untrusted, 40).unwrap();
        let frame = limiter.try_acquire_for_frame(Untrusted, 100, Some(reservation)).unwrap();
        assert_eq!(frame.bytes(), 100);
        assert!(limiter.try_acquire(Untrusted, 1).is_none());
    }
}
