use crate::concurrency::MessageSemaphoreKind;
use crate::concurrency::outgoing_queue_limiter::OutgoingPermit;
use crate::peer_manager::testonly::ActorHandler;

mod accounts_data;
mod connection_pool;
mod forwarded_txs;
mod fuzzers;
mod nonce;
mod public_addr;
mod routing;
mod snapshot_hosts;
mod tier1;
mod tier2;
mod tier3;

/// Before connecting, exhaust every outgoing budget except the one under test.
async fn hold_other_outgoing_permits(
    pm: &ActorHandler,
    allowed: MessageSemaphoreKind,
) -> Vec<OutgoingPermit> {
    pm.with_state(move |state| async move {
        let capacity = state.config.outgoing_queue_limiter_capacity_bytes;
        MessageSemaphoreKind::ALL
            .into_iter()
            .filter(|&kind| kind != allowed)
            .map(|kind| state.outgoing_queue_limiter.try_acquire(kind, capacity).unwrap())
            .collect()
    })
    .await
}
