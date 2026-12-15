use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::{NetworkRequestsMatcher, NodeSender};
use crate::setup::state::EndorsementDelay;
use near_network::types::NetworkRequests;
use near_primitives::block_header::ApprovalInner;
use near_primitives::hash::CryptoHash;
use near_primitives::types::BlockHeight;
use near_store::adapter::StoreAdapter;
use near_store::adapter::chain_store::ChainStoreAdapter;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl TestLoopEnv {
    /// Set the endorsement propagation delay to `delay_height` blocks. Safe to call
    /// unconditionally: the rules that hold endorsements back are added on the first non-zero
    /// call, and calling it again after `add_node` adds them for the accounts that have none
    /// yet. A restarted node keeps the rules of its account.
    pub fn delay_endorsements_propagation(&self, delay_height: u64) {
        for node in &self.node_datas {
            node.set_expected_execution_delay(delay_height);
        }
        let any_rule =
            self.node_datas.iter().any(|node| node.endorsement_delay().rule.get().is_some());
        if delay_height == 0 && !any_rule {
            return;
        }
        for (index, node) in self.node_datas.iter().enumerate() {
            let delay = node.endorsement_delay().clone();
            if delay.rule.get().is_some() {
                continue;
            }
            // The endorsed block's height comes from the node's store, so an endorsement of a
            // block the node has not received yet stays held until it has. The store is the
            // killed node's after a restart, which is the same one as long as the restart
            // reuses its storage.
            let chain_store = self
                .test_loop
                .data
                .get(&node.client_sender.actor_handle())
                .client
                .chain
                .chain_store
                .store()
                .chain_store();
            let network = self.node_network(index);
            let held = Arc::new(HeldEndorsements {
                sender: network.sender(),
                chain_store,
                delay: delay.clone(),
                state: Default::default(),
            });
            let is_delayed = {
                let delay = delay.clone();
                move |request: &NetworkRequests| {
                    delay.blocks.load(Ordering::Relaxed) > 0
                        && matches!(request, NetworkRequests::SpiceChunkEndorsement(..))
                }
            };
            let is_delayed_clone = is_delayed.clone();
            network.observe_messages(NetworkRequestsMatcher::new(|_| true), move |request| {
                held.note_sent(request);
                if is_delayed_clone(request) {
                    held.hold(request.clone());
                }
            });
            let rule = network.drop_messages(NetworkRequestsMatcher::new(is_delayed));
            let _ = delay.rule.set(rule);
        }
    }
}

/// The endorsements one node holds back, sent once the node has shown it knows a block more
/// than the delay past the endorsed one.
struct HeldEndorsements {
    sender: NodeSender,
    chain_store: ChainStoreAdapter,
    delay: Arc<EndorsementDelay>,
    state: Mutex<HeldState>,
}

#[derive(Default)]
struct HeldState {
    /// Oldest first.
    endorsements: Vec<NetworkRequests>,
    /// The latest block height the node has shown it knows.
    seen_height: BlockHeight,
    /// Cache of the endorsed blocks' heights.
    endorsed_heights: HashMap<CryptoHash, BlockHeight>,
}

impl HeldEndorsements {
    fn hold(&self, endorsement: NetworkRequests) {
        self.state.lock().endorsements.push(endorsement);
    }

    /// Raises the height the node has shown it knows to what `request` shows, and sends the
    /// held endorsements this lets go.
    fn note_sent(&self, request: &NetworkRequests) {
        let ready = {
            let mut state = self.state.lock();
            if let Some(height) = seen_height_of(request) {
                state.seen_height = state.seen_height.max(height);
            }
            let state = &mut *state;
            let (ready, held) = mem::take(&mut state.endorsements)
                .into_iter()
                .partition(|endorsement| self.is_ready(state, endorsement));
            state.endorsements = held;
            ready
        };
        for endorsement in ready {
            self.sender.send(endorsement);
        }
    }

    fn is_ready(&self, state: &mut HeldState, endorsement: &NetworkRequests) -> bool {
        let NetworkRequests::SpiceChunkEndorsement(_, endorsement) = endorsement else {
            return true;
        };
        let block_hash = *endorsement.block_hash();
        let height = match state.endorsed_heights.get(&block_hash) {
            Some(height) => *height,
            None => {
                let Ok(header) = self.chain_store.get_block_header(&block_hash) else {
                    return false;
                };
                state.endorsed_heights.insert(block_hash, header.height());
                header.height()
            }
        };
        height + self.delay.blocks.load(Ordering::Relaxed) < state.seen_height
    }
}

/// The block height a request shows its sender knows: a block it broadcasts, or the parent of
/// a block it approves or skips.
fn seen_height_of(request: &NetworkRequests) -> Option<BlockHeight> {
    match request {
        NetworkRequests::Block { block } => Some(block.header().height()),
        NetworkRequests::Approval { approval_message } => {
            let approval = &approval_message.approval;
            match approval.inner {
                ApprovalInner::Endorsement(_) => approval.target_height.checked_sub(1),
                ApprovalInner::Skip(parent_height) => Some(parent_height),
            }
        }
        _ => None,
    }
}
