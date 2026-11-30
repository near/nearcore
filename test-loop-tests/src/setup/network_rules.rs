//! Rules on what travels between nodes: from the moment a rule is added until it is removed, the
//! network drops or reports every request the rule matches. Rules are keyed by account, so a
//! node that is killed and restarted keeps its rules, and a node added later is covered by the
//! rules added for its account before.

use super::peer_manager_actor::{ResentNetworkRequest, TestLoopPeerManagerActor};
use near_async::messaging::CanSend as _;
use near_async::test_loop::sender::TestLoopSender;
use near_async::time::Duration;
use near_network::types::NetworkRequests;
use near_primitives::types::{AccountId, BlockHeight};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

/// Which requests a rule applies to.
pub struct NetworkRequestsMatcher(Box<dyn Fn(&NetworkRequests) -> bool + Send + Sync>);

impl NetworkRequestsMatcher {
    pub fn new(matches: impl Fn(&NetworkRequests) -> bool + Send + Sync + 'static) -> Self {
        Self(Box::new(matches))
    }

    pub fn matches(&self, request: &NetworkRequests) -> bool {
        (self.0)(request)
    }

    /// Matches every block broadcast at a height in `heights`. Requested blocks are answers to
    /// a `BlockRequest`, not broadcasts, so they are not matched.
    pub fn block_broadcasts(heights: Range<BlockHeight>) -> Self {
        Self::new(move |request| match request {
            NetworkRequests::Block { block } => heights.contains(&block.header().height()),
            _ => false,
        })
    }
}

type Observer = Box<dyn Fn(&NetworkRequests) + Send + Sync>;

/// The part of a rule the test keeps: switches it off and says how often it matched.
#[derive(Clone, Default)]
pub struct RuleHandle(Arc<RuleState>);

#[derive(Default)]
struct RuleState {
    removed: AtomicBool,
    matched: AtomicU64,
}

impl RuleHandle {
    /// Removes the rule: nothing matches it from now on.
    pub fn remove(&self) {
        self.0.removed.store(true, Ordering::Relaxed);
    }

    /// How many requests the rule matched so far. A delivery rule counts each recipient's
    /// copy of a request once.
    pub fn matched(&self) -> u64 {
        self.0.matched.load(Ordering::Relaxed)
    }

    fn removed(&self) -> bool {
        self.0.removed.load(Ordering::Relaxed)
    }
}

/// Where a rule sits on a request's way.
#[derive(Clone, PartialEq, Eq)]
enum Scope {
    /// What the account sends, as a whole, before it is routed to its recipients.
    Sent(AccountId),
    /// What reaches `to`, from `from` alone or, when it is `None`, from any sender.
    Delivered { to: AccountId, from: Option<AccountId> },
}

impl Scope {
    fn covers_delivery(&self, from: &AccountId, to: &AccountId) -> bool {
        match self {
            Self::Sent(_) => false,
            Self::Delivered { to: rule_to, from: rule_from } => {
                rule_to == to && rule_from.as_ref().is_none_or(|rule_from| rule_from == from)
            }
        }
    }
}

struct Rule {
    scope: Scope,
    /// `None`: every message, answers and messages that carry no request included.
    matches: Option<NetworkRequestsMatcher>,
    /// `None`: the rule drops what it matches.
    observe: Option<Observer>,
    handle: RuleHandle,
}

impl Rule {
    /// Whether the rule applies to a message carrying `request`, or no request at all.
    fn matches(&self, request: Option<&NetworkRequests>) -> bool {
        match (&self.matches, request) {
            (None, _) => true,
            (Some(matches), Some(request)) => matches.matches(request),
            (Some(_), None) => false,
        }
    }
}

/// The network of one node, through which a test adds rules on the requests the node sends
/// and receives. Obtained via [`super::env::TestLoopEnv::node_network`] and
/// [`super::env::TestLoopEnv::node_network_for_account`].
pub struct TestLoopNodeNetwork<'a> {
    account_id: &'a AccountId,
    rules: NetworkRules,
}

impl<'a> TestLoopNodeNetwork<'a> {
    pub(crate) fn new(account_id: &'a AccountId, rules: NetworkRules) -> Self {
        Self { account_id, rules }
    }

    fn sent(&self) -> Scope {
        Scope::Sent(self.account_id.clone())
    }

    fn delivered(&self) -> Scope {
        Scope::Delivered { to: self.account_id.clone(), from: None }
    }

    /// From now on the node drops every request it sends that `matches`, once per request.
    pub fn drop_messages(&self, matches: NetworkRequestsMatcher) -> RuleHandle {
        self.rules.add(self.sent(), Some(matches), None)
    }

    /// From now on `observe` reports every request the node sends that `matches` and the rules
    /// added before let through, once per request.
    pub fn observe_messages(
        &self,
        matches: NetworkRequestsMatcher,
        observe: impl Fn(&NetworkRequests) + Send + Sync + 'static,
    ) -> RuleHandle {
        self.rules.add(self.sent(), Some(matches), Some(Box::new(observe)))
    }

    /// From now on no request that `matches` reaches the node, from any sender. The other
    /// recipients of the request are not affected: a block broadcast can be dropped for this
    /// node alone. See [`NetworkRules::delivers`] for what a delivery rule cannot see.
    pub fn drop_incoming(&self, matches: NetworkRequestsMatcher) -> RuleHandle {
        self.rules.add(self.delivered(), Some(matches), None)
    }

    /// From now on `observe` reports every request that `matches` and reaches the node, once
    /// per sender, as far as the rules added before let it.
    pub fn observe_incoming(
        &self,
        matches: NetworkRequestsMatcher,
        observe: impl Fn(&NetworkRequests) + Send + Sync + 'static,
    ) -> RuleHandle {
        self.rules.add(self.delivered(), Some(matches), Some(Box::new(observe)))
    }

    /// From now on the node drops every request that `matches` on its way to `to`. The node's
    /// other recipients are not affected: a block broadcast can be dropped for `to` alone.
    pub fn drop_messages_to(&self, to: &AccountId, matches: NetworkRequestsMatcher) -> RuleHandle {
        let scope = Scope::Delivered { to: to.clone(), from: Some(self.account_id.clone()) };
        self.rules.add(scope, Some(matches), None)
    }

    /// From now on nothing travels between the node and `peers`, either way, answers included,
    /// except what production routes through other nodes or connections: state sync, spice data
    /// and chunk part requests with their responses.
    pub fn disconnect(&self, peers: &[AccountId]) -> RuleHandle {
        self.rules.disconnect(self.account_id, peers)
    }

    /// An owned handle to send as the node, see [`NodeSender`].
    pub fn sender(&self) -> NodeSender {
        NodeSender { account_id: self.account_id.clone(), rules: Arc::downgrade(&self.rules.0) }
    }

    /// [`NodeSender::send`].
    pub fn send(&self, request: NetworkRequests) {
        self.sender().send(request);
    }
}

/// Sends requests as a node, past its outgoing rules but through the delivery rules of the
/// recipients: how a test delays or holds back a request it dropped. Keyed by account, so it
/// still reaches the node after a restart. Can be moved into an observer.
///
/// The request gets no answer. A state sync request, whose sender needs the
/// `SelectedDestination` the network answers with, fails when sent this way.
#[derive(Clone)]
pub struct NodeSender {
    account_id: AccountId,
    rules: Weak<Mutex<Inner>>,
}

impl NodeSender {
    /// Sends `request` from the node's peer manager right away, in test-loop time.
    pub fn send(&self, request: NetworkRequests) {
        self.send_after(request, Duration::ZERO);
    }

    /// Sends `request` from the node's peer manager `delay` later, in test-loop time.
    pub fn send_after(&self, request: NetworkRequests, delay: Duration) {
        let rules = NetworkRules(self.rules.upgrade().expect("the test loop env is still alive"));
        rules.peer_manager(&self.account_id).with_delay(delay).send(ResentNetworkRequest(request));
    }
}

/// Every rule of the test, shared by the peer managers of all nodes.
#[derive(Clone, Default)]
pub struct NetworkRules(Arc<Mutex<Inner>>);

#[derive(Default)]
struct Inner {
    /// Rules, in the order they run.
    rules: Vec<Arc<Rule>>,
    /// Per account, the sender of the node's peer manager, which [`NodeSender`] sends from.
    peer_managers: HashMap<AccountId, TestLoopSender<TestLoopPeerManagerActor>>,
}

impl NetworkRules {
    /// Adds a rule after the rules added before, and forgets the removed ones.
    fn add(
        &self,
        scope: Scope,
        matches: Option<NetworkRequestsMatcher>,
        observe: Option<Observer>,
    ) -> RuleHandle {
        let handle = RuleHandle::default();
        self.add_with_handle(&handle, scope, matches, observe);
        handle
    }

    /// Adds a rule that drops what `account_id` sends that `matches`, under `handle`, which it
    /// shares with the rules added under it before: removing the handle removes them all, and
    /// its count covers them all. How a feature puts one switch over its rule on many accounts.
    pub(crate) fn drop_messages_under(
        &self,
        handle: &RuleHandle,
        account_id: &AccountId,
        matches: NetworkRequestsMatcher,
    ) {
        self.add_with_handle(handle, Scope::Sent(account_id.clone()), Some(matches), None);
    }

    fn add_with_handle(
        &self,
        handle: &RuleHandle,
        scope: Scope,
        matches: Option<NetworkRequestsMatcher>,
        observe: Option<Observer>,
    ) {
        let rule = Rule { scope, matches, observe, handle: handle.clone() };
        let mut inner = self.0.lock();
        inner.rules.retain(|rule| !rule.handle.removed());
        inner.rules.push(Arc::new(rule));
    }

    /// Cuts the direct links between `account_id` and `peers`, both ways, under one handle. See
    /// [`TestLoopNodeNetwork::disconnect`] for what still gets through.
    pub(crate) fn disconnect(&self, account_id: &AccountId, peers: &[AccountId]) -> RuleHandle {
        let handle = RuleHandle::default();
        for peer in peers {
            let to_peer = Scope::Delivered { to: peer.clone(), from: Some(account_id.clone()) };
            let from_peer = Scope::Delivered { to: account_id.clone(), from: Some(peer.clone()) };
            self.add_with_handle(&handle, to_peer, None, None);
            self.add_with_handle(&handle, from_peer, None, None);
        }
        handle
    }

    /// Removes every cut link, whoever added it: a ban included.
    pub(crate) fn reconnect_all(&self) {
        for rule in &self.0.lock().rules {
            if rule.matches.is_none() {
                rule.handle.remove();
            }
        }
    }

    /// Records where the requests of `account_id` go out from, when the node is set up. A
    /// restarted node replaces the entry of the node it replaces.
    pub(crate) fn register_peer_manager(
        &self,
        account_id: &AccountId,
        sender: TestLoopSender<TestLoopPeerManagerActor>,
    ) {
        self.0.lock().peer_managers.insert(account_id.clone(), sender);
    }

    fn peer_manager(&self, account_id: &AccountId) -> TestLoopSender<TestLoopPeerManagerActor> {
        self.0
            .lock()
            .peer_managers
            .get(account_id)
            .expect("the node's peer manager is registered at setup")
            .clone()
    }

    /// Whether a delivery rule matches on requests, so the peer managers need a copy of each
    /// request they route to judge its recipients by.
    pub(crate) fn needs_request(&self) -> bool {
        self.0.lock().rules.iter().any(|rule| {
            matches!(rule.scope, Scope::Delivered { .. })
                && rule.matches.is_some()
                && !rule.handle.removed()
        })
    }

    /// Runs `request`, which `from` is sending, through the account's outgoing rules, and
    /// says whether it goes on to be routed.
    pub(crate) fn sends(&self, from: &AccountId, request: &NetworkRequests) -> bool {
        let scope = Scope::Sent(from.clone());
        let rules = self.rules_where(|rule_scope| rule_scope == &scope);
        run(&rules, Some(request))
    }

    /// Runs a message from `from` to `to` through the delivery rules of `to` that cover `from`,
    /// and says whether it reaches `to`. `request` is the request the message carries, or
    /// `None` for a message without one, such as an answer, which only the rules without a
    /// matcher see. Delivery rules do not see state sync requests, which pick their destination
    /// as they are sent, and see the answers to `BlockRequest` and `BlockHeadersRequest` only
    /// as messages without a request. A `routed` message gets past the rules without a matcher,
    /// which cut only the direct link.
    pub(crate) fn delivers(
        &self,
        from: &AccountId,
        to: &AccountId,
        request: Option<&NetworkRequests>,
        routed: bool,
    ) -> bool {
        let mut rules = self.rules_where(|scope| scope.covers_delivery(from, to));
        if routed {
            rules.retain(|rule| rule.matches.is_some());
        }
        run(&rules, request)
    }

    /// The rules whose scope `applies`, in the order they run. Copied out so that observers
    /// run unlocked and may add rules.
    fn rules_where(&self, applies: impl Fn(&Scope) -> bool) -> Vec<Arc<Rule>> {
        let inner = self.0.lock();
        inner.rules.iter().filter(|rule| applies(&rule.scope)).cloned().collect()
    }
}

/// Runs a message through `rules` in order: observers on the way report it, and the first rule
/// that drops it stops it. Returns whether it goes on.
fn run(rules: &[Arc<Rule>], request: Option<&NetworkRequests>) -> bool {
    for rule in rules {
        if rule.handle.removed() || !rule.matches(request) {
            continue;
        }
        rule.handle.0.matched.fetch_add(1, Ordering::Relaxed);
        match (&rule.observe, request) {
            (None, _) => return false,
            (Some(observe), Some(request)) => observe(request),
            (Some(_), None) => unreachable!("an observer always has a matcher"),
        }
    }
    true
}
