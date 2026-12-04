use super::item::FetchItem;
use super::items::Items;
use super::{
    DataId, MAX_REQUESTED_CODES, MAX_REQUESTED_DATA_IDS, MAX_REQUESTED_PARTS,
    MAX_REQUESTED_WITNESSES,
};
use near_async::time::{Duration, Instant};
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::types::AccountId;
use rand::seq::SliceRandom;
use rand::thread_rng;
#[cfg(test)]
use std::collections::HashSet;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use time::ext::InstantExt as _;

/// One pull request to send: the ordinals requested from `producer` for each item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PullRequest {
    pub(crate) producer: AccountId,
    pub(crate) wants: BTreeMap<DataId, BTreeSet<u64>>,
    /// The id on the wire of each wanted item.
    pub(crate) wire_ids: BTreeMap<DataId, SpiceDataIdentifier>,
}

impl PullRequest {
    /// The producer and the wants keyed by their ids on the wire.
    pub(crate) fn into_wire(self) -> (AccountId, BTreeMap<SpiceDataIdentifier, BTreeSet<u64>>) {
        let Self { producer, wants, mut wire_ids } = self;
        let wants = wants
            .into_iter()
            .map(|(id, ordinals)| {
                let wire_id = wire_ids.remove(&id).expect("every wanted item has a wire id");
                (wire_id, ordinals)
            })
            .collect();
        (producer, wants)
    }
}

/// Pacing and size limits of pulling.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    /// How long a request stays outstanding before it is repeated.
    pub(crate) request_timeout: Duration,
    /// Heights of pushed items pulled at one trigger: the lowest ones holding pullable items.
    pub(crate) pulled_heights_of_pushed_items: NonZeroUsize,
    /// Heights of pull-only items pulled at one trigger for each destination shard: the lowest
    /// ones holding pullable items into it.
    pub(crate) pulled_heights_of_pull_only_items: NonZeroUsize,
    /// Heights of contract code items pulled at one trigger: the lowest ones holding pullable
    /// items.
    pub(crate) pulled_heights_of_code_items: NonZeroUsize,
    /// Items one request may carry.
    pub(crate) max_ids_per_request: NonZeroUsize,
    /// Witness items one request may carry.
    pub(crate) max_witnesses_per_request: NonZeroUsize,
    /// Contract code items one request may carry.
    pub(crate) max_codes_per_request: NonZeroUsize,
    /// Ordinals one request may carry, summed over its items.
    pub(crate) max_parts_per_request: NonZeroUsize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            request_timeout: Duration::milliseconds(600),
            pulled_heights_of_pushed_items: const { NonZeroUsize::new(4).unwrap() },
            pulled_heights_of_pull_only_items: const { NonZeroUsize::new(2).unwrap() },
            pulled_heights_of_code_items: const { NonZeroUsize::new(4).unwrap() },
            max_ids_per_request: const { NonZeroUsize::new(MAX_REQUESTED_DATA_IDS).unwrap() },
            max_witnesses_per_request: const { NonZeroUsize::new(MAX_REQUESTED_WITNESSES).unwrap() },
            max_codes_per_request: const { NonZeroUsize::new(MAX_REQUESTED_CODES).unwrap() },
            max_parts_per_request: const { NonZeroUsize::new(MAX_REQUESTED_PARTS).unwrap() },
        }
    }
}

/// Everything about pulls.
/// At a trigger decides which pullable items to request, from which producers,
/// when an unanswered request is to be repeated.
/// Packs all that into requests.
pub(super) struct Pulls {
    config: Config,
    /// The last request made to each producer for each item.
    requests: HashMap<DataId, HashMap<AccountId, Request>>,
}

/// Items handed to the consumer, with the first trigger after the handover; `None` until that
/// trigger. Their unbound producers are not asked while a request made at that trigger would be
/// outstanding.
pub(super) type Deliveries = HashMap<DataId, Option<Instant>>;

/// A request made to one producer for one item.
struct Request {
    created_at: Instant,
    /// A verified answer arrived; until then the request is outstanding for `request_timeout`
    /// after `created_at`.
    answered: bool,
}

impl Pulls {
    pub(super) fn new(config: Config) -> Self {
        Self { config, requests: HashMap::new() }
    }

    /// Records a verified answer from `producer` for `id`.
    pub(super) fn record_answer(&mut self, id: &DataId, producer: &AccountId) {
        let request = self.requests.get_mut(id).and_then(|requests| requests.get_mut(producer));
        if let Some(request) = request {
            request.answered = true;
        }
    }

    /// Forgets the requests recorded for `id`.
    pub(super) fn forget_requests(&mut self, id: &DataId) {
        self.requests.remove(id);
    }

    /// The requests to issue at `now`, grouped by producer, those for pushed items first.
    /// Traverses the pullable pushed items of the `pulled_heights_of_pushed_items` lowest heights,
    /// the pullable receipt proofs of the `pulled_heights_of_pull_only_items` lowest heights into
    /// each destination shard, and the pullable contract code of the
    /// `pulled_heights_of_code_items` lowest heights, looked up in `items`. Records every request it returns as created at `now`, and `now` as the
    /// first trigger after each of `deliveries` that has none.
    pub(super) fn to_issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
    ) -> Vec<PullRequest> {
        self.issue(now, items, deliveries, |_| true)
    }

    /// The requests `to_issue` returns, restricted to receipt proofs.
    pub(super) fn receipt_proofs_to_issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
    ) -> Vec<PullRequest> {
        self.issue(now, items, deliveries, |id| matches!(id, DataId::ReceiptProof(_)))
    }

    /// The requests `to_issue` returns, restricted to contract code.
    pub(super) fn code_to_issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
    ) -> Vec<PullRequest> {
        self.issue(now, items, deliveries, |id| matches!(id, DataId::ContractCode(_)))
    }

    fn issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
        included: fn(&DataId) -> bool,
    ) -> Vec<PullRequest> {
        let trigger = Trigger::new(now, self.config.request_timeout);
        for delivered_at in deliveries.values_mut() {
            delivered_at.get_or_insert(trigger.at);
        }
        let push_ids = items
            .lowest_pullable_pushed(self.config.pulled_heights_of_pushed_items)
            .filter(|id| included(id));
        let push_wants =
            wants_by_producer(push_ids, items, &mut self.requests, deliveries, &trigger);
        let pull_only_ids = items
            .lowest_pullable_receipt_proofs(self.config.pulled_heights_of_pull_only_items)
            .chain(items.lowest_pullable_code(self.config.pulled_heights_of_code_items))
            .filter(|id| included(id));
        let pull_only_wants =
            wants_by_producer(pull_only_ids, items, &mut self.requests, deliveries, &trigger);
        // TODO(spice-data-distribution): send pull-only requests in a serve-side lane of their own,
        // so they cannot crowd out the requests for pushed items under the server's rate limit.
        push_wants
            .into_iter()
            .chain(pull_only_wants)
            .flat_map(|(producer, wants)| self.pack_requests(producer, wants))
            .collect()
    }

    /// Splits a producer's wants into requests within the request limits; one item's ordinals
    /// may span requests.
    // TODO(spice-data-distribution): a request the server's rate limit drops takes the receipt
    // proofs packed with a witness with it, until the timeout retries them.
    fn pack_requests(&self, producer: AccountId, wants: ProducerWants) -> Vec<PullRequest> {
        let max_ids_per_request = self.config.max_ids_per_request.get();
        let max_witnesses_per_request = self.config.max_witnesses_per_request.get();
        let max_codes_per_request = self.config.max_codes_per_request.get();
        let max_parts_per_request = self.config.max_parts_per_request.get();
        let ProducerWants { wants, mut wire_ids } = wants;
        let mut requests = Vec::new();
        let mut current = PullRequest {
            producer: producer.clone(),
            wants: BTreeMap::new(),
            wire_ids: BTreeMap::new(),
        };
        let mut current_parts = 0;
        let mut current_witnesses = 0;
        let mut current_codes = 0;
        for (id, ordinals) in wants {
            let is_witness = matches!(id, DataId::Witness(_));
            let is_code = matches!(id, DataId::ContractCode(_));
            let wire_id = wire_ids.remove(&id).expect("every wanted item has a wire id");
            for ordinal in ordinals {
                let new_id = !current.wants.contains_key(&id);
                let full = current_parts == max_parts_per_request
                    || (new_id && current.wants.len() == max_ids_per_request)
                    || (new_id && is_witness && current_witnesses == max_witnesses_per_request)
                    || (new_id && is_code && current_codes == max_codes_per_request);
                if full {
                    let next = PullRequest {
                        producer: producer.clone(),
                        wants: BTreeMap::new(),
                        wire_ids: BTreeMap::new(),
                    };
                    requests.push(std::mem::replace(&mut current, next));
                    current_parts = 0;
                    current_witnesses = 0;
                    current_codes = 0;
                }
                if !current.wants.contains_key(&id) {
                    current_witnesses += usize::from(is_witness);
                    current_codes += usize::from(is_code);
                    current.wire_ids.insert(id.clone(), wire_id.clone());
                }
                current.wants.entry(id.clone()).or_default().insert(ordinal);
                current_parts += 1;
            }
        }
        if !current.wants.is_empty() {
            requests.push(current);
        }
        requests
    }

    /// The producers with an outstanding request for `id` at `now`.
    #[cfg(test)]
    pub(super) fn pulling_from(&self, id: &DataId, now: Instant) -> HashSet<AccountId> {
        let Some(requests) = self.requests.get(id) else {
            return HashSet::new();
        };
        let trigger = Trigger::new(now, self.config.request_timeout);
        requests
            .iter()
            .filter(|(_, request)| request.is_outstanding(&trigger))
            .map(|(producer, _)| producer.clone())
            .collect()
    }

    /// Whether any request is remembered for `id`.
    #[cfg(test)]
    pub(super) fn holds_state_for(&self, id: &DataId) -> bool {
        self.requests.contains_key(id)
    }
}

/// The ordinals wanted from one producer for each item, with each item's id on the wire.
#[derive(Default)]
struct ProducerWants {
    wants: BTreeMap<DataId, BTreeSet<u64>>,
    wire_ids: BTreeMap<DataId, SpiceDataIdentifier>,
}

/// The ordinals to request for `ids`, looked up in `items`, grouped by producer.
fn wants_by_producer<'a>(
    ids: impl Iterator<Item = &'a DataId>,
    items: &Items,
    requests: &mut HashMap<DataId, HashMap<AccountId, Request>>,
    deliveries: &Deliveries,
    trigger: &Trigger,
) -> BTreeMap<AccountId, ProducerWants> {
    let mut wants_by_producer: BTreeMap<AccountId, ProducerWants> = BTreeMap::new();
    for id in ids {
        let item = items.get(id).expect("pullable id names a tracked item");
        let recently_delivered = deliveries
            .get(id)
            .copied()
            .flatten()
            .is_some_and(|delivered_at| delivered_at > trigger.stale_cutoff);
        let item_requests = ItemRequests { id, requests, trigger, recently_delivered };
        for (producer, ordinals) in item_requests.ordinals_to_request(item) {
            let producer_wants = wants_by_producer.entry(producer.clone()).or_default();
            producer_wants.wire_ids.insert(id.clone(), item.wire_id(id, &producer));
            producer_wants.wants.insert(id.clone(), ordinals);
        }
    }
    wants_by_producer
}

impl Request {
    fn new(created_at: Instant) -> Self {
        Self { created_at, answered: false }
    }

    fn is_outstanding(&self, trigger: &Trigger) -> bool {
        !self.answered && self.created_at > trigger.stale_cutoff
    }
}

/// One trigger's view of request timing.
struct Trigger {
    /// The creation time of every request this trigger issues.
    at: Instant,
    /// Requests created at or before this time are stale.
    stale_cutoff: Instant,
}

impl Trigger {
    fn new(now: Instant, request_timeout: Duration) -> Self {
        Self { at: now, stale_cutoff: now.sub_signed(request_timeout) }
    }
}

/// One item's requests, judged at one trigger.
struct ItemRequests<'a> {
    id: &'a DataId,
    /// The last request made to each producer, by item.
    requests: &'a mut HashMap<DataId, HashMap<AccountId, Request>>,
    trigger: &'a Trigger,
    /// The item was handed to the consumer within `request_timeout` before this trigger.
    recently_delivered: bool,
}

impl ItemRequests<'_> {
    /// Ordinals of `item` to request, grouped by source.
    /// Each pool gets one request at a time, made to its least recently requested member; each
    /// unbound producer is requested only its own ordinal, and not while the item was recently
    /// delivered.
    fn ordinals_to_request(mut self, item: &FetchItem) -> BTreeMap<AccountId, BTreeSet<u64>> {
        let mut wants: BTreeMap<AccountId, BTreeSet<u64>> = BTreeMap::new();
        for (pool, ordinals) in item.pools() {
            let Some(source) = self.select_source(&pool) else {
                continue;
            };
            // TODO(spice-data-distribution): request only as many missing ordinals as decoding
            // still needs.
            wants.entry(source).or_default().extend(ordinals);
        }
        if self.recently_delivered {
            return wants;
        }
        for (ordinal, producer) in item.unbound_producers() {
            if self.try_request(producer) {
                wants.entry(producer.clone()).or_default().insert(ordinal);
            }
        }
        wants
    }

    fn last_request(&self, producer: &AccountId) -> Option<&Request> {
        self.requests.get(self.id)?.get(producer)
    }

    fn is_outstanding(&self, producer: &AccountId) -> bool {
        self.last_request(producer).is_some_and(|request| request.is_outstanding(self.trigger))
    }

    fn record(&mut self, producer: AccountId) {
        let request = Request::new(self.trigger.at);
        self.requests.entry(self.id.clone()).or_default().insert(producer, request);
    }

    /// Picks the member of `pool` to request from and records the request.
    /// Returns `None` for an empty pool or while any member has an outstanding request.
    /// Prefers a member never requested from, then the one requested from longest ago.
    /// Breaks ties at random, so requesters spread over the pool.
    fn select_source(&mut self, pool: &[&AccountId]) -> Option<AccountId> {
        if pool.iter().any(|member| self.is_outstanding(member)) {
            return None;
        }
        let last_created = |member: &AccountId| self.last_request(member).map(|r| r.created_at);
        let oldest = pool.iter().map(|member| last_created(member)).min()?;
        let candidates: Vec<&AccountId> =
            pool.iter().copied().filter(|member| last_created(member) == oldest).collect();
        let source = candidates
            .choose(&mut thread_rng())
            .copied()
            .expect("the oldest creation time comes from a member of the pool")
            .clone();
        self.record(source.clone());
        Some(source)
    }

    /// Requests from `producer` unless its request is outstanding.
    fn try_request(&mut self, producer: &AccountId) -> bool {
        if self.is_outstanding(producer) {
            return false;
        }
        self.record(producer.clone());
        true
    }
}
