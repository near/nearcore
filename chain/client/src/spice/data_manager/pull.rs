use super::item::CodedItem;
use super::items::Items;
use super::{
    AtHeight, CodedId, ContractCodeId, MAX_REQUESTED_CODES, MAX_REQUESTED_DATA_IDS,
    MAX_REQUESTED_PARTS, MAX_REQUESTED_WITNESSES,
};
use near_async::time::{Duration, Instant};
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, SpiceChunkId};
use rand::seq::SliceRandom;
use rand::thread_rng;
#[cfg(test)]
use std::collections::HashSet;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use time::ext::InstantExt as _;

/// One pull request to send: the ordinals requested from `producer` for each coded item, and the
/// contract code requested whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PullRequest {
    pub(crate) producer: AccountId,
    pub(crate) wants: BTreeMap<CodedId, BTreeSet<u64>>,
    pub(crate) codes: BTreeSet<ContractCodeId>,
}

/// Code entries a receiver's `SpiceDataRequest` rate limit admits from one peer in one default
/// `request_timeout`: 600 tokens, at 65 per request of `MAX_REQUESTED_CODES` code entries.
const MAX_CODES_PER_SOURCE_PER_TRIGGER: usize = 36;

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
    /// Heights whose missing contract code is pulled at one trigger: the lowest ones holding a
    /// chunk that misses code not delivered and has a source for it.
    pub(crate) pulled_heights_of_missing_code: NonZeroUsize,
    /// Items one request may carry.
    pub(crate) max_ids_per_request: NonZeroUsize,
    /// Witness items one request may carry.
    pub(crate) max_witnesses_per_request: NonZeroUsize,
    /// Contract code items one request may carry.
    pub(crate) max_codes_per_request: NonZeroUsize,
    /// Contract code items asked of one source at one trigger.
    pub(crate) max_codes_per_source_per_trigger: NonZeroUsize,
    /// Ordinals one request may carry, summed over its items.
    pub(crate) max_parts_per_request: NonZeroUsize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            request_timeout: Duration::milliseconds(600),
            pulled_heights_of_pushed_items: const { NonZeroUsize::new(4).unwrap() },
            pulled_heights_of_pull_only_items: const { NonZeroUsize::new(2).unwrap() },
            pulled_heights_of_missing_code: const { NonZeroUsize::new(4).unwrap() },
            max_ids_per_request: const { NonZeroUsize::new(MAX_REQUESTED_DATA_IDS).unwrap() },
            max_witnesses_per_request: const { NonZeroUsize::new(MAX_REQUESTED_WITNESSES).unwrap() },
            max_codes_per_request: const { NonZeroUsize::new(MAX_REQUESTED_CODES).unwrap() },
            max_codes_per_source_per_trigger: const {
                NonZeroUsize::new(MAX_CODES_PER_SOURCE_PER_TRIGGER).unwrap()
            },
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
    /// The last request made to each producer for each coded item.
    requests: HashMap<CodedId, HashMap<AccountId, Request>>,
    /// The pulls of each contract code, shared by every chunk missing it. Pruned below the heights
    /// certification passed.
    code: HashMap<CodeHash, CodePulls>,
    /// Senders of bytes not hashing to a code hash, each with the height certification passes
    /// before it is a source of that code again, however often chunks miss the code anew.
    bad_code_senders: HashMap<CodeHash, HashMap<AccountId, BlockHeight>>,
}

/// The pulls of one contract code, made for any chunk missing it.
#[derive(Default)]
struct CodePulls {
    /// The last request made to each source.
    requests: HashMap<AccountId, Request>,
    /// The highest block height of a chunk the code was requested for.
    height: BlockHeight,
}

/// An account whose own execution of `chunk`, a chunk missing the code, accessed the code, so it
/// can serve the code for that chunk.
struct Source<'a> {
    account: &'a AccountId,
    chunk: &'a AtHeight<SpiceChunkId>,
}

/// How an answer carrying contract code stands against the pulls made for the code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CodeAnswer {
    /// Its sender was asked for the code while it is pulled.
    Asked,
    /// Its sender was not asked for the code, or the code is not pulled.
    NotAsked,
}

/// The items one call issues requests for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    All,
    ReceiptProofs,
    ContractCode,
}

impl Scope {
    fn includes_coded(self, id: &CodedId) -> bool {
        match self {
            Scope::All => true,
            Scope::ReceiptProofs => matches!(id, CodedId::ReceiptProof(_)),
            Scope::ContractCode => false,
        }
    }

    fn includes_code(self) -> bool {
        matches!(self, Scope::All | Scope::ContractCode)
    }
}

/// Items handed to the consumer, with the first trigger after the handover; `None` until that
/// trigger. Their unbound producers are not asked while a request made at that trigger would be
/// outstanding.
pub(super) type Deliveries = HashMap<CodedId, Option<Instant>>;

/// A request made to one producer for one item.
struct Request {
    created_at: Instant,
    /// A verified answer arrived; until then the request is outstanding for `request_timeout`
    /// after `created_at`.
    answered: bool,
}

impl Pulls {
    pub(super) fn new(config: Config) -> Self {
        Self {
            config,
            requests: HashMap::new(),
            code: HashMap::new(),
            bad_code_senders: HashMap::new(),
        }
    }

    /// How an answer from `sender` carrying `code_hash` stands against the pulls made.
    pub(super) fn code_answer(&self, code_hash: &CodeHash, sender: &AccountId) -> CodeAnswer {
        match self.code.get(code_hash) {
            Some(pulls) if pulls.requests.contains_key(sender) => CodeAnswer::Asked,
            _ => CodeAnswer::NotAsked,
        }
    }

    /// Records `sender`'s answer of bytes not hashing to `code_hash`. While the code is pulled,
    /// keeps `sender` out of its sources until certification passes `until`; with no `until`, the
    /// sender stays a source.
    pub(super) fn record_bad_code_answer(
        &mut self,
        code_hash: &CodeHash,
        sender: AccountId,
        until: Option<BlockHeight>,
    ) {
        let Some(pulls) = self.code.get_mut(code_hash) else {
            return;
        };
        if let Some(request) = pulls.requests.get_mut(&sender) {
            request.answered = true;
        }
        let Some(until) = until else {
            tracing::debug!(target: "spice_data_distribution", ?code_hash, ?sender, "no block processed yet; not excluding a bad code sender");
            return;
        };
        let senders = self.bad_code_senders.entry(code_hash.clone()).or_default();
        let excluded_until = senders.entry(sender).or_insert(until);
        *excluded_until = (*excluded_until).max(until);
    }

    /// Forgets the pulls of `code_hash`; a later need for it starts afresh.
    pub(super) fn forget_code(&mut self, code_hash: &CodeHash) {
        self.code.remove(code_hash);
    }

    /// Forgets the pulls of the code last requested for a chunk below `height`, and the bad code
    /// senders excluded until a height below it.
    pub(super) fn prune_code_below(&mut self, height: BlockHeight) {
        self.code.retain(|_, pulls| pulls.height >= height);
        self.bad_code_senders.retain(|_, senders| {
            senders.retain(|_, until| *until >= height);
            !senders.is_empty()
        });
    }

    /// Records a verified answer from `producer` for `id`.
    pub(super) fn record_answer(&mut self, id: &CodedId, producer: &AccountId) {
        let request = self.requests.get_mut(id).and_then(|requests| requests.get_mut(producer));
        if let Some(request) = request {
            request.answered = true;
        }
    }

    /// Forgets the requests recorded for `id`.
    pub(super) fn forget_requests(&mut self, id: &CodedId) {
        self.requests.remove(id);
    }

    /// The requests to issue at `now`, grouped by producer, those for pushed items first.
    /// Traverses the pullable pushed items of the `pulled_heights_of_pushed_items` lowest heights,
    /// the pullable receipt proofs of the `pulled_heights_of_pull_only_items` lowest heights into
    /// each destination shard, and the pullable contract code of the
    /// `pulled_heights_of_missing_code` lowest heights holding any with a source, looked up in
    /// `items`. Records every request it returns as created at `now`, and `now` as the first
    /// trigger after each of `deliveries` that has none.
    pub(super) fn to_issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
    ) -> Vec<PullRequest> {
        self.issue(now, items, deliveries, Scope::All)
    }

    /// The requests `to_issue` returns, restricted to receipt proofs.
    pub(super) fn receipt_proofs_to_issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
    ) -> Vec<PullRequest> {
        self.issue(now, items, deliveries, Scope::ReceiptProofs)
    }

    /// The requests `to_issue` returns, restricted to contract code.
    pub(super) fn code_to_issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
    ) -> Vec<PullRequest> {
        self.issue(now, items, deliveries, Scope::ContractCode)
    }

    fn issue(
        &mut self,
        now: Instant,
        items: &Items,
        deliveries: &mut Deliveries,
        scope: Scope,
    ) -> Vec<PullRequest> {
        let trigger = Trigger::new(now, self.config.request_timeout);
        for delivered_at in deliveries.values_mut() {
            delivered_at.get_or_insert(trigger.at);
        }
        let push_items = items
            .lowest_pullable_pushed(self.config.pulled_heights_of_pushed_items)
            .filter(|item| scope.includes_coded(&item.id));
        let push_wants = wants_by_producer(push_items, &mut self.requests, deliveries, &trigger);
        let pull_only_items = items
            .lowest_pullable_receipt_proofs(self.config.pulled_heights_of_pull_only_items)
            .filter(|item| scope.includes_coded(&item.id));
        let mut pull_only_wants =
            wants_by_producer(pull_only_items, &mut self.requests, deliveries, &trigger);
        if scope.includes_code() {
            self.add_code_wants(items, &trigger, &mut pull_only_wants);
        }
        // TODO(spice-data-distribution): send pull-only requests in a serve-side lane of their own,
        // so they cannot crowd out the requests for pushed items under the server's rate limit.
        push_wants
            .into_iter()
            .chain(pull_only_wants)
            .flat_map(|(producer, wants)| self.pack_requests(producer, wants))
            .collect()
    }

    /// Adds a request for each contract code missing at the lowest
    /// `Config::pulled_heights_of_missing_code` heights holding a chunk missing code that has a
    /// source, when the code has no request outstanding: to its source asked longest ago, for that
    /// source's highest chunk missing the code. Bad senders of a code are not its sources.
    /// No source is asked for more than `Config::max_codes_per_source_per_trigger` codes; codes
    /// asked longest ago, never asked first, take a source's budget first.
    fn add_code_wants(
        &mut self,
        items: &Items,
        trigger: &Trigger,
        wants: &mut BTreeMap<AccountId, ProducerWants>,
    ) {
        let mut highest: HashMap<&CodeHash, HashMap<&AccountId, &AtHeight<SpiceChunkId>>> =
            HashMap::new();
        let mut counted = 0;
        for chunks in items.missing_code_by_height() {
            if counted == self.config.pulled_heights_of_missing_code.get() {
                break;
            }
            let mut has_source = false;
            for missing in chunks {
                let bad_senders = self.bad_code_senders.get(missing.code_hash);
                for account in missing.sources {
                    if bad_senders.is_some_and(|senders| senders.contains_key(account)) {
                        continue;
                    }
                    has_source = true;
                    // Heights ascend, so each account ends at its highest chunk.
                    highest.entry(missing.code_hash).or_default().insert(account, missing.chunk);
                }
            }
            counted += usize::from(has_source);
        }
        let mut codes: Vec<_> = highest.into_iter().collect();
        let last_asked = |code_hash: &CodeHash| {
            self.code
                .get(code_hash)
                .and_then(|pulls| pulls.requests.values().map(|request| request.created_at).max())
        };
        codes.sort_by_cached_key(|(code_hash, _)| (last_asked(code_hash), (*code_hash).clone()));
        let budget = self.config.max_codes_per_source_per_trigger.get();
        let mut asked: HashMap<&AccountId, usize> = HashMap::new();
        for (code_hash, sources) in codes {
            let sources: Vec<Source<'_>> = sources
                .into_iter()
                .filter(|(account, _)| asked.get(account).map_or(true, |count| *count < budget))
                .map(|(account, chunk)| Source { account, chunk })
                .collect();
            let pulls = self.code.entry(code_hash.clone()).or_default();
            if pulls.requests.values().any(|request| request.is_outstanding(trigger)) {
                continue;
            }
            let Some(source) =
                least_recently_asked(Some(&pulls.requests), &sources, |source| source.account)
            else {
                continue;
            };
            *asked.entry(source.account).or_default() += 1;
            pulls.record_request(source, trigger.at);
            let id =
                ContractCodeId { chunk: source.chunk.id().clone(), code_hash: code_hash.clone() };
            wants.entry(source.account.clone()).or_default().codes.insert(id);
        }
    }

    /// Splits a producer's wants into requests within the request limits; one item's ordinals
    /// may span requests. Code entries count toward no coded limit, so they fill the coded
    /// requests first.
    // TODO(spice-data-distribution): a request the server's rate limit drops takes the receipt
    // proofs packed with a witness with it, until the timeout retries them.
    fn pack_requests(&self, producer: AccountId, wants: ProducerWants) -> Vec<PullRequest> {
        let ProducerWants { coded, codes } = wants;
        let max_ids_per_request = self.config.max_ids_per_request.get();
        let max_witnesses_per_request = self.config.max_witnesses_per_request.get();
        let max_parts_per_request = self.config.max_parts_per_request.get();
        let empty = || PullRequest {
            producer: producer.clone(),
            wants: BTreeMap::new(),
            codes: BTreeSet::new(),
        };
        let mut requests = Vec::new();
        let mut current = empty();
        let mut current_parts = 0;
        let mut current_witnesses = 0;
        for (id, ordinals) in coded {
            let is_witness = matches!(id, CodedId::Witness(_));
            for ordinal in ordinals {
                let new_id = !current.wants.contains_key(&id);
                let full = current_parts == max_parts_per_request
                    || (new_id && current.wants.len() == max_ids_per_request)
                    || (new_id && is_witness && current_witnesses == max_witnesses_per_request);
                if full {
                    requests.push(std::mem::replace(&mut current, empty()));
                    current_parts = 0;
                    current_witnesses = 0;
                }
                if !current.wants.contains_key(&id) {
                    current_witnesses += usize::from(is_witness);
                }
                current.wants.entry(id.clone()).or_default().insert(ordinal);
                current_parts += 1;
            }
        }
        if !current.wants.is_empty() {
            requests.push(current);
        }
        let codes: Vec<_> = codes.into_iter().collect();
        for (index, chunk) in codes.chunks(self.config.max_codes_per_request.get()).enumerate() {
            if index == requests.len() {
                requests.push(empty());
            }
            requests[index].codes = chunk.iter().cloned().collect();
        }
        requests
    }

    /// The producers with an outstanding request for `id` at `now`.
    #[cfg(test)]
    pub(super) fn pulling_from(&self, id: &CodedId, now: Instant) -> HashSet<AccountId> {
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
    pub(super) fn holds_state_for(&self, id: &CodedId) -> bool {
        self.requests.contains_key(id)
    }

    /// Whether any pull is remembered for `code_hash`.
    #[cfg(test)]
    pub(super) fn holds_code_state(&self, code_hash: &CodeHash) -> bool {
        self.code.contains_key(code_hash)
    }
}

/// What is wanted from one producer: the ordinals of each coded item, and contract code whole.
#[derive(Default)]
struct ProducerWants {
    coded: BTreeMap<CodedId, BTreeSet<u64>>,
    codes: BTreeSet<ContractCodeId>,
}

/// The ordinals to request for the coded `items`, grouped by producer.
fn wants_by_producer<'a>(
    items: impl Iterator<Item = &'a CodedItem>,
    requests: &mut HashMap<CodedId, HashMap<AccountId, Request>>,
    deliveries: &Deliveries,
    trigger: &Trigger,
) -> BTreeMap<AccountId, ProducerWants> {
    let mut wants_by_producer: BTreeMap<AccountId, ProducerWants> = BTreeMap::new();
    for item in items {
        let id = &item.id;
        let recently_delivered = deliveries
            .get(id)
            .copied()
            .flatten()
            .is_some_and(|delivered_at| delivered_at > trigger.stale_cutoff);
        let item_requests = ItemRequests { id, requests, trigger, recently_delivered };
        for (producer, ordinals) in item_requests.ordinals_to_request(item) {
            wants_by_producer.entry(producer).or_default().coded.insert(item.id.clone(), ordinals);
        }
    }
    wants_by_producer
}

impl CodePulls {
    /// Records a request made at `at` to `source` for the code.
    fn record_request(&mut self, source: &Source<'_>, at: Instant) {
        self.requests.insert(source.account.clone(), Request::new(at));
        self.height = self.height.max(source.chunk.height());
    }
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
    id: &'a CodedId,
    /// The last request made to each producer, by item.
    requests: &'a mut HashMap<CodedId, HashMap<AccountId, Request>>,
    trigger: &'a Trigger,
    /// The item was handed to the consumer within `request_timeout` before this trigger.
    recently_delivered: bool,
}

impl ItemRequests<'_> {
    /// Ordinals of `item` to request, grouped by source.
    /// Each pool gets one request at a time, made to its least recently requested member; each
    /// unbound producer is requested only its own ordinal, and not while the item was recently
    /// delivered.
    fn ordinals_to_request(mut self, item: &CodedItem) -> BTreeMap<AccountId, BTreeSet<u64>> {
        let mut wants: BTreeMap<AccountId, BTreeSet<u64>> = BTreeMap::new();
        for (pool, tracker) in item.live_pools() {
            let Some(source) = self.select_source(&pool) else {
                continue;
            };
            // TODO(spice-data-distribution): request only as many missing ordinals as decoding
            // still needs.
            wants.entry(source).or_default().extend(tracker.missing_ordinals());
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

    /// Picks the member of `pool` to request from and records the request: the one asked
    /// longest ago. Returns `None` for an empty pool or while any member has an outstanding
    /// request.
    fn select_source(&mut self, pool: &[&AccountId]) -> Option<AccountId> {
        if pool.iter().any(|member| self.is_outstanding(member)) {
            return None;
        }
        let source = least_recently_asked(self.requests.get(self.id), pool, |member| *member)?;
        let source = (*source).clone();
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

/// The member of `pool` asked longest ago according to `requests`, preferring one never asked.
/// Breaks ties at random, so requesters spread over the pool. `None` for an empty pool.
fn least_recently_asked<'a, T>(
    requests: Option<&HashMap<AccountId, Request>>,
    pool: &'a [T],
    account: impl Fn(&T) -> &AccountId,
) -> Option<&'a T> {
    let last_created = |member: &T| {
        requests.and_then(|requests| requests.get(account(member))).map(|r| r.created_at)
    };
    let oldest = pool.iter().map(|member| last_created(member)).min()?;
    let candidates: Vec<&T> = pool.iter().filter(|member| last_created(member) == oldest).collect();
    Some(
        candidates
            .choose(&mut thread_rng())
            .copied()
            .expect("the oldest creation time comes from a member of the pool"),
    )
}
