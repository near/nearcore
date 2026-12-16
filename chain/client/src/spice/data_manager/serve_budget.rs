use crate::metrics;
use bytesize::ByteSize;
use near_async::time::Instant;

/// The background budgets of the data server.
#[derive(Clone, Debug)]
pub(crate) struct Config {
    /// For unverified requests; verified ones for an item that is not for the requester or not of
    /// the final head's epoch window; and verified ones the demoted budget is for, once it is in
    /// debt.
    pub(crate) unverified: BudgetConfig,
    /// For requests that qualify for `Priority` but are over their serve cap or more than
    /// [`PRIORITY_HEIGHTS_BELOW_CUTOFF`](super::serve::PRIORITY_HEIGHTS_BELOW_CUTOFF) heights
    /// below the lowest uncertified height.
    pub(crate) demoted: BudgetConfig,
}

/// One background byte budget.
#[derive(Clone, Debug)]
pub(crate) struct BudgetConfig {
    /// Bytes per second the budget refills at.
    pub(crate) bytes_per_second: u64,
    /// Bytes the budget holds at most.
    pub(crate) burst_bytes: u64,
}

impl Default for Config {
    // Unmeasured: the background counters are there to size these.
    fn default() -> Self {
        let budget =
            BudgetConfig { bytes_per_second: ByteSize::mib(8).0, burst_bytes: ByteSize::mib(32).0 };
        Self { unverified: budget.clone(), demoted: budget }
    }
}

/// A background budget of the data server.
#[derive(Clone, Copy, Debug)]
pub(super) enum Budget {
    Unverified,
    Demoted,
}

impl Budget {
    fn label(self) -> &'static str {
        match self {
            Budget::Unverified => "unverified",
            Budget::Demoted => "demoted",
        }
    }
}

/// The background budgets. Unverified requests draw on the unverified budget only; requests the
/// demoted budget is for draw on it, then on the unverified one.
pub(super) struct BackgroundBudgets {
    // TODO(spice-data-distribution): one budget per last-hop connection, so one connection
    // cannot keep every unverified requester refused.
    unverified: BackgroundBudget,
    // TODO(spice-data-distribution): a relay replaying a validator's signed requests spends this
    // budget for every validator, until the network drops replayed messages.
    demoted: BackgroundBudget,
}

impl BackgroundBudgets {
    pub(super) fn new(config: Config) -> Self {
        let Config { unverified, demoted } = config;
        Self {
            unverified: BackgroundBudget::new(unverified),
            demoted: BackgroundBudget::new(demoted),
        }
    }

    /// Leave to serve one request for data of `kind`, whose own budget is `own`, at `now`: from
    /// the first budget it may draw on that is not in debt, or `None` if every one is.
    #[must_use]
    pub(super) fn admit(
        &mut self,
        own: Budget,
        kind: &'static str,
        now: Instant,
    ) -> Option<Admission<'_>> {
        let order: &[Budget] = match own {
            Budget::Unverified => &[Budget::Unverified],
            Budget::Demoted => &[Budget::Demoted, Budget::Unverified],
        };
        let Some(&budget) = order.iter().find(|&&budget| self.bucket(budget).admits(now)) else {
            metrics::SPICE_DATA_SERVE_BACKGROUND_REFUSED
                .with_label_values(&[kind, own.label()])
                .inc();
            return None;
        };
        Some(Admission { budget, kind, bucket: self.bucket(budget) })
    }

    fn bucket(&mut self, budget: Budget) -> &mut BackgroundBudget {
        match budget {
            Budget::Unverified => &mut self.unverified,
            Budget::Demoted => &mut self.demoted,
        }
    }
}

/// Leave to serve one request, given by a background budget that was not in debt. It holds that
/// budget until it is charged, so the budget's balance falls below zero by at most one charge.
/// Dropping it charges nothing.
pub(super) struct Admission<'a> {
    budget: Budget,
    kind: &'static str,
    bucket: &'a mut BackgroundBudget,
}

impl Admission<'_> {
    /// Charges `bytes` to the budget that gave this admission.
    pub(super) fn charge(self, bytes: u64) {
        let Admission { budget, kind, bucket } = self;
        bucket.balance = bucket.balance.saturating_sub(scaled(bytes));
        metrics::SPICE_DATA_SERVE_BACKGROUND_CHARGED_BYTES
            .with_label_values(&[kind, budget.label()])
            .inc_by(bytes);
    }
}

/// Bytes this node may serve on the background lane: a token bucket refilled at a rate up to a
/// burst. It admits while not in debt.
struct BackgroundBudget {
    config: BudgetConfig,
    /// Bytes times nanoseconds per second, so a refill of `bytes_per_second` times elapsed
    /// nanoseconds is exact however often it runs.
    balance: i128,
    /// When the balance was last refilled; `None` until the first admission check.
    refilled_at: Option<Instant>,
}

const NANOS_PER_SECOND: i128 = 1_000_000_000;

impl BackgroundBudget {
    /// A full bucket.
    fn new(config: BudgetConfig) -> Self {
        let balance = scaled(config.burst_bytes);
        Self { config, balance, refilled_at: None }
    }

    /// Whether a request may be served at `now`: the bucket, refilled up to `now`, is not in debt.
    fn admits(&mut self, now: Instant) -> bool {
        if let Some(refilled_at) = self.refilled_at {
            let elapsed = now.saturating_duration_since(refilled_at).as_nanos();
            let refill = u128::from(self.config.bytes_per_second).saturating_mul(elapsed);
            self.balance = self
                .balance
                .saturating_add(i128::try_from(refill).unwrap_or(i128::MAX))
                .min(scaled(self.config.burst_bytes));
        }
        self.refilled_at = Some(now);
        self.balance > 0
    }
}

fn scaled(bytes: u64) -> i128 {
    i128::from(bytes) * NANOS_PER_SECOND
}
