use crate::doomslug::trackable::TrackableBlockHeightValue;
use crate::metrics;
use near_async::time::{Clock, Duration, Instant, Utc};
use near_chain_configs::MutableConfigValue;
use near_client_primitives::debug::{ApprovalAtHeightStatus, ApprovalHistoryEntry};
use near_crypto::Signature;
use near_primitives::block::{Approval, ApprovalInner};
use near_primitives::hash::CryptoHash;
use near_primitives::types::{AccountId, ApprovalStake, Balance, BlockHeight, BlockHeightDelta};
use near_primitives::validator_signer::ValidatorSigner;
use num_rational::Rational32;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use time::ext::InstantExt as _;
use tracing::{debug_span, field};

/// Have that many iterations in the timer instead of `loop` to prevent potential bugs from blocking
/// the node
const MAX_TIMER_ITERS: usize = 20;

/// How many heights ahead to track approvals. This needs to be sufficiently large so that we can
/// recover after rather long network interruption, but not too large to consume too much memory if
/// someone in the network spams with invalid approvals. Note that we will only store approvals for
/// heights that are targeting us, which is once per as many heights as there are block producers,
/// thus 10_000 heights in practice will mean on the order of one hundred entries.
const MAX_HEIGHTS_AHEAD_TO_STORE_APPROVALS: BlockHeight = 10_000;

// Number of blocks (before head) for which to keep the history of approvals (for debugging).
const MAX_HEIGHTS_BEFORE_TO_STORE_APPROVALS: u64 = 20;

/// Returns true if the height should be retained in the trackers.
fn should_retain_height(height: BlockHeight, head_height: BlockHeight) -> bool {
    height > head_height.saturating_sub(MAX_HEIGHTS_BEFORE_TO_STORE_APPROVALS)
        && height <= head_height + MAX_HEIGHTS_AHEAD_TO_STORE_APPROVALS
}

// Maximum amount of historical approvals that we'd keep for debugging purposes.
const MAX_HISTORY_SIZE: usize = 1000;

/// The threshold for doomslug to create a block.
/// `TwoThirds` means the block can only be produced if at least 2/3 of the stake is approving it,
///             and is what should be used in production (and what guarantees finality)
/// `NoApprovals` means the block production is not blocked on approvals. This is used
///             in many tests (e.g. `cross_shard_tx`) to create lots of forks.
#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub enum DoomslugThresholdMode {
    NoApprovals,
    TwoThirds,
}

/// The result of processing an approval.
#[derive(PartialEq, Eq, Debug)]
pub enum DoomslugBlockProductionReadiness {
    NotReady,
    ReadySince(Instant),
}

struct DoomslugTimer {
    started: Instant,
    last_endorsement_sent: Instant,
    height: BlockHeight,
    endorsement_delay: MutableConfigValue<Duration>,
    min_delay: MutableConfigValue<Duration>,
    max_delay: MutableConfigValue<Duration>,
    chunk_wait_mult: MutableConfigValue<Rational32>,
}

struct DoomslugTip {
    block_hash: CryptoHash,
    height: BlockHeight,
}

impl DoomslugTip {
    /// The tip before Doomslug has seen any block. `set_tip` accepts any height after it.
    fn unset() -> Self {
        Self { block_hash: CryptoHash::default(), height: 0 }
    }
}

struct DoomslugApprovalsTracker {
    clock: Clock,
    witness: HashMap<AccountId, (Approval, Utc)>,
    account_id_to_stakes: HashMap<AccountId, (Balance, Balance)>,
    total_stake_this_epoch: Balance,
    approved_stake_this_epoch: Balance,
    total_stake_next_epoch: Balance,
    approved_stake_next_epoch: Balance,
    time_passed_threshold: Option<Instant>,
    threshold_mode: DoomslugThresholdMode,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
/// Defines whether chunks are ready to be included in a block.
pub enum ChunksReadiness {
    /// Includes timestamp when chunks became ready.
    Ready(Instant),
    NotReady,
}

mod trackable {
    use near_o11y::metrics::IntGauge;
    use near_primitives::types::BlockHeight;

    pub struct TrackableBlockHeightValue(BlockHeight, &'static std::sync::LazyLock<IntGauge>);

    impl TrackableBlockHeightValue {
        pub fn new(value: BlockHeight, gauge: &'static std::sync::LazyLock<IntGauge>) -> Self {
            gauge.set(value as i64);
            Self(value, gauge)
        }

        pub fn get(&self) -> BlockHeight {
            self.0
        }

        pub fn set(&mut self, new: BlockHeight) {
            self.0 = new;
            self.1.set(self.0 as i64);
        }
    }
}

/// Approvals can arrive before the corresponding blocks, and we need a meaningful way to keep as
/// many approvals as possible that can be useful in the future, while not allowing an adversary
/// to spam us with invalid approvals.
/// To that extent, for each `account_id` and each `target_height` we keep exactly one approval,
/// whichever came last. We only maintain those for
///  a) `account_id`s that match the corresponding epoch (and for which we can validate a signature)
///  b) `target_height`s for which we produce blocks
///  c) `target_height`s within a meaningful horizon from the current tip.
/// This class is responsible for maintaining witnesses for the blocks, while also ensuring that
/// only one approval per (`account_id`) is kept. We instantiate one such class per height, thus
/// ensuring that only one approval is kept per (`target_height`, `account_id`). `Doomslug` below
/// ensures that only instances within the horizon are kept, and the user of the `Doomslug` is
/// responsible for ensuring that only approvals for proper account_ids with valid signatures are
/// provided.
struct DoomslugApprovalsTrackersAtHeight {
    clock: Clock,
    approval_trackers: HashMap<ApprovalInner, DoomslugApprovalsTracker>,
    last_approval_per_account: HashMap<AccountId, ApprovalInner>,
}

/// Contains all the logic for Doomslug, but no integration with chain or storage.
pub struct Doomslug {
    clock: Clock,
    /// How many approvals to have before producing a block. In production should be always
    /// `TwoThirds`, but for many tests we use `NoApprovals` to invoke more forks.
    threshold_mode: DoomslugThresholdMode,
    /// Tracks block approvals for each height.
    approval_trackers: HashMap<BlockHeight, DoomslugApprovalsTrackersAtHeight>,
    /// Largest target height for which we issued an approval
    largest_target_height: TrackableBlockHeightValue,
    /// Largest height for which we saw a block containing more endorsements than
    /// doomslug threshold in it.
    largest_final_height: TrackableBlockHeightValue,
    /// Largest height for which we saw threshold approvals (and thus can potentially create a block)
    largest_threshold_height: TrackableBlockHeightValue,
    /// Largest target height of approvals that we've received
    largest_approval_height: TrackableBlockHeightValue,
    /// Information Doomslug tracks about the chain tip
    tip: DoomslugTip,
    /// Whether an endorsement (or in general an approval) was sent since updating the tip
    endorsement_pending: bool,
    /// Information to track the timer (see `start_timer` routine in the paper)
    timer: DoomslugTimer,

    /// Approvals that were created by this doomslug instance (for debugging only).
    /// Keeps up to MAX_HISTORY_SIZE entries.
    history: VecDeque<ApprovalHistoryEntry>,
}

impl DoomslugTimer {
    /// Computes the delay to sleep given the number of heights from the last final block
    /// This is what `T` represents in the paper.
    ///
    /// # Arguments
    /// * `n` - number of heights since the last block with doomslug finality
    ///
    /// # Returns
    /// Duration to sleep
    pub fn get_delay(&self, n: BlockHeightDelta) -> Duration {
        let n32 = u32::try_from(n).unwrap_or(u32::MAX);
        let min_delay = self.min_delay.get();
        let delay_step = min_delay / 10;
        std::cmp::min(self.max_delay.get(), min_delay + delay_step * n32.saturating_sub(2))
    }
}

impl DoomslugApprovalsTracker {
    fn new(
        clock: Clock,
        account_id_to_stakes: HashMap<AccountId, (Balance, Balance)>,
        threshold_mode: DoomslugThresholdMode,
    ) -> Self {
        let (total_stake_this_epoch, total_stake_next_epoch) = account_id_to_stakes.values().fold(
            (Balance::ZERO, Balance::ZERO),
            |(this, next), item| {
                (this.checked_add(item.0).unwrap(), next.checked_add(item.1).unwrap())
            },
        );

        DoomslugApprovalsTracker {
            clock,
            witness: Default::default(),
            account_id_to_stakes,
            total_stake_this_epoch,
            total_stake_next_epoch,
            approved_stake_this_epoch: Balance::ZERO,
            approved_stake_next_epoch: Balance::ZERO,
            time_passed_threshold: None,
            threshold_mode,
        }
    }

    /// Given a single approval (either an endorsement or a skip-message) updates the approved
    /// stake on the block that is being approved, and returns whether the block is now ready to be
    /// produced.
    ///
    /// # Arguments
    /// * approval - the approval to process
    ///
    /// # Returns
    /// Whether the block is ready to be produced
    fn process_approval(&mut self, approval: &Approval) -> DoomslugBlockProductionReadiness {
        let mut increment_approved_stake = false;
        self.witness.entry(approval.account_id.clone()).or_insert_with(|| {
            increment_approved_stake = true;
            (approval.clone(), self.clock.now_utc())
        });

        if increment_approved_stake {
            let stakes = self
                .account_id_to_stakes
                .get(&approval.account_id)
                .map_or((Balance::ZERO, Balance::ZERO), |x| *x);
            self.approved_stake_this_epoch =
                self.approved_stake_this_epoch.checked_add(stakes.0).unwrap();
            self.approved_stake_next_epoch =
                self.approved_stake_next_epoch.checked_add(stakes.1).unwrap();
        }

        // We call to `get_block_production_readiness` here so that if the number of approvals crossed
        // the threshold, the timer for block production starts.
        self.get_block_production_readiness()
    }

    /// Withdraws an approval. This happens if a newer approval for the same `target_height` comes
    /// from the same account. Removes the approval from the `witness` and updates approved and
    /// endorsed stakes.
    fn withdraw_approval(&mut self, account_id: &AccountId) {
        let approval = match self.witness.remove(account_id) {
            None => return,
            Some(approval) => approval.0,
        };

        let stakes = self
            .account_id_to_stakes
            .get(&approval.account_id)
            .map_or((Balance::ZERO, Balance::ZERO), |x| *x);
        self.approved_stake_this_epoch =
            self.approved_stake_this_epoch.checked_sub(stakes.0).unwrap();
        self.approved_stake_next_epoch =
            self.approved_stake_next_epoch.checked_sub(stakes.1).unwrap();
    }

    /// Returns whether the block has enough approvals, and if yes, since what moment it does.
    ///
    /// # Returns
    /// `NotReady` if the block doesn't have enough approvals yet to cross the threshold
    /// `ReadySince` if the block has enough approvals to pass the threshold, and since when it
    ///     does
    fn get_block_production_readiness(&mut self) -> DoomslugBlockProductionReadiness {
        let min_stake_this_epoch =
            self.total_stake_this_epoch.checked_mul(2).unwrap().checked_div(3).unwrap();
        let min_stake_next_epoch =
            self.total_stake_next_epoch.checked_mul(2).unwrap().checked_div(3).unwrap();
        if (self.approved_stake_this_epoch > min_stake_this_epoch
            && (self.approved_stake_next_epoch > min_stake_next_epoch
                || self.total_stake_next_epoch.is_zero()))
            || self.threshold_mode == DoomslugThresholdMode::NoApprovals
        {
            if self.time_passed_threshold == None {
                self.time_passed_threshold = Some(self.clock.now());
            }
            DoomslugBlockProductionReadiness::ReadySince(self.time_passed_threshold.unwrap())
        } else {
            DoomslugBlockProductionReadiness::NotReady
        }
    }

    // Get witnesses together with their arrival time.
    fn get_witnesses(&self) -> Vec<(AccountId, Utc)> {
        self.witness
            .iter()
            .map(|(key, (_, arrival_time))| (key.clone(), *arrival_time))
            .collect::<Vec<_>>()
    }
}

impl DoomslugApprovalsTrackersAtHeight {
    fn new(clock: Clock) -> Self {
        Self { clock, approval_trackers: HashMap::new(), last_approval_per_account: HashMap::new() }
    }

    /// This method is a wrapper around `DoomslugApprovalsTracker::process_approval`, see comment
    /// above it for more details.
    /// This method has an extra logic that ensures that we only track one approval per `account_id`,
    /// if we already know some other approval for this account, we first withdraw it from the
    /// corresponding tracker, and associate the new approval with the account.
    ///
    /// # Arguments
    /// * `approval` - the approval to be processed
    /// * `stakes`   - all the stakes of all the block producers in the current epoch
    /// * `threshold_mode` - how many approvals are needed to produce a block. Is used to compute
    ///                the return value
    ///
    /// # Returns
    /// Same as `DoomslugApprovalsTracker::process_approval`
    fn process_approval(
        &mut self,
        approval: &Approval,
        stakes: &[ApprovalStake],
        threshold_mode: DoomslugThresholdMode,
    ) -> DoomslugBlockProductionReadiness {
        if let Some(last_parent) = self.last_approval_per_account.get(&approval.account_id) {
            let should_remove = self
                .approval_trackers
                .get_mut(last_parent)
                .map(|x| {
                    x.withdraw_approval(&approval.account_id);
                    x.witness.is_empty()
                })
                .unwrap_or(false);

            if should_remove {
                self.approval_trackers.remove(last_parent);
            }
        }

        let account_id_to_stakes = stakes
            .iter()
            .map(|x| (x.account_id.clone(), (x.stake_this_epoch, x.stake_next_epoch)))
            .collect::<HashMap<_, _>>();

        assert_eq!(account_id_to_stakes.len(), stakes.len());

        if !account_id_to_stakes.contains_key(&approval.account_id) {
            return DoomslugBlockProductionReadiness::NotReady;
        }

        self.last_approval_per_account.insert(approval.account_id.clone(), approval.inner.clone());
        self.approval_trackers
            .entry(approval.inner.clone())
            .or_insert_with(|| {
                DoomslugApprovalsTracker::new(
                    self.clock.clone(),
                    account_id_to_stakes,
                    threshold_mode,
                )
            })
            .process_approval(approval)
    }

    /// Returns the current approvals status for the trackers at this height.
    /// Status contains information about which account voted (and for what) and whether the doomslug voting threshold was reached.
    pub fn status(&self) -> ApprovalAtHeightStatus {
        let approvals = self
            .approval_trackers
            .iter()
            .flat_map(|(approval, tracker)| {
                let witnesses = tracker.get_witnesses();
                witnesses.into_iter().map(|(account_name, approval_time)| {
                    (account_name, (approval.clone(), approval_time))
                })
            })
            .collect::<HashMap<_, _>>();

        let threshold_approval = self
            .approval_trackers
            .iter()
            .filter_map(|(_, tracker)| tracker.time_passed_threshold)
            .min()
            .map(|ts| self.clock.now_utc() - (self.clock.now() - ts));
        ApprovalAtHeightStatus { approvals, ready_at: threshold_approval }
    }
}

impl Doomslug {
    pub fn new(
        clock: Clock,
        largest_target_height: BlockHeight,
        endorsement_delay: MutableConfigValue<Duration>,
        min_delay: MutableConfigValue<Duration>,
        max_delay: MutableConfigValue<Duration>,
        chunk_wait_mult: MutableConfigValue<Rational32>,
        threshold_mode: DoomslugThresholdMode,
    ) -> Self {
        Doomslug {
            clock: clock.clone(),
            threshold_mode,
            approval_trackers: HashMap::new(),
            largest_target_height: TrackableBlockHeightValue::new(
                largest_target_height,
                &metrics::LARGEST_TARGET_HEIGHT,
            ),
            largest_approval_height: TrackableBlockHeightValue::new(
                0,
                &metrics::LARGEST_APPROVAL_HEIGHT,
            ),
            largest_final_height: TrackableBlockHeightValue::new(0, &metrics::LARGEST_FINAL_HEIGHT),
            largest_threshold_height: TrackableBlockHeightValue::new(
                0,
                &metrics::LARGEST_THRESHOLD_HEIGHT,
            ),
            tip: DoomslugTip::unset(),
            endorsement_pending: false,
            timer: DoomslugTimer {
                started: clock.now(),
                last_endorsement_sent: clock.now(),
                height: 0,
                endorsement_delay,
                min_delay,
                max_delay,
                chunk_wait_mult,
            },
            history: VecDeque::new(),
        }
    }

    pub fn adv_disable(&mut self) {
        self.threshold_mode = DoomslugThresholdMode::NoApprovals
    }

    /// Prepares for the chain head to switch back to the block at `height`. Forgets the tip, so
    /// that the next `set_tip` can move it to a lower height, and lowers the largest target
    /// height, so that the node approves blocks above `height` again.
    pub fn adv_switch_to_height(&mut self, height: BlockHeight) {
        self.tip = DoomslugTip::unset();
        self.largest_target_height.set(height);
    }

    /// Returns the `(hash, height)` of the current tip. Currently is only used by tests.
    pub fn get_tip(&self) -> (CryptoHash, BlockHeight) {
        (self.tip.block_hash, self.tip.height)
    }

    /// Returns the largest height for which we have enough approvals to be theoretically able to
    ///     produce a block (in practice a blocks might not be producible yet if not enough time
    ///     passed since it accumulated enough approvals)
    pub fn get_largest_height_crossing_threshold(&self) -> BlockHeight {
        self.largest_threshold_height.get()
    }

    /// Returns the largest height for which we've received an approval
    pub fn get_largest_approval_height(&self) -> BlockHeight {
        self.largest_approval_height.get()
    }

    pub fn get_largest_final_height(&self) -> BlockHeight {
        self.largest_final_height.get()
    }

    pub fn get_largest_target_height(&self) -> BlockHeight {
        self.largest_target_height.get()
    }

    pub fn get_timer_height(&self) -> BlockHeight {
        self.timer.height
    }

    pub fn get_timer_start(&self) -> Instant {
        self.timer.started
    }

    /// Returns currently available approval history.
    pub fn get_approval_history(&self) -> Vec<ApprovalHistoryEntry> {
        self.history.iter().cloned().collect::<Vec<_>>()
    }

    /// Adds new approval to the history.
    fn update_history(&mut self, entry: ApprovalHistoryEntry) {
        while self.history.len() >= MAX_HISTORY_SIZE {
            self.history.pop_front();
        }
        self.history.push_back(entry);
    }

    /// Is expected to be called periodically and processed the timer (`start_timer` in the paper)
    /// If the `cur_time` way ahead of last time the `process_timer` was called, will only process
    /// a bounded number of steps, to avoid an infinite loop in case of some bugs.
    /// Processes sending delayed approvals or skip messages
    /// A major difference with the paper is that we process endorsement from the `process_timer`,
    /// not at the time of receiving a block. It is done to stagger blocks if the network is way
    /// too fast (e.g. during tests, or if a large set of validators have connection significantly
    /// better between themselves than with the rest of the validators)
    ///
    /// # Returns
    /// A vector of approvals that need to be sent to other block producers as a result of processing
    /// the timers
    ///
    /// Note: when adding or changing the conditions under which this method does something,
    /// make the same change in `next_timer_deadline`.
    #[must_use]
    pub fn process_timer(&mut self, signer: &Option<Arc<ValidatorSigner>>) -> Vec<Approval> {
        let now = self.clock.now();
        let mut ret = vec![];
        for _ in 0..MAX_TIMER_ITERS {
            let skip_delay = self
                .timer
                .get_delay(self.timer.height.saturating_sub(self.largest_final_height.get()));

            // The `endorsement_delay` is time to send approval to the block producer at `timer.height`,
            // while the `skip_delay` is the time before sending the approval to BP of `timer_height + 1`,
            // so it makes sense for them to be at least 2x apart
            let endorsement_delay = self.timer.endorsement_delay.get();
            debug_assert!(skip_delay >= 2 * endorsement_delay);

            let tip_height = self.tip.height;

            if self.endorsement_pending
                && now >= self.timer.last_endorsement_sent + endorsement_delay
            {
                if tip_height >= self.largest_target_height.get() {
                    self.largest_target_height.set(tip_height + 1);

                    if let Some(approval) = self.create_approval(tip_height + 1, signer) {
                        ret.push(approval);
                    }
                    self.update_history(ApprovalHistoryEntry {
                        parent_height: tip_height,
                        target_height: tip_height + 1,
                        timer_started_ago_millis: (self
                            .clock
                            .now()
                            .signed_duration_since(self.timer.last_endorsement_sent))
                        .whole_milliseconds()
                        .max(0) as u64,
                        expected_delay_millis: endorsement_delay.whole_milliseconds() as u64,
                        approval_creation_time: self.clock.now_utc(),
                    });
                }

                self.timer.last_endorsement_sent = now;
                self.endorsement_pending = false;
            }

            if now >= self.timer.started + skip_delay {
                debug_assert!(!self.endorsement_pending);

                self.largest_target_height
                    .set(std::cmp::max(self.timer.height + 1, self.largest_target_height.get()));

                if let Some(approval) = self.create_approval(self.timer.height + 1, signer) {
                    ret.push(approval);
                }
                self.update_history(ApprovalHistoryEntry {
                    parent_height: tip_height,
                    target_height: self.timer.height + 1,
                    timer_started_ago_millis: (self
                        .clock
                        .now()
                        .signed_duration_since(self.timer.started))
                    .whole_milliseconds()
                    .max(0) as u64,
                    expected_delay_millis: skip_delay.whole_milliseconds() as u64,
                    approval_creation_time: self.clock.now_utc(),
                });

                // Restart the timer
                self.timer.started += skip_delay;
                self.timer.height += 1;
            } else {
                break;
            }
        }

        ret
    }

    /// Returns the earliest time at which `process_timer` sends an endorsement
    /// or a skip message. Calling `process_timer` before that time has no
    /// effect. Must be kept in sync with the conditions in `process_timer`.
    #[cfg(test)]
    pub(crate) fn next_timer_deadline(&self) -> Instant {
        let largest_final_height = self.largest_final_height.get();
        let heights_since_final = self.timer.height.saturating_sub(largest_final_height);
        let skip_delay = self.timer.get_delay(heights_since_final);
        let skip_deadline = self.timer.started + skip_delay;
        if !self.endorsement_pending {
            return skip_deadline;
        }
        let endorsement_delay = self.timer.endorsement_delay.get();
        let endorsement_deadline = self.timer.last_endorsement_sent + endorsement_delay;
        endorsement_deadline.min(skip_deadline)
    }

    fn create_approval(
        &self,
        target_height: BlockHeight,
        signer: &Option<Arc<ValidatorSigner>>,
    ) -> Option<Approval> {
        signer.as_ref().map(|signer| {
            Approval::new(self.tip.block_hash, self.tip.height, target_height, &*signer)
        })
    }

    /// Determines whether a block has enough approvals to be produced.
    /// In production (with `mode == TwoThirds`) we require the total stake of all the approvals to
    /// be strictly more than two-thirds of the total stake. For many non-doomslug specific tests
    /// (with `mode == NoApprovals`) no approvals are needed.
    ///
    /// # Arguments
    /// * `mode`      - whether we want half of the total stake or just a single approval
    /// * `approvals` - the set of approvals in the current block
    /// * `stakes`    - the vector of validator stakes in the current epoch
    pub fn can_approved_block_be_produced(
        mode: DoomslugThresholdMode,
        approvals: &[Option<Box<Signature>>],
        stakes: &[(Balance, Balance)],
    ) -> bool {
        if mode == DoomslugThresholdMode::NoApprovals {
            return true;
        }

        let (threshold1, threshold2) =
            stakes.iter().fold((Balance::ZERO, Balance::ZERO), |(t1, t2), item| {
                (t1.checked_add(item.0).unwrap(), t2.checked_add(item.1).unwrap())
            });
        let threshold1 = threshold1.checked_mul(2).unwrap().checked_div(3).unwrap();
        let threshold2 = threshold2.checked_mul(2).unwrap().checked_div(3).unwrap();

        let approved_stake1 = approvals.iter().zip(stakes.iter()).fold(
            Balance::ZERO,
            |sum, (approval, (stake, _))| {
                if approval.is_some() { sum.checked_add(*stake).unwrap() } else { sum }
            },
        );

        let approved_stake2 = approvals.iter().zip(stakes.iter()).fold(
            Balance::ZERO,
            |sum, (approval, (_, stake))| {
                if approval.is_some() { sum.checked_add(*stake).unwrap() } else { sum }
            },
        );

        (approved_stake1 > threshold1 || threshold1.is_zero())
            && (approved_stake2 > threshold2 || threshold2.is_zero())
    }

    pub fn get_witness(
        &self,
        prev_hash: &CryptoHash,
        parent_height: BlockHeight,
        target_height: BlockHeight,
    ) -> HashMap<AccountId, (Approval, Utc)> {
        let hash_or_height = ApprovalInner::new(prev_hash, parent_height, target_height);
        if let Some(approval_trackers_at_height) = self.approval_trackers.get(&target_height) {
            let approvals_tracker =
                approval_trackers_at_height.approval_trackers.get(&hash_or_height);
            match approvals_tracker {
                None => HashMap::new(),
                Some(approvals_tracker) => approvals_tracker.witness.clone(),
            }
        } else {
            HashMap::new()
        }
    }

    /// Updates the current tip of the chain. Restarts the timer accordingly.
    ///
    /// # Arguments
    /// * `block_hash`     - the hash of the new tip
    /// * `height`         - the height of the tip
    /// * `last_final_height` - the height of the last final block
    pub fn set_tip(
        &mut self,
        block_hash: CryptoHash,
        height: BlockHeight,
        last_final_height: BlockHeight,
    ) {
        debug_assert!(height > self.tip.height || self.tip.height == 0);
        self.tip = DoomslugTip { block_hash, height };

        self.largest_final_height.set(last_final_height);
        self.timer.height = height + 1;
        self.timer.started = self.clock.now();

        self.approval_trackers.retain(|h, _| should_retain_height(*h, height));
        self.endorsement_pending = true;
    }

    /// Records an approval message, and return whether the block has passed the threshold / ready
    /// to be produced without waiting any further. See the comment for `DoomslugApprovalsTracker::process_approval`
    /// for details
    #[must_use]
    fn on_approval_message_internal(
        &mut self,
        approval: &Approval,
        stakes: &[ApprovalStake],
    ) -> DoomslugBlockProductionReadiness {
        let threshold_mode = self.threshold_mode;
        let ret = self
            .approval_trackers
            .entry(approval.target_height)
            .or_insert_with(|| DoomslugApprovalsTrackersAtHeight::new(self.clock.clone()))
            .process_approval(approval, stakes, threshold_mode);

        if approval.target_height > self.largest_approval_height.get() {
            self.largest_approval_height.set(approval.target_height);
        }

        if ret != DoomslugBlockProductionReadiness::NotReady {
            if approval.target_height > self.largest_threshold_height.get() {
                self.largest_threshold_height.set(approval.target_height);
            }
        }

        ret
    }

    /// Processes single approval
    pub fn on_approval_message(&mut self, approval: &Approval, stakes: &[ApprovalStake]) {
        if approval.target_height < self.tip.height
            || approval.target_height > self.tip.height + MAX_HEIGHTS_AHEAD_TO_STORE_APPROVALS
        {
            return;
        }

        let _ = self.on_approval_message_internal(approval, stakes);
    }

    /// Gets the current status of approvals for a given height.
    /// It will only work for heights that we have in memory, that is that are not older than MAX_HEIGHTS_BEFORE_TO_STORE_APPROVALS
    /// blocks from the head.
    pub fn approval_status_at_height(&self, height: &BlockHeight) -> ApprovalAtHeightStatus {
        self.approval_trackers.get(height).map(|it| it.status()).unwrap_or_default()
    }

    /// Returns whether we can produce a block for this height. The check for whether `me` is the
    /// block producer for the height needs to be done by the caller.
    /// We can produce a block if the block has 2/3 of approvals, doomslug-finalizing the previous
    /// block, and
    ///  - we have enough chunks, or
    ///  - T(h') * chunk_wait_mult has passed since the block got 2/3 of approvals, where h' is
    ///    the height difference between the given block and the last final block.
    /// Only the height is passed into the function, we use the tip known to `Doomslug` as the
    /// parent hash.
    ///
    /// # Arguments:
    /// * `target_height`     - the height for which the readiness is checked
    /// * `chunks_readiness`  - whether we have enough chunks to produce a block.
    /// * `verbose`           - whether to print verbose logs.
    #[must_use]
    pub fn ready_to_produce_block(
        &mut self,
        target_height: BlockHeight,
        chunks_readiness: ChunksReadiness,
        verbose: bool,
    ) -> bool {
        let span = debug_span!(
            target: "doomslug",
            "ready_to_produce_block",
            target_height,
            enough_chunks_for = field::Empty,
            enough_approvals_for = field::Empty,
            ready_to_produce_block = field::Empty,
            need_to_wait = field::Empty)
        .entered();
        let now = self.clock.now();
        let hash_or_height =
            ApprovalInner::new(&self.tip.block_hash, self.tip.height, target_height);
        let Some(approval_trackers_at_height) = self.approval_trackers.get_mut(&target_height)
        else {
            tracing::debug!(target: "doomslug", target_height, "no approval trackers at height");
            return false;
        };
        let Some(approval_tracker) =
            approval_trackers_at_height.approval_trackers.get_mut(&hash_or_height)
        else {
            tracing::debug!(target: "doomslug", target_height, ?hash_or_height, "no approval tracker");
            return false;
        };

        let when = match approval_tracker.get_block_production_readiness() {
            DoomslugBlockProductionReadiness::NotReady => {
                tracing::debug!(target: "doomslug", target_height, ?hash_or_height, "not ready to produce block");
                return false;
            }
            DoomslugBlockProductionReadiness::ReadySince(when) => when,
        };

        let enough_approvals_for = now - when;
        span.record("enough_approvals_for", enough_approvals_for.as_secs_f64());
        span.record("ready_to_produce_block", true);
        if let ChunksReadiness::Ready(chunks_ready_time) = chunks_readiness {
            let enough_chunks_for = now.signed_duration_since(chunks_ready_time);
            span.record("enough_chunks_for", enough_chunks_for.as_seconds_f64());
            metrics::BLOCK_APPROVAL_DELAY.observe(enough_chunks_for.as_seconds_f64());
            if verbose {
                tracing::info!(
                    target: "doomslug", target_height, ?enough_approvals_for, ?enough_chunks_for,
                    "ready to produce block, has enough approvals, has enough chunks"
                );
            }
            return true;
        }

        let chunk_wait_mult = self.timer.chunk_wait_mult.get();

        let chunk_wait_delay =
            self.timer.get_delay(self.timer.height.saturating_sub(self.largest_final_height.get()))
                * *chunk_wait_mult.numer()
                / *chunk_wait_mult.denom();

        let ready = now > when + chunk_wait_delay;
        span.record("need_to_wait", !ready);
        if verbose {
            if ready {
                tracing::info!(
                    target: "doomslug", target_height, ?enough_approvals_for,
                    "ready to produce block, but does not have enough chunks"
                );
            } else {
                tracing::info!(
                    target: "doomslug", target_height, need_to_wait_for = ?(when + chunk_wait_delay - now),
                    ?enough_approvals_for, "not ready to produce block, need to wait"
                );
            }
        }
        ready
    }
}

#[cfg(test)]
mod tests {
    use crate::Doomslug;
    use crate::doomslug::{
        DoomslugApprovalsTrackersAtHeight, DoomslugBlockProductionReadiness, DoomslugThresholdMode,
    };
    use near_async::time::{Duration, FakeClock, Utc};
    use near_chain_configs::MutableConfigValue;
    use near_crypto::{KeyType, SecretKey};
    use near_primitives::block::{Approval, ApprovalInner};
    use near_primitives::hash::hash;
    use near_primitives::test_utils::create_test_signer;
    use near_primitives::types::ApprovalStake;
    use near_primitives::types::Balance;
    use num_rational::Rational32;
    use std::sync::Arc;

    #[test]
    fn test_endorsements_and_skips_basic() {
        let clock = FakeClock::new(Utc::UNIX_EPOCH);
        let signer = Some(Arc::new(create_test_signer("test").into()));
        let mut ds = Doomslug::new(
            clock.clock(),
            0,
            MutableConfigValue::new(Duration::milliseconds(400), "endorsement_delay"),
            MutableConfigValue::new(Duration::milliseconds(1000), "min_delay"),
            MutableConfigValue::new(Duration::milliseconds(3000), "max_delay"),
            MutableConfigValue::new(Rational32::new(1, 3), "chunk_wait_mult"),
            DoomslugThresholdMode::TwoThirds,
        );

        // Set a new tip, must produce an endorsement
        ds.set_tip(hash(&[1]), 1, 1);
        clock.advance(Duration::milliseconds(399));
        assert_eq!(ds.process_timer(&signer).len(), 0);
        clock.advance(Duration::milliseconds(1));
        let approval = ds.process_timer(&signer).into_iter().nth(0).unwrap();
        assert_eq!(approval.inner, ApprovalInner::Endorsement(hash(&[1])));
        assert_eq!(approval.target_height, 2);

        // Same tip => no approval
        assert_eq!(ds.process_timer(&signer), vec![]);

        // The block was doomslug-final and therefore started the timer. Try checking before one second expires
        clock.advance(Duration::milliseconds(599));
        assert_eq!(ds.process_timer(&signer), vec![]);

        // But one second should trigger the skip
        clock.advance(Duration::milliseconds(1));
        match ds.process_timer(&signer) {
            approvals if approvals.is_empty() => assert!(false),
            approvals => {
                assert_eq!(approvals[0].inner, ApprovalInner::Skip(1));
                assert_eq!(approvals[0].target_height, 3);
            }
        }

        // Not processing a block at height 2 should not produce an approval
        ds.set_tip(hash(&[2]), 2, 0);
        clock.advance(Duration::milliseconds(400));
        assert_eq!(ds.process_timer(&signer), vec![]);

        // Go forward more so we have 1 second
        clock.advance(Duration::milliseconds(600));

        // But at height 3 should (also neither block has finality set, keep last final at 0 for now)
        ds.set_tip(hash(&[3]), 3, 0);
        clock.advance(Duration::milliseconds(400));
        let approval = ds.process_timer(&signer).into_iter().nth(0).unwrap();
        assert_eq!(approval.inner, ApprovalInner::Endorsement(hash(&[3])));
        assert_eq!(approval.target_height, 4);

        // Go forward more so we have another second
        clock.advance(Duration::milliseconds(600));

        clock.advance(Duration::milliseconds(199));
        assert_eq!(ds.process_timer(&signer), vec![]);

        clock.advance(Duration::milliseconds(1));
        match ds.process_timer(&signer) {
            approvals if approvals.is_empty() => assert!(false),
            approvals if approvals.len() == 1 => {
                assert_eq!(approvals[0].inner, ApprovalInner::Skip(3));
                assert_eq!(approvals[0].target_height, 5);
            }
            _ => assert!(false),
        }

        // Go forward more so we have another second
        clock.advance(Duration::milliseconds(800));

        // Now skip 5 (the extra delay is 200+300 = 500)
        clock.advance(Duration::milliseconds(499));
        assert_eq!(ds.process_timer(&signer), vec![]);

        clock.advance(Duration::milliseconds(1));
        match ds.process_timer(&signer) {
            approvals if approvals.is_empty() => assert!(false),
            approvals => {
                assert_eq!(approvals[0].inner, ApprovalInner::Skip(3));
                assert_eq!(approvals[0].target_height, 6);
            }
        }

        // Go forward more so we have another second
        clock.advance(Duration::milliseconds(500));

        // Skip 6 (the extra delay is 0+200+300+400 = 900)
        clock.advance(Duration::milliseconds(899));
        assert_eq!(ds.process_timer(&signer), vec![]);

        clock.advance(Duration::milliseconds(1));
        match ds.process_timer(&signer) {
            approvals if approvals.is_empty() => assert!(false),
            approvals => {
                assert_eq!(approvals[0].inner, ApprovalInner::Skip(3));
                assert_eq!(approvals[0].target_height, 7);
            }
        }

        // Go forward more so we have another second
        clock.advance(Duration::milliseconds(100));

        // Accept block at 5 with finality on the prev block, expect it to not produce an approval
        ds.set_tip(hash(&[5]), 5, 4);
        clock.advance(Duration::milliseconds(400));
        assert_eq!(ds.process_timer(&signer), vec![]);

        // Skip a whole bunch of heights by moving 100 seconds ahead
        clock.advance(Duration::seconds(100));
        assert!(ds.process_timer(&signer).len() > 10);

        // Add some random small number of milliseconds to test that when the next block is added, the
        // timer is reset
        clock.advance(Duration::milliseconds(17));

        // No approval, since we skipped 6
        ds.set_tip(hash(&[6]), 6, 4);
        clock.advance(Duration::milliseconds(400));
        assert_eq!(ds.process_timer(&signer), vec![]);

        // The block height was less than the timer height, and thus the timer was reset.
        // The wait time for height 7 with last ds final block at 5 is 1100
        clock.advance(Duration::milliseconds(699));
        assert_eq!(ds.process_timer(&signer), vec![]);

        clock.advance(Duration::milliseconds(1));
        match ds.process_timer(&signer) {
            approvals if approvals.is_empty() => assert!(false),
            approvals => {
                assert_eq!(approvals[0].inner, ApprovalInner::Skip(6));
                assert_eq!(approvals[0].target_height, 8);
            }
        }
    }

    #[test]
    fn test_get_delay_reacts_to_config_updates() {
        let clock = FakeClock::new(Utc::UNIX_EPOCH);
        let min_delay = MutableConfigValue::new(Duration::milliseconds(1000), "min_delay");
        let max_delay = MutableConfigValue::new(Duration::milliseconds(3000), "max_delay");
        let ds = Doomslug::new(
            clock.clock(),
            0,
            MutableConfigValue::new(Duration::milliseconds(400), "endorsement_delay"),
            min_delay.clone(),
            max_delay.clone(),
            MutableConfigValue::new(Rational32::new(1, 3), "chunk_wait_mult"),
            DoomslugThresholdMode::TwoThirds,
        );

        // delay_step = min_delay / 10 = 100ms.
        // n = 5: 1000 + 100 * (5 - 2) = 1300ms.
        assert_eq!(ds.timer.get_delay(5), Duration::milliseconds(1300));
        // Large n saturates at max_delay.
        assert_eq!(ds.timer.get_delay(50), Duration::milliseconds(3000));

        // Update both values while the `Doomslug` is alive.
        assert!(min_delay.update(Duration::milliseconds(2000)));
        assert!(max_delay.update(Duration::milliseconds(5000)));

        // delay_step is now 2000 / 10 = 200ms.
        // n = 5: 2000 + 200 * (5 - 2) = 2600ms.
        assert_eq!(ds.timer.get_delay(5), Duration::milliseconds(2600));
        // The cap now follows the updated max_delay.
        assert_eq!(ds.timer.get_delay(50), Duration::milliseconds(5000));
    }

    #[test]
    fn test_doomslug_approvals() {
        let accounts: Vec<(&str, Balance, Balance)> = vec![
            ("test1", Balance::from_yoctonear(2), Balance::ZERO),
            ("test2", Balance::from_yoctonear(1), Balance::ZERO),
            ("test3", Balance::from_yoctonear(3), Balance::ZERO),
            ("test4", Balance::from_yoctonear(1), Balance::ZERO),
        ];
        let stakes = accounts
            .iter()
            .map(|(account_id, stake_this_epoch, stake_next_epoch)| ApprovalStake {
                account_id: account_id.parse().unwrap(),
                stake_this_epoch: *stake_this_epoch,
                stake_next_epoch: *stake_next_epoch,
                public_key: SecretKey::from_seed(KeyType::ED25519, account_id).public_key(),
            })
            .collect::<Vec<_>>();
        let signers = accounts
            .iter()
            .map(|(account_id, _, _)| create_test_signer(account_id))
            .collect::<Vec<_>>();

        let clock = FakeClock::new(Utc::UNIX_EPOCH);
        let mut ds = Doomslug::new(
            clock.clock(),
            0,
            MutableConfigValue::new(Duration::milliseconds(400), "min_block_production_delay"),
            MutableConfigValue::new(Duration::milliseconds(1000), "max_block_production_delay"),
            MutableConfigValue::new(Duration::milliseconds(3000), "max_block_wait_delay"),
            MutableConfigValue::new(Rational32::new(1, 3), "chunk_wait_mult"),
            DoomslugThresholdMode::TwoThirds,
        );

        // In the comments below the format is
        // account, height -> approved stake
        // The total stake is 7, so the threshold is 5

        // "test1", 2 -> 2
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 2, &signers[0]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::NotReady,
        );

        // "test3", 4 -> 3
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 4, &signers[2]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::NotReady,
        );

        // "test4", 4 -> 4
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 4, &signers[3]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::NotReady,
        );

        clock.advance(Duration::milliseconds(100));

        // "test1", 4 -> same account, still 5
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 4, &signers[3]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::NotReady,
        );

        // "test2", 4 -> 5
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 4, &signers[1]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::ReadySince(clock.now()),
        );

        // "test1", 4 -> 7
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 4, &signers[0]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::ReadySince(clock.now()),
        );

        // "test4", 2 -> 3
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 2, &signers[3]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::NotReady,
        );

        clock.advance(Duration::milliseconds(200));

        // "test3", 2 -> 6
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[1]), 1, 2, &signers[2]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::ReadySince(clock.now()),
        );

        // A different parent hash
        assert_eq!(
            ds.on_approval_message_internal(
                &Approval::new(hash(&[2]), 2, 4, &signers[1]),
                &stakes,
            ),
            DoomslugBlockProductionReadiness::NotReady,
        );
    }

    #[test]
    fn test_doomslug_one_approval_per_target_height() {
        let accounts = vec![
            ("test1", Balance::from_yoctonear(2), Balance::ZERO),
            ("test2", Balance::from_yoctonear(1), Balance::from_yoctonear(2)),
            ("test3", Balance::from_yoctonear(3), Balance::from_yoctonear(3)),
            ("test4", Balance::from_yoctonear(2), Balance::from_yoctonear(2)),
        ];
        let signers = accounts
            .iter()
            .map(|(account_id, _, _)| create_test_signer(account_id))
            .collect::<Vec<_>>();
        let stakes = accounts
            .into_iter()
            .map(|(account_id, stake_this_epoch, stake_next_epoch)| ApprovalStake {
                account_id: account_id.parse().unwrap(),
                stake_this_epoch,
                stake_next_epoch,
                public_key: SecretKey::from_seed(KeyType::ED25519, account_id).public_key(),
            })
            .collect::<Vec<_>>();
        let clock = FakeClock::new(Utc::UNIX_EPOCH);
        let mut tracker = DoomslugApprovalsTrackersAtHeight::new(clock.clock());

        let a1_1 = Approval::new(hash(&[1]), 1, 4, &signers[0]);
        let a1_2 = Approval::new(hash(&[1]), 1, 4, &signers[1]);
        let a1_3 = Approval::new(hash(&[1]), 1, 4, &signers[2]);

        let a2_1 = Approval::new(hash(&[3]), 3, 4, &signers[0]);
        let a2_2 = Approval::new(hash(&[3]), 3, 4, &signers[1]);
        let a2_3 = Approval::new(hash(&[3]), 3, 4, &signers[2]);

        // Process first approval, and then process it again and make sure it works
        tracker.process_approval(&a1_1, &stakes, DoomslugThresholdMode::TwoThirds);

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(2)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::ZERO
        );

        tracker.process_approval(&a1_1, &stakes, DoomslugThresholdMode::TwoThirds);

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(2)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::ZERO
        );

        // Process the remaining two approvals on the first block
        tracker.process_approval(&a1_2, &stakes, DoomslugThresholdMode::TwoThirds);
        tracker.process_approval(&a1_3, &stakes, DoomslugThresholdMode::TwoThirds);

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(6)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::from_yoctonear(5)
        );

        // Process new approvals one by one, expect the approved and endorsed stake to slowly decrease
        tracker.process_approval(&a2_1, &stakes, DoomslugThresholdMode::TwoThirds);

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(4)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::from_yoctonear(5)
        );

        tracker.process_approval(&a2_2, &stakes, DoomslugThresholdMode::TwoThirds);

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(3)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Skip(1))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::from_yoctonear(3)
        );

        // As we update the last of the three approvals, the tracker for the first block should be completely removed
        tracker.process_approval(&a2_3, &stakes, DoomslugThresholdMode::TwoThirds);

        assert!(!tracker.approval_trackers.contains_key(&ApprovalInner::Skip(1)));

        // Check the approved and endorsed stake for the new block, and also ensure that processing one of the same approvals
        // again works fine

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Endorsement(hash(&[3])))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(6)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Endorsement(hash(&[3])))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::from_yoctonear(5)
        );

        tracker.process_approval(&a2_3, &stakes, DoomslugThresholdMode::TwoThirds);

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Endorsement(hash(&[3])))
                .unwrap()
                .approved_stake_this_epoch,
            Balance::from_yoctonear(6)
        );

        assert_eq!(
            tracker
                .approval_trackers
                .get(&ApprovalInner::Endorsement(hash(&[3])))
                .unwrap()
                .approved_stake_next_epoch,
            Balance::from_yoctonear(5)
        );
    }
}
