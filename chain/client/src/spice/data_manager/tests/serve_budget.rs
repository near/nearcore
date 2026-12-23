use super::*;
use crate::spice::data_manager::serve_budget::{BackgroundBudgets, Budget, BudgetConfig};
use near_async::time::Duration;

const KIND: &str = "witness";

/// Background budgets that each hold `burst_bytes` and refill at `bytes_per_second`.
fn budgets(bytes_per_second: u64, burst_bytes: u64) -> BackgroundBudgets {
    let budget = BudgetConfig { bytes_per_second, burst_bytes };
    BackgroundBudgets::new(ServeConfig { unverified: budget.clone(), demoted: budget })
}

fn admits(budgets: &mut BackgroundBudgets, own: Budget, now: Instant) -> bool {
    budgets.admit(own, KIND, now).is_some()
}

fn charge(budgets: &mut BackgroundBudgets, own: Budget, now: Instant, bytes: u64) {
    let admission = budgets.admit(own, KIND, now).expect("a budget that is not spent admits");
    budgets.charge(admission, bytes);
}

#[test]
fn a_full_background_budget_admits_until_a_charge_takes_it_into_debt() {
    let clock = FakeClock::default();
    let mut budgets = budgets(1000, 100);

    charge(&mut budgets, Budget::Unverified, clock.now(), 150);

    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
}

#[test]
fn a_background_budget_in_debt_admits_again_once_refilled_above_zero() {
    let clock = FakeClock::default();
    let mut budgets = budgets(1000, 100);
    charge(&mut budgets, Budget::Unverified, clock.now(), 150);

    // 50 bytes at 1000 bytes a second bring the balance back to zero, which is still not enough.
    clock.advance(Duration::milliseconds(50));
    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
    clock.advance(Duration::milliseconds(1));
    assert!(admits(&mut budgets, Budget::Unverified, clock.now()));
}

#[test]
fn a_background_budget_refills_no_further_than_its_burst() {
    let clock = FakeClock::default();
    let mut budgets = budgets(1000, 100);
    assert!(admits(&mut budgets, Budget::Unverified, clock.now()));

    clock.advance(Duration::hours(1));
    charge(&mut budgets, Budget::Unverified, clock.now(), 100);

    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
}

#[test]
fn refills_shorter_than_a_byte_add_up() {
    let clock = FakeClock::default();
    let mut budgets = budgets(1, 1);
    charge(&mut budgets, Budget::Unverified, clock.now(), 2);

    // A thousand refills of a thousandth of a byte bring the one byte of debt back to zero.
    for _ in 0..1000 {
        clock.advance(Duration::milliseconds(1));
        assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
    }
    clock.advance(Duration::milliseconds(1));
    assert!(admits(&mut budgets, Budget::Unverified, clock.now()));
}

#[test]
fn a_refill_at_the_type_extremes_saturates_at_the_burst() {
    let clock = FakeClock::default();
    let mut budgets = budgets(u64::MAX, u64::MAX);
    charge(&mut budgets, Budget::Unverified, clock.now(), u64::MAX);
    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));

    // u64::MAX bytes a second for a thousand years overflows u128.
    clock.advance(Duration::days(365 * 1000));
    charge(&mut budgets, Budget::Unverified, clock.now(), u64::MAX);

    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
}

#[test]
fn a_dropped_admission_charges_nothing() {
    let clock = FakeClock::default();
    let mut budgets = budgets(0, 1);

    for _ in 0..2 {
        assert!(admits(&mut budgets, Budget::Unverified, clock.now()));
    }
}

#[test]
fn a_demoted_request_draws_on_the_unverified_budget_once_the_demoted_one_is_spent() {
    let clock = FakeClock::default();
    let mut budgets = budgets(0, 100);
    charge(&mut budgets, Budget::Demoted, clock.now(), 100);

    charge(&mut budgets, Budget::Demoted, clock.now(), 100);

    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
    assert!(!admits(&mut budgets, Budget::Demoted, clock.now()));
}

#[test]
fn an_unverified_request_does_not_draw_on_the_demoted_budget() {
    let clock = FakeClock::default();
    let mut budgets = budgets(0, 100);
    charge(&mut budgets, Budget::Unverified, clock.now(), 100);

    assert!(!admits(&mut budgets, Budget::Unverified, clock.now()));
    assert!(admits(&mut budgets, Budget::Demoted, clock.now()));
}
