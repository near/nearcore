//! Tests that run real `neard` processes, for what test-loop cannot cover: the network stack,
//! threads, wall-clock time and node restarts. They replace the tests in `pytest/tests/sanity`.
//!
//! The tests run a `neard` built separately with the same features, found through `NEARD_PATH`
//! or at `target/debug/neard`. Their names start with `ultra_slow_test_`, so `cargo nextest`
//! skips them by default and nayduck runs them as `expensive` tests.
#![cfg(test)]

// Lets tests use `#[ignore_spice(...)]` without a path.
#[macro_use]
extern crate near_test_macros;

mod cluster;
mod tests;
