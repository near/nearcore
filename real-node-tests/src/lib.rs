//! Tests that run real `neard` processes, for what test-loop cannot cover: the network stack,
//! threads, wall-clock time and node restarts. They replace the tests in `pytest/tests/sanity`.
//!
//! The tests run a `neard` built separately with the same features, found through `NEARD_PATH`
//! or at `target/debug/neard`. Their names start with `ultra_slow_test_`, so `cargo nextest`
//! skips them by default and nayduck runs them as `expensive` tests.
#![cfg(test)]

mod cluster;
mod tests;
