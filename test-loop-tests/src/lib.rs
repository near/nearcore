#![cfg(test)]

// Tests and helpers use test hooks throughout, so the crate requires the feature
// instead of gating each use.
#[cfg(not(feature = "test_features"))]
compile_error!("test-loop-tests needs `--features test_features`");

mod examples;
mod setup;
mod tests;
mod utils;
