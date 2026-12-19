// Lets tests use `#[ignore_spice(...)]` and `#[spice_only_test]` without a path.
#[cfg(test)]
#[macro_use]
extern crate near_test_macros;

pub mod env;
pub mod node;
#[cfg(test)]
mod tests;
pub mod user;
pub mod utils;
