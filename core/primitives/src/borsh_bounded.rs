//! Bounded borsh decoders for field types from crates that primitives-core does not depend on,
//! plus the helpers of `near_primitives_core::borsh_bounded`.

use borsh::io::{Read, Result};
use borsh::{BorshDeserialize, Budget};
pub use near_primitives_core::borsh_bounded::{
    account_id, balance, gas, option_account_id, option_balance, option_shard_id_and_account_id,
};
use ordered_float::NotNan;

/// `NotNan<f64>` is an `f64` plus a NaN check, so its plain decoder never allocates.
pub fn not_nan_f64<R: Read>(reader: &mut R, _budget: &mut Budget) -> Result<NotNan<f64>> {
    NotNan::<f64>::deserialize_reader(reader)
}
