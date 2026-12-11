//! Bounded borsh decoders for fields whose types come from other crates, used as
//! `#[borsh(deserialize_with_bounded = "borsh_bounded::...")]`. A new foreign field type needs
//! its own decoder, after checking what its plain decoder allocates. It goes here, or in
//! `near_primitives::borsh_bounded` when primitives-core does not depend on the type's crate.
//!
//! Rules for bounded decoding:
//! - A type that needs a hand-written decoder writes it once, as its `BorshDeserializeBounded`,
//!   and implements `BorshDeserialize` with `deserialize_unbounded`. A derived
//!   `BorshDeserializeBounded` next to a hand-written `BorshDeserialize` would skip the checks of
//!   the latter. `scripts/check_borsh_bounded.py` checks for that.
//! - A caller must only drop the input on `LimitExceeded`. It must never ban a peer or make a
//!   block or chunk invalid. Each node sets its own limit, and charges can differ between builds.

use crate::types::{AccountId, Balance, ShardId};
use borsh::io::{Read, Result};
use borsh::{BorshDeserialize, BorshDeserializeBounded, Budget};
use near_gas::NearGas;

/// Plain decoding for a type whose decoder is written once, as its `BorshDeserializeBounded`.
/// The budget has no limit, so on 64-bit targets no charge can fail.
pub fn deserialize_unbounded<T: BorshDeserializeBounded, R: Read>(reader: &mut R) -> Result<T> {
    T::deserialize_bounded_alloc(reader, &mut Budget::from_bytes(usize::MAX))
}

/// Charges the id's length, as a bounded `Box<str>` would, before reading its bytes. The plain
/// decoder then reads the id, so values and errors stay those of `near-account-id`.
pub fn account_id<R: Read>(reader: &mut R, budget: &mut Budget) -> Result<AccountId> {
    let len = u32::deserialize_bounded_alloc(reader, budget)?;
    budget.charge_array::<u8>(len as usize)?;
    AccountId::deserialize_reader(&mut len.to_le_bytes().as_slice().chain(reader))
}

pub fn option_account_id<R: Read>(
    reader: &mut R,
    budget: &mut Budget,
) -> Result<Option<AccountId>> {
    let value = Option::<BoundedAccountId>::deserialize_bounded_alloc(reader, budget)?;
    Ok(value.map(|BoundedAccountId(account_id)| account_id))
}

pub fn option_shard_id_and_account_id<R: Read>(
    reader: &mut R,
    budget: &mut Budget,
) -> Result<Option<(ShardId, AccountId)>> {
    let value = Option::<(ShardId, BoundedAccountId)>::deserialize_bounded_alloc(reader, budget)?;
    Ok(value.map(|(shard_id, BoundedAccountId(account_id))| (shard_id, account_id)))
}

/// `NearToken` is a `u128`, so its plain decoder never allocates.
pub fn balance<R: Read>(reader: &mut R, _budget: &mut Budget) -> Result<Balance> {
    Balance::deserialize_reader(reader)
}

/// See `balance`.
pub fn option_balance<R: Read>(reader: &mut R, _budget: &mut Budget) -> Result<Option<Balance>> {
    Option::<Balance>::deserialize_reader(reader)
}

/// `NearGas` is a `u64`, so its plain decoder never allocates.
pub fn gas<R: Read>(reader: &mut R, _budget: &mut Budget) -> Result<NearGas> {
    NearGas::deserialize_reader(reader)
}

/// Lets borsh's `Option` and tuple decoders call `account_id`.
struct BoundedAccountId(AccountId);

impl BorshDeserializeBounded for BoundedAccountId {
    fn deserialize_bounded_alloc<R: Read>(reader: &mut R, budget: &mut Budget) -> Result<Self> {
        account_id(reader, budget).map(Self)
    }
}
