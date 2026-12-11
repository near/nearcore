use super::ServedId;
use super::request::PartsInRange;
use near_primitives::types::{AccountId, BlockHeight};
use std::collections::HashMap;

/// How many times over a verified requester is served every part of an item as a validator;
/// past that, its requests for the item are treated as unverified.
const SERVES_PER_PART: u64 = 2;

/// Bytes this node served each verified requester per item. A record counts until certification
/// passes the highest height it was charged at.
#[derive(Default)]
pub(crate) struct ServedBytes {
    records: HashMap<(ServedId, AccountId), ServedRecord>,
    /// The lowest kept height of the last pruning; records are pruned again only when it rises.
    pruned_below: BlockHeight,
}

/// Bytes served to one requester for one item. Never above `cap`.
struct ServedRecord {
    /// The highest block height a charge was made at: the item's own block for coded data, the
    /// highest claimed chunk's block for contract code.
    height: BlockHeight,
    served: u64,
    part_length: u64,
    cap: u64,
}

impl ServedBytes {
    /// The bytes `account` asks for `id` if they would take it past its cap, else `None`. A first
    /// request always fits, and so does one whose record is below `lowest_kept`.
    pub(crate) fn over_cap(
        &self,
        id: &ServedId,
        account: &AccountId,
        requested: PartsInRange,
        lowest_kept: BlockHeight,
    ) -> Option<u64> {
        let record = self.records.get(&(id.clone(), account.clone()))?;
        if record.height < lowest_kept {
            return None;
        }
        let cost = requested.parts() * record.part_length;
        match record.served.checked_add(cost) {
            Some(total) if total <= record.cap => None,
            _ => Some(cost),
        }
    }

    /// Charges a served request at `height`, at or above `lowest_kept`, that is not over the cap,
    /// whose parts are `part_length` bytes each. Records below `lowest_kept` are dropped first.
    pub(crate) fn charge(
        &mut self,
        height: BlockHeight,
        id: &ServedId,
        account: &AccountId,
        requested: PartsInRange,
        part_length: u64,
        lowest_kept: BlockHeight,
    ) {
        debug_assert!(height >= lowest_kept, "a request below the cutoff is not charged");
        if lowest_kept > self.pruned_below {
            self.records.retain(|_, record| record.height >= lowest_kept);
            self.pruned_below = lowest_kept;
        }
        let record =
            self.records.entry((id.clone(), account.clone())).or_insert_with(|| ServedRecord {
                height,
                served: 0,
                part_length,
                cap: SERVES_PER_PART * requested.codeword_parts() * part_length,
            });
        record.height = record.height.max(height);
        record.served += requested.parts() * record.part_length;
        debug_assert!(record.served <= record.cap, "a charge is checked against the cap");
    }

    /// Bytes charged to `account` for `id`.
    #[cfg(test)]
    pub(crate) fn served(&self, id: &ServedId, account: &AccountId) -> Option<u64> {
        self.records.get(&(id.clone(), account.clone())).map(|record| record.served)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }
}
