use super::DataId;
use super::request::PartsInRange;
use near_primitives::types::{AccountId, BlockHeight};
use std::collections::{BTreeMap, HashMap};

/// How many times over a verified requester is served every part of an item as a validator;
/// past that, its requests for the item are treated as unverified.
const SERVES_PER_PART: u64 = 2;

/// Bytes this node served each verified requester per item, kept by the item's block height.
#[derive(Default)]
pub(crate) struct ServedBytes {
    by_height: BTreeMap<BlockHeight, HashMap<(DataId, AccountId), ServedRecord>>,
}

/// Bytes served to one requester for one item. Never above `cap`.
struct ServedRecord {
    served: u64,
    part_length: u64,
    cap: u64,
}

impl ServedBytes {
    /// The bytes `account` asks for `id` at `height` if they would take it past its cap, else
    /// `None`. A first request always fits.
    pub(crate) fn over_cap(
        &self,
        height: BlockHeight,
        id: &DataId,
        account: &AccountId,
        requested: PartsInRange,
    ) -> Option<u64> {
        let record = self.by_height.get(&height)?.get(&(id.clone(), account.clone()))?;
        let cost = requested.parts() * record.part_length;
        match record.served.checked_add(cost) {
            Some(total) if total <= record.cap => None,
            _ => Some(cost),
        }
    }

    /// Charges a served request that is not over the cap, whose parts are `part_length` bytes
    /// each, then drops every record below `lowest_kept`.
    pub(crate) fn charge(
        &mut self,
        height: BlockHeight,
        id: &DataId,
        account: &AccountId,
        requested: PartsInRange,
        part_length: u64,
        lowest_kept: BlockHeight,
    ) {
        let record = self
            .by_height
            .entry(height)
            .or_default()
            .entry((id.clone(), account.clone()))
            .or_insert_with(|| ServedRecord {
                served: 0,
                part_length,
                cap: SERVES_PER_PART * requested.codeword_parts() * part_length,
            });
        record.served += requested.parts() * record.part_length;
        debug_assert!(record.served <= record.cap, "a charge is checked against the cap");
        self.by_height = self.by_height.split_off(&lowest_kept);
    }

    /// Bytes charged to `account` for `id` at `height`.
    #[cfg(test)]
    pub(crate) fn served(
        &self,
        height: BlockHeight,
        id: &DataId,
        account: &AccountId,
    ) -> Option<u64> {
        let records = self.by_height.get(&height)?;
        records.get(&(id.clone(), account.clone())).map(|record| record.served)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_height.values().map(HashMap::len).sum()
    }
}
