use super::CodedId;
use super::certification::FinalHeights;
use super::request::PartsInRange;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight};
use std::collections::{BTreeMap, HashMap};

/// How many times over a verified requester is served every part of an item, or a contract code,
/// as a validator; past that, its requests for coded data are treated as unverified and its
/// requests for the code are refused.
const SERVES_PER_PART: u64 = 2;

/// Final heights a code record counts for from its first copy: a verified requester gets at most
/// [`SERVES_PER_PART`] copies of one code from this node per this many final heights. One more
/// than the 2 final heights a chunk takes to certify at the earliest, so the window never frees a
/// record sooner than certification could; a longer one only delays recovery from lost copies.
pub(super) const CODE_RECORD_FINAL_HEIGHTS: BlockHeight = 3;

/// Bytes this node served each verified requester per item, kept by the item's block height.
#[derive(Default)]
pub(crate) struct ServedBytes {
    by_height: BTreeMap<BlockHeight, HashMap<(CodedId, AccountId), ServedRecord>>,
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
        id: &CodedId,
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
        id: &CodedId,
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
                cap: SERVES_PER_PART * requested.producers() * part_length,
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
        id: &CodedId,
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

/// Copies of contract code this node served each verified requester, one record per code and
/// requester whichever chunks the requests claimed. A record counts until certification passes its
/// highest chunk or [`CODE_RECORD_FINAL_HEIGHTS`] final heights pass from its first copy; one that
/// no longer counts is dropped at the next charge.
#[derive(Default)]
pub(crate) struct ServedCode {
    records: HashMap<(CodeHash, AccountId), ServedCodeRecord>,
    /// The final height the records were last pruned at.
    pruned_at: BlockHeight,
}

/// Copies of one code served to one requester. Never more than [`SERVES_PER_PART`].
struct ServedCodeRecord {
    copies: u64,
    /// The code's length: the bytes one copy takes.
    length: u64,
    /// The height of the highest chunk a copy was served for.
    height: BlockHeight,
    /// The final height at the first copy.
    first_final_height: BlockHeight,
}

impl ServedCodeRecord {
    fn counts_at(&self, heights: &FinalHeights) -> bool {
        self.height >= heights.lowest_uncertified
            && heights.final_height
                < self.first_final_height.saturating_add(CODE_RECORD_FINAL_HEIGHTS)
    }
}

impl ServedCode {
    /// The bytes another copy of `code_hash` would take if `account` already got every copy its
    /// record allows as of `heights`, else `None`.
    pub(crate) fn over_cap(
        &self,
        code_hash: &CodeHash,
        account: &AccountId,
        heights: &FinalHeights,
    ) -> Option<u64> {
        let record = self.records.get(&(code_hash.clone(), account.clone()))?;
        (record.counts_at(heights) && record.copies >= SERVES_PER_PART).then_some(record.length)
    }

    /// Drops every record that no longer counts as of `heights`, then records a copy of
    /// `code_hash`, `length` bytes, served to `account` for a chunk at `height`.
    pub(crate) fn charge(
        &mut self,
        code_hash: &CodeHash,
        account: &AccountId,
        length: u64,
        height: BlockHeight,
        heights: &FinalHeights,
    ) {
        if heights.final_height != self.pruned_at {
            self.records.retain(|_, record| record.counts_at(heights));
            self.pruned_at = heights.final_height;
        }
        let record =
            self.records.entry((code_hash.clone(), account.clone())).or_insert(ServedCodeRecord {
                copies: 0,
                length,
                height,
                first_final_height: heights.final_height,
            });
        record.copies += 1;
        record.height = record.height.max(height);
        debug_assert!(record.copies <= SERVES_PER_PART, "a copy is checked against the cap");
    }

    /// Copies of `code_hash` served to `account`.
    #[cfg(test)]
    pub(crate) fn copies(&self, code_hash: &CodeHash, account: &AccountId) -> Option<u64> {
        self.records.get(&(code_hash.clone(), account.clone())).map(|record| record.copies)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }
}
