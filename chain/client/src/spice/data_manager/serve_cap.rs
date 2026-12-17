use super::CodedId;
use super::by_height::ByHeight;
use super::certification::FinalHead;
use super::request::PartsInRange;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight};
use std::collections::HashMap;

/// How many times over a verified requester is served every part of an item, or a contract code
/// within its record's window, on `Priority`; past that, its requests are served from the demoted
/// background budget, then the unverified one.
const SERVES_PER_PART: u64 = 2;

/// Final heights a code record counts for from its first copy. Unmeasured; it bounds repeats and
/// memory only, as a requester past it is demoted, not refused.
pub(super) const CODE_RECORD_FINAL_HEIGHTS: BlockHeight = 3;

/// Bytes this node served each verified requester per item, kept by the item's block height while
/// its coded data is served on `Priority`.
#[derive(Default)]
pub(crate) struct ServedBytes {
    by_height: ByHeight<(CodedId, AccountId), ServedRecord>,
}

/// Bytes served to one requester for one item. Never above `cap`.
struct ServedRecord {
    served: u64,
    part_length: u64,
    cap: u64,
}

/// Whether a verified requester's request is within its serve cap.
pub(crate) enum CapCheck<Grant> {
    /// Within the cap: serving it is charged with `Grant`.
    Within(Grant),
    /// Past the cap by a request that would take `cost` bytes.
    Over { cost: u64 },
}

/// Leave to charge one request for coded data to [`ServedBytes`]: the request was within its
/// requester's cap for the item when checked. Charging it consumes it; dropping it charges
/// nothing.
pub(crate) struct CodedGrant {
    height: BlockHeight,
    id: CodedId,
    account: AccountId,
    requested: PartsInRange,
    lowest_kept: BlockHeight,
}

impl ServedBytes {
    /// Whether the parts `account` asks for `id` at `height` stay within its cap, given that every
    /// record below `lowest_kept` is dropped at the charge. A first request is always within.
    pub(crate) fn check(
        &self,
        height: BlockHeight,
        id: &CodedId,
        account: &AccountId,
        requested: PartsInRange,
        lowest_kept: BlockHeight,
    ) -> CapCheck<CodedGrant> {
        let key = (id.clone(), account.clone());
        if let Some(record) = self.by_height.get(height, &key) {
            let cost = requested.parts() * record.part_length;
            if record.served.checked_add(cost).is_none_or(|total| total > record.cap) {
                return CapCheck::Over { cost };
            }
        }
        let (id, account) = key;
        CapCheck::Within(CodedGrant { height, id, account, requested, lowest_kept })
    }

    /// Charges the request `grant` admitted, whose parts are `part_length` bytes each, then
    /// drops every record below the grant's lowest kept height.
    pub(crate) fn charge(&mut self, grant: CodedGrant, part_length: u64) {
        let CodedGrant { height, id, account, requested, lowest_kept } = grant;
        let record = self.by_height.get_or_insert_with(height, (id, account), || ServedRecord {
            served: 0,
            part_length,
            cap: SERVES_PER_PART * requested.producers() * part_length,
        });
        record.served += requested.parts() * record.part_length;
        debug_assert!(record.served <= record.cap, "a charge is checked against the cap");
        self.by_height.prune_below(lowest_kept);
    }

    /// Bytes charged to `account` for `id` at `height`.
    #[cfg(test)]
    pub(crate) fn served(
        &self,
        height: BlockHeight,
        id: &CodedId,
        account: &AccountId,
    ) -> Option<u64> {
        let record = self.by_height.get(height, &(id.clone(), account.clone()))?;
        Some(record.served)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_height.len()
    }
}

/// Copies of contract code this node served each verified requester, one record per code and
/// requester whichever chunks the requests claimed. A record counts for
/// [`CODE_RECORD_FINAL_HEIGHTS`] final heights from its first copy; one that no longer counts is
/// dropped at the next charge.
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
    /// The final height at the first copy.
    first_final_height: BlockHeight,
}

impl ServedCodeRecord {
    fn counts_at(&self, final_height: BlockHeight) -> bool {
        final_height.saturating_sub(self.first_final_height) < CODE_RECORD_FINAL_HEIGHTS
    }
}

/// Leave to charge one copy of a contract code to [`ServedCode`]: the copy was within its
/// requester's cap for the code when checked. Charging it consumes it; dropping it charges
/// nothing.
pub(crate) struct CodeGrant {
    code_hash: CodeHash,
    account: AccountId,
    /// The final height the cap was checked at.
    final_height: BlockHeight,
}

impl ServedCode {
    /// Whether another copy of `code_hash` for `account` stays within its record's cap as of
    /// `final_head`.
    pub(crate) fn check(
        &self,
        code_hash: &CodeHash,
        account: &AccountId,
        final_head: &FinalHead,
    ) -> CapCheck<CodeGrant> {
        let key = (code_hash.clone(), account.clone());
        let final_height = final_head.final_height;
        if let Some(record) = self.records.get(&key)
            && record.counts_at(final_height)
            && record.copies >= SERVES_PER_PART
        {
            return CapCheck::Over { cost: record.length };
        }
        let (code_hash, account) = key;
        CapCheck::Within(CodeGrant { code_hash, account, final_height })
    }

    /// Drops every record that no longer counts as of the grant's final height, then records the
    /// copy `grant` admitted, `length` bytes.
    pub(crate) fn charge(&mut self, grant: CodeGrant, length: u64) {
        let CodeGrant { code_hash, account, final_height } = grant;
        if final_height != self.pruned_at {
            self.records.retain(|_, record| record.counts_at(final_height));
            self.pruned_at = final_height;
        }
        let record = self.records.entry((code_hash, account)).or_insert(ServedCodeRecord {
            copies: 0,
            length,
            first_final_height: final_height,
        });
        record.copies += 1;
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
