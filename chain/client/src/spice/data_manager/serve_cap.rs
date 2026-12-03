use super::DataId;
use super::request::PartsInRange;
use near_primitives::types::{AccountId, BlockHeight};
use std::collections::{BTreeMap, HashMap};

/// How many times over a verified requester may be served every part of an item.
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

/// Where a request stands against the requester's cap for the item.
#[derive(Debug)]
pub(crate) enum CapClass {
    /// Fits the cap; charged once its parts are served.
    Within(PendingCharge),
    /// Would take the requester past the cap; `cost` is the bytes it asks for.
    Over { cost: u64 },
}

/// A charge for a request that fits the cap. Built only by [`ServedBytes::class`].
#[derive(Debug)]
pub(crate) struct PendingCharge {
    height: BlockHeight,
    key: (DataId, AccountId),
    kind: ChargeKind,
}

#[derive(Debug)]
enum ChargeKind {
    /// The requester's first request for the item; the part length is known only after the encode.
    Open(PartsInRange),
    /// Adds to the existing record.
    Add { cost: u64 },
}

impl ServedBytes {
    /// Classes a request for `id`, at `height`, by `account`.
    pub(crate) fn class(
        &self,
        height: BlockHeight,
        id: &DataId,
        account: &AccountId,
        requested: PartsInRange,
    ) -> CapClass {
        let key = (id.clone(), account.clone());
        let Some(record) = self.by_height.get(&height).and_then(|records| records.get(&key)) else {
            return CapClass::Within(PendingCharge {
                height,
                key,
                kind: ChargeKind::Open(requested),
            });
        };
        let cost = requested.parts() * record.part_length;
        match record.served.checked_add(cost) {
            Some(total) if total <= record.cap => {
                CapClass::Within(PendingCharge { height, key, kind: ChargeKind::Add { cost } })
            }
            _ => CapClass::Over { cost },
        }
    }

    /// Charges a served request whose parts are `part_length` bytes each, then drops every record
    /// below `tail`.
    pub(crate) fn charge(&mut self, pending: PendingCharge, part_length: u64, tail: BlockHeight) {
        let PendingCharge { height, key, kind } = pending;
        match kind {
            ChargeKind::Open(requested) => {
                let record = ServedRecord {
                    served: requested.parts() * part_length,
                    part_length,
                    cap: SERVES_PER_PART * requested.producers() * part_length,
                };
                let previous = self.by_height.entry(height).or_default().insert(key, record);
                debug_assert!(previous.is_none(), "a record is opened once");
            }
            ChargeKind::Add { cost } => {
                let record = self
                    .by_height
                    .get_mut(&height)
                    .and_then(|records| records.get_mut(&key))
                    .expect("a charge is classed against an existing record");
                record.served += cost;
            }
        }
        self.by_height = self.by_height.split_off(&tail);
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
