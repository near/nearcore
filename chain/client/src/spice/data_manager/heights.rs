use super::{AtHeight, CodedId};
use near_primitives::types::{BlockHeight, SpiceChunkId};
use std::ops::{Bound, Range};

/// The lowest height whose pushed items of each kind may still be needed.
#[derive(Debug, Clone, Copy)]
pub(super) struct LowestNeededHeights {
    pub(super) receipt_proofs: BlockHeight,
    pub(super) witnesses: BlockHeight,
}

/// The chain heights the manager has seen, each `None` until first seen.
/// Each height only increases: an update to a lower height leaves it unchanged.
#[derive(Debug, Default)]
pub(super) struct ChainHeights {
    /// Highest lowest needed heights of the items pushed to this node, per kind.
    lowest_needed: Option<LowestNeededHeights>,
    /// Highest consensus final head.
    final_head: Option<BlockHeight>,
    /// Highest processed block.
    highest_processed: Option<BlockHeight>,
}

impl ChainHeights {
    /// Raises each kind's lowest needed height to `heights` and returns the heights newly below
    /// each.
    pub(super) fn update_lowest_needed(&mut self, heights: LowestNeededHeights) -> ExpiredHeights {
        let previous =
            self.lowest_needed.unwrap_or(LowestNeededHeights { receipt_proofs: 0, witnesses: 0 });
        let raised = LowestNeededHeights {
            receipt_proofs: previous.receipt_proofs.max(heights.receipt_proofs),
            witnesses: previous.witnesses.max(heights.witnesses),
        };
        self.lowest_needed = Some(raised);
        ExpiredHeights {
            receipt_proofs: newly_below(previous.receipt_proofs, raised.receipt_proofs),
            witnesses: newly_below(previous.witnesses, raised.witnesses),
        }
    }

    /// Updates the final head to `height` and returns the lower bound of the heights newly at
    /// or below it; `None` if it did not rise.
    pub(super) fn update_final_head(&mut self, height: BlockHeight) -> Option<Bound<BlockHeight>> {
        let from = match self.final_head {
            Some(final_head) if final_head >= height => return None,
            Some(final_head) => Bound::Excluded(final_head),
            None => Bound::Unbounded,
        };
        self.final_head = Some(height);
        Some(from)
    }

    /// Raises the highest processed height to `height`.
    pub(super) fn update_highest_processed(&mut self, height: BlockHeight) {
        self.highest_processed = Some(self.highest_processed.map_or(height, |h| h.max(height)));
    }

    /// The highest processed height; `None` until a block is processed.
    pub(super) fn highest_processed(&self) -> Option<BlockHeight> {
        self.highest_processed
    }

    /// Whether the pushed item `id` is below its kind's lowest needed height.
    pub(super) fn expired(&self, id: &AtHeight<CodedId>) -> bool {
        self.lowest_needed.is_some_and(|lowest_needed| {
            let lowest = match id.id() {
                CodedId::ReceiptProof(_) => lowest_needed.receipt_proofs,
                CodedId::Witness(_) => lowest_needed.witnesses,
            };
            id.height() < lowest
        })
    }

    /// Whether `chunk`'s contract code is below the witness kind's lowest needed height, which
    /// code shares.
    pub(super) fn code_expired(&self, chunk: &AtHeight<SpiceChunkId>) -> bool {
        self.lowest_needed.is_some_and(|lowest_needed| chunk.height() < lowest_needed.witnesses)
    }

    /// The lowest needed height of any kind; `None` until first seen.
    pub(super) fn lowest_needed(&self) -> Option<BlockHeight> {
        self.lowest_needed.map(|lowest_needed| lowest_needed.lowest())
    }

    /// Whether `height` is at or below the final head.
    pub(super) fn at_or_below_final_head(&self, height: BlockHeight) -> bool {
        self.final_head.is_some_and(|final_head| height <= final_head)
    }
}

impl LowestNeededHeights {
    fn lowest(&self) -> BlockHeight {
        self.receipt_proofs.min(self.witnesses)
    }
}

/// The heights newly below each kind's lowest needed height; `None` for a kind whose height did
/// not rise.
pub(super) struct ExpiredHeights {
    pub(super) receipt_proofs: Option<Range<BlockHeight>>,
    pub(super) witnesses: Option<Range<BlockHeight>>,
}

/// The heights from `previous` up to `current`; `None` if empty.
fn newly_below(previous: BlockHeight, current: BlockHeight) -> Option<Range<BlockHeight>> {
    (previous < current).then_some(previous..current)
}
