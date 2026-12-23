use near_chain::Error;
use near_chain::spice::core::get_last_certified_block_header;
use near_primitives::block::Tip;
use near_primitives::block_header::BlockHeader;
use near_primitives::hash::CryptoHash;
use near_primitives::types::{BlockHeight, EpochId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::sync::Arc;

/// The last block certified as of the final head.
pub(super) fn last_certified_as_of_final_head(
    chain_store: &ChainStoreAdapter,
) -> Result<Arc<BlockHeader>, Error> {
    let final_head = chain_store.final_head()?;
    get_last_certified_block_header(chain_store, &final_head.last_block_hash)
}

/// The height above the last block certified as of the final head. Every chunk below it is
/// certified.
pub(super) fn lowest_uncertified_height(
    chain_store: &ChainStoreAdapter,
) -> Result<BlockHeight, Error> {
    Ok(read_final_head(chain_store)?.lowest_uncertified)
}

/// What one final head says.
#[derive(Clone, Copy)]
pub(crate) struct FinalHead {
    /// The final head's block.
    pub(crate) hash: CryptoHash,
    /// The final head's height.
    pub(crate) final_height: BlockHeight,
    /// The height above the last block certified as of the final head.
    pub(crate) lowest_uncertified: BlockHeight,
    /// The final head's epoch.
    pub(crate) epoch_id: EpochId,
    /// The epoch after the final head's.
    pub(crate) next_epoch_id: EpochId,
}

impl FinalHead {
    /// Whether `header`'s epoch is the final head's epoch, the one before it or the one after it.
    pub(crate) fn in_epoch_window(&self, header: &BlockHeader) -> bool {
        header.epoch_id() == &self.epoch_id
            || header.epoch_id() == &self.next_epoch_id
            || header.next_epoch_id() == &self.epoch_id
    }
}

pub(super) fn read_final_head(chain_store: &ChainStoreAdapter) -> Result<FinalHead, Error> {
    final_head_of(chain_store, &*chain_store.final_head()?)
}

/// What the final head `tip` says.
fn final_head_of(chain_store: &ChainStoreAdapter, tip: &Tip) -> Result<FinalHead, Error> {
    let last_certified = get_last_certified_block_header(chain_store, &tip.last_block_hash)?;
    Ok(FinalHead {
        hash: tip.last_block_hash,
        final_height: tip.height,
        lowest_uncertified: last_certified.height() + 1,
        epoch_id: tip.epoch_id,
        next_epoch_id: tip.next_epoch_id,
    })
}

// TODO(spice): Consider reading the final head once per request instead, once a relay can no
// longer replay a validator's signed request (see `SpiceDataRequestInner::serialize_for_signing`).
/// Reads the final head, reusing the last read while the final head is the same block.
#[derive(Default)]
pub(super) struct FinalHeadReader {
    last: Option<FinalHead>,
}

impl FinalHeadReader {
    /// What the current final head says.
    pub(super) fn read(&mut self, chain_store: &ChainStoreAdapter) -> Result<FinalHead, Error> {
        let tip = chain_store.final_head()?;
        if let Some(last) = &self.last
            && last.hash == tip.last_block_hash
        {
            return Ok(*last);
        }
        let final_head = final_head_of(chain_store, &tip)?;
        self.last = Some(final_head);
        Ok(final_head)
    }
}
