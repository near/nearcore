use near_chain::Error;
use near_chain::spice::core::get_last_certified_block_header;
use near_primitives::block_header::BlockHeader;
use near_primitives::types::BlockHeight;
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
    Ok(final_heights(chain_store)?.lowest_uncertified)
}

/// Heights read from one final head.
pub(crate) struct FinalHeights {
    /// The final head's height.
    pub(crate) final_height: BlockHeight,
    /// The height above the last block certified as of the final head.
    pub(crate) lowest_uncertified: BlockHeight,
}

pub(super) fn final_heights(chain_store: &ChainStoreAdapter) -> Result<FinalHeights, Error> {
    let final_head = chain_store.final_head()?;
    let last_certified = get_last_certified_block_header(chain_store, &final_head.last_block_hash)?;
    Ok(FinalHeights {
        final_height: final_head.height,
        lowest_uncertified: last_certified.height() + 1,
    })
}
