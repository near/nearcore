use super::encode::{EncodedData, EncodedLengthTooLarge, encode};
use super::request::{RequestedItem, RequesterFault};
use super::{DATA_PARTS_RATIO, DataId, ServePolicies, SpiceData, producers_in_epoch};
use itertools::Itertools as _;
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::reed_solomon::ReedSolomonEncoderCache;
use near_primitives::spice::partial_data::{SpiceDataCommitment, SpiceDataPart};
use near_primitives::types::AccountId;
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::HashSet;
use std::sync::Arc;

/// A producer's push of data it produced: its own part, for every recipient.
pub(crate) struct Push {
    /// The nodes the push goes to; none of them is a producer.
    pub(crate) recipients: HashSet<AccountId>,
    pub(crate) commitment: SpiceDataCommitment,
    pub(crate) part: SpiceDataPart,
}

/// Outcome of serving one well-formed requested item.
/// An honest requester can get any of these.
#[must_use]
#[derive(Debug)]
pub(crate) enum ServeOutcome {
    /// The commitment and the requested parts.
    Parts { commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
    /// This node has not stored the item's data.
    NotStored,
}

/// Why serving one requested item failed: a requester fault, a read on this node failed, or the
/// stored data is longer than any commitment for it may claim.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ServeError {
    #[error("requester fault: {0}")]
    Requester(#[from] RequesterFault),
    #[error("chain read failed: {0}")]
    Chain(#[from] Error),
    #[error("stored data is too large to serve: {0}")]
    DataTooLarge(#[from] EncodedLengthTooLarge),
}

/// Why a producer cannot push data it produced.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PushError {
    #[error("chain read failed: {0}")]
    Chain(#[from] Error),
    #[error("data is too large to push: {0}")]
    DataTooLarge(#[from] EncodedLengthTooLarge),
}

/// Computes the parts this node sends for the data it produces: its own part for a push,
/// the requested parts for a pull. Encodes the data on each call.
pub(crate) struct SpiceDataServer {
    encoders: ReedSolomonEncoderCache,
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    policies: ServePolicies,
}

impl SpiceDataServer {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        policies: ServePolicies,
    ) -> Self {
        Self {
            encoders: ReedSolomonEncoderCache::new(DATA_PARTS_RATIO),
            chain_store,
            epoch_manager,
            policies,
        }
    }

    /// The push of `data`, which `me` produced as a producer of `id`.
    pub(crate) fn build_push(
        &mut self,
        me: &AccountId,
        id: &DataId,
        data: &SpiceData,
    ) -> Result<Push, PushError> {
        let header = self.chain_store.get_block_header(id.block_hash())?;
        let epoch_info =
            self.epoch_manager.get_epoch_info(header.epoch_id()).map_err(Error::from)?;
        let shard_layout =
            self.epoch_manager.get_shard_layout(header.epoch_id()).map_err(Error::from)?;
        let producers = producers_in_epoch(&epoch_info, &shard_layout, id)?;
        let recipients = self
            .policies
            .recipients(id)?
            .into_iter()
            .filter(|account| !producers.contains(account))
            .collect();
        let own_ordinal = producers
            .iter()
            .position(|producer| producer == me)
            .expect("a node pushes only data it produced");
        let EncodedData { commitment, mut parts } =
            encode(&self.encoders.entry(producers.len()), id, data)?;
        Ok(Push { recipients, commitment, part: parts.swap_remove(own_ordinal) })
    }

    /// The requested parts of `item`, re-encoded from the stored data.
    pub(crate) fn requested_parts(
        &mut self,
        me: &AccountId,
        item: &RequestedItem,
    ) -> Result<ServeOutcome, ServeError> {
        let (id, ordinals) = (item.id(), item.ordinals());
        let header = self.chain_store.get_block_header(id.block_hash())?;
        let shard_layout =
            self.epoch_manager.get_shard_layout(header.epoch_id()).map_err(Error::from)?;
        if !id.shard_ids().all(|shard_id| shard_layout.shard_ids().contains(&shard_id)) {
            return Err(RequesterFault::UnknownShard.into());
        }
        let epoch_info =
            self.epoch_manager.get_epoch_info(header.epoch_id()).map_err(Error::from)?;
        let producers = producers_in_epoch(&epoch_info, &shard_layout, id)?;
        if !producers.contains(me) {
            return Err(RequesterFault::NotAProducer.into());
        }
        if ordinals.last().is_some_and(|highest| *highest >= producers.len() as u64) {
            return Err(RequesterFault::OrdinalOutsideProducerSet.into());
        }
        let Some(data) = self.policies.stored_data(id) else {
            return Ok(ServeOutcome::NotStored);
        };
        let EncodedData { commitment, parts } =
            encode(&self.encoders.entry(producers.len()), id, &data)?;
        let parts = parts.into_iter().filter(|part| ordinals.contains(&part.part_ord)).collect();
        Ok(ServeOutcome::Parts { commitment, parts })
    }
}
