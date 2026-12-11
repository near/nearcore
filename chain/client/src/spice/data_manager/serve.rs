use super::encode::{EncodedData, EncodedLengthTooLarge, encode};
use super::policy::{contract_code, witness};
use super::request::{RequestedItem, Requester, RequesterFault};
use super::serve_cap::ServedBytes;
use super::{CodedId, DATA_PARTS_RATIO, RequestedId, ServePolicies, SpiceData, producers_in_epoch};
use crate::metrics;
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
    /// The requested parts, encoded under `commitment`.
    Served { commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
    /// The whole contract code.
    ServedCode { bytes: Box<[u8]> },
    /// This node has not stored the item's data.
    NotStored,
    /// This node does not serve the item to the requester: contract code to an unverified
    /// requester, past the requester's serve cap, or for a chunk below the lowest uncertified
    /// height.
    Refused,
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
    /// Charged for pulls by verified requesters; a record is dropped once certification passes its
    /// highest charged height.
    served_bytes: ServedBytes,
    /// Bytes asked for by requests over the cap.
    #[cfg(test)]
    over_cap_requested_bytes: u64,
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
            served_bytes: ServedBytes::default(),
            #[cfg(test)]
            over_cap_requested_bytes: 0,
        }
    }

    /// The push of `data`, which `me` produced as a producer of `id`.
    pub(crate) fn build_push(
        &mut self,
        me: &AccountId,
        id: &CodedId,
        data: &SpiceData,
    ) -> Result<Push, PushError> {
        let header = self.chain_store.get_block_header(id.block_hash())?;
        let epoch_info =
            self.epoch_manager.get_epoch_info(header.epoch_id()).map_err(Error::from)?;
        let shard_layout =
            self.epoch_manager.get_shard_layout(header.epoch_id()).map_err(Error::from)?;
        let producers = producers_in_epoch(&epoch_info, &shard_layout, id.producing_chunk())?;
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

    /// The requested parts of `item`, re-encoded from the stored data, or the requested blob. A
    /// verified requester is charged for what it gets, until a request would take it past its
    /// cap for the item; that request is counted, and served as an unverified one, which for
    /// contract code means refused. A verified request for an item below the lowest uncertified
    /// height is served as an unverified one too, uncounted. The checks run cheapest first, and
    /// nothing is charged before the data is read.
    // TODO(spice-data-distribution): Bound the outbound bytes per (data_id, requester) for
    // requests past the serve cap and from unverified requesters.
    pub(crate) fn requested_parts(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        item: &RequestedItem,
    ) -> Result<ServeOutcome, ServeError> {
        let (requested_id, ordinals) = (item.id(), item.ordinals());
        let id = &requested_id.served_id();
        let producing_chunk = requested_id.producing_chunk();
        let header = self.chain_store.get_block_header(&producing_chunk.block_hash)?;
        let shard_layout =
            self.epoch_manager.get_shard_layout(header.epoch_id()).map_err(Error::from)?;
        if !requested_id.shard_ids().all(|shard_id| shard_layout.shard_ids().contains(&shard_id)) {
            return Err(RequesterFault::UnknownShard.into());
        }
        let epoch_info =
            self.epoch_manager.get_epoch_info(header.epoch_id()).map_err(Error::from)?;
        let producers = producers_in_epoch(&epoch_info, &shard_layout, producing_chunk)?;
        if !producers.contains(me) {
            return Err(RequesterFault::NotAProducer.into());
        }
        let requested = item.parts_in_range(producers.len() as u64)?;
        let height = header.height();
        let capped = match requester {
            Requester::Verified(account) => {
                let lowest_uncertified = witness::lowest_needed_height(&self.chain_store)?;
                (height >= lowest_uncertified).then_some((account, lowest_uncertified))
            }
            Requester::Unverified(_) => None,
        };
        let over_cap = capped.and_then(|(account, lowest_uncertified)| {
            self.served_bytes.over_cap(id, account, requested, lowest_uncertified)
        });
        if let Some(cost) = over_cap {
            tracing::debug!(target: "spice_data_distribution", ?id, ?requester, cost, "request over the serve cap");
            metrics::SPICE_DATA_SERVE_OVER_CAP_REQUESTED_BYTES
                .with_label_values(&[id.kind()])
                .inc_by(cost);
            #[cfg(test)]
            {
                self.over_cap_requested_bytes += cost;
            }
        }
        let coded_id = match requested_id {
            RequestedId::Coded(coded_id) => coded_id,
            RequestedId::ContractCode { code_hash, .. } => {
                // Code has no unverified service.
                // TODO(spice-data-distribution): serve unverified requesters once a background budget
                // bounds what they get.
                let (Some((account, lowest_uncertified)), None) = (capped, over_cap) else {
                    return Ok(ServeOutcome::Refused);
                };
                let Some(bytes) = self.policies.stored_code(producing_chunk, code_hash)? else {
                    return Ok(ServeOutcome::NotStored);
                };
                let length = bytes.len() as u64;
                if length > contract_code::MAX_LENGTH {
                    return Err(EncodedLengthTooLarge {
                        encoded_length: length,
                        max_encoded_length: contract_code::MAX_LENGTH,
                    }
                    .into());
                }
                self.served_bytes.charge(
                    height,
                    id,
                    account,
                    requested,
                    length,
                    lowest_uncertified,
                );
                return Ok(ServeOutcome::ServedCode { bytes: bytes.into() });
            }
        };
        let Some(data) = self.policies.stored_data(coded_id) else {
            return Ok(ServeOutcome::NotStored);
        };
        let EncodedData { commitment, parts } =
            encode(&self.encoders.entry(producers.len()), coded_id, &data)?;
        let part_length = parts.first().expect("the producer set is not empty").part.len() as u64;
        let parts: Vec<_> =
            parts.into_iter().filter(|part| ordinals.contains(&part.part_ord)).collect();
        if let (Some((account, lowest_uncertified)), None) = (capped, over_cap) {
            self.served_bytes.charge(
                height,
                id,
                account,
                requested,
                part_length,
                lowest_uncertified,
            );
        }
        Ok(ServeOutcome::Served { commitment, parts })
    }

    #[cfg(test)]
    pub(super) fn served_bytes(&self) -> &ServedBytes {
        &self.served_bytes
    }

    #[cfg(test)]
    pub(super) fn over_cap_requested_bytes(&self) -> u64 {
        self.over_cap_requested_bytes
    }
}
