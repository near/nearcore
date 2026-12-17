use super::certification;
use super::encode::{EncodedData, EncodedLengthTooLarge, encode};
use super::request::{NonEmptyOrdinals, PartsInRange, RequestedItem, Requester, RequesterFault};
use super::serve_cap::{ServedBytes, ServedCode};
use super::{
    CodedId, ContractCodeId, DATA_PARTS_RATIO, DataId, ServePolicies, SpiceData, producers_in_epoch,
};
use crate::metrics;
use itertools::Itertools as _;
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block_header::BlockHeader;
use near_primitives::reed_solomon::ReedSolomonEncoderCache;
use near_primitives::shard_layout::ShardUId;
use near_primitives::spice::partial_data::{SpiceDataCommitment, SpiceDataPart};
use near_primitives::types::{AccountId, ShardId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::HashSet;
use std::iter;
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
    /// The requested parts of `id`, encoded under `commitment`.
    Served { id: CodedId, commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
    /// The whole contract code `id` names.
    ServedCode { id: ContractCodeId, bytes: Box<[u8]> },
    /// This node has not stored the item's data.
    NotStored,
    /// This node does not serve the contract code to the requester, for the given reason.
    Refused(Refusal),
}

/// Why this node does not serve contract code to a requester.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The requester has no validator key to check the request's signature with.
    Unverified,
    /// The requester is not a recipient of the claimed chunk.
    NotRecipient,
    /// The claimed chunk is below the lowest uncertified height.
    BelowCutoff,
    /// The requester already got every copy of the code its serve cap allows.
    OverCap { requested_bytes: u64 },
}

/// Why serving one requested item failed: a requester fault, a read on this node failed, or the
/// stored coded data is longer than any commitment for it may claim.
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
    /// Charged for coded data pulled by verified requesters; records below the lowest uncertified
    /// height are dropped.
    served_bytes: ServedBytes,
    /// Charged for contract code served to verified requesters; records whose highest chunk is
    /// below the lowest uncertified height are dropped.
    served_code: ServedCode,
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
            served_code: ServedCode::default(),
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

    /// What `me` sends for `item`: the requested parts of coded data, re-encoded from the stored
    /// data, or the whole contract code. The checks run cheapest first, and nothing is charged
    /// before the data is read.
    pub(crate) fn requested_parts(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        item: &RequestedItem,
    ) -> Result<ServeOutcome, ServeError> {
        match item {
            RequestedItem::Coded { id, ordinals } => self.serve_coded(me, requester, id, ordinals),
            RequestedItem::ContractCode(id) => self.serve_blob(me, requester, id),
        }
    }

    /// The parts with `ordinals` of `id`. A verified requester is charged for the parts it gets,
    /// until a request would take it past its cap for the item; that request is counted and served
    /// as an unverified one.
    // TODO(spice-data-distribution): Bound the outbound bytes per (data_id, requester) for
    // requests past the serve cap and from unverified requesters.
    fn serve_coded(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        coded_id: &CodedId,
        ordinals: &NonEmptyOrdinals,
    ) -> Result<ServeOutcome, ServeError> {
        let id = &DataId::Coded(coded_id.clone());
        let chunk = self.serving_chunk(me, coded_id.producing_chunk(), coded_id.shard_ids())?;
        let requested = PartsInRange::coded(ordinals, chunk.producers as u64)?;
        let height = chunk.header.height();
        let over_cap = match requester {
            Requester::Verified(account) => {
                self.served_bytes.over_cap(height, id, account, requested)
            }
            Requester::Unverified(_) => None,
        };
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
        let Some(data) = self.policies.stored_data(coded_id) else {
            return Ok(ServeOutcome::NotStored);
        };
        let EncodedData { commitment, parts } =
            encode(&self.encoders.entry(chunk.producers), coded_id, &data)?;
        let part_length = parts.first().expect("the producer set is not empty").part.len() as u64;
        let parts: Vec<_> =
            parts.into_iter().filter(|part| ordinals.as_set().contains(&part.part_ord)).collect();
        if let (Requester::Verified(account), None) = (requester, over_cap) {
            let lowest_uncertified = certification::lowest_uncertified_height(&self.chain_store)?;
            self.served_bytes.charge(
                height,
                id,
                account,
                requested,
                part_length,
                lowest_uncertified,
            );
        }
        Ok(ServeOutcome::Served { id: coded_id.clone(), commitment, parts })
    }

    /// The contract code `id` names, for a verified requester that is a recipient of the claimed
    /// chunk, while the chunk is uncertified and the requester has not got every copy its cap
    /// allows.
    fn serve_blob(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        id: &ContractCodeId,
    ) -> Result<ServeOutcome, ServeError> {
        let Requester::Verified(account) = requester else {
            // Code has no unverified service.
            // TODO(spice-data-distribution): serve unverified requesters once a background budget
            // bounds what they get.
            return Ok(ServeOutcome::Refused(Refusal::Unverified));
        };
        let chunk = self.serving_chunk(me, &id.chunk, iter::once(id.chunk.shard_id))?;
        if !self.policies.is_code_recipient(&chunk.header, id.chunk.shard_id, account)? {
            return Ok(ServeOutcome::Refused(Refusal::NotRecipient));
        }
        let lowest_uncertified = certification::lowest_uncertified_height(&self.chain_store)?;
        let height = chunk.header.height();
        if height < lowest_uncertified {
            return Ok(ServeOutcome::Refused(Refusal::BelowCutoff));
        }
        if let Some(length) = self.served_code.over_cap(&id.code_hash, account, lowest_uncertified)
        {
            // TODO(spice-data-distribution): the record is dropped only once certification passes
            // its highest chunk, which needs the endorsements of the validators refused here.
            // Reset it independently of certification, e.g. on the final head.
            metrics::SPICE_DATA_SERVE_OVER_CAP_REQUESTED_BYTES
                .with_label_values(&["contract_code"])
                .inc_by(length);
            return Ok(ServeOutcome::Refused(Refusal::OverCap { requested_bytes: length }));
        }
        let Some(bytes) = self.policies.stored_code(&id.chunk, chunk.shard_uid, &id.code_hash)?
        else {
            return Ok(ServeOutcome::NotStored);
        };
        self.served_code.charge(
            &id.code_hash,
            account,
            bytes.len() as u64,
            height,
            lowest_uncertified,
        );
        Ok(ServeOutcome::ServedCode { id: id.clone(), bytes })
    }

    /// `chunk` as `me` serves it, if `shard_ids` are of the chunk's layout and `me` is one of the
    /// chunk's producers.
    fn serving_chunk(
        &self,
        me: &AccountId,
        chunk: &SpiceChunkId,
        mut shard_ids: impl Iterator<Item = ShardId>,
    ) -> Result<ServingChunk, ServeError> {
        let header = self.chain_store.get_block_header(&chunk.block_hash)?;
        let shard_layout =
            self.epoch_manager.get_shard_layout(header.epoch_id()).map_err(Error::from)?;
        if !shard_ids.all(|shard_id| shard_layout.shard_ids().contains(&shard_id)) {
            return Err(RequesterFault::UnknownShard.into());
        }
        let epoch_info =
            self.epoch_manager.get_epoch_info(header.epoch_id()).map_err(Error::from)?;
        let producers = producers_in_epoch(&epoch_info, &shard_layout, chunk)?;
        if !producers.contains(me) {
            return Err(RequesterFault::NotAProducer.into());
        }
        let shard_uid = ShardUId::from_shard_id_and_layout(chunk.shard_id, &shard_layout);
        Ok(ServingChunk { header, producers: producers.len(), shard_uid })
    }

    #[cfg(test)]
    pub(super) fn served_bytes(&self) -> &ServedBytes {
        &self.served_bytes
    }

    #[cfg(test)]
    pub(super) fn served_code(&self) -> &ServedCode {
        &self.served_code
    }

    #[cfg(test)]
    pub(super) fn over_cap_requested_bytes(&self) -> u64 {
        self.over_cap_requested_bytes
    }
}

/// The chunk that produces a requested item, as one of its producers sees it.
struct ServingChunk {
    header: Arc<BlockHeader>,
    /// The number of the chunk's producers, one per part of coded data.
    producers: usize,
    /// The chunk's shard in its epoch's layout.
    shard_uid: ShardUId,
}
