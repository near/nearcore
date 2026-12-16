use super::certification::{FinalHead, FinalHeadReader};
use super::encode::{EncodedData, EncodedLengthTooLarge, encode};
use super::request::{NonEmptyOrdinals, PartsInRange, RequestedItem, Requester, RequesterFault};
use super::serve_budget::{Admission, BackgroundBudgets, Budget, Config};
use super::serve_cap::{ServedBytes, ServedCode};
use super::{
    CodedId, ContractCodeId, DATA_PARTS_RATIO, ReceiptProofId, ServePolicies, SpiceData,
    producers_in_epoch,
};
use crate::metrics;
use itertools::Itertools as _;
use near_async::time::Instant;
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::block_header::BlockHeader;
use near_primitives::errors::EpochError;
use near_primitives::reed_solomon::ReedSolomonEncoderCache;
use near_primitives::shard_layout::ShardUId;
use near_primitives::spice::partial_data::{SpiceDataCommitment, SpiceDataPart};
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::types::{AccountId, BlockHeight, ShardId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::HashSet;
use std::iter;
use std::sync::Arc;

/// Contract code, as a metric label.
const CODE_KIND: &str = "contract_code";

/// How many heights below the lowest uncertified height an item is still served on `Priority`.
/// Unmeasured.
pub(super) const PRIORITY_HEIGHTS_BELOW_CUTOFF: BlockHeight = 8;

impl FinalHead {
    /// The lowest block height whose items are served on `Priority`.
    fn lowest_priority_height(&self) -> BlockHeight {
        self.lowest_uncertified.saturating_sub(PRIORITY_HEIGHTS_BELOW_CUTOFF)
    }
}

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
    /// The requested data.
    Served(ServedData),
    /// This node has not stored the item's data.
    NotStored,
    /// This node does not serve the item to the requester: every background budget the request
    /// may draw on is in debt, the unverified one and, for a request the demoted budget is for,
    /// that one too.
    Refused,
}

/// Data this node serves for one requested item, of the kind its id names.
#[derive(Debug)]
pub(crate) enum ServedData {
    /// The requested parts of `item`, encoded under `commitment`.
    Coded { item: ServedCodedItem, commitment: SpiceDataCommitment, parts: Vec<SpiceDataPart> },
    /// The whole contract code `id` names.
    Code { id: ContractCodeId, bytes: Box<[u8]> },
}

/// The coded item an answer serves, with what the answer carries besides its parts.
#[derive(Debug)]
pub(crate) enum ServedCodedItem {
    /// The receipt proof the id names.
    ReceiptProof(ReceiptProofId),
    /// The witness of `chunk`, with the contract code `chunk` accessed, which this node serves.
    Witness { chunk: SpiceChunkId, accesses: HashSet<CodeHash> },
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

/// Where a request starts, before its requester's serve cap is checked.
enum Entitlement<'a> {
    /// Verified, from a requester the item is for, of an epoch in the window of `final_head`, and
    /// at or above its lowest `Priority` height.
    Priority { account: &'a AccountId, final_head: FinalHead },
    /// Any other request, on the background budget it draws on first.
    Background(Budget),
}

/// How a request is served.
enum Lane<'a> {
    /// Entitled to `Priority` and within its requester's serve cap, which it is charged to as of
    /// `final_head`.
    Priority { account: &'a AccountId, final_head: FinalHead },
    /// Any other request, admitted by the background budget it is charged to.
    Background(Admission<'a>),
}

/// Computes the parts this node sends for the data it produces: its own part for a push,
/// the requested parts for a pull. Encodes the data on each call.
pub(crate) struct SpiceDataServer {
    encoders: ReedSolomonEncoderCache,
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    policies: ServePolicies,
    /// Charged for coded data served on `Priority`.
    served_bytes: ServedBytes,
    /// Charged for contract code served on `Priority`.
    served_code: ServedCode,
    /// Charged for requests on the background lane.
    background: BackgroundBudgets,
    /// Read for every verified request.
    final_heads: FinalHeadReader,
}

impl SpiceDataServer {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
        policies: ServePolicies,
        config: Config,
    ) -> Self {
        Self {
            encoders: ReedSolomonEncoderCache::new(DATA_PARTS_RATIO),
            chain_store,
            epoch_manager,
            policies,
            served_bytes: ServedBytes::default(),
            served_code: ServedCode::default(),
            background: BackgroundBudgets::new(config),
            final_heads: FinalHeadReader::default(),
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

    /// What `me` sends for `item` at `now`: the requested parts of coded data, re-encoded from the
    /// stored data, or the whole contract code. The checks run cheapest first, and nothing is
    /// charged before the data is read.
    pub(crate) fn requested_parts(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        item: &RequestedItem,
        now: Instant,
    ) -> Result<ServeOutcome, ServeError> {
        match item {
            RequestedItem::Coded { id, ordinals } => {
                self.serve_coded(me, requester, id, ordinals, now)
            }
            RequestedItem::ContractCode(id) => self.serve_blob(me, requester, id, now),
        }
    }

    /// The parts with `ordinals` of `id`, for a requester entitled as [`Self::entitlement`] says,
    /// where the item is for a validator of its block's epoch or the next. An entitled requester
    /// is charged for the parts it gets, until a request would take it past its cap for the item;
    /// that request is counted and draws on the demoted budget, then on the unverified one. A
    /// request on the background lane is served while a budget it draws on is not in debt, and
    /// charged to that budget the larger of the bytes it gets and the item's encoded length. A
    /// witness counts as stored only with the contract accesses of its chunk.
    fn serve_coded(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        coded_id: &CodedId,
        ordinals: &NonEmptyOrdinals,
        now: Instant,
    ) -> Result<ServeOutcome, ServeError> {
        let chunk = self.serving_chunk(me, coded_id.producing_chunk(), coded_id.shard_ids())?;
        let requested = PartsInRange::coded(ordinals, chunk.producers as u64)?;
        let height = chunk.header.height();
        let kind = coded_id.kind();
        // TODO(spice-data-distribution): serve a validator that is not a recipient of the item on
        // `Background`, once `Priority` work runs ahead of it.
        let entitlement =
            self.entitlement(requester, coded_id, &chunk.header, |server, account| {
                server.validates_block_epochs(&chunk.header, account)
            })?;
        let lane = match entitlement {
            Entitlement::Priority { account, final_head } => {
                match self.served_bytes.over_cap(height, coded_id, account, requested) {
                    None => Some(Lane::Priority { account, final_head }),
                    Some(cost) => {
                        tracing::debug!(target: "spice_data_distribution", id = ?coded_id, ?requester, cost, "request over the serve cap");
                        metrics::SPICE_DATA_SERVE_OVER_CAP_REQUESTED_BYTES
                            .with_label_values(&[kind])
                            .inc_by(cost);
                        self.background.admit(Budget::Demoted, kind, now).map(Lane::Background)
                    }
                }
            }
            Entitlement::Background(budget) => {
                self.background.admit(budget, kind, now).map(Lane::Background)
            }
        };
        let Some(lane) = lane else {
            return Ok(ServeOutcome::Refused);
        };
        let Some(data) = self.policies.stored_data(coded_id) else {
            return Ok(ServeOutcome::NotStored);
        };
        let item = match coded_id {
            CodedId::ReceiptProof(id) => ServedCodedItem::ReceiptProof(id.clone()),
            CodedId::Witness(chunk) => {
                let Some(accesses) = self.policies.stored_accesses(chunk) else {
                    return Ok(ServeOutcome::NotStored);
                };
                ServedCodedItem::Witness { chunk: chunk.clone(), accesses }
            }
        };
        let EncodedData { commitment, parts } =
            encode(&self.encoders.entry(chunk.producers), coded_id, &data)?;
        let part_length = parts.first().expect("the producer set is not empty").part.len() as u64;
        let parts: Vec<_> =
            parts.into_iter().filter(|part| ordinals.as_set().contains(&part.part_ord)).collect();
        match lane {
            Lane::Priority { account, final_head } => {
                self.served_bytes.charge(
                    height,
                    coded_id,
                    account,
                    requested,
                    part_length,
                    final_head.lowest_priority_height(),
                );
            }
            Lane::Background(admission) => {
                // Every answer costs a full encode, so it is charged at least the encoded length.
                admission.charge((parts.len() as u64 * part_length).max(commitment.encoded_length));
            }
        }
        Ok(ServeOutcome::Served(ServedData::Coded { item, commitment, parts }))
    }

    /// The contract code `id` names, for a requester entitled as [`Self::entitlement`] says, where
    /// the code is for a recipient of the claimed chunk. An entitled requester is charged for each
    /// copy it gets, until a request would take it past its cap for the code; that request is
    /// counted and draws on the demoted budget, then on the unverified one. A request on the
    /// background lane is served while a budget it draws on is not in debt, and charged the
    /// code's length.
    fn serve_blob(
        &mut self,
        me: &AccountId,
        requester: &Requester,
        id: &ContractCodeId,
        now: Instant,
    ) -> Result<ServeOutcome, ServeError> {
        let chunk = self.serving_chunk(me, &id.chunk, iter::once(id.chunk.shard_id))?;
        let entitlement = self.entitlement(requester, id, &chunk.header, |server, account| {
            server.policies.is_code_recipient(&chunk.header, id.chunk.shard_id, account)
        })?;
        let lane = match entitlement {
            Entitlement::Priority { account, final_head } => {
                match self.served_code.over_cap(&id.code_hash, account, &final_head) {
                    None => Some(Lane::Priority { account, final_head }),
                    Some(length) => {
                        tracing::debug!(target: "spice_data_distribution", ?id, ?requester, length, "request over the serve cap");
                        metrics::SPICE_DATA_SERVE_OVER_CAP_REQUESTED_BYTES
                            .with_label_values(&[CODE_KIND])
                            .inc_by(length);
                        self.background.admit(Budget::Demoted, CODE_KIND, now).map(Lane::Background)
                    }
                }
            }
            Entitlement::Background(budget) => {
                self.background.admit(budget, CODE_KIND, now).map(Lane::Background)
            }
        };
        let Some(lane) = lane else {
            return Ok(ServeOutcome::Refused);
        };
        let Some(bytes) = self.policies.stored_code(&id.chunk, chunk.shard_uid, &id.code_hash)?
        else {
            return Ok(ServeOutcome::NotStored);
        };
        let length = bytes.len() as u64;
        match lane {
            Lane::Priority { account, final_head } => {
                self.served_code.charge(&id.code_hash, account, length, &final_head)
            }
            Lane::Background(admission) => admission.charge(length),
        }
        Ok(ServeOutcome::Served(ServedData::Code { id: id.clone(), bytes }))
    }

    /// Where `requester`'s request for item `id` of `header`'s block starts. A verified requester
    /// starts on `Priority` if the block is of the final head's epoch window, `is_for` says the
    /// item is for it, and the block is at or above the final head's lowest `Priority` height,
    /// [`PRIORITY_HEIGHTS_BELOW_CUTOFF`] heights below the lowest uncertified height. Below that
    /// height it draws on the demoted budget first. Every other request draws on the unverified
    /// budget.
    fn entitlement<'a>(
        &mut self,
        requester: &'a Requester,
        id: &dyn std::fmt::Debug,
        header: &BlockHeader,
        is_for: impl FnOnce(&Self, &AccountId) -> Result<bool, Error>,
    ) -> Result<Entitlement<'a>, Error> {
        let Requester::Verified(account) = requester else {
            return Ok(Entitlement::Background(Budget::Unverified));
        };
        let final_head = self.final_heads.read(&self.chain_store)?;
        if !final_head.in_epoch_window(header) || !is_for(self, account)? {
            return Ok(Entitlement::Background(Budget::Unverified));
        }
        if header.height() < final_head.lowest_priority_height() {
            tracing::debug!(target: "spice_data_distribution", ?id, ?requester, height = header.height(), "request below the lowest priority height");
            return Ok(Entitlement::Background(Budget::Demoted));
        }
        Ok(Entitlement::Priority { account, final_head })
    }

    /// Whether `account` is a validator of `header`'s epoch or of the next one. The next epoch
    /// counts only once its data is stored.
    fn validates_block_epochs(
        &self,
        header: &BlockHeader,
        account: &AccountId,
    ) -> Result<bool, Error> {
        for epoch_id in [header.epoch_id(), header.next_epoch_id()] {
            match self.epoch_manager.get_epoch_info(epoch_id) {
                Ok(epoch_info) if epoch_info.account_is_validator(account) => return Ok(true),
                Ok(_) | Err(EpochError::EpochOutOfBounds(_)) => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(false)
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
}

/// The chunk that produces a requested item, as one of its producers sees it.
struct ServingChunk {
    header: Arc<BlockHeader>,
    /// The number of the chunk's producers, one per part of coded data.
    producers: usize,
    /// The chunk's shard in its epoch's layout.
    shard_uid: ShardUId,
}
