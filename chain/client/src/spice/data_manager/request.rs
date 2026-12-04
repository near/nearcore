use super::{
    DataId, MAX_REQUESTED_CODES, MAX_REQUESTED_DATA_IDS, MAX_REQUESTED_PARTS,
    MAX_REQUESTED_WITNESSES,
};
use near_chain::Error;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::SpiceDataIdentifier;
use near_primitives::types::{AccountId, ShardId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use strum::IntoStaticStr;

/// Why an inbound data request was rejected. Each is attributable to the requester.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, IntoStaticStr, thiserror::Error)]
#[strum(serialize_all = "snake_case")]
pub enum RequesterFault {
    #[error("no entries")]
    NoEntries,
    #[error("too many entries")]
    TooManyEntries,
    #[error("too many witness entries")]
    TooManyWitnesses,
    #[error("too many contract code entries")]
    TooManyCodes,
    #[error("entry without ordinals")]
    EntryWithoutOrdinals,
    #[error("too many ordinals")]
    TooManyOrdinals,
    #[error("ordinal outside the producer set")]
    OrdinalOutsideProducerSet,
    #[error("contract code entry asks for an ordinal set other than {{0}}")]
    BlobOrdinalNotZero,
    #[error("shard id outside the shard layout")]
    UnknownShard,
    #[error("asked a node that does not produce the data")]
    NotAProducer,
    #[error("not signed by the requester for this node")]
    InvalidSignature,
}

impl RequesterFault {
    pub fn as_str(self) -> &'static str {
        self.into()
    }
}

/// A data request within what every server accepts: it has items, at most
/// [`MAX_REQUESTED_DATA_IDS`], at most [`MAX_REQUESTED_WITNESSES`] of them witnesses and at most
/// [`MAX_REQUESTED_CODES`] contract code, each asks for at least one ordinal, and at most
/// [`MAX_REQUESTED_PARTS`] in total.
#[derive(Debug)]
pub(crate) struct CheckedDataRequest {
    requester: Requester,
    items: Vec<RequestedItem>,
}

/// The account a data request's parts go to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Requester {
    /// Signed the request for this node with its key in the head epoch or the next.
    Verified(AccountId),
    /// Named by the request, with no validator key in the head epoch or the next to check it.
    Unverified(AccountId),
}

impl Requester {
    pub(crate) fn account_id(&self) -> &AccountId {
        match self {
            Self::Verified(account_id) | Self::Unverified(account_id) => account_id,
        }
    }
}

/// One item of a [`CheckedDataRequest`].
#[derive(Debug)]
pub(crate) struct RequestedItem {
    wire_id: SpiceDataIdentifier,
    id: DataId,
    /// Never empty.
    ordinals: BTreeSet<u64>,
}

impl CheckedDataRequest {
    #[cfg(test)]
    pub(super) fn new(
        wants: BTreeMap<SpiceDataIdentifier, BTreeSet<u64>>,
        requester: Requester,
    ) -> Result<Self, RequesterFault> {
        check_limits(&wants)?;
        Ok(Self::within_limits(wants, requester))
    }

    /// `wants` must have passed [`check_limits`].
    fn within_limits(
        wants: BTreeMap<SpiceDataIdentifier, BTreeSet<u64>>,
        requester: Requester,
    ) -> Self {
        let items = wants
            .into_iter()
            .map(|(wire_id, ordinals)| RequestedItem {
                id: DataId::from(&wire_id),
                wire_id,
                ordinals,
            })
            .collect();
        Self { requester, items }
    }

    pub(crate) fn into_parts(self) -> (Requester, Vec<RequestedItem>) {
        (self.requester, self.items)
    }
}

/// Whether `wants` is within the limits documented on [`CheckedDataRequest`].
fn check_limits(
    wants: &BTreeMap<SpiceDataIdentifier, BTreeSet<u64>>,
) -> Result<(), RequesterFault> {
    if wants.is_empty() {
        return Err(RequesterFault::NoEntries);
    }
    if wants.len() > MAX_REQUESTED_DATA_IDS {
        return Err(RequesterFault::TooManyEntries);
    }
    let witnesses =
        wants.keys().filter(|id| matches!(id, SpiceDataIdentifier::Witness { .. })).count();
    if witnesses > MAX_REQUESTED_WITNESSES {
        return Err(RequesterFault::TooManyWitnesses);
    }
    let codes =
        wants.keys().filter(|id| matches!(id, SpiceDataIdentifier::ContractCode { .. })).count();
    if codes > MAX_REQUESTED_CODES {
        return Err(RequesterFault::TooManyCodes);
    }
    if wants.values().any(BTreeSet::is_empty) {
        return Err(RequesterFault::EntryWithoutOrdinals);
    }
    if wants.values().map(BTreeSet::len).sum::<usize>() > MAX_REQUESTED_PARTS {
        return Err(RequesterFault::TooManyOrdinals);
    }
    Ok(())
}

impl RequestedItem {
    pub(crate) fn id(&self) -> &DataId {
        &self.id
    }

    /// The id the request named, which the answer carries.
    pub(crate) fn wire_id(&self) -> &SpiceDataIdentifier {
        &self.wire_id
    }

    pub(crate) fn ordinals(&self) -> &BTreeSet<u64> {
        &self.ordinals
    }

    /// The chunk whose producers serve the item: the witness's chunk, the receipt proof's source
    /// chunk, or the chunk a contract code request claims.
    pub(crate) fn producing_chunk(&self) -> SpiceChunkId {
        let (block_hash, shard_id) = match &self.wire_id {
            SpiceDataIdentifier::ReceiptProof { block_hash, from_shard_id, .. } => {
                (*block_hash, *from_shard_id)
            }
            SpiceDataIdentifier::Witness { block_hash, shard_id }
            | SpiceDataIdentifier::ContractCode { block_hash, shard_id, .. } => {
                (*block_hash, *shard_id)
            }
        };
        SpiceChunkId { block_hash, shard_id }
    }

    /// The shards the request names.
    pub(crate) fn shard_ids(&self) -> Vec<ShardId> {
        match &self.wire_id {
            SpiceDataIdentifier::ReceiptProof { from_shard_id, to_shard_id, .. } => {
                vec![*from_shard_id, *to_shard_id]
            }
            SpiceDataIdentifier::Witness { shard_id, .. }
            | SpiceDataIdentifier::ContractCode { shard_id, .. } => vec![*shard_id],
        }
    }

    /// The requested ordinals, checked against an item with `producers` parts. Contract code is
    /// one whole blob, ordinal 0.
    pub(crate) fn parts_in_range(&self, producers: u64) -> Result<PartsInRange, RequesterFault> {
        if matches!(self.id, DataId::ContractCode(_)) {
            if self.ordinals != BTreeSet::from([0]) {
                return Err(RequesterFault::BlobOrdinalNotZero);
            }
            return Ok(PartsInRange { parts: 1, codeword_parts: 1 });
        }
        if self.ordinals.last().is_some_and(|highest| *highest >= producers) {
            return Err(RequesterFault::OrdinalOutsideProducerSet);
        }
        Ok(PartsInRange { parts: self.ordinals.len() as u64, codeword_parts: producers })
    }
}

/// The number of distinct parts a request asks for, each inside the item's codeword.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PartsInRange {
    parts: u64,
    codeword_parts: u64,
}

impl PartsInRange {
    pub(crate) fn parts(&self) -> u64 {
        self.parts
    }

    /// The parts the item is encoded into: one per producer, or 1 for a blob.
    pub(crate) fn codeword_parts(&self) -> u64 {
        self.codeword_parts
    }
}

/// Why an inbound data request was not accepted: a requester fault, or a read on this node failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CheckRequestError {
    #[error("requester fault: {0}")]
    Requester(#[from] RequesterFault),
    #[error("chain read failed: {0}")]
    Chain(#[from] Error),
}

/// Admits inbound data requests: authenticates the requester and checks the request's limits.
pub(crate) struct DataRequestChecker {
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
}

impl DataRequestChecker {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
    ) -> Self {
        Self { chain_store, epoch_manager }
    }

    /// `request` if it is well formed and, when its requester has validator keys in the head
    /// epoch or the next, signed with one of them for `me`.
    pub(crate) fn check(
        &self,
        me: &AccountId,
        request: SpiceDataRequest,
    ) -> Result<CheckedDataRequest, CheckRequestError> {
        check_limits(request.wants())?;
        let head = self.chain_store.head()?;
        let keys = self
            .epoch_manager
            .get_validator_keys_in_epochs(&[head.epoch_id, head.next_epoch_id], request.requester())
            .map_err(Error::from)?;
        let (wants, requester) = if keys.is_empty() {
            let (wants, requester) = request.into_unverified();
            (wants, Requester::Unverified(requester))
        } else {
            let (wants, requester) =
                request.into_verified(me, &keys).ok_or(RequesterFault::InvalidSignature)?;
            (wants, Requester::Verified(requester))
        };
        Ok(CheckedDataRequest::within_limits(wants, requester))
    }
}
