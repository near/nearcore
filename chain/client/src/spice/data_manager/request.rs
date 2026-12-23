use super::{CodedId, ContractCodeId};
use near_primitives::types::{AccountId, SpiceChunkId};
use std::collections::BTreeSet;
use strum::IntoStaticStr;

/// What one item of a request got wrong, found on serving it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, IntoStaticStr, thiserror::Error)]
#[strum(serialize_all = "snake_case")]
pub enum RequesterFault {
    #[error("ordinal outside the producer set")]
    OrdinalOutsideProducerSet,
    #[error("shard id outside the shard layout")]
    UnknownShard,
    #[error("asked a node that does not produce the data")]
    NotAProducer,
}

impl RequesterFault {
    pub fn as_str(self) -> &'static str {
        self.into()
    }
}

/// The account a data request's parts go to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Requester {
    /// Signed the request for this node with its validator key of the chain head's epoch or the
    /// next; with none there, with its key of the epoch of a block an item claims, or the next.
    /// Says nothing of the epochs of the other items of the request.
    Verified(AccountId),
    /// Named by the request, with no validator key of those epochs to check it.
    Unverified(AccountId),
}

impl Requester {
    pub(crate) fn account_id(&self) -> &AccountId {
        match self {
            Self::Verified(account_id) | Self::Unverified(account_id) => account_id,
        }
    }
}

/// One item of a checked data request.
#[derive(Debug)]
pub(crate) enum RequestedItem {
    /// The parts of `id` with `ordinals`.
    Coded { id: CodedId, ordinals: NonEmptyOrdinals },
    /// The contract code `id` names.
    ContractCode(ContractCodeId),
}

impl RequestedItem {
    /// The chunk whose producers serve the item: the coded data's producing chunk, or the chunk a
    /// contract code request claims.
    pub(crate) fn producing_chunk(&self) -> &SpiceChunkId {
        match self {
            Self::Coded { id, .. } => id.producing_chunk(),
            Self::ContractCode(id) => &id.chunk,
        }
    }
}

/// The part ordinals a request asks for of one item: at least one.
#[derive(Debug)]
pub(crate) struct NonEmptyOrdinals(BTreeSet<u64>);

impl NonEmptyOrdinals {
    /// `ordinals`, or `None` if it is empty.
    pub(crate) fn new(ordinals: BTreeSet<u64>) -> Option<Self> {
        if ordinals.is_empty() {
            return None;
        }
        Some(Self(ordinals))
    }

    pub(crate) fn as_set(&self) -> &BTreeSet<u64> {
        &self.0
    }
}

/// The number of distinct ordinals a request asks for, each inside the producer set.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PartsInRange {
    parts: u64,
    producers: u64,
}

impl PartsInRange {
    /// The parts with `ordinals` of an item encoded into `producers` parts.
    pub(crate) fn coded(
        ordinals: &NonEmptyOrdinals,
        producers: u64,
    ) -> Result<Self, RequesterFault> {
        let ordinals = ordinals.as_set();
        if ordinals.last().is_some_and(|highest| *highest >= producers) {
            return Err(RequesterFault::OrdinalOutsideProducerSet);
        }
        Ok(Self { parts: ordinals.len() as u64, producers })
    }

    pub(crate) fn parts(&self) -> u64 {
        self.parts
    }

    pub(crate) fn producers(&self) -> u64 {
        self.producers
    }
}
