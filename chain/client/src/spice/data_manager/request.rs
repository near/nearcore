use super::RequestedId;
use near_primitives::types::AccountId;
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
    /// next.
    Verified(AccountId),
    /// Named by the request, with no validator key of the chain head's epoch or the next to check
    /// it.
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
pub(crate) struct RequestedItem {
    id: RequestedId,
    /// Never empty.
    ordinals: BTreeSet<u64>,
}

impl RequestedItem {
    /// The item asking for `ordinals` of `id`, or `None` if `ordinals` is empty.
    pub(crate) fn new(id: RequestedId, ordinals: BTreeSet<u64>) -> Option<Self> {
        if ordinals.is_empty() {
            return None;
        }
        Some(Self { id, ordinals })
    }

    pub(crate) fn id(&self) -> &RequestedId {
        &self.id
    }

    pub(crate) fn ordinals(&self) -> &BTreeSet<u64> {
        &self.ordinals
    }

    /// The requested ordinals, checked against an item with `producers` parts.
    pub(crate) fn parts_in_range(&self, producers: u64) -> Result<PartsInRange, RequesterFault> {
        if self.ordinals.last().is_some_and(|highest| *highest >= producers) {
            return Err(RequesterFault::OrdinalOutsideProducerSet);
        }
        Ok(PartsInRange { parts: self.ordinals.len() as u64, producers })
    }
}

/// The number of distinct ordinals a request asks for, each inside the producer set.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PartsInRange {
    parts: u64,
    producers: u64,
}

impl PartsInRange {
    pub(crate) fn parts(&self) -> u64 {
        self.parts
    }

    pub(crate) fn producers(&self) -> u64 {
        self.producers
    }
}
