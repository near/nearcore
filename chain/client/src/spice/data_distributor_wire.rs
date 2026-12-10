//! The boundary between the wire and the data manager: checks the signatures of SPICE data
//! messages and converts between wire types and the data manager's types.

use crate::spice::data_manager::{
    ContractAccesses, DataId, MAX_MERKLE_PROOF_ITEMS, MAX_REQUESTED_DATA_IDS, MAX_REQUESTED_PARTS,
    MAX_REQUESTED_WITNESSES, ReceiptProofId, ReceivedData, RequestedItem, Requester,
    max_encoded_length,
};
use near_chain::Error;
use near_crypto::PublicKey;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{
    SpiceDataIdentifier, SpicePartialData, SpiceVerifiedPartialData,
};
use near_primitives::stateless_validation::contract_distribution::{
    MAX_CONTRACTS_PER_REQUEST, SpiceChunkContractAccesses,
};
use near_primitives::types::{AccountId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use strum::IntoStaticStr;

/// A payload whose sender signed it with one of its validator keys.
/// Constructed only by [`WireVerifier`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Authenticated<T> {
    sender: AccountId,
    payload: T,
}

impl<T> Authenticated<T> {
    pub(crate) fn sender(&self) -> &AccountId {
        &self.sender
    }

    pub(crate) fn payload(&self) -> &T {
        &self.payload
    }

    pub(crate) fn into_parts(self) -> (AccountId, T) {
        (self.sender, self.payload)
    }
}

/// Why a message was dropped before reaching the data manager. None of these blames its
/// sender.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, IntoStaticStr, thiserror::Error)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum Rejected {
    #[error("message size outside its kind's bounds")]
    SizeOutOfBounds,
    #[error("request without entries")]
    NoEntries,
    #[error("request with too many entries")]
    TooManyEntries,
    #[error("request with too many witness entries")]
    TooManyWitnesses,
    #[error("request entry without ordinals")]
    EntryWithoutOrdinals,
    #[error("request with too many ordinals")]
    TooManyOrdinals,
    #[error("epoch data of the message's block is not stored")]
    UnknownEpoch,
    #[error("sender has no validator key in the epochs the message is checked against")]
    UnknownSender,
    #[error("no key of the sender verifies the signature")]
    InvalidSignature,
}

impl Rejected {
    pub(crate) fn as_str(self) -> &'static str {
        self.into()
    }
}

/// Why a message was not handed on: rejected, or a read on this node failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WireError {
    #[error("rejected: {0}")]
    Rejected(#[from] Rejected),
    #[error("chain read failed: {0}")]
    Chain(#[from] Error),
}

/// A data request within what every server accepts: it has items, at most
/// [`MAX_REQUESTED_DATA_IDS`] and at most [`MAX_REQUESTED_WITNESSES`] of them witnesses, each
/// asks for at least one ordinal, and at most [`MAX_REQUESTED_PARTS`] in total. Constructed only
/// by [`WireVerifier`].
#[derive(Debug)]
pub(crate) struct CheckedDataRequest {
    requester: Requester,
    items: Vec<RequestedItem>,
}

impl CheckedDataRequest {
    pub(crate) fn into_parts(self) -> (Requester, Vec<RequestedItem>) {
        (self.requester, self.items)
    }
}

/// Checks SPICE data messages against their senders' validator keys. Partial data and contract
/// accesses are checked against the keys of their block's epoch and the next, or of the header
/// head's when the block is not stored. Requests name items of several blocks, so they are
/// checked against the keys of the chain head's epoch and the next.
pub(crate) struct WireVerifier {
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
}

impl WireVerifier {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
    ) -> Self {
        Self { chain_store, epoch_manager }
    }

    /// The keys `account_id` has as a validator of `block_hash`'s epoch or the next, or of the
    /// header head's if the block is not stored. Epoch data that is not stored, as during epoch
    /// sync, is [`Rejected::UnknownEpoch`].
    fn block_keys(
        &self,
        block_hash: &CryptoHash,
        account_id: &AccountId,
    ) -> Result<Vec<PublicKey>, WireError> {
        let epochs = match self.chain_store.get_block_header_if_exists(block_hash) {
            Some(header) => [*header.epoch_id(), *header.next_epoch_id()],
            None => {
                let header_head = self.chain_store.header_head()?;
                [header_head.epoch_id, header_head.next_epoch_id]
            }
        };
        match self.epoch_manager.get_validator_keys_in_epochs(&epochs, account_id) {
            Ok(keys) => Ok(keys),
            Err(EpochError::EpochOutOfBounds(_)) => Err(Rejected::UnknownEpoch.into()),
            Err(err) => Err(Error::from(err).into()),
        }
    }

    /// The keys `account_id` has as a validator of the chain head's epoch or the next.
    fn head_keys(&self, account_id: &AccountId) -> Result<Vec<PublicKey>, Error> {
        let head = self.chain_store.head()?;
        Ok(self
            .epoch_manager
            .get_validator_keys_in_epochs(&[head.epoch_id, head.next_epoch_id], account_id)?)
    }

    /// The data of `data`, if it is within its kind's size bounds and signed by its sender. The
    /// size bounds are checked before any hashing.
    pub(crate) fn verify_partial_data(
        &self,
        data: SpicePartialData,
    ) -> Result<Authenticated<ReceivedData>, WireError> {
        if !within_size_bounds(&data) {
            return Err(Rejected::SizeOutOfBounds.into());
        }
        let keys = self.block_keys(data.id().block_hash(), data.sender())?;
        if keys.is_empty() {
            return Err(Rejected::UnknownSender.into());
        }
        let SpiceVerifiedPartialData { id, commitment, parts, sender } =
            data.into_verified(&keys).ok_or(Rejected::InvalidSignature)?;
        Ok(Authenticated { sender, payload: ReceivedData { id: data_id(&id), commitment, parts } })
    }

    /// The accesses `accesses` lists, if within the size bound and signed by its sender.
    pub(crate) fn verify_contract_accesses(
        &self,
        accesses: SpiceChunkContractAccesses,
    ) -> Result<Authenticated<ContractAccesses>, WireError> {
        if accesses.contracts().len() > MAX_CONTRACTS_PER_REQUEST {
            return Err(Rejected::SizeOutOfBounds.into());
        }
        let keys = self.block_keys(&accesses.chunk_id().block_hash, accesses.sender())?;
        if keys.is_empty() {
            return Err(Rejected::UnknownSender.into());
        }
        if !keys.iter().any(|key| accesses.verify_signature(key)) {
            return Err(Rejected::InvalidSignature.into());
        }
        Ok(Authenticated {
            sender: accesses.sender().clone(),
            payload: ContractAccesses {
                chunk: accesses.chunk_id().clone(),
                hashes: accesses.contracts().clone(),
            },
        })
    }

    /// `request` if it is within the limits documented on [`CheckedDataRequest`] and, when its
    /// requester has validator keys in the chain head's epoch or the next, signed with one of them for
    /// `me`. The limits are checked before the signature.
    pub(crate) fn check_request(
        &self,
        me: &AccountId,
        request: SpiceDataRequest,
    ) -> Result<CheckedDataRequest, WireError> {
        check_limits(request.wants())?;
        let keys = self.head_keys(request.requester())?;
        let (wants, requester) = if keys.is_empty() {
            let (wants, requester) = request.into_unverified();
            (wants, Requester::Unverified(requester))
        } else {
            let (wants, requester) =
                request.into_verified(me, &keys).ok_or(Rejected::InvalidSignature)?;
            (wants, Requester::Verified(requester))
        };
        let items = wants
            .into_iter()
            .map(|(id, ordinals)| {
                RequestedItem::new(data_id(&id), ordinals)
                    .expect("check_limits rejects entries without ordinals")
            })
            .collect();
        Ok(CheckedDataRequest { requester, items })
    }
}

/// Whether `data` carries what its kind may: at least one part and at most
/// [`MAX_REQUESTED_PARTS`], proofs no taller than [`MAX_MERKLE_PROOF_ITEMS`], and an encoded
/// length within the kind's cap.
fn within_size_bounds(data: &SpicePartialData) -> bool {
    let parts = data.parts();
    !parts.is_empty()
        && parts.len() <= MAX_REQUESTED_PARTS
        && parts.iter().all(|part| part.merkle_proof.len() <= MAX_MERKLE_PROOF_ITEMS)
        && data.commitment().encoded_length <= max_encoded_length(&data_id(data.id()))
}

/// Whether `wants` is within the limits documented on [`CheckedDataRequest`].
fn check_limits(wants: &BTreeMap<SpiceDataIdentifier, BTreeSet<u64>>) -> Result<(), Rejected> {
    if wants.is_empty() {
        return Err(Rejected::NoEntries);
    }
    if wants.len() > MAX_REQUESTED_DATA_IDS {
        return Err(Rejected::TooManyEntries);
    }
    let witnesses =
        wants.keys().filter(|id| matches!(id, SpiceDataIdentifier::Witness { .. })).count();
    if witnesses > MAX_REQUESTED_WITNESSES {
        return Err(Rejected::TooManyWitnesses);
    }
    if wants.values().any(BTreeSet::is_empty) {
        return Err(Rejected::EntryWithoutOrdinals);
    }
    if wants.values().map(BTreeSet::len).sum::<usize>() > MAX_REQUESTED_PARTS {
        return Err(Rejected::TooManyOrdinals);
    }
    Ok(())
}

pub(crate) fn wire_id(id: &DataId) -> SpiceDataIdentifier {
    match id {
        DataId::ReceiptProof(id) => SpiceDataIdentifier::ReceiptProof {
            block_hash: id.source.block_hash,
            from_shard_id: id.source.shard_id,
            to_shard_id: id.to_shard,
        },
        DataId::Witness(chunk_id) => SpiceDataIdentifier::Witness {
            block_hash: chunk_id.block_hash,
            shard_id: chunk_id.shard_id,
        },
    }
}

pub(crate) fn data_id(id: &SpiceDataIdentifier) -> DataId {
    match id {
        SpiceDataIdentifier::ReceiptProof { block_hash, from_shard_id, to_shard_id } => {
            DataId::ReceiptProof(ReceiptProofId::new(*block_hash, *from_shard_id, *to_shard_id))
        }
        SpiceDataIdentifier::Witness { block_hash, shard_id } => {
            DataId::Witness(SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id })
        }
    }
}
