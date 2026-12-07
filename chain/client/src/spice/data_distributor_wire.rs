//! The boundary between the wire and the data manager: checks the signatures of SPICE data
//! messages and converts between wire types and the data manager's types.

use crate::spice::data_manager::{
    CodedId, ContractAccesses, MAX_MERKLE_PROOF_ITEMS, MAX_REQUESTED_CODES, MAX_REQUESTED_DATA_IDS,
    MAX_REQUESTED_PARTS, MAX_REQUESTED_WITNESSES, ReceiptProofId, ReceivedData, RequestedId,
    RequestedItem, Requester, SenderFault, ServedBody, max_encoded_length,
};
use near_chain::Error;
use near_crypto::PublicKey;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{
    SpiceDataBody, SpiceDataIdentifier, SpicePartialData, SpiceVerifiedBlob,
    SpiceVerifiedCodedData, SpiceVerifiedPartialData, VerifyPartialDataError,
};
use near_primitives::stateless_validation::contract_distribution::{
    MAX_CONTRACTS_PER_REQUEST, SpiceChunkContractAccesses,
};
use near_primitives::types::{AccountId, EpochId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use strum::IntoStaticStr;

/// A payload whose sender signed it with a key of the chain head's epoch or the next.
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
    #[error("request with too many contract code entries")]
    TooManyCodes,
    #[error("request entry without ordinals")]
    EntryWithoutOrdinals,
    #[error("request with too many ordinals")]
    TooManyOrdinals,
    #[error("sender has no key in the chain head's epoch or the next")]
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

/// Why partial data was not handed on: rejected, a fault of its authenticated sender, or a read
/// on this node failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PartialDataError {
    #[error("rejected: {0}")]
    Rejected(#[from] Rejected),
    #[error("sender fault: {0}")]
    SenderFault(#[from] SenderFault),
    #[error("chain read failed: {0}")]
    Chain(#[from] Error),
}

impl From<VerifyPartialDataError> for PartialDataError {
    fn from(err: VerifyPartialDataError) -> Self {
        match err {
            VerifyPartialDataError::InvalidSignature => Rejected::InvalidSignature.into(),
            VerifyPartialDataError::KindMismatch => SenderFault::KindMismatch.into(),
        }
    }
}

/// A data request within what every server accepts: it has items, at most
/// [`MAX_REQUESTED_DATA_IDS`], at most [`MAX_REQUESTED_WITNESSES`] of them witnesses and at most
/// [`MAX_REQUESTED_CODES`] contract code, each asks for at least one ordinal, and at most
/// [`MAX_REQUESTED_PARTS`] in total. Constructed only by [`WireVerifier`].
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

/// Checks SPICE data messages against the keys of the chain head's epoch and the next.
pub(crate) struct WireVerifier {
    chain_store: ChainStoreAdapter,
    epoch_manager: Arc<dyn EpochManagerAdapter>,
    /// The chain head's epoch and the next, as last read. `None` until a read succeeds.
    head_epochs: Option<[EpochId; 2]>,
}

impl WireVerifier {
    pub(crate) fn new(
        chain_store: ChainStoreAdapter,
        epoch_manager: Arc<dyn EpochManagerAdapter>,
    ) -> Self {
        let head_epochs = read_head_epochs(&chain_store).ok();
        Self { chain_store, epoch_manager, head_epochs }
    }

    /// Re-reads the chain head's epochs. Called once per processed block.
    pub(crate) fn refresh_head_epochs(&mut self) -> Result<(), Error> {
        self.head_epochs = Some(read_head_epochs(&self.chain_store)?);
        Ok(())
    }

    /// The keys `account_id` has as a validator of the chain head's epoch or the next.
    fn head_keys(&self, account_id: &AccountId) -> Result<Vec<PublicKey>, Error> {
        let head_epochs = match self.head_epochs {
            Some(head_epochs) => head_epochs,
            None => read_head_epochs(&self.chain_store)?,
        };
        Ok(self.epoch_manager.get_validator_keys_in_epochs(&head_epochs, account_id)?)
    }

    /// The data of `data`, if it is within its kind's size bounds, signed by its sender and has
    /// the body its id's kind carries. The size bounds are checked before any hashing.
    pub(crate) fn verify_partial_data(
        &self,
        data: SpicePartialData,
    ) -> Result<Authenticated<ReceivedData>, PartialDataError> {
        if !within_size_bounds(&data) {
            return Err(Rejected::SizeOutOfBounds.into());
        }
        let keys = self.head_keys(data.sender())?;
        if keys.is_empty() {
            return Err(Rejected::UnknownSender.into());
        }
        let verified = data.into_verified(&keys)?;
        Ok(match verified {
            SpiceVerifiedPartialData::Coded(SpiceVerifiedCodedData {
                id,
                commitment,
                parts,
                sender,
            }) => {
                let RequestedId::Coded(id) = requested_id(&id) else {
                    unreachable!("a coded body verifies only with a coded id");
                };
                Authenticated { sender, payload: ReceivedData::Coded { id, commitment, parts } }
            }
            SpiceVerifiedPartialData::Blob(SpiceVerifiedBlob {
                chunk,
                code_hash,
                blob,
                sender,
            }) => Authenticated { sender, payload: ReceivedData::Blob { code_hash, chunk, blob } },
        })
    }

    /// The accesses `accesses` lists, if within the size bound and signed by its sender.
    pub(crate) fn verify_contract_accesses(
        &self,
        accesses: SpiceChunkContractAccesses,
    ) -> Result<Authenticated<ContractAccesses>, WireError> {
        if accesses.contracts().len() > MAX_CONTRACTS_PER_REQUEST {
            return Err(Rejected::SizeOutOfBounds.into());
        }
        let keys = self.head_keys(accesses.sender())?;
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
    /// requester has keys in the chain head's epoch or the next, signed with one of them for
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
            .map(|(id, ordinals)| RequestedItem::new(requested_id(&id), ordinals))
            .collect();
        Ok(CheckedDataRequest { requester, items })
    }
}

/// Whether `data` carries what its kind may: at least one part and at most
/// [`MAX_REQUESTED_PARTS`], proofs no taller than [`MAX_MERKLE_PROOF_ITEMS`], and an encoded
/// length or blob within the kind's cap.
fn within_size_bounds(data: &SpicePartialData) -> bool {
    let max_length = max_encoded_length(&requested_id(data.id()).data_id());
    match data.body() {
        SpiceDataBody::Coded { commitment, parts } => {
            !parts.is_empty()
                && parts.len() <= MAX_REQUESTED_PARTS
                && parts.iter().all(|part| part.merkle_proof.len() <= MAX_MERKLE_PROOF_ITEMS)
                && commitment.encoded_length <= max_length
        }
        SpiceDataBody::Blob { bytes } => bytes.len() as u64 <= max_length,
    }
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
    let codes =
        wants.keys().filter(|id| matches!(id, SpiceDataIdentifier::ContractCode { .. })).count();
    if codes > MAX_REQUESTED_CODES {
        return Err(Rejected::TooManyCodes);
    }
    if wants.values().any(BTreeSet::is_empty) {
        return Err(Rejected::EntryWithoutOrdinals);
    }
    if wants.values().map(BTreeSet::len).sum::<usize>() > MAX_REQUESTED_PARTS {
        return Err(Rejected::TooManyOrdinals);
    }
    Ok(())
}

pub(crate) fn wire_id(id: &RequestedId) -> SpiceDataIdentifier {
    match id {
        RequestedId::Coded(CodedId::ReceiptProof(id)) => SpiceDataIdentifier::ReceiptProof {
            block_hash: id.source.block_hash,
            from_shard_id: id.source.shard_id,
            to_shard_id: id.to_shard,
        },
        RequestedId::Coded(CodedId::Witness(chunk_id)) => SpiceDataIdentifier::Witness {
            block_hash: chunk_id.block_hash,
            shard_id: chunk_id.shard_id,
        },
        RequestedId::ContractCode { code_hash, chunk } => SpiceDataIdentifier::ContractCode {
            block_hash: chunk.block_hash,
            shard_id: chunk.shard_id,
            code_hash: code_hash.clone(),
        },
    }
}

pub(crate) fn requested_id(id: &SpiceDataIdentifier) -> RequestedId {
    match id {
        SpiceDataIdentifier::ReceiptProof { block_hash, from_shard_id, to_shard_id } => {
            RequestedId::Coded(CodedId::ReceiptProof(ReceiptProofId::new(
                *block_hash,
                *from_shard_id,
                *to_shard_id,
            )))
        }
        SpiceDataIdentifier::Witness { block_hash, shard_id } => {
            RequestedId::Coded(CodedId::Witness(SpiceChunkId {
                block_hash: *block_hash,
                shard_id: *shard_id,
            }))
        }
        SpiceDataIdentifier::ContractCode { block_hash, shard_id, code_hash } => {
            RequestedId::ContractCode {
                code_hash: code_hash.clone(),
                chunk: SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id },
            }
        }
    }
}

pub(crate) fn wire_body(body: ServedBody) -> SpiceDataBody {
    match body {
        ServedBody::Coded { commitment, parts } => SpiceDataBody::Coded { commitment, parts },
        ServedBody::Blob { bytes } => SpiceDataBody::Blob { bytes },
    }
}

/// The wire id of a witness or receipt proof.
#[cfg(test)]
pub(crate) fn coded_wire_id(id: &crate::spice::data_manager::DataId) -> SpiceDataIdentifier {
    use crate::spice::data_manager::DataId;
    let DataId::Coded(id) = id else { panic!("contract code has no wire id without a chunk") };
    wire_id(&RequestedId::from(id.clone()))
}

fn read_head_epochs(chain_store: &ChainStoreAdapter) -> Result<[EpochId; 2], Error> {
    let head = chain_store.head()?;
    Ok([head.epoch_id, head.next_epoch_id])
}
