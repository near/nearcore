//! The boundary between the wire and the data manager: checks the signatures of SPICE data
//! messages and converts between wire types and the data manager's types.

use crate::spice::data_manager::{
    CodedId, ContractAccesses, MAX_CODE_LENGTH, MAX_MERKLE_PROOF_ITEMS, MAX_REQUESTED_CODES,
    MAX_REQUESTED_DATA_IDS, MAX_REQUESTED_PARTS, MAX_REQUESTED_WITNESSES, ReceiptProofId,
    ReceivedData, RequestedId, RequestedItem, Requester, SenderFault, max_coded_length,
};
use near_chain::Error;
use near_crypto::PublicKey;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{
    SpiceCodedDataIdentifier, SpiceDataCommitment, SpiceDataContent, SpiceDataIdentifier,
    SpiceDataPart, SpicePartialData, SpiceVerifiedPartialData, VerifyPartialDataError,
};
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, MAX_CONTRACTS_PER_REQUEST, SpiceChunkContractAccesses,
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
    #[error("request with too many contract code entries")]
    TooManyCodes,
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

/// Why partial data was not handed on: rejected, a fault of its authenticated sender, or a read
/// on this node failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PartialDataError {
    #[error("rejected: {0}")]
    Rejected(#[from] Rejected),
    #[error("sender fault: {0}")]
    SenderFault(#[from] SenderFault),
    /// The sender signed contract code that does not hash to the code hash its id names.
    #[error("contract code does not hash to the code hash its id names")]
    CodeHashMismatch(Authenticated<CodeHash>),
    #[error("chain read failed: {0}")]
    Chain(#[from] Error),
}

impl From<WireError> for PartialDataError {
    fn from(err: WireError) -> Self {
        match err {
            WireError::Rejected(rejected) => Self::Rejected(rejected),
            WireError::Chain(err) => Self::Chain(err),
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

    /// The data of `data`, if it is within its kind's size bounds, signed by its sender and, for
    /// contract code, hashes to the code hash its id names. The size bounds are checked before any
    /// hashing.
    pub(crate) fn verify_partial_data(
        &self,
        data: SpicePartialData,
    ) -> Result<Authenticated<ReceivedData>, PartialDataError> {
        if !within_size_bounds(&data) {
            return Err(Rejected::SizeOutOfBounds.into());
        }
        let keys = self.block_keys(data.block_hash(), data.sender())?;
        if keys.is_empty() {
            return Err(Rejected::UnknownSender.into());
        }
        let sender = data.sender().clone();
        let code_hash = match data.content() {
            SpiceDataContent::ContractCode { code_hash, .. } => Some(code_hash.clone()),
            SpiceDataContent::Coded { .. } => None,
        };
        let verified = data.into_verified(&keys).map_err(|err| match err {
            VerifyPartialDataError::InvalidSignature => Rejected::InvalidSignature.into(),
            VerifyPartialDataError::CodeHashMismatch => {
                let code_hash = code_hash.expect("only a contract code id names a code hash");
                PartialDataError::CodeHashMismatch(Authenticated { sender, payload: code_hash })
            }
        })?;
        Ok(match verified {
            SpiceVerifiedPartialData::Coded(verified) => {
                let (id, commitment, parts, sender) = verified.into_parts();
                Authenticated {
                    sender,
                    payload: ReceivedData::Coded { id: CodedId::from(&id), commitment, parts },
                }
            }
            SpiceVerifiedPartialData::Blob(verified) => {
                let (chunk, blob, sender) = verified.into_parts();
                Authenticated { sender, payload: ReceivedData::Blob { chunk, blob } }
            }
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
                RequestedItem::new(requested_id(&id), ordinals)
                    .expect("check_limits rejects entries without ordinals")
            })
            .collect();
        Ok(CheckedDataRequest { requester, items })
    }
}

/// Whether `data` carries what its kind may: at least one part and at most
/// [`MAX_REQUESTED_PARTS`], proofs no taller than [`MAX_MERKLE_PROOF_ITEMS`], and an encoded
/// length or contract code within the kind's cap.
fn within_size_bounds(data: &SpicePartialData) -> bool {
    match data.content() {
        SpiceDataContent::Coded { id, commitment, parts } => {
            !parts.is_empty()
                && parts.len() <= MAX_REQUESTED_PARTS
                && parts.iter().all(|part| part.merkle_proof.len() <= MAX_MERKLE_PROOF_ITEMS)
                && commitment.encoded_length <= max_coded_length(&CodedId::from(id))
        }
        SpiceDataContent::ContractCode { bytes, .. } => bytes.len() as u64 <= MAX_CODE_LENGTH,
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
    let witnesses = wants
        .keys()
        .filter(|id| {
            matches!(id, SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness { .. }))
        })
        .count();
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
        RequestedId::Coded(id) => SpiceDataIdentifier::Coded(id.into()),
        RequestedId::ContractCode { code_hash, chunk } => SpiceDataIdentifier::ContractCode {
            block_hash: chunk.block_hash,
            shard_id: chunk.shard_id,
            code_hash: code_hash.clone(),
        },
    }
}

/// The wire content of the parts of the coded `id` served under `commitment`.
pub(crate) fn wire_content(
    id: &RequestedId,
    commitment: SpiceDataCommitment,
    parts: Vec<SpiceDataPart>,
) -> SpiceDataContent {
    let RequestedId::Coded(id) = id else { panic!("parts are served only for coded data") };
    SpiceDataContent::Coded { id: id.into(), commitment, parts }
}

/// The wire content of the contract code `id` served whole.
pub(crate) fn wire_code_content(id: &RequestedId, bytes: Box<[u8]>) -> SpiceDataContent {
    let RequestedId::ContractCode { code_hash, chunk } = id else {
        panic!("code is served only for a contract code id")
    };
    SpiceDataContent::ContractCode {
        block_hash: chunk.block_hash,
        shard_id: chunk.shard_id,
        code_hash: code_hash.clone(),
        bytes,
    }
}

pub(crate) fn requested_id(id: &SpiceDataIdentifier) -> RequestedId {
    match id {
        SpiceDataIdentifier::Coded(id) => RequestedId::Coded(id.into()),
        SpiceDataIdentifier::ContractCode { block_hash, shard_id, code_hash } => {
            RequestedId::ContractCode {
                code_hash: code_hash.clone(),
                chunk: SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id },
            }
        }
    }
}

impl From<&CodedId> for SpiceCodedDataIdentifier {
    fn from(id: &CodedId) -> Self {
        match id {
            CodedId::ReceiptProof(id) => Self::ReceiptProof {
                block_hash: id.source.block_hash,
                from_shard_id: id.source.shard_id,
                to_shard_id: id.to_shard,
            },
            CodedId::Witness(chunk_id) => {
                Self::Witness { block_hash: chunk_id.block_hash, shard_id: chunk_id.shard_id }
            }
        }
    }
}

impl From<&SpiceCodedDataIdentifier> for CodedId {
    fn from(id: &SpiceCodedDataIdentifier) -> Self {
        match id {
            SpiceCodedDataIdentifier::ReceiptProof { block_hash, from_shard_id, to_shard_id } => {
                Self::ReceiptProof(ReceiptProofId::new(*block_hash, *from_shard_id, *to_shard_id))
            }
            SpiceCodedDataIdentifier::Witness { block_hash, shard_id } => {
                Self::Witness(SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id })
            }
        }
    }
}
