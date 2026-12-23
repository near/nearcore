//! The boundary between the wire and the data manager: checks the signatures of SPICE data
//! messages and converts between wire types and the data manager's types.

use crate::spice::data_manager::{
    CodedId, ContractAccesses, ContractCodeId, MAX_CONTRACT_SIZE, MAX_MERKLE_PROOF_ITEMS,
    MAX_REQUESTED_CODES, MAX_REQUESTED_DATA_IDS, MAX_REQUESTED_PARTS, MAX_REQUESTED_WITNESSES,
    NonEmptyOrdinals, ReceiptProofId, ReceivedData, RequestedItem, Requester, ServedCodedItem,
    ServedData, max_coded_length,
};
use near_chain::Error;
use near_crypto::PublicKey;
use near_epoch_manager::EpochManagerAdapter;
use near_primitives::errors::EpochError;
use near_primitives::hash::CryptoHash;
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::{
    SpiceCodeId, SpiceCodedDataIdentifier, SpiceDataContent, SpicePartialData,
    SpiceVerifiedPartialData, VerifyPartialDataError,
};
use near_primitives::stateless_validation::contract_distribution::{
    CodeHash, MAX_CONTRACTS_PER_REQUEST, SpiceChunkContractAccesses,
};
use near_primitives::types::{AccountId, EpochId, SpiceChunkId};
use near_store::adapter::chain_store::ChainStoreAdapter;
use std::collections::{BTreeMap, BTreeSet, HashSet};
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
    #[error("epoch data of a block the message names is not stored")]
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

/// A data request within what every server accepts: it has items; its coded items are at most
/// [`MAX_REQUESTED_DATA_IDS`], at most [`MAX_REQUESTED_WITNESSES`] of them witnesses, and they ask
/// for at most [`MAX_REQUESTED_PARTS`] ordinals in total; its contract code items are at most
/// [`MAX_REQUESTED_CODES`]. Constructed only by [`WireVerifier`].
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
/// checked against the keys of the chain head's epoch and the next, or, for a requester with none
/// there, of the claimed blocks' epochs.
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

    /// The keys `account_id` has as a validator of `epochs`. Epoch data that is not stored, as
    /// during epoch sync, is [`Rejected::UnknownEpoch`].
    fn keys_in_epochs(
        &self,
        epochs: &[EpochId],
        account_id: &AccountId,
    ) -> Result<Vec<PublicKey>, WireError> {
        match self.epoch_manager.get_validator_keys_in_epochs(epochs, account_id) {
            Ok(keys) => Ok(keys),
            Err(EpochError::EpochOutOfBounds(_)) => Err(Rejected::UnknownEpoch.into()),
            Err(err) => Err(Error::from(err).into()),
        }
    }

    /// The keys `account_id` has as a validator of `block_hash`'s epoch or the next, or of the
    /// header head's if the block is not stored.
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
        self.keys_in_epochs(&epochs, account_id)
    }

    /// The keys the requester of `request` has as a validator of the chain head's epoch or the
    /// next. Only when it has none there: its keys of the epoch of each stored block an entry
    /// claims, or the next. Epoch data of the chain head is this node's own, so its absence is a
    /// read failure, not a rejection.
    fn request_keys(&self, request: &SpiceDataRequest) -> Result<Vec<PublicKey>, WireError> {
        let head = self.chain_store.head()?;
        let head_keys = self
            .epoch_manager
            .get_validator_keys_in_epochs(&[head.epoch_id, head.next_epoch_id], request.requester())
            .map_err(Error::from)?;
        if !head_keys.is_empty() {
            return Ok(head_keys);
        }
        let claimed_blocks: BTreeSet<&CryptoHash> = request
            .wants()
            .keys()
            .map(SpiceCodedDataIdentifier::block_hash)
            .chain(request.codes().iter().map(|code| &code.block_hash))
            .collect();
        let mut epochs = Vec::new();
        for block_hash in claimed_blocks {
            let Some(header) = self.chain_store.get_block_header_if_exists(block_hash) else {
                continue;
            };
            for epoch_id in [*header.epoch_id(), *header.next_epoch_id()] {
                if !epochs.contains(&epoch_id) {
                    epochs.push(epoch_id);
                }
            }
        }
        self.keys_in_epochs(&epochs, request.requester())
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
        let keys = self.block_keys(data.block_hash(), data.sender())?;
        if keys.is_empty() {
            return Err(Rejected::UnknownSender.into());
        }
        let verified = data.into_verified(&keys).map_err(|err| match err {
            VerifyPartialDataError::InvalidSignature => Rejected::InvalidSignature,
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
                let (id, blob, sender) = verified.into_parts();
                Authenticated {
                    sender,
                    payload: ReceivedData::Blob { id: ContractCodeId::from(&id), blob },
                }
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
    /// requester has validator keys in the chain head's epoch or the next, signed with one of them
    /// for `me`; a requester with no key there is checked against its keys of the epoch of each
    /// block an entry claims, or the next. The limits are checked before the signature.
    pub(crate) fn check_request(
        &self,
        me: &AccountId,
        request: SpiceDataRequest,
    ) -> Result<CheckedDataRequest, WireError> {
        check_limits(request.wants(), request.codes())?;
        let keys = self.request_keys(&request)?;
        let (wants, codes, requester) = if keys.is_empty() {
            let (wants, codes, requester) = request.into_unverified();
            (wants, codes, Requester::Unverified(requester))
        } else {
            let (wants, codes, requester) =
                request.into_verified(me, &keys).ok_or(Rejected::InvalidSignature)?;
            (wants, codes, Requester::Verified(requester))
        };
        let coded = wants.into_iter().map(|(id, ordinals)| RequestedItem::Coded {
            id: CodedId::from(&id),
            ordinals: NonEmptyOrdinals::new(ordinals)
                .expect("check_limits rejects entries without ordinals"),
        });
        let codes = codes.iter().map(|id| RequestedItem::ContractCode(ContractCodeId::from(id)));
        Ok(CheckedDataRequest { requester, items: coded.chain(codes).collect() })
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
        SpiceDataContent::ContractCode { bytes, .. } => bytes.len() as u64 <= MAX_CONTRACT_SIZE,
    }
}

/// Whether `wants` and `codes` are within the limits documented on [`CheckedDataRequest`].
fn check_limits(
    wants: &BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>,
    codes: &BTreeSet<SpiceCodeId>,
) -> Result<(), Rejected> {
    if wants.is_empty() && codes.is_empty() {
        return Err(Rejected::NoEntries);
    }
    if wants.len() > MAX_REQUESTED_DATA_IDS {
        return Err(Rejected::TooManyEntries);
    }
    let witnesses =
        wants.keys().filter(|id| matches!(id, SpiceCodedDataIdentifier::Witness { .. })).count();
    if witnesses > MAX_REQUESTED_WITNESSES {
        return Err(Rejected::TooManyWitnesses);
    }
    if codes.len() > MAX_REQUESTED_CODES {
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

/// A served item as the wire carries it.
pub(crate) struct WireAnswer {
    pub(crate) content: SpiceDataContent,
    /// For a witness: its chunk and the contract code the chunk accessed.
    pub(crate) accesses: Option<(SpiceChunkId, HashSet<CodeHash>)>,
}

impl From<ServedData> for WireAnswer {
    fn from(data: ServedData) -> Self {
        match data {
            ServedData::Coded { item, commitment, parts } => {
                let (id, accesses) = match item {
                    ServedCodedItem::ReceiptProof(id) => (CodedId::ReceiptProof(id), None),
                    ServedCodedItem::Witness { chunk, accesses } => {
                        (CodedId::Witness(chunk.clone()), Some((chunk, accesses)))
                    }
                };
                let content = SpiceDataContent::Coded { id: (&id).into(), commitment, parts };
                Self { content, accesses }
            }
            ServedData::Code { id, bytes } => Self {
                content: SpiceDataContent::ContractCode { id: (&id).into(), bytes },
                accesses: None,
            },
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
                Self::ReceiptProof(ReceiptProofId {
                    source: SpiceChunkId { block_hash: *block_hash, shard_id: *from_shard_id },
                    to_shard: *to_shard_id,
                })
            }
            SpiceCodedDataIdentifier::Witness { block_hash, shard_id } => {
                Self::Witness(SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id })
            }
        }
    }
}

impl From<&ContractCodeId> for SpiceCodeId {
    fn from(id: &ContractCodeId) -> Self {
        Self {
            block_hash: id.chunk.block_hash,
            shard_id: id.chunk.shard_id,
            code_hash: id.code_hash.clone(),
        }
    }
}

impl From<&SpiceCodeId> for ContractCodeId {
    fn from(id: &SpiceCodeId) -> Self {
        Self {
            chunk: SpiceChunkId { block_hash: id.block_hash, shard_id: id.shard_id },
            code_hash: id.code_hash.clone(),
        }
    }
}
