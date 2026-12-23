//! Kinds of network messages.
//!
//! A kind identifies the type of a `PeerMessage` (and of the body of a routed message) without
//! carrying its contents. It is sent in the header of a borsh-encoded message, so that the
//! receiver can decide how to handle the message (e.g. enforce the size limit for its type)
//! before decoding the body.
use super::{
    MAX_HUGE_MESSAGE_SIZE, MAX_LARGE_MESSAGE_SIZE, MAX_MEDIUM_MESSAGE_SIZE, MAX_SMALL_MESSAGE_SIZE,
    PeerMessage, T1MessageBody, T2MessageBody, TieredMessageBody,
};
use crate::config::DecodeMemoryLimits;
use borsh::{BorshDeserialize, BorshSerialize};
use near_schema_checker_lib::ProtocolSchema;

/// Kind of a `PeerMessage`.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    ProtocolSchema,
    strum::IntoStaticStr,
)]
#[cfg_attr(test, derive(strum::EnumVariantNames))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum PeerMessageKind {
    Tier1Handshake = 0,
    Tier2Handshake = 1,
    Tier3Handshake = 2,
    HandshakeFailure = 3,
    LastEdge = 4,
    SyncRoutingTable = 5,
    RequestUpdateNonce = 6,
    SyncAccountsData = 7,
    PeersRequest = 8,
    PeersResponse = 9,
    BlockHeadersRequest = 10,
    BlockHeaders = 11,
    BlockRequest = 12,
    Block = 13,
    OptimisticBlock = 14,
    Transaction = 15,
    Routed(TieredMessageKind) = 16,
    Disconnect = 17,
    Challenge = 18,
    SyncSnapshotHosts = 19,
    StateRequestHeader = 20,
    StateRequestPart = 21,
    StateRequestAck = 22,
    VersionedStateResponse = 23,
    EpochSyncRequest = 24,
    EpochSyncResponse = 25,
}

/// Kind of a `TieredMessageBody`.
#[derive(
    BorshSerialize, BorshDeserialize, Clone, Copy, Debug, PartialEq, Eq, Hash, ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum TieredMessageKind {
    T1(T1MessageKind) = 0,
    T2(T2MessageKind) = 1,
}

/// Kind of a `T1MessageBody`. Discriminants match the ones of `T1MessageBody`.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    ProtocolSchema,
    strum::IntoStaticStr,
)]
#[cfg_attr(test, derive(strum::EnumVariantNames))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum T1MessageKind {
    BlockApproval = 0,
    VersionedPartialEncodedChunk = 1,
    PartialEncodedChunkForward = 2,
    PartialEncodedStateWitness = 3,
    PartialEncodedStateWitnessForward = 4,
    VersionedChunkEndorsement = 5,
    ChunkContractAccesses = 6,
    ContractCodeRequest = 7,
    ContractCodeResponse = 8,
    SpicePartialData = 9,
    SpiceChunkEndorsement = 10,
    SpiceDataRequest = 11,
    SpiceChunkContractAccesses = 12,
    VersionedPartialEncodedStateWitness = 15,
    VersionedPartialEncodedStateWitnessForward = 16,
}

/// Kind of a `T2MessageBody`. Discriminants match the ones of `T2MessageBody`.
///
/// `StatePartRequest`, `StateHeaderRequest` and `StateRequestAck` have no `T2MessageBody`. Nodes
/// on the previous release send and forward such messages. Their header is accepted, and the
/// message is dropped when its body fails to decode.
// TODO(network-overhaul): Remove these kinds in the next release.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    ProtocolSchema,
    strum::IntoStaticStr,
)]
#[cfg_attr(test, derive(strum::EnumVariantNames))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum T2MessageKind {
    ForwardTx = 0,
    TxStatusRequest = 1,
    TxStatusResponse = 2,
    PartialEncodedChunkRequest = 3,
    PartialEncodedChunkResponse = 4,
    Ping = 5,
    Pong = 6,
    ChunkStateWitnessAck = 7,
    StatePartRequest = 8,
    PartialEncodedContractDeploys = 9,
    StateHeaderRequest = 10,
    StateRequestAck = 11,
}

#[derive(strum::IntoStaticStr)]
enum MessageSizeClass {
    Small,
    Medium,
    Large,
    Huge,
}

impl PeerMessageKind {
    /// Maximum encoded body size in bytes.
    pub(crate) fn max_size(&self) -> usize {
        match self.size_class() {
            MessageSizeClass::Small => MAX_SMALL_MESSAGE_SIZE,
            MessageSizeClass::Medium => MAX_MEDIUM_MESSAGE_SIZE,
            MessageSizeClass::Large => MAX_LARGE_MESSAGE_SIZE,
            MessageSizeClass::Huge => MAX_HUGE_MESSAGE_SIZE,
        }
    }

    pub(crate) fn decode_memory_limit(&self, limits: &DecodeMemoryLimits) -> usize {
        match self.size_class() {
            MessageSizeClass::Small => limits.low_bytes,
            MessageSizeClass::Medium => limits.medium_bytes,
            MessageSizeClass::Large | MessageSizeClass::Huge => limits.high_bytes,
        }
    }

    pub(crate) fn size_class_name(&self) -> &'static str {
        self.size_class().into()
    }

    /// Matches `PeerMessage::msg_variant` even when the body cannot be decoded.
    pub(crate) fn variant(&self) -> &'static str {
        match self {
            PeerMessageKind::Routed(TieredMessageKind::T1(kind)) => kind.into(),
            PeerMessageKind::Routed(TieredMessageKind::T2(kind)) => kind.into(),
            _ => self.into(),
        }
    }

    fn size_class(&self) -> MessageSizeClass {
        use T1MessageKind::*;
        use T2MessageKind::*;
        use TieredMessageKind::{T1, T2};

        match self {
            PeerMessageKind::BlockRequest
            | PeerMessageKind::BlockHeadersRequest
            | PeerMessageKind::StateRequestHeader
            | PeerMessageKind::StateRequestPart
            | PeerMessageKind::StateRequestAck
            | PeerMessageKind::RequestUpdateNonce
            | PeerMessageKind::Tier1Handshake
            | PeerMessageKind::Tier2Handshake
            | PeerMessageKind::Tier3Handshake
            | PeerMessageKind::Disconnect
            | PeerMessageKind::HandshakeFailure
            | PeerMessageKind::LastEdge
            | PeerMessageKind::PeersRequest
            | PeerMessageKind::Challenge // challenges are disabled
            | PeerMessageKind::EpochSyncRequest => MessageSizeClass::Small,

            PeerMessageKind::PeersResponse
            | PeerMessageKind::Transaction
            | PeerMessageKind::SyncRoutingTable
            | PeerMessageKind::SyncAccountsData
            | PeerMessageKind::SyncSnapshotHosts
            | PeerMessageKind::BlockHeaders
            | PeerMessageKind::Block
            | PeerMessageKind::OptimisticBlock => MessageSizeClass::Medium,

            PeerMessageKind::VersionedStateResponse => MessageSizeClass::Large,
            PeerMessageKind::EpochSyncResponse => MessageSizeClass::Huge,
            PeerMessageKind::Routed(kind) => match kind {
                T1(kind) => match kind {
                    BlockApproval | VersionedChunkEndorsement | SpiceChunkEndorsement => {
                        MessageSizeClass::Small
                    }

                    PartialEncodedChunkForward
                    | ChunkContractAccesses
                    | ContractCodeRequest
                    | SpiceDataRequest
                    | SpiceChunkContractAccesses
                    | VersionedPartialEncodedChunk => MessageSizeClass::Medium,

                    PartialEncodedStateWitness
                    | PartialEncodedStateWitnessForward
                    | VersionedPartialEncodedStateWitness
                    | VersionedPartialEncodedStateWitnessForward
                    | ContractCodeResponse
                    | SpicePartialData => MessageSizeClass::Large,
                },
                T2(kind) => match kind {
                    TxStatusRequest
                    | Ping
                    | Pong
                    | ChunkStateWitnessAck
                    | StatePartRequest
                    | StateHeaderRequest
                    | StateRequestAck => MessageSizeClass::Small,

                    ForwardTx
                    | PartialEncodedChunkRequest
                    | TxStatusResponse
                    | PartialEncodedChunkResponse => MessageSizeClass::Medium,

                    PartialEncodedContractDeploys => MessageSizeClass::Large,
                },
            },
        }
    }
}

impl PeerMessage {
    pub(crate) fn kind(&self) -> PeerMessageKind {
        match self {
            PeerMessage::Tier1Handshake(_) => PeerMessageKind::Tier1Handshake,
            PeerMessage::Tier2Handshake(_) => PeerMessageKind::Tier2Handshake,
            PeerMessage::Tier3Handshake(_) => PeerMessageKind::Tier3Handshake,
            PeerMessage::HandshakeFailure(_, _) => PeerMessageKind::HandshakeFailure,
            PeerMessage::LastEdge(_) => PeerMessageKind::LastEdge,
            PeerMessage::SyncRoutingTable(_) => PeerMessageKind::SyncRoutingTable,
            PeerMessage::RequestUpdateNonce(_) => PeerMessageKind::RequestUpdateNonce,
            PeerMessage::SyncAccountsData(_) => PeerMessageKind::SyncAccountsData,
            PeerMessage::PeersRequest(_) => PeerMessageKind::PeersRequest,
            PeerMessage::PeersResponse(_) => PeerMessageKind::PeersResponse,
            PeerMessage::BlockHeadersRequest(_) => PeerMessageKind::BlockHeadersRequest,
            PeerMessage::BlockHeaders(_) => PeerMessageKind::BlockHeaders,
            PeerMessage::BlockRequest(_) => PeerMessageKind::BlockRequest,
            PeerMessage::Block(_) => PeerMessageKind::Block,
            PeerMessage::OptimisticBlock(_) => PeerMessageKind::OptimisticBlock,
            PeerMessage::Transaction(_) => PeerMessageKind::Transaction,
            PeerMessage::Routed(msg) => PeerMessageKind::Routed(msg.body().kind()),
            PeerMessage::Disconnect(_) => PeerMessageKind::Disconnect,
            PeerMessage::Challenge(_) => PeerMessageKind::Challenge,
            PeerMessage::SyncSnapshotHosts(_) => PeerMessageKind::SyncSnapshotHosts,
            PeerMessage::StateRequestHeader(_, _) => PeerMessageKind::StateRequestHeader,
            PeerMessage::StateRequestPart(_, _, _) => PeerMessageKind::StateRequestPart,
            PeerMessage::StateRequestAck(_) => PeerMessageKind::StateRequestAck,
            PeerMessage::VersionedStateResponse(_) => PeerMessageKind::VersionedStateResponse,
            PeerMessage::EpochSyncRequest => PeerMessageKind::EpochSyncRequest,
            PeerMessage::EpochSyncResponse(_) => PeerMessageKind::EpochSyncResponse,
        }
    }
}

impl TieredMessageBody {
    pub fn kind(&self) -> TieredMessageKind {
        match self {
            TieredMessageBody::T1(body) => TieredMessageKind::T1(body.kind()),
            TieredMessageBody::T2(body) => TieredMessageKind::T2(body.kind()),
        }
    }
}

impl T1MessageBody {
    pub fn kind(&self) -> T1MessageKind {
        match self {
            T1MessageBody::BlockApproval(_) => T1MessageKind::BlockApproval,
            T1MessageBody::VersionedPartialEncodedChunk(_) => {
                T1MessageKind::VersionedPartialEncodedChunk
            }
            T1MessageBody::PartialEncodedChunkForward(_) => {
                T1MessageKind::PartialEncodedChunkForward
            }
            T1MessageBody::PartialEncodedStateWitness(_) => {
                T1MessageKind::PartialEncodedStateWitness
            }
            T1MessageBody::PartialEncodedStateWitnessForward(_) => {
                T1MessageKind::PartialEncodedStateWitnessForward
            }
            T1MessageBody::VersionedChunkEndorsement(_) => T1MessageKind::VersionedChunkEndorsement,
            T1MessageBody::ChunkContractAccesses(_) => T1MessageKind::ChunkContractAccesses,
            T1MessageBody::ContractCodeRequest(_) => T1MessageKind::ContractCodeRequest,
            T1MessageBody::ContractCodeResponse(_) => T1MessageKind::ContractCodeResponse,
            T1MessageBody::SpicePartialData(_) => T1MessageKind::SpicePartialData,
            T1MessageBody::SpiceChunkEndorsement(_) => T1MessageKind::SpiceChunkEndorsement,
            T1MessageBody::SpiceDataRequest(_) => T1MessageKind::SpiceDataRequest,
            T1MessageBody::SpiceChunkContractAccesses(_) => {
                T1MessageKind::SpiceChunkContractAccesses
            }
            T1MessageBody::VersionedPartialEncodedStateWitness(_) => {
                T1MessageKind::VersionedPartialEncodedStateWitness
            }
            T1MessageBody::VersionedPartialEncodedStateWitnessForward(_) => {
                T1MessageKind::VersionedPartialEncodedStateWitnessForward
            }
        }
    }
}

impl T2MessageBody {
    pub fn kind(&self) -> T2MessageKind {
        match self {
            T2MessageBody::ForwardTx(_) => T2MessageKind::ForwardTx,
            T2MessageBody::TxStatusRequest(_, _) => T2MessageKind::TxStatusRequest,
            T2MessageBody::TxStatusResponse(_) => T2MessageKind::TxStatusResponse,
            T2MessageBody::PartialEncodedChunkRequest(_) => {
                T2MessageKind::PartialEncodedChunkRequest
            }
            T2MessageBody::PartialEncodedChunkResponse(_) => {
                T2MessageKind::PartialEncodedChunkResponse
            }
            T2MessageBody::Ping(_) => T2MessageKind::Ping,
            T2MessageBody::Pong(_) => T2MessageKind::Pong,
            T2MessageBody::ChunkStateWitnessAck(_) => T2MessageKind::ChunkStateWitnessAck,
            T2MessageBody::PartialEncodedContractDeploys(_) => {
                T2MessageKind::PartialEncodedContractDeploys
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PeerMessageKind, T1MessageKind, T2MessageKind};
    use crate::network_protocol::{PeerMessage, T1MessageBody, T2MessageBody};
    use strum::VariantNames;

    #[test]
    fn kind_variant_names_match_message_variant_names() {
        assert_eq!(PeerMessageKind::VARIANTS, PeerMessage::VARIANTS);
        assert_eq!(T1MessageKind::VARIANTS, T1MessageBody::VARIANTS);

        // TODO(network-overhaul): Remove with these kinds, which have no `T2MessageBody`.
        let without_body: [&str; 3] = [
            T2MessageKind::StatePartRequest.into(),
            T2MessageKind::StateHeaderRequest.into(),
            T2MessageKind::StateRequestAck.into(),
        ];
        let with_body: Vec<&str> = T2MessageKind::VARIANTS
            .iter()
            .copied()
            .filter(|kind| !without_body.contains(kind))
            .collect();
        assert_eq!(with_body, T2MessageBody::VARIANTS);
    }
}
