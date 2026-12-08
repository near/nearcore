/// Contains types that belong to the `network protocol.
mod edge;
mod message_kind;
mod peer;
mod proto_conv;
mod state_sync;
mod trace_context;
use borsh::error::LimitExceeded;
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize, Budget};
use bytesize::{KIB, MIB};
pub use edge::*;
pub use message_kind::*;
use near_primitives::borsh_bounded;
use near_primitives::genesis::GenesisId;
use near_primitives::spice::chunk_endorsement::SpiceChunkEndorsement;
use near_primitives::spice::partial_data::SpicePartialData;
use near_primitives::state_part::StatePartIndex;
pub use near_primitives::state_sync::StateRequestAck;
use near_primitives::stateless_validation::chunk_endorsement::ChunkEndorsement;
use near_primitives::stateless_validation::contract_distribution::ChunkContractAccesses;
use near_primitives::stateless_validation::contract_distribution::ContractCodeRequest;
use near_primitives::stateless_validation::contract_distribution::ContractCodeResponse;
use near_primitives::stateless_validation::contract_distribution::PartialEncodedContractDeploys;
use near_primitives::stateless_validation::contract_distribution::SpiceChunkContractAccesses;
use near_primitives::stateless_validation::contract_distribution::SpiceContractCodeRequest;
use near_primitives::stateless_validation::contract_distribution::SpiceContractCodeResponse;
use near_primitives::stateless_validation::partial_witness::{
    PartialEncodedStateWitness, VersionedPartialEncodedStateWitness,
};
use near_primitives::stateless_validation::state_witness::ChunkStateWitnessAck;
pub use peer::*;
pub use state_sync::*;

#[cfg(test)]
pub(crate) mod testonly;
#[cfg(test)]
mod tests;

mod _proto {
    // TODO: protobuf codegen includes `#![allow(box_pointers)]` which Clippy
    // doesn’t like.  Allow renamed_and_removed_lints to silence that warning.
    // Remove this once protobuf codegen is updated.
    #![allow(renamed_and_removed_lints)]
    include!(concat!(env!("OUT_DIR"), "/proto/mod.rs"));
}

use crate::config::{DecodeMemoryLimits, NetworkTransitionConfig};
use crate::network_protocol::proto_conv::trace_context::{
    extract_span_context, inject_trace_context,
};
use crate::network_protocol::trace_context::TraceContext;
pub use _proto::network as proto;
use near_async::time;
use near_crypto::PublicKey;
use near_crypto::Signature;
use near_o11y::OpenTelemetrySpanExt;
use near_primitives::block::{Approval, Block, BlockHeader};
use near_primitives::challenge::Challenge;
use near_primitives::epoch_sync::CompressedEpochSyncProof;
use near_primitives::hash::CryptoHash;
use near_primitives::merkle::combine_hash;
use near_primitives::network::PeerId;
use near_primitives::optimistic_block::OptimisticBlock;
use near_primitives::sharding::{
    ChunkHash, PartialEncodedChunk, PartialEncodedChunkPart, ReceiptProof, ShardChunkHeader,
};
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::state_sync::{ShardStateSyncResponse, ShardStateSyncResponseV1};
use near_primitives::transaction::{SignedTransaction, TransactionEnvelope};
use near_primitives::types::AccountId;
use near_primitives::types::{BlockHeight, ShardId};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::views::FinalExecutionOutcomeView;
use near_schema_checker_lib::ProtocolSchema;
use protobuf::Message as _;
use std::collections::HashSet;
use std::fmt;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;
use tracing::Span;

/// Send important messages three times.
/// We send these messages multiple times to reduce the chance that they are lost
const IMPORTANT_MESSAGE_RESENT_COUNT: usize = 3;

// Per-message-type limits on the size of an incoming message
const MAX_SMALL_MESSAGE_SIZE: usize = (512 * KIB) as usize;
const MAX_MEDIUM_MESSAGE_SIZE: usize = (32 * MIB) as usize;
const MAX_LARGE_MESSAGE_SIZE: usize = (128 * MIB) as usize;
const MAX_HUGE_MESSAGE_SIZE: usize = (512 * MIB) as usize;

/// Serialization format of network messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, strum::IntoStaticStr)]
pub enum Encoding {
    Proto,
    Borsh,
}

/// Frames of a serialized `PeerMessage`. A single frame is sent as its length (`u32`, little endian)
/// followed by its bytes.
///
/// A protobuf-encoded message is sent as a single frame, without a header. Every borsh-encoded
/// message is sent as two frames: the header (`PeerMessageHeader`) and the body (`PeerMessage`).
/// The receiver reads the header first and decides what to do with the body (e.g. enforces the
/// size limit of the message kind) before reading it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PeerMessageFrames {
    pub encoding: Encoding,
    /// Header of a borsh-encoded message, `None` for a protobuf-encoded message.
    pub header: Option<Vec<u8>>,
    /// The protobuf-encoded message, or the borsh-encoded body.
    pub body: Vec<u8>,
}

impl PeerMessageFrames {
    /// Frames of a protobuf-encoded message.
    pub fn proto(body: Vec<u8>) -> Self {
        Self { encoding: Encoding::Proto, header: None, body }
    }

    /// Total size of the frames, without their lengths.
    pub fn len(&self) -> usize {
        self.header.as_ref().map_or(0, Vec::len) + self.body.len()
    }
}

/// Header of a borsh-encoded message, sent as a separate frame before the body.
#[derive(BorshSerialize, BorshDeserialize, Clone, Debug, PartialEq, Eq)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub(crate) enum PeerMessageHeader {
    V1(PeerMessageHeaderV1) = 0,
}

#[derive(BorshSerialize, BorshDeserialize, Clone, Debug, PartialEq, Eq)]
pub(crate) struct PeerMessageHeaderV1 {
    kind: PeerMessageKind,
    trace_context: Option<TraceContext>,
}

impl PeerMessageHeader {
    fn new(kind: PeerMessageKind, trace_context: Option<TraceContext>) -> Self {
        Self::V1(PeerMessageHeaderV1 { kind, trace_context })
    }

    pub(crate) fn kind(&self) -> PeerMessageKind {
        match self {
            Self::V1(header) => header.kind,
        }
    }

    pub(crate) fn trace_context(&self) -> Option<&TraceContext> {
        match self {
            Self::V1(header) => header.trace_context.as_ref(),
        }
    }
}

#[derive(
    PartialEq, Eq, Clone, Debug, Hash, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct PeerAddr {
    pub addr: std::net::SocketAddr,
    pub peer_id: PeerId,
}

impl serde::Serialize for PeerAddr {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format!("{}@{}", self.peer_id, self.addr))
    }
}

impl<'a> serde::Deserialize<'a> for PeerAddr {
    fn deserialize<D: serde::Deserializer<'a>>(d: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(d)?.parse().map_err(serde::de::Error::custom)
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ParsePeerAddrError {
    #[error("expected <PeerId>@<IP>:<port>, got \'{0}\'")]
    Format(String),
    #[error("PeerId: {0}")]
    PeerId(#[source] near_crypto::ParseKeyError),
    #[error("SocketAddr: {0}")]
    SocketAddr(#[source] std::net::AddrParseError),
}

impl std::str::FromStr for PeerAddr {
    type Err = ParsePeerAddrError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<_> = s.split('@').collect();
        if parts.len() != 2 {
            return Err(Self::Err::Format(s.to_string()));
        }
        Ok(PeerAddr {
            peer_id: PeerId::new(parts[0].parse().map_err(Self::Err::PeerId)?),
            addr: parts[1].parse().map_err(Self::Err::SocketAddr)?,
        })
    }
}

/// AccountData is a piece of global state that a validator
/// signs and broadcasts to the network. It is essentially
/// the data that a validator wants to share with the network.
/// All the nodes in the network are collecting the account data
/// broadcasted by the validators.
/// Since the number of the validators is bounded and their
/// identity is known (and the maximal size of allowed AccountData is bounded)
/// the global state that is distributed in the form of AccountData is bounded
/// as well.
#[derive(
    Clone, PartialEq, Eq, Debug, Hash, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct AccountData {
    /// ID of the node that handles the account key (aka validator key).
    pub peer_id: PeerId,
    /// Proxy nodes that are directly connected to the validator node
    /// (this list may include the validator node itself).
    /// TIER1 nodes should connect to one of the proxies to sent TIER1
    /// messages to the validator.
    pub proxies: Vec<PeerAddr>,
}

/// Wrapper of the AccountData which adds metadata to it.
/// It allows to decide which AccountData is newer (authoritative)
/// and discard the older versions.
#[derive(
    PartialEq, Eq, Debug, Hash, Clone, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct VersionedAccountData {
    /// The wrapped account data.
    pub data: AccountData,
    /// Account key of the validator signing this AccountData.
    pub account_key: PublicKey,
    /// Version of the AccountData. Each network node stores only
    /// the newest version of the data per validator. The newest AccountData
    /// is the one with the lexicographically biggest (version,timestamp) tuple:
    /// * version is a manually incremented version counter. In case a validator
    ///   (after a restart/crash/state loss) learns from the network that it has
    ///   already published AccountData with some version, it can immediately
    ///   override it by signing and broadcasting AccountData with a higher version.
    /// * timestamp is a version tie breaker, introduced only to minimize
    ///   the risk of version collision (see accounts_data/mod.rs).
    pub version: u64,
    /// UTC timestamp of when the AccountData has been signed, in nanoseconds since the unix
    /// epoch, see `to_unix_nanos`.
    pub timestamp: u64,
}

/// Converts `t` to nanoseconds since the unix epoch, which is how the timestamps of
/// `VersionedAccountData` and `OwnedAccount` are represented. Saturates before 1970 and after 2554.
pub(crate) fn to_unix_nanos(t: time::Utc) -> u64 {
    t.unix_timestamp_nanos().clamp(0, u64::MAX.into()) as u64
}

/// Converts nanoseconds since the unix epoch to UTC time, see `to_unix_nanos`.
pub(crate) fn from_unix_nanos(nanos: u64) -> time::Utc {
    time::Utc::from_unix_timestamp_nanos(nanos.into()).expect("u64 nanoseconds are in range")
}

/// Converts `t` to nanoseconds since the unix epoch. Saturates before 1677 and after 2262.
pub(crate) fn to_unix_nanos_i64(t: time::Utc) -> i64 {
    t.unix_timestamp_nanos().clamp(i64::MIN.into(), i64::MAX.into()) as i64
}

/// Converts nanoseconds since the unix epoch to UTC time.
pub(crate) fn from_unix_nanos_i64(nanos: i64) -> time::Utc {
    time::Utc::from_unix_timestamp_nanos(nanos.into()).expect("i64 nanoseconds are in range")
}

/// Limit on the size of the serialized AccountData message.
/// It is important to have such a constraint on the serialized proto,
/// because it may contain many unknown fields (which are dropped during parsing).
pub const MAX_ACCOUNT_DATA_SIZE_BYTES: usize = 10000; // 10kB

/// Limit on the number of shard ids in a single [`SnapshotHostInfo`](state_sync::SnapshotHostInfo) message.
/// The number of shards has to be limited, otherwise a malicious attack could fill the snapshot host cache
/// with millions of shards.
/// The assumption is that no single host is going to track state for more than 512 shards. Keeping state for
/// a shard requires significant resources, so a single peer shouldn't be able to handle too many of them.
/// If this assumption changes in the future, this limit will have to be revisited.
///
/// Warning: adjusting this constant directly will break upgradeability. A new versioned-node would not interop
/// correctly with an old-versioned node; it could send an excessively large message to an old node.
/// If we ever want to change it we will need to introduce separate send and receive limits,
/// increase the receive limit in one release then increase the send limit in the next.
pub const MAX_SHARDS_PER_SNAPSHOT_HOST_INFO: usize = 512;

/// Limit on the number of shard ids in a peer's [`PeerChainInfoV2::tracked_shards`] sent during
/// the handshake. Reached pre-authentication on raw TCP, so the cap is tight: mainnet has 9
/// shards today; 128 leaves ~14x headroom for future resharding. Rejecting a handshake whose
/// `tracked_shards` exceeds this cap prevents an unauthenticated peer from forcing
/// multi-GB `Vec<ShardId>` allocations during handshake parsing.
///
/// Warning: this is a receive-side cap. It is safe to tighten unilaterally because honest
/// peers send at most the network's actual shard count (today: 9). Loosening it later would
/// require the same send/receive-skew handling described for `MAX_SHARDS_PER_SNAPSHOT_HOST_INFO`.
pub const MAX_TRACKED_SHARDS_PER_PEER: usize = 128;

impl VersionedAccountData {
    /// Serializes AccountData using `encoding` and signs it using `signer`.
    /// Panics if AccountData.account_id doesn't match signer.validator_id(),
    /// as this would likely be a bug.
    /// Returns an error if the serialized data is too large to be broadcasted.
    /// TODO(gprusak): consider separating serialization from signing (so introducing an
    /// intermediate SerializedAccountData type) so that sign() then could fail only
    /// due to account_id mismatch. Then instead of panicking we could return an error
    /// and the caller (who constructs the arguments) would do an unwrap(). This would
    /// constitute a cleaner never-panicking interface.
    pub fn sign(
        self,
        signer: &ValidatorSigner,
        encoding: Encoding,
    ) -> anyhow::Result<SignedAccountData> {
        assert_eq!(
            self.account_key,
            signer.public_key(),
            "AccountData.account_key doesn't match the signer's account_key"
        );
        let signed_bytes = match encoding {
            Encoding::Proto => proto::AccountKeyPayload::from(&self).write_to_bytes().unwrap(),
            Encoding::Borsh => self.borsh_signed_bytes(),
        };
        if signed_bytes.len() > MAX_ACCOUNT_DATA_SIZE_BYTES {
            anyhow::bail!(
                "payload size = {}, max is {}",
                signed_bytes.len(),
                MAX_ACCOUNT_DATA_SIZE_BYTES
            );
        }
        let signature = AccountKeySignature::new(encoding, signed_bytes, signer);
        Ok(SignedAccountData { account_data: self, signature })
    }

    /// Bytes signed in `AccountKeySignature::Borsh`.
    fn borsh_signed_bytes(&self) -> Vec<u8> {
        borsh::to_vec(&(ACCOUNT_DATA_SIGNATURE_DIFFERENTIATOR, self)).unwrap()
    }

    /// `timestamp` as UTC time.
    pub fn timestamp_utc(&self) -> time::Utc {
        from_unix_nanos(self.timestamp)
    }
}

impl std::ops::Deref for VersionedAccountData {
    type Target = AccountData;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

/// Signature differentiators are prepended to the borsh encoding of the signed structs, which
/// keeps their signatures from being valid for other data signed with the same account key.
const ACCOUNT_DATA_SIGNATURE_DIFFERENTIATOR: &str = "AccountData";
const OWNED_ACCOUNT_SIGNATURE_DIFFERENTIATOR: &str = "OwnedAccount";

/// Signature of a struct, made with an account key.
#[derive(
    Clone, PartialEq, Eq, Debug, Hash, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
enum AccountKeySignature {
    /// Signature of `payload`, the protobuf encoding of the struct. Protobuf encoding is not
    /// canonical, so the encoding is kept: it is needed to verify the signature and to relay the
    /// struct unchanged. The struct itself is kept as well, and it has to match the encoding.
    Proto { payload: Vec<u8>, signature: Signature } = 0,
    /// Signature of the borsh encoding of the struct, preceded by its signature differentiator.
    Borsh(Signature) = 1,
}

impl AccountKeySignature {
    /// Signs `signed_bytes`, the encoding of the struct with `encoding`.
    fn new(encoding: Encoding, signed_bytes: Vec<u8>, signer: &ValidatorSigner) -> Self {
        let signature = signer.sign_bytes(&signed_bytes);
        match encoding {
            Encoding::Proto => Self::Proto { payload: signed_bytes, signature },
            Encoding::Borsh => Self::Borsh(signature),
        }
    }

    fn encoding(&self) -> Encoding {
        match self {
            Self::Proto { .. } => Encoding::Proto,
            Self::Borsh(_) => Encoding::Borsh,
        }
    }
}

// TODO(gprusak): this is effectively immutable, and we always pass it around
// in an Arc, so the Arc can be moved inside (except that constructing malformed
// SignedAccountData for tests may get a little tricky).
#[derive(
    PartialEq, Eq, Debug, Hash, Clone, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct SignedAccountData {
    account_data: VersionedAccountData,
    signature: AccountKeySignature,
}

impl std::ops::Deref for SignedAccountData {
    type Target = VersionedAccountData;
    fn deref(&self) -> &Self::Target {
        &self.account_data
    }
}

impl SignedAccountData {
    /// Encoding of the data covered by the signature.
    pub fn encoding(&self) -> Encoding {
        self.signature.encoding()
    }

    /// Size of the data covered by the signature, see `MAX_ACCOUNT_DATA_SIZE_BYTES`.
    pub fn signed_len(&self) -> usize {
        match &self.signature {
            AccountKeySignature::Proto { payload, .. } => payload.len(),
            AccountKeySignature::Borsh(_) => self.account_data.borsh_signed_bytes().len(),
        }
    }

    /// Verifies the signature with the account key, and that it covers the account data.
    /// Data signed in an encoding which `transition_config` doesn't accept is invalid.
    pub fn verify(&self, transition_config: &NetworkTransitionConfig) -> Result<(), ()> {
        if !transition_config.accepts_signed_encoding(self.encoding()) {
            return Err(());
        }
        let valid = match &self.signature {
            AccountKeySignature::Proto { payload, signature } => {
                // The signed protobuf bytes have to encode the account data.
                VersionedAccountData::from_proto_bytes(payload).ok().as_ref()
                    == Some(&self.account_data)
                    && signature.verify(payload, &self.account_key)
            }
            AccountKeySignature::Borsh(signature) => {
                signature.verify(&self.account_data.borsh_signed_bytes(), &self.account_key)
            }
        };
        if valid { Ok(()) } else { Err(()) }
    }
}

/// Proof that a given peer owns the account key.
/// Included in every handshake sent by a validator node.
#[derive(
    Clone, PartialEq, Eq, Debug, Hash, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct OwnedAccount {
    pub(crate) account_key: PublicKey,
    pub(crate) peer_id: PeerId,
    /// UTC timestamp in nanoseconds since the unix epoch, see `to_unix_nanos`.
    pub(crate) timestamp: u64,
}

impl OwnedAccount {
    /// Serializes OwnedAccount using `encoding` and signs it using `signer`.
    /// Panics if OwnedAccount.account_key doesn't match signer.public_key(),
    /// as this would likely be a bug.
    pub fn sign(self, signer: &ValidatorSigner, encoding: Encoding) -> SignedOwnedAccount {
        assert_eq!(
            self.account_key,
            signer.public_key(),
            "OwnedAccount.account_key doesn't match the signer's account_key"
        );
        let signed_bytes = match encoding {
            Encoding::Proto => proto::AccountKeyPayload::from(&self).write_to_bytes().unwrap(),
            Encoding::Borsh => self.borsh_signed_bytes(),
        };
        let signature = AccountKeySignature::new(encoding, signed_bytes, signer);
        SignedOwnedAccount { owned_account: self, signature }
    }

    /// Bytes signed in `AccountKeySignature::Borsh`.
    fn borsh_signed_bytes(&self) -> Vec<u8> {
        borsh::to_vec(&(OWNED_ACCOUNT_SIGNATURE_DIFFERENTIATOR, self)).unwrap()
    }
}

#[derive(
    Clone, PartialEq, Eq, Debug, Hash, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct SignedOwnedAccount {
    owned_account: OwnedAccount,
    signature: AccountKeySignature,
}

impl std::ops::Deref for SignedOwnedAccount {
    type Target = OwnedAccount;
    fn deref(&self) -> &Self::Target {
        &self.owned_account
    }
}

impl SignedOwnedAccount {
    /// Encoding of the data covered by the signature.
    pub fn encoding(&self) -> Encoding {
        self.signature.encoding()
    }

    /// Verifies the signature with the account key, and that it covers the owned account.
    /// An owned account signed in an encoding which `transition_config` doesn't accept is invalid.
    pub fn verify(&self, transition_config: &NetworkTransitionConfig) -> Result<(), ()> {
        if !transition_config.accepts_signed_encoding(self.encoding()) {
            return Err(());
        }
        let valid = match &self.signature {
            AccountKeySignature::Proto { payload, signature } => {
                // The signed protobuf bytes have to encode the owned account.
                OwnedAccount::from_proto_bytes(payload).ok().as_ref() == Some(&self.owned_account)
                    && signature.verify(payload, &self.account_key)
            }
            AccountKeySignature::Borsh(signature) => {
                signature.verify(&self.owned_account.borsh_signed_bytes(), &self.account_key)
            }
        };
        if valid { Ok(()) } else { Err(()) }
    }
}

#[derive(
    PartialEq, Eq, Clone, Debug, Default, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct RoutingTableUpdate {
    pub edges: Vec<Edge>,
}

impl RoutingTableUpdate {
    pub(crate) fn from_edges(edges: Vec<Edge>) -> Self {
        Self { edges }
    }
}

/// Structure representing handshake between peers.
#[derive(
    PartialEq, Eq, Clone, Debug, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct Handshake {
    /// Current protocol version.
    pub(crate) protocol_version: u32,
    /// Oldest supported protocol version.
    pub(crate) oldest_supported_version: u32,
    /// Sender's peer id.
    pub(crate) sender_peer_id: PeerId,
    /// Receiver's peer id.
    pub(crate) target_peer_id: PeerId,
    /// Sender's listening addr.
    pub(crate) sender_listen_port: Option<u16>,
    /// Peer's chain information.
    pub(crate) sender_chain_info: PeerChainInfoV2,
    /// Represents new `edge`. Contains only `none` and `Signature` from the sender.
    pub(crate) partial_edge_info: PartialEdgeInfo,
    /// Account owned by the sender.
    pub(crate) owned_account: Option<SignedOwnedAccount>,
}

#[derive(
    PartialEq,
    Eq,
    Clone,
    Debug,
    strum::IntoStaticStr,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum HandshakeFailureReason {
    ProtocolVersionMismatch { version: u32, oldest_supported_version: u32 } = 0,
    GenesisMismatch(GenesisId) = 1,
    InvalidTarget = 2,
}

/// See SyncAccountsData in network_protocol/network.proto.
#[derive(
    PartialEq, Eq, Clone, Debug, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct SyncAccountsData {
    pub accounts_data: Vec<Arc<SignedAccountData>>,
    pub requesting_full_sync: bool,
    pub incremental: bool,
}

/// Message sent to request a PeersResponse
#[derive(
    PartialEq, Eq, Clone, Debug, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct PeersRequest {
    /// Limits the number of peers to send back
    pub max_peers: Option<u32>,
    /// Limits the number of direct peers to send back
    pub max_direct_peers: Option<u32>,
}

/// Message sent as a response to PeersRequest
#[derive(
    PartialEq, Eq, Clone, Debug, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct PeersResponse {
    /// Peers drawn from the PeerStore of the responding node,
    /// which includes peers learned transitively from other peers
    pub peers: Vec<PeerInfo>,
    /// Peers directly connected to the responding node
    pub direct_peers: Vec<PeerInfo>,
}

/// Message sent when gracefully disconnecting from the other peer.
#[derive(
    PartialEq, Eq, Clone, Debug, BorshSerialize, BorshDeserialize, BorshDeserializeBounded,
)]
pub struct Disconnect {
    /// Advises the other peer to remove the connection from storage
    /// Used when it is not expected that a reconnect attempt would succeed
    pub remove_from_connection_store: bool,
}

/// Discriminants are part of the borsh encoding, don't reuse them.
#[derive(
    PartialEq,
    Eq,
    Clone,
    Debug,
    strum::IntoStaticStr,
    strum::EnumVariantNames,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
#[allow(clippy::large_enum_variant)]
pub enum PeerMessage {
    Tier1Handshake(Handshake) = 0,
    Tier2Handshake(Handshake) = 1,
    Tier3Handshake(Handshake) = 2,
    HandshakeFailure(PeerInfo, HandshakeFailureReason) = 3,
    /// When a failed nonce is used by some peer, this message is sent back as evidence.
    LastEdge(Edge) = 4,
    /// Contains accounts and edge information.
    SyncRoutingTable(RoutingTableUpdate) = 5,
    RequestUpdateNonce(PartialEdgeInfo) = 6,

    SyncAccountsData(SyncAccountsData) = 7,

    PeersRequest(PeersRequest) = 8,
    PeersResponse(PeersResponse) = 9,

    BlockHeadersRequest(Vec<CryptoHash>) = 10,
    BlockHeaders(Vec<Arc<BlockHeader>>) = 11,

    BlockRequest(CryptoHash) = 12,
    Block(Arc<Block>) = 13,
    OptimisticBlock(OptimisticBlock) = 14,

    Transaction(SignedTransaction) = 15,
    Routed(Box<RoutedMessage>) = 16,

    /// Gracefully disconnect from other peer.
    Disconnect(Disconnect) = 17,
    Challenge(Box<Challenge>) = 18,

    SyncSnapshotHosts(SyncSnapshotHosts) = 19,
    // State requests sent over a TIER3 connection opened by the requester.
    // The host sends the ack and the response over the same connection.
    StateRequestHeader(ShardId, CryptoHash) = 20,
    StateRequestPart(ShardId, CryptoHash, StatePartIndex) = 21,
    StateRequestAck(StateRequestAck) = 22,
    VersionedStateResponse(StateResponseInfo) = 23,

    EpochSyncRequest = 24,
    EpochSyncResponse(CompressedEpochSyncProof) = 25,
}

impl fmt::Display for PeerMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.msg_variant(), f)
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ParsePeerMessageError {
    #[error("ProtoDecode")]
    ProtoDecode(#[source] protobuf::Error),
    #[error("ProtoConv")]
    ProtoConv(#[source] proto_conv::ParsePeerMessageError),
    #[error("BorshDecode")]
    BorshDecode(#[from] io::Error),
    #[error("MissingHeader")]
    MissingHeader,
    #[error("DecodeMemoryLimitExceeded({kind:?})")]
    DecodeMemoryLimitExceeded {
        kind: PeerMessageKind,
        #[source]
        exceeded: LimitExceeded,
    },
}

#[derive(Debug)]
pub(crate) struct DecodedFrames {
    pub msg: PeerMessage,
    /// The header of a borsh-encoded message.
    pub header: Option<PeerMessageHeader>,
    /// The bytes charged by the bounded decode of a borsh-encoded body.
    pub charged_bytes: Option<usize>,
}

impl PeerMessage {
    /// Serializes a message using `encoding`.
    /// Both encodings carry the current Span's context: protobuf messages in the message itself,
    /// borsh messages in the header.
    pub(crate) fn serialize_with_encoding(&self, encoding: Encoding) -> PeerMessageFrames {
        match encoding {
            Encoding::Proto => {
                let mut msg = proto::PeerMessage::from(self);
                let cx = Span::current().context();
                msg.trace_context = inject_trace_context(&cx);
                PeerMessageFrames::proto(msg.write_to_bytes().unwrap())
            }
            Encoding::Borsh => {
                let trace_context = TraceContext::from_context(&Span::current().context());
                let header =
                    borsh::to_vec(&PeerMessageHeader::new(self.kind(), trace_context)).unwrap();
                PeerMessageFrames {
                    encoding: Encoding::Borsh,
                    header: Some(header),
                    body: borsh::to_vec(self).unwrap(),
                }
            }
        }
    }

    /// The body of a borsh-encoded message is decoded with the memory limit of the kind in its
    /// header. The caller compares that kind with the body only after decoding, so any body can
    /// be charged up to `limits.high_bytes`. A body over the limit of its header kind fails with
    /// `DecodeMemoryLimitExceeded`, even if it has a different kind from its header. It is dropped
    /// like any other body over its limit, and the connection stays open. Protobuf-encoded
    /// messages are not limited.
    pub(crate) fn deserialize_frames(
        frames: &PeerMessageFrames,
        limits: &DecodeMemoryLimits,
    ) -> Result<DecodedFrames, ParsePeerMessageError> {
        let span = tracing::trace_span!(target: "network", "deserialize").entered();
        match frames.encoding {
            Encoding::Proto => {
                let proto_msg: proto::PeerMessage =
                    proto::PeerMessage::parse_from_bytes(&frames.body)
                        .map_err(ParsePeerMessageError::ProtoDecode)?;
                if let Ok(extracted_span_context) = extract_span_context(&proto_msg.trace_context) {
                    span.clone().or_current().add_link(extracted_span_context);
                }
                let msg =
                    (&proto_msg).try_into().map_err(|err| ParsePeerMessageError::ProtoConv(err))?;
                Ok(DecodedFrames { msg, header: None, charged_bytes: None })
            }
            Encoding::Borsh => {
                let header =
                    frames.header.as_deref().ok_or(ParsePeerMessageError::MissingHeader)?;
                let header = PeerMessageHeader::try_from_slice(header)?;
                if let Some(span_context) = header.trace_context() {
                    span.clone().or_current().add_link(span_context.span_context());
                }
                let kind = header.kind();
                let mut budget = Budget::from_bytes(limits.limit_bytes(kind.decode_memory_tier()));
                let msg = PeerMessage::try_from_slice_bounded(&frames.body, &mut budget).map_err(
                    |err| match LimitExceeded::from_io_error(&err) {
                        Some(exceeded) => ParsePeerMessageError::DecodeMemoryLimitExceeded {
                            kind,
                            exceeded: *exceeded,
                        },
                        None => ParsePeerMessageError::BorshDecode(err),
                    },
                )?;
                Ok(DecodedFrames {
                    msg,
                    header: Some(header),
                    charged_bytes: Some(budget.used_bytes()),
                })
            }
        }
    }

    pub(crate) fn msg_variant(&self) -> &'static str {
        match self {
            PeerMessage::Routed(routed_msg) => routed_msg.body_variant(),
            _ => self.into(),
        }
    }

    /// Maximum allowed size (in bytes) of the encoded form of a message of this type.
    /// Incoming messages larger than this are dropped before being processed.
    pub(crate) fn max_size(&self) -> usize {
        self.kind().max_size()
    }
}

/// `TieredMessageBody` is used to distinguish between T1 and T2 messages.
/// T1 messages are sent over T1 connections and they are critical for the progress of the network.
/// T2 messages are sent over T2 connections and they are routed over multiple hops.
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum TieredMessageBody {
    T1(Box<T1MessageBody>) = 0,
    T2(Box<T2MessageBody>) = 1,
}

impl fmt::Debug for TieredMessageBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TieredMessageBody::T1(body) => write!(f, "T1({:?})", body),
            TieredMessageBody::T2(body) => write!(f, "T2({:?})", body),
        }
    }
}

impl TieredMessageBody {
    pub fn variant(&self) -> &'static str {
        match self {
            TieredMessageBody::T1(body) => (&(**body)).into(),
            TieredMessageBody::T2(body) => (&(**body)).into(),
        }
    }

    pub fn message_resend_count(&self) -> usize {
        match self {
            TieredMessageBody::T1(body) => body.message_resend_count(),
            TieredMessageBody::T2(body) => body.message_resend_count(),
        }
    }

    // Return true if we allow the message sent to our own account_id to be redirected back to us.
    // The default behavior is to drop all messages sent to our own account_id.
    // This is helpful in managing scenarios like sending chunk_endorsement to block_producer, where
    // we may be the block_producer.
    pub fn allow_sending_to_self(&self) -> bool {
        match self {
            TieredMessageBody::T1(body) => body.allow_sending_to_self(),
            TieredMessageBody::T2(body) => body.allow_sending_to_self(),
        }
    }

    pub fn must_arrive_on_route_back(&self) -> bool {
        match self {
            TieredMessageBody::T1(_) => false,
            TieredMessageBody::T2(body) => body.must_arrive_on_route_back(),
        }
    }

    pub fn requested_response_kind(&self) -> Option<RoutedResponseKind> {
        match self {
            TieredMessageBody::T1(_) => None,
            TieredMessageBody::T2(body) => body.requested_response_kind(),
        }
    }

    pub fn response_kind(&self) -> Option<RoutedResponseKind> {
        match self {
            TieredMessageBody::T1(_) => None,
            TieredMessageBody::T2(body) => body.response_kind(),
        }
    }

    pub fn from_routed(routed: RoutedMessageBody) -> Self {
        match routed {
            RoutedMessageBody::BlockApproval(approval) => {
                T1MessageBody::BlockApproval(approval).into()
            }
            RoutedMessageBody::ForwardTx(signed_transaction) => {
                T2MessageBody::ForwardTx(signed_transaction).into()
            }
            RoutedMessageBody::TxStatusRequest(account_id, crypto_hash) => {
                T2MessageBody::TxStatusRequest(account_id, crypto_hash).into()
            }
            RoutedMessageBody::TxStatusResponse(final_execution_outcome_view) => {
                T2MessageBody::TxStatusResponse(Box::new(final_execution_outcome_view)).into()
            }
            RoutedMessageBody::PartialEncodedChunkRequest(partial_encoded_chunk_request_msg) => {
                T2MessageBody::PartialEncodedChunkRequest(partial_encoded_chunk_request_msg).into()
            }
            RoutedMessageBody::PartialEncodedChunkResponse(partial_encoded_chunk_response_msg) => {
                T2MessageBody::PartialEncodedChunkResponse(partial_encoded_chunk_response_msg)
                    .into()
            }
            RoutedMessageBody::Ping(ping) => T2MessageBody::Ping(ping).into(),
            RoutedMessageBody::Pong(pong) => T2MessageBody::Pong(pong).into(),
            RoutedMessageBody::VersionedPartialEncodedChunk(partial_encoded_chunk) => {
                T1MessageBody::VersionedPartialEncodedChunk(Box::new(partial_encoded_chunk)).into()
            }
            RoutedMessageBody::PartialEncodedChunkForward(partial_encoded_chunk_forward_msg) => {
                T1MessageBody::PartialEncodedChunkForward(partial_encoded_chunk_forward_msg).into()
            }
            RoutedMessageBody::ChunkStateWitnessAck(chunk_state_witness_ack) => {
                T2MessageBody::ChunkStateWitnessAck(chunk_state_witness_ack).into()
            }
            RoutedMessageBody::PartialEncodedStateWitness(partial_encoded_state_witness) => {
                T1MessageBody::PartialEncodedStateWitness(partial_encoded_state_witness).into()
            }
            RoutedMessageBody::PartialEncodedStateWitnessForward(partial_encoded_state_witness) => {
                T1MessageBody::PartialEncodedStateWitnessForward(partial_encoded_state_witness)
                    .into()
            }
            RoutedMessageBody::VersionedChunkEndorsement(chunk_endorsement) => {
                T1MessageBody::VersionedChunkEndorsement(chunk_endorsement).into()
            }
            RoutedMessageBody::StatePartRequest(state_part_request) => {
                T2MessageBody::StatePartRequest(state_part_request).into()
            }
            RoutedMessageBody::ChunkContractAccesses(chunk_contract_accesses) => {
                T1MessageBody::ChunkContractAccesses(chunk_contract_accesses).into()
            }
            RoutedMessageBody::ContractCodeRequest(contract_code_request) => {
                T1MessageBody::ContractCodeRequest(contract_code_request).into()
            }
            RoutedMessageBody::ContractCodeResponse(contract_code_response) => {
                T1MessageBody::ContractCodeResponse(contract_code_response).into()
            }
            RoutedMessageBody::PartialEncodedContractDeploys(partial_encoded_contract_deploys) => {
                T2MessageBody::PartialEncodedContractDeploys(partial_encoded_contract_deploys)
                    .into()
            }
            RoutedMessageBody::StateHeaderRequest(state_header_request) => {
                T2MessageBody::StateHeaderRequest(state_header_request).into()
            }
            RoutedMessageBody::StateRequestAck(state_request_ack) => {
                T2MessageBody::StateRequestAck(state_request_ack).into()
            }
            RoutedMessageBody::SpicePartialData(spice_partial_data) => {
                T1MessageBody::SpicePartialData(spice_partial_data).into()
            }
            RoutedMessageBody::SpiceChunkEndorsement(chunk_endorsement) => {
                T1MessageBody::SpiceChunkEndorsement(chunk_endorsement).into()
            }
            RoutedMessageBody::SpiceDataRequest(request) => {
                T1MessageBody::SpiceDataRequest(request).into()
            }
            RoutedMessageBody::SpiceChunkContractAccesses(accesses) => {
                T1MessageBody::SpiceChunkContractAccesses(accesses).into()
            }
            RoutedMessageBody::SpiceContractCodeRequest(request) => {
                T1MessageBody::SpiceContractCodeRequest(request).into()
            }
            RoutedMessageBody::SpiceContractCodeResponse(response) => {
                T1MessageBody::SpiceContractCodeResponse(response).into()
            }
            RoutedMessageBody::VersionedPartialEncodedStateWitness(witness) => {
                T1MessageBody::VersionedPartialEncodedStateWitness(witness).into()
            }
            RoutedMessageBody::VersionedPartialEncodedStateWitnessForward(witness) => {
                T1MessageBody::VersionedPartialEncodedStateWitnessForward(witness).into()
            }
        }
    }
}

impl From<T1MessageBody> for TieredMessageBody {
    fn from(body: T1MessageBody) -> Self {
        TieredMessageBody::T1(Box::new(body))
    }
}

impl From<T2MessageBody> for TieredMessageBody {
    fn from(body: T2MessageBody) -> Self {
        TieredMessageBody::T2(Box::new(body))
    }
}

/// T1 messages are sent over T1 connections and they are critical for the progress of the network.
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    strum::IntoStaticStr,
    ProtocolSchema,
    Debug,
)]
#[cfg_attr(test, derive(strum::EnumVariantNames))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum T1MessageBody {
    BlockApproval(Approval) = 0,
    VersionedPartialEncodedChunk(Box<PartialEncodedChunk>) = 1,
    PartialEncodedChunkForward(PartialEncodedChunkForwardMsg) = 2,
    PartialEncodedStateWitness(PartialEncodedStateWitness) = 3,
    PartialEncodedStateWitnessForward(PartialEncodedStateWitness) = 4,
    VersionedChunkEndorsement(ChunkEndorsement) = 5,
    ChunkContractAccesses(ChunkContractAccesses) = 6,
    ContractCodeRequest(ContractCodeRequest) = 7,
    ContractCodeResponse(ContractCodeResponse) = 8,
    SpicePartialData(SpicePartialData) = 9,
    SpiceChunkEndorsement(SpiceChunkEndorsement) = 10,
    SpiceDataRequest(SpiceDataRequest) = 11,
    SpiceChunkContractAccesses(SpiceChunkContractAccesses) = 12,
    SpiceContractCodeRequest(SpiceContractCodeRequest) = 13,
    SpiceContractCodeResponse(SpiceContractCodeResponse) = 14,
    VersionedPartialEncodedStateWitness(VersionedPartialEncodedStateWitness) = 15,
    VersionedPartialEncodedStateWitnessForward(VersionedPartialEncodedStateWitness) = 16,
}

impl T1MessageBody {
    pub fn message_resend_count(&self) -> usize {
        match self {
            T1MessageBody::BlockApproval(_) | T1MessageBody::VersionedPartialEncodedChunk(_) => {
                IMPORTANT_MESSAGE_RESENT_COUNT
            }
            _ => 1,
        }
    }

    pub fn allow_sending_to_self(&self) -> bool {
        match self {
            T1MessageBody::PartialEncodedStateWitness(_)
            | T1MessageBody::PartialEncodedStateWitnessForward(_)
            | T1MessageBody::VersionedPartialEncodedStateWitness(_)
            | T1MessageBody::VersionedPartialEncodedStateWitnessForward(_)
            | T1MessageBody::VersionedChunkEndorsement(_) => true,
            _ => false,
        }
    }
}

// TODO(#1313): Use Box
/// T2 messages are sent over T2 connections and they are routed over multiple hops.
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    strum::IntoStaticStr,
    ProtocolSchema,
    Debug,
)]
#[cfg_attr(test, derive(strum::EnumVariantNames))]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum T2MessageBody {
    ForwardTx(TransactionEnvelope) = 0,
    TxStatusRequest(
        #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")] AccountId,
        CryptoHash,
    ) = 1,
    TxStatusResponse(Box<FinalExecutionOutcomeView>) = 2,
    PartialEncodedChunkRequest(PartialEncodedChunkRequestMsg) = 3,
    PartialEncodedChunkResponse(PartialEncodedChunkResponseMsg) = 4,
    /// Ping/Pong used for testing networking and routing.
    Ping(Ping) = 5,
    Pong(Pong) = 6,
    ChunkStateWitnessAck(ChunkStateWitnessAck) = 7,
    StatePartRequest(StatePartRequest) = 8,
    PartialEncodedContractDeploys(PartialEncodedContractDeploys) = 9,
    StateHeaderRequest(StateHeaderRequest) = 10,
    StateRequestAck(StateRequestAck) = 11,
    // Moved to T1
    // PartialEncodedChunkForward(PartialEncodedChunkForwardMsg) = 12,
}

/// The routed reply that answers a routed request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutedResponseKind {
    Pong,
    TxStatusResponse,
    PartialEncodedChunkResponse,
}

impl T2MessageBody {
    pub fn message_resend_count(&self) -> usize {
        1
    }

    pub fn allow_sending_to_self(&self) -> bool {
        false
    }

    /// A `TxStatusResponse` is the only routed reply whose payload is itself the answer:
    /// the receiver has no committed data to check it against, unlike a
    /// `PartialEncodedChunkResponse`, whose parts and receipts are verified against the
    /// locally stored chunk header. Its one sender addresses it to the route back hash of
    /// the `TxStatusRequest` that asked for it, so one addressed to our `PeerId` answers
    /// no request this node made.
    pub fn must_arrive_on_route_back(&self) -> bool {
        matches!(self, T2MessageBody::TxStatusResponse(_))
    }

    /// The reply this body asks for, when it is a request that expects one.
    pub fn requested_response_kind(&self) -> Option<RoutedResponseKind> {
        match self {
            T2MessageBody::Ping(_) => Some(RoutedResponseKind::Pong),
            T2MessageBody::TxStatusRequest(_, _) => Some(RoutedResponseKind::TxStatusResponse),
            T2MessageBody::PartialEncodedChunkRequest(_) => {
                Some(RoutedResponseKind::PartialEncodedChunkResponse)
            }
            _ => None,
        }
    }

    /// The reply this body is, when it is a reply.
    pub fn response_kind(&self) -> Option<RoutedResponseKind> {
        match self {
            T2MessageBody::Pong(_) => Some(RoutedResponseKind::Pong),
            T2MessageBody::TxStatusResponse(_) => Some(RoutedResponseKind::TxStatusResponse),
            T2MessageBody::PartialEncodedChunkResponse(_) => {
                Some(RoutedResponseKind::PartialEncodedChunkResponse)
            }
            _ => None,
        }
    }
}

// TODO(#1313): Use Box
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    PartialEq,
    Eq,
    Clone,
    strum::IntoStaticStr,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum RoutedMessageBody {
    BlockApproval(Approval) = 0,
    ForwardTx(TransactionEnvelope) = 1,
    TxStatusRequest(AccountId, CryptoHash) = 2,
    TxStatusResponse(FinalExecutionOutcomeView) = 3,
    PartialEncodedChunkRequest(PartialEncodedChunkRequestMsg) = 11,
    PartialEncodedChunkResponse(PartialEncodedChunkResponseMsg) = 12,
    /// Ping/Pong used for testing networking and routing.
    Ping(Ping) = 14,
    Pong(Pong) = 15,
    VersionedPartialEncodedChunk(PartialEncodedChunk) = 16,
    PartialEncodedChunkForward(PartialEncodedChunkForwardMsg) = 18,
    ChunkStateWitnessAck(ChunkStateWitnessAck) = 21,
    PartialEncodedStateWitness(PartialEncodedStateWitness) = 22,
    PartialEncodedStateWitnessForward(PartialEncodedStateWitness) = 23,
    VersionedChunkEndorsement(ChunkEndorsement) = 24,
    StatePartRequest(StatePartRequest) = 27,
    ChunkContractAccesses(ChunkContractAccesses) = 28,
    ContractCodeRequest(ContractCodeRequest) = 29,
    ContractCodeResponse(ContractCodeResponse) = 30,
    PartialEncodedContractDeploys(PartialEncodedContractDeploys) = 31,
    StateHeaderRequest(StateHeaderRequest) = 32,
    SpicePartialData(SpicePartialData) = 33,
    StateRequestAck(StateRequestAck) = 34,
    SpiceChunkEndorsement(SpiceChunkEndorsement) = 35,
    SpiceDataRequest(SpiceDataRequest) = 36,
    SpiceChunkContractAccesses(SpiceChunkContractAccesses) = 37,
    SpiceContractCodeRequest(SpiceContractCodeRequest) = 38,
    SpiceContractCodeResponse(SpiceContractCodeResponse) = 39,
    VersionedPartialEncodedStateWitness(VersionedPartialEncodedStateWitness) = 40,
    VersionedPartialEncodedStateWitnessForward(VersionedPartialEncodedStateWitness) = 41,
}

impl RoutedMessageBody {
    // Return the number of times this message should be sent.
    // In routing logics, we send important messages multiple times to minimize the risk that they are lost
    pub fn message_resend_count(&self) -> usize {
        match self {
            // These messages are important because they are critical for block and chunk production,
            // and lost messages cannot be requested again.
            RoutedMessageBody::BlockApproval(_)
            | RoutedMessageBody::VersionedPartialEncodedChunk(_) => IMPORTANT_MESSAGE_RESENT_COUNT,
            // Default value is sending just once.
            _ => 1,
        }
    }

    // Return true if we allow the message sent to our own account_id to be redirected back to us.
    // The default behavior is to drop all messages sent to our own account_id.
    // This is helpful in managing scenarios like sending chunk_endorsement to block_producer, where
    // we may be the block_producer.
    pub fn allow_sending_to_self(&self) -> bool {
        match self {
            RoutedMessageBody::PartialEncodedStateWitness(_)
            | RoutedMessageBody::PartialEncodedStateWitnessForward(_)
            | RoutedMessageBody::VersionedPartialEncodedStateWitness(_)
            | RoutedMessageBody::VersionedPartialEncodedStateWitnessForward(_)
            | RoutedMessageBody::VersionedChunkEndorsement(_) => true,
            _ => false,
        }
    }
}

impl fmt::Debug for RoutedMessageBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RoutedMessageBody::BlockApproval(approval) => write!(
                f,
                "Approval({}, {}, {:?})",
                approval.target_height, approval.account_id, approval.inner
            ),
            RoutedMessageBody::ForwardTx(tx) => write!(f, "tx {}", tx.get_hash()),
            RoutedMessageBody::TxStatusRequest(account_id, hash) => {
                write!(f, "TxStatusRequest({}, {})", account_id, hash)
            }
            RoutedMessageBody::TxStatusResponse(response) => {
                write!(f, "TxStatusResponse({})", response.transaction.id())
            }
            RoutedMessageBody::PartialEncodedChunkRequest(request) => {
                write!(f, "PartialChunkRequest({:?}, {:?})", request.chunk_hash, request.part_ords)
            }
            RoutedMessageBody::PartialEncodedChunkResponse(response) => write!(
                f,
                "PartialChunkResponse({:?}, {:?})",
                response.chunk_hash,
                response.parts.iter().map(|p| p.part_ord).collect::<Vec<_>>()
            ),
            RoutedMessageBody::VersionedPartialEncodedChunk(_) => {
                write!(f, "VersionedPartialEncodedChunk(?)")
            }
            RoutedMessageBody::PartialEncodedChunkForward(forward) => write!(
                f,
                "PartialChunkForward({:?}, {:?})",
                forward.chunk_hash,
                forward.parts.iter().map(|p| p.part_ord).collect::<Vec<_>>(),
            ),
            RoutedMessageBody::Ping(_) => write!(f, "Ping"),
            RoutedMessageBody::Pong(_) => write!(f, "Pong"),
            RoutedMessageBody::ChunkStateWitnessAck(ack, ..) => {
                f.debug_tuple("ChunkStateWitnessAck").field(&ack.chunk_hash).finish()
            }
            RoutedMessageBody::PartialEncodedStateWitness(_) => {
                write!(f, "PartialEncodedStateWitness")
            }
            RoutedMessageBody::PartialEncodedStateWitnessForward(_) => {
                write!(f, "PartialEncodedStateWitnessForward")
            }
            RoutedMessageBody::VersionedChunkEndorsement(_) => {
                write!(f, "VersionedChunkEndorsement")
            }
            RoutedMessageBody::StatePartRequest(request) => write!(
                f,
                "StatePartRequest(sync_hash={:?}, shard_id={:?}, part_idx={:?})",
                request.sync_hash, request.shard_id, request.part_idx,
            ),
            RoutedMessageBody::ChunkContractAccesses(accesses) => {
                write!(f, "ChunkContractAccesses(code_hashes={:?})", accesses.contracts())
            }
            RoutedMessageBody::ContractCodeRequest(request) => {
                write!(f, "ContractCodeRequest(code_hashes={:?})", request.contracts())
            }
            RoutedMessageBody::ContractCodeResponse(_) => write!(f, "ContractCodeResponse",),
            RoutedMessageBody::PartialEncodedContractDeploys(deploys) => {
                write!(f, "PartialEncodedContractDeploys(part={:?})", deploys.part())
            }
            RoutedMessageBody::StateHeaderRequest(request) => write!(
                f,
                "StateHeaderRequest(sync_hash={:?}, shard_id={:?})",
                request.sync_hash, request.shard_id,
            ),
            RoutedMessageBody::StateRequestAck(ack) => write!(
                f,
                "StateRequestAck(sync_hash={:?}, shard_id={:?}, part_or_header={:?}, body={:?})",
                ack.sync_hash, ack.shard_id, ack.part_or_header, ack.body,
            ),
            RoutedMessageBody::SpicePartialData(spice_partial_data) => write!(
                f,
                "SpicePartialData(block_hash={:?}, sender={:?})",
                spice_partial_data.block_hash(),
                spice_partial_data.sender(),
            ),
            RoutedMessageBody::SpiceChunkEndorsement(_) => {
                write!(f, "SpiceChunkEndorsement")
            }
            RoutedMessageBody::SpiceDataRequest(request) => {
                write!(f, "SpiceDataRequest({:?})", request)
            }
            RoutedMessageBody::SpiceChunkContractAccesses(accesses) => {
                write!(f, "SpiceChunkContractAccesses(code_hashes={:?})", accesses.contracts())
            }
            RoutedMessageBody::SpiceContractCodeRequest(request) => {
                write!(f, "SpiceContractCodeRequest(code_hashes={:?})", request.contracts())
            }
            RoutedMessageBody::SpiceContractCodeResponse(response) => {
                write!(f, "SpiceContractCodeResponse(chunk_id={:?})", response.chunk_id())
            }
            RoutedMessageBody::VersionedPartialEncodedStateWitness(_) => {
                write!(f, "VersionedPartialEncodedStateWitness")
            }
            RoutedMessageBody::VersionedPartialEncodedStateWitnessForward(_) => {
                write!(f, "VersionedPartialEncodedStateWitnessForward")
            }
        }
    }
}

impl From<TieredMessageBody> for RoutedMessageBody {
    fn from(tiered: TieredMessageBody) -> Self {
        match tiered {
            TieredMessageBody::T1(body) => match *body {
                T1MessageBody::BlockApproval(approval) => {
                    RoutedMessageBody::BlockApproval(approval)
                }
                T1MessageBody::VersionedPartialEncodedChunk(partial_encoded_chunk) => {
                    RoutedMessageBody::VersionedPartialEncodedChunk(*partial_encoded_chunk)
                }
                T1MessageBody::PartialEncodedChunkForward(partial_encoded_chunk_forward_msg) => {
                    RoutedMessageBody::PartialEncodedChunkForward(partial_encoded_chunk_forward_msg)
                }
                T1MessageBody::PartialEncodedStateWitness(partial_encoded_state_witness) => {
                    RoutedMessageBody::PartialEncodedStateWitness(partial_encoded_state_witness)
                }
                T1MessageBody::PartialEncodedStateWitnessForward(partial_encoded_state_witness) => {
                    RoutedMessageBody::PartialEncodedStateWitnessForward(
                        partial_encoded_state_witness,
                    )
                }
                T1MessageBody::VersionedChunkEndorsement(chunk_endorsement) => {
                    RoutedMessageBody::VersionedChunkEndorsement(chunk_endorsement)
                }
                T1MessageBody::ChunkContractAccesses(chunk_contract_accesses) => {
                    RoutedMessageBody::ChunkContractAccesses(chunk_contract_accesses)
                }
                T1MessageBody::ContractCodeRequest(contract_code_request) => {
                    RoutedMessageBody::ContractCodeRequest(contract_code_request)
                }
                T1MessageBody::ContractCodeResponse(contract_code_response) => {
                    RoutedMessageBody::ContractCodeResponse(contract_code_response)
                }
                T1MessageBody::SpicePartialData(spice_partial_data) => {
                    RoutedMessageBody::SpicePartialData(spice_partial_data)
                }
                T1MessageBody::SpiceChunkEndorsement(chunk_endorsement) => {
                    RoutedMessageBody::SpiceChunkEndorsement(chunk_endorsement)
                }
                T1MessageBody::SpiceDataRequest(request) => {
                    RoutedMessageBody::SpiceDataRequest(request)
                }
                T1MessageBody::SpiceChunkContractAccesses(accesses) => {
                    RoutedMessageBody::SpiceChunkContractAccesses(accesses)
                }
                T1MessageBody::SpiceContractCodeRequest(request) => {
                    RoutedMessageBody::SpiceContractCodeRequest(request)
                }
                T1MessageBody::SpiceContractCodeResponse(response) => {
                    RoutedMessageBody::SpiceContractCodeResponse(response)
                }
                T1MessageBody::VersionedPartialEncodedStateWitness(witness) => {
                    RoutedMessageBody::VersionedPartialEncodedStateWitness(witness)
                }
                T1MessageBody::VersionedPartialEncodedStateWitnessForward(witness) => {
                    RoutedMessageBody::VersionedPartialEncodedStateWitnessForward(witness)
                }
            },
            TieredMessageBody::T2(body) => match *body {
                T2MessageBody::ForwardTx(signed_transaction) => {
                    RoutedMessageBody::ForwardTx(signed_transaction)
                }
                T2MessageBody::TxStatusRequest(account_id, crypto_hash) => {
                    RoutedMessageBody::TxStatusRequest(account_id, crypto_hash)
                }
                T2MessageBody::TxStatusResponse(final_execution_outcome_view) => {
                    RoutedMessageBody::TxStatusResponse(*final_execution_outcome_view)
                }
                T2MessageBody::PartialEncodedChunkRequest(partial_encoded_chunk_request_msg) => {
                    RoutedMessageBody::PartialEncodedChunkRequest(partial_encoded_chunk_request_msg)
                }
                T2MessageBody::PartialEncodedChunkResponse(partial_encoded_chunk_response_msg) => {
                    RoutedMessageBody::PartialEncodedChunkResponse(
                        partial_encoded_chunk_response_msg,
                    )
                }
                T2MessageBody::Ping(ping) => RoutedMessageBody::Ping(ping),
                T2MessageBody::Pong(pong) => RoutedMessageBody::Pong(pong),
                T2MessageBody::ChunkStateWitnessAck(chunk_state_witness_ack) => {
                    RoutedMessageBody::ChunkStateWitnessAck(chunk_state_witness_ack)
                }
                T2MessageBody::StatePartRequest(state_part_request) => {
                    RoutedMessageBody::StatePartRequest(state_part_request)
                }
                T2MessageBody::PartialEncodedContractDeploys(partial_encoded_contract_deploys) => {
                    RoutedMessageBody::PartialEncodedContractDeploys(
                        partial_encoded_contract_deploys,
                    )
                }
                T2MessageBody::StateHeaderRequest(state_header_request) => {
                    RoutedMessageBody::StateHeaderRequest(state_header_request)
                }
                T2MessageBody::StateRequestAck(state_request_ack) => {
                    RoutedMessageBody::StateRequestAck(state_request_ack)
                }
            },
        }
    }
}

/// Routed message as encoded in the protobuf `routed` field, the only wire format for routed
/// messages. It is deliberately not a variant of `RoutedMessage`, so it cannot be received over
/// borsh.
#[derive(
    borsh::BorshSerialize, borsh::BorshDeserialize, PartialEq, Eq, Clone, Debug, ProtocolSchema,
)]
pub struct RoutedMessageV1 {
    /// Peer id which is directed this message.
    /// If `target` is hash, this a message should be routed back.
    pub target: PeerIdOrHash,
    /// Original sender of this message
    pub author: PeerId,
    /// Signature from the author of the message. If this signature is invalid we should ban
    /// last sender of this message. If the message is invalid we should ben author of the message.
    pub signature: Signature,
    /// Time to live for this message. After passing through a hop this number should be
    /// decreased by 1. If this number is 0, drop this message.
    pub ttl: u8,
    /// Message
    pub body: RoutedMessageBody,
}

/// Contains the body as a `TieredMessageBody` instead of `RoutedMessageBody`.
/// All other fields are the same as in previous versions.
#[derive(
    BorshDeserialize,
    BorshDeserializeBounded,
    BorshSerialize,
    PartialEq,
    Eq,
    Clone,
    Debug,
    ProtocolSchema,
)]
pub struct RoutedMessageV3 {
    /// Peer id to which this message is directed.
    /// If `target` is hash, this message should be routed back.
    pub target: PeerIdOrHash,
    /// Original sender of this message
    pub author: PeerId,
    /// Time to live for this message. After passing through a hop this number should be
    /// decreased by 1. If this number is 0, drop this message.
    pub ttl: u8,
    /// Message
    pub body: TieredMessageBody,
    /// Signature from `author` over `target`, `author` and `body`.
    pub signature: Signature,
    /// The time the Routed message was created by `author`, in nanoseconds since the unix epoch.
    pub created_at: Option<i64>,
    /// Number of peers this routed message traveled through.
    /// Doesn't include the peers that are the source and the destination of the message.
    pub num_hops: u32,
}

impl RoutedMessageV3 {
    pub fn hash_tiered(&self) -> CryptoHash {
        let routed = RoutedMessageBody::from(self.body.clone());
        CryptoHash::hash_borsh(RoutedMessageNoSignature {
            target: &self.target,
            author: &self.author,
            body: &routed,
        })
    }

    pub fn verify(&self) -> bool {
        self.signature.verify(self.hash_tiered().as_ref(), self.author.public_key())
    }

    pub fn expect_response(&self) -> bool {
        self.body.requested_response_kind().is_some()
    }

    /// Return true if ttl is positive after decreasing ttl by one, false otherwise.
    pub fn decrease_ttl(&mut self) -> bool {
        self.ttl = self.ttl.saturating_sub(1);
        self.ttl > 0
    }
}

impl From<RoutedMessageV3> for RoutedMessage {
    fn from(msg: RoutedMessageV3) -> Self {
        RoutedMessage::V3(msg)
    }
}

/// RoutedMessage represent a package that will travel the network towards a specific peer id.
/// It contains the peer_id and signature from the original sender. Every intermediate peer in the
/// route must verify that this signature is valid otherwise previous sender of this package should
/// be banned. If the final receiver of this package finds that the body is invalid the original
/// sender of the package should be banned instead.
/// If target is hash, it is a message that should be routed back using the same path used to route
/// the request in first place. It is the hash of the request message.
#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum RoutedMessage {
    V3(RoutedMessageV3) = 2,
}

impl RoutedMessage {
    pub fn build_hash(
        target: &PeerIdOrHash,
        source: &PeerId,
        body: &RoutedMessageBody,
    ) -> CryptoHash {
        CryptoHash::hash_borsh(RoutedMessageNoSignature { target, author: source, body })
    }

    pub fn target(&self) -> &PeerIdOrHash {
        match self {
            RoutedMessage::V3(msg) => &msg.target,
        }
    }

    pub fn signature(&self) -> &Signature {
        match self {
            RoutedMessage::V3(msg) => &msg.signature,
        }
    }

    pub fn author(&self) -> &PeerId {
        match self {
            RoutedMessage::V3(msg) => &msg.author,
        }
    }

    pub fn body(&self) -> &TieredMessageBody {
        match self {
            RoutedMessage::V3(msg) => &msg.body,
        }
    }

    pub fn body_owned(self) -> TieredMessageBody {
        match self {
            RoutedMessage::V3(msg) => msg.body,
        }
    }

    pub fn created_at(&self) -> Option<i64> {
        match self {
            RoutedMessage::V3(msg) => msg.created_at,
        }
    }

    pub fn num_hops(&self) -> u32 {
        match self {
            RoutedMessage::V3(msg) => msg.num_hops,
        }
    }

    pub fn num_hops_mut(&mut self) -> &mut u32 {
        match self {
            RoutedMessage::V3(msg) => &mut msg.num_hops,
        }
    }

    pub fn hash(&self) -> CryptoHash {
        match self {
            RoutedMessage::V3(msg) => msg.hash_tiered(),
        }
    }

    pub fn verify(&self) -> bool {
        match self {
            RoutedMessage::V3(msg) => msg.verify(),
        }
    }

    pub fn expect_response(&self) -> bool {
        match self {
            RoutedMessage::V3(msg) => msg.expect_response(),
        }
    }

    /// Return true if ttl is positive after decreasing ttl by one, false otherwise.
    pub fn decrease_ttl(&mut self) -> bool {
        match self {
            RoutedMessage::V3(msg) => msg.decrease_ttl(),
        }
    }

    pub fn body_variant(&self) -> &'static str {
        match self {
            RoutedMessage::V3(msg) => msg.body.variant(),
        }
    }

    pub fn ttl(&self) -> u8 {
        match self {
            RoutedMessage::V3(msg) => msg.ttl,
        }
    }
}

#[derive(borsh::BorshSerialize, PartialEq, Eq, Clone, Debug)]
struct RoutedMessageNoSignature<'a> {
    target: &'a PeerIdOrHash,
    author: &'a PeerId,
    body: &'a RoutedMessageBody,
}

#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    Hash,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum PeerIdOrHash {
    PeerId(PeerId) = 0,
    Hash(CryptoHash) = 1,
}

/// Message for chunk part owners to forward their parts to validators tracking that shard.
/// This reduces the number of requests a node tracking a shard needs to send to obtain enough
/// parts to reconstruct the message (in the best case no such requests are needed).
#[derive(
    Clone,
    Debug,
    Eq,
    PartialEq,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct PartialEncodedChunkForwardMsg {
    pub chunk_hash: ChunkHash,
    pub inner_header_hash: CryptoHash,
    pub merkle_root: CryptoHash,
    pub signature: Signature,
    pub prev_block_hash: CryptoHash,
    pub height_created: BlockHeight,
    pub shard_id: ShardId,
    pub parts: Vec<PartialEncodedChunkPart>,
}

/// Test code that someone become part of our protocol?
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    Hash,
    ProtocolSchema,
)]
pub struct Ping {
    pub nonce: u64,
    pub source: PeerId,
}

/// Test code that someone become part of our protocol?
#[derive(
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    PartialEq,
    Eq,
    Clone,
    Debug,
    Hash,
    ProtocolSchema,
)]
pub struct Pong {
    pub nonce: u64,
    pub source: PeerId,
}

impl PartialEncodedChunkForwardMsg {
    pub fn from_header_and_parts(
        header: &ShardChunkHeader,
        parts: Vec<PartialEncodedChunkPart>,
    ) -> Self {
        Self {
            chunk_hash: header.chunk_hash().clone(),
            inner_header_hash: header.inner_header_hash(),
            merkle_root: *header.encoded_merkle_root(),
            signature: header.signature().clone(),
            prev_block_hash: *header.prev_block_hash(),
            height_created: header.height_created(),
            shard_id: header.shard_id(),
            parts,
        }
    }

    pub fn is_valid_hash(&self) -> bool {
        let correct_hash = combine_hash(&self.inner_header_hash, &self.merkle_root);
        ChunkHash(correct_hash) == self.chunk_hash
    }
}

#[derive(
    Clone,
    Debug,
    Eq,
    PartialEq,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct PartialEncodedChunkRequestMsg {
    pub chunk_hash: ChunkHash,
    pub part_ords: Vec<u64>,
    pub tracking_shards: HashSet<ShardId>,
}

#[derive(
    Clone,
    Debug,
    Eq,
    PartialEq,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct PartialEncodedChunkResponseMsg {
    pub chunk_hash: ChunkHash,
    pub parts: Vec<PartialEncodedChunkPart>,
    pub receipts: Vec<ReceiptProof>,
}

#[derive(
    PartialEq,
    Eq,
    Clone,
    Debug,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct StateResponseInfoV1 {
    pub shard_id: ShardId,
    pub sync_hash: CryptoHash,
    pub state_response: ShardStateSyncResponseV1,
}

#[derive(
    PartialEq,
    Eq,
    Clone,
    Debug,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct StateResponseInfoV2 {
    pub shard_id: ShardId,
    pub sync_hash: CryptoHash,
    pub state_response: ShardStateSyncResponse,
}

#[derive(
    PartialEq,
    Eq,
    Clone,
    Debug,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum StateResponseInfo {
    V1(Box<StateResponseInfoV1>) = 0,
    V2(Box<StateResponseInfoV2>) = 1,
}

impl StateResponseInfo {
    pub fn shard_id(&self) -> ShardId {
        match self {
            Self::V1(info) => info.shard_id,
            Self::V2(info) => info.shard_id,
        }
    }

    pub fn sync_hash(&self) -> CryptoHash {
        match self {
            Self::V1(info) => info.sync_hash,
            Self::V2(info) => info.sync_hash,
        }
    }

    pub fn part_idx(&self) -> Option<StatePartIndex> {
        match self {
            Self::V1(info) => info.state_response.part_idx(),
            Self::V2(info) => info.state_response.part_idx(),
        }
    }

    pub fn payload_length(&self) -> Option<usize> {
        match self {
            Self::V1(info) => info.state_response.payload_length(),
            Self::V2(info) => info.state_response.payload_length(),
        }
    }

    pub fn take_state_response(self) -> ShardStateSyncResponse {
        match self {
            Self::V1(info) => ShardStateSyncResponse::V1(info.state_response),
            Self::V2(info) => info.state_response,
        }
    }
}

pub(crate) struct RawRoutedMessage {
    pub target: PeerIdOrHash,
    pub body: TieredMessageBody,
}

impl RawRoutedMessage {
    /// Add signature to the message.
    /// Panics if the target is an AccountId instead of a PeerId.
    pub fn sign(
        self,
        node_key: &near_crypto::SecretKey,
        routed_message_ttl: u8,
        now: Option<time::Utc>,
    ) -> RoutedMessage {
        let author = PeerId::new(node_key.public_key());
        let body = RoutedMessageBody::from(self.body.clone());
        let hash = RoutedMessage::build_hash(&self.target, &author, &body);
        let signature = node_key.sign(hash.as_ref());
        RoutedMessage::V3(RoutedMessageV3 {
            target: self.target,
            author,
            signature,
            ttl: routed_message_ttl,
            body: self.body,
            created_at: now.map(to_unix_nanos_i64),
            num_hops: 0,
        })
    }
}
