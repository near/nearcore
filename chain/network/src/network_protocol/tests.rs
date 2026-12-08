use super::*;
use crate::config::DecodeMemoryLimits;
use crate::network_protocol::PeersResponse;
use crate::network_protocol::testonly as data;
use crate::network_protocol::{RoutedMessage, RoutedMessageBody};
use crate::testonly::{Rng, make_rng};
use crate::types::{Disconnect, HandshakeFailureReason, PeerMessage};
use crate::types::{PartialEncodedChunkRequestMsg, PartialEncodedChunkResponseMsg};
use anyhow::{Context as _, bail};
use assert_matches::assert_matches;
use itertools::Itertools as _;
use near_async::time;
use near_crypto::{
    InMemorySigner, KeyType, ML_DSA_65_PUBLIC_KEY_LENGTH, ML_DSA_65_SIGNATURE_LENGTH,
};
use near_primitives::action::delegate::{DelegateAction, NonDelegateAction, SignedDelegateAction};
use near_primitives::action::{Action, TransferAction};
use near_primitives::challenge::{BlockDoubleSign, ChallengeBody};
use near_primitives::network::PeerId;
use near_primitives::receipt::Receipt;
use near_primitives::sharding::ShardProof;
use near_primitives::state_sync::{PartOrHeader, StateRequestAckBody};
use near_primitives::test_utils::{
    assert_bounded_decode_matches_plain, assert_bounded_decode_matches_plain_on_truncations,
};
use near_primitives::transaction::{EccTransaction, ExecutionOutcomeWithIdAndProof};
use near_primitives::types::Balance;
use near_primitives::universal_state_init::RawStateInit;
use near_primitives::version::PROTOCOL_VERSION;
use near_primitives::views::{
    EccTransactionView, FinalExecutionOutcomeView, FinalExecutionStatus, TransactionEnvelopeView,
};
use rand::Rng as _;

#[test]
fn deduplicate_edges() {
    let mut rng = make_rng(19385389);
    let rng = &mut rng;
    let a = data::make_secret_key(rng);
    let b = data::make_secret_key(rng);
    let c = data::make_secret_key(rng);
    let ab1 = data::make_edge(&a, &b, 1);
    let ab3 = data::make_edge(&a, &b, 3);
    let ab5 = data::make_edge(&a, &b, 5);
    let ac7 = data::make_edge(&a, &c, 7);
    let ac9 = data::make_edge(&a, &c, 9);
    let bc1 = data::make_edge(&b, &c, 1);
    let mut want = vec![ab5.clone(), ac9.clone(), bc1.clone()];
    want.sort_by_key(|e| e.key().clone());
    let input = [ab1, ab3, ab5, ac7, ac9, bc1];
    for p in input.iter().permutations(input.len()) {
        let mut got = Edge::deduplicate(p.into_iter().cloned().collect());
        got.sort_by_key(|e| e.key().clone());
        assert_eq!(got, want);
    }
}

#[test]
fn bad_account_data_size() {
    let mut rng = make_rng(19385389);
    let clock = time::FakeClock::default();
    // rule of thumb: 1000x IPv6 should be considered too much.
    let signer = data::make_validator_signer(&mut rng);

    let ad = VersionedAccountData {
        data: AccountData {
            proxies: (0..1000)
                .map(|_| {
                    let ip = data::make_ipv6(&mut rng);
                    data::make_peer_addr(&mut rng, ip)
                })
                .collect(),
            peer_id: data::make_peer_id(&mut rng),
        },
        account_key: signer.public_key(),
        version: rng.r#gen(),
        timestamp: to_unix_nanos(clock.now_utc()),
    };
    let signer = signer.into();
    for encoding in ENCODINGS {
        assert!(ad.clone().sign(&signer, encoding).is_err());
    }
}

const ENCODINGS: [Encoding; 2] = [Encoding::Proto, Encoding::Borsh];

/// Accepts structs signed in either encoding.
const ACCEPT_BOTH: NetworkTransitionConfig = NetworkTransitionConfig::RELEASE_2_15;

/// Messages with signed structs survive a round trip, whichever encoding was used to sign the
/// structs. Borsh-signed structs are sent only in borsh-encoded messages.
#[test]
fn serialize_deserialize_signed_structs() {
    let mut rng = make_rng(39521947542);
    let mut clock = time::FakeClock::default();
    let chain = data::Chain::make(&mut clock, &mut rng, 12);
    for signed_encoding in ENCODINGS {
        let mut handshake = data::make_handshake(&mut rng, &chain);
        let signer = data::make_validator_signer(&mut rng);
        let owned_account = data::make_signed_owned_account(
            &signer,
            &clock.clock(),
            handshake.sender_peer_id.clone(),
            signed_encoding,
        );
        assert_eq!(owned_account.encoding(), signed_encoding);
        owned_account.verify(&ACCEPT_BOTH).unwrap();
        handshake.owned_account = Some(owned_account);

        let accounts_data = (0..4)
            .map(|_| {
                Arc::new(data::make_signed_account_data(&mut rng, &clock.clock(), signed_encoding))
            })
            .collect::<Vec<_>>();
        for d in &accounts_data {
            assert_eq!(d.encoding(), signed_encoding);
            d.verify(&ACCEPT_BOTH).unwrap();
        }

        let msgs = [
            PeerMessage::Tier1Handshake(handshake),
            PeerMessage::SyncAccountsData(SyncAccountsData {
                accounts_data,
                incremental: true,
                requesting_full_sync: true,
            }),
        ];
        for encoding in ENCODINGS {
            // Borsh-signed structs can't be expressed in protobuf messages, see
            // `proto_omits_borsh_signed_account_data`.
            if signed_encoding == Encoding::Borsh && encoding == Encoding::Proto {
                continue;
            }
            for m in &msgs {
                let m2 = PeerMessage::deserialize_frames(
                    &m.serialize_with_encoding(encoding),
                    &DecodeMemoryLimits::default(),
                )
                .with_context(|| format!("{m}, encoding={encoding:?}, signed={signed_encoding:?}"))
                .unwrap()
                .msg;
                assert_eq!(*m, m2);
                // The signed structs are still valid after the round trip.
                match m2 {
                    PeerMessage::Tier1Handshake(h) => {
                        h.owned_account.unwrap().verify(&ACCEPT_BOTH).unwrap()
                    }
                    PeerMessage::SyncAccountsData(msg) => {
                        for d in msg.accounts_data {
                            d.verify(&ACCEPT_BOTH).unwrap();
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
    }
}

/// AccountData signed over its borsh encoding can't be expressed in protobuf (and nodes which
/// support only protobuf couldn't verify it anyway), so the protobuf encoding omits it.
#[test]
fn proto_omits_borsh_signed_account_data() {
    let mut rng = make_rng(39521947542);
    let clock = time::FakeClock::default();
    let proto_signed =
        Arc::new(data::make_signed_account_data(&mut rng, &clock.clock(), Encoding::Proto));
    let borsh_signed =
        Arc::new(data::make_signed_account_data(&mut rng, &clock.clock(), Encoding::Borsh));
    let msg = PeerMessage::SyncAccountsData(SyncAccountsData {
        accounts_data: vec![proto_signed.clone(), borsh_signed],
        incremental: true,
        requesting_full_sync: false,
    });
    let got = PeerMessage::deserialize_frames(
        &msg.serialize_with_encoding(Encoding::Proto),
        &DecodeMemoryLimits::default(),
    )
    .unwrap()
    .msg;
    assert_eq!(
        got,
        PeerMessage::SyncAccountsData(SyncAccountsData {
            accounts_data: vec![proto_signed],
            incremental: true,
            requesting_full_sync: false,
        })
    );
}

/// A protobuf-signed struct is sent together with the signed protobuf bytes, so verifying it
/// checks that both match. A borsh-signed struct is verified against its borsh encoding,
/// preceded by a signature differentiator.
#[test]
fn verify_signed_structs() {
    let mut rng = make_rng(39521947542);
    let clock = time::FakeClock::default();
    for encoding in ENCODINGS {
        let signed = data::make_signed_account_data(&mut rng, &clock.clock(), encoding);
        signed.verify(&ACCEPT_BOTH).unwrap();
        let got = SignedAccountData::try_from_slice(&borsh::to_vec(&signed).unwrap()).unwrap();
        assert_eq!(got, signed);
        got.verify(&ACCEPT_BOTH).unwrap();
        // The signature covers the struct. In case of a protobuf signature, the signed bytes
        // no longer match the changed struct.
        let mut changed = signed;
        changed.account_data.version += 1;
        assert!(changed.verify(&ACCEPT_BOTH).is_err(), "{encoding:?}");

        let peer_id = data::make_peer_id(&mut rng);
        let signer = data::make_validator_signer(&mut rng);
        let signed = data::make_signed_owned_account(&signer, &clock.clock(), peer_id, encoding);
        signed.verify(&ACCEPT_BOTH).unwrap();
        let got = SignedOwnedAccount::try_from_slice(&borsh::to_vec(&signed).unwrap()).unwrap();
        assert_eq!(got, signed);
        got.verify(&ACCEPT_BOTH).unwrap();
        let mut changed = signed;
        changed.owned_account.timestamp += 1;
        assert!(changed.verify(&ACCEPT_BOTH).is_err(), "{encoding:?}");
    }

    // A struct signed in an encoding which is not accepted is invalid.
    let cases = [
        (NetworkTransitionConfig::PROTOBUF_ONLY, true, false),
        (NetworkTransitionConfig::RELEASE_2_15, true, true),
        (NetworkTransitionConfig::RELEASE_2_16, true, true),
        (NetworkTransitionConfig::RELEASE_2_17, false, true),
    ];
    for (transition, accepts_proto, accepts_borsh) in cases {
        for (encoding, accepted) in
            [(Encoding::Proto, accepts_proto), (Encoding::Borsh, accepts_borsh)]
        {
            let signed = data::make_signed_account_data(&mut rng, &clock.clock(), encoding);
            assert_eq!(signed.verify(&transition).is_ok(), accepted, "{transition:?} {encoding:?}");
            let peer_id = data::make_peer_id(&mut rng);
            let signer = data::make_validator_signer(&mut rng);
            let signed =
                data::make_signed_owned_account(&signer, &clock.clock(), peer_id, encoding);
            assert_eq!(signed.verify(&transition).is_ok(), accepted, "{transition:?} {encoding:?}");
        }
    }

    // A signature can't be moved from one encoding to the other.
    let signed = data::make_signed_account_data(&mut rng, &clock.clock(), Encoding::Proto);
    let AccountKeySignature::Proto { signature, .. } = &signed.signature else { unreachable!() };
    let mut moved = signed.clone();
    moved.signature = AccountKeySignature::Borsh(signature.clone());
    assert!(moved.verify(&ACCEPT_BOTH).is_err());

    // The signature differentiator keeps a signature of the borsh encoding of the struct alone
    // from being valid.
    let signer = data::make_validator_signer(&mut rng);
    let owned_account = OwnedAccount {
        account_key: signer.public_key(),
        peer_id: data::make_peer_id(&mut rng),
        timestamp: to_unix_nanos(clock.now_utc()),
    };
    let signature = signer.sign_bytes(&borsh::to_vec(&owned_account).unwrap());
    let signed =
        SignedOwnedAccount { owned_account, signature: AccountKeySignature::Borsh(signature) };
    assert!(signed.verify(&ACCEPT_BOTH).is_err());
}

#[test]
fn handshake_tracked_shards_too_many() {
    use crate::network_protocol::MAX_TRACKED_SHARDS_PER_PEER;
    use crate::network_protocol::proto;
    use crate::network_protocol::proto_conv::ParsePeerChainInfoV2Error;

    let mut rng = make_rng(8475629384);
    let mut clock = time::FakeClock::default();
    let chain = data::Chain::make(&mut clock, &mut rng, 12);
    // `get_peer_chain_info` returns a `PeerChainInfoV2` with empty `tracked_shards`,
    // so converting it to proto does not trip the send-side debug_assert.
    let base = proto::PeerChainInfo::from(&chain.get_peer_chain_info());

    // len == cap: must succeed.
    let mut ok_proto = base.clone();
    ok_proto.tracked_shards = (0..MAX_TRACKED_SHARDS_PER_PEER as u64).collect();
    let parsed = PeerChainInfoV2::try_from(&ok_proto).expect("at-cap parse should succeed");
    assert_eq!(parsed.tracked_shards.len(), MAX_TRACKED_SHARDS_PER_PEER);

    // len == cap + 1: must fail with TooManyTrackedShards, before any per-shard allocation.
    let mut too_many_proto = base;
    too_many_proto.tracked_shards = (0..=MAX_TRACKED_SHARDS_PER_PEER as u64).collect();
    match PeerChainInfoV2::try_from(&too_many_proto) {
        Err(ParsePeerChainInfoV2Error::TooManyTrackedShards { count, max }) => {
            assert_eq!(count, MAX_TRACKED_SHARDS_PER_PEER + 1);
            assert_eq!(max, MAX_TRACKED_SHARDS_PER_PEER);
        }
        other => panic!("expected TooManyTrackedShards, got: {other:?}"),
    }
}

#[test]
fn trace_context_round_trips_span_context() {
    use super::trace_context::TraceContext;
    use opentelemetry::Context;
    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
    };

    let span_context = SpanContext::new(
        TraceId::from_bytes([1; 16]),
        SpanId::from_bytes([2; 8]),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    let cx = Context::new().with_remote_span_context(span_context);
    let trace_context = TraceContext::from_context(&cx).unwrap();
    let extracted = trace_context.span_context();
    assert_eq!(extracted.trace_id(), TraceId::from_bytes([1; 16]));
    assert_eq!(extracted.span_id(), SpanId::from_bytes([2; 8]));
    assert!(extracted.is_sampled());
}

fn make_test_messages(
    rng: &mut Rng,
    clock: &time::FakeClock,
    chain: &data::Chain,
) -> Vec<PeerMessage> {
    let a = data::make_secret_key(rng);
    let b = data::make_secret_key(rng);
    let edge = data::make_edge(&a, &b, 1);

    let block3_chunks = chain.blocks[3].chunks();
    let chunk_hash = block3_chunks[0].chunk_hash();
    let routed_message1 = Box::new(data::make_routed_message(
        rng,
        T2MessageBody::PartialEncodedChunkRequest(PartialEncodedChunkRequestMsg {
            chunk_hash: chunk_hash.clone(),
            part_ords: vec![],
            tracking_shards: Default::default(),
        })
        .into(),
    ));
    let routed_message2 = Box::new(data::make_routed_message(
        rng,
        T2MessageBody::PartialEncodedChunkResponse(PartialEncodedChunkResponseMsg {
            chunk_hash: chunk_hash.clone(),
            parts: data::make_chunk_parts(chain.chunks[chunk_hash].clone()),
            receipts: vec![],
        })
        .into(),
    ));
    vec![
        PeerMessage::Tier1Handshake(data::make_handshake(rng, chain)),
        PeerMessage::Tier2Handshake(data::make_handshake(rng, chain)),
        PeerMessage::HandshakeFailure(
            data::make_peer_info(rng),
            HandshakeFailureReason::InvalidTarget,
        ),
        PeerMessage::LastEdge(edge),
        PeerMessage::SyncRoutingTable(data::make_routing_table(rng)),
        PeerMessage::RequestUpdateNonce(data::make_partial_edge(rng)),
        PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None }),
        PeerMessage::PeersResponse(PeersResponse {
            peers: (0..5).map(|_| data::make_peer_info(rng)).collect(),
            direct_peers: (0..5).map(|_| data::make_peer_info(rng)).collect(),
        }),
        PeerMessage::BlockHeadersRequest(chain.blocks.iter().map(|b| *b.hash()).collect()),
        PeerMessage::BlockHeaders(chain.get_block_headers().map(Into::into).collect()),
        PeerMessage::BlockRequest(*chain.blocks[5].hash()),
        PeerMessage::Block(chain.blocks[5].clone()),
        PeerMessage::Transaction(data::make_signed_transaction(rng)),
        PeerMessage::Routed(routed_message1),
        PeerMessage::Routed(routed_message2),
        PeerMessage::Disconnect(Disconnect { remove_from_connection_store: false }),
        PeerMessage::StateRequestHeader(ShardId::new(1), *chain.blocks[5].hash()),
        PeerMessage::StateRequestPart(ShardId::new(1), *chain.blocks[5].hash(), 7),
        PeerMessage::StateRequestAck(StateRequestAck {
            shard_id: ShardId::new(1),
            sync_hash: *chain.blocks[5].hash(),
            part_or_header: PartOrHeader::Part { part_idx: 7 },
            body: StateRequestAckBody::WillRespond,
        }),
        PeerMessage::SyncAccountsData(SyncAccountsData {
            accounts_data: (0..4)
                .map(|_| {
                    Arc::new(data::make_signed_account_data(rng, &clock.clock(), Encoding::Proto))
                })
                .collect(),
            incremental: true,
            requesting_full_sync: true,
        }),
    ]
}

/// Messages `make_test_messages` lacks. Together they reach every hand-written
/// `BorshDeserializeBounded` impl.
fn make_extra_test_messages(rng: &mut Rng, chain: &data::Chain) -> Vec<PeerMessage> {
    let signer = data::make_signer(rng);
    let account_id = signer.get_account_id();
    let state_init = Some(RawStateInit(vec![1, 2, 3]));
    let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![4, 5], state_init);
    let mut optimistic_block = OptimisticBlock::new_dummy(7, *chain.blocks[5].hash());
    optimistic_block.init();
    let approval = Approval::new(*chain.blocks[5].hash(), 5, 6, &data::make_validator_signer(rng));
    let mut challenge = Challenge {
        body: ChallengeBody::BlockDoubleSign(BlockDoubleSign {
            left_block_header: vec![1],
            right_block_header: vec![2],
        }),
        account_id: account_id.clone(),
        signature: Signature::empty(KeyType::ED25519),
        hash: CryptoHash::default(),
    };
    challenge.init();
    let tx_status = FinalExecutionOutcomeView {
        status: FinalExecutionStatus::NotStarted,
        transaction: TransactionEnvelopeView::Unsigned(EccTransactionView::new(
            ecc.clone(),
            CryptoHash::default(),
        )),
        transaction_outcome: ExecutionOutcomeWithIdAndProof::default().into(),
        receipts_outcome: vec![],
    };
    let refund =
        Receipt::new_balance_refund(&account_id, Balance::from_yoctonear(1), PROTOCOL_VERSION);
    let receipt_proof = ReceiptProof(
        vec![refund],
        ShardProof { from_shard_id: ShardId::new(0), to_shard_id: ShardId::new(1), proof: vec![] },
    );
    let transfer = Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) });
    let delegate_action = DelegateAction {
        sender_id: account_id.clone(),
        receiver_id: account_id.clone(),
        actions: vec![NonDelegateAction::try_from(transfer).unwrap()],
        nonce: 1,
        max_block_height: 100,
        public_key: signer.public_key(),
    };
    let delegate = Action::Delegate(Box::new(SignedDelegateAction::sign(&signer, delegate_action)));
    let delegate_tx = SignedTransaction::from_actions(
        1,
        account_id.clone(),
        account_id.clone(),
        &signer,
        vec![delegate],
        CryptoHash::default(),
    );
    let signed_tx = data::make_signed_transaction(rng);
    let routed = |rng: &mut Rng, body: TieredMessageBody| {
        PeerMessage::Routed(Box::new(data::make_routed_message(rng, body)))
    };
    vec![
        PeerMessage::Tier3Handshake(data::make_handshake(rng, chain)),
        PeerMessage::OptimisticBlock(optimistic_block),
        PeerMessage::Challenge(Box::new(challenge)),
        PeerMessage::SyncSnapshotHosts(SyncSnapshotHosts { hosts: vec![] }),
        PeerMessage::EpochSyncRequest,
        PeerMessage::Transaction(delegate_tx),
        routed(rng, T1MessageBody::BlockApproval(approval).into()),
        routed(rng, T2MessageBody::TxStatusRequest(account_id, CryptoHash::default()).into()),
        routed(rng, T2MessageBody::TxStatusResponse(Box::new(tx_status)).into()),
        routed(rng, T2MessageBody::ForwardTx(signed_tx.into()).into()),
        routed(rng, T2MessageBody::ForwardTx(ecc.into()).into()),
        routed(
            rng,
            T2MessageBody::PartialEncodedChunkResponse(PartialEncodedChunkResponseMsg {
                chunk_hash: chain.blocks[3].chunks()[0].chunk_hash().clone(),
                parts: vec![],
                receipts: vec![receipt_proof],
            })
            .into(),
        ),
    ]
}

fn make_all_test_messages() -> Vec<PeerMessage> {
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();
    let chain = data::Chain::make(&mut clock, &mut rng, 12);
    let mut msgs = make_test_messages(&mut rng, &clock, &chain);
    msgs.extend(make_extra_test_messages(&mut rng, &chain));
    msgs
}

#[test]
fn serialize_deserialize() -> anyhow::Result<()> {
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();
    let chain = data::Chain::make(&mut clock, &mut rng, 12);
    let msgs = make_test_messages(&mut rng, &clock, &chain);

    // Check that serialize;deserialize = 1
    for encoding in [Encoding::Proto, Encoding::Borsh] {
        let borsh = encoding == Encoding::Borsh;
        for m in &msgs {
            let frames = m.serialize_with_encoding(encoding);
            let decoded = PeerMessage::deserialize_frames(&frames, &DecodeMemoryLimits::default())
                .with_context(|| m.to_string())?;
            if *m != decoded.msg {
                bail!("deserialize(serialize({m}) = {}", decoded.msg);
            }
            assert_eq!(
                decoded.header.map(|header| header.kind()),
                borsh.then_some(m.kind()),
                "{m}"
            );
            assert_eq!(decoded.charged_bytes.is_some(), borsh, "{m}");
        }
    }

    // Test the unambiguous parsing argument described in
    // https://docs.google.com/document/d/1gCWmt9O-h_-5JDXIqbKxAaSS3Q9pryB1f9DDY1mMav4/edit#heading=h.x1awbr2acslb
    for m in &msgs {
        let x = m.serialize_with_encoding(Encoding::Proto).body;
        assert!(x[0] >= 32, "serialize({})[0] = {:?}, want >= 32", m, x.get(0));
    }

    Ok(())
}

#[test]
fn bounded_decode_matches_plain() {
    let mut rng = make_rng(89028037453);
    let mut clock = time::FakeClock::default();
    let chain = data::Chain::make(&mut clock, &mut rng, 12);
    let mut msgs = make_test_messages(&mut rng, &clock, &chain);
    msgs.extend(make_extra_test_messages(&mut rng, &chain));
    for m in &msgs {
        let bytes = borsh::to_vec(m).unwrap();
        let decoded = assert_bounded_decode_matches_plain::<PeerMessage>(&bytes);
        assert_eq!(&decoded.unwrap(), m);
        assert_bounded_decode_matches_plain_on_truncations::<PeerMessage>(&bytes);
    }
}

#[track_caller]
fn assert_limit_exceeded(
    result: Result<DecodedFrames, ParsePeerMessageError>,
    kind: PeerMessageKind,
    limit: usize,
) {
    let err = result.unwrap_err();
    let ParsePeerMessageError::DecodeMemoryLimitExceeded { kind: got_kind, exceeded } = err else {
        panic!("{kind:?}, limit {limit}: {err:?}");
    };
    assert_eq!(got_kind, kind, "limit {limit}");
    assert_eq!(exceeded.limit, limit, "{kind:?}");
}

/// A borsh body decodes with a limit equal to its charge, and fails with any lower limit.
#[test]
fn borsh_decode_limit_is_enforced() {
    for m in &make_all_test_messages() {
        let frames = m.serialize_with_encoding(Encoding::Borsh);
        let used = data::decode_charged_bytes(m);
        let decoded =
            PeerMessage::deserialize_frames(&frames, &data::uniform_decode_memory(used)).unwrap();
        assert_eq!(decoded.msg, *m);
        assert_eq!(decoded.charged_bytes, Some(used), "{m}");
        for limit in [used - 1, used / 2, size_of::<PeerMessage>() - 1, 0] {
            let result =
                PeerMessage::deserialize_frames(&frames, &data::uniform_decode_memory(limit));
            assert_limit_exceeded(result, m.kind(), limit);
        }
    }
}

/// A body whose declared lengths need more than the limit fails with the limit error, even if
/// it is cut short.
#[test]
fn borsh_decode_limit_counts_declared_lengths() {
    let msg = PeerMessage::BlockHeadersRequest(vec![CryptoHash::default(); 1000]);
    let used = data::decode_charged_bytes(&msg);
    let mut frames = msg.serialize_with_encoding(Encoding::Borsh);
    // Keep only the variant tag and the list length.
    frames.body.truncate(1 + 4);
    let result = PeerMessage::deserialize_frames(&frames, &data::uniform_decode_memory(used - 1));
    assert_limit_exceeded(result, msg.kind(), used - 1);
    let result = PeerMessage::deserialize_frames(&frames, &data::uniform_decode_memory(used));
    assert_matches!(result, Err(ParsePeerMessageError::BorshDecode(_)));
}

/// The root and hash list charges come from type sizes. An ML-DSA transaction must cost exactly
/// the key and signature lengths more than an ED25519 one.
#[test]
fn borsh_decode_charges_match_formula() {
    let root = size_of::<PeerMessage>();
    assert_eq!(data::decode_charged_bytes(&PeerMessage::EpochSyncRequest), root);
    for n in [1, 1000] {
        let msg = PeerMessage::BlockHeadersRequest(vec![CryptoHash::default(); n]);
        assert_eq!(data::decode_charged_bytes(&msg), root + 32 * n, "{n}");
    }

    let mut rng = make_rng(89028037453);
    let mut forward_tx = |key_type| {
        let account_id: AccountId = "alice.near".parse().unwrap();
        let signer = InMemorySigner::from_seed(account_id.clone(), key_type, "alice");
        let tx = SignedTransaction::send_money(
            1,
            account_id.clone(),
            account_id,
            &signer,
            Balance::from_yoctonear(1),
            CryptoHash::default(),
        );
        let body = T2MessageBody::ForwardTx(tx.into()).into();
        PeerMessage::Routed(Box::new(data::make_routed_message(&mut rng, body)))
    };
    let ed25519 = data::decode_charged_bytes(&forward_tx(KeyType::ED25519));
    let ml_dsa = data::decode_charged_bytes(&forward_tx(KeyType::MLDSA65));
    assert_eq!(ml_dsa, ed25519 + ML_DSA_65_PUBLIC_KEY_LENGTH + ML_DSA_65_SIGNATURE_LENGTH);
}

/// The kind in the header picks the limit, even if the body has a different kind.
#[test]
fn borsh_decode_limit_follows_header_kind() {
    let msg = PeerMessage::BlockHeadersRequest(vec![CryptoHash::default(); 10]);
    let used = data::decode_charged_bytes(&msg);
    let limits =
        DecodeMemoryLimits { low_bytes: used - 2, medium_bytes: used - 1, high_bytes: used };
    let routed_ping = PeerMessageKind::Routed(TieredMessageKind::T2(T2MessageKind::Ping));
    for (kind, limit) in
        [(msg.kind(), used - 2), (routed_ping, used - 2), (PeerMessageKind::Block, used - 1)]
    {
        let frames = data::borsh_frames_with_kind(&msg, kind);
        assert_limit_exceeded(PeerMessage::deserialize_frames(&frames, &limits), kind, limit);
    }
    for kind in [PeerMessageKind::VersionedStateResponse, PeerMessageKind::EpochSyncResponse] {
        let frames = data::borsh_frames_with_kind(&msg, kind);
        let decoded = PeerMessage::deserialize_frames(&frames, &limits).unwrap();
        assert_eq!(decoded.msg, msg);
        assert_eq!(decoded.header.unwrap().kind(), kind);
        assert_eq!(decoded.charged_bytes, Some(used), "{kind:?}");
    }
}

#[test]
fn borsh_header_is_required_before_decoding() {
    let limits = DecodeMemoryLimits::default();
    let mut frames =
        PeerMessageFrames { encoding: Encoding::Borsh, header: None, body: vec![0xFF] };
    assert_matches!(
        PeerMessage::deserialize_frames(&frames, &limits),
        Err(ParsePeerMessageError::MissingHeader)
    );
    frames.header = PeerMessage::EpochSyncRequest.serialize_with_encoding(Encoding::Borsh).header;
    assert_matches!(
        PeerMessage::deserialize_frames(&frames, &limits),
        Err(ParsePeerMessageError::BorshDecode(_))
    );
}

#[test]
fn protobuf_decode_is_not_limited() {
    let limits = data::uniform_decode_memory(0);
    let msg = PeerMessage::PeersRequest(PeersRequest { max_peers: None, max_direct_peers: None });
    let decoded =
        PeerMessage::deserialize_frames(&msg.serialize_with_encoding(Encoding::Proto), &limits)
            .unwrap();
    assert_eq!(decoded.msg, msg);
    assert_eq!(decoded.charged_bytes, None);
    let result =
        PeerMessage::deserialize_frames(&msg.serialize_with_encoding(Encoding::Borsh), &limits);
    assert_limit_exceeded(result, msg.kind(), 0);
}

#[test]
fn kind_variant_matches_msg_variant() {
    for m in &make_all_test_messages() {
        assert_eq!(m.kind().variant(), m.msg_variant());
    }
}

/// Older nodes still send AnnounceAccounts in field 2 of RoutingTableUpdate, which is now
/// reserved. Such messages should still be parsed, with the field ignored.
#[test]
fn deserialize_sync_routing_table_with_legacy_accounts() {
    let mut rng = make_rng(89028037453);
    let msg = PeerMessage::SyncRoutingTable(data::make_routing_table(&mut rng));
    let mut proto_msg = proto::PeerMessage::from(&msg);
    let Some(proto::peer_message::Message_type::SyncRoutingTable(rtu)) =
        &mut proto_msg.message_type
    else {
        panic!("expected a SyncRoutingTable message");
    };
    // Encoding of a legacy AnnounceAccount wrapper, whose field 1 held the borsh bytes.
    rtu.special_fields.mut_unknown_fields().add_length_delimited(2, vec![0x0a, 0x03, 1, 2, 3]);
    let frames = PeerMessageFrames::proto(proto_msg.write_to_bytes().unwrap());
    let got = PeerMessage::deserialize_frames(&frames, &DecodeMemoryLimits::default()).unwrap();
    assert_eq!(got.msg, msg);
}

fn make_chunk_request_message() -> RoutedMessage {
    let mut rng = make_rng(19385389);
    data::make_routed_message(
        &mut rng,
        T2MessageBody::PartialEncodedChunkRequest(PartialEncodedChunkRequestMsg {
            chunk_hash: CryptoHash::default().into(),
            part_ords: vec![],
            tracking_shards: Default::default(),
        })
        .into(),
    )
}

#[test]
fn test_body_conversion() {
    let routed_body = RoutedMessageBody::Ping(Ping {
        nonce: 1,
        source: PeerId::new(PublicKey::empty(near_crypto::KeyType::ED25519)),
    });
    let tiered_body = TieredMessageBody::from_routed(routed_body.clone());
    assert!(matches!(tiered_body, TieredMessageBody::T2(_)));
    let routed_body2 = tiered_body.into();
    assert_eq!(routed_body, routed_body2);

    let mut rng = make_rng(19385389);
    let signer = data::make_validator_signer(&mut rng);
    let approval = Approval::new(CryptoHash::default(), 1, 1, &signer);
    let routed_body = RoutedMessageBody::BlockApproval(approval);
    let tiered_body = TieredMessageBody::from_routed(routed_body.clone());
    assert!(matches!(tiered_body, TieredMessageBody::T1(_)));
    let routed_body2 = tiered_body.into();
    assert_eq!(routed_body, routed_body2);
}

#[test]
fn test_body_variant_granularity() {
    let message_v3 = make_chunk_request_message();
    assert_eq!(message_v3.body_variant(), "PartialEncodedChunkRequest");
}

mod versioned_witness_tests {
    use super::*;
    use near_primitives::stateless_validation::partial_witness::{
        PartialEncodedStateWitness, PartialEncodedStateWitnessV2,
        VersionedPartialEncodedStateWitness,
    };
    use near_primitives::test_utils::{create_test_signer, test_chunk_header};
    use near_primitives::types::EpochId;

    fn make_test_v1_witness() -> PartialEncodedStateWitness {
        let signer = create_test_signer("test_account");
        let prev_block_hash = CryptoHash::hash_bytes(b"prev_block");
        let chunk_header = test_chunk_header(prev_block_hash, &signer);
        PartialEncodedStateWitness::new(
            EpochId(CryptoHash::default()),
            chunk_header,
            0,
            b"data".to_vec(),
            4,
            &signer,
        )
    }

    fn make_test_v2_witness() -> PartialEncodedStateWitnessV2 {
        let signer = create_test_signer("test_account");
        let prev_block_hash = CryptoHash::hash_bytes(b"prev_block");
        let chunk_header = test_chunk_header(prev_block_hash, &signer);
        PartialEncodedStateWitnessV2::new(
            EpochId(CryptoHash::default()),
            chunk_header,
            CryptoHash::hash_bytes(b"prev_prev_block"),
            0,
            b"data".to_vec(),
            4,
            &signer,
        )
    }

    #[test]
    fn t1_versioned_witness_discriminants() {
        let v1 = make_test_v1_witness();
        let versioned = VersionedPartialEncodedStateWitness::V1(v1);
        let t1 = T1MessageBody::VersionedPartialEncodedStateWitness(versioned);
        let bytes = borsh::to_vec(&t1).unwrap();
        assert_eq!(bytes[0], 15, "T1 VersionedPartialEncodedStateWitness discriminant must be 15");

        let v2 = make_test_v2_witness();
        let versioned = VersionedPartialEncodedStateWitness::V2(v2);
        let t1 = T1MessageBody::VersionedPartialEncodedStateWitnessForward(versioned);
        let bytes = borsh::to_vec(&t1).unwrap();
        assert_eq!(
            bytes[0], 16,
            "T1 VersionedPartialEncodedStateWitnessForward discriminant must be 16"
        );
    }

    #[test]
    fn routed_versioned_witness_discriminants() {
        let v1 = make_test_v1_witness();
        let versioned = VersionedPartialEncodedStateWitness::V1(v1);
        let routed = RoutedMessageBody::VersionedPartialEncodedStateWitness(versioned);
        let bytes = borsh::to_vec(&routed).unwrap();
        assert_eq!(
            bytes[0], 40,
            "RoutedMessageBody VersionedPartialEncodedStateWitness discriminant must be 40"
        );

        let v2 = make_test_v2_witness();
        let versioned = VersionedPartialEncodedStateWitness::V2(v2);
        let routed = RoutedMessageBody::VersionedPartialEncodedStateWitnessForward(versioned);
        let bytes = borsh::to_vec(&routed).unwrap();
        assert_eq!(
            bytes[0], 41,
            "RoutedMessageBody VersionedPartialEncodedStateWitnessForward discriminant must be 41"
        );
    }

    #[test]
    fn legacy_witness_tiered_routed_roundtrip() {
        let v1 = make_test_v1_witness();
        let routed = RoutedMessageBody::PartialEncodedStateWitness(v1);
        let tiered = TieredMessageBody::from_routed(routed.clone());
        assert!(matches!(tiered, TieredMessageBody::T1(_)));
        let routed2: RoutedMessageBody = tiered.into();
        assert_eq!(routed, routed2);
    }

    #[test]
    fn versioned_witness_tiered_routed_roundtrip() {
        let v2 = make_test_v2_witness();
        let versioned = VersionedPartialEncodedStateWitness::V2(v2);
        let routed = RoutedMessageBody::VersionedPartialEncodedStateWitness(versioned.clone());
        let tiered = TieredMessageBody::from_routed(routed.clone());
        assert!(matches!(tiered, TieredMessageBody::T1(_)));
        let routed2: RoutedMessageBody = tiered.into();
        assert_eq!(routed, routed2);

        let routed_fwd = RoutedMessageBody::VersionedPartialEncodedStateWitnessForward(versioned);
        let tiered_fwd = TieredMessageBody::from_routed(routed_fwd.clone());
        assert!(matches!(tiered_fwd, TieredMessageBody::T1(_)));
        let routed_fwd2: RoutedMessageBody = tiered_fwd.into();
        assert_eq!(routed_fwd, routed_fwd2);
    }

    #[test]
    fn v1_routes_to_legacy_wire_v2_routes_to_versioned_wire() {
        let v1 = make_test_v1_witness();
        let versioned_v1 = VersionedPartialEncodedStateWitness::V1(v1);
        let t1 = match versioned_v1 {
            VersionedPartialEncodedStateWitness::V1(w) => {
                T1MessageBody::PartialEncodedStateWitness(w)
            }
            v @ VersionedPartialEncodedStateWitness::V2(_) => {
                T1MessageBody::VersionedPartialEncodedStateWitness(v)
            }
        };
        assert!(matches!(t1, T1MessageBody::PartialEncodedStateWitness(_)));

        let v2 = make_test_v2_witness();
        let versioned_v2 = VersionedPartialEncodedStateWitness::V2(v2);
        let t1 = match versioned_v2 {
            VersionedPartialEncodedStateWitness::V1(w) => {
                T1MessageBody::PartialEncodedStateWitness(w)
            }
            v @ VersionedPartialEncodedStateWitness::V2(_) => {
                T1MessageBody::VersionedPartialEncodedStateWitness(v)
            }
        };
        assert!(matches!(t1, T1MessageBody::VersionedPartialEncodedStateWitness(_)));
    }

    #[test]
    fn allow_sending_to_self_includes_versioned() {
        let v2 = make_test_v2_witness();
        let versioned = VersionedPartialEncodedStateWitness::V2(v2);
        let t1 = T1MessageBody::VersionedPartialEncodedStateWitness(versioned.clone());
        assert!(t1.allow_sending_to_self());
        let t1_fwd = T1MessageBody::VersionedPartialEncodedStateWitnessForward(versioned);
        assert!(t1_fwd.allow_sending_to_self());
    }

    /// Legacy and versioned witness wire variants report distinct metric
    /// labels so that operators can tell V1-wire and V2-wire traffic apart
    /// during the rollout. Dashboards keying off the old name need to add
    /// the new `VersionedPartialEncodedStateWitness*` series.
    #[test]
    fn test_body_variant_reports_distinct_witness_labels() {
        let v1 = make_test_v1_witness();
        let v2 = make_test_v2_witness();
        let versioned_v1 = VersionedPartialEncodedStateWitness::V1(v1.clone());
        let versioned_v2 = VersionedPartialEncodedStateWitness::V2(v2);

        let legacy = TieredMessageBody::T1(Box::new(T1MessageBody::PartialEncodedStateWitness(v1)));
        let wrapped_v1 = TieredMessageBody::T1(Box::new(
            T1MessageBody::VersionedPartialEncodedStateWitness(versioned_v1),
        ));
        let wrapped_v2 = TieredMessageBody::T1(Box::new(
            T1MessageBody::VersionedPartialEncodedStateWitness(versioned_v2.clone()),
        ));
        assert_eq!(legacy.variant(), "PartialEncodedStateWitness");
        assert_eq!(wrapped_v1.variant(), "VersionedPartialEncodedStateWitness");
        assert_eq!(wrapped_v2.variant(), "VersionedPartialEncodedStateWitness");

        let legacy_fwd = TieredMessageBody::T1(Box::new(
            T1MessageBody::PartialEncodedStateWitnessForward(make_test_v1_witness()),
        ));
        let wrapped_fwd_v2 = TieredMessageBody::T1(Box::new(
            T1MessageBody::VersionedPartialEncodedStateWitnessForward(versioned_v2),
        ));
        assert_eq!(legacy_fwd.variant(), "PartialEncodedStateWitnessForward");
        assert_eq!(wrapped_fwd_v2.variant(), "VersionedPartialEncodedStateWitnessForward");
    }
}

#[test]
fn snapshot_host_info_signed_address() {
    use crate::network_protocol::SnapshotHostInfoVerificationError;
    use crate::network_protocol::proto;
    use crate::network_protocol::proto_conv::ParseSnapshotHostInfoError;
    use crate::network_protocol::state_sync::{
        SnapshotHostInfo, SnapshotHostInfoV1, SnapshotHostInfoV2,
    };
    use protobuf::MessageField;

    let mut rng = make_rng(2847510394);
    let signer = data::make_secret_key(&mut rng);
    let info = SnapshotHostInfo::new(
        PeerId::new(signer.public_key()),
        CryptoHash::default(),
        1,
        vec![ShardId::new(0)],
        "192.0.2.1:24567".parse().unwrap(),
        &signer,
    );
    info.verify().unwrap();
    assert_eq!(SnapshotHostInfo::try_from(&proto::SnapshotHostInfo::from(&info)).unwrap(), info);
    let SnapshotHostInfo::V2(v2) = &info else { panic!("expected a V2 info") };

    // Relays can't change the address.
    let tampered = SnapshotHostInfo::V2(SnapshotHostInfoV2 {
        addr: "192.0.2.2:24567".parse().unwrap(),
        ..v2.clone()
    });
    assert_eq!(tampered.verify(), Err(SnapshotHostInfoVerificationError::InvalidSignature));

    // Older nodes relay only the fields of V1, and the result still verifies.
    let mut stripped = proto::SnapshotHostInfo::from(&info);
    stripped.addr = MessageField::none();
    stripped.signature = MessageField::none();
    let stripped = SnapshotHostInfo::try_from(&stripped).unwrap();
    stripped.verify().unwrap();
    let want = SnapshotHostInfo::V1(SnapshotHostInfoV1 {
        peer_id: v2.peer_id.clone(),
        sync_hash: v2.sync_hash,
        epoch_height: v2.epoch_height,
        shards: v2.shards.clone(),
        signature: v2.legacy_signature.clone().unwrap(),
    });
    assert_eq!(stripped, want);
    assert_eq!(SnapshotHostInfo::try_from(&proto::SnapshotHostInfo::from(&want)).unwrap(), want);

    // An address without the signature covering it, or the reverse, matches no version.
    let mut unsigned = proto::SnapshotHostInfo::from(&info);
    unsigned.signature = MessageField::none();
    let mut no_addr = proto::SnapshotHostInfo::from(&info);
    no_addr.addr = MessageField::none();
    for x in [unsigned, no_addr] {
        assert!(matches!(
            SnapshotHostInfo::try_from(&x),
            Err(ParseSnapshotHostInfoError::UnknownVersion)
        ));
    }
}

/// Nodes on other releases verify these signatures, so the signed data must not change.
#[test]
fn snapshot_host_info_signed_data() {
    use crate::network_protocol::state_sync::SnapshotHostInfo;

    let mut rng = make_rng(2847510394);
    let signer = data::make_secret_key(&mut rng);
    let info = SnapshotHostInfo::new(
        PeerId::new(signer.public_key()),
        CryptoHash::hash_borsh(1u64),
        1,
        vec![ShardId::new(0), ShardId::new(3)],
        "192.0.2.1:24567".parse().unwrap(),
        &signer,
    );
    let SnapshotHostInfo::V2(info) = info else { panic!("expected a V2 info") };
    let public_key = signer.public_key();
    let legacy_hash = CryptoHash::hash_borsh((&info.sync_hash, &info.epoch_height, &info.shards));
    assert!(info.legacy_signature.unwrap().verify(legacy_hash.as_ref(), &public_key));
    let hash = CryptoHash::hash_borsh((
        "SnapshotHostInfoV2",
        &info.sync_hash,
        &info.epoch_height,
        &info.shards,
        &info.addr,
    ));
    assert!(info.signature.verify(hash.as_ref(), &public_key));
}

#[test]
fn snapshot_host_info_too_many_shards() {
    use crate::network_protocol::MAX_SHARDS_PER_SNAPSHOT_HOST_INFO;
    use crate::network_protocol::proto;
    use crate::network_protocol::proto_conv::ParseSnapshotHostInfoError;
    use crate::network_protocol::state_sync::SnapshotHostInfo;

    let mut rng = make_rng(2847510394);
    // A host info with empty shards, so converting it to proto does not trip the
    // send-side debug_assert. We then set `shards` on the proto directly.
    let signer = data::make_secret_key(&mut rng);
    let peer_id = PeerId::new(signer.public_key());
    let addr = "192.0.2.1:24567".parse().unwrap();
    let info = SnapshotHostInfo::new(peer_id, CryptoHash::default(), 0, vec![], addr, &signer);
    let base = proto::SnapshotHostInfo::from(&info);

    // len == cap: must succeed.
    let mut ok_proto = base.clone();
    ok_proto.shards = (0..MAX_SHARDS_PER_SNAPSHOT_HOST_INFO as u64).collect();
    let parsed = SnapshotHostInfo::try_from(&ok_proto).expect("at-cap parse should succeed");
    assert_eq!(parsed.shards().len(), MAX_SHARDS_PER_SNAPSHOT_HOST_INFO);

    // len == cap + 1: must fail with TooManyShards, before any per-shard allocation.
    let mut too_many = base;
    too_many.shards = (0..=MAX_SHARDS_PER_SNAPSHOT_HOST_INFO as u64).collect();
    match SnapshotHostInfo::try_from(&too_many) {
        Err(ParseSnapshotHostInfoError::TooManyShards { count, max }) => {
            assert_eq!(count, MAX_SHARDS_PER_SNAPSHOT_HOST_INFO + 1);
            assert_eq!(max, MAX_SHARDS_PER_SNAPSHOT_HOST_INFO);
        }
        other => panic!("expected TooManyShards, got: {other:?}"),
    }
}

#[test]
fn default_decode_memory_limits() {
    let limits = DecodeMemoryLimits::default();
    assert_eq!(limits.low_bytes, 8 * MAX_SMALL_MESSAGE_SIZE);
    assert_eq!(limits.medium_bytes, 8 * MAX_MEDIUM_MESSAGE_SIZE);
    assert_eq!(limits.high_bytes, 8 * MAX_LARGE_MESSAGE_SIZE);
    assert!(limits.high_bytes >= MAX_HUGE_MESSAGE_SIZE);
}
