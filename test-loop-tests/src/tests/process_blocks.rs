use crate::setup::builder::TestLoopBuilder;
use crate::setup::peer_manager_actor::HandlerResult;
use near_async::messaging::CanSend as _;
use near_client::BlockResponse;
use near_crypto::vrf::Value;
use near_crypto::{KeyType, PublicKey, Signature};
use near_network::types::NetworkResponses;
use near_network::types::{NetworkRequests, ReasonForBan};
use near_o11y::span_wrapped_msg::{SpanWrapped, SpanWrappedMessageExt};
use near_o11y::testonly::init_test_logger;
use near_primitives::block::Block;
use near_primitives::hash::hash;
use near_primitives::network::PeerId;
use near_primitives::sharding::ShardChunkHeader;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::{AccountId, Balance, validator_stake::ValidatorStake};
use near_primitives::validator_signer::ValidatorSigner;
use near_primitives::version::PROTOCOL_VERSION;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const NUM_VALIDATORS: usize = 4;

/// Changes the block at `bad_block_send_height` with `modify_block` and sends it to the other
/// nodes, then sends them the original block. Checks that `expected_bans` of them ban the sender,
/// once each, and that every node still accepts the original block. With `was_requested`, both
/// blocks arrive as answers to a request instead of a broadcast. A requested block must not be
/// passed on, and neither must a banned modified block. Each node passes on an unrequested
/// original block.
fn check_bans_for_modified_block(
    was_requested: bool,
    expected_bans: usize,
    modify_block: impl Fn(&mut Block, &AccountId, &ValidatorSigner) + 'static,
) {
    init_test_logger();

    let mut env = TestLoopBuilder::new().validators(NUM_VALIDATORS, 0).epoch_length(100).build();
    let client_senders: HashMap<_, _> = env
        .node_datas
        .iter()
        .map(|data| (data.account_id.clone(), data.client_sender.clone()))
        .collect();

    let modify_block = Arc::new(modify_block);
    // The original block, the modified block, and the sender's peer id.
    let sent_blocks: Arc<RwLock<Option<(Arc<Block>, Arc<Block>, PeerId)>>> =
        Arc::new(RwLock::new(None));
    let banned_by: Arc<RwLock<HashSet<AccountId>>> = Arc::new(RwLock::new(HashSet::new()));
    let original_passed_on_by: Arc<RwLock<HashSet<AccountId>>> =
        Arc::new(RwLock::new(HashSet::new()));
    let bad_block_send_height = 8;
    for node in &env.node_datas {
        let modify_block = modify_block.clone();
        let sent_blocks = sent_blocks.clone();
        let banned_by = banned_by.clone();
        let original_passed_on_by = original_passed_on_by.clone();
        let client_senders = client_senders.clone();
        let my_account_id = node.account_id.clone();
        let my_peer_id = node.peer_id.clone();

        node.register_override_handler(&mut env.test_loop.data, move |request| match request {
            NetworkRequests::Block { block } => {
                if block.header().height() != bad_block_send_height {
                    return HandlerResult::Unhandled(NetworkRequests::Block { block });
                }
                if let Some((original_block, modified_block, _)) = &*sent_blocks.read() {
                    assert!(!was_requested, "{my_account_id} passed on a requested block");
                    // A block with a valid header is passed on before its body is checked.
                    if expected_bans > 0 {
                        assert_ne!(
                            block.as_ref(),
                            modified_block.as_ref(),
                            "{my_account_id} passed on the modified block"
                        );
                    }
                    if block.as_ref() == original_block.as_ref() {
                        original_passed_on_by.write().insert(my_account_id.clone());
                    }
                    return HandlerResult::Unhandled(NetworkRequests::Block { block });
                }
                // Only the producer sends the block first, so this node is the producer.
                let mut modified_block = block.clone();
                modify_block(
                    Arc::make_mut(&mut modified_block),
                    &my_account_id,
                    &create_test_signer(my_account_id.as_str()),
                );
                *sent_blocks.write() =
                    Some((block.clone(), modified_block.clone(), my_peer_id.clone()));
                for (account_id, sender) in &client_senders {
                    if *account_id == my_account_id {
                        continue;
                    }
                    for block in [modified_block.clone(), block.clone()] {
                        sender.send(
                            BlockResponse { block, peer_id: my_peer_id.clone(), was_requested }
                                .span_wrap(),
                        );
                    }
                }
                HandlerResult::Handled(NetworkResponses::NoResponse)
            }
            NetworkRequests::BanPeer { ref peer_id, ref ban_reason } => {
                let sender = sent_blocks.read().as_ref().map(|(_, _, sender)| sender.clone());
                assert_eq!(Some(peer_id), sender.as_ref(), "was_requested: {was_requested}");
                assert_eq!(ban_reason, &ReasonForBan::BadBlockHeader);
                let first_ban = banned_by.write().insert(my_account_id.clone());
                assert!(first_ban, "{my_account_id} banned twice, was_requested: {was_requested}");
                HandlerResult::Handled(NetworkResponses::NoResponse)
            }
            _ => HandlerResult::Unhandled(request),
        });
    }

    env.node_runner(0).run_until_head_height(25);

    assert_eq!(banned_by.read().len(), expected_bans, "was_requested: {was_requested}");
    let expected_passed_on = if was_requested { 0 } else { NUM_VALIDATORS - 1 };
    assert_eq!(
        original_passed_on_by.read().len(),
        expected_passed_on,
        "was_requested: {was_requested}"
    );
    let (original_block, modified_block, _) = sent_blocks.read().clone().unwrap();
    for node_index in 0..NUM_VALIDATORS {
        let chain = &env.node(node_index).client().chain;
        assert_eq!(
            chain.get_block_hash_by_height(bad_block_send_height).ok(),
            Some(*original_block.hash()),
            "node {node_index} lacks the original block, was_requested: {was_requested}"
        );
        // A modified block can keep the original's hash, so compare the stored block in full.
        assert_eq!(
            chain.get_block(original_block.hash()).unwrap().as_ref(),
            original_block.as_ref(),
            "node {node_index} stored the modified block, was_requested: {was_requested}"
        );
        if modified_block.hash() != original_block.hash() {
            assert!(
                chain.get_block(modified_block.hash()).is_err(),
                "node {node_index} took the modified block, was_requested: {was_requested}"
            );
        }
    }
}

/// If a peer sends a block whose header is valid and passes basic validation, the peer is not banned.
#[test]
fn test_not_ban_peer_for_invalid_block() {
    let expected_bans = 0;
    let modify_block = |block: &mut Block, bp: &AccountId, signer: &ValidatorSigner| {
        // An invalid block whose invalidity cannot be verified by just having its header.
        let proposals = vec![ValidatorStake::new(
            bp.clone(),
            PublicKey::empty(KeyType::ED25519),
            Balance::ZERO,
        )];
        block.mut_header().set_prev_validator_proposals(proposals);
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

/// If a peer sends a block whose header is invalid, we should ban them and do not forward the block
#[test]
fn test_ban_peer_for_invalid_block_header() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, signer: &ValidatorSigner| {
        block.mut_header().set_chunk_mask(vec![]);
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

/// If a peer sends a block that is ill-formed, we should ban them and do not forward the block
#[test]
fn test_ban_peer_for_ill_formed_block() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, signer: &ValidatorSigner| {
        block.mut_header().set_chunk_headers_root(hash(&[1]));
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_ban_peer_for_old_protocol_version() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, signer: &ValidatorSigner| {
        block.mut_header().set_latest_protocol_version(PROTOCOL_VERSION - 1);
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_ban_peer_for_bad_chunk_signature() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, signer: &ValidatorSigner| {
        let mut chunks: Vec<_> = block.chunks().iter_raw().cloned().collect();
        let signature = Signature::from_parts(KeyType::ED25519, &[1; 64]).unwrap();
        match &mut chunks[0] {
            ShardChunkHeader::V1(chunk) => chunk.signature = signature,
            ShardChunkHeader::V2(chunk) => chunk.signature = signature,
            ShardChunkHeader::V3(chunk) => chunk.signature = signature,
        }
        block.set_chunks(chunks);
        // Keep the header consistent with the body, so only the chunk signature is wrong.
        let block_body_hash = block.compute_block_body_hash().unwrap();
        block.mut_header().set_block_body_hash(block_body_hash);
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_ban_peer_for_not_enough_approvals() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, signer: &ValidatorSigner| {
        block.mut_header().set_approvals(vec![None; NUM_VALIDATORS]);
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_ban_peer_for_body_hash_mismatch() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, _: &ValidatorSigner| {
        // The body no longer matches the header's `block_body_hash`, and the hash stays the same.
        block.set_vrf_value(Value([0u8; 32]));
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_ban_peer_for_bad_block_signature() {
    // Every node other than the sender bans it once.
    let expected_bans = NUM_VALIDATORS - 1;
    let modify_block = |block: &mut Block, _: &AccountId, _: &ValidatorSigner| {
        block.mut_header().set_signature(Signature::default());
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_not_ban_peer_for_bad_vrf_value() {
    // The VRF value is checked after the block is forwarded, like the rest of the body, so the
    // block is rejected but the sender is not banned.
    let expected_bans = 0;
    let modify_block = |block: &mut Block, _: &AccountId, signer: &ValidatorSigner| {
        let vrf_value = Value([0u8; 32]);
        block.set_vrf_value(vrf_value);
        // Keep the header consistent with the body and the VRF value, so only the VRF proof
        // check fails.
        block.mut_header().set_random_value(hash(vrf_value.0.as_ref()));
        let block_body_hash = block.compute_block_body_hash().unwrap();
        block.mut_header().set_block_body_hash(block_body_hash);
        block.mut_header().resign(signer);
    };
    for was_requested in [false, true] {
        check_bans_for_modified_block(was_requested, expected_bans, modify_block);
    }
}

#[test]
fn test_produce_block_with_approvals_arrived_early() {
    init_test_logger();

    let mut env = TestLoopBuilder::new().validators(4, 0).num_shards(4).epoch_length(100).build();
    let epoch_manager = env.node(0).client().epoch_manager.clone();

    let block_holder: Arc<RwLock<Option<SpanWrapped<BlockResponse>>>> = Arc::new(RwLock::new(None));
    let approval_counter: Arc<RwLock<usize>> = Arc::new(RwLock::new(0));
    let client_senders: HashMap<_, _> = env
        .node_datas
        .iter()
        .map(|datas| (datas.account_id.clone(), datas.client_sender.clone()))
        .collect();

    let block_withholding_height = 10;
    let epoch_id = env.node(0).head().epoch_id;

    let (block_producer_for_next_height, _) = epoch_manager
        .get_block_producer_info(&epoch_id, block_withholding_height + 1)
        .unwrap()
        .account_and_stake();
    let (block_producer_for_height, _) = epoch_manager
        .get_block_producer_info(&epoch_id, block_withholding_height)
        .unwrap()
        .account_and_stake();
    // With the same block producer - block withholding wouldn't test much.
    assert_ne!(block_producer_for_height, block_producer_for_next_height);

    for node in &env.node_datas {
        let my_account_id = node.account_id.clone();
        let peer_id = node.peer_id.clone();

        let approval_counter = approval_counter.clone();
        let block_holder = block_holder.clone();
        let client_senders = client_senders.clone();
        let block_producer_for_next_height = block_producer_for_next_height.clone();

        node.register_override_handler(&mut env.test_loop.data, move |request| {
            let mut approval_counter = approval_counter.write();
            match &request {
                NetworkRequests::Block { block } => {
                    if block.header().height() == block_withholding_height {
                        for (account, sender) in &client_senders {
                            if *account == block_producer_for_next_height
                                || *account == my_account_id
                            {
                                continue;
                            }
                            sender.send(
                                BlockResponse {
                                    block: block.clone(),
                                    peer_id: peer_id.clone(),
                                    was_requested: false,
                                }
                                .span_wrap(),
                            );
                        }
                        *block_holder.write() = Some(
                            BlockResponse {
                                block: block.clone(),
                                peer_id: peer_id.clone(),
                                was_requested: false,
                            }
                            .span_wrap(),
                        );
                        return HandlerResult::Handled(NetworkResponses::NoResponse);
                    }
                    HandlerResult::Unhandled(request)
                }
                NetworkRequests::Approval { approval_message } => {
                    if approval_message.target == block_producer_for_next_height
                        && approval_message.approval.target_height == block_withholding_height + 1
                    {
                        *approval_counter += 1;
                    }
                    if *approval_counter == 3 {
                        let block_response = block_holder.read().clone().unwrap();
                        client_senders[&block_producer_for_next_height].send(block_response);
                    }
                    HandlerResult::Unhandled(request)
                }
                _ => HandlerResult::Unhandled(request),
            }
        });
    }

    env.node_runner(0).run_until_final_head_height(block_withholding_height + 1);

    // Block after delayed one should still be produced though approvals for it arrived before the
    // block.
    assert!(env.node(0).client().chain.get_block_by_height(block_withholding_height + 1).is_ok());
}
