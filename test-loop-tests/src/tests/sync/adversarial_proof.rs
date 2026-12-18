//! Adversarial tests for the epoch sync proof served to a node that has, or
//! had, a chain of its own.
//!
//! An epoch sync proof is verified against genesis only. Validators of an old
//! epoch may have left long ago and stopped guarding their keys, and whoever
//! holds those keys can sign another history of the chain. A proof of that
//! history verifies, so a node must also compare it with the chain it
//! finalized before it deletes its store.

use super::util::TEST_EPOCH_SYNC_HORIZON;
use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::setup::network_rules::RuleHandle;
use crate::setup::peer_manager_actor::TestLoopNetworkBlockInfo;
use crate::utils::transactions::{execute_money_transfers, make_accounts};
use near_async::messaging::{CanSend, Sender};
use near_async::time::Duration;
use near_client::SyncStatus;
use near_client_primitives::types::EpochSyncStatus;
use near_crypto::{KeyType, SecretKey};
use near_network::client::EpochSyncResponseMessage;
use near_network::recv_permit::RecvMessagePermit;
use near_network::types::PeerInfo;
use near_o11y::testonly::init_test_logger;
use near_primitives::block::{Approval, ApprovalInner, compute_bp_hash_from_validator_stakes};
use near_primitives::block_header::BlockHeader;
use near_primitives::epoch_sync::{
    CompressedEpochSyncProof, EpochSyncAnchor, EpochSyncProof, EpochSyncProofEpochData,
    EpochSyncProofV1,
};
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{AccountId, Balance, BlockHeight, EpochId};
use near_primitives::utils::compression::CompressedData;
use near_store::adapter::StoreAdapter;
use std::sync::Arc;

const EPOCH_LENGTH: u64 = 10;

/// Wide enough that a node one and a half epochs behind stays inside the
/// horizon of the honest network, so only the forked chain asks it for a data
/// reset.
const WIDE_EPOCH_SYNC_HORIZON: u64 = 4;

/// What an adversary takes from another chain: the head to advertise and the
/// epoch sync proof to serve.
struct ForkedChain {
    genesis_hash: CryptoHash,
    head_header: BlockHeader,
    epoch_sync_proof: CompressedEpochSyncProof,
}

/// The network both chains start from. The same arguments give the same
/// genesis, validators and validator keys.
fn build_network(accounts: &[AccountId], epoch_sync_horizon: u64) -> TestLoopEnv {
    TestLoopBuilder::new()
        .validators(4, 0)
        .epoch_length(EPOCH_LENGTH)
        .add_user_accounts(accounts, Balance::from_near(1_000_000))
        .config_modifier(move |config, _| {
            config.epoch_sync.epoch_sync_horizon_num_epochs = epoch_sync_horizon;
            // Lets the node move on to an honest peer soon after the adversary
            // stops answering.
            config.epoch_sync.timeout_for_epoch_sync = Duration::seconds(2);
        })
        .build()
}

/// Runs a second network from the same genesis to at least `min_height`. Money
/// transfers make its blocks, and so its epoch ids, differ from the ones of a
/// network that runs none.
fn run_forked_chain(accounts: &[AccountId], min_height: BlockHeight) -> ForkedChain {
    let mut env = build_network(accounts, TEST_EPOCH_SYNC_HORIZON);
    execute_money_transfers(&mut env.test_loop, &env.node_datas, accounts).unwrap();

    // Stop in the middle of an epoch. A proof is only accepted from a peer
    // whose head is past the first block of the epoch the proof was derived in.
    let height_after_transfers = env.node(0).head().height;
    let epoch_boundary = height_after_transfers.max(min_height).next_multiple_of(EPOCH_LENGTH);
    env.node_runner(0).run_until_head_height(epoch_boundary + EPOCH_LENGTH / 2);

    let node = env.node(0);
    let chain = &node.client().chain;
    let head = node.head();
    let head_header = chain.get_block_header(&head.last_block_hash).unwrap();
    let epoch_sync_proof = node.store().epoch_store().get_compressed_epoch_sync_proof().unwrap();
    ForkedChain {
        genesis_hash: *chain.genesis().hash(),
        head_header: head_header.as_ref().clone(),
        epoch_sync_proof,
    }
}

/// Cuts the node off from every other node, so that an adversary is the only
/// peer it can pick for epoch sync. Removing the returned handle reconnects it.
fn isolate_node(env: &TestLoopEnv, node_idx: usize) -> RuleHandle {
    let account_id = &env.node_datas[node_idx].account_id;
    let mut others = vec![];
    for node_data in &env.node_datas {
        // A restarted node keeps its account, so its entry from before the
        // restart has it too.
        if &node_data.account_id == account_id {
            continue;
        }
        others.push(node_data.account_id.clone());
    }
    env.node_network(node_idx).disconnect(&others)
}

/// Has an adversary advertise the head of the forked chain to the node and,
/// once the node asks it for an epoch sync proof, answer with the proof of the
/// forked chain. The node must be isolated from the honest peers.
fn serve_forked_proof(env: &mut TestLoopEnv, node_idx: usize, forked_chain: &ForkedChain) {
    let genesis_hash = *env.node(node_idx).client().chain.genesis().hash();
    assert_eq!(forked_chain.genesis_hash, genesis_hash, "both chains must share the genesis");

    // The network layer never delivers requests to the adversary. The test
    // answers the epoch sync request in its place.
    let adversary = PeerInfo {
        id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, "adversary").public_key()),
        addr: None,
        account_id: None,
    };
    env.shared_state.network_shared_state.mark_unresponsive(&adversary.id);
    Sender::<TestLoopNetworkBlockInfo>::from(&env.node_datas[node_idx]).send(
        TestLoopNetworkBlockInfo {
            peer: adversary.clone(),
            block_header: forked_chain.head_header.clone(),
        },
    );
    let adversary_id = adversary.id.clone();
    env.node_runner(node_idx).run_until(
        |node| match &node.client().sync_handler.sync_status {
            SyncStatus::EpochSync(EpochSyncStatus::InProgress { source_peer_id, .. }) => {
                *source_peer_id == adversary_id
            }
            _ => false,
        },
        Duration::seconds(10),
    );

    // The forked proof is a valid proof. Only the comparison with the chain the
    // node has finalized can tell it from an honest one.
    let (forked_proof, _) = forked_chain.epoch_sync_proof.decode().unwrap();
    let forked_proof = forked_proof.into_v1();
    let client = env.node(node_idx).client();
    let epoch_manager = client.epoch_manager.as_ref();
    client.sync_handler.epoch_sync.verify_proof(&forked_proof, epoch_manager).unwrap();

    env.node_datas[node_idx].client_sender.send(EpochSyncResponseMessage {
        from_peer: adversary.id,
        proof: forked_chain.epoch_sync_proof.clone(),
        recv_permit: RecvMessagePermit::none(),
    });
    env.test_loop.run_for(Duration::seconds(1));
}

/// The anchor a node reads from its final head: the epoch after it and the
/// block producers of that epoch.
fn final_head_anchor(env: &TestLoopEnv, node_idx: usize) -> EpochSyncAnchor {
    let node = env.node(node_idx);
    let final_head = node.final_head();
    let chain = &node.client().chain;
    let final_header = chain.get_block_header(&final_head.last_block_hash).unwrap();
    EpochSyncAnchor::for_next_epoch(&final_header)
}

/// Signs the last final block of `epoch` with the keys of all its block
/// producers. The test derives every key from the account id.
fn endorse_last_final_block(epoch: &mut EpochSyncProofEpochData) {
    let header = &epoch.last_final_block_header;
    let endorsement = ApprovalInner::Endorsement(*header.hash());
    let approval_data = Approval::get_data_for_sig(&endorsement, header.height() + 1);
    let mut endorsements = vec![];
    for block_producer in &epoch.block_producers {
        let signer = create_test_signer(block_producer.account_id().as_str());
        let signature = signer.sign_bytes(&approval_data);
        endorsements.push(Some(Box::new(signature)));
    }
    epoch.this_epoch_endorsements_for_last_final_block = endorsements;
}

/// Rewrites the proof of the forked chain so that it has an entry for the
/// epoch of `anchor`, an epoch of the honest chain, with a block producer of
/// the adversary in it.
///
/// The entry to rewrite is the first one that ends above `local_head_height`.
/// The entry before it hands over to the copied epoch id and to the adversary,
/// and the validators of that entry sign the handover. This is what a holder of
/// their keys can do, and the result still verifies against genesis.
fn forge_proof_with_copied_epoch_id(
    forked_chain: &ForkedChain,
    anchor: &EpochSyncAnchor,
    local_head_height: BlockHeight,
) -> ForkedChain {
    let (proof, _) = forked_chain.epoch_sync_proof.decode().unwrap();
    let mut proof = proof.into_v1();
    let epoch_index = proof
        .all_epochs
        .iter()
        .position(|epoch| epoch.last_final_block_header.height() > local_head_height)
        .unwrap();
    // The first entry is tied to genesis and the last one to the block the
    // proof ends at. The rewrite must touch neither tie.
    assert!(epoch_index > 0, "the copied epoch must not be the first entry");
    assert!(epoch_index + 1 < proof.all_epochs.len(), "the copied epoch must not be the last");

    let adversary_signer = create_test_signer("adversary");
    let adversary_stake = ValidatorStake::new(
        adversary_signer.validator_id().clone(),
        adversary_signer.public_key(),
        Balance::from_near(1),
    );
    let forged_block_producers = vec![adversary_stake];
    let use_versioned_bp_hash_format = proof.all_epochs[epoch_index].use_versioned_bp_hash_format;
    let forged_bp_hash = compute_bp_hash_from_validator_stakes(
        &forged_block_producers,
        use_versioned_bp_hash_format,
    );
    assert_ne!(forged_bp_hash, anchor.bp_hash);

    // A changed header has a new hash, so it needs new endorsements. Nothing
    // in the proof checks the signature of the header itself.
    let prev_epoch = &mut proof.all_epochs[epoch_index - 1];
    let prev_header = Arc::make_mut(&mut prev_epoch.last_final_block_header);
    prev_header.set_next_epoch_id(anchor.epoch_id);
    prev_header.set_next_bp_hash(forged_bp_hash);
    prev_header.resign(&adversary_signer);
    endorse_last_final_block(prev_epoch);

    let epoch = &mut proof.all_epochs[epoch_index];
    epoch.block_producers = forged_block_producers;
    let header = Arc::make_mut(&mut epoch.last_final_block_header);
    header.set_epoch_id(anchor.epoch_id);
    header.resign(&adversary_signer);
    endorse_last_final_block(epoch);

    let (epoch_sync_proof, _) =
        CompressedEpochSyncProof::encode(&EpochSyncProof::V1(proof)).unwrap();
    ForkedChain {
        genesis_hash: forked_chain.genesis_hash,
        head_header: forked_chain.head_header.clone(),
        epoch_sync_proof,
    }
}

/// The entry of `proof` for `epoch_id`, if it has one.
fn find_proof_epoch<'a>(
    proof: &'a EpochSyncProofV1,
    epoch_id: &EpochId,
) -> Option<&'a EpochSyncProofEpochData> {
    proof.all_epochs.iter().find(|epoch| epoch.last_final_block_header.epoch_id() == epoch_id)
}

// Scenario: a stale node is served the epoch sync proof of another chain. That
// chain starts at the same genesis and the genesis validators' keys signed it,
// which is what a holder of old validator keys can produce. The proof verifies
// and ends far past the epoch sync horizon, so it asks for a data reset. The
// node must refuse, because the proof does not continue the chain the node has
// finalized.
//
// Setup:
//   - Two networks from one genesis, 4 validators, epoch_length=10. Only the
//     forked one runs money transfers, and it runs far past the horizon.
//   - On the honest network node 0 stops at height 30 and the rest run 1.5
//     epochs more, which makes node 0 stale but leaves it inside the horizon
//   - Node 0 restarts and at first hears only the adversary, which advertises
//     the head of the forked chain and serves its epoch sync proof
//
// Assertions:
//   - The forked proof passes `verify_proof` on node 0
//   - Node 0 does not signal EpochSyncDataReset
//   - Once node 0 hears the honest peers again, it follows its own chain
#[test]
fn test_stale_node_keeps_its_store_despite_proof_of_another_chain() {
    init_test_logger();

    let accounts = make_accounts(100);
    let mut env = build_network(&accounts, WIDE_EPOCH_SYNC_HORIZON);

    let kill_height = 3 * EPOCH_LENGTH;
    env.node_runner(0).run_until_head_height(kill_height);
    let node0_identifier = env.node_datas[0].identifier.clone();
    let killed_state = env.kill_node(&node0_identifier);
    env.node_runner(1).run_until_head_height(kill_height + EPOCH_LENGTH + EPOCH_LENGTH / 2);

    let forked_min_height = kill_height + (WIDE_EPOCH_SYNC_HORIZON + 3) * EPOCH_LENGTH;
    let forked_chain = run_forked_chain(&accounts, forked_min_height);

    let restart_id = format!("{}-restart", node0_identifier);
    let restarted_idx = env.restart_node(&restart_id, killed_state);
    let head_before = env.node(restarted_idx).head().height;

    let isolated = isolate_node(&env, restarted_idx);
    serve_forked_proof(&mut env, restarted_idx, &forked_chain);
    assert!(
        !env.test_loop.is_denylisted(&restart_id),
        "a proof of another chain must not delete the store"
    );

    // With the honest peers back, node 0 gets a proof of its own chain, which
    // leaves it inside the horizon, and it catches up with block sync.
    isolated.remove();
    env.node_runner(1).run_for_number_of_blocks(3 * EPOCH_LENGTH as usize);

    let restarted_head = env.node(restarted_idx).head().height;
    assert!(!env.test_loop.is_denylisted(&restart_id), "node 0 must keep its store");
    assert!(
        restarted_head > head_before,
        "node 0 should follow the honest chain, head stuck at {head_before}"
    );
}

// Scenario: the same stale node, but the adversary has read the honest chain.
// The forged proof names the epoch after the final head of the node by its
// real epoch id, and hands that epoch to a block producer of the adversary.
// Looking the epoch id up finds an entry, so only the comparison of the block
// producers tells the proof from an honest one.
//
// Assertions:
//   - The forged proof passes `verify_proof` on node 0
//   - The forged proof has an entry for the epoch after the final head of
//     node 0, with other block producers than the ones node 0 expects
//   - Node 0 does not signal EpochSyncDataReset
//   - Once node 0 hears the honest peers again, it follows its own chain
#[test]
fn test_stale_node_keeps_its_store_despite_proof_with_copied_epoch_id() {
    init_test_logger();

    let accounts = make_accounts(100);
    let mut env = build_network(&accounts, WIDE_EPOCH_SYNC_HORIZON);

    let kill_height = 3 * EPOCH_LENGTH;
    env.node_runner(0).run_until_head_height(kill_height);
    let node0_identifier = env.node_datas[0].identifier.clone();
    let killed_state = env.kill_node(&node0_identifier);
    env.node_runner(1).run_until_head_height(kill_height + EPOCH_LENGTH + EPOCH_LENGTH / 2);

    let forked_min_height = kill_height + (WIDE_EPOCH_SYNC_HORIZON + 3) * EPOCH_LENGTH;
    let forked_chain = run_forked_chain(&accounts, forked_min_height);

    let restart_id = format!("{}-restart", node0_identifier);
    let restarted_idx = env.restart_node(&restart_id, killed_state);
    let head_before = env.node(restarted_idx).head().height;

    let anchor = final_head_anchor(&env, restarted_idx);
    let forged_chain = forge_proof_with_copied_epoch_id(&forked_chain, &anchor, head_before);
    let (forged_proof, _) = forged_chain.epoch_sync_proof.decode().unwrap();
    let forged_proof = forged_proof.into_v1();
    let copied_epoch = find_proof_epoch(&forged_proof, &anchor.epoch_id).unwrap();
    let copied_epoch_bp_hash = compute_bp_hash_from_validator_stakes(
        &copied_epoch.block_producers,
        copied_epoch.use_versioned_bp_hash_format,
    );
    assert_ne!(copied_epoch_bp_hash, anchor.bp_hash);

    let isolated = isolate_node(&env, restarted_idx);
    serve_forked_proof(&mut env, restarted_idx, &forged_chain);
    assert!(
        !env.test_loop.is_denylisted(&restart_id),
        "a proof with other block producers must not delete the store"
    );

    isolated.remove();
    env.node_runner(1).run_for_number_of_blocks(3 * EPOCH_LENGTH as usize);

    let restarted_head = env.node(restarted_idx).head().height;
    assert!(!env.test_loop.is_denylisted(&restart_id), "node 0 must keep its store");
    assert!(
        restarted_head > head_before,
        "node 0 should follow the honest chain, head stuck at {head_before}"
    );
}
