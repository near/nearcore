//! Adversarial test for the verified-peer-height gate in `syncing_info`.
//!
//! A synced node at the tip (fresh head) is fed a fabricated far-ahead peer
//! height. The network layer records any peer's advertised block height
//! unconditionally, so this models an adversary advertising a false position
//! many epochs ahead. The gate must ignore the unvalidated claim: the node
//! keeps following the chain, never enters sync, and is never wiped.

use super::util::{TEST_EPOCH_SYNC_HORIZON, run_until_synced, track_sync_status};
use crate::setup::builder::TestLoopBuilder;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::setup::peer_manager_actor::ClientSenderForTestLoopNetwork;
use crate::setup::peer_manager_actor::TestLoopNetworkBlockInfo;
use crate::setup::state::NodeExecutionData;
use crate::tests::sync::util::far_horizon_height;
use crate::utils::account::create_account_id;
use crate::utils::certification::assert_certification_kept_up;
use crate::utils::execution::assert_execution_kept_up;
use crate::utils::transactions::{execute_money_transfers, make_accounts};
use assert_matches::assert_matches;
use near_async::messaging::{CanSend, Sender};
use near_async::time::Duration;
use near_chain::Error;
use near_chain_configs::TrackedShardsConfig;
use near_client::BlockResponse;
use near_client::Client;
use near_crypto::{KeyType, SecretKey};
use near_network::types::PeerInfo;
use near_o11y::span_wrapped_msg::SpanWrappedMessageExt;
use near_o11y::testonly::init_test_logger;
use near_primitives::block::{Approval, ApprovalInner, Block};
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::test_utils::create_test_signer;
use near_primitives::types::Balance;
use near_primitives::types::BlockHeight;
use near_primitives::types::{AccountId, EpochId};
use std::sync::Arc;

#[test]
fn test_synced_node_ignores_unverified_far_ahead_height() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height((TEST_EPOCH_SYNC_HORIZON + 3) * epoch_length);

    let victim_account = create_account_id("victim");
    let node_state = env
        .node_state_builder()
        .account_id(&victim_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
        })
        .build();
    let victim_idx = env.add_node("victim", node_state);
    run_until_synced(&mut env.test_loop, &env.node_datas, victim_idx, 0);

    // A real header with its height bumped past the epoch sync horizon, attributed
    // to an adversarial peer. `last_block_headers` keeps the max, so the claim
    // persists in every SetNetworkInfo push.
    let head = env.node(victim_idx).head();
    let head_before = head.height;
    let head_header =
        env.node(victim_idx).client().chain.get_block_header(&head.last_block_hash).unwrap();
    let mut fake_header = head_header.as_ref().clone();
    fake_header.set_height(head.height + (TEST_EPOCH_SYNC_HORIZON + 3) * epoch_length);
    let adversary = PeerInfo {
        id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, "adversary").public_key()),
        addr: None,
        account_id: None,
    };
    Sender::<TestLoopNetworkBlockInfo>::from(&env.node_datas[victim_idx])
        .send(TestLoopNetworkBlockInfo { peer: adversary, block_header: fake_header });

    let sync_history = track_sync_status(&mut env.test_loop, &env.node_datas, victim_idx);
    env.node_runner(0).run_for_number_of_blocks(2 * epoch_length as usize);

    let victim_client = env.node(victim_idx).client();
    let victim_head = victim_client.chain.head().unwrap().height;
    let status = victim_client.sync_handler.sync_status.as_variant_name();
    assert_eq!(status, "NoSync", "victim should stay NoSync, was {status}");
    assert!(victim_head > head_before, "victim should keep following the chain");
    assert!(
        sync_history.borrow().iter().all(|s| s == "NoSync"),
        "victim must not enter any sync phase after the adversarial far-ahead claim, saw {:?}",
        sync_history.borrow(),
    );
    assert!(!env.test_loop.is_denylisted("victim"), "victim must not be wiped");
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

#[test]
fn test_genesis_node_bootstraps() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .track_all_shards()
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));

    let syncer_account = create_account_id("syncer");
    let node_state = env
        .node_state_builder()
        .account_id(&syncer_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
        })
        .build();
    let syncer_idx = env.add_node("syncer", node_state);

    let sync_history = track_sync_status(&mut env.test_loop, &env.node_datas, syncer_idx);
    run_until_synced(&mut env.test_loop, &env.node_datas, syncer_idx, 0);

    // The genesis node runs the full far-horizon pipeline and returns to NoSync.
    let expected =
        ["AwaitingPeers", "NoSync", "EpochSync", "HeaderSync", "StateSync", "BlockSync", "NoSync"]
            .map(String::from);
    assert_eq!(sync_history.borrow().as_slice(), expected.as_slice());
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

#[test]
fn test_stale_node_syncs() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .track_all_shards()
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));

    // Sync fully first so the head is past genesis (past the bootstrap exemption).
    let syncer_account = create_account_id("syncer");
    let node_state = env
        .node_state_builder()
        .account_id(&syncer_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
        })
        .build();
    let syncer_idx = env.add_node("syncer", node_state);
    run_until_synced(&mut env.test_loop, &env.node_datas, syncer_idx, 0);

    // Advance past the horizon while it is down: the virtual clock moves with block
    // production, so its head goes stale and the tip lands in epochs it can't resolve.
    let killed_state = env.kill_node("syncer");
    env.node_runner(0).run_for_number_of_blocks(far_horizon_height(epoch_length) as usize);

    let restart_id = "syncer_restarted";
    let restarted_idx = env.restart_node(restart_id, killed_state);

    let sync_history = track_sync_status(&mut env.test_loop, &env.node_datas, restarted_idx);
    env.node_runner(0).run_for_number_of_blocks(2 * epoch_length as usize);

    // The staleness gate lets the node enter epoch sync, which then triggers the
    // epoch-sync data reset (the separately guarded issue), recorded by the test
    // loop as a denylist.
    let expected = ["AwaitingPeers", "NoSync", "EpochSync"].map(String::from);
    assert_eq!(sync_history.borrow().as_slice(), expected.as_slice());
    assert!(
        env.test_loop.is_denylisted(restart_id),
        "stale node should reach epoch sync and trigger the data reset"
    );
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

#[test]
fn test_node_inside_the_horizon_keeps_its_store_despite_far_ahead_claim() {
    init_test_logger();

    let epoch_length = 10;
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .epoch_length(epoch_length)
        .config_modifier(|config, _| {
            // The claim makes the node ask the adversary first, which never answers.
            // This timeout is what lets it move on to an honest peer while its head
            // is still inside the horizon.
            config.epoch_sync.timeout_for_epoch_sync = Duration::seconds(2);
        })
        .build();

    let kill_height = 3 * epoch_length;
    env.node_runner(0).run_until_head_height(kill_height);

    // Down long enough for the head to read as stale, but still near enough that
    // block sync can close the gap. Staleness needs `epoch_length` blocks and the
    // horizon allows `TEST_EPOCH_SYNC_HORIZON * epoch_length`.
    let node0_identifier = env.node_datas[0].identifier.clone();
    let killed_state = env.kill_node(&node0_identifier);
    env.node_runner(1).run_until_head_height(kill_height + epoch_length + epoch_length / 2);

    let restart_id = format!("{}-restart", node0_identifier);
    let restarted_idx = env.restart_node(&restart_id, killed_state);

    let head = env.node(restarted_idx).head();
    let head_before = head.height;
    let head_header =
        env.node(restarted_idx).client().chain.get_block_header(&head.last_block_hash).unwrap();
    let mut fake_header = head_header.as_ref().clone();
    fake_header.set_height(head.height + (TEST_EPOCH_SYNC_HORIZON + 3) * epoch_length);
    let adversary = PeerInfo {
        id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, "adversary").public_key()),
        addr: None,
        account_id: None,
    };
    env.shared_state.network_shared_state.mark_unresponsive(&adversary.id);
    Sender::<TestLoopNetworkBlockInfo>::from(&env.node_datas[restarted_idx])
        .send(TestLoopNetworkBlockInfo { peer: adversary, block_header: fake_header });

    env.node_runner(1).run_for_number_of_blocks(3 * epoch_length as usize);

    let restarted_head = env.node(restarted_idx).head().height;
    assert!(
        !env.test_loop.is_denylisted(&restart_id),
        "a claim alone must not delete the store of a node inside the horizon"
    );
    assert!(
        restarted_head > head_before,
        "node should follow the chain, head stuck at {head_before}"
    );
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

#[test]
fn test_max_prev_height_does_not_abort_node() {
    init_test_logger();

    let epoch_length = 10;
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .track_all_shards()
        .build();
    env.node_runner(0).run_until_head_height(2 * epoch_length);

    // A real block re-signed by the producer the victim samples for the forged
    // height, so it passes the producer signature check that guards the
    // ancestry-free approval verification.
    let head = env.node(0).head();
    let head_block = env.node(0).block(head.last_block_hash);
    let forged_height = head.height + far_horizon_height(epoch_length);
    let block_producer = env
        .node(0)
        .client()
        .epoch_manager
        .get_block_producer(&head.epoch_id, forged_height)
        .unwrap();
    let mut forged_block = head_block.as_ref().clone();
    forged_block.mut_header().set_height(forged_height);
    forged_block.mut_header().set_prev_height(u64::MAX);
    forged_block.mut_header().resign(&create_test_signer(block_producer.as_str()));

    let adversary = PeerId::new(SecretKey::from_seed(KeyType::ED25519, "adversary").public_key());
    let sync_history = track_sync_status(&mut env.test_loop, &env.node_datas, 0);
    env.node_datas[0].client_sender.send(
        BlockResponse { block: Arc::new(forged_block), peer_id: adversary, was_requested: false }
            .span_wrap(),
    );
    env.node_runner(0).run_for_number_of_blocks(2 * epoch_length as usize);

    assert!(env.node(0).head().height > head.height, "victim should keep following the chain");
    assert!(
        sync_history.borrow().iter().all(|status| status == "NoSync"),
        "victim must not enter any sync phase after the max prev_height claim, saw {:?}",
        sync_history.borrow(),
    );
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

// A long range attacker tries to force victim node into epoch sync.
//
// Scenario: a synced validator is fed a block that claims the genesis epoch and
// a height far past the tip. The genesis block producers sign it and approve
// it. Their keys stay valid for that epoch forever, even after they stop
// validating, so whoever obtains them can forge such a block. The
// verified-height gate must take approvals only from the head's epoch or the
// next one, so the block never starts sync.
//
// Setup:
//   - 4 validators, epoch_length=10, 4 shards, chain past the genesis epoch
//   - Forge a block in the genesis epoch, with height far ahead of the current
//     head, on top of a parent nobody has, so it stays an orphan and is never
//     marked invalid
#[test]
fn test_synced_node_ignores_far_ahead_block_from_old_epoch() {
    init_test_logger();

    let epoch_length = 10;
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .track_all_shards()
        .build();
    // Advance past the first three epochs since epoch ids are special there.
    env.node_runner(0).run_until_head_height(4 * epoch_length);

    let head = env.node(0).head();
    let head_block = env.node(0).block(head.last_block_hash);
    let forged_height = head.height + far_horizon_height(epoch_length);
    let forged_block =
        forge_block_in_genesis_epoch(env.node(0).client(), &head_block, forged_height);

    // The signatures on the forged block are valid for the genesis epoch, so
    // the epoch check alone is what makes the chain reject its approvals.
    let node = env.node(0);
    let chain = &node.client().chain;
    let result = chain.verify_header_approvals_without_ancestry(forged_block.header(), &head);
    assert_matches!(result, Err(Error::EpochOutOfBounds(_)));

    // Create a fictitious peer id for the adversary.
    let adversary_key = SecretKey::from_seed(KeyType::ED25519, "adversary");
    let adversary_id = PeerId::new(adversary_key.public_key());
    let adversary = PeerInfo { id: adversary_id, addr: None, account_id: None };
    env.shared_state.network_shared_state.mark_unresponsive(&adversary.id);

    let sync_history = track_sync_status(&mut env.test_loop, &env.node_datas, 0);
    relay_block_from_peer(&env.node_datas[0], &adversary, forged_block);
    env.node_runner(0).run_for_number_of_blocks(2 * epoch_length as usize);

    assert!(env.node(0).head().height > head.height, "victim should keep following the chain");
    assert!(
        sync_history.borrow().iter().all(|status| status == "NoSync"),
        "victim must not enter any sync phase after the old-epoch block, saw {:?}",
        sync_history.borrow(),
    );
    assert!(
        !env.test_loop.is_denylisted(&env.node_datas[0].identifier),
        "victim must not be wiped"
    );
}

/// `block` moved into the genesis epoch at `height`, on top of a parent nobody
/// has. The genesis epoch's producer for `height` signs it, and every genesis
/// block producer approves it.
fn forge_block_in_genesis_epoch(client: &Client, block: &Block, height: BlockHeight) -> Arc<Block> {
    let genesis_epoch_id = EpochId::default();
    let epoch_info = client.epoch_manager.get_epoch_info(&genesis_epoch_id).unwrap();
    let prev_hash = CryptoHash::hash_bytes(b"parent nobody has");
    let prev_height = height - 1;
    let approval_inner = ApprovalInner::Endorsement(prev_hash);
    let approval_data = Approval::get_data_for_sig(&approval_inner, height);

    // Approvals go in block producer settlement order, one per account.
    let mut approvers: Vec<AccountId> = vec![];
    for validator_id in epoch_info.block_producers_settlement() {
        let account_id = epoch_info.get_validator(*validator_id).account_id().clone();
        if !approvers.contains(&account_id) {
            approvers.push(account_id);
        }
    }
    let mut approvals = vec![];
    for account_id in &approvers {
        let signature = create_test_signer(account_id.as_str()).sign_bytes(&approval_data);
        approvals.push(Some(Box::new(signature)));
    }

    let block_producer =
        client.epoch_manager.get_block_producer(&genesis_epoch_id, height).unwrap();
    let block_producer_signer = create_test_signer(block_producer.as_str());
    let mut forged_block = block.clone();
    forged_block.mut_header().set_height(height);
    // The orphan checks compare the chunk mask with the chunks that are new at
    // the block's height, and a mismatch marks the block invalid. None of the
    // copied chunks is new at the raised height.
    let chunk_mask: Vec<bool> =
        forged_block.chunks().iter().map(|chunk| chunk.is_new_chunk()).collect();
    let header = forged_block.mut_header();
    header.set_chunk_mask(chunk_mask);
    header.set_epoch_id(genesis_epoch_id);
    header.set_prev_hash(prev_hash);
    header.set_prev_height(prev_height);
    header.set_approvals(approvals);
    header.resign(&block_producer_signer);
    Arc::new(forged_block)
}

/// One `PeerMessage::Block` from `peer`, as `NetworkState::handle_peer_message`
/// models it: the network records the advertised height before any validation,
/// and the block reaches the client.
fn relay_block_from_peer(node: &NodeExecutionData, peer: &PeerInfo, block: Arc<Block>) {
    let peer = peer.clone();
    let peer_id = peer.id.clone();
    let block_info = TestLoopNetworkBlockInfo { peer, block_header: block.header().clone() };
    Sender::<TestLoopNetworkBlockInfo>::from(node).send(block_info);
    let client_sender: ClientSenderForTestLoopNetwork = node.into();
    let block_response = BlockResponse { block, peer_id, was_requested: false };
    let future = client_sender.block.send_async(block_response.span_wrap());
    drop(future);
}

/// A block claiming `height` that no validator signed.
fn block_with_raised_height(block: &Block, height: BlockHeight) -> Arc<Block> {
    let mut raised = block.clone();
    raised.mut_header().set_height(height);
    // Without this the forged header keeps the real block's hash.
    raised.mut_header().init();
    Arc::new(raised)
}

// Scenario: a node in state sync is fed a fabricated far-ahead peer height while
// the real chain has not moved past its sync hash. The stale sync hash check must
// not act on that claim: acting on it sends the node through an EpochSyncDataReset.
//
// Setup:
//   - 4 validators, epoch_length=10, 4 shards
//   - Add a fresh node and drop its state part requests so it stays in StateSync
//   - Advertise a height many epochs ahead, from a peer id nobody vouches for
//   - Keep the honest chain below the stale threshold, so the claim is the only
//     thing that could trigger a reset
#[test]
fn test_state_syncing_node_ignores_unverified_far_ahead_height() {
    use near_client::SyncStatus;
    use near_client::sync::state::sync_hash_stale_above_height;
    use near_network::types::NetworkRequests;

    init_test_logger();

    let epoch_length = 10;
    let stale_sync_hash_threshold = 5;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));

    let victim_account = create_account_id("victim");
    let node_state = env
        .node_state_builder()
        .account_id(&victim_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
            config.state_sync.stale_sync_hash_threshold = stale_sync_hash_threshold;
        })
        .build();
    let victim_idx = env.add_node("victim", node_state);

    // Drop state part requests so state sync stays in progress.
    env.node_network(victim_idx).drop_messages(NetworkRequestsMatcher::new(|request| {
        matches!(request, NetworkRequests::StateRequestPart { .. })
    }));

    env.node_runner(victim_idx).run_until(
        |node| matches!(node.client().sync_handler.sync_status, SyncStatus::StateSync(_)),
        Duration::seconds(20),
    );
    let SyncStatus::StateSync(state_sync_status) =
        &env.node(victim_idx).client().sync_handler.sync_status
    else {
        unreachable!("run_until returned only once in state sync")
    };
    let victim_sync_hash = state_sync_status.sync_hash;
    let sync_hash_height =
        env.node(0).client().chain.get_block_header(&victim_sync_hash).unwrap().height();

    let head_block = env.node(0).head_block();
    let fake_block = block_with_raised_height(&head_block, sync_hash_height + 10 * epoch_length);
    let attacker = PeerInfo {
        id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, "attacker").public_key()),
        addr: None,
        account_id: None,
    };
    env.shared_state.network_shared_state.mark_unresponsive(&attacker.id);
    relay_block_from_peer(&env.node_datas[victim_idx], &attacker, fake_block);

    env.node_runner(0).run_for_number_of_blocks(3);

    // The honest chain must stay below the threshold, or it would be the one asking
    // for the reset and the assertion below would prove nothing.
    let validator_height = env.node(0).head().height;
    let stale_threshold =
        sync_hash_stale_above_height(sync_hash_height, epoch_length, stale_sync_hash_threshold);
    assert!(
        validator_height <= stale_threshold,
        "honest height {validator_height} must stay at or below {stale_threshold}",
    );
    let SyncStatus::StateSync(state_sync_status) =
        &env.node(victim_idx).client().sync_handler.sync_status
    else {
        panic!("the claim pushed the victim out of state sync")
    };
    assert_eq!(state_sync_status.sync_hash, victim_sync_hash);
    assert!(!env.test_loop.is_denylisted("victim"), "victim must not be wiped");
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

// Scenario: a node bootstrapping from genesis is fed a fabricated far-ahead peer
// height before it starts. Peer selection must not collapse onto that one peer:
// every sync request would go to it, and the node would never sync.
//
// Setup:
//   - 4 validators, epoch_length=10, 4 shards, network past the epoch sync horizon
//   - Advertise a height many epochs ahead, from a peer id nobody vouches for
//   - Add a fresh node and let the full pipeline run
#[test]
fn test_bootstrapping_node_syncs_despite_far_ahead_claim() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));

    let syncer_account = create_account_id("syncer");
    let node_state = env
        .node_state_builder()
        .account_id(&syncer_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
            // The node learns the attacker's advertised height before any honest
            // peer relays a block, so it asks the attacker first. This timeout is
            // what lets it notice and move on inside the test's deadline.
            config.epoch_sync.timeout_for_epoch_sync = Duration::seconds(2);
        })
        .build();
    let syncer_idx = env.add_node("syncer", node_state);

    let head = env.node(0).head();
    let head_block = env.node(0).block(head.last_block_hash);
    let fake_block = block_with_raised_height(&head_block, head.height + 10 * epoch_length);
    let attacker = PeerInfo {
        id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, "attacker").public_key()),
        addr: None,
        account_id: None,
    };
    env.shared_state.network_shared_state.mark_unresponsive(&attacker.id);
    relay_block_from_peer(&env.node_datas[syncer_idx], &attacker, fake_block);

    run_until_synced(&mut env.test_loop, &env.node_datas, syncer_idx, 0);
    assert!(!env.test_loop.is_denylisted("syncer"), "syncer must not be wiped");
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

// Scenario: a fresh node still trusts the genesis epoch, so a block forged with
// genesis keys far past the tip proves its height to it. Once epoch sync moves
// the trusted tip to a recent epoch, that height must stop counting. Otherwise
// state sync's stale sync hash check acts on it and wipes the node, and once
// synced the node would start syncing toward it.
//
// Setup:
//   - 4 validators, epoch_length=10, 4 shards, chain past the epoch sync horizon
//   - Add a fresh node and relay it a genesis-epoch block forged far past the
//     tip, from a peer that never answers, before it epoch syncs
//   - Let the full pipeline run, then keep the chain going
#[test]
fn test_bootstrapping_node_drops_height_proved_by_genesis_epoch() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));

    let syncer_account = create_account_id("syncer");
    let node_state = env
        .node_state_builder()
        .account_id(&syncer_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
            // The attacker advertises the highest height, so the node may ask
            // it for the epoch sync proof first. This timeout lets it move on
            // inside the test's deadline.
            config.epoch_sync.timeout_for_epoch_sync = Duration::seconds(2);
        })
        .build();
    let syncer_idx = env.add_node("syncer", node_state);

    let head = env.node(0).head();
    let head_block = env.node(0).block(head.last_block_hash);
    let forged_height = head.height + 100 * epoch_length;
    let forged_block =
        forge_block_in_genesis_epoch(env.node(0).client(), &head_block, forged_height);
    let attacker = PeerInfo {
        id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, "attacker").public_key()),
        addr: None,
        account_id: None,
    };
    env.shared_state.network_shared_state.mark_unresponsive(&attacker.id);
    relay_block_from_peer(&env.node_datas[syncer_idx], &attacker, forged_block);

    run_until_synced(&mut env.test_loop, &env.node_datas, syncer_idx, 0);
    assert!(!env.test_loop.is_denylisted("syncer"), "syncer must not be wiped");

    let synced_height = env.node(syncer_idx).head().height;
    let sync_history = track_sync_status(&mut env.test_loop, &env.node_datas, syncer_idx);
    env.node_runner(0).run_for_number_of_blocks(2 * epoch_length as usize);
    assert!(
        env.node(syncer_idx).head().height > synced_height,
        "syncer should keep following the chain"
    );
    assert!(
        sync_history.borrow().iter().all(|status| status == "NoSync"),
        "synced node must not sync toward the forged height, saw {:?}",
        sync_history.borrow(),
    );
}

// Scenario: two peers advertise the same fabricated far-ahead height and never
// answer. They are fewer than half of the candidates, so the median stays at the
// honest head, and the honest peers stay in the window.
//
// Setup:
//   - 4 validators, epoch_length=10, 4 shards, network past the epoch sync horizon
//   - Two unresponsive peers advertise a height many epochs ahead
//   - Add a fresh node with the default epoch sync timeout
#[test]
fn slow_test_bootstrapping_node_syncs_despite_two_unresponsive_far_ahead_peers() {
    init_test_logger();

    let epoch_length = 10;
    let accounts = make_accounts(100);
    let mut env = TestLoopBuilder::new()
        .validators(4, 0)
        .num_shards(4)
        .epoch_length(epoch_length)
        .add_user_accounts(&accounts, Balance::from_near(1_000_000))
        .build();

    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));

    let syncer_account = create_account_id("syncer");
    let node_state = env
        .node_state_builder()
        .account_id(&syncer_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
        })
        .build();
    env.add_node("syncer", node_state);
    let syncer_idx = env.node_datas.len() - 1;

    let head = env.node(0).head();
    let head_block = env.node(0).client().chain.get_block(&head.last_block_hash).unwrap();
    let fake_block = block_with_raised_height(&head_block, head.height + 10_000 * epoch_length);
    for seed in ["far_ahead_peer_one", "far_ahead_peer_two"] {
        let far_ahead_peer = PeerInfo {
            id: PeerId::new(SecretKey::from_seed(KeyType::ED25519, seed).public_key()),
            addr: None,
            account_id: None,
        };
        env.shared_state.network_shared_state.mark_unresponsive(&far_ahead_peer.id);
        relay_block_from_peer(&env.node_datas[syncer_idx], &far_ahead_peer, fake_block.clone());
    }

    let syncer_handle = env.node_datas[syncer_idx].client_sender.actor_handle();
    let source_handle = env.node_datas[0].client_sender.actor_handle();
    let sync_deadline = Duration::minutes(5);
    env.test_loop.run_until(
        |data| {
            let syncer_height = data.get(&syncer_handle).client.chain.head().unwrap().height;
            let source_height = data.get(&source_handle).client.chain.head().unwrap().height;
            syncer_height == source_height
        },
        sync_deadline,
    );
    assert!(!env.test_loop.is_denylisted("syncer"), "syncer must not be wiped");
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}
