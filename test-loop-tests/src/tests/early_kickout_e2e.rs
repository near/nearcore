//! End-to-end tests for early (mid-epoch) chunk producer kickout.
//!
//! `ProtocolFeature::EarlyKickout` tracks each chunk producer's
//! production stats within an epoch and, once a producer crosses the
//! mid-epoch thresholds, excludes it from the `DBCol::ChunkProducers`
//! assignment for the chunks anchored at later blocks. The excluded slot is
//! reassigned to a healthy replacement. These tests drive the whole pipeline
//! over a live test-loop chain:
//!
//! * `test_early_kickout_reassignment` — induce a real production miss with the
//!   adversarial chunk-skip message and assert the offending slot is reassigned
//!   while the shard keeps producing chunks (liveness).
//! * `slow_test_early_kickout_epoch_sync_bootstrap` — a fresh node epoch-syncs
//!   into a network that ALREADY has an active reassignment and must resolve
//!   chunk producers consistently with the full validators, with no
//!   `ChunkProducerNotInDB` errors.
//! * `slow_test_early_kickout_state_sync_under_active_kickout` — one scenario, two
//!   independently verified properties: a validator state-syncs a newly assigned
//!   shard while a blacklist is active, and the rows it holds deviate from the
//!   plain schedule in exactly the slots they should.
//! * `slow_test_early_kickout_across_resharding` — a persistently missing producer
//!   crosses a protocol-upgrade-driven resharding split: kickout fires under the
//!   base layout, fires again on the child shard the producer lands on, and the
//!   persisted rows across the split resolve with no `ChunkProducerNotInDB`.
//!
//! Production accumulates misses from epoch start but keeps the blacklist suppressed
//! through a 1000-block start-of-epoch grace, so the earliest exclusion is ~1000 blocks
//! in — far more than a test-loop chain can run. All of them therefore shrink both
//! thresholds through the builder's `early_kickout_thresholds` so the gate trips in tens
//! of blocks. Other tests keep the production defaults; the exact production values
//! (100 / 80% / 1000) stay covered by the epoch-manager unit tests that keep the
//! defaults. What these tests prove is the end-to-end wiring, which the thresholds do
//! not affect.

use crate::setup::builder::TestLoopBuilder;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::tests::early_kickout_probe::walk_anchor_rows;
use crate::tests::early_kickout_probe::{
    assert_blacklist_read_everywhere, assert_walk_window, probe_block_region,
};
use crate::tests::sync::state_sync::{
    assert_shard_shuffling_happened, assert_state_synced_for_reassigned_shard,
    get_boundary_accounts,
};
use crate::tests::sync::util::{TEST_EPOCH_SYNC_HORIZON, far_horizon_height};
use crate::utils::account::{
    create_account_id, create_validator_id, create_validators_spec, validators_spec_clients,
};
use crate::utils::certification::assert_certification_kept_up;
use crate::utils::execution::assert_execution_kept_up;
use crate::utils::node::{NodeRunner, TestLoopNode};
use crate::utils::setups::derive_new_epoch_config_from_boundary;
use crate::utils::transactions::{execute_money_transfers, make_accounts};
use borsh::BorshDeserialize;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_chain_configs::test_genesis::{TestEpochConfigBuilder, ValidatorsSpec};
use near_client::NetworkAdversarialMessage;
use near_client::client_actor::AdvProduceChunksMode;
use near_epoch_manager::{EarlyKickoutThresholds, EpochManagerAdapter};
use near_network::client::ProcessTxResponse;
use near_network::types::NetworkRequests;
use near_o11y::testonly::init_test_logger;
use near_primitives::epoch_info::EpochInfo;
use near_primitives::epoch_manager::EpochConfigStore;
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::stateless_validation::ChunkProductionKey;
use near_primitives::test_utils::{create_test_signer, create_user_test_signer};
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::validator_stake::ValidatorStake;
use near_primitives::types::{
    AccountId, AccountInfo, Balance, BlockHeight, EpochId, ShardId, ValidatorId,
    ValidatorInfoIdentifier,
};
use near_primitives::utils::get_block_shard_id;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_store::DBCol;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;

/// Grace window used by the reassignment and epoch-sync bootstrap tests, in blocks into
/// the epoch. Small enough that a test-loop chain clears it in seconds, large enough that
/// the first blocks of an epoch still cannot blacklist anyone. The state-sync case uses
/// tighter values of its own.
const TEST_EPOCH_GRACE_BLOCKS: u64 = 20;
/// Miss floor used by the reassignment and epoch-sync bootstrap tests. A target holding
/// ~half its shard's slots reaches this within ~10 heights of leaving the grace window.
const TEST_MIN_MISSES: u64 = 5;

/// A chunk producer on a shard that holds at least one other producer, so blacklisting it
/// leaves a clean replacement. Keeps the all-blacklisted keep-one rule out of the picture; it
/// would suppress the reassignment these tests are about.
fn pick_target_with_replacement(
    epoch_manager: &Arc<dyn EpochManagerAdapter>,
    epoch_id: &EpochId,
) -> AccountId {
    let epoch_info = epoch_manager.get_epoch_info(epoch_id).unwrap();
    let shard_layout = epoch_manager.get_shard_layout(epoch_id).unwrap();
    let target_id = shard_layout
        .shard_ids()
        .find_map(|shard_id| {
            let index = shard_layout.get_shard_index(shard_id).unwrap();
            let producers = &epoch_info.chunk_producers_settlement()[index];
            (producers.len() >= 2).then(|| producers[0])
        })
        .expect("need a shard with >= 2 chunk producers for a clean replacement");
    epoch_info.get_validator(target_id).account_id().clone()
}

/// Runs the node until `target` is blacklisted on some shard at the node's final head,
/// per `epoch_manager`'s aggregator view. With `pin_epoch`, final heads outside that
/// epoch are ignored, so the wait cannot be satisfied by a stale blacklist from a prior
/// epoch.
fn run_until_target_blacklisted(
    runner: &mut NodeRunner<'_>,
    epoch_manager: &Arc<dyn EpochManagerAdapter>,
    target: &AccountId,
    pin_epoch: Option<EpochId>,
) {
    let epoch_manager = epoch_manager.clone();
    let target = target.clone();
    runner.run_until(
        move |node| {
            let final_head = node.final_head();
            if pin_epoch.is_some_and(|pin| final_head.epoch_id != pin) {
                return false;
            }
            let Ok(epoch_info) = epoch_manager.get_epoch_info(&final_head.epoch_id) else {
                return false;
            };
            let Some(&target_id) = epoch_info.get_validator_id(&target) else {
                return false;
            };
            let Ok(blacklist) =
                epoch_manager.get_chunk_producer_blacklist(&final_head.last_block_hash)
            else {
                return false;
            };
            blacklist.values().any(|excluded| excluded.contains(&target_id))
        },
        Duration::seconds(300),
    );
}

/// What one [`scan_reassigned_target_slots`] pass observed. Call sites assert on these so
/// a scan that found no target slot or no blacklisting anchor cannot silently pass, and
/// failure messages carry them as diagnostics.
#[derive(Debug)]
struct ReassignmentScan {
    /// Heights where the plain schedule picks the target on the scanned shard.
    target_slots: u32,
    /// Target slots whose grandparent anchor blacklists the target on that shard.
    blacklisting_anchors: u32,
    /// Blacklisting anchors whose resolver returned a different validator. Every one is
    /// also asserted in place, so this can only grow past zero with correct rows.
    reassigned_slots: u32,
}

/// Scans heights from `from_height` down towards `epoch_start` (staying far enough above
/// it that the grandparent anchor is in the same epoch) for the target's own scheduled
/// slots on `shard`. For each slot whose grandparent anchor blacklists the target, the
/// DB-backed resolver must return exactly the blacklist-aware sample — the same
/// `sample_chunk_producer_excluding` pick the production row writer stores — which is never
/// the target. Mirrors the epoch-manager anti-flap unit test, end-to-end over the real
/// chain. Stops after two reassigned slots; the callers only need existence, not
/// exhaustiveness.
fn scan_reassigned_target_slots(
    node: &TestLoopNode,
    epoch_info: &EpochInfo,
    shard_layout: &ShardLayout,
    target_id: ValidatorId,
    shard: ShardId,
    from_height: BlockHeight,
    epoch_start: BlockHeight,
) -> ReassignmentScan {
    let client = node.client();
    let chain = &client.chain;
    let epoch_manager = client.epoch_manager.as_ref();
    let mut scan =
        ReassignmentScan { target_slots: 0, blacklisting_anchors: 0, reassigned_slots: 0 };
    let mut height = from_height;
    while height > epoch_start + 2 && scan.reassigned_slots < 2 {
        let is_target_slot =
            epoch_info.sample_chunk_producer(shard_layout, shard, height) == Some(target_id);
        if is_target_slot {
            scan.target_slots += 1;
            if let (Ok(anchor_hash), Ok(prev_hash)) = (
                chain.get_block_hash_by_height(height - 2),
                chain.get_block_hash_by_height(height - 1),
            ) {
                let anchor_blacklist =
                    epoch_manager.get_chunk_producer_blacklist(&anchor_hash).unwrap();
                let anchor_blacklists_target = anchor_blacklist
                    .get(&shard)
                    .is_some_and(|excluded| excluded.contains(&target_id));
                if anchor_blacklists_target {
                    scan.blacklisting_anchors += 1;
                    let resolved = epoch_manager
                        .get_chunk_producer_info_from_prev_block(&prev_hash, shard)
                        .unwrap_or_else(|err| {
                            panic!("resolver failed at height {height} shard {shard}: {err:?}")
                        });
                    let excluded = anchor_blacklist
                        .get(&shard)
                        .expect("anchor blacklists the target on this shard");
                    let expected_id = epoch_info
                        .sample_chunk_producer_excluding(shard_layout, shard, height, excluded)
                        .expect("a healthy replacement must remain (keep-one guard upstream)");
                    assert_ne!(
                        expected_id, target_id,
                        "excluding sampler must exclude the blacklisted target"
                    );
                    assert_eq!(
                        resolved,
                        epoch_info.get_validator(expected_id),
                        "row-backed resolver must equal the exact blacklist-aware sample \
                         at height {height} shard {shard}"
                    );
                    scan.reassigned_slots += 1;
                }
            }
        }
        height -= 1;
    }
    scan
}

/// Current-epoch (produced, expected) chunk stats for `account_id` on `shard_id` at
/// `block_hash`, from the aggregator-backed validator info. Returns (0, 0) when the shard
/// carries no expected slots for the validator yet — `shards_produced` only lists shards
/// with `expected > 0`, so absence is a valid early-epoch state, not an error.
fn chunk_stats_for_shard(
    epoch_manager: &Arc<dyn EpochManagerAdapter>,
    block_hash: CryptoHash,
    account_id: &AccountId,
    shard_id: ShardId,
) -> (u64, u64) {
    let info =
        epoch_manager.get_validator_info(ValidatorInfoIdentifier::BlockHash(block_hash)).unwrap();
    let validator = info
        .current_validators
        .iter()
        .find(|validator| &validator.account_id == account_id)
        .expect("account must be a current validator");
    match validator.shards_produced.iter().position(|&shard| shard == shard_id) {
        Some(index) => (
            validator.num_produced_chunks_per_shard[index],
            validator.num_expected_chunks_per_shard[index],
        ),
        None => (0, 0),
    }
}

/// Shard-layout identity per block over a walked header range, for asserting a window
/// spans exactly one resharding. Deliberately layout-only: row verification lives in
/// [`walk_anchor_rows`], and duplicating it here would let the two drift apart.
#[derive(Debug)]
struct LayoutHistory {
    /// Adjacent block pairs whose epochs disagree on the layout.
    transitions: u32,
    base_layout_blocks: u32,
    new_layout_blocks: u32,
}

/// Walks headers from `top_hash` down to height `low`, classifying each block's epoch
/// layout as `base_layout` or `new_layout` (any other layout is a fixture bug).
fn scan_layout_history(
    node: &TestLoopNode,
    top_hash: CryptoHash,
    low: BlockHeight,
    base_layout: &ShardLayout,
    new_layout: &ShardLayout,
) -> LayoutHistory {
    let client = node.client();
    let chain = &client.chain;
    let epoch_manager = client.epoch_manager.as_ref();
    let mut history = LayoutHistory { transitions: 0, base_layout_blocks: 0, new_layout_blocks: 0 };
    let mut prev_is_new: Option<bool> = None;
    let mut hash = top_hash;
    loop {
        let header = chain.get_block_header(&hash).unwrap();
        let layout = epoch_manager.get_shard_layout(header.epoch_id()).unwrap();
        let is_new = if layout == *new_layout {
            true
        } else if layout == *base_layout {
            false
        } else {
            panic!("unexpected shard layout at height {}: {layout:?}", header.height());
        };
        if prev_is_new.is_some_and(|prev| prev != is_new) {
            history.transitions += 1;
        }
        prev_is_new = Some(is_new);
        if is_new {
            history.new_layout_blocks += 1;
        } else {
            history.base_layout_blocks += 1;
        }
        if header.height() <= low {
            return history;
        }
        hash = *header.prev_hash();
    }
}

/// Flagship reassignment test.
///
/// Setup: 4 block+chunk producers over 2 shards (balance-shards puts 2
/// producers on each shard, so blacklisting one always leaves a clean
/// replacement and never trips the all-blacklisted keep-one rule),
/// `kickouts_standard_80_percent`, and an epoch long enough that the induced
/// miss crosses the mid-epoch thresholds well before the epoch boundary.
///
/// We stop one producer's chunk production with the adversarial message; its
/// assigned chunks are missed. Once the anchor is past the grace window and the
/// target has missed at least `TEST_MIN_MISSES` chunks at under 80% production,
/// it is blacklisted on its shard and the chunks it would have produced are
/// reassigned. We assert (a) the miss-induced reassignment (the stored producer
/// for the target's own scheduled slots is a different validator) and (b)
/// liveness (the shard keeps producing chunks after the reassignment).
#[test]
fn test_early_kickout_reassignment() {
    init_test_logger();

    // A 50%-share producer clears the grace and the miss floor within ~40 heights.
    // A 200-block epoch leaves comfortable margin so the reassignment lands
    // mid-epoch, before the standard end-of-epoch kickout.
    let epoch_length = 200;
    let validators_spec = create_validators_spec(4, 0);
    let clients = validators_spec_clients(&validators_spec);
    let genesis = TestLoopBuilder::new_genesis_builder()
        .epoch_length(epoch_length)
        .shard_layout(ShardLayout::multi_shard(2, 1))
        .validators_spec(validators_spec)
        .build();
    let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
        .kickouts_standard_80_percent()
        .build_store_for_genesis_protocol_version();
    let mut env = TestLoopBuilder::new()
        .early_kickout_thresholds(EarlyKickoutThresholds {
            min_misses: TEST_MIN_MISSES,
            epoch_grace_blocks: TEST_EPOCH_GRACE_BLOCKS,
        })
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(clients)
        .build();

    let epoch_manager = env.node(0).client().epoch_manager.clone();

    let target_account = {
        let head = env.node(0).head();
        pick_target_with_replacement(&epoch_manager, &head.epoch_id)
    };

    // Stop the target's chunk production. Its assigned chunks start being missed
    // so its production ratio falls below the early-kickout threshold.
    env.runner_for_account(&target_account).send_adversarial_message(
        NetworkAdversarialMessage::AdvProduceChunks(AdvProduceChunksMode::StopProduce),
    );

    // Condition-based wait (no fixed heights): run until the mid-epoch kickout
    // math blacklists the target on some shard, which requires the anchor to be
    // past the grace window with at least `TEST_MIN_MISSES` misses at under 80%.
    run_until_target_blacklisted(&mut env.node_runner(0), &epoch_manager, &target_account, None);

    let trigger_head = env.node(0).head().height;
    let trigger_epoch_id = env.node(0).final_head().epoch_id;

    // The reassignment only materializes in chunks whose grandparent anchor was
    // produced after the blacklist formed. Advance further (still within the same
    // long epoch) so those chunks exist, then assert the reassignment + liveness.
    env.node_runner(0).run_for_number_of_blocks(20);

    let observe = env.node(0);
    assert_eq!(
        observe.head().epoch_id,
        trigger_epoch_id,
        "reassignment window must stay in the triggering epoch"
    );
    let final_head = observe.final_head();
    let epoch_id = final_head.epoch_id;
    let epoch_info = epoch_manager.get_epoch_info(&epoch_id).unwrap();
    let shard_layout = epoch_manager.get_shard_layout(&epoch_id).unwrap();
    let target_id = *epoch_info
        .get_validator_id(&target_account)
        .expect("target must still be a validator in the triggering epoch");

    // Locate the target's shard and confirm a replacement remains.
    let target_shard = shard_layout
        .shard_ids()
        .find(|&shard_id| {
            let index = shard_layout.get_shard_index(shard_id).unwrap();
            epoch_info.chunk_producers_settlement()[index].contains(&target_id)
        })
        .expect("target must be a chunk producer");
    let target_shard_index = shard_layout.get_shard_index(target_shard).unwrap();
    assert!(
        epoch_info.chunk_producers_settlement()[target_shard_index].len() >= 2,
        "target shard must retain a non-blacklisted producer (keep-one guard)"
    );

    let blacklist =
        epoch_manager.get_chunk_producer_blacklist(&final_head.last_block_hash).unwrap();
    assert!(
        blacklist.get(&target_shard).is_some_and(|excluded| excluded.contains(&target_id)),
        "target must be blacklisted on shard {target_shard}"
    );

    let epoch_start = epoch_manager.get_epoch_start_height(&final_head.last_block_hash).unwrap();
    let chain = &observe.client().chain;

    // For the target's own scheduled slots (where the plain schedule picks it),
    // the DB-backed resolver must return a DIFFERENT validator once the
    // grandparent anchor has the target blacklisted.
    let scan = scan_reassigned_target_slots(
        &observe,
        epoch_info.as_ref(),
        &shard_layout,
        target_id,
        target_shard,
        final_head.height,
        epoch_start,
    );
    assert!(
        scan.reassigned_slots >= 1,
        "expected at least one miss-induced reassignment of the target's slots ({scan:?})"
    );

    // Liveness: after the reassignment the shard keeps producing chunks (does not
    // stall). Every block in a post-reassignment window (whose anchor blacklists
    // the target) must carry the offending shard's chunk. Tolerate skipped block
    // heights (only chunk production is stopped, but stay robust to scheduling
    // changes) while requiring enough blocks for the window to stay meaningful.
    let mut liveness_blocks = 0u32;
    for height in (trigger_head + 3)..=(trigger_head + 15) {
        let Ok(block) = chain.get_block_by_height(height) else {
            continue;
        };
        liveness_blocks += 1;
        assert!(
            block.header().chunk_mask()[target_shard_index],
            "shard chunk missing at height {height} after reassignment (shard stalled)"
        );
    }
    assert!(liveness_blocks >= 10, "liveness window too thin: only {liveness_blocks} blocks found");
}

/// Epoch-sync bootstrap into a network with an ACTIVE reassignment.
///
/// A fresh node bootstraps via epoch sync into a running EarlyKickout network in
/// which a chunk producer is ALREADY blacklisted (its slot reassigned) before the
/// node joins. This exercises the bootstrap path against a network with active
/// kickout and checks that the synced node resolves chunk producers consistently
/// with the full validators, with no `ChunkProducerNotInDB` errors and no
/// divergence.
///
/// Setup uses skewed stakes so one producer dominates its shard's chunk sampling
/// (accumulating misses quickly) while still sharing the shard with a healthy
/// replacement. Standard kickout thresholds are left at 0 so the target is never
/// removed at an epoch boundary; the early-kickout math keeps it blacklisted
/// mid-epoch, so the reassignment recurs every epoch.
///
/// The bootstrap property is checked three ways: (0) immediately after the
/// epoch-sync proof applies, the `EpochStart` row it writes for the synced epoch
/// exists and matches the source — without the fix the test dies here, in
/// seconds, instead of timing out on catch-up; (1) after catch-up, walking the
/// canonical chain from the head back to the epoch-sync-written first block,
/// every `ChunkProducers` row matches the source — across the synced epoch this
/// pins the blacklist-activation height and the reassigned producer per shard —
/// and the synced epoch's validator stats (which feed `next_bp_hash`) match the
/// source; and (2) across a post-sync window with the reassignment active the
/// node resolves every shard with no `ChunkProducerNotInDB`, agrees with the
/// source, and reproduces >= 1 real reassignment.
///
/// The 151->152 activation edge is intentionally not exercised here; it is
/// covered by the epoch-manager unit tests and the cold-storage boundary test.
#[test]
fn slow_test_early_kickout_epoch_sync_bootstrap() {
    init_test_logger();

    let epoch_length = 100;
    let target_account = create_validator_id(0);

    // Skewed stakes: validator0 dominates chunk-producer sampling on its shard
    // (~90% of slots), so it clears the grace and the miss floor within ~30
    // heights of each epoch start, while the shard still holds a healthy
    // replacement.
    let stakes = [1_000_000u128, 100_000, 100_000, 100_000];
    let validators: Vec<AccountInfo> = (0..4)
        .map(|i| {
            let account_id = create_validator_id(i);
            AccountInfo {
                public_key: create_test_signer(account_id.as_str()).public_key(),
                account_id,
                amount: Balance::from_near(stakes[i]),
            }
        })
        .collect();
    // The default epoch config leaves all kickout thresholds at 0 (no standard kickout).
    let mut env = TestLoopBuilder::new()
        .early_kickout_thresholds(EarlyKickoutThresholds {
            min_misses: TEST_MIN_MISSES,
            epoch_grace_blocks: TEST_EPOCH_GRACE_BLOCKS,
        })
        .epoch_length(epoch_length)
        .shard_layout(ShardLayout::multi_shard(2, 1))
        .validators_spec(ValidatorsSpec::raw(validators, 4, 4, 0))
        .build();

    let source_em = env.node(0).client().epoch_manager.clone();

    // induce the reassignment BEFORE the fresh node joins, so it syncs into a
    // network that already has an active kickout. StopProduce is permanent, so the
    // target keeps missing and (kickout thresholds at 0 -> never standard-kicked)
    // stays blacklisted in every epoch it accumulates enough misses.
    env.runner_for_account(&target_account).send_adversarial_message(
        NetworkAdversarialMessage::AdvProduceChunks(AdvProduceChunksMode::StopProduce),
    );

    // Run several epochs so (a) a fresh node is beyond the epoch-sync horizon,
    // forcing the far-horizon path, and (b) the target is blacklisted in the current
    // epoch. `far_horizon_height` is the same depth the sync tests use; anything
    // shallower makes the epoch-sync proof itself invalid ("need at least two epochs
    // in all_epochs") and silently degrades this into a header-sync-from-genesis
    // test. The condition wait then guarantees the blacklist has actually formed.
    env.node_runner(0).run_until_head_height(far_horizon_height(epoch_length));
    run_until_target_blacklisted(&mut env.node_runner(0), &source_em, &target_account, None);

    // Add a fresh non-validator node that must bootstrap from genesis while the
    // reassignment is active on the network.
    let new_account = create_account_id("ek_sync_node");
    let node_state = env
        .node_state_builder()
        .account_id(&new_account)
        .config_modifier(|config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.epoch_sync.epoch_sync_horizon_num_epochs = TEST_EPOCH_SYNC_HORIZON;
        })
        .build();
    let new_node_idx = env.add_node("ek_sync_node", node_state);
    let synced_em = env.node(new_node_idx).client().epoch_manager.clone();

    // Wait for the epoch-sync proof to apply: the follower's header head jumps from
    // genesis into the synced epoch (or past it — header sync applies whole batches
    // per event) in the same event that commits the proof's store update.
    env.node_runner(new_node_idx).run_until(
        |node| node.client().chain.header_head().unwrap().height > epoch_length,
        Duration::seconds(200),
    );

    // Assertion 0: the synced epoch's `EpochStart` row. It is the min-height row on
    // the follower: a fresh node has none before epoch sync (genesis writes none),
    // `apply_validated_proof` writes exactly one, and header sync only adds rows for
    // later epochs. The `height > 0` filter keeps the derivation correct even if a
    // genesis row ever appears. Without the fix there is no row at all and the test
    // fails HERE, in seconds, instead of timing out on catch-up.
    let (synced_epoch_id, synced_epoch_start) = {
        let synced_store = env.node(new_node_idx).store();
        let (epoch_id, height) = synced_store
            .iter(DBCol::EpochStart)
            .map(|(key, value)| {
                let epoch_id = EpochId(CryptoHash::try_from(&key[..]).unwrap());
                let height = BlockHeight::try_from_slice(&value).unwrap();
                (epoch_id, height)
            })
            .filter(|(_, height)| *height > 0)
            .min_by_key(|(_, height)| *height)
            .expect("epoch sync wrote no EpochStart row for the synced epoch");
        let source_height: Option<BlockHeight> =
            env.node(0).store().get_ser(DBCol::EpochStart, epoch_id.as_ref());
        assert_eq!(
            source_height,
            Some(height),
            "written EpochStart height disagrees with the source for epoch {epoch_id:?}"
        );
        (epoch_id, height)
    };
    // If epoch sync silently degraded into header sync from genesis, the min-height row
    // would be an early epoch's row (written by header processing) and the assertions
    // below would target the wrong epoch. Fail fast here instead.
    assert!(
        synced_epoch_start > epoch_length,
        "written epoch starts at {synced_epoch_start} - epoch sync did not run"
    );

    // Bring the fresh node to the network tip (epoch sync -> header -> state ->
    // block). The network keeps advancing (and the target keeps missing) while it
    // bootstraps, so the node syncs into a live, kicking network.
    {
        let synced_handle = env.node_datas[new_node_idx].client_sender.actor_handle();
        let source_handle = env.node_datas[0].client_sender.actor_handle();
        env.test_loop.run_until(
            |data| {
                data.get(&synced_handle).client.chain.head().unwrap().height
                    == data.get(&source_handle).client.chain.head().unwrap().height
            },
            Duration::seconds(200),
        );
    }

    // Confirm it really epoch-synced (skipped old epochs) rather than
    // block-syncing every block from genesis.
    let synced_tail = env.node(new_node_idx).tail();
    assert!(
        synced_tail > epoch_length,
        "synced node tail {synced_tail} should be past the first epoch (epoch sync skips blocks)"
    );

    // Assertion 1: walk the canonical chain from the catch-up head back to the
    // epoch-sync-written first block, comparing every `ChunkProducers` row against
    // the source. "Node joined" alone is too weak: attribution can diverge
    // (crediting the kicked-out producer for chunks its replacement made) well
    // before a wrong `next_bp_hash` surfaces. Across the synced epoch, row parity
    // pins the blacklist-activation height and the reassigned producer per shard;
    // later epochs cover each re-activation up to the head. The walk uses headers
    // (not the height index): header-synced heights have no canonical-index entry.
    // This must stay the FIRST assertion after catch-up — retention GC deletes
    // header-only hashes' rows once their heights leave the GC window, and the
    // synced epoch has about one epoch of margin here.
    {
        let synced = env.node(new_node_idx);
        let source = env.node(0);
        let final_head = synced.final_head();
        let synced_chain = &synced.client().chain;
        let synced_epoch_info = synced_em.get_epoch_info(&synced_epoch_id).unwrap();

        // Heights walked inside the synced epoch, for the offset check below.
        let mut synced_epoch_heights = HashSet::new();
        let mut reassigned_rows = 0u32;
        let mut hash = final_head.last_block_hash;
        loop {
            let header = synced_chain.get_block_header(&hash).unwrap_or_else(|e| {
                panic!("header walk broke at {hash} before the synced epoch start: {e:?}")
            });
            let height = header.height();
            assert!(
                height >= synced_epoch_start,
                "walk stepped below the synced epoch start {synced_epoch_start} without \
                 landing on it (reached {height}); wrong fork or missing written block"
            );
            let in_synced_epoch = header.epoch_id() == &synced_epoch_id;
            let shard_layout = synced_em.get_shard_layout(header.epoch_id()).unwrap();
            for shard_id in shard_layout.shard_ids() {
                let key = get_block_shard_id(&hash, shard_id);
                let synced_row: Option<ValidatorStake> =
                    synced.store().get_ser(DBCol::ChunkProducers, &key);
                let source_row: Option<ValidatorStake> =
                    source.store().get_ser(DBCol::ChunkProducers, &key);
                assert!(
                    synced_row.is_some(),
                    "ChunkProducers row missing on the synced node at height {height} shard \
                     {shard_id} (a GC'd range means this assertion ran too late in the test)"
                );
                assert_eq!(
                    synced_row, source_row,
                    "ChunkProducers row diverged from the source at height {height} shard \
                     {shard_id}"
                );
                // Reassignment pin: the TARGET's own slots deviating from the plain
                // schedule proves the blacklist was active for that anchor; only the
                // target misses chunks, so healthy producers' slots must never deviate
                // (negative path). Rows sample the producer at anchor height + 2, so
                // only anchors whose sample height stays inside the synced epoch count
                // (the walk visits height + 2 before height).
                if in_synced_epoch && synced_epoch_heights.contains(&(height + 2)) {
                    let planned = synced_epoch_info
                        .sample_chunk_producer(&shard_layout, shard_id, height + 2)
                        .map(|id| synced_epoch_info.get_validator(id).account_id().clone());
                    let stored = synced_row.as_ref().map(|stake| stake.account_id());
                    if planned.as_ref() == Some(&target_account) {
                        if stored != planned.as_ref() {
                            reassigned_rows += 1;
                        }
                    } else {
                        assert_eq!(
                            stored,
                            planned.as_ref(),
                            "healthy producer's slot reassigned at height {} shard {shard_id}",
                            height + 2
                        );
                    }
                }
            }
            if in_synced_epoch {
                synced_epoch_heights.insert(height);
            }
            if height == synced_epoch_start {
                assert!(
                    in_synced_epoch,
                    "block at the synced epoch start height belongs to {:?}, expected {:?}",
                    header.epoch_id(),
                    synced_epoch_id
                );
                break;
            }
            hash = *header.prev_hash();
        }
        assert!(
            synced_epoch_heights.len() as u64 >= epoch_length / 2,
            "synced-epoch coverage too thin: {} headers walked",
            synced_epoch_heights.len()
        );
        assert!(
            reassigned_rows >= 1,
            "no blacklist-driven reassignment found in the synced epoch's rows \
             ({} headers walked)",
            synced_epoch_heights.len()
        );

        // Aggregator-derived validator stats for the SYNCED epoch: the
        // produced/expected stats feed rewards and thus `next_bp_hash`. On the
        // follower, `get_validator_info(EpochId)` resolves the epoch start through
        // the `EpochStart` row that only exists because epoch sync now writes it.
        let synced_info =
            synced_em.get_validator_info(ValidatorInfoIdentifier::EpochId(synced_epoch_id)).expect(
                "synced node must compute validator info for the synced epoch \
                 (EpochOutOfBounds means the written EpochStart row is missing)",
            );
        let source_info = source_em
            .get_validator_info(ValidatorInfoIdentifier::EpochId(synced_epoch_id))
            .unwrap();
        assert_eq!(
            synced_info.current_validators, source_info.current_validators,
            "synced-epoch validator stats diverged between synced node and source"
        );
        // Raw epoch-summary parity: `current_validators` flattens the summary; the
        // raw row also covers kickouts, proposals and stats wholesale.
        let synced_summary = synced
            .store()
            .get(DBCol::EpochValidatorInfo, synced_epoch_id.as_ref())
            .map(|slice| slice.to_vec());
        let source_summary = source
            .store()
            .get(DBCol::EpochValidatorInfo, synced_epoch_id.as_ref())
            .map(|slice| slice.to_vec());
        assert!(synced_summary.is_some(), "synced node has no epoch summary for the synced epoch");
        assert_eq!(
            synced_summary, source_summary,
            "EpochValidatorInfo summary diverged for the synced epoch"
        );
        // Live-aggregator parity at the catch-up head. The head epoch's `EpochStart`
        // row comes from normal header processing, not the fix; this complements the
        // synced-epoch summary check above.
        let head_info = synced_em
            .get_validator_info(ValidatorInfoIdentifier::BlockHash(final_head.last_block_hash))
            .unwrap();
        let source_head_info = source_em
            .get_validator_info(ValidatorInfoIdentifier::BlockHash(final_head.last_block_hash))
            .unwrap();
        assert_eq!(
            head_info.current_validators, source_head_info.current_validators,
            "aggregator-derived validator stats diverged at the catch-up head"
        );
    }

    // Let the follower live through a FRESH epoch from its start, so its aggregator
    // covers that whole epoch (matching the source's; avoids the partial
    // mid-epoch-sync aggregator artifact). Capture that epoch, then wait for the
    // persistent miss to re-blacklist the target WITHIN it (finalized). Pinning to
    // `observe_epoch` is essential: the trailing final_head still sits in the prior
    // epoch (where the target was already blacklisted) right after the boundary, so
    // an unpinned wait would return immediately, before this epoch clears its own
    // grace window. Blacklist observed on the full-aggregator source.
    env.node_runner(new_node_idx).run_until_new_epoch();
    let observe_epoch = env.node(new_node_idx).head().epoch_id;
    run_until_target_blacklisted(
        &mut env.node_runner(new_node_idx),
        &source_em,
        &target_account,
        Some(observe_epoch),
    );
    // Post-blacklist runway so many of the target's own slots have a grandparent
    // anchor that blacklists it (still within the same epoch: ~30 + 20 < 100).
    env.node_runner(new_node_idx).run_for_number_of_blocks(20);

    // Assertion 2: scan the current (fully-processed) epoch on the FOLLOWER for the
    // target's own scheduled slots whose grandparent anchor blacklists it (blacklist
    // observed on the full-aggregator source, never the follower's partial one). For
    // each, the follower's DB-backed resolver must (a) agree with the source and (b)
    // return a DIFFERENT validator than the blacklisted target. Mirrors Test A's
    // proven scan, cross-checked follower-vs-source.
    let synced = env.node(new_node_idx);
    let synced_head = synced.head();
    let epoch_id = synced_head.epoch_id;
    let epoch_start = synced_em.get_epoch_start_height(&synced_head.last_block_hash).unwrap();
    let shard_layout = synced_em.get_shard_layout(&epoch_id).unwrap();
    let source_epoch_info = source_em.get_epoch_info(&epoch_id).unwrap();
    let target_id = *source_epoch_info
        .get_validator_id(&target_account)
        .expect("target must be a validator in the observed epoch");
    let target_shard = shard_layout
        .shard_ids()
        .find(|&shard_id| {
            let index = shard_layout.get_shard_index(shard_id).unwrap();
            source_epoch_info.chunk_producers_settlement()[index].contains(&target_id)
        })
        .expect("target must be a chunk producer");
    let synced_chain = &synced.client().chain;

    let mut reassigned = 0u32;
    let mut target_slots = 0u32;
    let mut blacklisting_anchors = 0u32;
    let mut height = synced_head.height;
    while height > epoch_start + 2 && reassigned < 2 {
        let is_target_slot =
            source_epoch_info.sample_chunk_producer(&shard_layout, target_shard, height)
                == Some(target_id);
        if is_target_slot {
            target_slots += 1;
            if let (Ok(anchor_hash), Ok(prev_hash)) = (
                synced_chain.get_block_hash_by_height(height - 2),
                synced_chain.get_block_hash_by_height(height - 1),
            ) {
                let anchor_blacklist =
                    source_em.get_chunk_producer_blacklist(&anchor_hash).unwrap();
                if anchor_blacklist
                    .get(&target_shard)
                    .is_some_and(|excluded| excluded.contains(&target_id))
                {
                    blacklisting_anchors += 1;
                    let synced_resolved = synced_em
                        .get_chunk_producer_info_from_prev_block(&prev_hash, target_shard)
                        .unwrap_or_else(|e| {
                            panic!(
                                "synced node failed to resolve chunk producer \
                                 (shard {target_shard}, height {height}): {e:?}"
                            )
                        });
                    let source_resolved = source_em
                        .get_chunk_producer_info_from_prev_block(&prev_hash, target_shard)
                        .unwrap();
                    assert_eq!(
                        synced_resolved.account_id(),
                        source_resolved.account_id(),
                        "synced node diverged from source at height {height} shard {target_shard}"
                    );
                    assert_ne!(
                        synced_resolved.account_id(),
                        &target_account,
                        "chunk at height {height} shard {target_shard} must be reassigned \
                         away from the blacklisted target"
                    );
                    reassigned += 1;
                }
            }
        }
        height -= 1;
    }
    assert!(
        reassigned >= 1,
        "synced node must reproduce at least one blacklist-driven reassignment \
         (epoch_start={epoch_start}, head={}, target_slots={target_slots}, \
          blacklisting_anchors={blacklisting_anchors})",
        synced_head.height
    );
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

/// State sync under an ACTIVE early kickout.
///
/// Two independently verified properties in one scenario: shard shuffling forces a validator
/// to state-sync a newly assigned shard while a producer is blacklisted, and the probe checks
/// the `DBCol::ChunkProducers` rows that validator holds.
///
/// This is the half `tests::sync::early_kickout_sync` cannot reach: there every anchor is
/// inside the grace window, so the blacklist is always empty and the reassignment write path
/// never runs. Here the grace is shrunk, and the blacklist has to rebuild from each epoch's own
/// stats since it resets at every boundary.
#[test]
fn slow_test_early_kickout_state_sync_under_active_kickout() {
    init_test_logger();

    // Tighter than the other two tests: this one needs many boundaries (see below), so epochs
    // must be short, and every epoch has to clear its own grace window.
    const GRACE_BLOCKS: u64 = 5;
    const MIN_MISSES: u64 = 3;

    // Fits grace, miss accumulation and a post-blacklist runway in one epoch.
    let epoch_length = 30;
    // 2 producers per shard, needed twice over: the stopped target always has a healthy
    // replacement, so the keep-one rule never fires and the shard never stalls; and the schedule
    // rotates with height, so the anchor-offset half of the oracle can bite.
    let validators_spec = create_validators_spec(6, 0);
    let clients = validators_spec_clients(&validators_spec);
    let accounts = make_accounts(10);
    // Deliberately no `kickouts_standard_80_percent()`: the default epoch config leaves the
    // end-of-epoch thresholds at 0, so the stopped target survives each boundary and keeps missing
    // chunks.
    // With standard kickout on it would be removed after the first epoch, leaving nobody to
    // rebuild the blacklist. The mid-epoch math ignores those thresholds anyway.
    let mut env = TestLoopBuilder::new()
        .early_kickout_thresholds(EarlyKickoutThresholds {
            min_misses: MIN_MISSES,
            epoch_grace_blocks: GRACE_BLOCKS,
        })
        .epoch_length(epoch_length)
        .shard_layout(ShardLayout::multi_shard_custom(get_boundary_accounts(3), 1))
        .validators_spec(validators_spec)
        .add_user_accounts(&accounts, Balance::from_near(10_000))
        .shuffle_shard_assignment_for_chunk_producers(true)
        .build();

    // Create nontrivial user state before the multi-epoch scenario.
    execute_money_transfers(&mut env.test_loop, &env.node_datas, &accounts).unwrap();

    let epoch_manager = env.node(0).client().epoch_manager.clone();
    let target_account = {
        let head = env.node(0).head();
        pick_target_with_replacement(&epoch_manager, &head.epoch_id)
    };
    env.runner_for_account(&target_account).send_adversarial_message(
        NetworkAdversarialMessage::AdvProduceChunks(AdvProduceChunksMode::StopProduce),
    );

    run_until_target_blacklisted(&mut env.node_runner(0), &epoch_manager, &target_account, None);

    // One boundary would be enough for the state sync, but four are needed for the shuffle to
    // provably move a shard: the genesis and first epochs carry an all-zero `rng_seed` so the
    // earliest boundaries do not redraw at all, and a redraw over a few producer groups can
    // return the identity permutation, which reads as "shuffling didn't happen" (measured).
    let mut probe_epoch = env.node(0).head().epoch_id;
    for boundary in 1..=4 {
        assert_eq!(
            env.node(0).final_head().epoch_id,
            probe_epoch,
            "boundary {boundary}: head and final head disagree on the epoch, so \
             `run_until_new_epoch` would skip a whole epoch instead of crossing the next \
             boundary"
        );
        env.node_runner(0).run_until_new_epoch();
        probe_epoch = env.node(0).head().epoch_id;
        // Pinning to the new epoch is essential: right after the boundary the trailing final
        // head still sits in the previous one, where the target is already blacklisted, so an
        // unpinned wait would return before this epoch clears its own grace window.
        run_until_target_blacklisted(
            &mut env.node_runner(0),
            &epoch_manager,
            &target_account,
            Some(probe_epoch),
        );
    }

    // Runway, so rows anchored after this epoch's blacklist formed exist to probe. Still inside
    // the same epoch (5 grace + a few misses + 10 < 30).
    env.node_runner(0).run_for_number_of_blocks(10);
    assert_eq!(
        env.node(0).head().epoch_id,
        probe_epoch,
        "probe window left the active-blacklist epoch"
    );

    assert_shard_shuffling_happened(&env, &clients);
    let state_synced = assert_state_synced_for_reassigned_shard(&env, &clients);
    tracing::info!(target: "test", ?state_synced, "validators that state-synced a reassigned shard");

    for idx in state_synced {
        let label = format!("active-kickout probe on node {idx}");
        let walk = probe_block_region(&env.node(idx), epoch_length);
        assert_walk_window(&walk, epoch_length / 2, &label);
        assert_blacklist_read_everywhere(&walk, &label);
        // Both directions: reassigned rows prove this node exercised the active-blacklist
        // row-writing path, plain rows prove the probe is not blanket-accepting deviation. Each
        // side is recomputed from this node's own accessor, never from another node's copy of
        // the row.
        assert!(
            walk.reassigned_rows > 0,
            "{label}: no row was reassigned away from a blacklisted plain sample, so the \
             active blacklist was never exercised ({walk:?})"
        );
        assert!(
            walk.plain_rows > 0,
            "{label}: no row followed the plain schedule, so the probe cannot tell a \
             reassignment from a blanket deviation ({walk:?})"
        );
    }
    assert_execution_kept_up(&env);
    assert_certification_kept_up(&env);
}

/// Early kickout across a resharding split.
///
/// A persistently missing chunk producer crosses a protocol-upgrade-driven (static)
/// resharding: genesis runs at `PROTOCOL_VERSION - 1` with a 2-shard layout, and the
/// upgrade to `PROTOCOL_VERSION` splits the shard holding the `"boundary"` account into
/// two children. The target producer sits on the shard being split and is stopped with
/// the adversarial message before the split, so the scenario drives:
///
/// 1. a kickout under the base layout (blacklist keyed by the parent shard id),
/// 2. the sticky assignment carrying the target onto a child shard id, where the
///    blacklist — which provably cannot cross an epoch boundary (aggregator epoch gate,
///    epoch-local ids) — has to re-accrue from the split epoch's own stats and fire
///    again, keyed by the child shard id, and
/// 3. `DBCol::ChunkProducers` rows written under both layouts, which the anchored
///    resolver must read across the boundary with no `ChunkProducerNotInDB`.
///
/// Asserted: (1) walking the rows across the split resolves everywhere (the probe's
/// walk fails on any missing row), (2) the reassignment persists on child-layout rows,
/// (3) the child shards keep producing chunks after the post-split kickout (liveness).
///
/// Static rather than dynamic resharding: dynamic resharding needs the parent shard to
/// keep producing to propose its own split, which would couple the trigger (a starved
/// producer) to the mechanism under test — same reasoning as
/// `resharding_missing_chunks.rs`. A dynamic-path variant needs a healthy split shard
/// and is a separate test.
#[ignore_spice(
    "TODO(spice-test, spice-resharding): Resharding under spice is not supported yet: the child shards never get a ChunkExtra, so none of their producers can produce a chunk and the child shards stall after the split."
)]
#[test]
fn slow_test_early_kickout_across_resharding() {
    init_test_logger();

    // Genesis runs one version back, so EarlyKickout must already be active there:
    // for the pre-split kickout and the row writes under the base layout.
    assert!(
        ProtocolFeature::EarlyKickout.enabled(PROTOCOL_VERSION - 1),
        "test requires EarlyKickout enabled at PROTOCOL_VERSION - 1 (the pre-split epochs)"
    );

    // Pre-split the target holds ~25% of its shard's slots (4 producers), so it clears
    // the 20-block grace with ~5 misses already accrued and trips the gate well before
    // the epoch ends; post-split its child-shard share only grows, so the re-accrued
    // trigger plus a 20-block runway and the liveness window still fit the split epoch.
    const EPOCH_LENGTH: u64 = 80;

    // Layout version 3 is required for `derive_shard_layout` to produce V2 children.
    let base_shard_layout = ShardLayout::multi_shard(2, 3);
    let boundary_account: AccountId = "boundary".parse().unwrap();
    let parent_shard_id = base_shard_layout.account_id_to_shard_id(&boundary_account);

    // 8 equal stakes so balance-assignment puts 4 producers on each base shard. Skewed
    // stakes would be harmful here: stake balancing can isolate a whale alone on a
    // shard, and the keep-one rule would then block the reassignment.
    let validators_spec = create_validators_spec(8, 0);
    let clients = validators_spec_clients(&validators_spec);
    let genesis = TestLoopBuilder::new_genesis_builder()
        .protocol_version(PROTOCOL_VERSION - 1)
        .epoch_length(EPOCH_LENGTH)
        .shard_layout(base_shard_layout.clone())
        .validators_spec(validators_spec)
        .build();

    // `from_genesis` leaves the end-of-epoch kickout thresholds at 0: the always-missing
    // target must survive every boundary (there are at least two before the split epoch)
    // to reach the child-shard settlement.
    let base_epoch_config = TestEpochConfigBuilder::from_genesis(&genesis).build();
    let (new_epoch_config, new_shard_layout) =
        derive_new_epoch_config_from_boundary(&base_epoch_config, &boundary_account);

    // Structural guards on the derived layout: exactly one shard (the parent) retires,
    // exactly two brand-new children replace it, the other shard survives unchanged.
    let base_ids: HashSet<ShardId> = base_shard_layout.shard_ids().collect();
    let new_ids: HashSet<ShardId> = new_shard_layout.shard_ids().collect();
    let retired: Vec<ShardId> = base_ids.difference(&new_ids).copied().collect();
    assert_eq!(retired, vec![parent_shard_id], "exactly the parent shard must retire");
    let children = new_shard_layout.get_children_shards_ids(parent_shard_id).unwrap();
    assert_eq!(children.len(), 2, "a single V2 split must create exactly two children");
    assert!(
        children.iter().all(|id| !base_ids.contains(id)),
        "child ids must be new: {children:?}"
    );
    assert_eq!(
        base_ids.intersection(&new_ids).count(),
        1,
        "exactly one shard must survive the split unchanged"
    );

    let epoch_config_store = EpochConfigStore::test(BTreeMap::from_iter([
        (PROTOCOL_VERSION - 1, Arc::new(base_epoch_config)),
        (PROTOCOL_VERSION, Arc::new(new_epoch_config)),
    ]));
    let mut env = TestLoopBuilder::new()
        .early_kickout_thresholds(EarlyKickoutThresholds {
            min_misses: TEST_MIN_MISSES,
            epoch_grace_blocks: TEST_EPOCH_GRACE_BLOCKS,
        })
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(clients)
        .build();

    let epoch_manager = env.node(0).client().epoch_manager.clone();

    // Target: first producer in the parent shard's genesis settlement. Store the
    // ACCOUNT id — ValidatorIds are epoch-local and must be re-resolved per epoch.
    let target_account = {
        let genesis_epoch_id = env.node(0).head().epoch_id;
        assert_eq!(
            epoch_manager.get_shard_layout(&genesis_epoch_id).unwrap(),
            base_shard_layout,
            "genesis epoch must run the base layout"
        );
        let genesis_epoch_info = epoch_manager.get_epoch_info(&genesis_epoch_id).unwrap();
        let parent_shard_index = base_shard_layout.get_shard_index(parent_shard_id).unwrap();
        let parent_settlement =
            &genesis_epoch_info.chunk_producers_settlement()[parent_shard_index];
        // Fixture precondition, loud fail if balance-assignment ever changes. Distinct
        // ids, not `len()`: the keep-one rule counts distinct producers, so a duplicate
        // entry would satisfy a length check vacuously. The post-split guards below
        // check the child settlements independently.
        assert_eq!(
            parent_settlement.iter().collect::<HashSet<_>>().len(),
            4,
            "fixture expects 8 equal-stake producers balanced 4/4 across 2 shards"
        );
        genesis_epoch_info.get_validator(parent_settlement[0]).account_id().clone()
    };

    // Stop the target's chunk production permanently: it keeps missing in every epoch,
    // so each epoch that clears its own grace window re-blacklists it.
    env.runner_for_account(&target_account).send_adversarial_message(
        NetworkAdversarialMessage::AdvProduceChunks(AdvProduceChunksMode::StopProduce),
    );

    // Pre-split kickout: the blacklist must form under the base layout, keyed by the
    // parent shard id.
    run_until_target_blacklisted(&mut env.node_runner(0), &epoch_manager, &target_account, None);
    let pre_trigger_head = env.node(0).final_head();
    assert_eq!(
        epoch_manager.get_shard_layout(&pre_trigger_head.epoch_id).unwrap(),
        base_shard_layout,
        "pre-split kickout must fire under the base layout"
    );
    {
        let pre_epoch_info = epoch_manager.get_epoch_info(&pre_trigger_head.epoch_id).unwrap();
        assert_eq!(
            pre_epoch_info.protocol_version(),
            PROTOCOL_VERSION - 1,
            "pre-split epoch must still run the old protocol version"
        );
        let pre_target_id = *pre_epoch_info
            .get_validator_id(&target_account)
            .expect("target must be a validator in the pre-split epoch");
        let blacklist =
            epoch_manager.get_chunk_producer_blacklist(&pre_trigger_head.last_block_hash).unwrap();
        assert!(
            blacklist
                .get(&parent_shard_id)
                .is_some_and(|excluded| excluded.contains(&pre_target_id)),
            "target must be blacklisted on the parent shard {parent_shard_id} pre-split"
        );
    }

    // Cross the resharding boundary. The timeout doubles as boundary liveness: if the
    // chain stalls at the split (e.g. on a missing row), this wait times out.
    {
        let epoch_manager = epoch_manager.clone();
        let new_shard_layout = new_shard_layout.clone();
        env.node_runner(0).run_until(
            move |node| {
                let epoch_id = node.head().epoch_id;
                epoch_manager.get_shard_layout(&epoch_id).unwrap() == new_shard_layout
            },
            Duration::seconds((5 * EPOCH_LENGTH) as i64),
        );
    }
    let split_epoch_id = env.node(0).head().epoch_id;
    let split_epoch_info = epoch_manager.get_epoch_info(&split_epoch_id).unwrap();
    assert_eq!(
        split_epoch_info.protocol_version(),
        PROTOCOL_VERSION,
        "split epoch must run the new protocol version"
    );
    // Standard kickout staying disabled is what keeps the always-missing target alive
    // through the boundaries; this `expect` guards that regression loudly.
    let split_target_id = *split_epoch_info
        .get_validator_id(&target_account)
        .expect("target must survive the boundary — standard kickout must stay disabled");

    // Fixture-condition asserts on where the target landed (they do not claim to prove
    // the sticky algorithm; that has its own unit coverage). Exactly one settlement also
    // makes the pinned any-shard blacklist wait below unambiguous.
    let target_shards: Vec<ShardId> = new_shard_layout
        .shard_ids()
        .filter(|&shard_id| {
            let index = new_shard_layout.get_shard_index(shard_id).unwrap();
            split_epoch_info.chunk_producers_settlement()[index].contains(&split_target_id)
        })
        .collect();
    assert_eq!(
        target_shards.len(),
        1,
        "target must hold slots on exactly one post-split shard, got {target_shards:?}"
    );
    let target_child_shard = target_shards[0];
    assert!(
        children.contains(&target_child_shard),
        "fixture requires the target to land on a child of the retired parent \
         {parent_shard_id}, got {target_child_shard}"
    );
    let target_child_index = new_shard_layout.get_shard_index(target_child_shard).unwrap();
    // Distinct ids for the same reason as the parent guard: the keep-one rule counts
    // distinct producers.
    assert!(
        split_epoch_info.chunk_producers_settlement()[target_child_index]
            .iter()
            .collect::<HashSet<_>>()
            .len()
            >= 2,
        "target's child shard must retain a healthy replacement (keep-one guard)"
    );

    // Blacklist-reset proof, part 1: at the first finalized observation inside the split
    // epoch the blacklist must be GLOBALLY empty (entry is a couple of blocks in: either
    // the last-final basis still sits in the previous epoch and the aggregator's epoch
    // gate holds, or the split epoch is inside its grace window), and the target's
    // child-epoch stats must sit below the miss floor. Without this, a hypothetical
    // carry-across bug — the pre-split blacklist surviving the boundary, possibly under
    // a stale epoch-local id or a stale shard key — would go unnoticed.
    env.node_runner(0).run_until(
        move |node| node.final_head().epoch_id == split_epoch_id,
        Duration::seconds(EPOCH_LENGTH as i64),
    );
    let split_entry_head = env.node(0).final_head();
    {
        let entry_blacklist =
            epoch_manager.get_chunk_producer_blacklist(&split_entry_head.last_block_hash).unwrap();
        assert!(
            entry_blacklist.is_empty(),
            "blacklist must reset at the split boundary, got {entry_blacklist:?}"
        );
    }
    let (entry_produced, entry_expected) = chunk_stats_for_shard(
        &epoch_manager,
        split_entry_head.last_block_hash,
        &target_account,
        target_child_shard,
    );
    assert!(
        entry_expected.saturating_sub(entry_produced) < TEST_MIN_MISSES,
        "split-epoch stats must start below the miss floor, got {entry_produced}/{entry_expected}"
    );

    // Post-split kickout: the blacklist reset at the boundary, so it has to re-accrue
    // from the split epoch's own stats and fire again, keyed by the child shard id.
    // The pin is load-bearing: unpinned, the wait would return instantly on the stale
    // pre-split blacklist still visible at a trailing final head.
    run_until_target_blacklisted(
        &mut env.node_runner(0),
        &epoch_manager,
        &target_account,
        Some(split_epoch_id),
    );
    let post_trigger_head = env.node(0).final_head();
    {
        let blacklist =
            epoch_manager.get_chunk_producer_blacklist(&post_trigger_head.last_block_hash).unwrap();
        assert!(
            blacklist
                .get(&target_child_shard)
                .is_some_and(|excluded| excluded.contains(&split_target_id)),
            "target must be blacklisted on its child shard {target_child_shard} \
             in the split epoch"
        );
    }
    // Blacklist-reset proof, part 2: the trigger came from misses accumulated INSIDE the
    // split epoch. Stats are read at the blacklist's own basis — the anchor's last-final
    // block, the same basis `get_chunk_producer_blacklist` and the production row writer use —
    // not at the newer post-trigger hash, so the floor check pins the exact stats that
    // produced the observed blacklist.
    let trigger_basis_hash = *epoch_manager
        .get_block_info(&post_trigger_head.last_block_hash)
        .unwrap()
        .last_final_block_hash();
    assert_eq!(
        epoch_manager.get_epoch_id(&trigger_basis_hash).unwrap(),
        split_epoch_id,
        "a non-empty split-epoch blacklist must use a last-final basis in the split epoch"
    );
    let (trigger_produced, trigger_expected) = chunk_stats_for_shard(
        &epoch_manager,
        trigger_basis_hash,
        &target_account,
        target_child_shard,
    );
    // Absent stats read as (0, 0), which the growth assert below would report as
    // "0 -> 0" — indistinguishable from misses simply not accumulating. Name the real
    // suspect first: the target is blacklisted on this shard, so it must have slots here.
    assert!(
        trigger_expected > 0,
        "target is blacklisted on child shard {target_child_shard} but has no expected \
         slots there at the blacklist basis — shard-key mismatch across the split?"
    );
    assert!(
        trigger_expected > entry_expected,
        "child-epoch expected slots must have grown, got {entry_expected} -> {trigger_expected}"
    );
    assert!(
        trigger_expected.saturating_sub(trigger_produced) >= TEST_MIN_MISSES,
        "the blacklist's last-final basis must have crossed the miss floor, \
         got {trigger_produced}/{trigger_expected}"
    );
    // Runway so chunks whose grandparent anchor blacklists the target exist to check.
    // Waits on the FINAL head, not the head: everything below reads `final_head`, and the
    // row walk's width bound is stated in terms of how far the final head advanced past
    // the trigger.
    env.node_runner(0).run_until_final_head_height(post_trigger_head.height + 20);
    assert_eq!(
        env.node(0).final_head().epoch_id,
        split_epoch_id,
        "post-split runway must stay in the split epoch"
    );

    let observe = env.node(0);
    let final_head = observe.final_head();

    // Requirement 2: the reassignment persists on CHILD-layout rows — the target's own
    // scheduled slots on the child shard resolve to a different validator wherever the
    // grandparent anchor blacklists it.
    let epoch_start = epoch_manager.get_epoch_start_height(&final_head.last_block_hash).unwrap();
    let scan = scan_reassigned_target_slots(
        &observe,
        split_epoch_info.as_ref(),
        &new_shard_layout,
        split_target_id,
        target_child_shard,
        final_head.height,
        epoch_start,
    );
    assert!(
        scan.target_slots > 0 && scan.blacklisting_anchors > 0 && scan.reassigned_slots > 0,
        "post-split reassignment scan on child shard {target_child_shard} is vacuous \
         or found no reassignment ({scan:?})"
    );

    // Requirement 1: every persisted row the anchored resolver needs across the split
    // exists and matches the blacklist-aware schedule. The walk fails on any
    // `ChunkProducerNotInDB`-shaped absence, truncation, or wrong row. `reassigned_rows`
    // is a global counter: it proves the window holds at least one blacklist-driven
    // reassignment; the child scan above pins the post-split region specifically.
    // `cross_epoch_heights > 0` pins that the cross-epoch resolver arm ran.
    //
    // A short pre-boundary margin is all the base-layout side needs for this claim, which
    // is about resolution ACROSS the split. Each same-epoch height re-aggregates from its
    // own epoch start, so reaching back through whole earlier epochs costs much more
    // without covering anything new; the pre-trigger region gets its own walk below.
    const PRE_SPLIT_MARGIN: u64 = 10;
    let low = epoch_start.saturating_sub(PRE_SPLIT_MARGIN);
    assert!(
        low > observe.tail() + 2,
        "walk floor {low} must stay above the GC tail {} plus the anchor offset",
        observe.tail()
    );
    let label = "cross-resharding walk";
    let walk = walk_anchor_rows(&observe, final_head.last_block_hash, low)
        .unwrap_or_else(|err| panic!("{label} failed before reaching {low}: {err:?}"));
    // The walk reaches exactly `low`, so passing `final_head.height - low + 1` here would
    // compare the width against itself. The runway above makes a real bound provable: the
    // blacklist cannot fire inside the grace, so the trigger sits at least
    // TEST_EPOCH_GRACE_BLOCKS into the epoch, and the runway then carries the final head 20
    // further.
    assert_walk_window(&walk, EPOCH_LENGTH / 2, label);
    assert_blacklist_read_everywhere(&walk, label);
    assert!(
        walk.reassigned_rows > 0,
        "{label}: no reassigned row, the window missed the blacklist-active regions \
         ({walk:?})"
    );
    assert!(
        walk.cross_epoch_heights > 0,
        "{label}: cross-epoch resolver arm never exercised ({walk:?})"
    );

    // The walked window must span exactly the resharding: one layout transition with
    // blocks on both sides. `cross_epoch_heights` above cannot tell layout changes from
    // ordinary epoch boundaries; this scan can, and does nothing else.
    let history = scan_layout_history(
        &observe,
        final_head.last_block_hash,
        low,
        &base_shard_layout,
        &new_shard_layout,
    );
    assert_eq!(
        history.transitions, 1,
        "walked window must span exactly one layout transition ({history:?})"
    );
    assert!(history.base_layout_blocks > 0, "no base-layout blocks walked ({history:?})");
    assert!(history.new_layout_blocks > 0, "no new-layout blocks walked ({history:?})");

    // The window above starts just before the split, so the PRE-split trigger gets its own
    // short walk: base-layout rows resolved as the base-layout blacklist came into force.
    // The window straddles the trigger rather than sitting below it — below it the blacklist
    // is still empty, so those rows would say nothing about exclusion. Height
    // `pre_trigger_head.height + 2` is inside the window and anchors ON `pre_trigger_head`,
    // whose blacklist was asserted non-empty above, so at least one walked row is
    // blacklist-affected and `blacklisted_rows` cannot be vacuously zero.
    const PRE_TRIGGER_WALK_ABOVE: u64 = 5;
    const PRE_TRIGGER_WALK_BELOW: u64 = 5;
    let pre_top = observe
        .client()
        .chain
        .get_block_hash_by_height(pre_trigger_head.height + PRE_TRIGGER_WALK_ABOVE)
        .expect("canonical block a few heights above the pre-split trigger");
    let pre_low = pre_trigger_head.height.saturating_sub(PRE_TRIGGER_WALK_BELOW);
    assert!(
        pre_low > observe.tail() + 3,
        "pre-trigger walk floor {pre_low} must stay above the GC tail {}",
        observe.tail()
    );
    let pre_label = "pre-split trigger walk";
    let pre_walk = walk_anchor_rows(&observe, pre_top, pre_low)
        .unwrap_or_else(|err| panic!("{pre_label} failed before reaching {pre_low}: {err:?}"));
    assert_walk_window(&pre_walk, PRE_TRIGGER_WALK_ABOVE + PRE_TRIGGER_WALK_BELOW, pre_label);
    assert_blacklist_read_everywhere(&pre_walk, pre_label);
    assert!(
        pre_walk.blacklisted_rows() > 0,
        "{pre_label}: no row resolved against a non-empty base-layout blacklist, so the \
         window sits entirely before the pre-split trigger ({pre_walk:?})"
    );

    // Requirement 3: liveness. After the post-split kickout, the target's child shard
    // must carry a chunk in EVERY observed block of the window (its slots are covered by
    // the replacement), and the sibling child must be producing too. The window starts
    // at +3 because rows only deviate once the grandparent anchor postdates the trigger.
    // Deliberately not a full-mask check: unrelated shards are not this test's claim.
    let chain = &observe.client().chain;
    let sibling_child =
        *children.iter().find(|&&id| id != target_child_shard).expect("two children exist");
    let sibling_index = new_shard_layout.get_shard_index(sibling_child).unwrap();
    let mut liveness_blocks = 0u32;
    let mut sibling_blocks = 0u32;
    for height in (post_trigger_head.height + 3)..=(post_trigger_head.height + 15) {
        let Ok(block) = chain.get_block_by_height(height) else {
            continue;
        };
        liveness_blocks += 1;
        assert!(
            block.header().chunk_mask()[target_child_index],
            "child shard {target_child_shard} chunk missing at height {height} after \
             reassignment (shard stalled)"
        );
        if block.header().chunk_mask()[sibling_index] {
            sibling_blocks += 1;
        }
    }
    assert!(liveness_blocks >= 10, "liveness window too thin: only {liveness_blocks} blocks found");
    assert!(
        sibling_blocks >= 2,
        "sibling child shard {sibling_child} must produce chunks at different heights in \
         the liveness window, got {sibling_blocks}"
    );
}

/// Transaction forwarding (`forward_tx`) and `active_validator` must exclude a
/// chunk producer that has been blacklisted by `EarlyKickout`.
#[test]
fn test_tx_forwarding_excludes_blacklisted_producer() {
    init_test_logger();

    let epoch_length = 200;
    let validators_spec = create_validators_spec(4, 0);
    let clients = validators_spec_clients(&validators_spec);
    let user_accounts = make_accounts(10);
    let genesis = TestLoopBuilder::new_genesis_builder()
        .epoch_length(epoch_length)
        .shard_layout(ShardLayout::multi_shard(2, 1))
        .validators_spec(validators_spec)
        .add_user_accounts(&user_accounts, Balance::from_near(10_000))
        .build();
    let epoch_config_store = TestEpochConfigBuilder::from_genesis(&genesis)
        .kickouts_standard_80_percent()
        .build_store_for_genesis_protocol_version();
    let mut env = TestLoopBuilder::new()
        .early_kickout_thresholds(EarlyKickoutThresholds {
            min_misses: TEST_MIN_MISSES,
            epoch_grace_blocks: TEST_EPOCH_GRACE_BLOCKS,
        })
        .genesis(genesis)
        .epoch_config_store(epoch_config_store)
        .clients(clients)
        .enable_rpc()
        .build();

    let epoch_manager = env.node(0).client().epoch_manager.clone();
    let target_account = {
        let head = env.node(0).head();
        pick_target_with_replacement(&epoch_manager, &head.epoch_id)
    };
    let target_idx =
        env.node_datas.iter().position(|data| data.account_id == target_account).unwrap();
    let rpc_idx = env.rpc_data_idx();

    env.runner_for_account(&target_account).send_adversarial_message(
        NetworkAdversarialMessage::AdvProduceChunks(AdvProduceChunksMode::StopProduce),
    );
    run_until_target_blacklisted(&mut env.node_runner(rpc_idx), &epoch_manager, &target_account, None);

    let head = env.rpc_node().head();
    let epoch_id = head.epoch_id;
    let epoch_info = epoch_manager.get_epoch_info(&epoch_id).unwrap();
    let shard_layout = epoch_manager.get_shard_layout(&epoch_id).unwrap();
    let target_id = *epoch_info.get_validator_id(&target_account).unwrap();
    let target_shard = shard_layout
        .shard_ids()
        .find(|&shard_id| {
            let index = shard_layout.get_shard_index(shard_id).unwrap();
            epoch_info.chunk_producers_settlement()[index].contains(&target_id)
        })
        .unwrap();
    let shard_producers: HashSet<AccountId> = epoch_manager
        .get_epoch_chunk_producers_for_shard(&epoch_id, target_shard)
        .unwrap()
        .into_iter()
        .collect();
    let sender = user_accounts
        .iter()
        .find(|acc| shard_layout.account_id_to_shard_id(acc) == target_shard)
        .expect("need a funded account on target_shard")
        .clone();

    // Advance until both RPC's header_head and target's head blacklist `target_id` and at least
    // one routing horizon height would plainly select `target_id` (non-vacuity).
    let em_wait = epoch_manager.clone();
    let ep_info_wait = epoch_info.clone();
    let layout_wait = shard_layout.clone();
    env.node_runner(rpc_idx).run_until(
        move |node| {
            let header_head = node.client().chain.header_head().unwrap();
            let bl = em_wait.get_chunk_producer_blacklist(&header_head.last_block_hash);
            if !bl
                .ok()
                .and_then(|m| m.get(&target_shard).map(|s| s.contains(&target_id)))
                .unwrap_or(false)
            {
                return false;
            }
            [1u64, 2, 3, 7].iter().any(|offset| {
                ep_info_wait.sample_chunk_producer(
                    &layout_wait,
                    target_shard,
                    header_head.height + offset,
                ) == Some(target_id)
            })
        },
        Duration::seconds(60),
    );
    // 1. `forward_tx` on the RPC node must exclude the blacklisted producer.
    let rpc_forwarded = Arc::new(Mutex::new(Vec::new()));
    let rpc_forwarded_clone = rpc_forwarded.clone();
    env.node_network(rpc_idx).observe_messages(
        NetworkRequestsMatcher::new(|request| matches!(request, NetworkRequests::ForwardTx(..))),
        move |request| {
            if let NetworkRequests::ForwardTx(account, tx) = request {
                rpc_forwarded_clone.lock().push((account.clone(), tx.get_hash()));
            }
        },
    );
    let rpc_header_head = env.rpc_node().client().chain.header_head().unwrap();
    let mut expected_rpc_targets = HashSet::new();
    for offset in [1u64, 2, 3, 7] {
        let predicted = epoch_manager
            .predict_chunk_producer_info(
                &rpc_header_head.last_block_hash,
                &ChunkProductionKey {
                    epoch_id,
                    height_created: rpc_header_head.height + offset,
                    shard_id: target_shard,
                },
            )
            .unwrap()
            .take_account_id();
        expected_rpc_targets.insert(predicted);
    }
    assert!(!expected_rpc_targets.contains(&target_account));

    let tx1 = SignedTransaction::send_money(
        1,
        sender.clone(),
        sender.clone(),
        &create_user_test_signer(&sender),
        Balance::from_near(1),
        rpc_header_head.last_block_hash,
    );
    let resp1 = env.rpc_node().process_tx(tx1.clone(), false);
    assert_eq!(resp1, ProcessTxResponse::RequestRouted);
    env.rpc_runner().run_for_number_of_blocks(1);
    let observed_rpc_targets: HashSet<AccountId> = rpc_forwarded
        .lock()
        .iter()
        .filter(|(_, h)| *h == tx1.get_hash())
        .map(|(acc, _)| acc.clone())
        .collect();
    assert!(!observed_rpc_targets.is_empty(), "RPC node must forward tx1");
    assert!(
        !observed_rpc_targets.contains(&target_account),
        "RPC node forwarded tx1 to blacklisted producer {target_account}"
    );
    assert_eq!(observed_rpc_targets, expected_rpc_targets);
    assert!(observed_rpc_targets.iter().all(|acc| shard_producers.contains(acc)));

    // 2. `active_validator` on the online blacklisted producer must return false, so a direct
    // RPC transaction is forwarded away instead of returning `ValidTx`.
    let em_wait = epoch_manager.clone();
    let ep_info_wait = epoch_info.clone();
    let layout_wait = shard_layout.clone();
    env.node_runner(target_idx).run_until(
        move |node| {
            let head = node.head();
            let bl = em_wait.get_chunk_producer_blacklist(&head.last_block_hash);
            if !bl
                .ok()
                .and_then(|m| m.get(&target_shard).map(|s| s.contains(&target_id)))
                .unwrap_or(false)
            {
                return false;
            }
            (1u64..=4).any(|offset| {
                ep_info_wait.sample_chunk_producer(&layout_wait, target_shard, head.height + offset)
                    == Some(target_id)
            })
        },
        Duration::seconds(60),
    );
    let target_forwarded = Arc::new(Mutex::new(Vec::new()));
    let target_forwarded_clone = target_forwarded.clone();
    env.node_network(target_idx).observe_messages(
        NetworkRequestsMatcher::new(|request| matches!(request, NetworkRequests::ForwardTx(..))),
        move |request| {
            if let NetworkRequests::ForwardTx(account, tx) = request {
                target_forwarded_clone.lock().push((account.clone(), tx.get_hash()));
            }
        },
    );
    let target_head = env.node(target_idx).head();
    let tx2 = SignedTransaction::send_money(
        2,
        sender.clone(),
        sender.clone(),
        &create_user_test_signer(&sender),
        Balance::from_near(1),
        target_head.last_block_hash,
    );
    let resp2 = env.node(target_idx).process_tx(tx2.clone(), false);
    assert_eq!(
        resp2,
        ProcessTxResponse::RequestRouted,
        "blacklisted validator must forward direct RPC tx instead of keeping it as active"
    );
    env.node_runner(target_idx).run_for_number_of_blocks(1);
    let observed_target_targets: HashSet<AccountId> = target_forwarded
        .lock()
        .iter()
        .filter(|(_, h)| *h == tx2.get_hash())
        .map(|(acc, _)| acc.clone())
        .collect();
    assert!(!observed_target_targets.is_empty(), "blacklisted validator must forward tx2");
    assert!(
        !observed_target_targets.contains(&target_account),
        "blacklisted validator must not forward tx2 to itself"
    );
}
