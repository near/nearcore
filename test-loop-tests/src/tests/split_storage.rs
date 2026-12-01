use crate::setup::builder::{ArchivalKind, TestLoopBuilder};
use crate::utils::account::create_account_id;
use assert_matches::assert_matches;
use near_async::messaging::Handler;
use near_async::time::Duration;
use near_chain::Error;
use near_chain_configs::TrackedShardsConfig;
use near_client::{GetBlock, GetChunk, GetSplitStorageInfo};
use near_client_primitives::types::{GetBlockError, QueryError};
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::sharding::ChunkHash;
use near_primitives::types::{Balance, BlockId, BlockReference};
use near_store::DBCol;

/// Tests that an archival node with cold storage (split storage) has its cold
/// head advancing close to the final head, and still serves state that the
/// validator has garbage collected.
#[test]
fn test_split_storage_cold_head_advances() {
    init_test_logger();

    let epoch_length = 5;
    let gc_num_epochs_to_keep = 3;
    let creator = create_account_id("creator");
    let account = create_account_id("account.creator");
    let account_balance = Balance::from_near(1);
    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .enable_archival_node(ArchivalKind::Cold)
        .gc_num_epochs_to_keep(gc_num_epochs_to_keep)
        .add_user_accounts(&[creator.clone()], Balance::from_near(1_000_000))
        .build();

    // Create an account early in the chain, then delete it. After the delete,
    // the account exists only in the state of older blocks, and GC deletes
    // that state from hot storage later.
    let create_tx = env.validator().tx_create_account(&creator, &account, account_balance);
    env.validator_runner().run_tx(create_tx, Duration::seconds(5));
    let block_with_account = env.validator().last_executed().last_block_hash;
    let delete_tx = env.validator().tx_delete_account(&account, &creator);
    env.validator_runner().run_tx(delete_tx, Duration::seconds(5));

    // Run long enough for cold storage migration to have meaningful work.
    let target_height = epoch_length * (gc_num_epochs_to_keep + 2);
    env.archival_runner().run_until_head_height(target_height);

    // Query split storage info from the archival node's view client.
    let info = env.archival_node_mut().view_client_actor().handle(GetSplitStorageInfo {});
    let info = info.unwrap();

    // The hot DB should be of kind "Hot" when cold storage is configured.
    assert_eq!(info.hot_db_kind.as_deref(), Some("Hot"), "hot_db_kind should be Hot");

    // Head and final head should have advanced to at least our target.
    let head_height = info.head_height.expect("head_height should be set");
    let final_head_height = info.final_head_height.expect("final_head_height should be set");
    assert!(head_height >= target_height, "head should be at least {target_height}");
    assert!(final_head_height >= target_height - 10, "final head should be close to target");

    // Cold head should exist and be reasonably close to final head.
    let cold_head_height = info.cold_head_height.expect("cold_head_height should be set");
    assert!(
        cold_head_height >= final_head_height - 10,
        "cold head ({cold_head_height}) should be close to final head ({final_head_height})"
    );

    // The validator and the archival node's hot store have garbage collected
    // the block with the account.
    let validator_result = env.validator().view_account_balance_at(block_with_account, &account);
    assert_matches!(validator_result, Err(QueryError::UnknownBlock { .. }));
    let archival = env.archival_node();
    let archival_hot_header = archival.client().chain.get_block_header(&block_with_account);
    assert_matches!(archival_hot_header, Err(Error::DBNotFoundErr(_)));

    // The archival node still returns the account at that block, read from
    // cold storage. At their heads, the account does not exist on either node.
    assert_eq!(
        archival.view_account_balance_at(block_with_account, &account).unwrap(),
        account_balance
    );
    assert_matches!(archival.view_account_query(&account), Err(QueryError::UnknownAccount { .. }));
    let validator_result = env.validator().view_account_query(&account);
    assert_matches!(validator_result, Err(QueryError::UnknownAccount { .. }));

    #[cfg(feature = "test_features")]
    {
        env.validator_mut().validate_store();
        env.archival_node_mut().validate_store();
    }
}

/// Tests that a killed-and-restarted archival node with cold storage can catch
/// up from another archival node when the chain has advanced past the GC period.
///
/// 1. Set up a validator, the primary archival node, and a second archival node.
/// 2. Kill the second archival node after a few blocks.
/// 3. Advance the chain well past the GC period so the validator GCs old blocks.
/// 4. Restart the primary archival to clear its in-memory chunk cache. It then
///    has no cached parts and no DBCol::PartialChunks rows for old chunks, so
///    it must rebuild the parts it serves from DBCol::Chunks.
/// 5. Restart the second archival and verify it catches up from the primary one.
#[test]
fn test_split_storage_archival_node_sync() {
    init_test_logger();

    let epoch_length = 10;
    let gc_num_epochs_to_keep = 3;
    let mut env = TestLoopBuilder::new()
        .epoch_length(epoch_length)
        .enable_archival_node(ArchivalKind::Cold)
        .gc_num_epochs_to_keep(gc_num_epochs_to_keep)
        .build();

    // Add a second archival node right after warmup (small gap, will catch up
    // during normal block production).
    let archival2_identifier = "archival2";
    let archival2 = create_account_id(archival2_identifier);
    let archival2_state = env
        .node_state_builder()
        .account_id(&archival2)
        .cold_storage(true)
        .config_modifier(move |config| {
            config.tracked_shards_config = TrackedShardsConfig::AllShards;
            config.gc.gc_num_epochs_to_keep = gc_num_epochs_to_keep;
        })
        .build();
    env.add_node(archival2_identifier, archival2_state);

    let kill_height = env.validator().head().height + 1;
    env.runner_for_account(&archival2).run_until_head_height(kill_height);

    let killed_state = env.kill_node(archival2_identifier);

    // Advance the chain well past the GC period while the second archival is down.
    let target_height = kill_height + epoch_length * (gc_num_epochs_to_keep + 1);
    env.validator_runner().run_until_head_height(target_height);

    // Confirm the validator has GC'd an early block.
    let test_height = kill_height + 1;
    let early_block_req = GetBlock(BlockReference::BlockId(BlockId::Height(test_height)));
    let validator_result = env.validator_mut().view_client_actor().handle(early_block_req.clone());
    assert_matches!(validator_result, Err(GetBlockError::UnknownBlock { .. }));

    // archival2 will fetch the early chunks from the primary archival as parts.
    // The primary can serve parts from its in-memory cache, from
    // DBCol::PartialChunks, or by rebuilding them from DBCol::Chunks.
    // Restart the primary to clear its cache, and check that GC removed the
    // PartialChunks rows (cold storage never has them), so the primary must use
    // the rebuild path.
    let primary_identifier = env.node_datas[env.archival_data_idx()].identifier.clone();
    let primary_state = env.kill_node(&primary_identifier);
    env.restart_node(&format!("{primary_identifier}-restart"), primary_state);
    let early_block = env.archival_node_mut().view_client_actor().handle(early_block_req.clone());
    let early_chunk_hashes: Vec<CryptoHash> =
        early_block.unwrap().chunks.iter().map(|chunk| chunk.chunk_hash).collect();
    let primary_hot_store = env.archival_node().store();
    for chunk_hash in &early_chunk_hashes {
        assert!(!primary_hot_store.exists(DBCol::PartialChunks, chunk_hash.as_ref()));
    }

    // archival2 must not have the early chunks yet, so the restart has to fetch them.
    // The split store reads hot storage first and then cold storage.
    let archival2_split_store = killed_state.storage.split_store.as_ref().unwrap();
    for chunk_hash in &early_chunk_hashes {
        assert!(!archival2_split_store.exists(DBCol::PartialChunks, chunk_hash.as_ref()));
        assert!(!archival2_split_store.exists(DBCol::Chunks, chunk_hash.as_ref()));
    }

    // Restart the second archival — it must catch up the missing blocks
    // from the primary archival node (the validator no longer has them).
    let archival2_restart_identifier = format!("{}-restart", archival2_identifier);
    env.restart_node(&archival2_restart_identifier, killed_state);

    // Give the restarted node time to catch up.
    env.runner_for_account(&archival2).run_until_head_height(target_height + 1);

    // Confirm the restarted archival has the early block the validator GC'd.
    let archival2_result =
        env.node_for_account_mut(&archival2).view_client_actor().handle(early_block_req);
    assert!(
        archival2_result.is_ok(),
        "restarted archival should have block at height {test_height}"
    );

    // Confirm the restarted archival got the early chunks through the rebuild path.
    for chunk_hash in &early_chunk_hashes {
        let chunk_req = GetChunk::ChunkHash(ChunkHash(*chunk_hash));
        let chunk_result =
            env.node_for_account_mut(&archival2).view_client_actor().handle(chunk_req);
        assert!(chunk_result.is_ok(), "restarted archival should have chunk {chunk_hash}");
    }

    // Both archival nodes have the same chain from `target_height` back to genesis.
    let head_req = GetBlock(BlockReference::BlockId(BlockId::Height(target_height)));
    let head = env.node_for_account_mut(&archival2).view_client_actor().handle(head_req);
    let mut block_hash = head.unwrap().header.hash;
    while block_hash != CryptoHash::default() {
        let block_req = GetBlock(BlockReference::BlockId(BlockId::Hash(block_hash)));
        let archival2_block =
            env.node_for_account_mut(&archival2).view_client_actor().handle(block_req.clone());
        let primary_block = env.archival_node_mut().view_client_actor().handle(block_req);
        assert!(primary_block.is_ok(), "primary archival should have block {block_hash}");
        block_hash = archival2_block.unwrap().header.prev_hash;
    }

    // Verify cold storage is still functional after restart.
    let info =
        env.node_for_account_mut(&archival2).view_client_actor().handle(GetSplitStorageInfo {});
    let info = info.unwrap();
    assert_eq!(info.hot_db_kind.as_deref(), Some("Hot"));
    assert!(info.cold_head_height.is_some(), "cold head should be set after restart");
}
