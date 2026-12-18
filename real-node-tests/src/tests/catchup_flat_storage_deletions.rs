use crate::cluster::{ClusterBuilder, Node, error_name};
use assert_matches::assert_matches;
use near_async::time::Duration;
use near_chain_configs::TrackedShardsConfig;
use near_primitives::action::{Action, DeleteAccountAction, TransferAction};
use near_primitives::errors::{ActionError, ActionErrorKind, TxExecutionError};
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{Balance, BlockId, BlockReference, Finality, ShardId};
use near_primitives::views::{ExecutionStatusView, FinalExecutionStatus};

#[ignore_spice(
    "TODO(spice-test): after catching up into epoch 4, the observer still answers view queries for the shard with UNAVAILABLE_SHARD"
)]
#[test]
fn ultra_slow_test_catchup_flat_storage_deletions() {
    // Setup: a validator that tracks the shard, and an observer that tracks it in epochs 0 and 1,
    // not in epochs 2 and 3, and again from epoch 4. So the observer has flat storage for the
    // shard from before, and catches up on it during epoch 3.
    let epoch_length = 10;
    let mut cluster = ClusterBuilder::new()
        .non_validators(1)
        .epoch_length(epoch_length)
        .node_config(0, |config| {
            config.tracked_shards_config = Some(TrackedShardsConfig::AllShards)
        })
        .node_config(1, |config| {
            let shard = ShardId::new(0);
            config.tracked_shards_config =
                Some(TrackedShardsConfig::Schedule(vec![vec![shard], vec![shard], vec![], vec![]]));
            config.consensus.state_sync_p2p_timeout = Duration::milliseconds(500);
        })
        .start();
    let validator_account = cluster.nodes[0].account_id();
    let observer_account = cluster.nodes[1].account_id();

    // Apply: in epoch 2, when the observer does not track the shard, restart it so that it opens
    // no flat storage, and delete its account.
    cluster.nodes[0].wait_for_height(2 * epoch_length + 5, Duration::seconds(120));
    cluster.nodes[1].restart();
    let error = cluster.nodes[1].view_account(&validator_account).unwrap_err();
    assert_eq!(error_name(&error), "UNAVAILABLE_SHARD");
    let validator = &cluster.nodes[0];
    let signer = cluster.nodes[1].signer();
    let delete = SignedTransaction::from_actions(
        validator.next_nonce(&signer),
        observer_account.clone(),
        observer_account.clone(),
        &signer,
        vec![Action::DeleteAccount(DeleteAccountAction {
            beneficiary_id: validator_account.clone(),
        })],
        validator.head_hash(),
    );
    let outcome = validator.send_tx_and_wait(&delete);
    assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_), "{outcome:?}");

    // Apply: run into epoch 4, so the observer caught up and tracks the shard again.
    validator.wait_for_height(4 * epoch_length + 5, Duration::seconds(120));
    cluster.nodes[1].wait_for_height(4 * epoch_length + 5, Duration::seconds(60));

    // Check: the observer finds the deleted account gone. Before #9485, catchup did not clear
    // the flat storage, so the account was still found there.
    let observer = &cluster.nodes[1];
    observer.view_account(&validator_account).unwrap();
    let error = observer.view_account(&observer_account).unwrap_err();
    assert_eq!(error_name(&error), "UNKNOWN_ACCOUNT");

    // Check: a transfer to the deleted account fails, and both nodes agree on the sender's
    // balance after it.
    let validator = &cluster.nodes[0];
    let signer = validator.signer();
    let transfer = SignedTransaction::from_actions(
        validator.next_nonce(&signer),
        validator_account.clone(),
        observer_account.clone(),
        &signer,
        vec![Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) })],
        validator.head_hash(),
    );
    let outcome = validator.send_tx_and_wait(&transfer);
    assert_matches!(
        &outcome.receipts_outcome[0].outcome.status,
        ExecutionStatusView::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::AccountDoesNotExist { .. },
            ..
        })),
        "{outcome:?}"
    );
    let final_block = validator.block(BlockReference::Finality(Finality::Final)).header.hash;
    let at_final_block = |node: &Node| {
        let block = BlockReference::BlockId(BlockId::Hash(final_block));
        node.view_account_at(block, &validator_account).unwrap().amount
    };
    assert_eq!(at_final_block(&cluster.nodes[0]), at_final_block(&cluster.nodes[1]));

    // Check: the observer keeps up with the validator.
    validator.wait_for_height(5 * epoch_length + 8, Duration::seconds(60));
    assert!(cluster.nodes[0].head_height() < cluster.nodes[1].head_height() + epoch_length / 2);
}
