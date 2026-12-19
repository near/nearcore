use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::transactions::get_shared_block_hash;
use near_async::messaging::Handler;
use near_async::time::Duration;
use near_client::GetStateChanges;
use near_crypto::{KeyType, SecretKey};
use near_jsonrpc_primitives::types::changes::{
    RpcStateChangesInBlockByTypeRequest, RpcStateChangesInBlockRequest,
};
use near_o11y::testonly::init_test_logger;
use near_primitives::action::{Action, AddKeyAction, DeleteKeyAction};
use near_primitives::hash::CryptoHash;
use near_primitives::test_utils::create_user_test_signer;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{
    AccountId, AccountWithPublicKey, Balance, BlockId, BlockReference, Gas, NonceIndex,
};
use near_primitives::views::{
    AccessKeyPermissionView, AccessKeyView, StateChangeCauseView, StateChangeKindView,
    StateChangeValueView, StateChangeWithCauseView, StateChangesRequestView,
};
use near_primitives_core::account::AccessKey;

#[test]
fn test_access_key_changes_includes_gas_key_nonces() {
    init_test_logger();

    let epoch_length = 10;
    let submitter: AccountId = "account2".parse().unwrap();
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .enable_rpc()
        .epoch_length(epoch_length)
        .add_user_account(&submitter, Balance::from_near(1_000_000))
        .build();

    let block_hash = get_shared_block_hash(&env.node_datas, &env.test_loop.data);
    // TODO(spice): Replace with get_next_nonce once it works with spice.
    // let nonce = get_next_nonce(&env.test_loop.data, &env.node_datas, &submitter);
    let nonce = 1;

    let num_nonces: NonceIndex = 2;
    let gas_key_secret = SecretKey::from_seed(KeyType::ED25519, "gas_key");
    let gas_key_public = gas_key_secret.public_key();
    let tx = SignedTransaction::from_actions(
        nonce,
        submitter.clone(),
        submitter.clone(),
        &create_user_test_signer(&submitter),
        vec![Action::AddKey(Box::new(AddKeyAction {
            public_key: gas_key_public.clone(),
            access_key: AccessKey::gas_key_full_access(num_nonces),
        }))],
        block_hash,
    );
    let outcome = env.rpc_runner().execute_tx(tx, Duration::seconds(5)).unwrap();
    let tx_block_hash = outcome.transaction_outcome.block_hash;
    let tx_block_header = env.rpc_node().client().chain.get_block_header(&tx_block_hash).unwrap();
    env.rpc_runner().run_until_block_executed(&tx_block_header, Duration::seconds(10));
    let mut rpc = env.rpc_node_mut();
    let view_client = rpc.view_client_actor();

    // Test AllAccessKey changes request
    let state_changes = view_client
        .handle(GetStateChanges {
            block_hash: tx_block_hash,
            state_changes_request: StateChangesRequestView::AllAccessKeyChanges {
                account_ids: vec![submitter.clone()],
            },
        })
        .unwrap();

    let access_key_updates = state_changes
        .iter()
        .filter(|sc| matches!(&sc.value, StateChangeValueView::AccessKeyUpdate { .. }))
        .count();
    let gas_key_nonce_updates = state_changes
        .iter()
        .filter(|sc| matches!(&sc.value, StateChangeValueView::GasKeyNonceUpdate { .. }))
        .count();
    assert_eq!(access_key_updates, 2); // One for the new gas key, one for the access key used to submit the tx.
    assert_eq!(gas_key_nonce_updates, num_nonces as usize);

    // Test SingleAccessKey changes request
    let state_changes = view_client
        .handle(GetStateChanges {
            block_hash: tx_block_hash,
            state_changes_request: StateChangesRequestView::SingleAccessKeyChanges {
                keys: vec![AccountWithPublicKey {
                    account_id: submitter,
                    public_key: gas_key_public.into(),
                }],
            },
        })
        .unwrap();
    let access_key_updates = state_changes
        .iter()
        .filter(|sc| matches!(&sc.value, StateChangeValueView::AccessKeyUpdate { .. }))
        .count();
    let gas_key_nonce_updates = state_changes
        .iter()
        .filter(|sc| matches!(&sc.value, StateChangeValueView::GasKeyNonceUpdate { .. }))
        .count();
    assert_eq!(access_key_updates, 1); // Only for the new gas key.
    assert_eq!(gas_key_nonce_updates, num_nonces as usize);
}

#[test]
fn test_contract_code_and_data_changes() {
    init_test_logger();

    let contract_id: AccountId = "account2".parse().unwrap();
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .enable_rpc()
        .add_user_account(&contract_id, Balance::from_near(1_000_000))
        .build();
    let code = near_test_contracts::rs_contract().to_vec();
    let not_matching_ids: Vec<Vec<AccountId>> =
        vec![vec![], vec!["account".parse().unwrap()], vec!["account2_extra".parse().unwrap()]];
    let with_other_ids = vec![
        "account2_missing1".parse().unwrap(),
        contract_id.clone(),
        "account2_missing2".parse().unwrap(),
    ];

    // Deploy the contract. Its receipt runs in the same block as the transaction.
    let deploy_tx = env.rpc_node().tx_deploy_contract(&contract_id, code.clone());
    let deploy_tx_hash = deploy_tx.get_hash();
    env.rpc_runner().run_tx(deploy_tx, Duration::seconds(5));
    let deploy_block_hash = env.rpc_node().execution_outcome_with_proof(deploy_tx_hash).block_hash;
    let deploy_receipt_id = env.rpc_node().tx_receipt_id(deploy_tx_hash);

    // Check: the block lists the account, its code and its access key as touched.
    assert_eq!(
        get_state_changes_in_block(&mut env, deploy_block_hash),
        vec![
            StateChangeKindView::AccountTouched { account_id: contract_id.clone() },
            StateChangeKindView::ContractCodeTouched { account_id: contract_id.clone() },
            StateChangeKindView::AccessKeyTouched { account_id: contract_id.clone() },
        ]
    );

    // Check: only requests that name the contract account return the code update.
    let code_changes = |env: &mut TestLoopEnv, account_ids: Vec<AccountId>| {
        get_state_changes(
            env,
            deploy_block_hash,
            StateChangesRequestView::ContractCodeChanges { account_ids },
        )
    };
    for account_ids in not_matching_ids.clone() {
        assert!(code_changes(&mut env, account_ids).is_empty());
    }
    for account_ids in [vec![contract_id.clone()], with_other_ids.clone()] {
        let changes = code_changes(&mut env, account_ids);
        let [change] = &changes[..] else { panic!("expected one change, got {changes:?}") };
        assert!(matches!(
            &change.cause,
            StateChangeCauseView::ReceiptProcessing { receipt_hash } if *receipt_hash == deploy_receipt_id
        ));
        assert!(matches!(
            &change.value,
            StateChangeValueView::ContractCodeUpdate { account_id, code: changed_code }
                if *account_id == contract_id && *changed_code == code
        ));
    }

    // Write two values to the same key in two transactions that land in the same block.
    let key = 42u64.to_le_bytes().to_vec();
    let write_tx = |env: &TestLoopEnv, value: u64| {
        let args = [key.clone(), value.to_le_bytes().to_vec()].concat();
        env.rpc_node().tx_call(
            &contract_id,
            &contract_id,
            "write_key_value",
            args,
            Balance::ZERO,
            Gas::from_teragas(300),
        )
    };
    let write_txs = vec![write_tx(&env, 10), write_tx(&env, 20)];
    let write_tx_hashes: Vec<_> = write_txs.iter().map(|tx| tx.get_hash()).collect();
    env.rpc_runner().run_txs_parallel(write_txs, Duration::seconds(5));
    let write_block_hash =
        env.rpc_node().execution_outcome_with_proof(write_tx_hashes[0]).block_hash;
    assert_eq!(
        env.rpc_node().execution_outcome_with_proof(write_tx_hashes[1]).block_hash,
        write_block_hash
    );
    let write_receipt_ids: Vec<_> =
        write_tx_hashes.iter().map(|tx_hash| env.rpc_node().tx_receipt_id(*tx_hash)).collect();

    // Check: the block lists the account, its access key and its data as touched.
    assert_eq!(
        get_state_changes_in_block(&mut env, write_block_hash),
        vec![
            StateChangeKindView::AccountTouched { account_id: contract_id.clone() },
            StateChangeKindView::AccessKeyTouched { account_id: contract_id.clone() },
            StateChangeKindView::DataTouched { account_id: contract_id.clone() },
        ]
    );

    // Check: requests with another account or another key prefix return nothing.
    let data_changes = |env: &mut TestLoopEnv, account_ids: Vec<AccountId>, key_prefix: &[u8]| {
        get_state_changes(
            env,
            write_block_hash,
            StateChangesRequestView::DataChanges {
                account_ids,
                key_prefix: key_prefix.to_vec().into(),
            },
        )
    };
    for account_ids in not_matching_ids {
        assert!(data_changes(&mut env, account_ids, &key).is_empty());
    }
    assert!(data_changes(&mut env, vec![contract_id.clone()], &24u64.to_le_bytes()).is_empty());

    // Check: both writes are reported, in order, for the full key, a shorter prefix, or no prefix.
    for (account_ids, key_prefix) in [
        (vec![contract_id.clone()], &key[..]),
        (with_other_ids, &key[..]),
        (vec![contract_id.clone()], &[][..]),
        (vec![contract_id.clone()], &key[..3]),
    ] {
        let changes = data_changes(&mut env, account_ids, key_prefix);
        let updates: Vec<_> = changes
            .iter()
            .map(|change| {
                let StateChangeCauseView::ReceiptProcessing { receipt_hash } = change.cause else {
                    panic!("unexpected cause {:?}", change.cause)
                };
                let StateChangeValueView::DataUpdate { account_id, key: changed_key, value } =
                    &change.value
                else {
                    panic!("unexpected change {:?}", change.value)
                };
                assert_eq!((account_id, changed_key.to_vec()), (&contract_id, key.clone()));
                (receipt_hash, value.to_vec())
            })
            .collect();
        assert_eq!(
            updates,
            vec![
                (write_receipt_ids[0], 10u64.to_le_bytes().to_vec()),
                (write_receipt_ids[1], 20u64.to_le_bytes().to_vec()),
            ]
        );
    }
}

#[test]
fn test_access_key_create_and_delete_changes() {
    init_test_logger();

    let creator: AccountId = "account2".parse().unwrap();
    let new_account: AccountId = "new.account2".parse().unwrap();
    let mut env = TestLoopBuilder::new()
        .validators(2, 0)
        .enable_rpc()
        .add_user_account(&creator, Balance::from_near(1_000_000))
        .build();
    let public_key = create_user_test_signer(&new_account).public_key();
    let not_matching_ids: Vec<Vec<AccountId>> = vec![
        vec![],
        vec!["new.account".parse().unwrap()],
        vec!["new.account2_extra".parse().unwrap()],
    ];
    let with_other_ids = vec![
        "new.account2_missing1".parse().unwrap(),
        new_account.clone(),
        "new.account2_missing2".parse().unwrap(),
    ];
    let all_key_changes = |env: &mut TestLoopEnv, block_hash, account_ids| {
        get_state_changes(
            env,
            block_hash,
            StateChangesRequestView::AllAccessKeyChanges { account_ids },
        )
    };
    let single_key_changes = |env: &mut TestLoopEnv, block_hash, keys| {
        get_state_changes(env, block_hash, StateChangesRequestView::SingleAccessKeyChanges { keys })
    };
    let new_account_key =
        AccountWithPublicKey { account_id: new_account.clone(), public_key: (&public_key).into() };

    // Create an account with a full access key. The receipt runs on the new account.
    let create_tx =
        env.rpc_node().tx_create_account(&creator, &new_account, Balance::from_near(10));
    let create_tx_hash = create_tx.get_hash();
    env.rpc_runner().run_tx(create_tx, Duration::seconds(5));
    let create_receipt_id = env.rpc_node().tx_receipt_id(create_tx_hash);
    let create_block_hash =
        env.rpc_node().execution_outcome_with_proof(create_receipt_id).block_hash;

    // Check: the receipt block lists the new account and its access key as touched.
    assert_eq!(
        get_state_changes_in_block(&mut env, create_block_hash),
        vec![
            StateChangeKindView::AccountTouched { account_id: new_account.clone() },
            StateChangeKindView::AccessKeyTouched { account_id: new_account.clone() },
        ]
    );

    // Check: only requests that name the new account return the added key.
    for account_ids in not_matching_ids.clone() {
        assert!(all_key_changes(&mut env, create_block_hash, account_ids).is_empty());
    }
    for account_ids in [vec![new_account.clone()], with_other_ids.clone()] {
        let changes = all_key_changes(&mut env, create_block_hash, account_ids);
        let [change] = &changes[..] else { panic!("expected one change, got {changes:?}") };
        assert!(matches!(
            &change.cause,
            StateChangeCauseView::ReceiptProcessing { receipt_hash } if *receipt_hash == create_receipt_id
        ));
        assert!(matches!(
            &change.value,
            StateChangeValueView::AccessKeyUpdate {
                account_id,
                public_key: changed_key,
                access_key: AccessKeyView { permission: AccessKeyPermissionView::FullAccess, .. },
            } if *account_id == new_account && *changed_key == public_key.clone().into()
        ));
    }

    // The new account deletes its own key. The receipt runs in the same block as the transaction.
    let delete_tx = env.rpc_node().tx_from_actions(
        &new_account,
        &new_account,
        vec![Action::DeleteKey(Box::new(DeleteKeyAction { public_key: public_key.clone() }))],
    );
    let delete_tx_hash = delete_tx.get_hash();
    env.rpc_runner().run_tx(delete_tx, Duration::seconds(5));
    let delete_receipt_id = env.rpc_node().tx_receipt_id(delete_tx_hash);
    let delete_block_hash =
        env.rpc_node().execution_outcome_with_proof(delete_receipt_id).block_hash;

    // Check: the receipt block lists the account and its access key as touched.
    assert_eq!(
        get_state_changes_in_block(&mut env, delete_block_hash),
        vec![
            StateChangeKindView::AccountTouched { account_id: new_account.clone() },
            StateChangeKindView::AccessKeyTouched { account_id: new_account.clone() },
        ]
    );

    // Check: requests with another account, no keys or another public key return nothing.
    for account_ids in not_matching_ids {
        assert!(all_key_changes(&mut env, delete_block_hash, account_ids).is_empty());
    }
    let other_public_key = create_user_test_signer(&creator).public_key();
    for keys in [
        vec![],
        vec![AccountWithPublicKey {
            account_id: "new.account2_missing1".parse().unwrap(),
            public_key: (&public_key).into(),
        }],
        vec![AccountWithPublicKey {
            account_id: new_account.clone(),
            public_key: other_public_key.into(),
        }],
    ] {
        assert!(single_key_changes(&mut env, delete_block_hash, keys).is_empty());
    }

    // Check: all request forms return the nonce update from the transaction, then the deletion
    // from the receipt.
    let delete_changes = [
        all_key_changes(&mut env, delete_block_hash, vec![new_account.clone()]),
        all_key_changes(&mut env, delete_block_hash, with_other_ids),
        single_key_changes(&mut env, delete_block_hash, vec![new_account_key.clone()]),
        single_key_changes(
            &mut env,
            delete_block_hash,
            vec![
                AccountWithPublicKey {
                    account_id: "new.account2_missing1".parse().unwrap(),
                    public_key: (&public_key).into(),
                },
                new_account_key,
            ],
        ),
    ];
    for changes in delete_changes {
        let [nonce_update, deletion] = &changes[..] else {
            panic!("expected two changes, got {changes:?}")
        };
        assert!(matches!(
            &nonce_update.cause,
            StateChangeCauseView::TransactionProcessing { tx_hash } if *tx_hash == delete_tx_hash
        ));
        assert!(matches!(
            &nonce_update.value,
            StateChangeValueView::AccessKeyUpdate { account_id, public_key: changed_key, .. }
                if *account_id == new_account && *changed_key == public_key.clone().into()
        ));
        assert!(matches!(
            &deletion.cause,
            StateChangeCauseView::ReceiptProcessing { receipt_hash } if *receipt_hash == delete_receipt_id
        ));
        assert!(matches!(
            &deletion.value,
            StateChangeValueView::AccessKeyDeletion { account_id, public_key: deleted_key }
                if *account_id == new_account && *deleted_key == public_key.clone().into()
        ));
    }
}

/// Calls the `changes` JSON-RPC method on the RPC node.
fn get_state_changes(
    env: &mut TestLoopEnv,
    block_hash: CryptoHash,
    state_changes_request: StateChangesRequestView,
) -> Vec<StateChangeWithCauseView> {
    let request = RpcStateChangesInBlockByTypeRequest {
        block_reference: BlockReference::BlockId(BlockId::Hash(block_hash)),
        state_changes_request,
    };
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(|client| client.changes(request), Duration::seconds(5))
        .unwrap();
    assert_eq!(response.block_hash, block_hash);
    response.changes
}

/// Calls the `block_effects` JSON-RPC method on the RPC node.
fn get_state_changes_in_block(
    env: &mut TestLoopEnv,
    block_hash: CryptoHash,
) -> Vec<StateChangeKindView> {
    let request = RpcStateChangesInBlockRequest {
        block_reference: BlockReference::BlockId(BlockId::Hash(block_hash)),
    };
    let response = env
        .rpc_runner()
        .run_with_jsonrpc_client(|client| client.block_effects(request), Duration::seconds(5))
        .unwrap();
    assert_eq!(response.block_hash, block_hash);
    response.changes
}
