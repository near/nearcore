use super::GAS_PRICE;
use crate::access_keys::initial_nonce_value;
use crate::config::{ecc_cost, exec_fee, safe_gas_to_balance, total_send_fees, tx_cost};
use crate::conversions::Convert;
use crate::tests::{
    MAX_ATTACHED_GAS, create_receipt_for_create_account, create_receipt_with_actions, set_config,
    set_sha256_cost,
};
use crate::wallet_contract::{
    eth_wallet_global_contract_hash, is_earlier_eth_wallet_global_contract_hash,
};
use crate::{
    ActionResult, ApplyResult, ApplyState, PrevBlockContext, Runtime, ValidatorAccountsUpdate,
    action_add_key,
};
use crate::{
    EccDryRun, EccDryRunContext, ExternalCallsInChunk, PostState, PostStateNodes,
    PostStateReadyCallback, dry_run_external_call,
};
use crate::{SignedValidPeriodTransactions, total_prepaid_exec_fees};
use crate::{external_call_verdict, find_skipped_transactions};
use assert_matches::assert_matches;
use bytesize::ByteSize;
use itertools::Itertools;
use near_crypto::{InMemorySigner, KeyType, PublicKey, PublicKeyHandle, SecretKey, Signer};
use near_o11y::testonly::init_test_logger;
use near_parameters::parameter_table::FeeComponent;
use near_parameters::{ActionCosts, ExtCosts, RuntimeConfig, RuntimeConfigStore};
use near_primitives::account::{
    AccessKey, AccessKeyPermission, Account, AccountContract, FunctionCallPermission,
};
use near_primitives::action::delegate::{DelegateAction, NonDelegateAction, SignedDelegateAction};
use near_primitives::action::{
    Action, DeleteAccountAction, DeterministicStateInitAction, GlobalContractIdentifier,
    TransferToGasKeyAction, UniversalStateInitAction, UseGlobalContractAction,
};
use near_primitives::apply::ApplyChunkReason;
use near_primitives::bandwidth_scheduler::BlockBandwidthRequests;
use near_primitives::congestion_info::{
    BlockCongestionInfo, CongestionControl, CongestionInfo, ExtendedCongestionInfo,
};
use near_primitives::deterministic_account_id::{
    DeterministicAccountStateInit, DeterministicAccountStateInitV1,
};
use near_primitives::errors::{
    ActionError, ActionErrorKind, ActionsValidationError, CompilationError,
    DepositCostFailureReason, EpochError, ExternalCallChunkLimit, FunctionCallError,
    InvalidTxError, MissingTrieValue, ReceiptValidationError, RuntimeError, TxExecutionError,
};
use near_primitives::fees::{compute_receipt_congestion_gas, compute_receipt_congestion_size};
use near_primitives::hash::{CryptoHash, hash};
use near_primitives::num_rational::Rational32;
use near_primitives::receipt::{
    ActionReceipt, ActionReceiptV3, AuthorizationContext, CreationProtocolVersion, DataReceipt,
    GlobalContractDistributionReceipt, PromiseYieldIndices, Receipt, ReceiptEnum, ReceiptOrigin,
    ReceiptOriginTransaction, ReceiptToTxInfo, ReceiptToTxInfoV1, ReceiptV0, StateStoredReceipt,
    StateStoredReceiptMetadata, VersionedReceiptEnum,
};
use near_primitives::shard_layout::{ShardLayout, ShardUId};
use near_primitives::state::PartialState;
use near_primitives::stateless_validation::contract_distribution::CodeHash;
use near_primitives::test_utils::{MockEpochInfoProvider, account_new};
use near_primitives::transaction::{
    AddKeyAction, CreateAccountAction, DeleteKeyAction, DeployContractAction, ECC_METHOD_NAME,
    EccTransaction, ExecutionMetadata, ExecutionOutcome, ExecutionOutcomeWithId, ExecutionStatus,
    SignedTransaction, TransactionEnvelope, TransactionNonce, TransferAction,
};
use near_primitives::trie_key::{GlobalContractCodeIdentifier, TrieKey};
use near_primitives::types::{
    AccountId, Balance, BlockHeight, Compute, EpochId, EpochInfoProvider, Gas, MerkleHash, Nonce,
    NonceIndex, ShardId, StateChangeCause,
};
use near_primitives::universal_state_init::{
    RawStateInit, UniversalStateInit, UniversalStateInitV1,
};
use near_primitives::utils::{
    create_ecc_outcome_id, create_receipt_id_from_transaction,
    derive_near_deterministic_account_id, derive_universal_account_id,
};
use near_primitives::version::{
    MIN_SUPPORTED_PROTOCOL_VERSION, PROTOCOL_VERSION, ProtocolFeature, ProtocolVersion,
};
use near_primitives_core::chains::{MAINNET, TESTNET};
use near_store::test_utils::TestTriesBuilder;
use near_store::trie::outgoing_metadata::{OutgoingMetadatas, ReceiptGroupsConfig};
use near_store::trie::receipts_column_helper::{ShardsOutgoingReceiptBuffer, TrieQueue};
use near_store::trie::{AccessOptions, NewTrieNodes};
use near_store::{
    KeyLookupMode, MissingTrieValueContext, PartialStorage, ShardTries, StorageError, Trie,
    TrieAccess, TrieUpdate, enqueue_promise_yield_timeout, get_access_key, get_account,
    get_gas_key_nonce, get_postponed_receipt, get_received_data, has_promise_yield_receipt,
    remove_account, set_access_key, set_account, set_gas_key_nonce, set_promise_yield_indices,
};
use near_vm_runner::logic::HostError;
use near_vm_runner::logic::errors::FunctionCallError as VMFunctionCallError;
use near_vm_runner::{ContractCode, FilesystemContractRuntimeCache, NoContractRuntimeCache};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::slice::from_ref;
use std::sync::Arc;
use std::sync::mpsc::TryRecvError;
use testlib::runtime_utils::{alice_account, bob_account, carol_account};

mod contract_compilation_status;

/***************/
/* Apply tests */
/***************/

const DEFAULT_MINIMAL_GAS_ATTACHMENT: Gas = Gas::from_gas(1);

pub(super) fn setup_runtime(
    initial_accounts: Vec<AccountId>,
    initial_balance: Balance,
    initial_locked: Balance,
    gas_limit: Gas,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, Vec<Arc<Signer>>, MockEpochInfoProvider) {
    let epoch_info_provider = MockEpochInfoProvider::default();
    let shard_layout = epoch_info_provider.shard_layout(&EpochId::default()).unwrap();
    let shard_uid = shard_layout.shard_uids().next().unwrap();

    let accounts_with_keys = initial_accounts
        .into_iter()
        .map(|account_id| {
            let signer = Arc::new(InMemorySigner::test_signer(&account_id));
            (account_id, vec![signer])
        })
        .collect::<Vec<_>>();

    let (runtime, tries, state_root, apply_state, signers) = setup_runtime_for_shard(
        accounts_with_keys,
        initial_balance,
        initial_locked,
        gas_limit,
        shard_uid,
        &shard_layout,
    );

    (runtime, tries, state_root, apply_state, signers, epoch_info_provider)
}

/// Same general idea as `setup_runtime`, but you can pass multiple keys
/// for each account.
fn setup_runtime_with_keys(
    accounts_with_keys: Vec<(AccountId, Vec<Arc<Signer>>)>,
    initial_balance: Balance,
    initial_locked: Balance,
    gas_limit: Gas,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, Vec<Arc<Signer>>, impl EpochInfoProvider) {
    let epoch_info_provider = MockEpochInfoProvider::default();
    let shard_layout = epoch_info_provider.shard_layout(&EpochId::default()).unwrap();
    let shard_uid = shard_layout.shard_uids().next().unwrap();

    let (runtime, tries, state_root, apply_state, signers) = setup_runtime_for_shard(
        accounts_with_keys,
        initial_balance,
        initial_locked,
        gas_limit,
        shard_uid,
        &shard_layout,
    );

    (runtime, tries, state_root, apply_state, signers, epoch_info_provider)
}

fn setup_runtime_for_shard(
    accounts_with_keys: Vec<(AccountId, Vec<Arc<Signer>>)>,
    initial_balance: Balance,
    initial_locked: Balance,
    gas_limit: Gas,
    shard_uid: ShardUId,
    shard_layout: &ShardLayout,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, Vec<Arc<Signer>>) {
    let tries = TestTriesBuilder::new().build();
    let root = MerkleHash::default();
    let runtime = Runtime::new();
    let mut initial_state = tries.new_trie_update(shard_uid, root);

    let signers = accounts_with_keys
        .into_iter()
        .flat_map(|(account_id, signers_for_account)| {
            let mut initial_account = account_new(initial_balance, CryptoHash::default());

            initial_account.set_storage_usage(182);
            initial_account.set_locked(initial_locked).unwrap();

            set_account(&mut initial_state, account_id.clone(), &initial_account);

            signers_for_account
                .into_iter()
                .map(|signer| {
                    set_access_key(
                        &mut initial_state,
                        account_id.clone(),
                        signer.public_key(),
                        &AccessKey::full_access(),
                    );
                    signer
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    initial_state.commit(StateChangeCause::InitialState);
    let trie_changes = initial_state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();
    let contract_cache = FilesystemContractRuntimeCache::test().unwrap();
    let shard_ids = shard_layout.shard_ids();
    let shards_congestion_info =
        shard_ids.map(|shard_id| (shard_id, ExtendedCongestionInfo::default())).collect();
    let congestion_info = BlockCongestionInfo::new(shards_congestion_info);
    let apply_state = ApplyState {
        apply_reason: ApplyChunkReason::UpdateTrackedShard,
        block_height: 1,
        shard_id: shard_uid.shard_id(),
        epoch_id: Default::default(),
        epoch_height: 0,
        gas_price: GAS_PRICE,
        block_timestamp: 100,
        gas_limit: Some(gas_limit),
        random_seed: Default::default(),
        prev_block: Default::default(),
        current_protocol_version: PROTOCOL_VERSION,
        config: Arc::new(RuntimeConfig::test()),
        config_store: Arc::new(RuntimeConfigStore::test()),
        next_wasm_config: None,
        vm_generation: Default::default(),
        cache: Some(Box::new(contract_cache)),
        is_new_chunk: true,
        prev_validator_proposals: Vec::new(),
        save_receipt_to_tx: false,
        congestion_info,
        bandwidth_requests: BlockBandwidthRequests::empty(),
        trie_access_tracker_state: Default::default(),
        on_post_state_ready: None,
    };

    (runtime, tries, root, apply_state, signers)
}

#[test]
fn test_apply_no_op() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
}

#[test]
fn test_apply_check_balance_validation_rewards() {
    let initial_locked = Balance::from_near(500_000);
    let reward = Balance::from_near(10_000_000);
    let small_refund = Balance::from_near(500);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        initial_locked,
        Gas::from_teragas(1000),
    );

    let validator_accounts_update = ValidatorAccountsUpdate {
        stake_info: vec![(alice_account(), initial_locked)].into_iter().collect(),
        validator_rewards: vec![(alice_account(), reward)].into_iter().collect(),
        last_proposals: Default::default(),
        protocol_treasury_account_id: None,
    };

    runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &Some(validator_accounts_update),
            &apply_state,
            &[Receipt::new_balance_refund(&alice_account(), small_refund, PROTOCOL_VERSION)],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
}

/// An uninitialized account in `stake_info` must be skipped rather than
/// written to, since it has no locked balance and `set_locked` would
/// fail the whole chunk over it. Skipping is only allowed while nothing
/// is owed, so this covers each of the three amounts that need locked balance:
/// maximum of stakes, reward, and last proposal.
#[test]
fn test_apply_validator_update_uninitialized_account() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );

    // Put an uninitialized account in the trie and name it in `stake_info` with
    // a zero max stake, which is what the tail of a stake return looks like.
    let uninitialized: AccountId =
        // cspell:disable-next-line
        "0u4bwt6zbknvvcyzmfnfhitcfzatxtthkbzdcm4zwezyf7zwe6pnc4c".parse().unwrap();
    let balance = Balance::from_near(1);
    let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
    set_account(
        &mut state,
        uninitialized.clone(),
        &Account::new_uninitialized(balance, 100, initial_nonce_value(1, PROTOCOL_VERSION)),
    );
    state.commit(StateChangeCause::InitialState);
    let trie_changes = state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let apply_with = |max_of_stakes: Balance, reward: Option<Balance>, proposal| {
        let entry = |amount: Option<Balance>| -> HashMap<AccountId, Balance> {
            amount.map(|amount| (uninitialized.clone(), amount)).into_iter().collect()
        };
        let validator_accounts_update = ValidatorAccountsUpdate {
            stake_info: vec![(uninitialized.clone(), max_of_stakes)].into_iter().collect(),
            validator_rewards: entry(reward),
            last_proposals: entry(proposal),
            protocol_treasury_account_id: None,
        };
        runtime.apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &Some(validator_accounts_update),
            &apply_state,
            &[],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
    };

    // Nothing owed is what the skip is for, and applying at all is the property
    // under test: an inconsistent-state error would be a failed chunk.
    let result = apply_with(Balance::ZERO, None, None)
        .expect("an uninitialized account in stake_info must not fail the chunk");
    let mut store_update = tries.store_update();
    let new_root =
        tries.apply_all(&result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
    let account = get_account(&state, &uninitialized).unwrap().unwrap();
    assert!(!account.is_initialized(), "the skip must leave the account untouched");
    assert_eq!(account.amount(), balance);

    // A zero-valued entry is ordinary and owes nothing: the reward calculator
    // records a zero reward for a validator that stayed below the online
    // threshold, and a zero proposal is how unstaking is expressed. Testing for
    // the presence of a key rather than a positive amount would fail here.
    apply_with(Balance::ZERO, Some(Balance::ZERO), Some(Balance::ZERO))
        .expect("zero-valued reward and proposal entries must not fail the chunk");

    // Each of the three needs locked balance the account cannot have.
    let owed = Balance::from_near(1);
    let cases = [
        ("a max of stakes", apply_with(owed, None, None)),
        ("a reward", apply_with(Balance::ZERO, Some(owed), None)),
        ("a last proposal", apply_with(Balance::ZERO, None, Some(owed))),
    ];
    for (what, result) in cases {
        let err = result
            .err()
            .unwrap_or_else(|| panic!("{what} owed to an uninitialized account must fail"));
        assert!(
            matches!(err, RuntimeError::StorageError(StorageError::StorageInconsistentState(_))),
            "unexpected error for {what}: {err:?}"
        );
    }
}

#[test]
fn test_apply_refund_receipts() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let gas_limit = 1;
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let n = 10;
    let receipts = generate_refund_receipts(small_transfer, n);
    let shard_uid = ShardUId::single_shard();

    // Checking n receipts delayed
    for i in 1..=n + 3 {
        let prev_receipts: &[Receipt] = if i == 1 { &receipts } else { &[] };
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root),
                &None,
                &apply_state,
                prev_receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
        let state = tries.new_trie_update(shard_uid, root);
        let account = get_account(&state, &alice_account()).unwrap().unwrap();
        let capped_i = std::cmp::min(i, n);
        assert_eq!(
            account.amount(),
            initial_balance
                .checked_add(small_transfer.checked_mul(u128::from(capped_i)).unwrap())
                .unwrap()
                .checked_add(Balance::from_yoctonear(u128::from(capped_i * (capped_i - 1) / 2)))
                .unwrap()
        );
    }
}

#[test]
fn test_apply_delayed_receipts_feed_all_at_once() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let gas_limit = 1;
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let n = 10;
    let receipts = generate_receipts(small_transfer, n);
    let shard_uid = ShardUId::single_shard();

    // Checking n receipts delayed by 1 + 3 extra
    for i in 1..=n + 3 {
        let prev_receipts: &[Receipt] = if i == 1 { &receipts } else { &[] };
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root),
                &None,
                &apply_state,
                prev_receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);

        let state = tries.new_trie_update(shard_uid, root);
        let account = get_account(&state, &alice_account()).unwrap().unwrap();
        let capped_i = std::cmp::min(i, n);
        assert_eq!(
            account.amount(),
            initial_balance
                .checked_add(small_transfer.checked_mul(u128::from(capped_i)).unwrap())
                .unwrap()
                .checked_add(Balance::from_yoctonear(u128::from(capped_i * (capped_i - 1) / 2)))
                .unwrap()
        );
    }
}

#[test]
fn test_apply_delayed_receipts_add_more_using_chunks() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let receipt_gas_cost = apply_state
        .config
        .fees
        .fee(ActionCosts::new_action_receipt)
        .exec_fee()
        .checked_add(apply_state.config.fees.fee(ActionCosts::transfer).exec_fee())
        .unwrap()
        .gas;
    apply_state.gas_limit = Some(receipt_gas_cost.checked_mul(3).unwrap());

    let n = 40;
    let receipts = generate_receipts(small_transfer, n);
    let mut receipt_chunks = receipts.chunks_exact(4);
    let shard_uid = ShardUId::single_shard();

    // Every time we'll process 3 receipts, so we need n / 3 rounded up. Then we do 3 extra.
    for i in 1..=n / 3 + 3 {
        let prev_receipts: &[Receipt] = receipt_chunks.next().unwrap_or_default();
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root),
                &None,
                &apply_state,
                prev_receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
        let state = tries.new_trie_update(shard_uid, root);
        let account = get_account(&state, &alice_account()).unwrap().unwrap();
        let capped_i = std::cmp::min(i * 3, n);
        assert_eq!(
            account.amount(),
            initial_balance
                .checked_add(small_transfer.checked_mul(u128::from(capped_i)).unwrap())
                .unwrap()
                .checked_add(Balance::from_yoctonear(u128::from(capped_i * (capped_i - 1) / 2)))
                .unwrap()
        );
    }
}

#[test]
fn test_apply_delayed_receipts_adjustable_gas_limit() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let receipt_gas_cost = apply_state
        .config
        .fees
        .fee(ActionCosts::new_action_receipt)
        .exec_fee()
        .checked_add(apply_state.config.fees.fee(ActionCosts::transfer).exec_fee())
        .unwrap()
        .gas;

    let n = 120;
    let receipts = generate_receipts(small_transfer, n);
    let mut receipt_chunks = receipts.chunks_exact(4);
    let shard_uid = ShardUId::single_shard();

    let mut num_receipts_given = 0;
    let mut num_receipts_processed = 0;
    let mut num_receipts_per_block = 1;
    // Test adjusts gas limit based on the number of receipt given and number of receipts processed.
    while num_receipts_processed < n {
        if num_receipts_given > num_receipts_processed {
            num_receipts_per_block += 1;
        } else if num_receipts_per_block > 1 {
            num_receipts_per_block -= 1;
        }
        apply_state.gas_limit = Some(receipt_gas_cost.checked_mul(num_receipts_per_block).unwrap());
        let prev_receipts: &[Receipt] = receipt_chunks.next().unwrap_or_default();
        num_receipts_given += prev_receipts.len() as u64;
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root),
                &None,
                &apply_state,
                prev_receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
        let state = tries.new_trie_update(shard_uid, root);
        num_receipts_processed += apply_result.outcomes.len() as u64;
        let account = get_account(&state, &alice_account()).unwrap().unwrap();
        assert_eq!(
            account.amount(),
            initial_balance
                .checked_add(
                    small_transfer.checked_mul(num_receipts_processed.try_into().unwrap()).unwrap()
                )
                .unwrap()
                .checked_add(Balance::from_yoctonear(u128::from(
                    num_receipts_processed * (num_receipts_processed - 1) / 2
                )))
                .unwrap()
        );
        let expected_queue_length = num_receipts_given - num_receipts_processed;
        println!(
            "{} processed out of {} given. With limit {} receipts per block. The expected delayed_receipts_count is {}. The delayed_receipts_count is {}.",
            num_receipts_processed,
            num_receipts_given,
            num_receipts_per_block,
            expected_queue_length,
            apply_result.delayed_receipts_count,
        );
        assert_eq!(apply_result.delayed_receipts_count, expected_queue_length);
    }
}

fn generate_receipts(small_transfer: Balance, n: u64) -> Vec<Receipt> {
    let mut receipt_id = CryptoHash::default();
    (0..n)
        .map(|i| {
            receipt_id = hash(receipt_id.as_ref());
            Receipt::V0(ReceiptV0 {
                predecessor_id: bob_account(),
                receiver_id: alice_account(),
                receipt_id,
                receipt: ReceiptEnum::Action(ActionReceipt {
                    signer_id: bob_account(),
                    signer_public_key: PublicKey::empty(KeyType::ED25519),
                    gas_price: GAS_PRICE,
                    output_data_receivers: vec![],
                    input_data_ids: vec![],
                    actions: vec![Action::Transfer(TransferAction {
                        deposit: small_transfer
                            .checked_add(Balance::from_yoctonear(u128::from(i)))
                            .unwrap(),
                    })],
                }),
            })
        })
        .collect()
}

fn generate_refund_receipts(small_transfer: Balance, n: u64) -> Vec<Receipt> {
    let mut receipt_id = CryptoHash::default();
    (0..n)
        .map(|i| {
            receipt_id = hash(receipt_id.as_ref());
            Receipt::new_balance_refund(
                &alice_account(),
                small_transfer.checked_add(Balance::from_yoctonear(u128::from(i))).unwrap(),
                PROTOCOL_VERSION,
            )
        })
        .collect()
}

fn generate_delegate_actions(deposit: Balance, n: u64) -> Vec<Receipt> {
    // Setup_runtime only creates alice_account() in state, hence we use the
    // id as relayer and sender. This allows the delegate action to execute
    // successfully. But the inner function call will fail, since the
    // contract account does not exists.
    let relayer_id = alice_account();
    let sender_id = alice_account();
    let receiver_id = bob_account();
    let signer = Arc::new(InMemorySigner::test_signer(&sender_id));
    (0..n)
        .map(|i| {
            let inner_actions =
                [Action::function_call_with_deposit("foo", b"arg", MAX_ATTACHED_GAS, deposit)];

            let delegate_action = DelegateAction {
                sender_id: sender_id.clone(),
                receiver_id: receiver_id.clone(),
                actions: inner_actions
                    .iter()
                    .map(|a| NonDelegateAction::try_from(a.clone()).unwrap())
                    .collect(),
                nonce: 2 + i as u64,
                max_block_height: 10000,
                public_key: signer.public_key(),
            };
            let signed_delegate_action = Action::Delegate(Box::new(SignedDelegateAction {
                signature: signer.sign(delegate_action.get_nep461_hash().as_bytes()),
                delegate_action,
            }));
            let receipt_id = hash(&i.to_le_bytes());
            Receipt::V0(ReceiptV0 {
                predecessor_id: relayer_id.clone(),
                receiver_id: alice_account(),
                receipt_id,
                receipt: ReceiptEnum::Action(ActionReceipt {
                    signer_id: relayer_id.clone(),
                    signer_public_key: PublicKey::empty(KeyType::ED25519),
                    gas_price: GAS_PRICE,
                    output_data_receivers: vec![],
                    input_data_ids: vec![],
                    actions: vec![signed_delegate_action],
                }),
            })
        })
        .collect()
}

/// An ECC in a chunk that fails gets an outcome of its own and does not stop the signed
/// transactions around it.
#[test]
fn test_apply_ecc_in_chunk_fails_without_panic() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        // Enough for an ECC, where there are ECCs.
        Gas::from_teragas(1000),
    );
    let ecc = EccTransaction::new(bob_account(), vec![1, 2, 3]);
    let transfer = SignedTransaction::send_money(
        1,
        alice_account(),
        bob_account(),
        &*signers[0],
        Balance::from_near(1),
        CryptoHash::default(),
    );
    let transactions =
        vec![TransactionEnvelope::from(ecc.clone()), TransactionEnvelope::from(transfer.clone())];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(transactions, vec![true; 2]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let ecc_outcome = &apply_result.outcomes[0];
    assert_eq!(ecc_outcome.id, create_ecc_outcome_id(ecc.hash(), apply_state.block_height));
    assert_eq!(ecc_outcome.outcome.executor_id, bob_account());
    // Without `ExternalContractCalls` the ECC is invalid. With it, bob has no contract to run.
    assert_matches!(ecc_outcome.outcome.status, ExecutionStatus::Failure(_));
    let transfer_outcome = &apply_result.outcomes[1];
    assert_eq!(transfer_outcome.id, transfer.get_hash());
    assert_matches!(transfer_outcome.outcome.status, ExecutionStatus::SuccessReceiptId(_));
}

/// Apply a chunk with an ECC to `contract_id`, where `bob` has `bob_balance`. Checks that the
/// ECC fails, burns no gas and no tokens and leaves `bob`'s balance as it was, but that the
/// compute of its fees counts toward the chunk's compute. Returns the error it fails with.
fn apply_ecc(contract_id: AccountId, bob_balance: Balance) -> InvalidTxError {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        bob_balance,
        Balance::ZERO,
        // Enough for an ECC, where there are ECCs.
        Gas::from_teragas(1000),
    );
    let ecc = EccTransaction::new(contract_id, vec![1, 2, 3]);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(
                vec![TransactionEnvelope::from(ecc.clone())],
                vec![true],
            ),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let [ecc_outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected one outcome, got {:?}", apply_result.outcomes);
    };
    assert_eq!(ecc_outcome.id, create_ecc_outcome_id(ecc.hash(), apply_state.block_height));
    let fee = ecc_cost(&apply_state.config, &ecc, GAS_PRICE).unwrap();
    assert_eq!(ecc_outcome.outcome.gas_burnt, Gas::ZERO);
    assert_eq!(ecc_outcome.outcome.compute_usage, Some(fee.compute_burnt));
    assert_eq!(ecc_outcome.outcome.tokens_burnt, Balance::ZERO);
    assert_eq!(apply_result.stats.balance.tx_burnt_amount, Balance::ZERO);
    let ExecutionStatus::Failure(TxExecutionError::InvalidTxError(err)) =
        ecc_outcome.outcome.status.clone()
    else {
        panic!("expected the ECC to fail, got {:?}", ecc_outcome.outcome.status);
    };

    let shard_uid = ShardUId::single_shard();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);
    let bob = get_account(&state, &bob_account()).unwrap().unwrap();
    assert_eq!(bob.amount(), bob_balance);
    err
}

/// The fees of the ECC that `apply_ecc` sends to `bob`.
fn ecc_fee() -> Balance {
    let ecc = EccTransaction::new(bob_account(), vec![1, 2, 3]);
    ecc_cost(&RuntimeConfig::test(), &ecc, GAS_PRICE).unwrap().burnt_amount
}

/// An ECC to an account that does not exist is rejected.
#[test]
fn test_apply_ecc_missing_contract() {
    let contract_id: AccountId = "missing.near".parse().unwrap();
    let err = apply_ecc(contract_id.clone(), Balance::from_near(1_000_000));
    assert_eq!(err, InvalidTxError::ContractNotFound { contract_id });
}

/// An ECC to a contract that can't pay for its fees is rejected.
#[test]
fn test_apply_ecc_not_enough_balance() {
    let fee = ecc_fee();
    let balance = fee.checked_sub(Balance::from_yoctonear(1)).unwrap();
    let err = apply_ecc(bob_account(), balance);
    assert_eq!(
        err,
        InvalidTxError::NotEnoughBalance { signer_id: bob_account(), balance, cost: fee }
    );
}

/// An ECC to an account without a contract is refused before anything is loaded, so it costs the
/// same as an ECC to a missing account: the compute of its fees.
#[test]
fn test_apply_ecc_no_contract() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let refused = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider);
    assert_eq!(
        refused.error,
        TxExecutionError::InvalidTxError(InvalidTxError::ContractNotFound {
            contract_id: bob_account()
        })
    );
    let fee = ecc_cost(&apply_state.config, &ecc_to_bob(), GAS_PRICE).unwrap();
    assert_eq!(refused.compute_usage, fee.compute_burnt);
}

/// The payload of the ECCs in the execution tests. The ECC methods write it under `ECC_KEY`.
const ECC_PAYLOAD: &[u8] = b"payload";
const ECC_KEY: &[u8] = b"k";

/// A contract whose ECC method runs `ecc_body`. All the contracts of the ECC execution tests
/// share the rest:
/// - `$write_payload` writes the call's input under `ECC_KEY`;
/// - the `yield` method creates a yielded promise and stores its data id under `data_id`;
/// - `$call_carol` creates a promise calling a method of carol with a deposit and gas, and
///   returns its index. Memory holds a zero deposit at 200 and a deposit of 1 yocto at 232.
fn ecc_contract(ecc_body: &str) -> Vec<u8> {
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "input" (func $input (param i64)))
  (import "env" "register_len" (func $register_len (param i64) (result i64)))
  (import "env" "read_register" (func $read_register (param i64 i64)))
  (import "env" "storage_write" (func $storage_write (param i64 i64 i64 i64 i64) (result i64)))
  (import "env" "storage_read" (func $storage_read (param i64 i64 i64) (result i64)))
  (import "env" "storage_remove" (func $storage_remove (param i64 i64 i64) (result i64)))
  (import "env" "log_utf8" (func $log_utf8 (param i64 i64)))
  (import "env" "block_index" (func $block_index (result i64)))
  (import "env" "block_timestamp" (func $block_timestamp (result i64)))
  (import "env" "epoch_height" (func $epoch_height (result i64)))
  (import "env" "random_seed" (func $random_seed (param i64)))
  (import "env" "value_return" (func $value_return (param i64 i64)))
  (import "env" "promise_batch_create" (func $promise_batch_create (param i64 i64) (result i64)))
  (import "env" "promise_yield_create"
    (func $promise_yield_create (param i64 i64 i64 i64 i64 i64 i64) (result i64)))
  (import "env" "promise_yield_resume"
    (func $promise_yield_resume (param i64 i64 i64 i64) (result i32)))
  (import "env" "promise_batch_action_function_call"
    (func $promise_batch_action_function_call (param i64 i64 i64 i64 i64 i64 i64)))
  (import "env" "promise_batch_action_transfer"
    (func $promise_batch_action_transfer (param i64 i64)))
  (import "env" "promise_then"
    (func $promise_then (param i64 i64 i64 i64 i64 i64 i64 i64 i64) (result i64)))
  (import "env" "promise_return" (func $promise_return (param i64)))
  (import "env" "account_balance" (func $account_balance (param i64)))
  (memory (export "memory") 1)
  (data (i32.const 0) "k")
  (data (i32.const 8) "accepted")
  (data (i32.const 16) "data_id")
  (data (i32.const 24) "alice.near")
  (data (i32.const 40) "cb")
  (data (i32.const 48) "carol.near")
  (data (i32.const 64) "who")
  (data (i32.const 72) "signer_key")
  (data (i32.const 88) "bob.near")
  (data (i32.const 104) "hop")
  (data (i32.const 232) "\01")
  (func $write_payload
    (call $input (i64.const 0))
    (call $read_register (i64.const 0) (i64.const 1024))
    (drop (call $storage_write
      (i64.const 1) (i64.const 0) (call $register_len (i64.const 0)) (i64.const 1024)
      (i64.const 2)))
  )
  (func $call_carol (param $method_len i64) (param $method_ptr i64) (param $deposit_ptr i64)
    (param $gas i64) (result i64)
    (local $promise i64)
    (local.set $promise (call $promise_batch_create (i64.const 10) (i64.const 48)))
    (call $promise_batch_action_function_call (local.get $promise)
      (local.get $method_len) (local.get $method_ptr) (i64.const 0) (i64.const 0)
      (local.get $deposit_ptr) (local.get $gas))
    (local.get $promise)
  )
  (func (export "cb"))
  (func (export "yield")
    (drop (call $promise_yield_create
      (i64.const 2) (i64.const 40) (i64.const 0) (i64.const 0) (i64.const 10000000000000)
      (i64.const 0) (i64.const 0)))
    (call $read_register (i64.const 0) (i64.const 512))
    (drop (call $storage_write
      (i64.const 7) (i64.const 16) (i64.const 32) (i64.const 512) (i64.const 1)))
  )
  (func (export "{ECC_METHOD_NAME}") {ecc_body})
)"#
    ))
}

/// A contract that accepts ECCs. Its ECC method writes the payload, logs `accepted` and returns
/// the block height, the block timestamp and the epoch height it sees, in that order.
fn ecc_accepting_contract() -> Vec<u8> {
    ecc_contract(
        r#"
    (call $write_payload)
    (call $log_utf8 (i64.const 8) (i64.const 8))
    (i64.store (i32.const 100) (call $block_index))
    (i64.store (i32.const 108) (call $block_timestamp))
    (i64.store (i32.const 116) (call $epoch_height))
    (call $value_return (i64.const 24) (i64.const 100))"#,
    )
}

/// A contract for `setup_ecc_contracts` to deploy, and the balance its account gets.
struct EccContractSetup {
    account_id: AccountId,
    code: Vec<u8>,
    amount: Balance,
    locked: Balance,
}

/// Deploys each of `contracts` and then sets its account's balance. Alice has no contract and a
/// large balance. The chunk's parent block differs from the chunk's block in every field an ECC
/// can see, so tests can tell which one the ECC sees: the height between the two is skipped, and
/// the chunk's block starts a new epoch.
fn setup_ecc_contracts(
    contracts: Vec<EccContractSetup>,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, Vec<Arc<Signer>>, impl EpochInfoProvider) {
    let mut accounts = vec![alice_account()];
    accounts.extend(contracts.iter().map(|contract| contract.account_id.clone()));
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        accounts,
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    // Signers follow the accounts, after alice's.
    let deploys = contracts
        .iter()
        .zip(&signers[1..])
        .map(|(contract, signer)| {
            create_receipt_with_actions(
                contract.account_id.clone(),
                signer.clone(),
                vec![Action::DeployContract(DeployContractAction { code: contract.code.clone() })],
            )
        })
        .collect_vec();
    let (root, _) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &deploys,
        vec![],
        &epoch_info_provider,
    );

    let shard_uid = ShardUId::single_shard();
    let mut state = tries.new_trie_update(shard_uid, root);
    for contract in &contracts {
        let mut account = get_account(&state, &contract.account_id).unwrap().unwrap();
        account.set_amount(contract.amount);
        account.set_locked(contract.locked).unwrap();
        set_account(&mut state, contract.account_id.clone(), &account);
    }
    state.commit(StateChangeCause::InitialState);
    let trie_changes = state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    apply_state.block_height = 10;
    apply_state.epoch_id = EpochId(hash(b"epoch"));
    apply_state.epoch_height = 3;
    apply_state.block_timestamp = 100;
    apply_state.prev_block = PrevBlockContext {
        hash: hash(b"previous block"),
        height: 8,
        epoch_id: EpochId(hash(b"previous epoch")),
        epoch_height: 2,
        timestamp: 42,
    };
    (runtime, tries, root, apply_state, signers, epoch_info_provider)
}

/// Like `setup_ecc_contracts`, with one contract: `code` deployed to bob, which gets `amount`
/// and `locked`.
fn setup_ecc_contract(
    code: Vec<u8>,
    amount: Balance,
    locked: Balance,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, Vec<Arc<Signer>>, impl EpochInfoProvider) {
    setup_ecc_contracts(vec![EccContractSetup { account_id: bob_account(), code, amount, locked }])
}

/// Applies a chunk with `transactions`, which may include ECCs, on top of `root` and commits it.
/// The trie records its reads, as it does in production, so the storage proof is in the result
/// and the recording budget of an ECC applies.
fn apply_envelopes_and_commit(
    runtime: &Runtime,
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    transactions: Vec<TransactionEnvelope>,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> (CryptoHash, ApplyResult) {
    let num_transactions = transactions.len();
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            apply_state,
            &[],
            SignedValidPeriodTransactions::new(transactions, vec![true; num_transactions]),
            epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    (root, apply_result)
}

/// Bob's account at `root`, and what bob's contract stored under `ECC_KEY`.
fn bob_ecc_state(tries: &ShardTries, root: CryptoHash) -> (Account, Option<Vec<u8>>) {
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    let bob = get_account(&state, &bob_account()).unwrap().unwrap();
    let key = TrieKey::ContractData { account_id: bob_account(), key: ECC_KEY.to_vec() };
    let value = state.get(&key, AccessOptions::DEFAULT).unwrap();
    (bob, value)
}

/// The ECC to bob that the execution tests send.
fn ecc_to_bob() -> EccTransaction {
    EccTransaction::new(bob_account(), ECC_PAYLOAD.to_vec())
}

/// The storage usage of bob after an accepted ECC writes `ECC_PAYLOAD` under `ECC_KEY` for the
/// first time, given the storage usage before.
fn storage_usage_after_ecc(config: &RuntimeConfig, storage_usage: u64) -> u64 {
    let record = ECC_KEY.len() + ECC_PAYLOAD.len();
    storage_usage + record as u64 + config.fees.storage_usage_config.num_extra_bytes_record
}

/// An ECC refused by `apply_refused_ecc`.
struct RefusedEcc {
    /// The error the call is refused with.
    error: TxExecutionError,
    /// The compute the call's outcome reports, which counts toward the chunk's compute.
    compute_usage: Compute,
    /// The logs the call's outcome keeps.
    logs: Vec<String>,
}

/// Applies the ECC from `ecc_to_bob` on top of `root`, and checks that it is refused: the run's
/// write is gone, bob's account is unchanged, nobody pays and no gas counts toward the chunk.
fn apply_refused_ecc(
    runtime: &Runtime,
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> RefusedEcc {
    let (bob_before, _) = bob_ecc_state(tries, root);
    let ecc = ecc_to_bob();
    let (root, apply_result) = apply_envelopes_and_commit(
        runtime,
        tries,
        root,
        apply_state,
        vec![ecc.clone().into()],
        epoch_info_provider,
    );

    let [outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected one outcome, got {:?}", apply_result.outcomes);
    };
    assert_eq!(outcome.id, create_ecc_outcome_id(ecc.hash(), apply_state.block_height));
    assert_eq!(outcome.outcome.executor_id, bob_account());
    assert_eq!(outcome.outcome.gas_burnt, Gas::ZERO);
    assert_eq!(outcome.outcome.tokens_burnt, Balance::ZERO);
    assert_eq!(apply_result.stats.balance.tx_burnt_amount, Balance::ZERO);
    assert!(outcome.outcome.receipt_ids.is_empty());
    assert!(apply_result.outgoing_receipts.is_empty());
    assert!(apply_result.receipt_to_tx.is_empty());
    let (bob_after, value) = bob_ecc_state(tries, root);
    assert_eq!(bob_after, bob_before);
    assert_eq!(value, None);
    let ExecutionStatus::Failure(error) = outcome.outcome.status.clone() else {
        panic!("expected the ECC to be refused, got {:?}", outcome.outcome.status);
    };
    RefusedEcc {
        error,
        compute_usage: outcome.outcome.compute_usage.unwrap(),
        logs: outcome.outcome.logs.clone(),
    }
}

/// Applies an ECC to a funded contract that accepts it, and returns the charge and bob's storage
/// usage after the call. The run is deterministic, so this is what the same call costs on
/// another setup with the same contract.
fn accepted_ecc_charge_and_storage_usage() -> (Balance, u64) {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    let (bob, _) = bob_ecc_state(&tries, root);
    (apply_result.outcomes[0].outcome.tokens_burnt, bob.storage_usage())
}

/// An ECC whose run returns cleanly is accepted: its writes stay, and the contract pays the
/// fees and the gas the run burnt at the block's gas price. The outcome holds the return value
/// and the logs. The run sees the chunk's parent block (height, timestamp and epoch), not the
/// block the chunk is in, even when the height between them is skipped.
#[test]
fn test_apply_ecc_accepted() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let (bob_before, _) = bob_ecc_state(&tries, root);
    let ecc = ecc_to_bob();
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc.clone().into()],
        &epoch_info_provider,
    );

    let [outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected one outcome, got {:?}", apply_result.outcomes);
    };
    let outcome_id = create_ecc_outcome_id(ecc.hash(), apply_state.block_height);
    assert_eq!(outcome.id, outcome_id);
    // The call's writes and its charge are recorded under the call's own cause.
    let cause = StateChangeCause::ExternalCallProcessing { transaction_id: outcome_id };
    for trie_key in [
        TrieKey::Account { account_id: bob_account() },
        TrieKey::ContractData { account_id: bob_account(), key: ECC_KEY.to_vec() },
    ] {
        let changes = apply_result
            .state_changes
            .iter()
            .find(|changes| changes.trie_key == trie_key)
            .expect("the call changes the contract's account and data");
        assert!(changes.changes.iter().all(|change| change.cause == cause), "{changes:?}");
    }
    let outcome = &outcome.outcome;
    let parent = &apply_state.prev_block;
    assert!(parent.height + 1 < apply_state.block_height);
    assert_ne!(parent.epoch_height, apply_state.epoch_height);
    let mut seen_block = parent.height.to_le_bytes().to_vec();
    seen_block.extend(parent.timestamp.to_le_bytes());
    seen_block.extend(parent.epoch_height.to_le_bytes());
    assert_eq!(outcome.status, ExecutionStatus::SuccessValue(seen_block));
    assert_eq!(outcome.logs, vec!["accepted".to_string()]);
    assert!(outcome.receipt_ids.is_empty());
    assert_eq!(outcome.executor_id, bob_account());

    // The outcome burns the fees and the gas of the run, and the contract pays for both at the
    // block's gas price.
    let fee = ecc_cost(&apply_state.config, &ecc, GAS_PRICE).unwrap();
    let run_gas = outcome.gas_burnt.checked_sub(fee.gas_burnt).unwrap();
    assert!(run_gas > Gas::ZERO);
    let charge = fee.burnt_amount.checked_add(safe_gas_to_balance(GAS_PRICE, run_gas).unwrap());
    let charge = charge.unwrap();
    assert_eq!(outcome.tokens_burnt, charge);
    assert_eq!(apply_result.stats.balance.tx_burnt_amount, charge);

    let (bob_after, value) = bob_ecc_state(&tries, root);
    assert_eq!(value.as_deref(), Some(ECC_PAYLOAD));
    assert_eq!(bob_after.amount(), bob_before.amount().checked_sub(charge).unwrap());
    assert_eq!(
        bob_after.storage_usage(),
        storage_usage_after_ecc(&apply_state.config, bob_before.storage_usage())
    );
    // The call records its contract, so chunk validators get the code.
    let code_hash = bob_before.contract().local_code().unwrap();
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(code_hash)])
    );
}

/// An ECC whose run panics is refused.
#[test]
fn test_apply_ecc_refused_panic() {
    let code = ecc_contract("(call $write_payload) unreachable");
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_matches!(
        err,
        TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(_)),
        })
    );
}

/// A refused ECC keeps the logs its run wrote before it failed.
#[test]
fn test_apply_ecc_refused_keeps_logs() {
    let code = ecc_contract("(call $log_utf8 (i64.const 8) (i64.const 8)) unreachable");
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let refused = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider);
    assert_eq!(refused.logs, vec!["accepted".to_string()]);
}

/// An ECC whose run reads the random seed is refused. The seed of an external call would be
/// known before the call is included in a chunk, so external calls can't read it.
#[test]
fn test_apply_ecc_refused_random_seed() {
    let code = ecc_contract("(call $write_payload) (call $random_seed (i64.const 1))");
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_eq!(
        err,
        TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(
                "random_seed is not allowed in external contract calls".to_string()
            )),
        })
    );
}

/// An ECC whose run doesn't return within the gas budget of external calls is refused. The
/// fees and the run together use the whole budget, and since compute costs are at least the gas
/// costs, at least as much compute counts toward the chunk.
#[test]
fn test_apply_ecc_refused_out_of_gas() {
    let code = ecc_contract("(call $write_payload) (loop $forever (br $forever))");
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let refused = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider);
    assert_eq!(
        refused.error,
        TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(
                "Exceeded the maximum amount of gas allowed to burn per contract.".to_string()
            )),
        })
    );
    let budget = apply_state.config.wasm_config.limit_config.max_gas_burnt_external;
    assert_eq!(budget, Gas::from_teragas(20));
    assert!(refused.compute_usage >= budget.as_gas());
}

/// The gas each test ECC attaches to its call to carol.
const CAROL_CALL_GAS: Gas = Gas::from_teragas(10);

/// Carol's contract, the callee of the ECCs that create promises. `who` logs the signer and the
/// predecessor it sees, `signer_key` reads the signer's key, and `hop` creates a promise to alice.
fn ecc_callee_contract() -> Vec<u8> {
    near_test_contracts::wat_contract(
        r#"(module
  (import "env" "register_len" (func $register_len (param i64) (result i64)))
  (import "env" "read_register" (func $read_register (param i64 i64)))
  (import "env" "log_utf8" (func $log_utf8 (param i64 i64)))
  (import "env" "signer_account_id" (func $signer_account_id (param i64)))
  (import "env" "predecessor_account_id" (func $predecessor_account_id (param i64)))
  (import "env" "signer_account_pk" (func $signer_account_pk (param i64)))
  (import "env" "promise_batch_create" (func $promise_batch_create (param i64 i64) (result i64)))
  (memory (export "memory") 1)
  (data (i32.const 100) "alice.near")
  (func $log_register_0
    (call $read_register (i64.const 0) (i64.const 0))
    (call $log_utf8 (call $register_len (i64.const 0)) (i64.const 0))
  )
  (func (export "who")
    (call $signer_account_id (i64.const 0))
    (call $log_register_0)
    (call $predecessor_account_id (i64.const 0))
    (call $log_register_0)
  )
  (func (export "signer_key") (call $signer_account_pk (i64.const 0)))
  (func (export "hop") (drop (call $promise_batch_create (i64.const 10) (i64.const 100))))
)"#,
    )
}

/// The ECC body that returns a promise calling carol's `method` with `CAROL_CALL_GAS`.
fn ecc_body_calling_carol(method: &str) -> String {
    let method_ptr = match method {
        "who" => 64,
        "signer_key" => 72,
        "hop" => 104,
        _ => panic!("carol's contract has no method {method}"),
    };
    format!(
        "(call $write_payload)
    (call $promise_return
      (call $call_carol (i64.const {}) (i64.const {method_ptr}) (i64.const 200) (i64.const {})))",
        method.len(),
        CAROL_CALL_GAS.as_gas(),
    )
}

/// Deploys `ecc_contract(ecc_body)` to bob and `ecc_callee_contract` to carol, both funded.
fn setup_ecc_chain(
    ecc_body: &str,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, Vec<Arc<Signer>>, impl EpochInfoProvider + use<>)
{
    let amount = Balance::from_near(1_000);
    setup_ecc_contracts(vec![
        EccContractSetup {
            account_id: bob_account(),
            code: ecc_contract(ecc_body),
            amount,
            locked: Balance::ZERO,
        },
        EccContractSetup {
            account_id: carol_account(),
            code: ecc_callee_contract(),
            amount,
            locked: Balance::ZERO,
        },
    ])
}

/// The receipt an accepted ECC to bob sent to carol, after applying the chunk with the call.
fn ecc_receipt_to_carol(apply_result: &ApplyResult) -> Receipt {
    let to_carol: Vec<_> = apply_result
        .outgoing_receipts
        .iter()
        .filter(|receipt| receipt.receiver_id() == &carol_account())
        .collect();
    let [receipt] = to_carol.as_slice() else {
        panic!("expected one receipt to carol, got {:?}", apply_result.outgoing_receipts);
    };
    Receipt::clone(receipt)
}

/// An accepted ECC's promise becomes a receipt the external call authorized, and the contract pays
/// the burnt gas at the block's price and the attached gas at the receipt's price.
#[test]
fn test_apply_ecc_promise() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_chain(&ecc_body_calling_carol("who"));
    apply_state.save_receipt_to_tx = true;
    let (bob_before, _) = bob_ecc_state(&tries, root);
    let ecc = ecc_to_bob();
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc.clone().into()],
        &epoch_info_provider,
    );

    let [outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected one outcome, got {:?}", apply_result.outcomes);
    };
    let outcome_id = create_ecc_outcome_id(ecc.hash(), apply_state.block_height);
    let receipt_id = apply_state.create_receipt_id(&outcome_id, 0);
    let outcome = &outcome.outcome;
    assert_eq!(outcome.status, ExecutionStatus::SuccessReceiptId(receipt_id));
    assert_eq!(outcome.receipt_ids, vec![receipt_id]);
    assert_eq!(
        apply_result.receipt_to_tx,
        vec![(
            receipt_id,
            ReceiptToTxInfo::V1(ReceiptToTxInfoV1 {
                origin: ReceiptOrigin::FromTransaction(ReceiptOriginTransaction {
                    tx_hash: outcome_id,
                    sender_account_id: bob_account(),
                }),
                receiver_account_id: carol_account(),
                shard_id: apply_state.shard_id,
            }),
        )]
    );

    // The test's block gas price is below the price gas is bought at.
    let config = &apply_state.config;
    assert!(GAS_PRICE < config.min_gas_purchase_price);
    let receipt_gas_price = config.min_gas_purchase_price;
    let receipt = ecc_receipt_to_carol(&apply_result);
    assert_eq!(receipt.receipt_id(), &receipt_id);
    assert_eq!(receipt.predecessor_id(), &bob_account());
    assert_eq!(
        receipt.receipt(),
        &ReceiptEnum::ActionV3(ActionReceiptV3 {
            signer_id: bob_account(),
            refund_to: None,
            authorization_context: AuthorizationContext::ExternalContractCall,
            gas_price: receipt_gas_price,
            creation_protocol_version: CreationProtocolVersion(
                apply_state.current_protocol_version
            ),
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![Action::function_call("who", vec![], CAROL_CALL_GAS)],
        })
    );

    let fee = ecc_cost(config, &ecc, GAS_PRICE).unwrap();
    let run_gas = outcome.gas_burnt.checked_sub(fee.gas_burnt).unwrap();
    let burnt = fee.burnt_amount.checked_add(safe_gas_to_balance(GAS_PRICE, run_gas).unwrap());
    let burnt = burnt.unwrap();
    // The run burns far less than the gas it attaches, so attached gas counted as burnt shows.
    assert!(run_gas < CAROL_CALL_GAS);
    assert_eq!(outcome.tokens_burnt, burnt);
    assert_eq!(apply_result.stats.balance.tx_burnt_amount, burnt);
    // The receipt carries its static gas and prepays the execution fees of the receipt and the
    // function call.
    let fees = &config.fees;
    let method_bytes = "who".len() as u64;
    let new_receipt_gas = fees.fee(ActionCosts::new_action_receipt).exec_fee().gas;
    let function_call_gas = fees.fee(ActionCosts::function_call_base).exec_fee().gas;
    let method_gas = fees.fee(ActionCosts::function_call_byte).exec_fee().gas;
    let method_gas = method_gas.checked_mul(method_bytes).unwrap();
    let attached_gas = CAROL_CALL_GAS
        .checked_add(new_receipt_gas)
        .and_then(|gas| gas.checked_add(function_call_gas))
        .and_then(|gas| gas.checked_add(method_gas))
        .unwrap();
    let attached = safe_gas_to_balance(receipt_gas_price, attached_gas).unwrap();
    let (bob_after, _) = bob_ecc_state(&tries, root);
    let charge = bob_before.amount().checked_sub(bob_after.amount()).unwrap();
    assert_eq!(charge, burnt.checked_add(attached).unwrap());
}

/// The gas an ECC's receipt does not use comes back to the contract as a gas refund of the
/// external call's chain: a V3 receipt from system with the contract as signer and no key.
#[test]
fn test_apply_ecc_promise_unused_gas_refund() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_chain(&ecc_body_calling_carol("who"));
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    let receipt = ecc_receipt_to_carol(&apply_result);
    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(&receipt),
        vec![],
        &epoch_info_provider,
    );
    let carol_outcome = apply_result
        .outcomes
        .iter()
        .find(|outcome| &outcome.id == receipt.receipt_id())
        .expect("carol's receipt has an outcome");
    // `who` creates no promises, so the gas it used is the gas it burnt.
    assert_matches!(carol_outcome.outcome.status, ExecutionStatus::SuccessValue(_));
    let gas_burnt = carol_outcome.outcome.gas_burnt;

    // The receipt prepaid its static gas and the execution fees of itself and its function call.
    let config = &apply_state.config;
    let fees = &config.fees;
    let receipt_gas_price = config.min_gas_purchase_price;
    assert!(GAS_PRICE < receipt_gas_price);
    let method_gas = fees.fee(ActionCosts::function_call_byte).exec_fee().gas;
    let prepaid_gas = CAROL_CALL_GAS
        .checked_add(fees.fee(ActionCosts::new_action_receipt).exec_fee().gas)
        .and_then(|gas| gas.checked_add(fees.fee(ActionCosts::function_call_base).exec_fee().gas))
        .and_then(|gas| gas.checked_add(method_gas.checked_mul("who".len() as u64).unwrap()))
        .unwrap();
    let unused_gas = prepaid_gas.checked_sub(gas_burnt).unwrap();
    let penalty = fees.gas_penalty_for_gas_refund(unused_gas);
    // Gas burns at the block's price, below the price it was bought at, so the difference on the
    // burnt gas comes back too.
    let price_surplus =
        safe_gas_to_balance(receipt_gas_price.checked_sub(GAS_PRICE).unwrap(), gas_burnt).unwrap();
    let refund = safe_gas_to_balance(receipt_gas_price, unused_gas)
        .unwrap()
        .checked_sub(safe_gas_to_balance(GAS_PRICE, penalty).unwrap())
        .and_then(|refund| refund.checked_add(price_surplus))
        .unwrap();

    let refund_receipt = receipt_to_bob(&apply_result).clone();
    let refund_id = apply_state.create_receipt_id(receipt.receipt_id(), 0);
    assert_eq!(carol_outcome.outcome.receipt_ids, vec![refund_id]);
    assert_eq!(
        refund_receipt,
        Receipt::V0(ReceiptV0 {
            predecessor_id: "system".parse().unwrap(),
            receiver_id: bob_account(),
            receipt_id: refund_id,
            receipt: ReceiptEnum::ActionV3(ActionReceiptV3 {
                signer_id: bob_account(),
                refund_to: None,
                authorization_context: AuthorizationContext::ExternalContractCall,
                gas_price: Balance::ZERO,
                creation_protocol_version: CreationProtocolVersion(
                    apply_state.current_protocol_version
                ),
                output_data_receivers: vec![],
                input_data_ids: vec![],
                actions: vec![Action::Transfer(TransferAction { deposit: refund })],
            }),
        })
    );

    let (bob_before, _) = bob_ecc_state(&tries, root);
    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(&refund_receipt),
        vec![],
        &epoch_info_provider,
    );
    assert_matches!(
        outcome_status(&apply_result, &refund_id),
        ExecutionStatus::SuccessValue(value) if value.is_empty()
    );
    let (bob_after, _) = bob_ecc_state(&tries, root);
    assert_eq!(bob_after.amount(), bob_before.amount().checked_add(refund).unwrap());
}

/// The callee of an accepted ECC's promise sees the contract as both signer and predecessor.
#[test]
fn test_apply_ecc_promise_callee_sees_contract() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_chain(&ecc_body_calling_carol("who"));
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    let receipt = ecc_receipt_to_carol(&apply_result);

    let (_, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(&receipt),
        vec![],
        &epoch_info_provider,
    );
    let outcome = apply_result.outcomes.iter().find(|outcome| &outcome.id == receipt.receipt_id());
    let outcome = &outcome.expect("carol's receipt has an outcome").outcome;
    assert_eq!(outcome.status, ExecutionStatus::SuccessValue(vec![]));
    assert_eq!(outcome.logs, vec![bob_account().to_string(), bob_account().to_string()]);
}

/// A receipt in the chain an ECC started has no signer key: reading it fails, and the gas
/// refund of the failed receipt credits the contract.
#[test]
fn test_apply_ecc_promise_signer_key_fails_and_refunds_contract() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_chain(&ecc_body_calling_carol("signer_key"));
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    let receipt = ecc_receipt_to_carol(&apply_result);
    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(&receipt),
        vec![],
        &epoch_info_provider,
    );
    let status = outcome_status(&apply_result, receipt.receipt_id());
    assert_eq!(
        status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(
                "signer_account_pk is not allowed in external contract calls".to_string()
            )),
        }))
    );

    // The gas refund stays in the chain: V3, with the contract as signer and no key.
    let refund = receipt_to_bob(&apply_result).clone();
    assert!(refund.predecessor_id().is_system());
    let ReceiptEnum::ActionV3(ActionReceiptV3 {
        signer_id,
        refund_to: None,
        authorization_context: AuthorizationContext::ExternalContractCall,
        actions,
        ..
    }) = refund.receipt()
    else {
        panic!("expected a gas refund of the external call's chain, got {refund:?}");
    };
    assert_eq!(signer_id, &bob_account());
    let [Action::Transfer(TransferAction { deposit })] = actions.as_slice() else {
        panic!("expected a refund transfer, got {refund:?}");
    };
    assert!(*deposit > Balance::ZERO);
    let (bob_before, _) = bob_ecc_state(&tries, root);
    let (root, _) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(&refund),
        vec![],
        &epoch_info_provider,
    );
    let (bob_after, _) = bob_ecc_state(&tries, root);
    assert_eq!(bob_after.amount(), bob_before.amount().checked_add(*deposit).unwrap());
}

/// A receipt that a receipt of an ECC's chain creates stays in the chain: the contract is its
/// signer and the external call what authorized it.
#[test]
fn test_apply_ecc_promise_chain_keeps_authorization() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_chain(&ecc_body_calling_carol("hop"));
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    let receipt = ecc_receipt_to_carol(&apply_result);
    let (_, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(&receipt),
        vec![],
        &epoch_info_provider,
    );
    let status = outcome_status(&apply_result, receipt.receipt_id());
    assert_matches!(status, ExecutionStatus::SuccessValue(_));
    let mut to_alice =
        apply_result.outgoing_receipts.iter().filter(|r| r.receiver_id() == &alice_account());
    let (Some(to_alice), None) = (to_alice.next(), to_alice.next()) else {
        panic!("expected one receipt to alice, got {:?}", apply_result.outgoing_receipts);
    };
    assert_eq!(to_alice.predecessor_id(), &carol_account());
    let ReceiptEnum::ActionV3(action_receipt) = to_alice.receipt() else {
        panic!("expected a receipt of an external call's chain, got {to_alice:?}");
    };
    assert_eq!(action_receipt.signer_id, bob_account());
    assert_eq!(action_receipt.authorization_context, AuthorizationContext::ExternalContractCall);
}

/// The data ids of an ECC's promises differ from the ids of the receipts it sends.
#[test]
fn test_apply_ecc_promise_data_ids_differ_from_receipt_ids() {
    // Calls carol's `who`, then bob's `cb` on its result.
    let gas = CAROL_CALL_GAS.as_gas();
    let ecc_body = format!(
        "(drop (call $promise_then
      (call $call_carol (i64.const 3) (i64.const 64) (i64.const 200) (i64.const {gas}))
      (i64.const 8) (i64.const 88) (i64.const 2) (i64.const 40) (i64.const 0) (i64.const 0)
      (i64.const 200) (i64.const {gas})))"
    );
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_ecc_chain(&ecc_body);
    let (_, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    let [outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected one outcome, got {:?}", apply_result.outcomes);
    };
    assert_eq!(outcome.outcome.receipt_ids.len(), 2);
    let receipt = ecc_receipt_to_carol(&apply_result);
    let ReceiptEnum::ActionV3(action_receipt) = receipt.receipt() else {
        panic!("expected a receipt of an external call's chain, got {receipt:?}");
    };
    let [data_receiver] = action_receipt.output_data_receivers.as_slice() else {
        panic!("expected carol's receipt to send its result to bob, got {receipt:?}");
    };
    assert_eq!(data_receiver.receiver_id, bob_account());
    assert!(!outcome.outcome.receipt_ids.contains(&data_receiver.data_id));
}

/// An ECC whose promise fails receipt validation is refused.
#[test]
fn test_apply_ecc_refused_invalid_receipt() {
    let code = ecc_contract(
        "(drop (call $call_carol (i64.const 3) (i64.const 64) (i64.const 200) (i64.const 0)))",
    );
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_eq!(
        err,
        TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::NewReceiptValidationError(
                ReceiptValidationError::ActionsValidation(
                    ActionsValidationError::FunctionCallZeroAttachedGas
                )
            ),
        })
    );
}

/// An ECC whose run spends the contract's whole balance and then attaches the 1 yocto deposit the
/// VM subsidizes is refused, even when gas is free and the charge is zero.
#[test]
fn test_apply_ecc_refused_subsidized_deposit() {
    // Sends the whole balance to alice, then calls carol with 1 yocto.
    let gas = CAROL_CALL_GAS.as_gas();
    let code = ecc_contract(&format!(
        "(call $account_balance (i64.const 300))
    (call $promise_batch_action_transfer
      (call $promise_batch_create (i64.const 10) (i64.const 24)) (i64.const 300))
    (drop (call $call_carol (i64.const 3) (i64.const 64) (i64.const 232) (i64.const {gas})))"
    ));
    // The locked balance covers the contract's storage.
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1), Balance::from_near(1_000));
    apply_state.gas_price = Balance::ZERO;
    let mut config = RuntimeConfig::clone(&apply_state.config);
    config.min_gas_purchase_price = Balance::ZERO;
    apply_state.config = Arc::new(config);

    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_eq!(
        err,
        InvalidTxError::NotEnoughBalance {
            signer_id: bob_account(),
            balance: Balance::ZERO,
            cost: Balance::from_yoctonear(1),
        }
        .into()
    );
}

/// An ECC whose run creates a yielded promise is refused: the yield's data id would differ between
/// the chunk producer's run and the run at apply.
#[test]
fn test_apply_ecc_refused_promise_yield_create() {
    // Yields to the contract's `cb` method with 10 Tgas, and writes the data id to register 0.
    let code = ecc_contract(
        "(call $write_payload)
    (drop (call $promise_yield_create
      (i64.const 2) (i64.const 40) (i64.const 0) (i64.const 0) (i64.const 10000000000000)
      (i64.const 0) (i64.const 0)))",
    );
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_eq!(
        err,
        TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(
                "promise_yield_create is not allowed in external contract calls".to_string()
            )),
        })
    );
}

/// An ECC whose run resumes a yielded promise is accepted, and the resume reaches the promise in
/// the next chunk, as it does from a receipt's run.
#[test]
fn test_apply_ecc_yield_resume() {
    let code = ecc_contract(
        r#"
    (call $write_payload)
    (drop (call $storage_read (i64.const 7) (i64.const 16) (i64.const 3)))
    (call $read_register (i64.const 3) (i64.const 512))
    (drop (call $promise_yield_resume (i64.const 32) (i64.const 512) (i64.const 0) (i64.const 0)))"#,
    );
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);

    // An ordinary call creates the yielded promise the ECC resumes.
    let yield_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call("yield", vec![], Gas::from_teragas(100))],
    );
    let (root, _) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &[yield_receipt],
        vec![],
        &epoch_info_provider,
    );
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    let data_id_key = TrieKey::ContractData { account_id: bob_account(), key: b"data_id".to_vec() };
    let data_id = state.get(&data_id_key, AccessOptions::DEFAULT).unwrap().unwrap();
    let data_id = CryptoHash::try_from(data_id.as_slice()).unwrap();
    assert!(has_promise_yield_receipt(&state, bob_account(), data_id).unwrap());

    let ecc = ecc_to_bob();
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc.clone().into()],
        &epoch_info_provider,
    );
    let outcome_id = create_ecc_outcome_id(ecc.hash(), apply_state.block_height);
    assert_eq!(outcome_status(&apply_result, &outcome_id), ExecutionStatus::SuccessValue(vec![]));
    assert_eq!(apply_result.outcomes.len(), 1);
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    assert!(has_promise_yield_receipt(&state, bob_account(), data_id).unwrap());

    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &apply_result.outgoing_receipts,
        vec![],
        &epoch_info_provider,
    );
    assert!(!apply_result.outcomes.is_empty());
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    assert!(!has_promise_yield_receipt(&state, bob_account(), data_id).unwrap());
}

/// An ECC whose contract can pay its fees but not the gas of the run is refused.
#[test]
fn test_apply_ecc_refused_not_enough_balance() {
    let (charge, _) = accepted_ecc_charge_and_storage_usage();
    let balance = charge.checked_sub(Balance::from_yoctonear(1)).unwrap();
    let fee = ecc_cost(&RuntimeConfig::test(), &ecc_to_bob(), GAS_PRICE).unwrap().burnt_amount;
    assert!(balance >= fee);
    // The locked balance covers the contract's storage.
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), balance, Balance::from_near(1_000));
    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_eq!(
        err,
        InvalidTxError::NotEnoughBalance { signer_id: bob_account(), balance, cost: charge }.into()
    );
}

/// An ECC whose contract can pay for the call but then not for its storage is refused.
#[test]
fn test_apply_ecc_refused_lack_balance_for_storage() {
    let (charge, storage_usage) = accepted_ecc_charge_and_storage_usage();
    // After the charge only the locked balance is left, one yocto short of the storage stake.
    let config = RuntimeConfig::test();
    let stake = config.storage_amount_per_byte().checked_mul(storage_usage.into()).unwrap();
    let locked = stake.checked_sub(Balance::from_yoctonear(1)).unwrap();
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), charge, locked);
    let err = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider).error;
    assert_eq!(
        err,
        TxExecutionError::ActionError(ActionError {
            index: None,
            kind: ActionErrorKind::LackBalanceForState {
                account_id: bob_account(),
                amount: Balance::from_yoctonear(1),
            },
        })
    );
}

/// Dry-runs the ECC from `ecc_to_bob` on top of `root`, as the chunk producer does before packing
/// it, and counts it toward `external_calls`. `loaded_account` is bob's account if the producer has
/// it loaded already. Returns the verdict and what bob's contract stored under `ECC_KEY` in the
/// state the run left.
fn dry_run_ecc_to_bob_loaded(
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    epoch_info_provider: &dyn EpochInfoProvider,
    external_calls: &mut ExternalCallsInChunk,
    loaded_account: Option<Account>,
) -> (EccDryRun, Option<Vec<u8>>) {
    let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
    dry_run_ecc_to_bob_on_trie(
        trie,
        apply_state,
        epoch_info_provider,
        external_calls,
        loaded_account,
    )
}

/// Like `dry_run_ecc_to_bob_loaded`, on any `trie`, such as one over the nodes that a chunk added.
fn dry_run_ecc_to_bob_on_trie(
    trie: Trie,
    apply_state: &ApplyState,
    epoch_info_provider: &dyn EpochInfoProvider,
    external_calls: &mut ExternalCallsInChunk,
    loaded_account: Option<Account>,
) -> (EccDryRun, Option<Vec<u8>>) {
    // The trie records its reads, as the producer's does.
    let mut state = TrieUpdate::new(trie.recording_reads_new_recorder());
    let context = EccDryRunContext {
        shard_id: apply_state.shard_id,
        epoch_id: apply_state.epoch_id,
        protocol_version: apply_state.current_protocol_version,
        config: Arc::clone(&apply_state.config),
        config_store: Arc::clone(&apply_state.config_store),
        vm_generation: apply_state.vm_generation,
        gas_price: apply_state.gas_price,
        prev_block: apply_state.prev_block.clone(),
        cache: None,
        apply_reason: ApplyChunkReason::UpdateTrackedShard,
    };
    let dry_run = dry_run_external_call(
        &mut state,
        context,
        epoch_info_provider,
        external_calls,
        loaded_account,
        &ecc_to_bob(),
    )
    .unwrap();
    let key = TrieKey::ContractData { account_id: bob_account(), key: ECC_KEY.to_vec() };
    let written = state.get(&key, AccessOptions::DEFAULT).unwrap();
    (dry_run, written)
}

/// Like `dry_run_ecc_to_bob_loaded`, with bob's account not loaded.
fn dry_run_ecc_to_bob_counting(
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    epoch_info_provider: &dyn EpochInfoProvider,
    external_calls: &mut ExternalCallsInChunk,
) -> (EccDryRun, Option<Vec<u8>>) {
    dry_run_ecc_to_bob_loaded(tries, root, apply_state, epoch_info_provider, external_calls, None)
}

/// Like `dry_run_ecc_to_bob_counting`, for a chunk with no ECCs before this one.
fn dry_run_ecc_to_bob(
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> (EccDryRun, Option<Vec<u8>>) {
    let mut external_calls = ExternalCallsInChunk::new(&apply_state.config, apply_state.gas_limit);
    dry_run_ecc_to_bob_counting(tries, root, apply_state, epoch_info_provider, &mut external_calls)
}

/// The dry run of an ECC ends as apply does: it accepts the calls that apply accepts, with the
/// same gas, compute, contract account and writes, and refuses the calls that apply refuses, with
/// the same error and no writes.
#[test]
fn test_dry_run_ecc_matches_apply() {
    let (charge, storage_usage) = accepted_ecc_charge_and_storage_usage();
    let config = RuntimeConfig::test();
    let storage_stake = config.storage_amount_per_byte().checked_mul(storage_usage.into()).unwrap();
    let fee = ecc_cost(&config, &ecc_to_bob(), GAS_PRICE).unwrap().burnt_amount;
    let rich = Balance::from_near(1_000);
    let cases = [
        ("accepted", ecc_accepting_contract(), rich, Balance::ZERO),
        ("panic", ecc_contract("(call $write_payload) unreachable"), rich, Balance::ZERO),
        (
            "random seed",
            ecc_contract("(call $write_payload) (call $random_seed (i64.const 1))"),
            rich,
            Balance::ZERO,
        ),
        (
            "out of gas",
            ecc_contract("(call $write_payload) (loop $forever (br $forever))"),
            rich,
            Balance::ZERO,
        ),
        (
            "promise",
            ecc_contract(
                "(call $write_payload) \
                 (drop (call $promise_batch_create (i64.const 10) (i64.const 24)))",
            ),
            rich,
            Balance::ZERO,
        ),
        (
            "not enough balance for the run",
            ecc_accepting_contract(),
            charge.checked_sub(Balance::from_yoctonear(1)).unwrap(),
            Balance::from_near(1_000),
        ),
        (
            "not enough balance for the fees",
            ecc_accepting_contract(),
            fee.checked_sub(Balance::from_yoctonear(1)).unwrap(),
            Balance::from_near(1_000),
        ),
        (
            "lack balance for storage",
            ecc_accepting_contract(),
            charge,
            storage_stake.checked_sub(Balance::from_yoctonear(1)).unwrap(),
        ),
    ];
    for (name, code, amount, locked) in cases {
        let (runtime, tries, root, apply_state, _, epoch_info_provider) =
            setup_ecc_contract(code, amount, locked);
        let (dry_run, dry_run_written) =
            dry_run_ecc_to_bob(&tries, root, &apply_state, &epoch_info_provider);
        let (root, apply_result) = apply_envelopes_and_commit(
            &runtime,
            &tries,
            root,
            &apply_state,
            vec![ecc_to_bob().into()],
            &epoch_info_provider,
        );
        let outcome = &apply_result.outcomes[0].outcome;
        let (bob, written) = bob_ecc_state(&tries, root);
        assert_eq!(dry_run_written, written, "{name}");
        match dry_run {
            EccDryRun::Accepted { account, gas_burnt, compute_usage, .. } => {
                assert_matches!(outcome.status, ExecutionStatus::SuccessValue(_), "{name}");
                assert_eq!(outcome.gas_burnt, gas_burnt, "{name}");
                assert_eq!(outcome.compute_usage, Some(compute_usage), "{name}");
                assert_eq!(bob, account, "{name}");
            }
            EccDryRun::Refused(error) => {
                assert_eq!(outcome.status, ExecutionStatus::Failure(error), "{name}");
            }
            EccDryRun::Deferred => panic!("unexpected deferral: {name}"),
        }
    }
}

/// The dry run keeps a run to the recording budget as apply does: it stops a run that reads too
/// much with the same error, and accepts one that reads a value just under the budget. Its
/// recorder starts empty, so it never records less of a call than apply does.
#[test]
fn test_dry_run_ecc_recording_budget_matches_apply() {
    let num_values = many_values(&RuntimeConfig::test()).len() as u64;
    let read_many = ecc_body_on_keys("storage_read", 0, num_values);
    let read_large = ecc_body_on_keys("storage_read", LARGE_VALUE_INDEX, 1);
    let cases: [(&str, &str, fn(&RuntimeConfig) -> Vec<(Vec<u8>, Vec<u8>)>); 2] = [
        ("many reads", &read_many, many_values),
        ("value under the cap", &read_large, |config| vec![value_under_the_cap(config)]),
    ];
    for (name, body, data) in cases {
        let (runtime, tries, root, apply_state, _, epoch_info_provider) =
            setup_ecc_contract(ecc_contract(body), Balance::from_near(1_000), Balance::ZERO);
        let root = set_contract_data(&tries, root, &bob_account(), data(&apply_state.config));

        let (dry_run, _) = dry_run_ecc_to_bob(&tries, root, &apply_state, &epoch_info_provider);

        let (root, apply_result) = apply_envelopes_and_commit(
            &runtime,
            &tries,
            root,
            &apply_state,
            vec![ecc_to_bob().into()],
            &epoch_info_provider,
        );
        let status = &apply_result.outcomes[0].outcome.status;
        match dry_run {
            EccDryRun::Accepted { account, .. } => {
                assert_matches!(status, ExecutionStatus::SuccessValue(_), "{name}");
                assert_eq!(bob_ecc_state(&tries, root).0, account, "{name}");
            }
            EccDryRun::Refused(error) => {
                assert_eq!(error, recorded_storage_exceeded(&apply_state.config), "{name}");
                assert_eq!(status, &ExecutionStatus::Failure(error), "{name}");
            }
            EccDryRun::Deferred => panic!("unexpected deferral: {name}"),
        }
    }
}

/// The dry run counts the read of the contract's account toward the storage proof share, as apply
/// does when it processes the call. It does not if the account is loaded already, which apply has
/// when the chunk has a signed transaction of the contract: then apply read it earlier.
#[test]
fn test_dry_run_ecc_counts_the_account_read_unless_it_is_loaded() {
    let (_, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let bob = get_account(&tries.new_trie_update(ShardUId::single_shard(), root), &bob_account())
        .unwrap()
        .unwrap();
    let recorded = |loaded_account: Option<Account>| {
        let mut external_calls =
            ExternalCallsInChunk::new(&apply_state.config, apply_state.gas_limit);
        let (dry_run, _) = dry_run_ecc_to_bob_loaded(
            &tries,
            root,
            &apply_state,
            &epoch_info_provider,
            &mut external_calls,
            loaded_account,
        );
        assert_matches!(dry_run, EccDryRun::Accepted { .. });
        external_calls.recorded_size()
    };

    let account_read = recorded(None) - recorded(Some(bob));

    assert!(account_read > 0, "the read of the account is not counted");
}

/// The dry run counts a call toward the shares for ECCs, and refuses a call past them without
/// running it, as apply does.
#[test]
fn test_dry_run_ecc_counts_toward_the_shares() {
    let (_, tries, root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let gas_limit = apply_state.gas_limit.unwrap();
    let config = Arc::make_mut(&mut apply_state.config);
    config.external_calls_config.chunk_compute_share = tiny_share(gas_limit.as_gas());
    let mut external_calls = ExternalCallsInChunk::new(&apply_state.config, apply_state.gas_limit);
    assert!(external_calls.has_room());

    let (first, _) = dry_run_ecc_to_bob_counting(
        &tries,
        root,
        &apply_state,
        &epoch_info_provider,
        &mut external_calls,
    );
    assert_matches!(first, EccDryRun::Accepted { .. });
    assert!(!external_calls.has_room());

    let (second, written) = dry_run_ecc_to_bob_counting(
        &tries,
        root,
        &apply_state,
        &epoch_info_provider,
        &mut external_calls,
    );
    let EccDryRun::Refused(error) = second else { panic!("expected the call to be refused") };
    assert_matches!(
        error,
        TxExecutionError::InvalidTxError(InvalidTxError::ExternalCallChunkShareReached {
            share: ExternalCallChunkLimit::Compute { .. }
        })
    );
    assert_eq!(written, None);
}

/// Apply gives early preparation the nodes that it added right after it finalized its changes, and
/// the state root they lead to. They are enough to read the chunk's state before the chunk's
/// changes are stored: the chunk here is an ECC that writes to its contract, and its charge.
#[test]
fn test_apply_sends_the_nodes_it_added_after_finalizing() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let post_state = Arc::new(Mutex::new(None));
    let captured = Arc::clone(&post_state);
    apply_state.on_post_state_ready =
        Some(PostStateReadyCallback::new(move |state| *captured.lock() = Some(state)));

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(
                vec![TransactionEnvelope::from(ecc_to_bob())],
                vec![true],
            ),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let PostState { trie_update, new_nodes } =
        post_state.lock().take().expect("apply calls the callback");
    // The post state has the chunk's changes pending, and the nodes come with the state root.
    assert!(trie_update.committed_len() > 0);
    let PostStateNodes { state_root, nodes } =
        new_nodes.try_recv().expect("apply sends the nodes before it returns");
    assert_eq!(state_root, apply_result.state_root);
    // The changes are not stored: only a trie that has the nodes reads them.
    let trie = tries.get_trie_with_new_nodes(ShardUId::single_shard(), state_root, nodes);
    let state = TrieUpdate::new(trie.recording_reads_new_recorder());
    let bob = get_account(&state, &bob_account()).unwrap().unwrap();
    let key = TrieKey::ContractData { account_id: bob_account(), key: ECC_KEY.to_vec() };
    assert_eq!(state.get(&key, AccessOptions::DEFAULT).unwrap().as_deref(), Some(ECC_PAYLOAD));
    let mut store_update = tries.store_update();
    let root_after =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    assert_eq!(root_after, state_root);
    assert_eq!(bob_ecc_state(&tries, root_after).0, bob);
}

/// Apply sends no nodes before the ECC feature, and drops the sender, as when it fails, so
/// nobody waits for them.
#[test]
fn test_apply_sends_no_nodes_before_the_feature() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version =
        ProtocolFeature::ExternalContractCalls.protocol_version() - 1;
    let post_state = Arc::new(Mutex::new(None));
    let captured = Arc::clone(&post_state);
    apply_state.on_post_state_ready =
        Some(PostStateReadyCallback::new(move |state| *captured.lock() = Some(state)));

    runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(Vec::<TransactionEnvelope>::new(), vec![]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let PostState { new_nodes, .. } = post_state.lock().take().expect("apply calls the callback");
    assert_matches!(new_nodes.try_recv(), Err(TryRecvError::Disconnected));
}

/// Early preparation runs an ECC on a trie at the new state root of the parent chunk, served from
/// the nodes that the parent's apply added, before the parent's changes are stored. The ECC reads
/// what the parent wrote, which is where its dry run used to differ from the apply of the next
/// chunk. The dry run ends as that apply does, with the same gas, compute and account, or with the
/// same error for a read past the recording budget, and records the same as a dry run on the
/// stored state. The ECC reads a value that the parent wrote, just under the budget and just over.
#[test]
fn test_dry_run_ecc_on_the_parent_nodes_matches_apply_of_the_next_chunk() {
    let read_value = ecc_body_on_keys("storage_read", LARGE_VALUE_INDEX, 1);
    let cases: [(&str, fn(&RuntimeConfig) -> (Vec<u8>, Vec<u8>)); 2] =
        [("value under the cap", value_under_the_cap), ("value over the cap", large_value)];
    let shard_uid = ShardUId::single_shard();
    for (name, parent_value) in cases {
        let (runtime, tries, root, apply_state, _, epoch_info_provider) =
            setup_ecc_contract(ecc_contract(&read_value), Balance::from_near(1_000), Balance::ZERO);
        let new_ecc_calls =
            || ExternalCallsInChunk::new(&apply_state.config, apply_state.gas_limit);

        // The parent chunk writes the value. Its apply has finalized the changes, which are not
        // stored yet.
        let (key, value) = parent_value(&apply_state.config);
        let mut parent = tries.new_trie_update(shard_uid, root);
        parent.set(TrieKey::ContractData { account_id: bob_account(), key }, value);
        parent.commit(StateChangeCause::InitialState);
        let parent_changes = parent.finalize().unwrap().trie_changes;

        // Early preparation dry-runs the ECC on a trie that has the parent's new nodes.
        let new_nodes = NewTrieNodes::from_changes(&parent_changes);
        let parent_trie =
            tries.get_trie_with_new_nodes(shard_uid, parent_changes.new_root, new_nodes);
        let mut early_calls = new_ecc_calls();
        let (early, _) = dry_run_ecc_to_bob_on_trie(
            parent_trie,
            &apply_state,
            &epoch_info_provider,
            &mut early_calls,
            None,
        );

        // The parent's changes are stored, and the producer's normal path dry-runs the ECC on them.
        let mut store_update = tries.store_update();
        let root_after_parent = tries.apply_all(&parent_changes, shard_uid, &mut store_update);
        store_update.commit();
        let mut stored_calls = new_ecc_calls();
        dry_run_ecc_to_bob_counting(
            &tries,
            root_after_parent,
            &apply_state,
            &epoch_info_provider,
            &mut stored_calls,
        );
        assert_eq!(early_calls.recorded_size(), stored_calls.recorded_size(), "{name}");

        // The next chunk applies the ECC.
        let (root_after_ecc, apply_result) = apply_envelopes_and_commit(
            &runtime,
            &tries,
            root_after_parent,
            &apply_state,
            vec![ecc_to_bob().into()],
            &epoch_info_provider,
        );
        let outcome = &apply_result.outcomes[0].outcome;
        match early {
            EccDryRun::Accepted { account, gas_burnt, compute_usage, .. } => {
                assert_matches!(outcome.status, ExecutionStatus::SuccessValue(_), "{name}");
                assert_eq!(outcome.gas_burnt, gas_burnt, "{name}");
                assert_eq!(outcome.compute_usage, Some(compute_usage), "{name}");
                assert_eq!(bob_ecc_state(&tries, root_after_ecc).0, account, "{name}");
            }
            EccDryRun::Refused(error) => {
                assert_eq!(error, recorded_storage_exceeded(&apply_state.config), "{name}");
                assert_eq!(outcome.status, ExecutionStatus::Failure(error), "{name}");
            }
            EccDryRun::Deferred => panic!("unexpected deferral: {name}"),
        }
    }
}

/// The dry run refuses a call to an account with no contract with the error apply gives.
#[test]
fn test_dry_run_ecc_refuses_account_without_contract_as_apply_does() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );

    let (dry_run, _) = dry_run_ecc_to_bob(&tries, root, &apply_state, &epoch_info_provider);

    let refused = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider);
    assert_matches!(dry_run, EccDryRun::Refused(error) if error == refused.error);
}

/// Applies a chunk with only `ecc`, to a contract with `code`. Returns the ECC's outcome and the
/// gas and the compute that the chunk's transactions counted toward the chunk's limits.
///
/// One ECC can't fill a chunk: it burns at most `max_gas_burnt_external`, far below the chunk's
/// gas limit. Tests of what an ECC counts toward the limits check these totals, which the limits
/// are checked against, instead of a receipt that the chunk delays.
fn apply_ecc_alone(code: Vec<u8>, ecc: EccTransaction) -> (ExecutionOutcome, u64, u64) {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![TransactionEnvelope::from(ecc)], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let [outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected only the ECC's outcome, got {:?}", apply_result.outcomes);
    };
    let (gas, compute) = apply_result.metrics.unwrap().tx_gas_and_compute();
    (outcome.outcome.clone(), gas, compute)
}

/// An ECC is never run on a trie that doesn't record, as the cap on what it records would do
/// nothing there. Applying the chunk fails instead.
#[test]
fn test_apply_ecc_without_recorder_fails() {
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let ecc = TransactionEnvelope::from(ecc_to_bob());
    let err = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![ecc], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap_err();
    assert_eq!(err, RuntimeError::ExternalCallWithoutRecorder);
}

/// A refused ECC's run counts toward the chunk's compute, but not its gas. Its outcome reports
/// the compute of the fees and the run, but no gas and no tokens burnt.
#[test]
fn test_apply_ecc_refused_run_counts_toward_chunk_limit() {
    let ecc = ecc_to_bob();
    let fee = ecc_cost(&RuntimeConfig::test(), &ecc, GAS_PRICE).unwrap();
    let code = ecc_contract("(call $write_payload) unreachable");
    let (outcome, gas, compute) = apply_ecc_alone(code, ecc);

    assert_matches!(&outcome.status, ExecutionStatus::Failure(TxExecutionError::ActionError(_)));
    assert_eq!(outcome.gas_burnt, Gas::ZERO);
    assert_eq!(outcome.tokens_burnt, Balance::ZERO);
    let outcome_compute = outcome.compute_usage.unwrap();
    assert!(outcome_compute > fee.compute_burnt);
    assert_eq!(compute, outcome_compute);
    assert_eq!(gas, 0);
}

/// An ECC refused before its method runs, here for a missing contract, still counts the compute
/// of its fees toward the chunk's compute, but no gas. Its outcome reports that compute, but no
/// gas and no tokens burnt.
#[test]
fn test_apply_ecc_refused_before_run_counts_fees_toward_chunk_limit() {
    let missing: AccountId = "missing.near".parse().unwrap();
    let ecc = EccTransaction::new(missing, ECC_PAYLOAD.to_vec());
    let fee = ecc_cost(&RuntimeConfig::test(), &ecc, GAS_PRICE).unwrap();
    let (outcome, gas, compute) = apply_ecc_alone(ecc_accepting_contract(), ecc);

    assert_matches!(
        &outcome.status,
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::ContractNotFound { .. }
        ))
    );
    assert_eq!(outcome.gas_burnt, Gas::ZERO);
    assert_eq!(outcome.tokens_burnt, Balance::ZERO);
    assert_eq!(outcome.compute_usage, Some(fee.compute_burnt));
    assert_eq!(compute, fee.compute_burnt);
    assert_eq!(gas, 0);
}

/// A chunk with ECCs, applied again from its storage proof alone as a chunk validator does,
/// gives the same outcomes and state root. The chunk has an accepted ECC, ECCs refused for a
/// panic, for running out of gas, for a short balance and for a missing contract, and a signed
/// transaction.
#[test]
fn test_apply_eccs_from_storage_proof() {
    let panicking: AccountId = "panicking.near".parse().unwrap();
    let looping: AccountId = "looping.near".parse().unwrap();
    let broke: AccountId = "broke.near".parse().unwrap();
    let missing: AccountId = "missing.near".parse().unwrap();
    let panicking_code = ecc_contract("(call $write_payload) unreachable");
    let looping_code = ecc_contract("(call $write_payload) (loop $forever (br $forever))");
    let config = RuntimeConfig::test();
    let ecc_to =
        |account_id: &AccountId| EccTransaction::new(account_id.clone(), ECC_PAYLOAD.to_vec());
    // Enough for the fees but not for the gas of the run as well. The locked balance covers
    // the contract's storage.
    let broke_amount = ecc_cost(&config, &ecc_to(&broke), GAS_PRICE).unwrap().burnt_amount;
    let rich = Balance::from_near(1_000);
    let contracts = vec![
        EccContractSetup {
            account_id: bob_account(),
            code: ecc_accepting_contract(),
            amount: rich,
            locked: Balance::ZERO,
        },
        EccContractSetup {
            account_id: panicking.clone(),
            code: panicking_code.clone(),
            amount: rich,
            locked: Balance::ZERO,
        },
        EccContractSetup {
            account_id: looping.clone(),
            code: looping_code.clone(),
            amount: rich,
            locked: Balance::ZERO,
        },
        EccContractSetup {
            account_id: broke.clone(),
            code: ecc_accepting_contract(),
            amount: broke_amount,
            locked: rich,
        },
    ];
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) =
        setup_ecc_contracts(contracts);
    let transfer = SignedTransaction::send_money(
        1,
        alice_account(),
        bob_account(),
        &*signers[0],
        Balance::from_near(1),
        CryptoHash::default(),
    );
    let transactions: Vec<TransactionEnvelope> = vec![
        ecc_to(&bob_account()).into(),
        ecc_to(&panicking).into(),
        ecc_to(&looping).into(),
        ecc_to(&broke).into(),
        ecc_to(&missing).into(),
        transfer.into(),
    ];
    let apply = |trie: Trie, apply_state: &ApplyState| {
        runtime
            .apply(
                trie,
                &None,
                apply_state,
                &[],
                SignedValidPeriodTransactions::new(transactions.clone(), vec![true; 6]),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };

    apply_state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
    let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
    let apply_result = apply(trie.recording_reads_new_recorder(), &apply_state);

    // The chunk has the calls it should.
    let statuses = apply_result.outcomes.iter().map(|outcome| &outcome.outcome.status);
    let statuses = statuses.collect_vec();
    assert_matches!(statuses[0], ExecutionStatus::SuccessValue(_));
    assert_matches!(
        statuses[1],
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(_)),
            ..
        }))
    );
    assert_matches!(
        statuses[2],
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(_)),
            ..
        }))
    );
    assert_matches!(
        statuses[3],
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::NotEnoughBalance { .. }
        ))
    );
    assert_matches!(
        statuses[4],
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::ContractNotFound { .. }
        ))
    );
    assert_matches!(statuses[5], ExecutionStatus::SuccessReceiptId(_));
    // Every contract that ran, accepted or refused, is recorded for distribution to validators.
    let code_hashes = [ecc_accepting_contract(), panicking_code, looping_code]
        .map(|code| CodeHash(*ContractCode::new(code, None).hash()));
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::from(code_hashes));

    // The storage proof doesn't include contract code. Validators get it through contract
    // distribution; here the replay finds it in the compiled-contract cache of `apply_state`.
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    // A validator applies the chunk with fresh trie access accounting, like any apply. Reusing
    // the first run's would count its trie reads as cached in the gas profiles.
    apply_state.trie_access_tracker_state = Default::default();
    let proof = apply_result.proof.clone().unwrap();
    let trie = Trie::from_recorded_storage(proof, root).recording_reads_new_recorder();
    let replay_result = apply(trie, &apply_state);
    assert_eq!(replay_result.outcomes, apply_result.outcomes);
    assert_eq!(replay_result.state_root, apply_result.state_root);
}

/// The key of entry `index` of the contract data in the recording budget tests: `index` as 8
/// little-endian bytes, as the ECC methods of `ecc_body_on_keys` build it.
fn data_key(index: u64) -> Vec<u8> {
    index.to_le_bytes().to_vec()
}

/// The key of the large value in the recording budget tests.
const LARGE_VALUE_INDEX: u64 = 1_000_000;

/// An ECC method that writes the payload, then calls `host_function` (`storage_read` or
/// `storage_remove`) on the keys `data_key(first)` to `data_key(first + count - 1)`.
fn ecc_body_on_keys(host_function: &str, first: u64, count: u64) -> String {
    let end = first + count;
    format!(
        r#"(local $i i64)
    (call $write_payload)
    (local.set $i (i64.const {first}))
    (block $done (loop $next
      (br_if $done (i64.ge_u (local.get $i) (i64.const {end})))
      (i64.store (i32.const 200) (local.get $i))
      (drop (call ${host_function} (i64.const 8) (i64.const 200) (i64.const 3)))
      (local.set $i (i64.add (local.get $i) (i64.const 1)))
      (br $next)))"#
    )
}

/// Stores `data` as the contract data of `account_id`, on top of `root`. The account's storage
/// usage is left as it is.
fn set_contract_data(
    tries: &ShardTries,
    root: CryptoHash,
    account_id: &AccountId,
    data: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>,
) -> CryptoHash {
    let shard_uid = ShardUId::single_shard();
    let mut state = tries.new_trie_update(shard_uid, root);
    for (key, value) in data {
        state.set(TrieKey::ContractData { account_id: account_id.clone(), key }, value);
    }
    state.commit(StateChangeCause::InitialState);
    let trie_changes = state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();
    root
}

/// The error of an ECC whose run records more of the trie than its recording budget allows.
fn recorded_storage_exceeded(config: &RuntimeConfig) -> TxExecutionError {
    let limit = config.external_calls_config.max_call_recorded_size;
    let limit = ByteSize::b(u64::try_from(limit).unwrap());
    let error = VMFunctionCallError::HostError(HostError::RecordedStorageExceeded { limit });
    ActionError {
        index: Some(0),
        kind: ActionErrorKind::FunctionCallError(Convert::convert(error)),
    }
    .into()
}

/// Many small values, which together take more of the storage proof than an ECC's run may
/// record. Each is different, since the proof holds a value only once.
fn many_values(config: &RuntimeConfig) -> Vec<(Vec<u8>, Vec<u8>)> {
    let num_values = 2 * config.external_calls_config.max_call_recorded_size / 200;
    (0..num_values as u64)
        .map(|index| {
            let mut value = vec![1; 200];
            value[..8].copy_from_slice(&data_key(index));
            (data_key(index), value)
        })
        .collect()
}

/// A single value larger than an ECC's run may record.
fn large_value(config: &RuntimeConfig) -> (Vec<u8>, Vec<u8>) {
    let size = config.external_calls_config.max_call_recorded_size * 3 / 2;
    (data_key(LARGE_VALUE_INDEX), vec![2; size])
}

/// The storage proof size the recorder counts for each removal, whether the key exists or not.
const REMOVAL_RECORDED_SIZE: usize = 2000;

/// The number of removals whose recorded size alone passes an ECC run's recording budget.
fn removals_past_the_cap(config: &RuntimeConfig) -> u64 {
    (config.external_calls_config.max_call_recorded_size / REMOVAL_RECORDED_SIZE + 1) as u64
}

/// A single value somewhat smaller than an ECC's run may record, which leaves room for the
/// path to it and the run's other reads.
fn value_under_the_cap(config: &RuntimeConfig) -> (Vec<u8>, Vec<u8>) {
    let size = config.external_calls_config.max_call_recorded_size - 4000;
    (data_key(LARGE_VALUE_INDEX), vec![3; size])
}

/// Sets up bob with a contract whose ECC method runs `ecc_body` on contract data `data`, and
/// applies `ecc_to_bob` on a trie that records its reads. Returns the setup's apply state and
/// what `apply_refused_ecc` returns.
fn apply_refused_ecc_on_data(
    ecc_body: &str,
    data: impl FnOnce(&RuntimeConfig) -> Vec<(Vec<u8>, Vec<u8>)>,
) -> (ApplyState, RefusedEcc) {
    let code = ecc_contract(ecc_body);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let root = set_contract_data(&tries, root, &bob_account(), data(&apply_state.config));
    let refused = apply_refused_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider);
    (apply_state, refused)
}

/// An ECC whose run reads more of the trie than its recording budget allows is refused, like a
/// receipt past the per-receipt storage proof limit: its writes roll back and nobody pays.
#[test]
fn test_apply_ecc_refused_reads_past_recording_budget() {
    let num_values = many_values(&RuntimeConfig::test()).len() as u64;
    let body = ecc_body_on_keys("storage_read", 0, num_values);
    let (apply_state, refused) = apply_refused_ecc_on_data(&body, many_values);
    assert_eq!(refused.error, recorded_storage_exceeded(&apply_state.config));
}

/// An ECC whose run reads a value larger than its recording budget is refused before the value
/// is fetched, so the value stays out of the storage proof.
#[test]
fn test_apply_ecc_refused_value_past_recording_budget() {
    let code = ecc_contract(&ecc_body_on_keys("storage_read", LARGE_VALUE_INDEX, 1));
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let (key, value) = large_value(&apply_state.config);
    let root = set_contract_data(&tries, root, &bob_account(), [(key, value.clone())]);
    let (_, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );

    let status = &apply_result.outcomes[0].outcome.status;
    let expected = recorded_storage_exceeded(&apply_state.config);
    assert_eq!(status, &ExecutionStatus::Failure(expected));
    let PartialState::TrieValues(nodes) = apply_result.proof.unwrap().nodes;
    assert!(nodes.iter().all(|node| hash(node) != hash(&value)), "the value is in the proof");
}

/// An ECC whose run removes keys is refused once the removals pass its recording budget: each one
/// counts toward the storage proof for the trie nodes it changes when the chunk is finalized.
/// Reading the same keys stays under the budget.
#[test]
fn test_apply_ecc_refused_removals_past_recording_budget() {
    let num_keys = removals_past_the_cap(&RuntimeConfig::test());
    let small_values = |_: &RuntimeConfig| (0..num_keys).map(|i| (data_key(i), vec![1])).collect();

    let (apply_state, refused) =
        apply_refused_ecc_on_data(&ecc_body_on_keys("storage_remove", 0, num_keys), small_values);
    assert_eq!(refused.error, recorded_storage_exceeded(&apply_state.config));

    let code = ecc_contract(&ecc_body_on_keys("storage_read", 0, num_keys));
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let root = set_contract_data(&tries, root, &bob_account(), small_values(&apply_state.config));
    let (_, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
}

/// A removal that passes the recording budget refuses the call even as the run's last storage
/// operation, with no read after it to find that the budget is passed. The same run without the
/// removal is accepted.
#[test]
fn test_apply_ecc_refused_last_removal_past_recording_budget() {
    let read_large = format!(
        r#"(call $write_payload)
    (i64.store (i32.const 200) (i64.const {LARGE_VALUE_INDEX}))
    (drop (call $storage_read (i64.const 8) (i64.const 200) (i64.const 3)))"#
    );
    let read_large_then_remove = format!(
        r#"{read_large}
    (i64.store (i32.const 200) (i64.const 0))
    (drop (call $storage_remove (i64.const 8) (i64.const 200) (i64.const 3)))"#
    );
    // A value that leaves less room in the budget than a removal counts for.
    let data = |config: &RuntimeConfig| {
        let size = config.external_calls_config.max_call_recorded_size - 1800;
        vec![(data_key(LARGE_VALUE_INDEX), vec![3; size]), (data_key(0), vec![1])]
    };

    let code = ecc_contract(&read_large);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let root = set_contract_data(&tries, root, &bob_account(), data(&apply_state.config));
    let (_, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));

    let (apply_state, refused) = apply_refused_ecc_on_data(&read_large_then_remove, data);
    assert_eq!(refused.error, recorded_storage_exceeded(&apply_state.config));
}

/// An ECC whose run reads a value just under its recording budget is accepted.
#[test]
fn test_apply_ecc_reading_under_recording_budget_accepted() {
    let code = ecc_contract(&ecc_body_on_keys("storage_read", LARGE_VALUE_INDEX, 1));
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contract(code, Balance::from_near(1_000), Balance::ZERO);
    let (key, value) = value_under_the_cap(&apply_state.config);
    let root = set_contract_data(&tries, root, &bob_account(), [(key, value.clone())]);
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into()],
        &epoch_info_provider,
    );

    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let (_, written) = bob_ecc_state(&tries, root);
    assert_eq!(written.as_deref(), Some(ECC_PAYLOAD));
    let PartialState::TrieValues(nodes) = apply_result.proof.unwrap().nodes;
    assert!(nodes.iter().any(|node| hash(node) == hash(&value)), "the value isn't in the proof");
}

/// A chunk validator applies a chunk with ECCs stopped by their recording budget from the
/// chunk's storage proof alone. Each run stops where the chunk producer's did, so the outcomes
/// and the state root are the same.
#[test]
fn test_apply_eccs_past_recording_budget_from_storage_proof() {
    let config = RuntimeConfig::test();
    let reader: AccountId = "reader.near".parse().unwrap();
    let large_reader: AccountId = "large-reader.near".parse().unwrap();
    let remover: AccountId = "remover.near".parse().unwrap();
    let num_values = many_values(&config).len() as u64;
    let num_removals = removals_past_the_cap(&config);
    let contract = |account_id: &AccountId, ecc_body: String| EccContractSetup {
        account_id: account_id.clone(),
        code: ecc_contract(&ecc_body),
        amount: Balance::from_near(1_000),
        locked: Balance::ZERO,
    };
    let contracts = vec![
        contract(&bob_account(), ecc_body_on_keys("storage_read", LARGE_VALUE_INDEX, 1)),
        contract(&reader, ecc_body_on_keys("storage_read", 0, num_values)),
        contract(&large_reader, ecc_body_on_keys("storage_read", LARGE_VALUE_INDEX, 1)),
        contract(&remover, ecc_body_on_keys("storage_remove", 0, num_removals)),
    ];
    let code_hashes = contracts
        .iter()
        .map(|contract| CodeHash(*ContractCode::new(contract.code.clone(), None).hash()))
        .collect::<HashSet<_>>();
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_contracts(contracts);
    let root = set_contract_data(&tries, root, &bob_account(), [value_under_the_cap(&config)]);
    let root = set_contract_data(&tries, root, &reader, many_values(&config));
    let (large_key, large) = large_value(&config);
    let root = set_contract_data(&tries, root, &large_reader, [(large_key, large.clone())]);
    let small_values = (0..num_removals).map(|i| (data_key(i), vec![1]));
    let root = set_contract_data(&tries, root, &remover, small_values);
    let transactions: Vec<TransactionEnvelope> = [bob_account(), reader, large_reader, remover]
        .into_iter()
        .map(|account_id| EccTransaction::new(account_id, ECC_PAYLOAD.to_vec()).into())
        .collect();
    let apply = |trie: Trie, apply_state: &ApplyState| {
        let num_transactions = transactions.len();
        runtime
            .apply(
                trie,
                &None,
                apply_state,
                &[],
                SignedValidPeriodTransactions::new(
                    transactions.clone(),
                    vec![true; num_transactions],
                ),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };

    // Fresh trie access accounting, as every apply has: the setup's would count some of the
    // chunk's trie reads as cached.
    apply_state.apply_reason = ApplyChunkReason::UpdateTrackedShard;
    apply_state.trie_access_tracker_state = Default::default();
    let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
    let apply_result = apply(trie.recording_reads_new_recorder(), &apply_state);

    let statuses = apply_result.outcomes.iter().map(|outcome| &outcome.outcome.status);
    let statuses = statuses.collect_vec();
    assert_matches!(statuses[0], ExecutionStatus::SuccessValue(_));
    let refused = ExecutionStatus::Failure(recorded_storage_exceeded(&apply_state.config));
    assert_eq!(statuses[1..], [&refused, &refused, &refused]);
    assert_eq!(apply_result.contract_updates.contract_accesses, code_hashes);
    let proof = apply_result.proof.clone().unwrap();
    let PartialState::TrieValues(nodes) = &proof.nodes;
    assert!(nodes.iter().all(|node| hash(node) != hash(&large)), "the large value is in the proof");

    // A validator replays the chunk from the proof, recording its reads as every apply does,
    // with fresh trie access accounting. The contract code isn't in the proof: the replay finds
    // it in the compiled-contract cache of `apply_state`, standing in for contract distribution.
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    apply_state.trie_access_tracker_state = Default::default();
    let trie = Trie::from_recorded_storage(proof, root).recording_reads_new_recorder();
    let replay_result = apply(trie, &apply_state);
    assert_eq!(replay_result.outcomes, apply_result.outcomes);
    assert_eq!(replay_result.state_root, apply_result.state_root);
}

/// A contract to set up for the tests of the chunk's shares for ECCs, with plenty of balance.
fn funded_ecc_contract(account_id: &AccountId, code: Vec<u8>) -> EccContractSetup {
    EccContractSetup {
        account_id: account_id.clone(),
        code,
        amount: Balance::from_near(1_000),
        locked: Balance::ZERO,
    }
}

/// A share of `amount` so small that any one ECC uses it up, though a chunk that used nothing
/// has room.
fn tiny_share(amount: u64) -> Rational32 {
    let denominator = i32::try_from(amount).unwrap_or(i32::MAX);
    Rational32::new(1, denominator)
}

/// A chunk of ECCs applied by `apply_eccs_under_shares`, and what it was applied with.
struct EccChunkUnderShares<E> {
    runtime: Runtime,
    tries: ShardTries,
    /// The apply state the chunk was applied with, as `change_apply_state` left it.
    apply_state: ApplyState,
    /// The state root before the chunk.
    root_before: CryptoHash,
    /// The state root after the chunk, which is committed to `tries`.
    root_after: CryptoHash,
    apply_result: ApplyResult,
    epoch_info_provider: E,
}

/// Sets up `contracts`, lets `change_apply_state` change the apply state, and applies a chunk
/// with an ECC to each of `callees`, in order, on a trie that records its reads.
fn apply_eccs_under_shares(
    contracts: Vec<EccContractSetup>,
    data: Vec<(AccountId, Vec<(Vec<u8>, Vec<u8>)>)>,
    callees: &[AccountId],
    change_apply_state: impl FnOnce(&mut ApplyState),
) -> EccChunkUnderShares<impl EpochInfoProvider> {
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_contracts(contracts);
    for (account_id, data) in data {
        root = set_contract_data(&tries, root, &account_id, data);
    }
    // Fresh trie access accounting, as every apply has: the setup's would count some of the
    // chunk's trie reads as cached.
    apply_state.trie_access_tracker_state = Default::default();
    change_apply_state(&mut apply_state);
    let transactions = callees
        .iter()
        .map(|account_id| EccTransaction::new(account_id.clone(), ECC_PAYLOAD.to_vec()).into())
        .collect();
    let (root_after, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        transactions,
        &epoch_info_provider,
    );
    assert_eq!(apply_result.outcomes.len(), callees.len());
    EccChunkUnderShares {
        runtime,
        tries,
        apply_state,
        root_before: root,
        root_after,
        apply_result,
        epoch_info_provider,
    }
}

/// What the chunk's earlier ECCs used and the share, from the status of an ECC refused because
/// they reached a share.
fn refused_at_share(status: &ExecutionStatus) -> ExternalCallChunkLimit {
    match status {
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::ExternalCallChunkShareReached { share },
        )) => share.clone(),
        _ => panic!("expected the ECC to be refused at a share, got {status:?}"),
    }
}

/// Once the chunk's ECCs use up their share of the chunk's compute, a further ECC is refused
/// without running, and counts no compute toward the chunk. A run the contract refuses counts
/// toward the share too.
#[test]
fn test_apply_ecc_refused_past_compute_share() {
    let panicking: AccountId = "panicking.near".parse().unwrap();
    let contracts = vec![
        funded_ecc_contract(&panicking, ecc_contract("(call $write_payload) unreachable")),
        funded_ecc_contract(&bob_account(), ecc_accepting_contract()),
    ];
    let callees = [panicking, bob_account()];
    let EccChunkUnderShares { tries, apply_state, root_before, root_after, apply_result, .. } =
        apply_eccs_under_shares(contracts, vec![], &callees, |apply_state| {
            let gas_limit = apply_state.gas_limit.unwrap().as_gas();
            let config = Arc::make_mut(&mut apply_state.config);
            config.external_calls_config.chunk_compute_share = tiny_share(gas_limit);
        });

    let [first, second] = &apply_result.outcomes[..] else { unreachable!() };
    assert_matches!(
        first.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(_))
    );
    let calls_config = &apply_state.config.external_calls_config;
    let share = calls_config.compute_share(apply_state.gas_limit.unwrap());
    let used = first.outcome.compute_usage.unwrap();
    assert!(used >= share);
    assert_eq!(
        refused_at_share(&second.outcome.status),
        ExternalCallChunkLimit::Compute { used, limit: share }
    );
    // The second call didn't run: after the chunk, bob's account and data are as they were
    // before it. Had it run, bob's contract would have written the payload and paid for it. Not
    // even the compute of its fees counts toward the chunk.
    let (bob_before, _) = bob_ecc_state(&tries, root_before);
    let (bob_after, value) = bob_ecc_state(&tries, root_after);
    assert_eq!(bob_after, bob_before);
    assert_eq!(value, None);
    assert_eq!(second.outcome.compute_usage, Some(0));
    assert_eq!(second.outcome.gas_burnt, Gas::ZERO);
}

/// An ECC refused for its state init counts the compute of its fees toward the share of the
/// chunk's compute, so the next ECC is refused at the share.
#[test]
fn test_apply_ecc_refused_for_state_init_counts_toward_compute_share() {
    let contracts = vec![funded_ecc_contract(&bob_account(), ecc_accepting_contract())];
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) =
        setup_ecc_contracts(contracts);
    apply_state.trie_access_tracker_state = Default::default();
    let gas_limit = apply_state.gas_limit.unwrap();
    let config = Arc::make_mut(&mut apply_state.config);
    config.external_calls_config.chunk_compute_share = tiny_share(gas_limit.as_gas());
    let missing: AccountId = "missing.near".parse().unwrap();
    let malformed_init = Some(RawStateInit(vec![2]));
    let malformed =
        EccTransaction::new_with_state_init(missing, ECC_PAYLOAD.to_vec(), malformed_init);
    let to_bob = EccTransaction::new(bob_account(), ECC_PAYLOAD.to_vec());
    let (_, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![malformed.into(), to_bob.into()],
        &epoch_info_provider,
    );

    let [first, second] = &apply_result.outcomes[..] else {
        panic!("expected two outcomes, got {:?}", apply_result.outcomes);
    };
    assert_matches!(
        first.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::ActionsValidation(_)
        ))
    );
    let share = apply_state.config.external_calls_config.compute_share(gas_limit);
    let used = first.outcome.compute_usage.unwrap();
    assert_eq!(
        refused_at_share(&second.outcome.status),
        ExternalCallChunkLimit::Compute { used, limit: share }
    );
}

/// Once the chunk's ECCs use up their share of the chunk's storage proof, a further ECC is
/// refused without running, and without reading its contract account. A run stopped by its
/// recording budget counts toward the share, and the share is passed by at most that one run.
/// A validator replaying the chunk from its proof alone doesn't need the refused call's account.
#[test]
fn test_apply_ecc_refused_past_storage_proof_share() {
    let config = RuntimeConfig::test();
    let reader: AccountId = "reader.near".parse().unwrap();
    let num_values = many_values(&config).len() as u64;
    let contracts = vec![
        funded_ecc_contract(
            &reader,
            ecc_contract(&ecc_body_on_keys("storage_read", 0, num_values)),
        ),
        funded_ecc_contract(&bob_account(), ecc_accepting_contract()),
    ];
    let data = vec![(reader.clone(), many_values(&config))];
    let callees = [reader, bob_account()];
    let EccChunkUnderShares {
        runtime,
        tries,
        mut apply_state,
        root_before: root,
        apply_result,
        epoch_info_provider,
        ..
    } = apply_eccs_under_shares(contracts, data, &callees, |apply_state| {
        let config = Arc::make_mut(&mut apply_state.config);
        let soft_limit = config.witness_config.main_storage_proof_size_soft_limit;
        config.external_calls_config.chunk_storage_proof_share = tiny_share(soft_limit);
    });

    let [first, second] = &apply_result.outcomes[..] else { unreachable!() };
    assert_eq!(
        first.outcome.status,
        ExecutionStatus::Failure(recorded_storage_exceeded(&apply_state.config))
    );
    let calls_config = &apply_state.config.external_calls_config;
    let share = calls_config.storage_proof_share(&apply_state.config.witness_config);
    let ExternalCallChunkLimit::StorageProof { used, limit } =
        refused_at_share(&second.outcome.status)
    else {
        panic!("expected the storage proof share, got {:?}", second.outcome.status);
    };
    assert_eq!(limit, share);
    assert_eq!(second.outcome.compute_usage, Some(0));
    // The run that passed the share recorded past its own budget, by at most one trie node,
    // besides the reads of the call before the run.
    let cap = calls_config.max_call_recorded_size as u64;
    assert!(used > cap, "{used} <= {cap}");
    assert!(used <= share + cap + 4096, "{used} passes the share by more than one call");

    // Bob's account wasn't read: it isn't in the proof.
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    let bob = get_account(&state, &bob_account()).unwrap().unwrap();
    let bob_hash = hash(&borsh::to_vec(&bob).unwrap());
    let proof = apply_result.proof.clone().unwrap();
    let PartialState::TrieValues(nodes) = &proof.nodes;
    assert!(nodes.iter().all(|node| hash(node) != bob_hash), "bob's account is in the proof");

    // A validator replays the chunk from the proof alone.
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    apply_state.trie_access_tracker_state = Default::default();
    let trie = Trie::from_recorded_storage(proof, root).recording_reads_new_recorder();
    let transactions: Vec<TransactionEnvelope> = callees
        .iter()
        .map(|account_id| EccTransaction::new(account_id.clone(), ECC_PAYLOAD.to_vec()).into())
        .collect();
    let replay_result = runtime
        .apply(
            trie,
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(transactions, vec![true; callees.len()]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(replay_result.outcomes, apply_result.outcomes);
    assert_eq!(replay_result.state_root, apply_result.state_root);
}

/// The read of a call's contract account counts toward the share of the storage proof, even
/// when the account is missing and the call is refused without running.
#[test]
fn test_apply_ecc_account_read_counts_toward_storage_proof_share() {
    let missing: AccountId = "missing.near".parse().unwrap();
    let contracts = vec![funded_ecc_contract(&bob_account(), ecc_accepting_contract())];
    let callees = [missing, bob_account()];
    let EccChunkUnderShares { apply_result, .. } =
        apply_eccs_under_shares(contracts, vec![], &callees, |apply_state| {
            let config = Arc::make_mut(&mut apply_state.config);
            let soft_limit = config.witness_config.main_storage_proof_size_soft_limit;
            config.external_calls_config.chunk_storage_proof_share = tiny_share(soft_limit);
        });

    let [first, second] = &apply_result.outcomes[..] else { unreachable!() };
    assert_matches!(
        first.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::ContractNotFound { .. }
        ))
    );
    let ExternalCallChunkLimit::StorageProof { used, limit } =
        refused_at_share(&second.outcome.status)
    else {
        panic!("expected the storage proof share, got {:?}", second.outcome.status);
    };
    assert!(used >= limit && used > 0, "{used} {limit}");
}

/// Without a gas limit of the chunk, as in views and tools, there is no share of the chunk's
/// compute, but the share of its storage proof still applies.
#[test]
fn test_apply_eccs_without_gas_limit() {
    let panicking: AccountId = "panicking.near".parse().unwrap();
    let contracts = || {
        vec![
            funded_ecc_contract(&panicking, ecc_contract("(call $write_payload) unreachable")),
            funded_ecc_contract(&bob_account(), ecc_accepting_contract()),
        ]
    };
    let callees = [panicking.clone(), bob_account()];

    let EccChunkUnderShares { apply_result, .. } =
        apply_eccs_under_shares(contracts(), vec![], &callees, |apply_state| {
            let gas_limit = apply_state.gas_limit.unwrap().as_gas();
            apply_state.gas_limit = None;
            let config = Arc::make_mut(&mut apply_state.config);
            config.external_calls_config.chunk_compute_share = tiny_share(gas_limit);
        });
    assert_matches!(apply_result.outcomes[1].outcome.status, ExecutionStatus::SuccessValue(_));

    let EccChunkUnderShares { apply_result, .. } =
        apply_eccs_under_shares(contracts(), vec![], &callees, |apply_state| {
            apply_state.gas_limit = None;
            let config = Arc::make_mut(&mut apply_state.config);
            let soft_limit = config.witness_config.main_storage_proof_size_soft_limit;
            config.external_calls_config.chunk_storage_proof_share = tiny_share(soft_limit);
        });
    assert_matches!(
        refused_at_share(&apply_result.outcomes[1].outcome.status),
        ExternalCallChunkLimit::StorageProof { .. }
    );
}

// TODO(ecc): test the limits on external calls end to end in test-loop once a chunk producer
// packs them within the shares.

/// A signed transaction from a contract after an accepted ECC to it, in the same chunk, starts
/// from the account the call left. If it started from the account at the start of the chunk,
/// saving it would undo the call's charge and storage usage.
#[test]
fn test_apply_ecc_then_signed_transaction_from_contract() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) =
        setup_ecc_contract(ecc_accepting_contract(), Balance::from_near(1_000), Balance::ZERO);
    let (bob_before, _) = bob_ecc_state(&tries, root);
    let transfer = SignedTransaction::send_money(
        1,
        bob_account(),
        alice_account(),
        &*signers[1],
        Balance::from_near(1),
        CryptoHash::default(),
    );
    let (root, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc_to_bob().into(), transfer.clone().into()],
        &epoch_info_provider,
    );

    let [ecc_outcome, transfer_outcome] = apply_result.outcomes.as_slice() else {
        panic!("expected two outcomes, got {:?}", apply_result.outcomes);
    };
    assert_matches!(ecc_outcome.outcome.status, ExecutionStatus::SuccessValue(_));
    assert_matches!(transfer_outcome.outcome.status, ExecutionStatus::SuccessReceiptId(_));
    let charge = ecc_outcome.outcome.tokens_burnt;
    let transfer_cost = tx_cost(&apply_state.config, &transfer.transaction, GAS_PRICE).unwrap();

    let (bob_after, _) = bob_ecc_state(&tries, root);
    let spent = charge.checked_add(transfer_cost.total_cost).unwrap();
    assert_eq!(bob_after.amount(), bob_before.amount().checked_sub(spent).unwrap());
    assert_eq!(
        bob_after.storage_usage(),
        storage_usage_after_ecc(&apply_state.config, bob_before.storage_usage())
    );
    let burnt = charge.checked_add(transfer_outcome.outcome.tokens_burnt).unwrap();
    assert_eq!(apply_result.stats.balance.tx_burnt_amount, burnt);
}

/// A refused ECC keeps the outgoing buffer pops that `forward_from_buffer` staged before it. The
/// ECC's run is refused after it started, so the refusal rolls back the run's writes, and only
/// those.
#[test]
fn test_refused_ecc_keeps_forwarded_buffer_pops() {
    let shard_layout = ShardLayout::multi_shard_custom(vec![alice_account(), bob_account()], 3);
    let local_shard = shard_layout.account_id_to_shard_id(&alice_account());
    let receiver_shard = shard_layout.account_id_to_shard_id(&bob_account());
    let shard_uid = ShardUId::new(3, local_shard);
    let signer: Arc<Signer> = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let (runtime, tries, root, mut apply_state, _) = setup_runtime_for_shard(
        vec![(alice_account(), vec![signer.clone()])],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
        shard_uid,
        &shard_layout,
    );
    apply_state.shard_id = local_shard;
    apply_state.congestion_info.insert(local_shard, Default::default());
    let epoch_info_provider = MockEpochInfoProvider::new(shard_layout);
    let buffer_len = |root| {
        let trie = tries.get_trie_for_shard(shard_uid, root);
        ShardsOutgoingReceiptBuffer::load(&trie).unwrap().buffer_len(receiver_shard)
    };

    // A congested receiver makes the delegate action's outgoing receipt wait in the buffer. The
    // same chunk deploys alice's contract, whose ECC method writes the payload and then traps.
    let max_gas = apply_state.config.congestion_control_config.max_congestion_incoming_gas;
    let receiver =
        &mut apply_state.congestion_info.get_mut(&receiver_shard).unwrap().congestion_info;
    receiver.add_delayed_receipt_gas(max_gas).unwrap();
    receiver.set_allowed_shard(receiver_shard.into());
    let code = ecc_contract("(call $write_payload) unreachable");
    let deploy = Action::DeployContract(DeployContractAction { code });
    let mut receipts = vec![create_receipt_with_actions(alice_account(), signer, vec![deploy])];
    receipts.extend(generate_delegate_actions(Balance::from_near(1), 1));
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    assert_eq!(buffer_len(root), Some(1));

    // Once the receiver is not congested, the next chunk forwards the receipt. Alice's ECC method
    // traps, so the ECC to her is refused after its run started.
    apply_state.congestion_info.insert(receiver_shard, Default::default());
    let ecc = EccTransaction::new(alice_account(), ECC_PAYLOAD.to_vec());
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![TransactionEnvelope::from(ecc)], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_matches!(
        apply_result.outcomes[0].outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            index: Some(0),
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(_)),
        }))
    );
    assert_eq!(apply_result.outgoing_receipts.len(), 1);
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    assert_eq!(buffer_len(root), Some(0));
    let state = tries.new_trie_update(shard_uid, root);
    let key = TrieKey::ContractData { account_id: alice_account(), key: ECC_KEY.to_vec() };
    assert_eq!(state.get(&key, AccessOptions::DEFAULT).unwrap(), None);
}

/// A contract whose ECC method returns `b"ecc"`.
fn ecc_method_contract() -> Vec<u8> {
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "value_return" (func $value_return (param i64 i64)))
  (memory (export "memory") 1)
  (data (i32.const 0) "ecc")
  (func (export "{ECC_METHOD_NAME}")
    (call $value_return (i64.const 3) (i64.const 0))
  )
)"#
    ))
}

/// Apply a chunk with the given receipts and transactions on top of `root`, without committing
/// it.
fn apply_chunk(
    runtime: &Runtime,
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    receipts: &[Receipt],
    transactions: Vec<SignedTransaction>,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> ApplyResult {
    let num_transactions = transactions.len();
    runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            apply_state,
            receipts,
            SignedValidPeriodTransactions::new(transactions, vec![true; num_transactions]),
            epoch_info_provider,
            Default::default(),
        )
        .unwrap()
}

/// Apply a chunk with the given receipts and transactions, commit it, and return the new state
/// root and the result.
fn apply_and_commit(
    runtime: &Runtime,
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    receipts: &[Receipt],
    transactions: Vec<SignedTransaction>,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> (CryptoHash, ApplyResult) {
    let apply_result =
        apply_chunk(runtime, tries, root, apply_state, receipts, transactions, epoch_info_provider);
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    (root, apply_result)
}

/// The only receipt in `apply_result` sent to bob.
fn receipt_to_bob(apply_result: &ApplyResult) -> &Receipt {
    let mut receipts = apply_result
        .outgoing_receipts
        .iter()
        .filter(|receipt| receipt.receiver_id() == &bob_account());
    let (Some(receipt), None) = (receipts.next(), receipts.next()) else {
        panic!("expected one receipt to bob, got {:?}", apply_result.outgoing_receipts);
    };
    receipt
}

/// The status of the outcome with the given id.
fn outcome_status(apply_result: &ApplyResult, id: &CryptoHash) -> ExecutionStatus {
    let outcome = apply_result.outcomes.iter().find(|outcome| &outcome.id == id);
    outcome.unwrap_or_else(|| panic!("no outcome for {id}")).outcome.status.clone()
}

/// The status of a receipt whose only action called the ECC method and was refused.
fn ecc_method_refused() -> ExecutionStatus {
    ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
        index: Some(0),
        kind: ActionErrorKind::ReservedMethodName { method_name: ECC_METHOD_NAME.to_string() },
    }))
}

/// A transaction from alice that calls the ECC method of bob.
fn ecc_method_tx(signer: &Signer) -> SignedTransaction {
    SignedTransaction::from_actions(
        1,
        alice_account(),
        bob_account(),
        signer,
        vec![Action::function_call(ECC_METHOD_NAME, vec![], Gas::from_teragas(30))],
        CryptoHash::default(),
    )
}

/// A receipt that calls the ECC method and was created before `ExternalContractCalls` is still
/// refused if it runs after the upgrade.
#[test]
fn test_ecc_method_receipt_from_before_upgrade_refused() {
    let feature_version = ProtocolFeature::ExternalContractCalls.protocol_version();
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version = feature_version - 1;
    let deploy = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction { code: ecc_method_contract() })],
    );
    let (root, _) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &[deploy],
        vec![],
        &epoch_info_provider,
    );

    // Before the upgrade, the transaction creates a receipt that calls the ECC method of bob.
    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &[],
        vec![ecc_method_tx(&signers[0])],
        &epoch_info_provider,
    );
    let receipt = receipt_to_bob(&apply_result);

    // Before the upgrade, the receipt runs the ECC method like any other method.
    let apply_result = apply_chunk(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(receipt),
        vec![],
        &epoch_info_provider,
    );
    assert_eq!(
        outcome_status(&apply_result, receipt.receipt_id()),
        ExecutionStatus::SuccessValue(b"ecc".to_vec())
    );

    // After the upgrade, the same receipt is refused.
    apply_state.current_protocol_version = feature_version;
    let apply_result = apply_chunk(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(receipt),
        vec![],
        &epoch_info_provider,
    );
    assert_eq!(outcome_status(&apply_result, receipt.receipt_id()), ecc_method_refused());
}

/// A function call access key that allows the ECC method doesn't let a transaction call it:
/// the transaction is accepted, and its receipt is refused.
#[test]
fn test_ecc_method_refused_with_function_call_access_key() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let shard_uid = ShardUId::single_shard();

    // Replace the full access key of alice with a function call key for the ECC method of bob.
    let mut state = tries.new_trie_update(shard_uid, root);
    let access_key = AccessKey {
        nonce: 0,
        permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
            allowance: None,
            receiver_id: bob_account().into(),
            method_names: vec![ECC_METHOD_NAME.to_string()],
        }),
    };
    set_access_key(&mut state, alice_account(), signers[0].public_key(), &access_key);
    state.commit(StateChangeCause::InitialState);
    let trie_changes = state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    let deploy = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction { code: ecc_method_contract() })],
    );
    let tx = ecc_method_tx(&signers[0]);
    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &[deploy],
        vec![tx.clone()],
        &epoch_info_provider,
    );
    assert_matches!(
        outcome_status(&apply_result, &tx.get_hash()),
        ExecutionStatus::SuccessReceiptId(_)
    );
    let receipt = receipt_to_bob(&apply_result);

    let apply_result = apply_chunk(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(receipt),
        vec![],
        &epoch_info_provider,
    );
    assert_eq!(outcome_status(&apply_result, receipt.receipt_id()), ecc_method_refused());
}

/// A contract can't call the ECC method of another contract with a promise: the promise is
/// created, and its receipt is refused.
#[test]
fn test_ecc_method_refused_in_promise() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let root = deploy_rs_contract(
        &runtime,
        &tries,
        root,
        &apply_state,
        signers[0].clone(),
        &epoch_info_provider,
    );
    let deploy = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction { code: ecc_method_contract() })],
    );
    let call_promise_args = serde_json::json!([
        {"create": {
            "account_id": bob_account(),
            "method_name": ECC_METHOD_NAME,
            "arguments": [],
            "amount": "0",
            "gas": Gas::from_teragas(30).as_gas(),
        }, "id": 0}
    ]);
    let call = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call(
            "call_promise",
            serde_json::to_vec(&call_promise_args).unwrap(),
            Gas::from_teragas(100),
        )],
    );
    let (root, apply_result) = apply_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        &[deploy, call.clone()],
        vec![],
        &epoch_info_provider,
    );
    assert_matches!(
        outcome_status(&apply_result, call.receipt_id()),
        ExecutionStatus::SuccessValue(_) | ExecutionStatus::SuccessReceiptId(_)
    );
    let receipt = receipt_to_bob(&apply_result);

    let apply_result = apply_chunk(
        &runtime,
        &tries,
        root,
        &apply_state,
        from_ref(receipt),
        vec![],
        &epoch_info_provider,
    );
    assert_eq!(outcome_status(&apply_result, receipt.receipt_id()), ecc_method_refused());
}

/// What applying a chunk of ECCs and a transfer came to.
struct AppliedChunk {
    /// The ids of the outcomes, in order.
    ids: Vec<CryptoHash>,
    statuses: Vec<ExecutionStatus>,
    transfer_hash: CryptoHash,
}

/// Applies a chunk of the given ECCs with a transfer among them, at position `transfer_at`.
fn apply_chunk_of_eccs(
    apply_state: &ApplyState,
    eccs: Vec<EccTransaction>,
    transfer_at: usize,
) -> AppliedChunk {
    let (runtime, tries, root, _, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let transfer = SignedTransaction::send_money(
        1,
        alice_account(),
        bob_account(),
        signers[0].as_ref(),
        Balance::from_near(1),
        CryptoHash::default(),
    );
    let transfer_hash = transfer.get_hash();
    let mut transactions = eccs.into_iter().map(TransactionEnvelope::from).collect_vec();
    transactions.insert(transfer_at, transfer.into());
    let num_transactions = transactions.len();

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            apply_state,
            &[],
            SignedValidPeriodTransactions::new(transactions, vec![true; num_transactions]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    AppliedChunk {
        ids: apply_result.outcomes.iter().map(|outcome| outcome.id).collect(),
        statuses: apply_result.outcomes.iter().map(|o| o.outcome.status.clone()).collect(),
        transfer_hash,
    }
}

/// An apply state for the given protocol version and its config, with the given gas limit of the
/// chunk.
fn apply_state_at(protocol_version: ProtocolVersion, gas_limit: Option<Gas>) -> ApplyState {
    let (_, _, _, mut apply_state, _, _) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version = protocol_version;
    let config_store = RuntimeConfigStore::new();
    let config = Arc::clone(config_store.get_config(protocol_version));
    set_config(&mut apply_state, config);
    apply_state.gas_limit = gas_limit;
    apply_state
}

fn test_eccs(tags: &[u8]) -> Vec<EccTransaction> {
    tags.iter().map(|tag| EccTransaction::new(bob_account(), vec![*tag])).collect()
}

fn failed_with(status: &ExecutionStatus, error: InvalidTxError) -> bool {
    *status == ExecutionStatus::Failure(TxExecutionError::InvalidTxError(error))
}

/// Before ECCs, they fail in the validation, all of them with an outcome.
#[test]
fn test_apply_eccs_before_the_feature_get_outcomes() {
    let version = ProtocolFeature::ExternalContractCalls.protocol_version() - 1;
    let apply_state = apply_state_at(version, Some(Gas::from_teragas(1000)));

    let applied = apply_chunk_of_eccs(&apply_state, test_eccs(&[1, 2, 3, 4]), 4);

    assert_eq!(applied.ids.len(), 5);
    assert_eq!(applied.ids[4], applied.transfer_hash);
    for status in &applied.statuses[..4] {
        assert!(failed_with(status, InvalidTxError::InvalidTransactionVersion), "{status:?}");
    }
}

/// What apply skips is found before anything is read from the state: a repeat of a hash, and a
/// transaction routed to another shard.
#[test]
fn test_find_skipped_transactions() {
    let signer = InMemorySigner::test_signer(&alice_account());
    let [transfer1, transfer2] = [1, 2].map(|nonce| {
        SignedTransaction::send_money(
            nonce,
            alice_account(),
            bob_account(),
            &signer,
            Balance::from_near(1),
            CryptoHash::default(),
        )
    });
    let ecc = EccTransaction::new(bob_account(), vec![1]);
    let txs = [transfer1.clone().into(), ecc.into(), transfer1.into(), transfer2.into()];

    assert_eq!(find_skipped_transactions(&txs, None), vec![false, false, true, false]);

    // Alice and bob are in different shards. In alice's shard the ECC to bob is skipped, and in
    // bob's shard the transfers alice signed are.
    let shard_layout = ShardLayout::multi_shard_custom(vec![bob_account()], 3);
    let alice_shard = shard_layout.account_id_to_shard_id(&alice_account());
    let bob_shard = shard_layout.account_id_to_shard_id(&bob_account());
    assert_eq!(
        find_skipped_transactions(&txs, Some((&shard_layout, alice_shard))),
        vec![false, true, true, false]
    );
    assert_eq!(
        find_skipped_transactions(&txs, Some((&shard_layout, bob_shard))),
        vec![true, false, true, true]
    );
}

#[test]
fn test_apply_delayed_receipts_local_tx() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let (runtime, tries, mut root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let receipt_exec_gas_fee = Gas::from_gas(1000);
    let mut free_config = RuntimeConfig::free();
    let fees = Arc::make_mut(&mut free_config.fees);
    fees.action_fees[ActionCosts::new_action_receipt].execution =
        FeeComponent::Gas(receipt_exec_gas_fee);
    set_config(&mut apply_state, Arc::new(free_config));
    // This allows us to execute 3 receipts per apply.
    apply_state.gas_limit = Some(receipt_exec_gas_fee.checked_mul(3).unwrap());

    let num_receipts = 6;
    let receipts = generate_receipts(small_transfer, num_receipts);
    let shard_uid = ShardUId::single_shard();

    let num_transactions = 9;
    let local_transactions = (0..num_transactions)
        .map(|i| {
            SignedTransaction::send_money(
                i + 1,
                alice_account(),
                alice_account(),
                &*signers[0],
                small_transfer,
                CryptoHash::default(),
            )
        })
        .collect::<Vec<_>>();

    // STEP #1. Pass 4 new local transactions + 2 receipts.
    // We can process only 3 local TX receipts TX#0, TX#1, TX#2.
    // TX#3 receipt and R#0, R#1 are delayed.
    // The new delayed queue is TX#3, R#0, R#1.
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &receipts[0..2],
            SignedValidPeriodTransactions::new(local_transactions[0..4].to_vec(), vec![true; 4]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);

    assert_eq!(
        apply_result.outcomes.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![
            local_transactions[0].get_hash(), // tx 0
            local_transactions[1].get_hash(), // tx 1
            local_transactions[2].get_hash(), // tx 2
            local_transactions[3].get_hash(), // tx 3 - the TX is processed, but the receipt is delayed
            create_receipt_id_from_transaction(
                local_transactions[0].hash(),
                apply_state.block_height,
            ), // receipt for tx 0
            create_receipt_id_from_transaction(
                local_transactions[1].hash(),
                apply_state.block_height,
            ), // receipt for tx 1
            create_receipt_id_from_transaction(
                local_transactions[2].hash(),
                apply_state.block_height,
            ), // receipt for tx 2
        ],
        "STEP #1 failed",
    );

    // STEP #2. Pass 1 new local transaction (TX#4) + 1 receipts R#2.
    // We process 1 local receipts for TX#4, then delayed TX#3 receipt and then receipt R#0.
    // R#2 is added to delayed queue.
    // The new delayed queue is R#1, R#2
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &receipts[2..3],
            SignedValidPeriodTransactions::new(local_transactions[4..5].to_vec(), vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&apply_result.trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    assert_eq!(
        apply_result.outcomes.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![
            local_transactions[4].get_hash(), // tx 4
            create_receipt_id_from_transaction(
                local_transactions[4].hash(),
                apply_state.block_height,
            ), // receipt for tx 4
            create_receipt_id_from_transaction(
                local_transactions[3].hash(),
                apply_state.block_height,
            ), // receipt for tx 3
            *receipts[0].receipt_id(),        // receipt #0
        ],
        "STEP #2 failed",
    );

    // STEP #3. Pass 4 new local transaction (TX#5, TX#6, TX#7, TX#8) and 1 new receipt R#3.
    // We process 3 local receipts for TX#5, TX#6, TX#7.
    // TX#8 and R#3 are added to delayed queue.
    // The new delayed queue is R#1, R#2, TX#8, R#3
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &receipts[3..4],
            SignedValidPeriodTransactions::new(local_transactions[5..9].to_vec(), vec![true; 4]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&apply_result.trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    assert_eq!(
        apply_result.outcomes.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![
            local_transactions[5].get_hash(), // tx 5
            local_transactions[6].get_hash(), // tx 6
            local_transactions[7].get_hash(), // tx 7
            local_transactions[8].get_hash(), // tx 8
            create_receipt_id_from_transaction(
                local_transactions[5].hash(),
                apply_state.block_height,
            ), // receipt for tx 5
            create_receipt_id_from_transaction(
                local_transactions[6].hash(),
                apply_state.block_height,
            ), // receipt for tx 6
            create_receipt_id_from_transaction(
                local_transactions[7].hash(),
                apply_state.block_height,
            ), // receipt for tx 7
        ],
        "STEP #3 failed",
    );

    // STEP #4. Pass no new TXs and 1 receipt R#4.
    // We process R#1, R#2, TX#8.
    // R#4 is added to delayed queue.
    // The new delayed queue is R#3, R#4
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &receipts[4..5],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&apply_result.trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    assert_eq!(
        apply_result.outcomes.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![
            *receipts[1].receipt_id(), // receipt #1
            *receipts[2].receipt_id(), // receipt #2
            create_receipt_id_from_transaction(
                local_transactions[8].hash(),
                apply_state.block_height,
            ), // receipt for tx 8
        ],
        "STEP #4 failed",
    );

    // STEP #5. Pass no new TXs and 1 receipt R#5.
    // We process R#3, R#4, R#5.
    // The new delayed queue is empty.
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &receipts[5..6],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(
        apply_result.outcomes.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![
            *receipts[3].receipt_id(), // receipt #3
            *receipts[4].receipt_id(), // receipt #4
            *receipts[5].receipt_id(), // receipt #5
        ],
        "STEP #5 failed",
    );
}

// The runtime caps gas_burn_price at the receipt's gas_price (no deficit ever) and refunds
// price_surplus through a refund receipt (instead of adding it to tx_burnt).
#[test]
fn test_apply_deficit_gas_for_transfer() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let n = 1;
    let mut receipts = generate_receipts(small_transfer, n);
    if let ReceiptEnum::Action(action_receipt) = receipts.get_mut(0).unwrap().receipt_mut() {
        action_receipt.gas_price = GAS_PRICE.checked_div(10).unwrap();
    }

    let result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    // gas_burn_price is capped at the receipt's (lower) gas_price, so the receipt is burnt
    // at exactly what the user paid and no deficit accumulates.
    assert_eq!(result.stats.balance.gas_deficit_amount, Balance::ZERO);
}

/// Apply a transfer receipt that was purchased at a higher gas price than
/// current, then check that we burn the correct amount.
#[test]
fn test_apply_surplus_gas_for_transfer() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let small_transfer = Balance::from_near(10_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );
    let gas_price = GAS_PRICE.checked_mul(10).unwrap();

    let n = 1;
    let mut receipts = generate_receipts(small_transfer, n);
    if let ReceiptEnum::Action(action_receipt) = receipts.get_mut(0).unwrap().receipt_mut() {
        action_receipt.gas_price = gas_price;
    }

    let result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let fees = &apply_state.config.fees;
    let exec_gas = fees
        .fee(ActionCosts::new_action_receipt)
        .exec_fee()
        .checked_add(fees.fee(ActionCosts::transfer).exec_fee())
        .unwrap()
        .gas;

    assert!(result.stats.balance.gas_deficit_amount.is_zero());
    // price_surplus is refunded to the signer (1 refund receipt) and only the burn-price
    // portion (= apply_state.gas_price * exec_gas) is added to tx_burnt_amount.
    let expected_burnt_amount =
        apply_state.gas_price.checked_mul(u128::from(exec_gas.as_gas())).unwrap();
    assert_eq!(result.stats.balance.tx_burnt_amount, expected_burnt_amount);
    assert_eq!(result.outgoing_receipts.len(), 1);
}

#[test]
fn test_apply_deficit_gas_for_function_call_covered() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let gas = 2 * 10u64.pow(14);
    let gas_price = GAS_PRICE.checked_div(10).unwrap();
    let actions = vec![Action::function_call("hello", b"world", Gas::from_gas(gas))];

    let prepaid_exec_gas = apply_state
        .config
        .fees
        .fee(ActionCosts::new_action_receipt)
        .exec_fee()
        .checked_add(
            total_prepaid_exec_fees(&apply_state.config, &actions, &alice_account()).unwrap(),
        )
        .unwrap()
        .gas;
    let contract_loading_gas = if apply_state.config.wasm_config.fix_contract_loading_cost {
        apply_state.config.wasm_config.ext_costs.gas_cost(ExtCosts::contract_loading_base)
    } else {
        Gas::ZERO
    };
    let expected_gas_burnt = prepaid_exec_gas.checked_add(contract_loading_gas).unwrap();
    let receipts = vec![Receipt::V0(ReceiptV0 {
        predecessor_id: bob_account(),
        receiver_id: alice_account(),
        receipt_id: CryptoHash::default(),
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: bob_account(),
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions,
        }),
    })];
    let total_receipt_cost = gas_price
        .checked_mul(u128::from(Gas::from_gas(gas).checked_add(prepaid_exec_gas).unwrap().as_gas()))
        .unwrap();
    let expected_gas_burnt_amount =
        gas_price.checked_mul(u128::from(expected_gas_burnt.as_gas())).unwrap();
    // With gas refund penalties enabled, we should see a reduced refund value
    let unspent_gas: Gas = Gas::from_gas(
        (total_receipt_cost.checked_sub(expected_gas_burnt_amount).unwrap().as_yoctonear()
            / gas_price.as_yoctonear())
        .try_into()
        .unwrap(),
    );
    let refund_penalty = apply_state.config.fees.gas_penalty_for_gas_refund(unspent_gas);
    let expected_refund = total_receipt_cost
        .checked_sub(expected_gas_burnt_amount)
        .unwrap()
        .checked_sub(gas_price.checked_mul(u128::from(refund_penalty.as_gas())).unwrap())
        .unwrap();

    let result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    // gas_burn_price is capped at the receipt's gas_price, no deficit can accumulate.
    assert_eq!(result.stats.balance.gas_deficit_amount, Balance::ZERO);
    // The refund is less than the received amount.
    match result.outgoing_receipts[0].receipt() {
        ReceiptEnum::Action(ActionReceipt { actions, .. })
        | ReceiptEnum::ActionV3(ActionReceiptV3 { actions, .. }) => {
            assert!(
                matches!(actions[0], Action::Transfer(TransferAction { deposit }) if deposit == expected_refund)
            );
        }
        _ => unreachable!(),
    };
}

#[test]
fn test_apply_deficit_gas_for_function_call_partial() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let gas = 1_000_000;
    let gas_price = GAS_PRICE.checked_div(10).unwrap();
    let actions = vec![Action::function_call("hello", b"world", Gas::from_gas(gas))];

    let expected_gas_burnt = apply_state
        .config
        .fees
        .fee(ActionCosts::new_action_receipt)
        .exec_fee()
        .checked_add(
            total_prepaid_exec_fees(&apply_state.config, &actions, &alice_account()).unwrap(),
        )
        .unwrap()
        .gas;
    let receipts = vec![Receipt::V0(ReceiptV0 {
        predecessor_id: bob_account(),
        receiver_id: alice_account(),
        receipt_id: CryptoHash::default(),
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: bob_account(),
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions,
        }),
    })];
    let total_receipt_cost = gas_price
        .checked_mul(u128::from(
            Gas::from_gas(gas).checked_add(expected_gas_burnt).unwrap().as_gas(),
        ))
        .unwrap();
    // gas_burn_price is capped at the receipt's gas_price, no deficit can accumulate.
    let expected_deficit = Balance::ZERO;

    let result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(result.stats.balance.gas_deficit_amount, expected_deficit);
    // The deficit does not affect refunds, hence we should expect a
    // normal refund of the unspent gas. However, this is small enough to
    // cancel out, so we add the refund cost to tx_burnt and expect no
    // refund. With fixed contract loading costs, the call instead exhausts its
    // attached gas, and the receiver gets its share of that gas as a reward.
    assert_eq!(result.outgoing_receipts.len(), 0);
    let function_call_gas_burnt = if apply_state.config.wasm_config.fix_contract_loading_cost {
        Gas::from_gas(gas)
            .min(apply_state.config.wasm_config.ext_costs.gas_cost(ExtCosts::contract_loading_base))
    } else {
        Gas::ZERO
    };
    let receiver_gas_reward = function_call_gas_burnt
        .checked_mul(*apply_state.config.fees.burnt_gas_reward.numer() as u64)
        .unwrap()
        .checked_div(*apply_state.config.fees.burnt_gas_reward.denom() as u64)
        .unwrap();
    let receiver_reward = gas_price.checked_mul(u128::from(receiver_gas_reward.as_gas())).unwrap();
    let expected_tx_burnt = total_receipt_cost.checked_sub(receiver_reward).unwrap();
    assert_eq!(result.stats.balance.tx_burnt_amount, expected_tx_burnt);
}

#[test]
fn test_apply_surplus_gas_for_function_call() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let gas = 2 * 10u64.pow(14);
    let gas_price = GAS_PRICE.checked_mul(10).unwrap();
    let actions = vec![Action::function_call("hello", b"world", Gas::from_gas(gas))];

    let prepaid_exec_gas = apply_state
        .config
        .fees
        .fee(ActionCosts::new_action_receipt)
        .exec_fee()
        .checked_add(
            total_prepaid_exec_fees(&apply_state.config, &actions, &alice_account()).unwrap(),
        )
        .unwrap()
        .gas;
    let contract_loading_gas = if apply_state.config.wasm_config.fix_contract_loading_cost {
        apply_state.config.wasm_config.ext_costs.gas_cost(ExtCosts::contract_loading_base)
    } else {
        Gas::ZERO
    };
    let expected_gas_burnt = prepaid_exec_gas.checked_add(contract_loading_gas).unwrap();
    let receipts = vec![Receipt::V0(ReceiptV0 {
        predecessor_id: bob_account(),
        receiver_id: alice_account(),
        receipt_id: CryptoHash::default(),
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: bob_account(),
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions,
        }),
    })];
    let total_receipt_cost = gas_price
        .checked_mul(u128::from(Gas::from_gas(gas).checked_add(prepaid_exec_gas).unwrap().as_gas()))
        .unwrap();
    let expected_gas_burnt_amount =
        gas_price.checked_mul(u128::from(expected_gas_burnt.as_gas())).unwrap();

    // With gas refund penalties enabled, we should see a reduced refund value
    let unspent_gas = Gas::from_gas(
        (total_receipt_cost.checked_sub(expected_gas_burnt_amount).unwrap().as_yoctonear()
            / gas_price.as_yoctonear())
        .try_into()
        .unwrap(),
    );
    let refund_penalty = apply_state.config.fees.gas_penalty_for_gas_refund(unspent_gas);
    // The unspent gas is refunded at the price it was purchased at (the receipt's `gas_price`).
    let unspent_refund = total_receipt_cost.checked_sub(expected_gas_burnt_amount).unwrap();
    // The refund penalty is charged at the burn price (`apply_state.gas_price`), not the
    // receipt's (higher) purchase price. Additionally, the price surplus on the burnt gas
    // (= (purchase_price - burn_price) * gas_burnt) is refunded instead of being burnt.
    let penalty = apply_state.gas_price.checked_mul(u128::from(refund_penalty.as_gas())).unwrap();
    let price_surplus = gas_price
        .checked_sub(apply_state.gas_price)
        .unwrap()
        .checked_mul(u128::from(expected_gas_burnt.as_gas()))
        .unwrap();
    let expected_refund =
        unspent_refund.checked_sub(penalty).unwrap().checked_add(price_surplus).unwrap();

    let result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(result.stats.balance.gas_deficit_amount, Balance::ZERO, "expected surplus");
    // The refund is less than the received amount.
    match result.outgoing_receipts[0].receipt() {
        ReceiptEnum::Action(ActionReceipt { actions, .. })
        | ReceiptEnum::ActionV3(ActionReceiptV3 { actions, .. }) => match &actions[0] {
            Action::Transfer(TransferAction { deposit }) => assert_eq!(*deposit, expected_refund),
            other => panic!("Expected transfer action, got {:?}", other),
        },
        _ => unreachable!(),
    };
}

#[test]
fn test_delete_key_add_key() {
    let initial_locked = Balance::from_near(500_000);
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        initial_locked,
        Gas::from_teragas(1000),
    );

    let state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    let initial_account_state = get_account(&state_update, &alice_account()).unwrap().unwrap();

    let actions = vec![
        Action::DeleteKey(Box::new(DeleteKeyAction { public_key: signers[0].public_key() })),
        Action::AddKey(Box::new(AddKeyAction {
            public_key: signers[0].public_key(),
            access_key: AccessKey::full_access(),
        })),
    ];

    let receipts = vec![create_receipt_with_actions(alice_account(), signers[0].clone(), actions)];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    let final_account_state = get_account(&state_update, &alice_account()).unwrap().unwrap();

    assert_eq!(initial_account_state.storage_usage(), final_account_state.storage_usage());
}

#[test]
fn test_delete_key_underflow() {
    let initial_locked = Balance::from_near(500_000);
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        initial_locked,
        Gas::from_teragas(1000),
    );

    let mut state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    let mut initial_account_state = get_account(&state_update, &alice_account()).unwrap().unwrap();
    initial_account_state.set_storage_usage(10);
    set_account(&mut state_update, alice_account(), &initial_account_state);
    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let actions =
        vec![Action::DeleteKey(Box::new(DeleteKeyAction { public_key: signers[0].public_key() }))];

    let receipts = vec![create_receipt_with_actions(alice_account(), signers[0].clone(), actions)];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    let final_account_state = get_account(&state_update, &alice_account()).unwrap().unwrap();

    assert_eq!(final_account_state.storage_usage(), 0);
}

#[test]
#[cfg(target_arch = "x86_64")]
fn test_contract_precompilation() {
    use super::create_receipt_with_actions;

    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let wasm_code = near_test_contracts::rs_contract().to_vec();
    let actions = vec![Action::DeployContract(DeployContractAction { code: wasm_code.clone() })];

    let receipts = vec![create_receipt_with_actions(alice_account(), signers[0].clone(), actions)];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let contract_code = near_vm_runner::ContractCode::new(wasm_code, None);
    let cached = near_vm_runner::contract_cached(
        Arc::clone(&apply_state.config.wasm_config),
        apply_state.cache.as_deref().unwrap(),
        *contract_code.hash(),
    );
    assert_matches!(cached, Ok(true), "compiled contract should be cached");
}

#[test]
fn test_compute_usage_limit() {
    let (runtime, tries, mut root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let shard_uid = ShardUId::single_shard();

    let sha256_cost = set_sha256_cost(&mut apply_state, 1_000_000u64, 10_000_000_000_000u64);
    // This allows us to execute 1 receipt with a function call per apply.
    apply_state.gas_limit = Some(Gas::from_gas(sha256_cost.compute));

    let deploy_contract_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
    );

    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", sha256_cost.gas)],
    );

    let second_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"second", sha256_cost.gas)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[
                deploy_contract_receipt.clone(),
                first_call_receipt.clone(),
                second_call_receipt.clone(),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);

    // Only first two receipts should fit into the chunk due to the compute usage limit.
    assert_eq!(apply_result.delayed_receipts_count, 1);
    assert_matches!(&apply_result.outcomes[..], [first, second] => {
        assert_eq!(first.id, *deploy_contract_receipt.receipt_id());
        assert_matches!(first.outcome.status, ExecutionStatus::SuccessValue(_));

        assert_eq!(second.id, *first_call_receipt.receipt_id());
        assert_eq!(second.outcome.compute_usage.unwrap(), sha256_cost.compute);
        assert_matches!(second.outcome.status, ExecutionStatus::SuccessValue(_));
    });

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_matches!(&apply_result.outcomes[..], [ExecutionOutcomeWithId { id, outcome }] => {
        assert_eq!(id, second_call_receipt.receipt_id());
        assert_eq!(outcome.compute_usage.unwrap(), sha256_cost.compute);
        assert_matches!(outcome.status, ExecutionStatus::SuccessValue(_));
    });
}

#[test]
fn test_compute_usage_limit_with_failed_receipt() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let deploy_contract_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
    );

    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[deploy_contract_receipt.clone(), first_call_receipt.clone()],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_matches!(&apply_result.outcomes[..], [first, second] => {
        assert_eq!(first.id, *deploy_contract_receipt.receipt_id());
        assert_matches!(first.outcome.status, ExecutionStatus::SuccessValue(_));

        assert_eq!(second.id, *first_call_receipt.receipt_id());
        assert_matches!(second.outcome.status, ExecutionStatus::Failure(_));
    });
}

#[test]
fn test_main_storage_proof_size_soft_limit() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let create_acc_fn = |account_id: AccountId, signer: Arc<Signer>| {
        create_receipt_with_actions(
            account_id,
            signer,
            vec![Action::DeployContract(DeployContractAction {
                code: contract_code.code().to_vec(),
            })],
        )
    };

    let trie = tries
        .get_trie_for_shard(ShardUId::single_shard(), root)
        .recording_reads_with_proof_size_limit(
            apply_state.config.witness_config.main_storage_proof_size_soft_limit,
        );
    let apply_result = runtime
        .apply(
            trie,
            &None,
            &apply_state,
            &[
                create_acc_fn(alice_account(), signers[0].clone()),
                create_acc_fn(bob_account(), signers[1].clone()),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    // Change main_storage_proof_size_soft_limit to the storage size in order to let
    // the first receipt go through but not the second one.
    let mut runtime_config = RuntimeConfig::free();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = 330;
    set_config(&mut apply_state, Arc::new(runtime_config));

    let function_call_fn = |account_id: AccountId, signer: Arc<Signer>| {
        create_receipt_with_actions(
            account_id,
            signer,
            vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
        )
    };

    let trie = tries
        .get_trie_for_shard(ShardUId::single_shard(), root)
        .recording_reads_with_proof_size_limit(
            apply_state.config.witness_config.main_storage_proof_size_soft_limit,
        );

    // The function call to bob_account should hit the main_storage_proof_size_soft_limit
    let apply_result = runtime
        .apply(
            trie,
            &None,
            &apply_state,
            &[
                function_call_fn(alice_account(), signers[0].clone()),
                function_call_fn(bob_account(), signers[1].clone()),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    // We expect function_call_fn(bob_account()) to be in delayed receipts
    assert_eq!(apply_result.delayed_receipts_count, 1);

    // Since contracts are excluded from the partial state, we will get missing trie error below.
    let partial_storage = apply_result.proof.unwrap();
    let storage = Trie::from_recorded_storage(partial_storage, root);
    let code_key = TrieKey::ContractCode { account_id: alice_account() };
    assert_matches!(
        storage.get(&code_key.to_vec(), AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash: _
        }))
    );
    let code_key = TrieKey::ContractCode { account_id: bob_account() };
    assert_matches!(
        storage.get(&code_key.to_vec(), AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash: _
        }))
    );
}

/// Test ProtocolFeature::EnforcePerReceiptStorageProofLimit. A receipt should record at most 4MB of
/// storage proof, no matter how many actions it has.
#[test]
fn test_per_receipt_storage_proof_size_limit() {
    // Number of distinct 1MB values written and then read, one per action.
    const NUM_VALUES: u8 = 5;

    const ACTION_GAS: Gas = Gas::from_teragas(800 / NUM_VALUES as u64);

    assert!(ProtocolFeature::EnforcePerReceiptStorageProofLimit.enabled(PROTOCOL_VERSION));
    let feature_version = ProtocolFeature::EnforcePerReceiptStorageProofLimit.protocol_version();

    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1_000),
    );

    let account = alice_account();
    let signer = signers[0].clone();

    // Setup: deploy the contract and write NUM_VALUES 1MB values under keys 0..NUM_VALUES.
    let deploy_receipt = create_receipt_with_actions(
        account.clone(),
        signer.clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
    );
    let write_receipt = create_receipt_with_actions(
        account.clone(),
        signer.clone(),
        (0..NUM_VALUES)
            .map(|key| Action::function_call("write_one_megabyte", vec![key], ACTION_GAS))
            .collect(),
    );
    let write_receipt_id = *write_receipt.receipt_id();

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[deploy_receipt, write_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(apply_result.delayed_receipts_count, 0);
    let write_status = apply_result
        .outcomes
        .iter()
        .find(|o| o.id == write_receipt_id)
        .expect("write receipt outcome should be present")
        .outcome
        .status
        .clone();
    assert_matches!(write_status, ExecutionStatus::SuccessValue(_));

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    // A single receipt whose actions each read a distinct 1MB value.
    let read_receipt = create_receipt_with_actions(
        account,
        signer,
        (0..NUM_VALUES)
            .map(|key| Action::function_call("read_n_megabytes", vec![key, key + 1], ACTION_GAS))
            .collect(),
    );
    let read_receipt_id = *read_receipt.receipt_id();

    // Apply `read_receipt` at the given protocol version and return the result.
    let mut apply_read_receipt = |protocol_version: ProtocolVersion| {
        apply_state.current_protocol_version = protocol_version;

        let apply_result = runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_new_recorder(),
                &None,
                &apply_state,
                std::slice::from_ref(&read_receipt),
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        apply_result
            .outcomes
            .into_iter()
            .find(|o| o.id == read_receipt_id)
            .expect("read receipt outcome should be present")
            .outcome
            .status
    };

    // Before the fix (per-action limit): every action reads only ~1 MB, which is
    // below the 4 MB limit, so the whole receipt succeeds even though it reads
    // ~5 MB of state in total.
    let status_before = apply_read_receipt(feature_version - 1);
    assert_matches!(status_before, ExecutionStatus::SuccessValue(_));

    // After the fix (per-receipt limit): the cumulative read crosses 4MB, so the receipt fails with
    // RecordedStorageExceeded.
    let status_after = apply_read_receipt(PROTOCOL_VERSION);
    let action_error = assert_matches!(
        status_after,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ae)) => ae
    );
    let error_message = assert_matches!(
        action_error.kind,
        ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(msg)) => msg
    );
    assert!(error_message.contains("storage proof"), "unexpected error message: {error_message}");
}

#[test]
fn test_add_keys_after_large_read_exceed_receipt_storage_proof_limit() {
    const NUM_VALUES: u8 = 4;
    // Part of the limit the values leave free. The read's trie nodes fit in it; the
    // `AddKey` actions that follow do not.
    const RESERVED_UNDER_LIMIT: usize = 1_000;
    // Keys `alice` already holds, enough to fill one branch of the access key subtree. An
    // `AddKey` records the subtree nodes its lookup walks that no earlier one did.
    const NUM_EXISTING_KEYS: usize = 16;
    const NUM_ADDED_KEYS: usize = 6;
    const ACTION_GAS: Gas = Gas::from_teragas(100);

    assert!(ProtocolFeature::EnforceStorageProofLimitForAllActions.enabled(PROTOCOL_VERSION));
    let feature_version = ProtocolFeature::EnforceStorageProofLimitForAllActions.protocol_version();

    let shard_uid = ShardUId::single_shard();
    let existing_signers = (0..NUM_EXISTING_KEYS)
        .map(|i| {
            Arc::new(InMemorySigner::from_seed(
                alice_account(),
                KeyType::ED25519,
                &format!("existing{i}"),
            ))
        })
        .collect();
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) =
        setup_runtime_with_keys(
            vec![(alice_account(), existing_signers)],
            Balance::from_near(1_000_000),
            Balance::ZERO,
            Gas::from_teragas(1_000),
        );
    let account = alice_account();
    let signer = signers[0].clone();
    let limit = apply_state.config.wasm_config.limit_config.per_receipt_storage_proof_size_limit;
    let value_size = (limit - RESERVED_UNDER_LIMIT) / NUM_VALUES as usize;

    let apply_receipt = |apply_state: &ApplyState, root: CryptoHash, receipt: &Receipt| {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root).recording_reads_new_recorder(),
                &None,
                apply_state,
                std::slice::from_ref(receipt),
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        let status = apply_result
            .outcomes
            .iter()
            .find(|outcome| outcome.id == *receipt.receipt_id())
            .expect("receipt outcome should be present")
            .outcome
            .status
            .clone();
        (apply_result, status)
    };

    // Setup: deploy the contract, then write the values the receipt reads back.
    let setup_receipt = create_receipt_with_actions(
        account.clone(),
        signer.clone(),
        std::iter::once(Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        }))
        .chain((0..NUM_VALUES).map(|key| {
            let mut args = vec![key];
            args.extend_from_slice(&(value_size as u32).to_le_bytes());
            Action::function_call("write_value_of_size", args, ACTION_GAS)
        }))
        .collect(),
    );
    let (apply_result, setup_status) = apply_receipt(&apply_state, root, &setup_receipt);
    assert_matches!(setup_status, ExecutionStatus::SuccessValue(_));
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);

    let read_action =
        Action::function_call("read_values_in_key_range", vec![0, NUM_VALUES], ACTION_GAS);
    let added_keys: Vec<PublicKey> = (0..NUM_ADDED_KEYS)
        .map(|i| {
            InMemorySigner::from_seed(account.clone(), KeyType::ED25519, &format!("added{i}"))
                .public_key()
        })
        .collect();
    let read_receipt =
        create_receipt_with_actions(account.clone(), signer.clone(), vec![read_action.clone()]);
    let read_and_add_keys_receipt = create_receipt_with_actions(
        account.clone(),
        signer,
        std::iter::once(read_action)
            .chain(added_keys.iter().map(|public_key| {
                Action::AddKey(Box::new(AddKeyAction {
                    public_key: public_key.clone(),
                    access_key: AccessKey::full_access(),
                }))
            }))
            .collect(),
    );

    // The read fills the receipt's allowance and still fits, so a real receipt could do it.
    let (_, read_status) = apply_receipt(&apply_state, root, &read_receipt);
    assert_matches!(read_status, ExecutionStatus::SuccessValue(_));

    // Before the feature version only the `FunctionCall` is bounded, so the keys
    // record past the limit unchecked.
    apply_state.current_protocol_version = feature_version - 1;
    let (_, status_before) = apply_receipt(&apply_state, root, &read_and_add_keys_receipt);
    assert_matches!(status_before, ExecutionStatus::SuccessValue(_));

    apply_state.current_protocol_version = PROTOCOL_VERSION;
    let (apply_result, status_after) =
        apply_receipt(&apply_state, root, &read_and_add_keys_receipt);
    let action_error = assert_matches!(
        status_after,
        ExecutionStatus::Failure(TxExecutionError::ActionError(action_error)) => action_error
    );
    assert_eq!(
        action_error.kind,
        ActionErrorKind::ReceiptStorageProofSizeExceeded { limit: limit as u64 }
    );
    let failed_index = action_error.index.unwrap();
    assert!(failed_index > 0, "receipt should fail on an `AddKey`, not on the read");

    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);
    for public_key in &added_keys {
        assert_eq!(get_access_key(&state, &account, public_key).unwrap(), None);
    }
}

enum ContractLoadingFailure {
    Base,
    Bytes,
}

struct ContractLoadingFailureResult {
    apply_result: ApplyResult,
    state_root: CryptoHash,
    code_key: TrieKey,
    code_len: u32,
}

/// Deploy a contract and record the state accesses made by a call that cannot
/// afford either the loading base or the complete per-byte loading charge.
fn apply_contract_loading_failure(failure: ContractLoadingFailure) -> ContractLoadingFailureResult {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let protocol_version = ProtocolFeature::FixContractLoadingCost.protocol_version();
    apply_state.current_protocol_version = protocol_version;
    let config_store = RuntimeConfigStore::new();
    let config = Arc::clone(config_store.get_config(protocol_version));
    set_config(&mut apply_state, config);
    assert!(apply_state.config.wasm_config.fix_contract_loading_cost);

    let contract_code = ContractCode::new(near_test_contracts::sized_contract(4096), None);
    let code_len = contract_code.code().len();
    let code_key = TrieKey::ContractCode { account_id: alice_account() };
    let mut state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    let mut account = get_account(&state_update, &alice_account()).unwrap().unwrap();
    account.set_contract(AccountContract::Local(*contract_code.hash())).unwrap();
    set_account(&mut state_update, alice_account(), &account);
    state_update.set(code_key.clone(), contract_code.code().to_vec());
    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let state_root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let costs = &apply_state.config.wasm_config.ext_costs;
    let loading_base = costs.gas_cost(ExtCosts::contract_loading_base);
    let loading_bytes =
        costs.gas_cost(ExtCosts::contract_loading_bytes).checked_mul(code_len as u64).unwrap();
    let gas = match failure {
        ContractLoadingFailure::Base => loading_base.checked_sub(Gas::from_gas(1)).unwrap(),
        ContractLoadingFailure::Bytes => {
            loading_base.checked_add(loading_bytes).unwrap().checked_sub(Gas::from_gas(1)).unwrap()
        }
    };
    let call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("main", Vec::new(), gas)],
    );
    let call_id = *call_receipt.receipt_id();
    let receipts = [call_receipt];
    let apply_result = runtime
        .apply(
            tries
                .get_trie_for_shard(ShardUId::single_shard(), state_root)
                .recording_reads_new_recorder(),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let assert_out_of_gas_without_contract_access = |result: &ApplyResult| {
        let call_outcome = result
            .outcomes
            .iter()
            .find(|outcome| outcome.id == call_id)
            .expect("function call outcome missing");
        assert_matches!(
            &call_outcome.outcome.status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
                kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(message)),
                ..
            })) if message == "Exceeded the prepaid gas."
        );
        assert!(result.contract_updates.contract_accesses.is_empty());
    };
    assert_out_of_gas_without_contract_access(&apply_result);

    // Replay from only the recorded values. This succeeds only if the abort path does not read
    // anything beyond what the producer recorded, in particular contract metadata/body.
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    let replay_result = runtime
        .apply(
            Trie::from_recorded_storage(apply_result.proof.clone().unwrap(), state_root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_out_of_gas_without_contract_access(&replay_result);

    ContractLoadingFailureResult {
        apply_result,
        state_root,
        code_key,
        code_len: code_len.try_into().unwrap(),
    }
}

#[test]
fn test_contract_loading_base_failure_skips_contract_metadata() {
    let result = apply_contract_loading_failure(ContractLoadingFailure::Base);
    let partial_storage = result.apply_result.proof.unwrap();
    let state_update =
        TrieUpdate::new(Trie::from_recorded_storage(partial_storage, result.state_root));

    assert!(matches!(
        state_update.get_ref(
            &result.code_key,
            KeyLookupMode::MemOrFlatOrTrie,
            AccessOptions::DEFAULT,
        ),
        Err(StorageError::MissingTrieValue(_))
    ));
}

#[test]
fn test_contract_loading_byte_failure_reads_metadata_but_not_code() {
    let result = apply_contract_loading_failure(ContractLoadingFailure::Bytes);
    let partial_storage = result.apply_result.proof.unwrap();
    let state_update =
        TrieUpdate::new(Trie::from_recorded_storage(partial_storage, result.state_root));

    let value_ref = state_update
        .get_ref(&result.code_key, KeyLookupMode::MemOrFlatOrTrie, AccessOptions::DEFAULT)
        .unwrap()
        .expect("contract metadata should be present");
    assert_eq!(value_ref.len(), result.code_len);
    let value_hash = value_ref.value_hash();
    assert_matches!(
        state_update.get(&result.code_key, AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash,
        })) if hash == value_hash
    );
}

fn setup_gas_key_test_with_distinct_nonces(num_nonces: NonceIndex) -> GasKeyTestSetup {
    // Distinct values keep the nonce leaves from sharing one hash in the recorded proof.
    const FIRST_DISTINCT_NONCE: Nonce = 1_000_000;
    let mut setup = setup_gas_key_test(
        alice_account(),
        vec![alice_account()],
        Balance::from_near(1_000_000),
        num_nonces,
        Balance::ZERO,
    );
    let gas_key_pk = setup.gas_key_signer.public_key();
    let mut state_update = setup.tries.new_trie_update(setup.shard_uid, setup.root);
    for index in 0..num_nonces {
        let nonce = FIRST_DISTINCT_NONCE + index as Nonce;
        set_gas_key_nonce(&mut state_update, alice_account(), gas_key_pk.clone(), index, nonce);
    }
    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = setup.tries.store_update();
    setup.root = setup.tries.apply_all(&trie_changes, setup.shard_uid, &mut store_update);
    store_update.commit();
    setup
}

#[test]
fn test_delete_gas_key_nonces_exceed_receipt_storage_proof_limit() {
    // Far below the recorded size of the nonce paths, far above what the limit sees without reads.
    const PER_RECEIPT_STORAGE_PROOF_SIZE_LIMIT: usize = 10_000;

    let feature_version = ProtocolFeature::ReadGasKeyNoncesBeforeRemoval.protocol_version();
    let GasKeyTestSetup {
        runtime,
        tries,
        root,
        mut apply_state,
        epoch_info_provider,
        gas_key_signer,
        shard_uid,
    } = setup_gas_key_test_with_distinct_nonces(AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY);
    let gas_key_pk = gas_key_signer.public_key();
    let mut runtime_config = RuntimeConfig::test();
    Arc::make_mut(&mut runtime_config.wasm_config)
        .limit_config
        .per_receipt_storage_proof_size_limit = PER_RECEIPT_STORAGE_PROOF_SIZE_LIMIT;
    apply_state.config = Arc::new(runtime_config);

    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let delete_key_receipt = create_receipt_with_actions(
        alice_account(),
        alice_signer,
        vec![Action::DeleteKey(Box::new(DeleteKeyAction { public_key: gas_key_pk.clone() }))],
    );
    let apply_receipt = |apply_state: &ApplyState| {
        runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root).recording_reads_new_recorder(),
                &None,
                apply_state,
                from_ref(&delete_key_receipt),
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };

    apply_state.current_protocol_version = feature_version - 1;
    let apply_result_before = apply_receipt(&apply_state);
    assert_matches!(
        apply_result_before.outcomes[0].outcome.status,
        ExecutionStatus::SuccessValue(_)
    );
    let PartialState::TrieValues(recorded_values) = apply_result_before.proof.unwrap().nodes;
    let recorded_storage_proof_size: usize = recorded_values.iter().map(|value| value.len()).sum();
    assert!(recorded_storage_proof_size > PER_RECEIPT_STORAGE_PROOF_SIZE_LIMIT);

    apply_state.current_protocol_version = feature_version;
    let apply_result_after = apply_receipt(&apply_state);
    let delete_key_action_index = 0;
    assert_eq!(
        apply_result_after.outcomes[0].outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            index: Some(delete_key_action_index),
            kind: ActionErrorKind::ReceiptStorageProofSizeExceeded {
                limit: PER_RECEIPT_STORAGE_PROOF_SIZE_LIMIT as u64,
            },
        }))
    );
    let root = commit_apply_result(&apply_result_after, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);
    assert!(get_access_key(&state, &alice_account(), &gas_key_pk).unwrap().is_some());
}

/// Deploys a contract, records a witness for a call to it (which excludes the
/// contract body), then applies that call over the recorded storage.
fn apply_call_to_contract_missing_from_witness(
    apply_reason: ApplyChunkReason,
) -> Result<ApplyResult, RuntimeError> {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() })],
    );
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[deploy_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("log_something", Vec::new(), Gas::from_teragas(300))],
    );
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            std::slice::from_ref(&call_receipt),
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(*contract_code.hash())])
    );
    let partial_storage = apply_result.proof.unwrap();

    // A validator with an empty compiled-contract cache has no source for the
    // body other than the witness, which excludes it.
    apply_state.cache = Some(Box::new(FilesystemContractRuntimeCache::test().unwrap()));
    apply_state.apply_reason = apply_reason;
    runtime.apply(
        Trie::from_recorded_storage(partial_storage, root),
        &None,
        &apply_state,
        std::slice::from_ref(&call_receipt),
        SignedValidPeriodTransactions::empty(),
        &epoch_info_provider,
        Default::default(),
    )
}

#[test]
fn test_validation_rejects_missing_contract_code() {
    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    assert_matches!(
        apply_call_to_contract_missing_from_witness(ApplyChunkReason::ValidateChunkStateWitness),
        Err(RuntimeError::StorageError(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash,
        }))) if hash == *contract_code.hash()
    );
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "contract code is missing from the trie")]
fn test_tracked_shard_apply_asserts_on_missing_contract_code() {
    let _ = apply_call_to_contract_missing_from_witness(ApplyChunkReason::UpdateTrackedShard);
}

/// Deploys the test contract as a global contract by code hash, points alice at
/// it, records a witness for a call to it (which excludes the contract body),
/// then applies that call over the recorded storage as a chunk validator.
///
/// With `include_key_proof` the recorded storage also holds the trie nodes that
/// prove the global contract key exists. A producer that wants to pass the
/// missing body off as a never-deployed contract can supply at most that: the
/// proof is bound to the state root, so it cannot show the key as absent.
fn apply_call_to_global_contract_missing_from_witness(
    include_key_proof: bool,
) -> Result<ApplyResult, RuntimeError> {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let code_hash = *contract_code.hash();
    let code_key = TrieKey::GlobalContractCode {
        identifier: GlobalContractCodeIdentifier::CodeHash(code_hash),
    };
    let code_key_bytes = code_key.to_vec();
    let mut state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    state_update.set(code_key, contract_code.code().to_vec());
    let mut alice = get_account(&state_update, &alice_account()).unwrap().unwrap();
    alice.set_contract(AccountContract::Global(code_hash)).unwrap();
    set_account(&mut state_update, alice_account(), &alice);
    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("log_something", Vec::new(), Gas::from_teragas(300))],
    );
    let call_id = *call_receipt.receipt_id();
    let receipts = [call_receipt];
    let trie =
        tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder();
    if include_key_proof {
        // The recording trie captures the nodes this read visits, so the
        // witness ends up carrying the proof that the key exists.
        assert!(trie.contains_key(&code_key_bytes, AccessOptions::DEFAULT).unwrap());
    }
    let apply_result = runtime
        .apply(
            trie,
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let call_outcome = apply_result
        .outcomes
        .iter()
        .find(|outcome| outcome.id == call_id)
        .expect("function call outcome missing");
    assert_matches!(call_outcome.outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(code_hash)])
    );
    let partial_storage = apply_result.proof.unwrap();

    // A validator with an empty compiled-contract cache has no source for the
    // body other than the witness, which excludes it.
    apply_state.cache = Some(Box::new(FilesystemContractRuntimeCache::test().unwrap()));
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    runtime.apply(
        Trie::from_recorded_storage(partial_storage, root),
        &None,
        &apply_state,
        &receipts,
        SignedValidPeriodTransactions::empty(),
        &epoch_info_provider,
        Default::default(),
    )
}

/// A witness that omits the body of an existing global contract must not
/// validate as a call to a missing contract. Without the key nodes in the
/// witness the existence check itself fails as a missing trie value.
#[test]
fn test_validation_rejects_missing_global_contract_code() {
    assert_matches!(
        apply_call_to_global_contract_missing_from_witness(false),
        Err(RuntimeError::StorageError(StorageError::MissingTrieValue(_)))
    );
}

/// Same as above, but the witness proves the global contract key exists. The
/// existence check passes and the missing body is rejected as an incomplete
/// witness, like for account-local code.
#[test]
fn test_validation_rejects_missing_global_contract_code_with_key_proof() {
    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    assert_matches!(
        apply_call_to_global_contract_missing_from_witness(true),
        Err(RuntimeError::StorageError(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash,
        }))) if hash == *contract_code.hash()
    );
}

/// The hash of a global contract that is never deployed in these tests.
fn missing_global_contract_hash() -> CryptoHash {
    eth_wallet_global_contract_hash(&MockEpochInfoProvider::default().chain_id(), PROTOCOL_VERSION)
}

fn assert_code_does_not_exist(apply_result: &ApplyResult, call_id: CryptoHash) {
    let call_outcome = apply_result
        .outcomes
        .iter()
        .find(|outcome| outcome.id == call_id)
        .expect("function call outcome missing");
    assert_matches!(
        &call_outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::CompilationError(
                CompilationError::CodeDoesNotExist { .. }
            )),
            ..
        }))
    );
}

/// Points alice at the missing wallet contract, calls it as the chunk producer
/// and replays the recorded witness as a chunk validator running
/// `validator_protocol_version`. The producer must fail the call with
/// `CodeDoesNotExist` instead of treating the
/// missing code as an inconsistent state; the validator's verdict is returned
/// together with the call's receipt id.
fn apply_call_to_missing_global_contract(
    validator_protocol_version: ProtocolVersion,
) -> (CryptoHash, Result<ApplyResult, RuntimeError>) {
    apply_call_to_missing_global_contract_for_account(
        alice_account(),
        missing_global_contract_hash(),
        &MockEpochInfoProvider::default().chain_id(),
        PROTOCOL_VERSION,
        validator_protocol_version,
    )
}

/// Calls an account whose wallet reference resolves to absent code, and replays its witness.
fn apply_call_to_missing_global_contract_for_account(
    wallet_account: AccountId,
    wallet_hash: CryptoHash,
    chain_id: &str,
    producer_protocol_version: ProtocolVersion,
    validator_protocol_version: ProtocolVersion,
) -> (CryptoHash, Result<ApplyResult, RuntimeError>) {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![wallet_account.clone()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    apply_state.current_protocol_version = producer_protocol_version;
    let producer_config = RuntimeConfig::test_protocol_version(producer_protocol_version);
    set_config(&mut apply_state, Arc::new(producer_config));

    // Override only the chain identity; preserve the setup's validators and shard layout.
    struct WalletEpochInfoProvider<'a, T> {
        inner: T,
        chain_id: &'a str,
    }
    impl<T: EpochInfoProvider> EpochInfoProvider for WalletEpochInfoProvider<'_, T> {
        fn validator_stake(
            &self,
            epoch_id: &EpochId,
            account_id: &AccountId,
        ) -> Result<Option<Balance>, EpochError> {
            self.inner.validator_stake(epoch_id, account_id)
        }

        fn validator_total_stake(&self, epoch_id: &EpochId) -> Result<Balance, EpochError> {
            self.inner.validator_total_stake(epoch_id)
        }

        fn minimum_stake(&self, prev_block_hash: &CryptoHash) -> Result<Balance, EpochError> {
            self.inner.minimum_stake(prev_block_hash)
        }

        fn stakes_with_hybrid_key(
            &self,
            prev_block_hash: &CryptoHash,
            account_id: &AccountId,
        ) -> Result<bool, EpochError> {
            self.inner.stakes_with_hybrid_key(prev_block_hash, account_id)
        }

        fn chain_id(&self) -> String {
            self.chain_id.to_owned()
        }

        fn shard_layout(&self, epoch_id: &EpochId) -> Result<ShardLayout, EpochError> {
            self.inner.shard_layout(epoch_id)
        }
    }
    let epoch_info_provider = WalletEpochInfoProvider { inner: epoch_info_provider, chain_id };

    // Write the reference directly: `UseGlobalContract` would refuse an unknown hash.
    let mut state_update = tries.new_trie_update(ShardUId::single_shard(), root);
    let mut wallet = get_account(&state_update, &wallet_account).unwrap().unwrap();
    wallet.set_contract(AccountContract::Global(wallet_hash)).unwrap();
    set_account(&mut state_update, wallet_account.clone(), &wallet);
    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let call_receipt = create_receipt_with_actions(
        wallet_account,
        signers[0].clone(),
        vec![Action::function_call("rlp_execute", Vec::new(), Gas::from_teragas(300))],
    );
    let call_id = *call_receipt.receipt_id();
    let receipts = [call_receipt];

    // The chunk producer applies with a full trie and records the witness.
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_code_does_not_exist(&apply_result, call_id);
    // There is no code to distribute to validators.
    assert!(apply_result.contract_updates.contract_accesses.is_empty());
    let partial_storage = apply_result.proof.unwrap();

    // A chunk validator replays the call over the recorded storage.
    apply_state.cache = Some(Box::new(FilesystemContractRuntimeCache::test().unwrap()));
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;
    apply_state.current_protocol_version = validator_protocol_version;
    let validator_config = RuntimeConfig::test_protocol_version(validator_protocol_version);
    set_config(&mut apply_state, Arc::new(validator_config));
    let apply_result = runtime.apply(
        Trie::from_recorded_storage(partial_storage, root),
        &None,
        &apply_state,
        &receipts,
        SignedValidPeriodTransactions::empty(),
        &epoch_info_provider,
        Default::default(),
    );
    (call_id, apply_result)
}

/// Old wallet hashes are remapped for named accounts too. An absent replacement
/// must fail only the call, not the whole chunk, on both producer and validator.
#[test]
fn test_named_account_old_wallet_hash_with_missing_replacement() {
    let feature_version = ProtocolFeature::FixContractLoadingCost.protocol_version();
    for chain_id in [MAINNET, TESTNET] {
        let old_version = ProtocolFeature::UpdatedEthWalletContract.protocol_version() - 1;
        let old_hash = eth_wallet_global_contract_hash(chain_id, old_version);
        for protocol_version in [feature_version, feature_version + 1] {
            assert!(is_earlier_eth_wallet_global_contract_hash(
                &old_hash,
                chain_id,
                protocol_version
            ));
            let (call_id, apply_result) = apply_call_to_missing_global_contract_for_account(
                alice_account(),
                old_hash,
                chain_id,
                protocol_version,
                protocol_version,
            );
            assert_code_does_not_exist(&apply_result.unwrap(), call_id);
        }
    }
}

/// The witness proves the global contract key is absent, so the validator
/// reaches the same `CodeDoesNotExist` outcome as the producer.
#[test]
fn test_call_to_missing_global_contract_fails_gracefully() {
    let (call_id, apply_result) = apply_call_to_missing_global_contract(PROTOCOL_VERSION);
    assert_code_does_not_exist(&apply_result.unwrap(), call_id);
}

/// Before the feature a validator does not consult the absence proof and
/// rejects the witness as incomplete, as it does for any missing code body.
#[test]
fn test_call_to_missing_global_contract_rejected_before_feature() {
    let feature_version = ProtocolFeature::FailCallToMissingGlobalContract.protocol_version();
    let (_, apply_result) = apply_call_to_missing_global_contract(feature_version - 1);
    assert_matches!(
        apply_result,
        Err(RuntimeError::StorageError(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash,
        }))) if hash == missing_global_contract_hash()
    );
}

/// Deploys the test contract to alice and returns the resulting state root.
fn deploy_rs_contract(
    runtime: &Runtime,
    tries: &ShardTries,
    root: CryptoHash,
    apply_state: &ApplyState,
    signer: Arc<Signer>,
    epoch_info_provider: &dyn EpochInfoProvider,
) -> CryptoHash {
    let deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signer,
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
    );
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            apply_state,
            &[deploy_receipt],
            SignedValidPeriodTransactions::empty(),
            epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    root
}

/// A witness whose recorded state omits the `PromiseYieldIndices` value makes the read in
/// `action_function_call` return `Err(MissingTrieValue)`. The error must propagate; swallowing it
/// with `.unwrap_or_default()` resets the indices to `{0, 0}` and lets `apply` return `Ok`, so a
/// chunk producer could hand out a witness that validates against state it never proved.
///
/// The receipt must create a yield. A call that creates none writes nothing back, and the later
/// `resolve_promise_yield_timeouts` read propagates the same error either way, which would make
/// the two cases indistinguishable.
#[test]
fn test_promise_yield_indices_missing_trie_value_not_swallowed() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    // The helper installs `RuntimeConfig::test()`; run the deploy and the yield calls without gas
    // accounting noise instead.
    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let shard_uid = ShardUId::single_shard();
    let root = deploy_rs_contract(
        &runtime,
        &tries,
        root,
        &apply_state,
        signers[0].clone(),
        &epoch_info_provider,
    );

    let yield_receipt = || {
        create_receipt_with_actions(
            alice_account(),
            signers[0].clone(),
            vec![Action::function_call(
                "call_yield_create_return_data_id",
                vec![6u8; 16],
                Gas::from_teragas(300),
            )],
        )
    };

    // First yield call. State now holds indices `{0, 1}` and one timeout entry.
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[yield_receipt()],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    // This call writes the `{0, 1}` indices the rest of the test depends on.
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&apply_result.trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    // Replay the same call with recording on, so the proof captures the indices value.
    let second_yield = yield_receipt();
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            from_ref(&second_yield),
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    // The read under test only runs on the success path, so a failed call would exercise nothing.
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let partial_storage = apply_result.proof.unwrap();
    let PartialState::TrieValues(mut nodes) = partial_storage.nodes;

    // Drop exactly the `PromiseYieldIndices` value blob from the recorded proof.
    let target = hash(
        &borsh::to_vec(&PromiseYieldIndices { first_index: 0, next_available_index: 1 }).unwrap(),
    );
    let before = nodes.len();
    nodes.retain(|value| hash(&value[..]) != target);
    assert_eq!(nodes.len(), before - 1, "expected to remove exactly the indices value blob");

    // Contract code bypasses the trie recorder, so re-add it. The indices blob is now the only
    // node missing from the proof.
    nodes.push(near_test_contracts::rs_contract().to_vec().into());

    let trie = Trie::from_recorded_storage(
        PartialStorage { nodes: PartialState::TrieValues(nodes) },
        root,
    );
    let result = runtime.apply(
        trie,
        &None,
        &apply_state,
        from_ref(&second_yield),
        SignedValidPeriodTransactions::empty(),
        &epoch_info_provider,
        Default::default(),
    );

    // Bind the missing hash and compare it, so an unrelated omitted blob cannot make this pass.
    let missing_hash = assert_matches!(
        result,
        Err(RuntimeError::StorageError(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash,
        }))) => hash
    );
    assert_eq!(missing_hash, target, "expected the missing value to be the trimmed indices blob");
}

/// The honest path the `?` above could plausibly break: when the `PromiseYieldIndices` key has
/// never been written, the read must still yield the default and the call must succeed.
///
/// This needs a fresh harness. Reusing the state left by the test above would make the assertion
/// vacuous, since the key is already present there.
#[test]
fn test_promise_yield_indices_absent_key_still_applies() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let shard_uid = ShardUId::single_shard();
    let root = deploy_rs_contract(
        &runtime,
        &tries,
        root,
        &apply_state,
        signers[0].clone(),
        &epoch_info_provider,
    );

    // `setup_runtime_for_shard` writes accounts and access keys only, and the deploy above does
    // not touch the queue, so the key is genuinely absent.
    assert_eq!(
        tries
            .get_trie_for_shard(shard_uid, root)
            .get(&TrieKey::PromiseYieldIndices.to_vec(), AccessOptions::DEFAULT)
            .unwrap(),
        None,
        "the promise yield indices key must be absent for this control to mean anything"
    );

    // A call that creates no yield leaves the indices untouched, so nothing is written back.
    let call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("log_something", Vec::new(), Gas::from_teragas(300))],
    );
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
}

// Tests excluding contract code from state witness and recording of contract deployments and function calls.
#[test]
fn test_exclude_contract_code_from_witness() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    const CONTRACT_SIZE: usize = 5000;

    // Set the storage proof soft-limit to the size of the contract.
    // Since contract code is not included in the storage proof, both function calls below pass the proof soft-limit.
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = CONTRACT_SIZE as u64;
    set_config(&mut apply_state, Arc::new(runtime_config));

    let contract_code =
        ContractCode::new(near_test_contracts::sized_contract(CONTRACT_SIZE).to_vec(), None);
    let create_acc_fn = |account_id: AccountId, signer: Arc<Signer>| {
        create_receipt_with_actions(
            account_id,
            signer,
            vec![Action::DeployContract(DeployContractAction {
                code: contract_code.code().to_vec(),
            })],
        )
    };

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[
                create_acc_fn(alice_account(), signers[0].clone()),
                create_acc_fn(bob_account(), signers[1].clone()),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    // Since both accounts deploy the same contract, we expect only one contract deploy.
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash())])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let function_call_fn = |account_id: AccountId, signer: Arc<Signer>| {
        create_receipt_with_actions(
            account_id,
            signer,
            // Exercise actual loading, after `FixContractLoadingCost` it
            // skips even metadata lookup when the loading base cannot be paid.
            vec![Action::function_call("main", Vec::new(), Gas::from_teragas(1))],
        )
    };

    // The function call to bob_account should hit the main_storage_proof_size_soft_limit
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[
                function_call_fn(alice_account(), signers[0].clone()),
                function_call_fn(bob_account(), signers[1].clone()),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    // We expect that both receipts are included since the contract code is not included in the storage proof.
    assert_eq!(apply_result.delayed_receipts_count, 0);

    assert_eq!(apply_result.delayed_receipts_count, 0);
    // Since both accounts call the same contract, we expect only one contract access.
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(*contract_code.hash())])
    );
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());

    // Check that the proof size is less than the contract size (since it is not included in the storage proof).
    let partial_storage = apply_result.proof.unwrap();
    let PartialState::TrieValues(storage_proof) = partial_storage.nodes.clone();
    let total_size: usize = storage_proof.iter().map(|v| v.len()).sum();
    assert!(total_size < CONTRACT_SIZE);

    // Check that both contracts are excluded from the storage proof.
    let storage = Trie::from_recorded_storage(partial_storage, root);
    let code_key = TrieKey::ContractCode { account_id: alice_account() };
    assert_matches!(
        storage.get(&code_key.to_vec(), AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash: _
        }))
    );
    let code_key = TrieKey::ContractCode { account_id: bob_account() };
    assert_matches!(
        storage.get(&code_key.to_vec(), AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash: _
        }))
    );
}

// Tests excluding contract code from state witness and recording of contract deployments and function calls
// with one of the function calls fail due to exceeding the gas limit.
#[test]
fn test_exclude_contract_code_from_witness_with_failed_call() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let sha256_cost = set_sha256_cost(&mut apply_state, 1_000_000u64, 10_000_000_000_000u64);
    // This allows us to execute 1 receipt with a function call per apply.
    apply_state.gas_limit = Some(Gas::from_gas(sha256_cost.compute));

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let create_acc_fn = |account_id: AccountId, signer: Arc<Signer>| {
        create_receipt_with_actions(
            account_id,
            signer,
            vec![Action::DeployContract(DeployContractAction {
                code: contract_code.code().to_vec(),
            })],
        )
    };

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[
                create_acc_fn(alice_account(), signers[0].clone()),
                create_acc_fn(bob_account(), signers[1].clone()),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    // Since both accounts deploy the same contract, we expect only one contract deploy.
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash())])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let function_call_fn = |account_id: AccountId, signer: Arc<Signer>| {
        create_receipt_with_actions(
            account_id,
            signer,
            vec![Action::function_call("ext_sha256", b"first", sha256_cost.gas)],
        )
    };

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[
                function_call_fn(alice_account(), signers[0].clone()),
                function_call_fn(bob_account(), signers[1].clone()),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 1);
    // Since both accounts call the same contract, we expect only one contract access.
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(*contract_code.hash())])
    );
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());

    // Check that both contracts are excluded from the storage proof.
    let partial_storage = apply_result.proof.unwrap();
    let storage = Trie::from_recorded_storage(partial_storage, root);
    let code_key = TrieKey::ContractCode { account_id: alice_account() };
    assert_matches!(
        storage.get(&code_key.to_vec(), AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash: _
        }))
    );
    let code_key = TrieKey::ContractCode { account_id: bob_account() };
    assert_matches!(
        storage.get(&code_key.to_vec(), AccessOptions::DEFAULT),
        Err(StorageError::MissingTrieValue(MissingTrieValue {
            context: MissingTrieValueContext::TrieMemoryPartialStorage,
            hash: _
        }))
    );
}

// Tests excluding contract code from state witness and recording of contract deployments and function calls
// where different contracts are deployed to different accounts, to check if we record code-hashes of both contracts.
#[test]
fn test_deploy_and_call_different_contracts() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    // We use different contract to check the code hashes in the output.
    let first_contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let second_contract_code = ContractCode::new(near_test_contracts::sized_contract(100), None);

    let first_deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: first_contract_code.code().to_vec(),
        })],
    );

    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let second_deploy_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: second_contract_code.code().to_vec(),
        })],
    );

    let second_call_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call("main", Vec::new(), DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_deploy_receipt, second_deploy_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([
            CodeHash(*first_contract_code.hash()),
            CodeHash(*second_contract_code.hash())
        ])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_call_receipt, second_call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([
            CodeHash(*first_contract_code.hash()),
            CodeHash(*second_contract_code.hash())
        ])
    );
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());
}

// Similar to test_deploy_and_call_different_contracts, but one of the function calls fails.
#[test]
fn test_deploy_and_call_different_contracts_with_failed_call() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let sha256_cost = set_sha256_cost(&mut apply_state, 1_000_000u64, 10_000_000_000_000u64);
    // This allows us to execute 1 receipt with a function call per apply.
    apply_state.gas_limit = Some(Gas::from_gas(sha256_cost.compute));

    // We use different contract to check the code hashes in the output.
    let first_contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let second_contract_code = ContractCode::new(near_test_contracts::sized_contract(100), None);

    let first_deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: first_contract_code.code().to_vec(),
        })],
    );

    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", sha256_cost.gas)],
    );

    let second_deploy_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: second_contract_code.code().to_vec(),
        })],
    );

    let second_call_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call("main", Vec::new(), DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_deploy_receipt, second_deploy_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([
            CodeHash(*first_contract_code.hash()),
            CodeHash(*second_contract_code.hash())
        ])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_call_receipt, second_call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 1);
    // Since the second call fails due to insufficient gas, only the first call is recorded.
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(*first_contract_code.hash())])
    );
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());
}

// Tests excluding contract code from state witness and recording of contract deployments and function calls
// where different contracts are deployed to different accounts and all receipts are evaluated in the same call to apply.

#[test]
fn test_deploy_and_call_in_apply() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    // We use different contract to check the code hashes in the output.
    let first_contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let second_contract_code = ContractCode::new(near_test_contracts::sized_contract(100), None);

    let first_deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: first_contract_code.code().to_vec(),
        })],
    );

    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let second_deploy_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: second_contract_code.code().to_vec(),
        })],
    );

    let second_call_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call("main", Vec::new(), DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_deploy_receipt, second_deploy_receipt, first_call_receipt, second_call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([
            CodeHash(*first_contract_code.hash()),
            CodeHash(*second_contract_code.hash())
        ])
    );
}

// Similar to test_deploy_and_call_in_apply but one of the function calls fail due to exceeding gas limit.
#[test]
fn test_deploy_and_call_in_apply_with_failed_call() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let sha256_cost = set_sha256_cost(&mut apply_state, 1_000_000u64, 10_000_000_000_000u64);
    // This allows us to execute 1 receipt with a function call per apply.
    apply_state.gas_limit = Some(Gas::from_gas(sha256_cost.compute));

    // We use different contract to check the code hashes in the output.
    let first_contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let second_contract_code = ContractCode::new(near_test_contracts::sized_contract(100), None);

    let first_deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: first_contract_code.code().to_vec(),
        })],
    );

    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", sha256_cost.gas)],
    );

    let second_deploy_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: second_contract_code.code().to_vec(),
        })],
    );

    let second_call_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call("main", Vec::new(), DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_deploy_receipt, second_deploy_receipt, first_call_receipt, second_call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 1);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    // We record both deployments even if the function call to one of them fails.
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([
            CodeHash(*first_contract_code.hash()),
            CodeHash(*second_contract_code.hash())
        ])
    );
}

#[test]
fn test_deploy_existing_contract_to_different_account() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);

    // First deploy the contract to Alice account and call it.
    let first_deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() })],
    );
    let first_call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[first_deploy_receipt, first_call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    // No contract access is recorded because it was newly deployed.
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash())])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    // Second deploy the contract to Bob account and call it.
    let second_deploy_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() })],
    );
    let second_call_receipt = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[second_deploy_receipt, second_call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    // No contract access is recorded because it was newly deployed.
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    // The contract deployment is still recorded even if it was deployed to another account before.
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash())])
    );
}

// Tests the case in which deploy and call are contained in the same receipt.
#[test]
fn test_deploy_and_call_in_same_receipt() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![
            Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() }),
            Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT),
        ],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash()),])
    );
}

// Tests the case in which deploy and call are contained in the same receipt and function call fails due to exceeding gas limit.
#[test]
fn test_deploy_and_call_in_same_receipt_with_failed_call() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    let sha256_cost = set_sha256_cost(&mut apply_state, 1_000_000u64, 10_000_000_000_000u64);
    // This allows us to execute 1 receipt with a function call per apply.
    apply_state.gas_limit = Some(Gas::from_gas(sha256_cost.compute));

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);
    let receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![
            Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() }),
            Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT),
        ],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());
}

// Tests the case in which a function call is made to an account with no contract deployed.
#[test]
fn test_call_account_without_contract() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("main", vec![], DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());
}

/// Tests that we do not record the contract accesses when validating the chunk.
#[test]
fn test_contract_accesses_when_validating_chunk() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        DEFAULT_MINIMAL_GAS_ATTACHMENT,
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    let contract_code = ContractCode::new(near_test_contracts::rs_contract().to_vec(), None);

    let deploy_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() })],
    );

    let call_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call("ext_sha256", b"first", DEFAULT_MINIMAL_GAS_ATTACHMENT)],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[deploy_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash())])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    // Apply chunk for updating the shard, so the contract accesses are recorded.
    apply_state.apply_reason = ApplyChunkReason::UpdateTrackedShard;

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            std::slice::from_ref(&call_receipt),
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(
        apply_result.contract_updates.contract_accesses,
        HashSet::from([CodeHash(*contract_code.hash())])
    );

    // Apply chunk for validating the state witness, so the contract accesses are not recorded.
    apply_state.apply_reason = ApplyChunkReason::ValidateChunkStateWitness;

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[call_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
}

/// Tests that the existing contract is not recorded in the state witness for a deploy-contract action.
/// For this, it deploys two contracts to the same account and checks the storage proof size after the second deploy action.
#[test]
fn test_exclude_existing_contract_code_for_deploy_action() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    // Choose a contract size that is much more than rest of the storage proof size so that we can show that
    // the contract code is not included in the storage proof at the end of the test.
    const PREV_CONTRACT_SIZE: usize = 5000;
    let contract_code1 =
        ContractCode::new(near_test_contracts::sized_contract(PREV_CONTRACT_SIZE).to_vec(), None);
    let deploy_receipt1 = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code1.code().to_vec() })],
    );

    // Deploy a different contract by creating one with a different size.
    let contract_code2 = ContractCode::new(
        near_test_contracts::sized_contract(PREV_CONTRACT_SIZE + 100).to_vec(),
        None,
    );
    let deploy_receipt2 = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code2.code().to_vec() })],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[deploy_receipt1],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code1.hash())])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[deploy_receipt2],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code2.hash())])
    );

    let partial_storage = apply_result.proof.unwrap();
    let PartialState::TrieValues(storage_proof) = partial_storage.nodes;
    let total_size: usize = storage_proof.iter().map(|v| v.len()).sum();
    // Contract size is much larger than the rest of the storage proof, so we compare them to check if the contract is excluded.
    assert!(
        total_size < PREV_CONTRACT_SIZE,
        "Contract code should not be in storage proof. Storage proof size: {}",
        total_size
    );
}

/// Tests that the existing contract is not recorded in the state witness for a delete-account action.
/// For this, it creates an account, deploys a contract to it, and deletes that account, and checks
/// the storage proof size after the delete-account action.
#[test]
fn test_exclude_existing_contract_code_for_delete_account_action() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));

    // Information about the test account (of predecessor "alice.near") that will be used for create, deploy, and delete actions.
    let test_account_id: AccountId =
        ("fake.".to_owned() + alice_account().as_str()).as_str().parse().unwrap();
    let test_account_signer: Arc<Signer> = Arc::new(InMemorySigner::test_signer(&test_account_id));

    // Choose a contract size that is much more than rest of the storage proof size so that we can show that
    // the contract code is not included in the storage proof at the end of the test.
    const CONTRACT_SIZE: usize = 5000;
    let contract_code =
        ContractCode::new(near_test_contracts::sized_contract(CONTRACT_SIZE).to_vec(), None);
    let create_account_receipt = create_receipt_for_create_account(
        alice_account(),
        signers[0].clone(),
        test_account_id.clone(),
        test_account_signer.clone(),
        Balance::from_near(100_000),
    );
    let deploy_receipt = create_receipt_with_actions(
        test_account_id.clone(),
        test_account_signer.clone(),
        vec![Action::DeployContract(DeployContractAction { code: contract_code.code().to_vec() })],
    );

    let delete_account_receipt = create_receipt_with_actions(
        test_account_id,
        test_account_signer,
        vec![Action::DeleteAccount(DeleteAccountAction { beneficiary_id: alice_account() })],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[create_account_receipt, deploy_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(
        apply_result.contract_updates.contract_deploy_hashes(),
        HashSet::from([CodeHash(*contract_code.hash())])
    );

    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[delete_account_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert_eq!(apply_result.contract_updates.contract_accesses, HashSet::new());
    assert_eq!(apply_result.contract_updates.contract_deploy_hashes(), HashSet::new());

    let partial_storage = apply_result.proof.unwrap();
    let PartialState::TrieValues(storage_proof) = partial_storage.nodes;
    let total_size: usize = storage_proof.iter().map(|v| v.len()).sum();
    // Contract size is much larger than the rest of the storage proof, so we compare them to check if the contract is excluded.
    assert!(
        total_size < CONTRACT_SIZE,
        "Contract code should not be in storage proof. Storage proof size: {}",
        total_size
    );
}

/// Check that applying nothing does not change the state trie.
/// UPDATE: BandwidthScheduler runs on every height and modifies the state, so this is no longer true for newer protocol versions
///
/// This test is useful to check that trie columns are not accidentally
/// initialized. Many integration tests will fail as well if this fails, but
/// those are harder to root cause.
#[test]
fn test_empty_apply() {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root_before, apply_state, _signer, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let receipts = [];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root_before),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root_after =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    assert!(root_before != root_after, "state root not changed - did the bandwidth scheduler run?");
}

/// Test that delayed receipts are accounted for in the congestion info of
/// the ApplyResult.
#[test]
fn test_congestion_delayed_receipts_accounting() {
    let initial_balance = Balance::from_near(10);
    let initial_locked = Balance::from_near(0);
    let deposit = Balance::from_near(1);
    let gas_limit = 1;
    let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    let n = 10;
    let receipts = generate_receipts(deposit, n);

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(n - 1, apply_result.delayed_receipts_count);
    let congestion = apply_result.congestion_info.unwrap();
    let expected_delayed_gas = Gas::from_gas(
        (n - 1)
            * compute_receipt_congestion_gas(&receipts[0], &apply_state.config).unwrap().as_gas(),
    );
    let expected_receipts_bytes =
        (n - 1) * compute_receipt_congestion_size(&receipts[0], &apply_state.config).unwrap();

    assert_eq!(u128::from(expected_delayed_gas.as_gas()), congestion.delayed_receipts_gas());
    assert_eq!(expected_receipts_bytes, congestion.receipt_bytes());
}

/// Sum of the sizes of the trie values in the apply's storage proof.
fn storage_proof_size(apply_result: &ApplyResult) -> usize {
    let PartialState::TrieValues(values) = &apply_result.proof.as_ref().unwrap().nodes;
    values.iter().map(|value| value.len()).sum()
}

/// Writes the changes of `state` to `tries` and returns the new state root.
fn commit_state(tries: &ShardTries, shard_uid: ShardUId, mut state: TrieUpdate) -> CryptoHash {
    state.commit(StateChangeCause::InitialState);
    let trie_changes = state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();
    root
}

/// Applies `n` delegate-action receipts on `alice`'s shard at `protocol_version`, with `bob`'s
/// shard congested so that every receipt they produce goes to the outgoing buffer. The buffer
/// to `bob`'s shard starts with `seeded` receipts. Records the reads with the given soft limit.
fn apply_buffered_delegate_actions(
    n: u64,
    seeded: u64,
    soft_limit: u64,
    protocol_version: ProtocolVersion,
) -> ApplyResult {
    let shard_layout = ShardLayout::multi_shard_custom(vec![alice_account(), bob_account()], 3);
    let local_shard = shard_layout.account_id_to_shard_id(&alice_account());
    let receiver_shard = shard_layout.account_id_to_shard_id(&bob_account());
    let shard_uid = ShardUId::new(3, local_shard);
    let signer: Arc<Signer> = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let (runtime, tries, root, mut apply_state, _) = setup_runtime_for_shard(
        vec![(alice_account(), vec![signer])],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
        shard_uid,
        &shard_layout,
    );
    let mut state = tries.new_trie_update(shard_uid, root);
    let mut buffers = ShardsOutgoingReceiptBuffer::load(&state).unwrap();
    let mut metadatas = OutgoingMetadatas::new(ReceiptGroupsConfig::default_config());
    for i in 0..seeded {
        let receipt = action_receipt_awaiting(bob_account(), hash(&i.to_le_bytes()), vec![]);
        let congestion_gas = compute_receipt_congestion_gas(&receipt, &apply_state.config).unwrap();
        let congestion_size =
            compute_receipt_congestion_size(&receipt, &apply_state.config).unwrap();
        let metadata = StateStoredReceiptMetadata { congestion_gas, congestion_size };
        let receipt = StateStoredReceipt::new_owned(receipt, metadata);
        buffers.to_shard(receiver_shard).push_back(&mut state, &receipt).unwrap();
        metadatas
            .update_on_receipt_pushed(
                receiver_shard,
                ByteSize::b(congestion_size),
                congestion_gas,
                &mut state,
            )
            .unwrap();
    }
    let root = commit_state(&tries, shard_uid, state);

    apply_state.shard_id = local_shard;
    apply_state.current_protocol_version = protocol_version;
    apply_state.congestion_info.insert(local_shard, Default::default());
    let epoch_info_provider = MockEpochInfoProvider::new(shard_layout);
    // The receiver shard is fully congested and allows only itself, so nothing is forwarded.
    let max_gas = apply_state.config.congestion_control_config.max_congestion_incoming_gas;
    let receiver =
        &mut apply_state.congestion_info.get_mut(&receiver_shard).unwrap().congestion_info;
    receiver.add_delayed_receipt_gas(max_gas).unwrap();
    receiver.set_allowed_shard(receiver_shard.into());

    let mut runtime_config = apply_state.config.as_ref().clone();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = soft_limit;
    apply_state.config = Arc::new(runtime_config);

    runtime
        .apply(
            tries
                .get_trie_for_shard(shard_uid, root)
                .recording_reads_with_proof_size_limit(soft_limit),
            &None,
            &apply_state,
            &generate_delegate_actions(Balance::from_near(1), n),
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap()
}

#[test]
fn test_read_outgoing_buffer_key_before_push() {
    // Setup: each receipt pushes one receipt to an outgoing buffer that already holds many
    // receipts, so each push needs its own trie path.
    const N: u64 = 200;
    const SEEDED: u64 = 4096;
    const SOFT_LIMIT: u64 = 10_000;
    // The last receipt runs past the soft limit by its own reads and push.
    const MAX_PROOF: usize = SOFT_LIMIT as usize + 1_000;
    let feature_version = ProtocolFeature::ReadQueueKeysBeforePush.protocol_version();

    // Apply before the feature: the buffer keys are written without a read.
    let before = apply_buffered_delegate_actions(N, SEEDED, SOFT_LIMIT, feature_version - 1);
    // Apply with the feature: each buffer key is read before the push.
    let after = apply_buffered_delegate_actions(N, SEEDED, SOFT_LIMIT, feature_version);

    // Check: before the feature the limit misses the pushes, so no receipt is delayed and the
    // proof goes well past the limit.
    assert_eq!(before.delayed_receipts_count, 0);
    assert!(storage_proof_size(&before) > MAX_PROOF);
    // Check: with the feature the chunk stops at the limit and delays the rest.
    assert!(after.delayed_receipts_count > 0);
    assert!(storage_proof_size(&after) <= MAX_PROOF);
}

#[test]
fn test_read_yield_timeout_key_before_push() {
    // Setup: each receipt calls a method that creates one yield, which pushes one entry to a
    // yield timeout queue that already holds many entries.
    const N: usize = 200;
    const SEEDED: u64 = 4096;
    const SOFT_LIMIT: u64 = 10_000;
    // The last receipt runs past the soft limit by its own reads and push.
    const MAX_PROOF: usize = SOFT_LIMIT as usize + 1_000;
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    set_config(&mut apply_state, Arc::new(RuntimeConfig::free()));
    let root = deploy_rs_contract(
        &runtime,
        &tries,
        root,
        &apply_state,
        signers[0].clone(),
        &epoch_info_provider,
    );
    // The seeded entries expire long after the chunk, so it doesn't resolve them.
    let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
    let mut indices = PromiseYieldIndices::default();
    for i in 0..SEEDED {
        enqueue_promise_yield_timeout(
            &mut state,
            &mut indices,
            alice_account(),
            hash(&i.to_le_bytes()),
            BlockHeight::MAX,
        );
    }
    set_promise_yield_indices(&mut state, &indices);
    let root = commit_state(&tries, ShardUId::single_shard(), state);

    let receipts = (0..N)
        .map(|i| {
            create_receipt_with_actions(
                alice_account(),
                signers[0].clone(),
                vec![Action::function_call(
                    "call_yield_create_return_data_id",
                    vec![i as u8; 16],
                    Gas::from_teragas(10),
                )],
            )
        })
        .collect_vec();
    let mut config = RuntimeConfig::free();
    config.witness_config.main_storage_proof_size_soft_limit = SOFT_LIMIT;
    apply_state.config = Arc::new(config);
    let apply_at = |apply_state: &mut ApplyState, protocol_version: ProtocolVersion| {
        apply_state.current_protocol_version = protocol_version;
        runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_with_proof_size_limit(SOFT_LIMIT),
                &None,
                apply_state,
                &receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };
    let feature_version = ProtocolFeature::ReadQueueKeysBeforePush.protocol_version();

    // Apply before the feature: the timeout queue keys are written without a read.
    let before = apply_at(&mut apply_state, feature_version - 1);
    // Apply with the feature: each timeout queue key is read before the push.
    let after = apply_at(&mut apply_state, feature_version);

    // Check: before the feature the limit misses the pushes, so no receipt is delayed and the
    // proof goes well past the limit.
    assert_eq!(before.delayed_receipts_count, 0);
    assert!(storage_proof_size(&before) > MAX_PROOF);
    // Check: with the feature the chunk stops at the limit and delays the rest.
    assert!(after.delayed_receipts_count > 0);
    assert!(storage_proof_size(&after) <= MAX_PROOF);
}

/// Test that the outgoing receipts buffer works as intended.
///
/// Specifically, we want to check that
///   (a) receipts to congested shards are held back in outgoing buffers
///   (b) receipts in the outgoing buffer are drained when possible
///   (c) drained receipts are forwarded
///
/// The test uses receipts with balances attached, which also tests
/// necessary changes to the balance checker.
#[test]
fn test_congestion_buffering() {
    init_test_logger();

    // In the test setup with MockEpochInfoProvider, bob_account is on shard 0 while alice_account
    // is on shard 1. Hence all receipts will be forwarded from shard 1 to shard 0. We don't want local
    // forwarding in the test, hence we need to use a different shard id.
    let version = 3;

    let accounts = vec![alice_account(), bob_account()];
    let shard_layout = ShardLayout::multi_shard_custom(accounts.clone(), version);
    let local_shard = shard_layout.account_id_to_shard_id(&alice_account());
    let local_shard_uid = ShardUId::new(version, local_shard);
    let receiver_shard = shard_layout.account_id_to_shard_id(&bob_account());
    assert_ne!(local_shard, receiver_shard);

    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let deposit = Balance::from_near(10_000);
    // execute a single receipt per chunk
    let gas_limit = 1;

    let accounts_with_keys = accounts
        .into_iter()
        .map(|account| {
            let signer = Arc::new(InMemorySigner::test_signer(&account));
            (account, vec![signer])
        })
        .collect::<Vec<_>>();

    let (runtime, tries, mut root, mut apply_state, _) = setup_runtime_for_shard(
        accounts_with_keys,
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
        local_shard_uid,
        &shard_layout,
    );

    // Set account_id_to_shard_id for alice_account delayed receipts handling to work properly
    // setup_runtime_for_shard sets up account for alice on `local_shard_uid`.
    let epoch_info_provider = MockEpochInfoProvider::new(shard_layout);
    apply_state.shard_id = local_shard;

    // Mark receiver shard as congested. Which method we use doesn't matter,
    // this test only checks that receipt buffering works. Unit tests
    // congestion_info.rs test that the congestion level is picked up for all
    // possible congestion conditions.
    let max_congestion_incoming_gas: Gas =
        apply_state.config.congestion_control_config.max_congestion_incoming_gas;
    apply_state
        .congestion_info
        .get_mut(&receiver_shard)
        .unwrap()
        .congestion_info
        .add_delayed_receipt_gas(max_congestion_incoming_gas)
        .unwrap();
    // set allowed shard of the receiver shard to itself to prevent local shard from forwarding
    apply_state
        .congestion_info
        .get_mut(&receiver_shard)
        .unwrap()
        .congestion_info
        .set_allowed_shard(receiver_shard.into());
    apply_state.congestion_info.insert(local_shard, Default::default());

    // We need receipts that produce an outgoing receipt. Function calls and
    // delegate actions are currently the two only choices. We use delegate
    // actions because this doesn't require a contract setup.
    let n = 10;
    let receipts = generate_delegate_actions(deposit, n);

    // Checking n receipts delayed by 1 + 3 extra
    for i in 1..=n + 3 {
        let prev_receipts: &[Receipt] = if i == 1 { &receipts } else { &[] };
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(local_shard_uid, root),
                &None,
                &apply_state,
                prev_receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        if let Some(congestion_info) = apply_result.congestion_info {
            apply_state
                .congestion_info
                .insert(local_shard, ExtendedCongestionInfo::new(congestion_info, 0));
        }
        let mut store_update = tries.store_update();
        root = tries.apply_all(&apply_result.trie_changes, local_shard_uid, &mut store_update);
        store_update.commit();

        // (a) check receipts are held back in buffer
        let state = tries.get_trie_for_shard(local_shard_uid, root);
        let buffers = ShardsOutgoingReceiptBuffer::load(&state).unwrap();
        let capped_i = std::cmp::min(i, n);
        assert_eq!(0, apply_result.outgoing_receipts.len());
        assert_eq!(capped_i, buffers.buffer_len(receiver_shard).unwrap());
        let congestion = apply_result.congestion_info.unwrap();
        assert!(congestion.buffered_receipts_gas() > 0);
        assert!(congestion.receipt_bytes() > 0);
    }

    // Check congestion is 1.0
    let congestion = apply_state.congestion_control(receiver_shard, 0);
    assert_eq!(congestion.congestion_level(), 1.0);
    assert_eq!(congestion.outgoing_gas_limit(local_shard), Gas::ZERO);

    // release congestion to just below 1.0, which should allow one receipt
    // to be forwarded per round
    apply_state
        .congestion_info
        .get_mut(&receiver_shard)
        .unwrap()
        .congestion_info
        .remove_delayed_receipt_gas(Gas::from_gas(100))
        .unwrap();

    let min_outgoing_gas: Gas = apply_state.config.congestion_control_config.min_outgoing_gas;
    // Check congestion is less than 1.0
    let congestion = apply_state.congestion_control(receiver_shard, 0);
    assert!(congestion.congestion_level() < 1.0);
    // this exact number does not matter but if it changes the test setup
    // needs to adapt to ensure the number of forwarded receipts is as expected
    assert!(
        congestion
            .outgoing_gas_limit(local_shard)
            .as_gas()
            .checked_sub(min_outgoing_gas.as_gas())
            .unwrap()
            < 100 * 10u64.pow(9),
        "allowed forwarding must be less than 100 GGas away from MIN_OUTGOING_GAS"
    );

    // Checking n receipts delayed by 1 + 3 extra
    let forwarded_per_chunk = min_outgoing_gas.as_gas() / MAX_ATTACHED_GAS.as_gas();
    for i in 1..=n + 3 {
        let prev_receipts = &[];
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(local_shard_uid, root),
                &None,
                &apply_state,
                prev_receipts,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root = commit_apply_result(&apply_result, &mut apply_state, &tries, local_shard_uid);

        let state = tries.get_trie_for_shard(local_shard_uid, root);
        let buffers = ShardsOutgoingReceiptBuffer::load(&state).unwrap();

        // (b) check receipts are removed from the buffer
        let max_forwarded = i * forwarded_per_chunk;
        let expected_num_in_buffer = n.saturating_sub(max_forwarded);
        assert_eq!(expected_num_in_buffer, buffers.buffer_len(receiver_shard).unwrap());

        let prev_max_forwarded = (i - 1) * forwarded_per_chunk;
        if prev_max_forwarded >= n {
            // no receipts left to forward
            assert_eq!(0, apply_result.outgoing_receipts.len());
        } else {
            let expected_forwarded =
                std::cmp::min(forwarded_per_chunk, n.saturating_sub(prev_max_forwarded));
            // (c) check the right number of receipts are forwarded
            assert_eq!(expected_forwarded as usize, apply_result.outgoing_receipts.len());
        }
    }
}

// Apply trie changes in `ApplyResult` and update `ApplyState` with new
// congestion info for the next call to apply().
pub(super) fn commit_apply_result(
    apply_result: &ApplyResult,
    apply_state: &mut ApplyState,
    tries: &ShardTries,
    shard_uid: ShardUId,
) -> CryptoHash {
    // congestion control requires an update on
    assert_eq!(shard_uid.shard_id(), apply_state.shard_id);
    if let Some(congestion_info) = apply_result.congestion_info {
        let extended = ExtendedCongestionInfo::new(congestion_info, 0);
        apply_state.congestion_info.insert(shard_uid.shard_id(), extended);
    }
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&apply_result.trie_changes, shard_uid, &mut store_update);
    store_update.commit();
    return root;
}

impl ApplyState {
    fn congestion_control(&self, shard_id: ShardId, missed_chunks: u64) -> CongestionControl {
        CongestionControl::new(
            self.config.congestion_control_config,
            self.congestion_info.get(&shard_id).unwrap().congestion_info,
            missed_chunks,
        )
    }
}

/// Create a scenario where `apply` is called without congestion info but
/// cross-shard congestion control is enabled, then check what congestion
/// info is in the apply result.
fn check_congestion_info_bootstrapping(is_new_chunk: bool, want: Option<CongestionInfo>) {
    let initial_balance = Balance::from_near(1_000_000);
    let initial_locked = Balance::from_near(500_000);
    let gas_limit = 10u64.pow(15);
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        initial_balance,
        initial_locked,
        Gas::from_gas(gas_limit),
    );

    // Delete previous congestion info to trigger bootstrapping it. An empty
    // shards congestion info map is what we should see in the first chunk
    // with the feature enabled.
    apply_state.congestion_info = BlockCongestionInfo::default();

    // Apply test specific settings
    apply_state.is_new_chunk = is_new_chunk;

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    assert_eq!(want, apply_result.congestion_info);
}

/// Test that applying a new chunk triggers bootstrapping the congestion
/// info but applying an old chunk doesn't. (We don't want bootstrapping to
/// be triggered on missed chunks.)
#[test]
fn test_congestion_info_bootstrapping() {
    let is_new_chunk = true;
    check_congestion_info_bootstrapping(is_new_chunk, Some(CongestionInfo::default()));

    let is_new_chunk = false;
    check_congestion_info_bootstrapping(is_new_chunk, None);
}

#[test]
fn test_deploy_and_call_local_receipt() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let tx = SignedTransaction::from_actions(
        1,
        alice_account(),
        alice_account(),
        &*signers[0],
        vec![
            Action::DeployContract(DeployContractAction {
                code: near_test_contracts::rs_contract().to_vec(),
            }),
            Action::function_call(
                "log_something",
                vec![],
                MAX_ATTACHED_GAS.checked_div(2).unwrap(),
            ),
            Action::DeployContract(DeployContractAction {
                code: near_test_contracts::trivial_contract().to_vec(),
            }),
            Action::function_call(
                "log_something",
                vec![],
                MAX_ATTACHED_GAS.checked_div(2).unwrap(),
            ),
        ],
        CryptoHash::default(),
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![tx], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = assert_matches!(
        &apply_result.outcomes[..],
        [_, ExecutionOutcomeWithId { id: _, outcome }] => outcome
    );
    assert_eq!(&outcome.logs[..], ["hello"]);
    let action_error = assert_matches!(
        &outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ae)) => ae
    );
    assert_eq!(action_error.index, Some(3));
    assert_matches!(
        action_error.kind,
        ActionErrorKind::FunctionCallError(FunctionCallError::MethodResolveError(_))
    );
}

fn execution_outcome_contracts(outcome: &ExecutionOutcome) -> Vec<AccountContract> {
    match &outcome.metadata {
        ExecutionMetadata::V4(v4) => v4.contracts.clone(),
        other => panic!("expected V4 metadata, got {other:?}"),
    }
}

#[test]
fn test_deploy_and_call_local_receipts() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let tx1 = SignedTransaction::from_actions(
        1,
        alice_account(),
        alice_account(),
        &*signers[0],
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
        CryptoHash::default(),
    );

    let tx2 = SignedTransaction::from_actions(
        2,
        alice_account(),
        alice_account(),
        &*signers[0],
        vec![
            Action::function_call(
                "log_something",
                vec![],
                MAX_ATTACHED_GAS.checked_div(2).unwrap(),
            ),
            Action::DeployContract(DeployContractAction {
                code: near_test_contracts::trivial_contract().to_vec(),
            }),
            Action::function_call(
                "log_something",
                vec![],
                MAX_ATTACHED_GAS.checked_div(2).unwrap(),
            ),
        ],
        CryptoHash::default(),
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![tx1, tx2], vec![true; 2]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let (o1, o2) = assert_matches!(
        &apply_result.outcomes[..],
        [_, _, ExecutionOutcomeWithId { id: _, outcome: o1 }, ExecutionOutcomeWithId { id: _, outcome: o2 }] => (o1, o2)
    );
    assert_eq!(o1.status, ExecutionStatus::SuccessValue(vec![]));
    assert_eq!(&o2.logs[..], ["hello"]);
    let action_error = assert_matches!(
        &o2.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ae)) => ae
    );
    assert_eq!(action_error.index, Some(2));
    assert_matches!(
        action_error.kind,
        ActionErrorKind::FunctionCallError(FunctionCallError::MethodResolveError(_))
    );

    // V4 metadata: one `contracts` entry per receipt action, recording the
    // contract on the receiver account before that action ran (in receipt
    // order). o1's receipt is a single DeployContract on a fresh alice → the
    // pre-action contract is `None`. o2's receipt is
    // [FunctionCall, DeployContract, FunctionCall]: the first FunctionCall
    // sees rs_contract just deployed by tx1; the DeployContract action also
    // sees rs_contract (it then replaces it with trivial_contract); the
    // trailing FunctionCall sees trivial_contract and records it even though
    // it fails at method-resolve — the contract is captured before the call
    // is dispatched.
    let rs_hash = CryptoHash::hash_bytes(near_test_contracts::rs_contract());
    let trivial_hash = CryptoHash::hash_bytes(near_test_contracts::trivial_contract());
    assert_eq!(execution_outcome_contracts(o1), vec![AccountContract::None]);
    assert_eq!(
        execution_outcome_contracts(o2),
        vec![
            AccountContract::Local(rs_hash),
            AccountContract::Local(rs_hash),
            AccountContract::Local(trivial_hash),
        ],
    );
}

/// When a non-final action errors, the action loop breaks before later
/// actions run. The V4 `contracts` vector is then resized to match the
/// receipt's action count with `AccountContract::None`, so consumers can
/// still index by action position. Here the receipt is
/// [DeployContract, DeleteKey(missing), FunctionCall]: action 0 deploys
/// rs_contract (pre-action contract: `None`), action 1 then fails (pre-action
/// contract: `Local(rs_hash)` — the deploy from action 0 took effect even
/// though the receipt as a whole fails), and the trailing FunctionCall never
/// runs — its slot must land on `None` via the resize pad, not via a real
/// contract resolution. The `Local(rs_hash)` entry in the middle is what
/// distinguishes a real per-action capture from the pad.
#[test]
fn test_apply_v4_metadata_pads_unexecuted_actions() {
    let (runtime, tries, root, apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let nonexistent_pk =
        InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "nonexistent").public_key();
    let receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![
            Action::DeployContract(DeployContractAction {
                code: near_test_contracts::rs_contract().to_vec(),
            }),
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: nonexistent_pk })),
            Action::function_call(
                "log_something",
                vec![],
                MAX_ATTACHED_GAS.checked_div(2).unwrap(),
            ),
        ],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = assert_matches!(
        &apply_result.outcomes[..],
        [ExecutionOutcomeWithId { id: _, outcome }] => outcome
    );
    let action_error = assert_matches!(
        &outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ae)) => ae
    );
    assert_eq!(action_error.index, Some(1));
    assert_matches!(action_error.kind, ActionErrorKind::DeleteKeyDoesNotExist { .. });

    let rs_hash = CryptoHash::hash_bytes(near_test_contracts::rs_contract());
    assert_eq!(
        execution_outcome_contracts(outcome),
        vec![AccountContract::None, AccountContract::Local(rs_hash), AccountContract::None]
    );
}

/// Verifies that valid transactions from multiple accounts are processed in the correct order,
/// while transactions with an invalid signer are dropped.
#[test]
fn test_transaction_ordering_with_apply() {
    let alice_signer = InMemorySigner::test_signer(&alice_account());
    let bob_signer = InMemorySigner::test_signer(&bob_account());
    let alice_invalid_signer = InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "seed");

    // This transaction should be dropped due to invalid signer.
    let alice_invalid_tx = SignedTransaction::send_money(
        1,
        alice_account(),
        alice_account(),
        &alice_invalid_signer,
        Balance::from_yoctonear(100),
        CryptoHash::default(),
    );
    let alice_tx1 = SignedTransaction::send_money(
        1,
        alice_account(),
        alice_account(),
        &alice_signer,
        Balance::from_yoctonear(200),
        CryptoHash::default(),
    );
    let alice_tx2 = SignedTransaction::send_money(
        2,
        alice_account(),
        bob_account(),
        &alice_signer,
        Balance::from_yoctonear(300),
        CryptoHash::default(),
    );
    let bob_tx1 = SignedTransaction::send_money(
        1,
        bob_account(),
        bob_account(),
        &bob_signer,
        Balance::from_yoctonear(400),
        CryptoHash::default(),
    );
    let bob_tx2 = SignedTransaction::send_money(
        2,
        bob_account(),
        alice_account(),
        &bob_signer,
        Balance::from_yoctonear(500),
        CryptoHash::default(),
    );
    let bob_tx3 = SignedTransaction::send_money(
        3,
        bob_account(),
        bob_account(),
        &bob_signer,
        Balance::from_yoctonear(600),
        CryptoHash::default(),
    );

    let txs = vec![
        bob_tx1.clone(),
        alice_invalid_tx.clone(),
        alice_tx1.clone(),
        bob_tx2.clone(),
        alice_tx2.clone(),
        bob_tx3.clone(),
    ];

    let (runtime, tries, root, apply_state, _signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let validity_flags = vec![true; txs.len()];
    let signed_valid_period_txs = SignedValidPeriodTransactions::new(txs, validity_flags);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .expect("apply should succeed");

    let expected_order = vec![
        bob_tx1.get_hash(),
        alice_invalid_tx.get_hash(),
        alice_tx1.get_hash(),
        bob_tx2.get_hash(),
        alice_tx2.get_hash(),
        bob_tx3.get_hash(),
    ];

    let num_outcomes = expected_order.len();
    // Note: The 3 local receipts are generated for valid transactions
    // where signer_id == receiver_id - tx2, tx4, tx6 (not for tx1 as it is dropped).
    assert_eq!(
        apply_result.outcomes.len(),
        num_outcomes + 3,
        "should have processed {num_outcomes} transactions and 3 local receipts"
    );
    let tx_outcomes =
        apply_result.outcomes.iter().take(num_outcomes).map(|o| o.id).collect::<Vec<_>>();
    assert_eq!(tx_outcomes, expected_order, "outcomes are not in expected sorted order");
}

/// Verifies proper ordering and balance update for transactions signed with multiple keys from one account.
/// Alice is set up with 3 full-access keys.
/// Six transactions from Alice to Bob are submitted using various nonces and keys.
/// The test checks that outcomes are correctly ordered and Alice's final balance is within the expected range.
#[test]
fn test_transaction_multiple_access_keys_with_apply() {
    let alice_signer1 = InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "seed1");
    let alice_signer2 = InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "seed2");
    let alice_signer3 = InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "seed3");

    let send_money_tx = |nonce, key| {
        SignedTransaction::send_money(
            nonce,
            alice_account(),
            bob_account(),
            key,
            Balance::from_near(1000),
            CryptoHash::default(),
        )
    };

    let txs = vec![
        send_money_tx(1, &alice_signer1),
        send_money_tx(1, &alice_signer2),
        send_money_tx(1, &alice_signer3),
        send_money_tx(2, &alice_signer3),
        send_money_tx(2, &alice_signer1),
        send_money_tx(3, &alice_signer1),
    ];

    let accounts_with_keys = vec![
        (
            alice_account(),
            vec![Arc::new(alice_signer1), Arc::new(alice_signer2), Arc::new(alice_signer3)],
        ),
        (bob_account(), vec![]),
    ];

    let (runtime, tries, root, mut apply_state, _signers, epoch_info_provider) =
        setup_runtime_with_keys(
            accounts_with_keys,
            Balance::from_near(1_000_000),
            Balance::from_near(500_000),
            Gas::from_teragas(1000),
        );

    let validity_flags = vec![true; txs.len()];
    let signed_valid_period_txs = SignedValidPeriodTransactions::new(txs.clone(), validity_flags);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .expect("apply should succeed");

    let expected_order = txs.iter().map(|tx| tx.get_hash()).collect::<Vec<_>>();

    assert_eq!(apply_result.outcomes.len(), txs.len(), "should have processed 6 transactions");
    let tx_outcomes = apply_result.outcomes.iter().map(|o| o.id).collect::<Vec<_>>();
    assert_eq!(tx_outcomes, expected_order, "outcomes are not in expected sorted order");

    let shard_uid = ShardUId::single_shard();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);
    let account = get_account(&state, &alice_account()).unwrap().unwrap();

    assert!(account.amount() < Balance::from_near(994_000));
    assert!(account.amount() > Balance::from_near(993_000));
}

/// Tests that a transaction failing after the allowance check does not mutate
/// the access key allowance. Scenario: two function call transactions using the
/// same access key. Tx1 targets the wrong receiver (fails at
/// verify_function_call_permission, which runs after the allowance check). Tx2
/// targets the correct receiver. Since tx1 does not touch the allowance, tx2
/// still sees the full allowance and succeeds.
#[test]
fn test_access_key_allowance_not_mutated_on_failed_tx() {
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));

    let config = Arc::new(RuntimeConfig::test());
    // Compute cost of one function call transaction so we can set allowance tightly.
    let sample_tx = SignedTransaction::from_actions(
        1,
        alice_account(),
        bob_account(),
        &*alice_signer,
        vec![Action::function_call("hello", vec![], DEFAULT_MINIMAL_GAS_ATTACHMENT)],
        CryptoHash::default(),
    );
    let sample_cost = crate::config::tx_cost(&config, &sample_tx.transaction, GAS_PRICE).unwrap();
    // Set allowance so it covers exactly one transaction's total_cost.
    let allowance = sample_cost.total_cost;

    // Build state manually with a function call access key.
    let tries = TestTriesBuilder::new().build();
    let shard_uid = ShardUId::single_shard();
    let root = MerkleHash::default();
    let mut initial_state = tries.new_trie_update(shard_uid, root);

    let access_key = AccessKey {
        nonce: 0,
        permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
            allowance: Some(allowance),
            receiver_id: bob_account().into(),
            method_names: vec![],
        }),
    };
    let mut alice = account_new(Balance::from_near(1_000_000), CryptoHash::default());
    alice.set_storage_usage(182);
    set_account(&mut initial_state, alice_account(), &alice);
    set_access_key(&mut initial_state, alice_account(), alice_signer.public_key(), &access_key);
    let bob = account_new(Balance::from_near(1_000_000), CryptoHash::default());
    set_account(&mut initial_state, bob_account(), &bob);

    initial_state.commit(StateChangeCause::InitialState);
    let trie_changes = initial_state.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    let runtime = Runtime::new();
    let contract_cache = FilesystemContractRuntimeCache::test().unwrap();
    let epoch_info_provider = MockEpochInfoProvider::default();
    let shard_layout = epoch_info_provider.shard_layout(&EpochId::default()).unwrap();
    let shard_ids = shard_layout.shard_ids();
    let shards_congestion_info =
        shard_ids.map(|id| (id, ExtendedCongestionInfo::default())).collect();
    let config_store = RuntimeConfigStore::with_one_config(config.as_ref().clone());
    let mut apply_state = ApplyState {
        apply_reason: ApplyChunkReason::UpdateTrackedShard,
        block_height: 1,
        shard_id: shard_uid.shard_id(),
        epoch_id: Default::default(),
        epoch_height: 0,
        gas_price: GAS_PRICE,
        block_timestamp: 100,
        gas_limit: Some(Gas::from_teragas(1000)),
        random_seed: Default::default(),
        prev_block: Default::default(),
        current_protocol_version: PROTOCOL_VERSION,
        config_store: Arc::new(config_store),
        config,
        next_wasm_config: None,
        vm_generation: Default::default(),
        cache: Some(Box::new(contract_cache)),
        is_new_chunk: true,
        prev_validator_proposals: Vec::new(),
        save_receipt_to_tx: false,
        congestion_info: BlockCongestionInfo::new(shards_congestion_info),
        bandwidth_requests: BlockBandwidthRequests::empty(),
        trie_access_tracker_state: Default::default(),
        on_post_state_ready: None,
    };

    let make_fc_tx = |nonce, receiver| {
        SignedTransaction::from_actions(
            nonce,
            alice_account(),
            receiver,
            &*alice_signer,
            vec![Action::function_call("hello", vec![], DEFAULT_MINIMAL_GAS_ATTACHMENT)],
            CryptoHash::default(),
        )
    };

    // tx1: wrong receiver → fails at verify_function_call_permission
    // tx2: correct receiver → should succeed if allowance is intact
    let tx1 = make_fc_tx(1, alice_account()); // wrong receiver
    let tx2 = make_fc_tx(2, bob_account()); // correct receiver
    let txs = vec![tx1.clone(), tx2.clone()];
    let signed_valid_period_txs = SignedValidPeriodTransactions::new(txs, vec![true, true]);

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    // tx1 fails at verify_function_call_permission (after the allowance check) but
    // does not mutate the allowance, so tx2 still sees the full allowance and succeeds.
    // Both outcomes are recorded.
    assert_eq!(apply_result.outcomes.len(), 2);
    let tx1_outcome = &apply_result.outcomes[0];
    assert_eq!(tx1_outcome.id, tx1.get_hash());
    assert_matches!(
        &tx1_outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::InvalidAccessKeyError(
                near_primitives::errors::InvalidAccessKeyError::ReceiverMismatch { .. }
            )
        ))
    );
    let tx2_outcome = &apply_result.outcomes[1];
    assert_eq!(tx2_outcome.id, tx2.get_hash());
    assert_matches!(&tx2_outcome.outcome.status, ExecutionStatus::SuccessReceiptId(_));

    // Verify the access key state after apply: tx2 succeeded → allowance was consumed
    // and written to trie.
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);
    let ak = get_access_key(&state, &alice_account(), &alice_signer.public_key()).unwrap().unwrap();
    let final_allowance = ak.permission.function_call_permission().unwrap().allowance.unwrap();
    assert!(final_allowance < allowance, "allowance should decrease after successful tx2");
}

#[test]
fn test_expired_transaction() {
    let alice_signer = InMemorySigner::test_signer(&alice_account());
    let expired_tx = vec![SignedTransaction::send_money(
        1,
        alice_account(),
        alice_account(),
        &alice_signer,
        Balance::from_yoctonear(1),
        CryptoHash::default(),
    )];
    let (runtime, tries, root, apply_state, _signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let signed_valid_period_txs =
        SignedValidPeriodTransactions::new(expired_tx.clone(), vec![false]);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .expect("apply should succeed");

    assert_eq!(
        apply_result.outcomes.len(),
        1,
        "should have produced one outcome for the expired tx"
    );
    let outcome = &apply_result.outcomes[0];
    assert_eq!(outcome.id, expired_tx[0].get_hash());
    assert_matches!(
        &outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(InvalidTxError::Expired))
    );
}

#[test]
fn test_duplicate_transaction_in_chunk_skipped() {
    let alice_signer = InMemorySigner::test_signer(&alice_account());
    let send_money = |nonce| {
        SignedTransaction::send_money(
            nonce,
            alice_account(),
            bob_account(),
            &alice_signer,
            Balance::from_near(1),
            CryptoHash::default(),
        )
    };
    let tx = send_money(1);
    // A distinct transaction (different nonce, different hash) that must not be skipped.
    let other = send_money(2);
    let (tx_hash, other_hash) = (tx.get_hash(), other.get_hash());
    let (runtime, tries, root, apply_state, _signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    // [T, U, T]: the repeat of T is non-adjacent to the original.
    let signed_valid_period_txs =
        SignedValidPeriodTransactions::new(vec![tx.clone(), other, tx], vec![true; 3]);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .expect("apply should succeed");

    // The repeat of T is skipped, leaving a single success outcome under its
    // hash rather than a success and a conflicting InvalidNonce failure, while
    // the distinct transaction U is processed normally.
    let tx_outcomes = |id| apply_result.outcomes.iter().filter(|o| o.id == id).collect::<Vec<_>>();
    let (tx_outcomes, other_outcomes) = (tx_outcomes(tx_hash), tx_outcomes(other_hash));
    assert_eq!(tx_outcomes.len(), 1, "duplicate transaction must be skipped");
    assert_matches!(tx_outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
    assert_eq!(other_outcomes.len(), 1, "distinct transaction must not be skipped");
    assert_matches!(other_outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
}

/// Transactions of a chunk of alice's shard, where bob is in another shard: a transfer alice
/// signed, a transfer bob signed, an ECC to alice and an ECC to bob.
struct ForeignShardChunk {
    /// The height of the block the chunk is applied in.
    block_height: BlockHeight,
    alice_transfer: SignedTransaction,
    bob_transfer: SignedTransaction,
    alice_ecc: EccTransaction,
    bob_ecc: EccTransaction,
}

/// Applies a `ForeignShardChunk` in alice's shard at `protocol_version`.
fn apply_foreign_shard_chunk(
    protocol_version: ProtocolVersion,
) -> (ForeignShardChunk, ApplyResult) {
    let shard_layout = ShardLayout::multi_shard_custom(vec![bob_account()], 3);
    let alice_shard = shard_layout.account_id_to_shard_id(&alice_account());
    let shard_uid = ShardUId::new(3, alice_shard);
    let alice_signer: Arc<Signer> = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let (runtime, tries, root, mut apply_state, _) = setup_runtime_for_shard(
        vec![(alice_account(), vec![alice_signer.clone()])],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
        shard_uid,
        &shard_layout,
    );
    apply_state.current_protocol_version = protocol_version;
    let epoch_info_provider = MockEpochInfoProvider::new(shard_layout);
    let bob_signer = InMemorySigner::test_signer(&bob_account());
    let transfer = |signer_id: AccountId, receiver_id: AccountId, signer: &Signer| {
        let amount = Balance::from_near(1);
        let block_hash = CryptoHash::default();
        SignedTransaction::send_money(1, signer_id, receiver_id, signer, amount, block_hash)
    };
    let chunk = ForeignShardChunk {
        block_height: apply_state.block_height,
        alice_transfer: transfer(alice_account(), bob_account(), alice_signer.as_ref()),
        bob_transfer: transfer(bob_account(), alice_account(), &bob_signer),
        alice_ecc: EccTransaction::new(alice_account(), vec![1]),
        bob_ecc: EccTransaction::new(bob_account(), vec![2]),
    };
    let transactions: Vec<TransactionEnvelope> = vec![
        chunk.bob_transfer.clone().into(),
        chunk.bob_ecc.clone().into(),
        chunk.alice_transfer.clone().into(),
        chunk.alice_ecc.clone().into(),
    ];
    let num_transactions = transactions.len();
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(transactions, vec![true; num_transactions]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    (chunk, apply_result)
}

#[test]
fn test_transactions_routed_to_another_shard_are_skipped_with_no_outcome() {
    let (chunk, apply_result) =
        apply_foreign_shard_chunk(ProtocolFeature::SkipForeignShardTransactions.protocol_version());

    let outcome_ids = apply_result.outcomes.iter().map(|outcome| outcome.id).collect::<Vec<_>>();
    assert_eq!(
        outcome_ids,
        vec![
            chunk.alice_transfer.get_hash(),
            create_ecc_outcome_id(chunk.alice_ecc.hash(), chunk.block_height)
        ]
    );
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
}

#[test]
fn test_transaction_routed_to_another_shard_fails_with_an_outcome_before_the_skip() {
    let feature_version = ProtocolFeature::SkipForeignShardTransactions.protocol_version();
    let (chunk, apply_result) = apply_foreign_shard_chunk(feature_version - 1);

    let bob_outcome = &apply_result.outcomes[0];
    assert_eq!(bob_outcome.id, chunk.bob_transfer.get_hash());
    assert_eq!(
        bob_outcome.outcome.status,
        ExecutionStatus::Failure(
            InvalidTxError::InvalidSignerId { signer_id: bob_account().to_string() }.into()
        )
    );
    assert_eq!(apply_result.outcomes.len(), 4);
}

#[test]
fn test_gas_key_burn_not_reported_on_failed_receipt() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version = MIN_SUPPORTED_PROTOCOL_VERSION;

    let gas_key_pk =
        InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "gas_key").public_key();
    let deposit_amount = Balance::from_near(1);

    // Phase 1: Add a gas key and fund it.
    let setup_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![
            Action::AddKey(Box::new(AddKeyAction {
                public_key: gas_key_pk.clone(),
                access_key: AccessKey::gas_key_full_access(2),
            })),
            Action::TransferToGasKey(Box::new(TransferToGasKeyAction {
                public_key: gas_key_pk.clone(),
                deposit: deposit_amount,
            })),
        ],
    );
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[setup_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert!(matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_)));
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    // Verify gas key was created and funded.
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    let access_key = get_access_key(&state, &alice_account(), &gas_key_pk).unwrap().unwrap();
    assert_eq!(access_key.gas_key_info().unwrap().balance, deposit_amount);

    // Phase 2: Multi-action receipt where a gas key deletion is followed by a
    // failing action. The entire receipt should fail and state should roll back,
    // so the gas key balance must NOT be reported as burned.
    let nonexistent_pk =
        InMemorySigner::from_seed(alice_account(), KeyType::ED25519, "nonexistent").public_key();
    let test_receipt = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: gas_key_pk.clone() })),
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: nonexistent_pk })),
        ],
    );
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[test_receipt],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = &apply_result.outcomes[0].outcome;
    assert!(matches!(outcome.status, ExecutionStatus::Failure(_)));
    // tokens_burnt must not include the gas key balance — only gas costs.
    assert!(
        outcome.tokens_burnt < deposit_amount,
        "tokens_burnt ({}) should not include gas key balance ({})",
        outcome.tokens_burnt,
        deposit_amount,
    );

    // Gas key should still exist with its balance after rollback.
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    let state = tries.new_trie_update(ShardUId::single_shard(), root);
    let access_key = get_access_key(&state, &alice_account(), &gas_key_pk).unwrap().unwrap();
    assert_eq!(access_key.gas_key_info().unwrap().balance, deposit_amount);
}

struct MultipleGasKeysSetup {
    runtime: Runtime,
    tries: ShardTries,
    root: CryptoHash,
    apply_state: ApplyState,
    epoch_info_provider: MockEpochInfoProvider,
    gas_key_pks: Vec<PublicKey>,
}

fn setup_multiple_gas_keys(
    protocol_version: ProtocolVersion,
    num_nonces: &[NonceIndex],
) -> MultipleGasKeysSetup {
    let epoch_info_provider = MockEpochInfoProvider::default();
    let shard_uid = ShardUId::single_shard();
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let (runtime, tries, root, mut apply_state, _signers) = setup_runtime_for_shard(
        vec![(alice_account(), vec![alice_signer])],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
        shard_uid,
        &ShardLayout::single_shard(),
    );
    apply_state.current_protocol_version = protocol_version;
    apply_state.config = Arc::new(RuntimeConfig::test_protocol_version(protocol_version));

    let gas_key_pks = (0..num_nonces.len())
        .map(|index| {
            InMemorySigner::from_seed(
                alice_account(),
                KeyType::ED25519,
                &format!("gas_key_{index}"),
            )
            .public_key()
        })
        .collect_vec();
    let mut state_update = tries.new_trie_update(shard_uid, root);
    let mut account = get_account(&state_update, &alice_account()).unwrap().unwrap();
    for (gas_key_pk, num_nonces) in gas_key_pks.iter().zip(num_nonces) {
        action_add_key(
            &apply_state,
            &mut state_update,
            &mut account,
            &mut ActionResult::default(),
            &alice_account(),
            &AddKeyAction {
                public_key: gas_key_pk.clone(),
                access_key: AccessKey::gas_key_full_access(*num_nonces),
            },
        )
        .unwrap();
    }
    set_account(&mut state_update, alice_account(), &account);
    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    MultipleGasKeysSetup { runtime, tries, root, apply_state, epoch_info_provider, gas_key_pks }
}

fn apply_and_commit_actions(
    setup: &mut MultipleGasKeysSetup,
    signer: Arc<Signer>,
    actions: Vec<Action>,
) -> ApplyResult {
    let receipt = create_receipt_with_actions(signer.get_account_id(), signer, actions);
    let shard_uid = ShardUId::single_shard();
    let apply_result = setup
        .runtime
        .apply(
            setup.tries.get_trie_for_shard(shard_uid, setup.root),
            &None,
            &setup.apply_state,
            &[receipt],
            SignedValidPeriodTransactions::empty(),
            &setup.epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    setup.root =
        commit_apply_result(&apply_result, &mut setup.apply_state, &setup.tries, shard_uid);
    apply_result
}

fn delete_key(public_key: &PublicKey) -> Action {
    Action::DeleteKey(Box::new(DeleteKeyAction { public_key: public_key.clone() }))
}

#[test]
fn test_delete_one_gas_key_with_max_nonces_succeeds_at_limit_version() {
    let gas_key_nonce_limits_protocol_version = 89;
    let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;
    let mut setup =
        setup_multiple_gas_keys(gas_key_nonce_limits_protocol_version, &[max_nonces, max_nonces]);
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let first_gas_key_pk = setup.gas_key_pks[0].clone();
    let apply_result =
        apply_and_commit_actions(&mut setup, alice_signer, vec![delete_key(&first_gas_key_pk)]);

    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let state = setup.tries.new_trie_update(ShardUId::single_shard(), setup.root);
    assert!(get_access_key(&state, &alice_account(), &first_gas_key_pk).unwrap().is_none());
}

#[test]
fn test_delete_two_gas_keys_with_max_nonces_in_one_receipt_fails_at_limit_version() {
    let gas_key_nonce_limits_protocol_version = 89;
    let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;
    let mut setup =
        setup_multiple_gas_keys(gas_key_nonce_limits_protocol_version, &[max_nonces, max_nonces]);
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let delete_both = setup.gas_key_pks.iter().map(delete_key).collect();
    let apply_result = apply_and_commit_actions(&mut setup, alice_signer, delete_both);

    let limit =
        setup.apply_state.config.wasm_config.limit_config.max_gas_key_nonces_removed_per_receipt;
    let second_action_index = 1;
    assert_eq!(
        apply_result.outcomes[0].outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            index: Some(second_action_index),
            kind: ActionErrorKind::TotalNumberOfGasKeyNoncesRemovedExceeded {
                number_of_nonces: 2 * limit,
                limit,
            },
        }))
    );
    let state = setup.tries.new_trie_update(ShardUId::single_shard(), setup.root);
    for gas_key_pk in &setup.gas_key_pks {
        assert!(get_access_key(&state, &alice_account(), gas_key_pk).unwrap().is_some());
    }
}

#[test]
fn test_delete_two_gas_keys_with_max_nonces_in_one_receipt_succeeds_before_limit_version() {
    let protocol_version_before_gas_key_nonce_limits = 88;
    let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;
    let mut setup = setup_multiple_gas_keys(
        protocol_version_before_gas_key_nonce_limits,
        &[max_nonces, max_nonces],
    );
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let delete_both = setup.gas_key_pks.iter().map(delete_key).collect();
    let apply_result = apply_and_commit_actions(&mut setup, alice_signer, delete_both);

    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let state = setup.tries.new_trie_update(ShardUId::single_shard(), setup.root);
    for gas_key_pk in &setup.gas_key_pks {
        assert!(get_access_key(&state, &alice_account(), gas_key_pk).unwrap().is_none());
    }
}

#[test]
fn test_delete_gas_key_with_max_nonces_and_account_fails_at_limit_version() {
    let gas_key_nonce_limits_protocol_version = 89;
    let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;
    let min_nonces = 1;
    let mut setup =
        setup_multiple_gas_keys(gas_key_nonce_limits_protocol_version, &[max_nonces, min_nonces]);
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let first_gas_key_pk = setup.gas_key_pks[0].clone();
    let delete_key_and_account = vec![
        delete_key(&first_gas_key_pk),
        Action::DeleteAccount(DeleteAccountAction { beneficiary_id: bob_account() }),
    ];
    let apply_result = apply_and_commit_actions(&mut setup, alice_signer, delete_key_and_account);

    let limit =
        setup.apply_state.config.wasm_config.limit_config.max_gas_key_nonces_removed_per_receipt;
    let delete_account_action_index = 1;
    assert_eq!(
        apply_result.outcomes[0].outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            index: Some(delete_account_action_index),
            kind: ActionErrorKind::TotalNumberOfGasKeyNoncesRemovedExceeded {
                number_of_nonces: max_nonces as u64 + min_nonces as u64,
                limit,
            },
        }))
    );
    let state = setup.tries.new_trie_update(ShardUId::single_shard(), setup.root);
    assert!(get_account(&state, &alice_account()).unwrap().is_some());
}

#[test]
fn test_delete_gas_key_with_max_nonces_and_account_succeeds_before_limit_version() {
    let protocol_version_before_gas_key_nonce_limits = 88;
    let max_nonces = AccessKeyPermission::MAX_NONCES_FOR_GAS_KEY;
    let min_nonces = 1;
    let mut setup = setup_multiple_gas_keys(
        protocol_version_before_gas_key_nonce_limits,
        &[max_nonces, min_nonces],
    );
    let alice_signer = Arc::new(InMemorySigner::test_signer(&alice_account()));
    let first_gas_key_pk = setup.gas_key_pks[0].clone();
    let delete_key_and_account = vec![
        delete_key(&first_gas_key_pk),
        Action::DeleteAccount(DeleteAccountAction { beneficiary_id: bob_account() }),
    ];
    let apply_result = apply_and_commit_actions(&mut setup, alice_signer, delete_key_and_account);

    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
    let state = setup.tries.new_trie_update(ShardUId::single_shard(), setup.root);
    assert!(get_account(&state, &alice_account()).unwrap().is_none());
}

const GAS_KEY_BLOCK_HEIGHT: BlockHeight = 10;

struct GasKeyTestSetup {
    runtime: Runtime,
    tries: ShardTries,
    root: CryptoHash,
    apply_state: ApplyState,
    epoch_info_provider: MockEpochInfoProvider,
    gas_key_signer: Arc<Signer>,
    shard_uid: ShardUId,
}

fn setup_gas_key_test(
    gas_key_owner: AccountId,
    accounts: Vec<AccountId>,
    initial_balance: Balance,
    num_nonces: u16,
    gas_key_balance: Balance,
) -> GasKeyTestSetup {
    assert!(accounts.contains(&gas_key_owner), "gas_key_owner must be in accounts");
    let epoch_info_provider = MockEpochInfoProvider::default();
    let shard_layout = epoch_info_provider.shard_layout(&EpochId::default()).unwrap();
    let shard_uid = shard_layout.shard_uids().next().unwrap();
    let accounts_with_keys = accounts
        .into_iter()
        .map(|id| {
            let signer = Arc::new(InMemorySigner::test_signer(&id));
            (id, vec![signer])
        })
        .collect();
    let (runtime, tries, root, mut apply_state, _signers) = setup_runtime_for_shard(
        accounts_with_keys,
        initial_balance,
        Balance::ZERO,
        Gas::from_teragas(1000),
        shard_uid,
        &shard_layout,
    );
    apply_state.current_protocol_version = MIN_SUPPORTED_PROTOCOL_VERSION;
    apply_state.block_height = GAS_KEY_BLOCK_HEIGHT;

    let mut state_update = tries.new_trie_update(shard_uid, root);

    let mut account = get_account(&state_update, &gas_key_owner).unwrap().unwrap();
    let gas_key_signer = Arc::new(InMemorySigner::from_seed(
        gas_key_owner.clone(),
        near_crypto::KeyType::ED25519,
        "gas_key_seed",
    ));
    let gas_key = AccessKey::gas_key_full_access(num_nonces);
    let mut result = ActionResult::default();
    action_add_key(
        &apply_state,
        &mut state_update,
        &mut account,
        &mut result,
        &gas_key_owner,
        &AddKeyAction { public_key: gas_key_signer.public_key(), access_key: gas_key },
    )
    .unwrap();

    let mut access_key =
        get_access_key(&state_update, &gas_key_owner, &gas_key_signer.public_key())
            .unwrap()
            .unwrap();
    access_key.gas_key_info_mut().unwrap().balance = gas_key_balance;
    set_access_key(
        &mut state_update,
        gas_key_owner.clone(),
        gas_key_signer.public_key(),
        &access_key,
    );
    set_account(&mut state_update, gas_key_owner, &account);

    state_update.commit(StateChangeCause::InitialState);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();
    // Apply transactions after the key creation height, as on a chain.
    apply_state.block_height = GAS_KEY_BLOCK_HEIGHT + 1;

    GasKeyTestSetup {
        runtime,
        tries,
        root,
        apply_state,
        epoch_info_provider,
        gas_key_signer,
        shard_uid,
    }
}

#[test]
fn test_apply_gas_key_transaction() {
    let num_nonces = 3;
    let initial_balance = Balance::from_near(1_000_000);
    let transfer_amount = Balance::from_near(100);
    let gas_key_balance = Balance::from_millinear(1);
    let GasKeyTestSetup {
        runtime,
        tries,
        root,
        mut apply_state,
        epoch_info_provider,
        gas_key_signer,
        shard_uid,
    } = setup_gas_key_test(
        alice_account(),
        vec![alice_account(), bob_account()],
        initial_balance,
        num_nonces,
        gas_key_balance,
    );

    let initial_nonce =
        initial_nonce_value(GAS_KEY_BLOCK_HEIGHT, apply_state.current_protocol_version);
    let nonce_index = 1;

    // Create a gas key transaction
    let gas_key_tx = SignedTransaction::from_actions_v1(
        TransactionNonce::from_nonce_and_index(initial_nonce + 1, nonce_index),
        alice_account(),
        bob_account(),
        &*gas_key_signer,
        vec![Action::Transfer(TransferAction { deposit: transfer_amount })],
        CryptoHash::default(),
    );
    let transaction_cost =
        tx_cost(&apply_state.config, &gas_key_tx.transaction, apply_state.gas_price).unwrap();

    // Apply the transaction
    let signed_valid_period_txs = SignedValidPeriodTransactions::new(vec![gas_key_tx], vec![true]);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .expect("apply should succeed");

    // Verify transaction produced an outcome
    assert_eq!(apply_result.outcomes.len(), 1, "should have one outcome for gas key tx");
    let outcome = &apply_result.outcomes[0];
    assert_matches!(&outcome.outcome.status, ExecutionStatus::SuccessReceiptId(_));

    // Commit apply result and verify state changes
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);

    // Verify gas key nonce was updated
    let new_nonce =
        get_gas_key_nonce(&state, &alice_account(), &gas_key_signer.public_key(), nonce_index)
            .unwrap()
            .expect("gas key nonce should exist");
    assert_eq!(new_nonce, initial_nonce + 1, "gas key nonce should be updated");

    // Verify other gas key nonces are unchanged
    for index in 0..num_nonces {
        if index == nonce_index {
            continue;
        }
        let other_nonce =
            get_gas_key_nonce(&state, &alice_account(), &gas_key_signer.public_key(), index)
                .unwrap()
                .expect("gas key nonce should exist");
        assert_eq!(other_nonce, initial_nonce, "other gas key nonce should be unchanged");
    }

    assert!(!transaction_cost.gas_cost.is_zero());
    assert_eq!(transaction_cost.deposit_cost, transfer_amount);

    // Verify account pays for deposit, gas key balance pays for gas
    let account = get_account(&state, &alice_account()).unwrap().unwrap();
    assert_eq!(
        account.amount(),
        initial_balance.checked_sub(transaction_cost.deposit_cost).unwrap()
    );
    let access_key =
        get_access_key(&state, &alice_account(), &gas_key_signer.public_key()).unwrap().unwrap();
    let remaining = access_key.gas_key_info().unwrap().balance;
    assert_eq!(remaining, gas_key_balance.checked_sub(transaction_cost.gas_cost).unwrap());
}

#[test]
fn test_gas_refund_to_gas_key() {
    let initial_balance = Balance::from_near(1_000_000);
    let gas_key_balance = Balance::from_millinear(10);
    let GasKeyTestSetup {
        runtime,
        tries,
        root,
        mut apply_state,
        epoch_info_provider,
        gas_key_signer,
        shard_uid,
    } = setup_gas_key_test(
        alice_account(),
        vec![alice_account()],
        initial_balance,
        1,
        gas_key_balance,
    );

    // Create a gas refund receipt targeting alice's gas key
    let refund_amount = Balance::from_millinear(1);
    let gas_refund = Receipt::new_gas_refund(
        &alice_account(),
        refund_amount,
        AuthorizationContext::AccessKey(gas_key_signer.public_key()),
        PROTOCOL_VERSION,
    );

    // Apply the refund receipt
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[gas_refund],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);

    // Gas key balance should increase by refund amount
    let access_key =
        get_access_key(&state, &alice_account(), &gas_key_signer.public_key()).unwrap().unwrap();
    assert_eq!(
        access_key.gas_key_info().unwrap().balance,
        gas_key_balance.checked_add(refund_amount).unwrap()
    );

    // Account balance should NOT change
    let alice = get_account(&state, &alice_account()).unwrap().unwrap();
    assert_eq!(alice.amount(), initial_balance);
}

#[test]
fn test_gas_refund_unknown_key_falls_back_to_account() {
    let initial_balance = Balance::from_near(1_000_000);
    let (runtime, tries, root, mut apply_state, _signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        initial_balance,
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version = MIN_SUPPORTED_PROTOCOL_VERSION;

    // Create a gas refund receipt with a public key that doesn't exist on the account
    let unknown_key = PublicKey::from_seed(KeyType::ED25519, "unknown_key");
    let refund_amount = Balance::from_millinear(1);
    let gas_refund = Receipt::new_gas_refund(
        &alice_account(),
        refund_amount,
        AuthorizationContext::AccessKey(unknown_key),
        apply_state.current_protocol_version,
    );

    let shard_uid = ShardUId::single_shard();
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[gas_refund],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);

    // Account balance should increase as fallback
    let alice = get_account(&state, &alice_account()).unwrap().unwrap();
    assert_eq!(alice.amount(), initial_balance.checked_add(refund_amount).unwrap());
}

/// A gas refund of an external call's chain has no key, so it credits the contract's balance and
/// leaves the contract's gas key alone.
#[test]
fn test_ecc_gas_refund_credits_balance_not_gas_key() {
    let initial_balance = Balance::from_near(1_000_000);
    let gas_key_balance = Balance::from_millinear(10);
    let GasKeyTestSetup {
        runtime,
        tries,
        root,
        mut apply_state,
        epoch_info_provider,
        gas_key_signer,
        shard_uid,
    } = setup_gas_key_test(
        alice_account(),
        vec![alice_account()],
        initial_balance,
        1,
        gas_key_balance,
    );
    let refund_amount = Balance::from_millinear(1);
    let gas_refund = Receipt::new_gas_refund(
        &alice_account(),
        refund_amount,
        AuthorizationContext::ExternalContractCall,
        PROTOCOL_VERSION,
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[gas_refund],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);
    let access_key =
        get_access_key(&state, &alice_account(), &gas_key_signer.public_key()).unwrap().unwrap();
    assert_eq!(access_key.gas_key_info().unwrap().balance, gas_key_balance);
    let alice = get_account(&state, &alice_account()).unwrap().unwrap();
    assert_eq!(alice.amount(), initial_balance.checked_add(refund_amount).unwrap());
}

#[test]
fn test_gas_key_tx_deposit_insufficient_charges_gas() {
    let num_nonces = 3;
    // Account balance is enough for storage staking but not enough for the transfer.
    let initial_balance = Balance::from_near(1);
    let gas_key_balance = Balance::from_millinear(1);
    let GasKeyTestSetup {
        runtime,
        tries,
        root,
        mut apply_state,
        epoch_info_provider,
        gas_key_signer,
        shard_uid,
    } = setup_gas_key_test(
        alice_account(),
        vec![alice_account(), bob_account()],
        initial_balance,
        num_nonces,
        gas_key_balance,
    );

    let initial_nonce =
        initial_nonce_value(GAS_KEY_BLOCK_HEIGHT, apply_state.current_protocol_version);
    let nonce_index: NonceIndex = 0;

    // Transfer more than account can cover
    let gas_key_tx = SignedTransaction::from_actions_v1(
        TransactionNonce::from_nonce_and_index(initial_nonce + 1, nonce_index),
        alice_account(),
        bob_account(),
        &*gas_key_signer,
        vec![Action::Transfer(TransferAction { deposit: Balance::from_near(1000) })],
        CryptoHash::default(),
    );
    let transaction_cost =
        tx_cost(&apply_state.config, &gas_key_tx.transaction, apply_state.gas_price).unwrap();

    let signed_valid_period_txs = SignedValidPeriodTransactions::new(vec![gas_key_tx], vec![true]);
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            signed_valid_period_txs,
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    // Should have one outcome: a failure with gas burnt
    assert_eq!(apply_result.outcomes.len(), 1);
    let outcome = &apply_result.outcomes[0];
    match &outcome.outcome.status {
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::NotEnoughBalanceForDeposit { reason, .. },
        )) => {
            assert_eq!(*reason, DepositCostFailureReason::NotEnoughBalance);
        }
        other => panic!("expected NotEnoughBalanceForDeposit, got {:?}", other),
    }
    assert_eq!(outcome.outcome.gas_burnt, transaction_cost.gas_burnt);
    assert_eq!(outcome.outcome.tokens_burnt, transaction_cost.burnt_amount);

    // Commit and verify state
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    let state = tries.new_trie_update(shard_uid, root);

    // Gas key balance was deducted
    let access_key =
        get_access_key(&state, &alice_account(), &gas_key_signer.public_key()).unwrap().unwrap();
    assert_eq!(
        access_key.gas_key_info().unwrap().balance,
        gas_key_balance.checked_sub(transaction_cost.burnt_amount).unwrap()
    );

    // Account balance was NOT deducted
    let account = get_account(&state, &alice_account()).unwrap().unwrap();
    assert_eq!(account.amount(), initial_balance);

    // Nonce was updated
    let new_nonce =
        get_gas_key_nonce(&state, &alice_account(), &gas_key_signer.public_key(), nonce_index)
            .unwrap()
            .unwrap();
    assert_eq!(new_nonce, initial_nonce + 1);
}

/// Test that calling a function that attaches 1 yoctoNEAR via
/// promise_batch_action_function_call_weight on a zero-balance contract
/// records the subsidized amount in BalanceStats and accumulates across
/// multiple receipts from different accounts in the same chunk.
#[test]
fn test_one_yocto_subsidy_tracked_in_stats() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );

    let shard_uid = ShardUId::single_shard();

    // Step 1: deploy the test contract to both accounts.
    let deploy_alice = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
    );
    let deploy_bob = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::rs_contract().to_vec(),
        })],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[deploy_alice, deploy_bob],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);

    // Step 2: set both accounts' balance to zero so the subsidy kicks in.
    let mut state_update = tries.new_trie_update(shard_uid, root);
    for account_id in &[alice_account(), bob_account()] {
        let mut account = get_account(&state_update, account_id).unwrap().unwrap();
        account.set_amount(Balance::ZERO);
        set_account(&mut state_update, account_id.clone(), &account);
    }
    state_update.commit(StateChangeCause::Migration);
    let trie_changes = state_update.finalize().unwrap().trie_changes;
    let mut store_update = tries.store_update();
    let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
    store_update.commit();

    // Step 3: call max_self_recursion_delay on both accounts in the same chunk.
    // Each call attaches 1 yoctoNEAR via promise_batch_action_function_call_weight
    // on a zero-balance account, so the subsidized amount should accumulate to
    // 2 yoctoNEAR. Using separate accounts avoids the gas rebate from the first
    // receipt making the account non-zero for the second.
    let call_alice = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::function_call(
            "max_self_recursion_delay",
            0u32.to_be_bytes(),
            Gas::from_teragas(100),
        )],
    );

    let call_bob = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::function_call(
            "max_self_recursion_delay",
            0u32.to_be_bytes(),
            Gas::from_teragas(100),
        )],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[call_alice, call_bob],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    // Both function calls should succeed.
    assert_matches!(&apply_result.outcomes[..], [first, second] => {
        assert_matches!(first.outcome.status, ExecutionStatus::SuccessReceiptId(_),
            "first call: expected success but got {:?}", first.outcome.status);
        assert_matches!(second.outcome.status, ExecutionStatus::SuccessReceiptId(_),
            "second call: expected success but got {:?}", second.outcome.status);
    });

    // The subsidy should accumulate across both receipts.
    assert_eq!(
        apply_result.stats.balance.subsidized_amount,
        Balance::from_yoctonear(2),
        "stats should track 2 yoctoNEAR subsidized across two zero-balance contract calls"
    );
}

// A FunctionCall whose receiver is deleted and recreated within the same chunk must
// resolve to the freshly recreated (no-code) account, not to a stale contract that
// `ReceiptPreparationPipeline` compiled against the receiver's code as resolved at
// preparation time.
#[test]
fn test_function_call_after_same_chunk_delete_recreate_resolves_fresh_code() {
    let parent = alice_account();
    let child: AccountId = "child.alice.near".parse().unwrap();
    // initial_locked must be 0 so the self-DeleteAccount receipt below passes the
    // DeleteAccountStaking check in `check_actor_permissions`.
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![parent.clone(), child.clone()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let parent_signer = signers[0].clone();
    let child_signer = signers[1].clone();

    let deploy = create_receipt_with_actions(
        child.clone(),
        child_signer.clone(),
        vec![Action::DeployContract(DeployContractAction {
            code: near_test_contracts::trivial_contract().to_vec(),
        })],
    );
    let deploy_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[deploy],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let root =
        commit_apply_result(&deploy_result, &mut apply_state, &tries, ShardUId::single_shard());
    apply_state.block_height += 1;

    let receipt_gas_price = GAS_PRICE.max(apply_state.config.min_gas_purchase_price);
    let build_receipt = |tag: &str, predecessor: AccountId, signer: &Signer, actions| -> Receipt {
        Receipt::V0(ReceiptV0 {
            predecessor_id: predecessor.clone(),
            receiver_id: child.clone(),
            receipt_id: CryptoHash::hash_borsh((tag, &child)),
            receipt: ReceiptEnum::Action(ActionReceipt {
                signer_id: predecessor,
                signer_public_key: signer.public_key(),
                gas_price: receipt_gas_price,
                output_data_receivers: vec![],
                input_data_ids: vec![],
                actions,
            }),
        })
    };
    let delete = build_receipt(
        "delete",
        child.clone(),
        &child_signer,
        vec![Action::DeleteAccount(DeleteAccountAction { beneficiary_id: parent.clone() })],
    );
    let create_and_call = build_receipt(
        "create_and_call",
        parent,
        &parent_signer,
        vec![
            Action::CreateAccount(CreateAccountAction {}),
            Action::function_call("main", vec![], Gas::from_teragas(10)),
        ],
    );
    let call_id = *create_and_call.receipt_id();

    let result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[delete, create_and_call],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let call_outcome = result
        .outcomes
        .iter()
        .find(|outcome| outcome.id == call_id)
        .expect("function call outcome missing");
    assert_matches!(
        &call_outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::FunctionCallError(FunctionCallError::CompilationError(
                CompilationError::CodeDoesNotExist { .. }
            )),
            ..
        }))
    );
}

/// The promise-input size limit used by these tests (4 MiB).
const PROMISE_INPUT_SIZE_LIMIT: u64 = 4 * 1024 * 1024;

/// Protocol version at which the promise-input size limit activates.
fn promise_input_limit_version() -> ProtocolVersion {
    ProtocolFeature::ReceiptPromiseInputSizeLimit.protocol_version()
}

/// Reconfigures `apply_state` for the promise-input size-limit tests: a free
/// runtime config (no gas costs, to keep the tests focused on the size check)
/// with `max_receipt_total_input_size` set to `PROMISE_INPUT_SIZE_LIMIT`,
/// applied at the given protocol version.
fn setup_promise_input_limit(apply_state: &mut ApplyState, protocol_version: ProtocolVersion) {
    let mut config = RuntimeConfig::free();
    let wasm_config = Arc::make_mut(&mut config.wasm_config);
    wasm_config.limit_config.max_receipt_total_input_size = PROMISE_INPUT_SIZE_LIMIT;
    set_config(apply_state, Arc::new(config));
    apply_state.current_protocol_version = protocol_version;
}

/// A data receipt delivering `size` bytes to `receiver` under `data_id`.
fn promise_data_receipt(receiver: AccountId, data_id: CryptoHash, size: usize) -> Receipt {
    Receipt::V0(ReceiptV0 {
        predecessor_id: bob_account(),
        receiver_id: receiver,
        receipt_id: data_id,
        receipt: ReceiptEnum::Data(DataReceipt { data_id, data: Some(vec![0u8; size]) }),
    })
}

/// A PromiseYield receipt (a single zero-value transfer) on `receiver`, waiting on `data_id`.
fn promise_yield_receipt(
    receiver: AccountId,
    receipt_id: CryptoHash,
    data_id: CryptoHash,
) -> Receipt {
    Receipt::V0(ReceiptV0 {
        predecessor_id: receiver.clone(),
        receiver_id: receiver.clone(),
        receipt_id,
        receipt: ReceiptEnum::PromiseYield(ActionReceipt {
            signer_id: receiver,
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price: GAS_PRICE,
            output_data_receivers: vec![],
            input_data_ids: vec![data_id],
            actions: vec![Action::Transfer(TransferAction { deposit: Balance::ZERO })],
        }),
    })
}

/// A PromiseResume receipt delivering empty data to `receiver` under `data_id`.
fn promise_resume_receipt(
    receiver: AccountId,
    receipt_id: CryptoHash,
    data_id: CryptoHash,
) -> Receipt {
    Receipt::V0(ReceiptV0 {
        predecessor_id: receiver.clone(),
        receiver_id: receiver,
        receipt_id,
        receipt: ReceiptEnum::PromiseResume(DataReceipt { data_id, data: Some(vec![]) }),
    })
}

/// An action receipt (a single zero-value transfer) awaiting `data_ids`.
fn action_receipt_awaiting(
    receiver: AccountId,
    receipt_id: CryptoHash,
    data_ids: Vec<CryptoHash>,
) -> Receipt {
    Receipt::V0(ReceiptV0 {
        predecessor_id: bob_account(),
        receiver_id: receiver,
        receipt_id,
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: bob_account(),
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price: GAS_PRICE,
            output_data_receivers: vec![],
            input_data_ids: data_ids,
            actions: vec![Action::Transfer(TransferAction { deposit: Balance::ZERO })],
        }),
    })
}

/// A receipt with oversized combined promise inputs fails with
/// `TotalPromiseInputSizeExceeded`, and its received data and postponed
/// bookkeeping are cleaned up from the state.
#[test]
fn test_promise_input_size_limit_exceeded_fails_and_cleans_up() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    setup_promise_input_limit(&mut apply_state, promise_input_limit_version());

    let data_id_1 = hash(b"promise-input-exceeded-1");
    let data_id_2 = hash(b"promise-input-exceeded-2");
    let receipt_id = hash(b"promise-input-exceeded-receipt");
    // Two data receipts, each below `max_length_returned_data` (4 MiB) so they
    // pass receipt validation, but whose combined size exceeds the limit.
    let half = (PROMISE_INPUT_SIZE_LIMIT / 2 + 1) as usize;
    let receipts = vec![
        promise_data_receipt(alice_account(), data_id_1, half),
        promise_data_receipt(alice_account(), data_id_2, half),
        action_receipt_awaiting(alice_account(), receipt_id, vec![data_id_1, data_id_2]),
    ];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = apply_result
        .outcomes
        .iter()
        .find(|o| o.id == receipt_id)
        .expect("awaiting receipt should have an execution outcome");
    match &outcome.outcome.status {
        ExecutionStatus::Failure(TxExecutionError::ActionError(action_error)) => {
            assert_matches!(
                action_error.kind,
                ActionErrorKind::TotalPromiseInputSizeExceeded { .. }
            );
        }
        other => panic!("expected TotalPromiseInputSizeExceeded failure, got {other:?}"),
    }

    // The received data and postponed bookkeeping must be cleaned up.
    let mut store_update = tries.store_update();
    let new_root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();
    let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
    assert_eq!(get_received_data(&state, &alice_account(), data_id_1).unwrap(), None);
    assert_eq!(get_received_data(&state, &alice_account(), data_id_2).unwrap(), None);
    assert_eq!(get_postponed_receipt(&state, &alice_account(), receipt_id).unwrap(), None);
}

/// Failing one receipt for exceeding the promise-input size limit must not
/// affect other receipts processed in the same chunk, and `apply` must succeed
/// (a per-receipt failure, not a chunk-level error).
#[test]
fn test_promise_input_size_limit_does_not_affect_other_receipts() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    setup_promise_input_limit(&mut apply_state, promise_input_limit_version());

    let data_id_1 = hash(b"promise-input-isolation-1");
    let data_id_2 = hash(b"promise-input-isolation-2");
    let failing_id = hash(b"promise-input-isolation-failing");
    let half = (PROMISE_INPUT_SIZE_LIMIT / 2 + 1) as usize;

    // A succeeding receipt with no input dependencies, placed both before and
    // after the failing one to guard against order-dependent early returns.
    let before = create_receipt_with_actions(
        alice_account(),
        signers[0].clone(),
        vec![Action::Transfer(TransferAction { deposit: Balance::ZERO })],
    );
    let after = create_receipt_with_actions(
        bob_account(),
        signers[1].clone(),
        vec![Action::Transfer(TransferAction { deposit: Balance::ZERO })],
    );
    let before_id = *before.receipt_id();
    let after_id = *after.receipt_id();

    let receipts = vec![
        before,
        promise_data_receipt(alice_account(), data_id_1, half),
        promise_data_receipt(alice_account(), data_id_2, half),
        action_receipt_awaiting(alice_account(), failing_id, vec![data_id_1, data_id_2]),
        after,
    ];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let status_of = |id: CryptoHash| {
        apply_result
            .outcomes
            .iter()
            .find(|o| o.id == id)
            .map(|o| o.outcome.status.clone())
            .unwrap_or_else(|| panic!("missing outcome for {id}"))
    };
    assert_matches!(status_of(before_id), ExecutionStatus::SuccessValue(_));
    assert_matches!(status_of(after_id), ExecutionStatus::SuccessValue(_));
    assert_matches!(
        status_of(failing_id),
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::TotalPromiseInputSizeExceeded { .. },
            ..
        }))
    );
}

/// A receipt whose combined promise inputs are below the limit executes
/// normally.
#[test]
fn test_promise_input_size_limit_under_limit_succeeds() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    setup_promise_input_limit(&mut apply_state, promise_input_limit_version());

    let data_id_1 = hash(b"promise-input-under-1");
    let data_id_2 = hash(b"promise-input-under-2");
    let receipt_id = hash(b"promise-input-under-receipt");
    // Combined ~2 MiB, comfortably below the 4 MiB limit.
    let quarter = (PROMISE_INPUT_SIZE_LIMIT / 4) as usize;
    let receipts = vec![
        promise_data_receipt(alice_account(), data_id_1, quarter),
        promise_data_receipt(alice_account(), data_id_2, quarter),
        action_receipt_awaiting(alice_account(), receipt_id, vec![data_id_1, data_id_2]),
    ];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = apply_result
        .outcomes
        .iter()
        .find(|o| o.id == receipt_id)
        .expect("awaiting receipt should have an execution outcome");
    assert_matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_));
}

/// Before the feature's protocol version the limit is not enforced: the same
/// oversized inputs execute successfully.
#[test]
fn test_promise_input_size_limit_disabled_before_protocol_version() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    setup_promise_input_limit(&mut apply_state, promise_input_limit_version() - 1);

    let data_id_1 = hash(b"promise-input-gated-1");
    let data_id_2 = hash(b"promise-input-gated-2");
    let receipt_id = hash(b"promise-input-gated-receipt");
    let half = (PROMISE_INPUT_SIZE_LIMIT / 2 + 1) as usize;
    let receipts = vec![
        promise_data_receipt(alice_account(), data_id_1, half),
        promise_data_receipt(alice_account(), data_id_2, half),
        action_receipt_awaiting(alice_account(), receipt_id, vec![data_id_1, data_id_2]),
    ];

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &receipts,
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = apply_result
        .outcomes
        .iter()
        .find(|o| o.id == receipt_id)
        .expect("awaiting receipt should have an execution outcome");
    assert_matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_));
}

/// When the received data is already committed to the trie (delivered in an
/// earlier chunk), the failing receipt reads only the sizes and not the values,
/// so the rejected receipt does not pull the (multi-MiB) inputs into the
/// storage proof / state witness.
#[test]
fn test_promise_input_size_limit_does_not_bloat_witness() {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    setup_promise_input_limit(&mut apply_state, promise_input_limit_version());

    let data_id_1 = hash(b"promise-input-witness-1");
    let data_id_2 = hash(b"promise-input-witness-2");
    let receipt_id = hash(b"promise-input-witness-receipt");
    let half = (PROMISE_INPUT_SIZE_LIMIT / 2 + 1) as usize;

    // Chunk 1: deliver only the data receipts so the received data is committed
    // to the trie (no awaiting receipt yet, so nothing executes).
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[
                promise_data_receipt(alice_account(), data_id_1, half),
                promise_data_receipt(alice_account(), data_id_2, half),
            ],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let mut store_update = tries.store_update();
    let root =
        tries.apply_all(&apply_result.trie_changes, ShardUId::single_shard(), &mut store_update);
    store_update.commit();

    // Chunk 2: the awaiting receipt arrives and fails the size check. It reads
    // the input sizes from the trie (recording), but must not deref the values.
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root).recording_reads_new_recorder(),
            &None,
            &apply_state,
            &[action_receipt_awaiting(alice_account(), receipt_id, vec![data_id_1, data_id_2])],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    let outcome = apply_result
        .outcomes
        .iter()
        .find(|o| o.id == receipt_id)
        .expect("awaiting receipt should have an execution outcome");
    assert_matches!(
        outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::TotalPromiseInputSizeExceeded { .. },
            ..
        }))
    );

    // The storage proof must not contain the (~4 MiB) input values. Assert the
    // recorded proof is far smaller than a single input, proving the values
    // were never dereferenced.
    let partial_storage = apply_result.proof.unwrap();
    let PartialState::TrieValues(storage_proof) = partial_storage.nodes;
    let total_size: usize = storage_proof.iter().map(|v| v.len()).sum();
    assert!(
        (total_size as u64) < PROMISE_INPUT_SIZE_LIMIT / 2,
        "storage proof of {total_size} bytes unexpectedly large; inputs were likely dereferenced"
    );
}

/// A contract that creates an ML-DSA-65 gas key must not leak total supply.
///
/// Before this fix, the pre-execution / refund path priced the key on
/// `trie_id_len()` (33 bytes) while the host path reserved the exec fee on
/// `len()` (1953); the extra reserved gas was neither burnt nor refunded, so
/// total supply silently dropped. This guards against that regression: supply
/// is conserved now that the host exec fee also uses `trie_id_len()`.
#[test]
fn test_gas_key_add_key_conserves_supply() {
    if !ProtocolFeature::FixMlDsaCostCharging.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: FixMlDsaCostCharging is not enabled");
        return;
    }
    let initial_balance = Balance::from_near(1_000_000);
    let (runtime, tries, mut root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        initial_balance,
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let shard_uid = ShardUId::single_shard();
    let gas_key: PublicKey = SecretKey::from_seed(KeyType::MLDSA65, "gas-key-seed").public_key();

    let alice_amount = |root: CryptoHash| {
        get_account(&tries.new_trie_update(shard_uid, root), &alice_account())
            .unwrap()
            .unwrap()
            .amount()
    };
    let before = alice_amount(root);

    // Single signed tx (deploy + call), so alice is fully debited up front and the
    // scenario is closed: total supply == alice's amount plus everything burnt.
    // The contract adds an ML-DSA-65 gas key to alice via a self-promise batch.
    use near_primitives::serialize::to_base64;
    let call_promise_args = serde_json::json!([
        {"batch_create": {"account_id": alice_account()}, "id": 0},
        {"action_add_gas_key_with_full_access": {
            "promise_index": 0,
            "public_key": to_base64(&borsh::to_vec(&gas_key).unwrap()),
            "num_nonces": 3,
        }, "id": 0},
    ]);
    let tx = SignedTransaction::from_actions(
        1,
        alice_account(),
        alice_account(),
        &*signers[0],
        vec![
            Action::DeployContract(DeployContractAction {
                code: near_test_contracts::rs_contract().to_vec(),
            }),
            Action::function_call(
                "call_promise",
                serde_json::to_vec(&call_promise_args).unwrap(),
                MAX_ATTACHED_GAS,
            ),
        ],
        CryptoHash::default(),
    );

    let mut incoming: Vec<Receipt> = vec![];
    let mut destroyed = Balance::ZERO;
    let mut settled = false;
    for round in 0..12 {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(shard_uid, root),
                &None,
                &apply_state,
                &incoming,
                if round == 0 {
                    SignedValidPeriodTransactions::new(vec![tx.clone()], vec![true])
                } else {
                    SignedValidPeriodTransactions::empty()
                },
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        // Value that left circulation this round. Receiver/validator rewards stay
        // in accounts (not counted here); subsidies and gas deficit are minted.
        let b = &apply_result.stats.balance;
        destroyed = destroyed
            .checked_add(b.tx_burnt_amount)
            .unwrap()
            .checked_add(b.slashed_burnt_amount)
            .unwrap()
            .checked_add(b.other_burnt_amount)
            .unwrap()
            .checked_sub(b.subsidized_amount)
            .unwrap()
            .checked_sub(b.gas_deficit_amount)
            .unwrap();
        root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
        incoming = apply_result.outgoing_receipts.clone();
        apply_state.block_height += 1;
        if round > 0 && incoming.is_empty() && apply_result.delayed_receipts_count == 0 {
            settled = true;
            break;
        }
    }
    // The supply accounting below is only meaningful once the whole receipt
    // cascade has drained; a run that hit the round cap would measure a partial
    // state and could mask (or fake) a leak.
    assert!(settled, "receipt cascade did not settle within the round budget");

    let supply_drop = before.checked_sub(alice_amount(root)).unwrap();
    assert_eq!(
        supply_drop.as_yoctonear(),
        destroyed.as_yoctonear(),
        "supply leak: alice lost {} yocto but only {} was recorded as destroyed",
        supply_drop.as_yoctonear(),
        destroyed.as_yoctonear(),
    );
}

/// The gas-key SEND fee prices bytes put on the wire, so it must scale with
/// `public_key.len()` (1953 for ML-DSA-65), not the on-trie `trie_id_len()`
/// (33). A "use `trie_id_len` everywhere" fix would leave this wrong; only the
/// split (send = `len`, exec = `trie_id_len`) is correct, which is what
/// `config.rs` now does.
#[test]
fn test_gas_key_transfer_send_fee_uses_wire_length() {
    if !ProtocolFeature::FixMlDsaCostCharging.enabled(PROTOCOL_VERSION) {
        tracing::info!("skipping: FixMlDsaCostCharging is not enabled");
        return;
    }
    let config = RuntimeConfig::test();
    let receiver = alice_account();
    let ed25519_key = SecretKey::from_seed(KeyType::ED25519, "gas-key-seed").public_key();
    let ml_dsa_65_key = SecretKey::from_seed(KeyType::MLDSA65, "gas-key-seed").public_key();

    let send_fee = |public_key: &PublicKey| -> u64 {
        let actions = [Action::TransferToGasKey(Box::new(TransferToGasKeyAction {
            public_key: public_key.clone(),
            deposit: Balance::ZERO,
        }))];
        total_send_fees(&config, false, &actions, &receiver).unwrap().gas.as_gas()
    };
    let wire_len = |public_key: &PublicKey| public_key.len() as u64;

    let gas_key_byte_send = config.fees.fee(ActionCosts::gas_key_byte).send_fee(false).gas.as_gas();
    // Send fee scales with wire length, so the ML-DSA-65 vs ed25519 gap is the
    // difference in their `len()`; the (equal) base fee cancels.
    let expected_delta = gas_key_byte_send * (wire_len(&ml_dsa_65_key) - wire_len(&ed25519_key));
    let measured_delta = send_fee(&ml_dsa_65_key) - send_fee(&ed25519_key);
    assert_eq!(
        measured_delta, expected_delta,
        "gas-key send fee must scale with wire length (len), not trie_id_len",
    );
}

/// Reproduces the problem fixed by `GlobalContractSameChunkCallFix`.
/// Deploying a global contract and calling it in the same chunk should work, even without contract
/// cache.
#[test]
fn test_global_contract_same_chunk_call_succeeds_with_cold_cache() {
    let owner: AccountId = "global_owner.near".parse().unwrap();
    let user = alice_account();
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![user.clone(), owner.clone()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let user_signer = signers[0].clone();
    // A cache that never serves the artifact, forcing the same-chunk call to
    // depend on the recorded deploy (or on committed storage, which is absent).
    apply_state.cache = Some(Box::new(NoContractRuntimeCache));

    let code = ContractCode::new(near_test_contracts::trivial_contract().to_vec(), None);

    // 1) Distribute the global contract (AccountId identifier mode).
    let distribution_receipt = Receipt::new_global_contract_distribution(
        owner.clone(),
        GlobalContractDistributionReceipt::new(
            GlobalContractIdentifier::AccountId(owner.clone()),
            apply_state.shard_id,
            vec![],
            code.code().to_vec().into(),
            0,
        ),
    );

    // 2) Point the user account at the global contract.
    let use_receipt = create_receipt_with_actions(
        user.clone(),
        user_signer.clone(),
        vec![Action::UseGlobalContract(Box::new(UseGlobalContractAction {
            contract_identifier: GlobalContractIdentifier::AccountId(owner),
        }))],
    );

    // 3) Call the global contract from the user account, in the same chunk.
    let call_receipt = create_receipt_with_actions(
        user,
        user_signer,
        vec![Action::function_call("main", vec![], Gas::from_teragas(10))],
    );

    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[distribution_receipt, use_receipt, call_receipt.clone()],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();

    // The same-chunk call must execute, not degrade to a CodeDoesNotExist no-op.
    let call_outcome = apply_result
        .outcomes
        .iter()
        .find(|outcome| outcome.id == *call_receipt.receipt_id())
        .expect("function call outcome should be present");
    assert_matches!(
        call_outcome.outcome.status,
        ExecutionStatus::SuccessValue(_),
        "same-chunk call to a just-distributed global contract must succeed with a cold cache"
    );

    // The body is fetched from the contract tracker so the call succeeds, but the global contract
    // is deliberately not broadcast to chunk validators as a deploy: the global contract
    // distribution protocol already delivers the code network-wide.
    assert!(
        apply_result.contract_updates.contract_deploy_hashes().is_empty(),
        "global contracts must not be re-broadcast as deploys"
    );
}
/// Self-signed `UniversalStateInit`: the one transaction an account can send
/// before it holds any access key.
///
/// These run at the `Runtime::apply` level rather than through test-loop so a
/// chunk's exact transaction list can be handed over, which matters for the
/// same-chunk and replay cases.
mod self_signed_state_init {
    use super::*;
    use near_crypto::PublicKeyHandle;
    use near_primitives::account::Account;
    use near_primitives::action::{
        AddKeyAction, GlobalContractIdentifier, UniversalStateInitAction, UseGlobalContractAction,
    };
    use near_primitives::types::Nonce;
    use near_primitives::universal_state_init::{UniversalStateInit, UniversalStateInitV1};
    use near_primitives::utils::derive_universal_account_id;
    use std::collections::{BTreeMap, BTreeSet};

    /// Height at which the funding receipt is taken to have created the account.
    /// Strictly below `apply_state.block_height`, as it always is in practice:
    /// transactions are converted against the previous chunk's post-state, so an
    /// account cannot be seen in the chunk that created it.
    const CREATION_HEIGHT: BlockHeight = 1;

    fn signer_for(seed: &str) -> Arc<Signer> {
        Arc::new(InMemorySigner::from_secret_key(
            "unused.near".parse().unwrap(),
            SecretKey::from_seed(KeyType::ED25519, seed),
        ))
    }

    fn state_init_for(keys: &[PublicKey]) -> UniversalStateInit {
        UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys: keys.iter().cloned().map(PublicKeyHandle::from).collect::<BTreeSet<_>>(),
        })
    }

    /// A runtime whose only account is a funded, uninitialized `0u` account,
    /// exactly as a transfer to an uninitialized `0u` id would leave it.
    fn setup(
        account_id: &AccountId,
        balance: Balance,
    ) -> (Runtime, ShardTries, CryptoHash, ApplyState, impl EpochInfoProvider + use<>) {
        // `use<>`: the provider borrows nothing, but edition 2024 would otherwise
        // capture `account_id`'s lifetime and keep it borrowed for the whole test.
        let epoch_info_provider = MockEpochInfoProvider::default();
        let shard_layout = epoch_info_provider.shard_layout(&EpochId::default()).unwrap();
        let shard_uid = shard_layout.shard_uids().next().unwrap();

        let tries = TestTriesBuilder::new().build();
        let runtime = Runtime::new();
        let mut initial_state = tries.new_trie_update(shard_uid, MerkleHash::default());
        let config = RuntimeConfig::test();
        set_account(
            &mut initial_state,
            account_id.clone(),
            &Account::new_uninitialized(
                balance,
                config.fees.storage_usage_config.num_bytes_account,
                initial_nonce_value(CREATION_HEIGHT, PROTOCOL_VERSION),
            ),
        );
        initial_state.commit(StateChangeCause::InitialState);
        let trie_changes = initial_state.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, shard_uid, &mut store_update);
        store_update.commit();

        let shards_congestion_info = shard_layout
            .shard_ids()
            .map(|shard_id| (shard_id, ExtendedCongestionInfo::default()))
            .collect();
        let config_store = RuntimeConfigStore::with_one_config(config.clone());
        let apply_state = ApplyState {
            apply_reason: ApplyChunkReason::UpdateTrackedShard,
            block_height: CREATION_HEIGHT + 1,
            shard_id: shard_uid.shard_id(),
            epoch_id: Default::default(),
            epoch_height: 0,
            gas_price: GAS_PRICE,
            block_timestamp: 100,
            gas_limit: Some(Gas::from_teragas(1000)),
            random_seed: Default::default(),
            prev_block: Default::default(),
            current_protocol_version: PROTOCOL_VERSION,
            config_store: Arc::new(config_store),
            config: Arc::new(config),
            next_wasm_config: None,
            vm_generation: Default::default(),
            cache: Some(Box::new(FilesystemContractRuntimeCache::test().unwrap())),
            is_new_chunk: true,
            prev_validator_proposals: Vec::new(),
            save_receipt_to_tx: false,
            congestion_info: BlockCongestionInfo::new(shards_congestion_info),
            bandwidth_requests: BlockBandwidthRequests::empty(),
            trie_access_tracker_state: Default::default(),
            on_post_state_ready: None,
        };
        (runtime, tries, root, apply_state, epoch_info_provider)
    }

    /// The only nonce a bootstrap may carry, since the check is forced Strict.
    fn expected_nonce() -> Nonce {
        initial_nonce_value(CREATION_HEIGHT, PROTOCOL_VERSION) + 1
    }

    fn bootstrap_tx(
        signer: &Signer,
        state_init: &UniversalStateInit,
        account_id: &AccountId,
        nonce: Nonce,
        extra_actions: Vec<Action>,
    ) -> SignedTransaction {
        let mut actions = vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: state_init.to_raw(),
            deposit: Balance::ZERO,
        }))];
        actions.extend(extra_actions);
        SignedTransaction::from_actions(
            nonce,
            account_id.clone(),
            account_id.clone(),
            signer,
            actions,
            CryptoHash::default(),
        )
    }

    fn apply_txs(
        runtime: &Runtime,
        tries: &ShardTries,
        root: CryptoHash,
        apply_state: &ApplyState,
        epoch_info_provider: &impl EpochInfoProvider,
        txs: Vec<SignedTransaction>,
    ) -> (CryptoHash, Vec<ExecutionOutcomeWithId>) {
        let n = txs.len();
        let result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                apply_state,
                &[],
                SignedValidPeriodTransactions::new(txs, vec![true; n]),
                epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        let mut store_update = tries.store_update();
        let new_root =
            tries.apply_all(&result.trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();
        (new_root, result.outcomes)
    }

    /// The happy path: an account with no access key signs for itself, the state
    /// init installs its keys, and the account's pre-key nonce is consumed.
    #[test]
    fn self_signed_init_succeeds_and_consumes_nonce() {
        init_test_logger();
        let signer = signer_for("bootstrap-ok");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let (root, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(account.is_initialized(), "the state init must have run");
        // The installed key carries its own nonce from here on, so the account's
        // pre-key nonce is gone.
        assert_eq!(account.bootstrap_nonce(), None);
        assert!(
            get_access_key(&state, &account_id, &signer.public_key()).unwrap().is_some(),
            "the committed key must be installed"
        );
    }

    /// The replay this whole design exists to stop. Re-submitting the identical
    /// signed bytes after a successful init must fail: the account is
    /// initialized, so the ordinary path applies, and the installed key's nonce
    /// already exceeds the one the transaction carries.
    #[test]
    fn same_bootstrap_cannot_be_replayed() {
        init_test_logger();
        let signer = signer_for("bootstrap-replay");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, mut apply_state, epoch) =
            setup(&account_id, Balance::from_near(10));

        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let (root, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx.clone()]);
        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));

        apply_state.block_height += 1;
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);
        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidNonce { .. }
            ))
        );
    }

    /// Forced Strict means exactly one nonce is admissible. A Monotonic-looking
    /// nonce that is merely "greater than the floor" is what would leave a
    /// replay window once the installed keys take over, so it is rejected.
    #[test]
    fn only_one_nonce_is_admissible() {
        init_test_logger();
        let signer = signer_for("bootstrap-strict");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());

        for nonce in [expected_nonce() - 1, expected_nonce() + 1, expected_nonce() + 999] {
            let (runtime, tries, root, apply_state, epoch) =
                setup(&account_id, Balance::from_near(10));
            let tx = bootstrap_tx(&signer, &state_init, &account_id, nonce, vec![]);
            let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);
            assert_matches!(
                outcomes[0].outcome.status,
                ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                    InvalidTxError::InvalidNonce { .. }
                )),
                "nonce {nonce} should not be admissible",
            );
        }
    }

    /// Two bootstraps carrying the same nonce in one chunk. The first consumes
    /// it through the cached account, so the second must see the advanced value
    /// rather than a freshly read one and be rejected.
    #[test]
    fn two_bootstraps_with_one_nonce_in_chunk() {
        init_test_logger();
        let signer = signer_for("bootstrap-same-chunk");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        // Same nonce, different action lists, so they are distinct transactions
        // and in-chunk hash dedup does not hide the nonce check.
        let first = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let second = bootstrap_tx(
            &signer,
            &state_init,
            &account_id,
            expected_nonce(),
            vec![Action::Transfer(TransferAction { deposit: Balance::from_yoctonear(1) })],
        );
        let (_, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![first, second]);

        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        assert_matches!(
            outcomes[1].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidNonce { .. }
            )),
            "the second must see the nonce the first consumed"
        );
    }

    /// A bootstrap-shaped transaction carrying a gas-key nonce index. Both other
    /// verifiers assert on that discriminator, so if the branch order is ever
    /// got wrong this is a panic inside `process_transactions`, i.e. a failed
    /// chunk rather than a failed transaction.
    #[test]
    fn gas_key_nonce_index_is_not_bootstrap() {
        init_test_logger();
        let signer = signer_for("bootstrap-nonce-index");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        let tx = SignedTransaction::from_actions_v1(
            TransactionNonce::from_nonce_and_index(expected_nonce(), 0),
            account_id.clone(),
            account_id,
            &signer,
            vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            }))],
            CryptoHash::default(),
        );
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        // Not a bootstrap, so it falls through to the ordinary path and is
        // rejected for the key it does not have.
        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidAccessKeyError(_)
            ))
        );
    }

    /// A key the account id does not commit to cannot bootstrap it, even though
    /// the transaction is otherwise shaped like one. Without this the state init
    /// bytes are public, so anyone could spend the account's balance.
    #[test]
    fn uncommitted_key_cannot_bootstrap() {
        init_test_logger();
        let committed = signer_for("bootstrap-committed");
        let outsider = signer_for("bootstrap-outsider");
        let state_init = state_init_for(&[committed.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        let tx = bootstrap_tx(&outsider, &state_init, &account_id, expected_nonce(), vec![]);
        let (new_root, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidAccessKeyError(_)
            ))
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(!account.is_initialized(), "a rejected bootstrap must not install state");
        assert_eq!(
            account.bootstrap_nonce(),
            Some(initial_nonce_value(CREATION_HEIGHT, PROTOCOL_VERSION))
        );
    }

    /// A state init whose storage the account cannot stake for. The action fails
    /// and its state is rolled back, but the conversion was already charged and
    /// committed, so the nonce must be consumed all the same. Otherwise the same
    /// bytes could be resubmitted until the balance was burnt away.
    #[test]
    fn failed_init_still_consumes_nonce() {
        init_test_logger();
        let signer = signer_for("bootstrap-too-big");
        // Well past the 770-byte zero-balance exemption, so a real stake is
        // required, and more of it than the account holds.
        let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::from([(b"k".to_vec(), vec![0u8; 100_000])]),
            access_keys: BTreeSet::from([PublicKeyHandle::from(signer.public_key())]),
        });
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let balance = Balance::from_millinear(500);
        let (runtime, tries, root, mut apply_state, epoch) = setup(&account_id, balance);

        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let (root, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx.clone()]);
        // The transaction converted, so it reports a receipt id; the receipt is
        // what fails, and it has to fail on the storage stake rather than on
        // anything else, or the test would pass for the wrong reason.
        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        let receipt_outcome = outcomes
            .iter()
            .find(|outcome| matches!(outcome.outcome.status, ExecutionStatus::Failure(_)))
            .expect("the state init receipt must have failed");
        assert_matches!(
            &receipt_outcome.outcome.status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                if matches!(err.kind, ActionErrorKind::LackBalanceForState { .. }),
            "the init must fail on storage staking, not something else"
        );

        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(!account.is_initialized(), "the oversized state init must not have installed");
        assert_eq!(
            account.bootstrap_nonce(),
            Some(expected_nonce()),
            "a failed init must still consume the nonce"
        );
        assert!(account.amount() < balance, "conversion fees are charged regardless");

        // And the identical bytes are now dead.
        apply_state.block_height += 1;
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);
        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidNonce { .. }
            ))
        );
    }

    /// A self-signed state init against an account that is *already* initialized,
    /// signed with a key added later that the account id does not commit to.
    ///
    /// This is legal today and must stay legal: it is how a deposit top-up is
    /// sent, relying on the state init being idempotent. It is only reachable
    /// because the key-membership condition classifies rather than rejects, so
    /// the transaction falls through to the ordinary access-key path.
    #[test]
    fn added_key_can_still_send_idempotent_init() {
        init_test_logger();
        let committed = signer_for("idempotent-committed");
        let added = signer_for("idempotent-added");
        let state_init = state_init_for(&[committed.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        // Initialize the account, then give it a key outside the state init.
        let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
        let mut account = get_account(&state, &account_id).unwrap().unwrap();
        account.initialize().unwrap();
        set_account(&mut state, account_id.clone(), &account);
        let mut access_key = AccessKey::full_access();
        access_key.nonce = initial_nonce_value(CREATION_HEIGHT, PROTOCOL_VERSION);
        set_access_key(&mut state, account_id.clone(), added.public_key(), &access_key);
        state.commit(StateChangeCause::InitialState);
        let trie_changes = state.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        let tx = bootstrap_tx(&added, &state_init, &account_id, expected_nonce(), vec![]);
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::SuccessReceiptId(_),
            "an added key must still be able to send an idempotent state init"
        );
    }

    /// A repeated state init never tops up storage staking from its deposit, even
    /// when an earlier action in the same receipt pushed the account below its
    /// requirement. The receipt then fails at the end-of-receipt storage check
    /// and rolls back, instead of the state init quietly funding the new key.
    #[test]
    fn repeated_init_deposit_does_not_cover_other_actions_storage() {
        init_test_logger();
        let committed = signer_for("deposit-committed");
        let added = signer_for("deposit-added");
        let state_init = state_init_for(&[committed.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let deposit = Balance::from_near(1);
        // Enough to pay the deposit and fees while still meeting the storage stake,
        // but less than the stake of the keys added below.
        let slack = Balance::from_millinear(100);
        let storage_usage: u64 = 1_000_000;
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::ZERO);
        let stake =
            apply_state.config.storage_amount_per_byte().checked_mul(storage_usage.into()).unwrap();

        // An initialized account holding `added` and staking exactly for its storage.
        let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
        let mut account = get_account(&state, &account_id).unwrap().unwrap();
        account.initialize().unwrap();
        account.set_storage_usage(storage_usage);
        account.set_amount(stake.checked_add(deposit).unwrap().checked_add(slack).unwrap());
        set_account(&mut state, account_id.clone(), &account);
        let mut access_key = AccessKey::full_access();
        access_key.nonce = initial_nonce_value(CREATION_HEIGHT, PROTOCOL_VERSION);
        set_access_key(&mut state, account_id.clone(), added.public_key(), &access_key);
        state.commit(StateChangeCause::InitialState);
        let trie_changes = state.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        // Function call keys with long method name lists are the cheapest way to
        // add a lot of storage in one receipt.
        let new_keys = (0..3)
            .map(|i| SecretKey::from_seed(KeyType::ED25519, &format!("deposit-new-key-{i}")))
            .map(|secret_key| secret_key.public_key())
            .collect_vec();
        let method_names = (0..7).map(|i| format!("{i}{}", "m".repeat(249))).collect_vec();
        let mut actions = new_keys
            .iter()
            .map(|public_key| {
                Action::AddKey(Box::new(AddKeyAction {
                    public_key: public_key.clone(),
                    access_key: AccessKey {
                        nonce: 0,
                        permission: AccessKeyPermission::FunctionCall(FunctionCallPermission {
                            allowance: None,
                            receiver_id: account_id.to_string(),
                            method_names: method_names.clone(),
                        }),
                    },
                }))
            })
            .collect_vec();
        actions.push(Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: state_init.to_raw(),
            deposit,
        })));
        let tx = SignedTransaction::from_actions(
            expected_nonce(),
            account_id.clone(),
            account_id.clone(),
            &added,
            actions,
            CryptoHash::default(),
        );
        let (root, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        let receipt_outcome = outcomes
            .iter()
            .find(|outcome| matches!(outcome.outcome.status, ExecutionStatus::Failure(_)))
            .expect("the receipt must fail on the storage stake");
        assert_matches!(
            &receipt_outcome.outcome.status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                if matches!(err.kind, ActionErrorKind::LackBalanceForState { .. }),
            "the receipt must fail on storage staking, not something else"
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        assert!(
            new_keys.iter().all(|public_key| get_access_key(&state, &account_id, public_key)
                .unwrap()
                .is_none()),
            "the failed receipt must roll back the added keys"
        );
    }

    /// The funding receipt seeds the account's nonce from the height it runs at,
    /// which is what `recreated_account_rejects_old_bootstrap` rests on: a
    /// seed that ignored the height would let the old bootstrap through the second
    /// time. Every other test here writes the account straight into the trie, so
    /// this is the only one that covers the seeding itself.
    #[test]
    fn funding_transfer_seeds_nonce_from_its_height() {
        init_test_logger();
        let signer = signer_for("bootstrap-seeded");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());

        let seeded_at = |height: BlockHeight| -> Nonce {
            let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) =
                setup_runtime(
                    vec![alice_account()],
                    Balance::from_near(1_000_000),
                    Balance::ZERO,
                    Gas::from_teragas(1000),
                );
            apply_state.block_height = height;
            let receipt = Receipt::V0(ReceiptV0 {
                predecessor_id: alice_account(),
                receiver_id: account_id.clone(),
                receipt_id: CryptoHash::hash_borsh(height),
                receipt: ReceiptEnum::Action(ActionReceipt {
                    signer_id: alice_account(),
                    signer_public_key: signers[0].public_key(),
                    gas_price: GAS_PRICE,
                    output_data_receivers: vec![],
                    input_data_ids: vec![],
                    actions: vec![Action::Transfer(TransferAction {
                        deposit: Balance::from_near(1),
                    })],
                }),
            });
            let shard_uid = ShardUId::single_shard();
            let apply_result = runtime
                .apply(
                    tries.get_trie_for_shard(shard_uid, root),
                    &None,
                    &apply_state,
                    &[receipt],
                    SignedValidPeriodTransactions::empty(),
                    &epoch_info_provider,
                    Default::default(),
                )
                .unwrap();
            let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
            let state = tries.new_trie_update(shard_uid, root);
            let account = get_account(&state, &account_id).unwrap().unwrap();
            assert!(!account.is_initialized(), "a transfer alone must not initialize the account");
            account.bootstrap_nonce().expect("an uninitialized account carries the nonce")
        };

        // Never height 1, where the seed is zero and a constant matches it by
        // accident, and two heights, so no single constant fits both.
        for height in [5, 10] {
            assert_eq!(
                seeded_at(height),
                initial_nonce_value(height, PROTOCOL_VERSION),
                "the nonce must come from the height the funding receipt ran at"
            );
        }
    }

    /// Delete the account, fund the same `0u` id again, and replay the original
    /// bootstrap. This is the case the account-level nonce exists for: after a
    /// successful init the installed key's nonce would stop a replay, but a
    /// deletion takes every key row with it, so only the re-created record's own
    /// seed stands between the old signed bytes and a second execution.
    ///
    /// Recreation is always at a strictly greater height than the original
    /// creation (a transaction cannot even see the account in the chunk that
    /// created it), so the fresh seed always exceeds the consumed nonce.
    #[test]
    fn recreated_account_rejects_old_bootstrap() {
        init_test_logger();
        let signer = signer_for("bootstrap-recreated");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, mut apply_state, epoch) =
            setup(&account_id, Balance::from_near(10));

        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let (root, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx.clone()]);
        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));

        // Delete the account and fund the same id again, as a deletion followed
        // by a fresh transfer would. The new record is seeded from the later
        // height at which that transfer's receipt ran.
        let recreated_at = apply_state.block_height + 1;
        let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
        remove_account(&mut state, &account_id).unwrap();
        set_account(
            &mut state,
            account_id.clone(),
            &Account::new_uninitialized(
                Balance::from_near(10),
                apply_state.config.fees.storage_usage_config.num_bytes_account,
                initial_nonce_value(recreated_at, PROTOCOL_VERSION),
            ),
        );
        state.commit(StateChangeCause::InitialState);
        let trie_changes = state.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        apply_state.block_height = recreated_at + 1;
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);
        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidNonce { .. }
            )),
            "the re-created account must not accept the previous incarnation's bootstrap"
        );
    }

    /// Actions that need a set-up account, placed *before* the state init in a
    /// self-signed transaction. This is the halt vector the uninitialized-account
    /// guard exists for, and self-signing is what makes it reachable: the account
    /// is its own actor, so `check_actor_permissions` waves these through and only
    /// the account-state check stands between them and a setter that an
    /// uninitialized account rejects, which is a failed chunk rather than a failed
    /// action.
    ///
    /// The relayer-path versions of these are covered where the guard lives; this
    /// pins the self-signed path, which did not exist when that guard was written.
    #[test]
    fn owner_only_actions_before_init_fail_gracefully() {
        init_test_logger();
        let signer = signer_for("bootstrap-prefix");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());

        let dangerous = [
            // set_contract on an uninitialized account
            Action::DeployContract(DeployContractAction { code: vec![] }),
            Action::UseGlobalContract(Box::new(UseGlobalContractAction {
                contract_identifier: GlobalContractIdentifier::CodeHash(CryptoHash::default()),
            })),
            // set_locked on an uninitialized account
            Action::stake(Balance::from_yoctonear(1), signer.public_key()),
            // Succeeds silently without the guard, installing a key the account
            // id does not commit to and double-counting its storage.
            Action::AddKey(Box::new(AddKeyAction {
                public_key: signer.public_key(),
                access_key: AccessKey::full_access(),
            })),
        ];
        // `DeleteAccount` is deliberately absent: `DeleteActionMustBeFinal`
        // rejects it before any of this, so it cannot precede the state init.
        // As the *last* action it runs against an account the init has already
        // initialized, and on its own the transaction is not a bootstrap at all.

        for action in dangerous {
            let (runtime, tries, root, apply_state, epoch) =
                setup(&account_id, Balance::from_near(10));
            let mut actions = vec![action.clone()];
            actions.push(Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            })));
            let tx = SignedTransaction::from_actions(
                expected_nonce(),
                account_id.clone(),
                account_id.clone(),
                &signer,
                actions,
                CryptoHash::default(),
            );

            // `apply` returning Ok at all is the property under test: a
            // StorageError here would be a failed chunk, not a failed action.
            let (new_root, outcomes) =
                apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

            let receipt_outcome = outcomes
                .iter()
                .find(|o| matches!(o.outcome.status, ExecutionStatus::Failure(_)))
                .unwrap_or_else(|| panic!("expected a failed receipt for {action:?}"));
            assert_matches!(
                &receipt_outcome.outcome.status,
                ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                    if matches!(err.kind, ActionErrorKind::AccountNotInitialized { .. }),
                "expected a graceful rejection for {action:?}",
            );

            // The whole receipt rolled back, so the state init did not run.
            let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
            let account = get_account(&state, &account_id).unwrap().unwrap();
            assert!(!account.is_initialized(), "state must not be installed for {action:?}");
            assert!(
                get_access_key(&state, &account_id, &signer.public_key()).unwrap().is_none(),
                "no key may be installed for {action:?}",
            );
        }
    }

    /// The other direction: an owner-only action placed *after* the state init
    /// runs against an account the init has already initialized, so it is
    /// allowed. Actions in one receipt run in order, and the init is what flips
    /// the account, so the guard that refuses these before the init must not
    /// refuse them here.
    #[test]
    fn owner_only_actions_after_init_succeed() {
        init_test_logger();
        let signer = signer_for("bootstrap-suffix");
        let other = signer_for("bootstrap-suffix-other");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        // A key the state init does not commit to, which only an `AddKey` after
        // the init can install.
        let add_key = Action::AddKey(Box::new(AddKeyAction {
            public_key: other.public_key(),
            access_key: AccessKey::full_access(),
        }));
        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![add_key]);
        let (root, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        let receipt_outcome = outcomes
            .iter()
            .find(|outcome| !matches!(outcome.outcome.status, ExecutionStatus::SuccessReceiptId(_)))
            .expect("the state init receipt must have an outcome");
        assert_matches!(
            &receipt_outcome.outcome.status,
            ExecutionStatus::SuccessValue(_),
            "an AddKey after the init must not be refused as AccountNotInitialized"
        );

        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(account.is_initialized());
        assert!(
            get_access_key(&state, &account_id, &other.public_key()).unwrap().is_some(),
            "the added key must be installed"
        );
    }

    /// `DeleteAccount` as the final action, which `DeleteActionMustBeFinal`
    /// makes the only position it can take. The init initializes the account and
    /// the delete then removes it, both inside one receipt, so the account is
    /// gone by the end of the chunk.
    #[test]
    fn delete_after_init_removes_account() {
        init_test_logger();
        let signer = signer_for("bootstrap-then-delete");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let balance = Balance::from_near(10);
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, balance);

        // The beneficiary has to exist, otherwise the balance transfer the delete
        // sends it would come straight back as a refund.
        let beneficiary: AccountId = "beneficiary.near".parse().unwrap();
        let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
        set_account(
            &mut state,
            beneficiary.clone(),
            &Account::new(Balance::from_near(1), Balance::ZERO, AccountContract::None, 100),
        );
        state.commit(StateChangeCause::InitialState);
        let trie_changes = state.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        let delete = Action::DeleteAccount(DeleteAccountAction { beneficiary_id: beneficiary });
        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![delete]);
        let (root, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        let receipt_outcome = outcomes
            .iter()
            .find(|outcome| !matches!(outcome.outcome.status, ExecutionStatus::SuccessReceiptId(_)))
            .expect("the state init receipt must have an outcome");
        assert_matches!(
            &receipt_outcome.outcome.status,
            ExecutionStatus::SuccessValue(_),
            "initializing and then deleting in one receipt must succeed"
        );

        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        assert!(
            get_account(&state, &account_id).unwrap().is_none(),
            "the account must be gone once the delete has run"
        );
    }

    /// A committed key that was deleted after the account was initialized cannot
    /// bootstrap it again. The account id commits to the original key set
    /// forever, so without the initialized check a revoked key would be able to
    /// re-authorize itself.
    #[test]
    fn revoked_key_cannot_re_bootstrap() {
        init_test_logger();
        let signer = signer_for("bootstrap-revoked");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));

        // Initialize the account but leave it with no access key at all, as a
        // `DeleteKey` of the last committed key would.
        let mut state = tries.new_trie_update(ShardUId::single_shard(), root);
        let mut account = get_account(&state, &account_id).unwrap().unwrap();
        account.initialize().unwrap();
        set_account(&mut state, account_id.clone(), &account);
        state.commit(StateChangeCause::InitialState);
        let trie_changes = state.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidAccessKeyError(_)
            )),
            "an initialized account is never a bootstrap candidate"
        );
    }

    /// Naming somebody else's uninitialized account as the signer must not let
    /// the attacker spend its balance on their own state init. The transaction is
    /// not a bootstrap, because the state init does not derive to the signer.
    #[test]
    fn victims_account_cannot_be_named_as_signer() {
        init_test_logger();
        let attacker = signer_for("bootstrap-attacker");
        let victim_key = signer_for("bootstrap-victim");
        let attacker_init = state_init_for(&[attacker.public_key()]);
        let victim_init = state_init_for(&[victim_key.public_key()]);
        let victim_id = derive_universal_account_id(&victim_init.to_raw());
        let balance = Balance::from_near(10);
        let (runtime, tries, root, apply_state, epoch) = setup(&victim_id, balance);

        // Signed by the attacker's own key, paid for by the victim, installing
        // the attacker's state init.
        let tx = SignedTransaction::from_actions(
            expected_nonce(),
            victim_id.clone(),
            victim_id.clone(),
            &attacker,
            vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: attacker_init.to_raw(),
                deposit: Balance::ZERO,
            }))],
            CryptoHash::default(),
        );
        let (new_root, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(_))
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
        let account = get_account(&state, &victim_id).unwrap().unwrap();
        assert_eq!(account.amount(), balance, "the victim must not be charged");
        assert_eq!(
            account.bootstrap_nonce(),
            Some(initial_nonce_value(CREATION_HEIGHT, PROTOCOL_VERSION))
        );
    }

    /// Two self-signed state inits for one account, signed by two different keys
    /// the state init commits to. Only the first can ever take effect; what the
    /// second does depends on the nonce it carries, so both outcomes are pinned.
    #[test]
    fn second_key_cannot_repeat_bootstrap() {
        init_test_logger();
        let first = signer_for("two-keys-first");
        let second = signer_for("two-keys-second");
        let state_init = state_init_for(&[first.public_key(), second.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());

        // Consecutive chunks. By the time the second is converted the account is
        // initialized, so it is no longer a bootstrap: it takes the ordinary path
        // against the key the state init installed, whose nonce is seeded from
        // the execution height and so already exceeds the one it carries.
        let (runtime, tries, root, mut apply_state, epoch) =
            setup(&account_id, Balance::from_near(10));
        let tx1 = bootstrap_tx(&first, &state_init, &account_id, expected_nonce(), vec![]);
        let (root, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx1]);
        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));

        apply_state.block_height += 1;
        let tx2 = bootstrap_tx(&second, &state_init, &account_id, expected_nonce(), vec![]);
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx2]);
        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidNonce { .. }
            )),
            "the second key must not be able to repeat the bootstrap"
        );

        // Same chunk, same nonce: the account is still uninitialized when both
        // are converted, so the second is a bootstrap too, and it is the account
        // nonce the first consumed that stops it.
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));
        let tx1 = bootstrap_tx(&first, &state_init, &account_id, expected_nonce(), vec![]);
        let tx2 = bootstrap_tx(&second, &state_init, &account_id, expected_nonce(), vec![]);
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx1, tx2]);
        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        assert_matches!(
            outcomes[1].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidNonce { .. }
            ))
        );

        // Same chunk, sequential nonces: both are admitted and both are charged.
        // The second's state init is a no-op, because by the time its receipt
        // runs the first has already initialized the account. This is the
        // deliberate idempotency that lets a relayer prepend an init it is not
        // sure is needed, so it is not an error.
        let (runtime, tries, root, apply_state, epoch) = setup(&account_id, Balance::from_near(10));
        let tx1 = bootstrap_tx(&first, &state_init, &account_id, expected_nonce(), vec![]);
        let tx2 = bootstrap_tx(&second, &state_init, &account_id, expected_nonce() + 1, vec![]);
        let (new_root, outcomes) =
            apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx1, tx2]);
        assert_matches!(outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
        assert_matches!(
            outcomes[1].outcome.status,
            ExecutionStatus::SuccessReceiptId(_),
            "a sequential nonce is admissible; the init itself is idempotent"
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
        assert!(get_account(&state, &account_id).unwrap().unwrap().is_initialized());
    }

    /// An account that does not exist at all is not a bootstrap candidate: the
    /// flow requires the account to have been funded first.
    #[test]
    fn missing_account_is_not_bootstrap() {
        init_test_logger();
        let signer = signer_for("bootstrap-missing");
        let state_init = state_init_for(&[signer.public_key()]);
        let account_id = derive_universal_account_id(&state_init.to_raw());
        // Set up around a *different* account, so this one was never funded.
        let other = derive_universal_account_id(&state_init_for(&[]).to_raw());
        let (runtime, tries, root, apply_state, epoch) = setup(&other, Balance::from_near(10));

        let tx = bootstrap_tx(&signer, &state_init, &account_id, expected_nonce(), vec![]);
        let (_, outcomes) = apply_txs(&runtime, &tries, root, &apply_state, &epoch, vec![tx]);

        assert_matches!(
            outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::InvalidSignerId { .. } | InvalidTxError::SignerDoesNotExist { .. }
            ))
        );
    }

    /// A state init that decodes but is not canonical: the data keys are out of order. Valid
    /// below `CanonicalUniversalStateInit`, so a receipt carrying it can be in flight when
    /// the protocol upgrades.
    fn non_canonical_state_init() -> near_primitives::universal_state_init::RawStateInit {
        let mut bytes = vec![0u8, 0u8]; // V1, code: None
        bytes.extend_from_slice(&2u32.to_le_bytes());
        for key in [b'b', b'a'] {
            bytes.extend_from_slice(&1u32.to_le_bytes());
            bytes.push(key);
            bytes.extend_from_slice(&0u32.to_le_bytes());
        }
        bytes.extend_from_slice(&0u32.to_le_bytes()); // access_keys: empty
        near_primitives::universal_state_init::RawStateInit(bytes)
    }

    fn state_init_receipt(
        raw: near_primitives::universal_state_init::RawStateInit,
        receiver: &AccountId,
    ) -> Receipt {
        Receipt::V0(ReceiptV0 {
            predecessor_id: bob_account(),
            receiver_id: receiver.clone(),
            receipt_id: hash(b"in-flight-state-init"),
            receipt: ReceiptEnum::Action(ActionReceipt {
                signer_id: bob_account(),
                signer_public_key: PublicKey::empty(KeyType::ED25519),
                gas_price: GAS_PRICE,
                output_data_receivers: vec![],
                input_data_ids: vec![],
                actions: vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                    state_init: raw,
                    deposit: Balance::ZERO,
                }))],
            }),
        })
    }

    /// Applies one chunk with `receipts` as the incoming receipts. Returns the new root, the
    /// outcomes, and how many receipts were left delayed. The congestion info of the result
    /// is carried into `apply_state`, as the next chunk would see it.
    fn apply_receipts(
        runtime: &Runtime,
        tries: &ShardTries,
        root: CryptoHash,
        apply_state: &mut ApplyState,
        epoch_info_provider: &impl EpochInfoProvider,
        receipts: &[Receipt],
    ) -> (CryptoHash, Vec<ExecutionOutcomeWithId>, u64) {
        let result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                apply_state,
                receipts,
                SignedValidPeriodTransactions::empty(),
                epoch_info_provider,
                Default::default(),
            )
            .expect("an in-flight receipt must never fail the chunk");
        let new_root = commit_apply_result(&result, apply_state, tries, ShardUId::single_shard());
        (new_root, result.outcomes, result.delayed_receipts_count)
    }

    fn at_protocol_version(apply_state: &mut ApplyState, version: ProtocolVersion) {
        apply_state.current_protocol_version = version;
        let config = RuntimeConfig::test_protocol_version(version);
        set_config(apply_state, Arc::new(config));
    }

    fn assert_malformed_state_init(outcomes: &[ExecutionOutcomeWithId]) {
        assert_matches!(
            &outcomes[0].outcome.status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
                kind: ActionErrorKind::MalformedUniversalStateInit,
                ..
            }))
        );
    }

    /// A non-canonical receipt created under the old rules arrives as an incoming receipt
    /// in the first block of the new ones. It passes validation like any existing receipt,
    /// and its action fails, so nothing halts the chunk and nothing gets installed.
    #[test]
    fn in_flight_non_canonical_state_init_fails_the_action_when_incoming() {
        init_test_logger();
        let raw = non_canonical_state_init();
        let account_id = derive_universal_account_id(&raw);
        let (runtime, tries, root, mut apply_state, epoch) =
            setup(&account_id, Balance::from_near(10));
        at_protocol_version(
            &mut apply_state,
            ProtocolFeature::CanonicalUniversalStateInit.protocol_version(),
        );

        let receipt = state_init_receipt(raw, &account_id);
        let (root, outcomes, _) =
            apply_receipts(&runtime, &tries, root, &mut apply_state, &epoch, &[receipt]);

        assert_malformed_state_init(&outcomes);
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(!account.is_initialized(), "nothing may be installed");
    }
}

/// A relayer creating a `0u` account from nothing: the transfer that funds the
/// account is also what creates it, so the rest of the batch runs against an
/// account nobody had to set up first.
///
/// This is the one implicit kind whose creating transfer may be followed by other
/// actions, so most of these tests are about what such a batch still may *not*
/// do. They run at the `Runtime::apply` level to keep the receipt's action list
/// exact.
mod relayer_funded_state_init {
    use super::*;
    use near_crypto::PublicKeyHandle;
    use near_primitives::action::UniversalStateInitAction;
    use near_primitives::universal_state_init::{UniversalStateInit, UniversalStateInitV1};
    use near_primitives::utils::{
        derive_eth_implicit_account_id, derive_near_implicit_account_id,
        derive_universal_account_id,
    };
    use std::collections::{BTreeMap, BTreeSet};

    fn funding() -> Balance {
        Balance::from_near(5)
    }

    /// What the relayer starts with, so a test can check the funding came out of
    /// its balance rather than out of nowhere.
    fn relayer_start() -> Balance {
        Balance::from_near(100)
    }

    fn state_init_for(keys: &[PublicKey]) -> UniversalStateInit {
        UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys: keys.iter().cloned().map(PublicKeyHandle::from).collect::<BTreeSet<_>>(),
        })
    }

    fn state_init_action(state_init: &UniversalStateInit) -> Action {
        Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: state_init.to_raw(),
            deposit: Balance::ZERO,
        }))
    }

    fn add_key_action(public_key: &PublicKey) -> Action {
        Action::AddKey(Box::new(AddKeyAction {
            public_key: public_key.clone(),
            access_key: AccessKey::full_access(),
        }))
    }

    /// Apply one relayer-signed transaction of `actions` addressed to `receiver`
    /// and drain the receipts it produces, handing back the state it all left
    /// behind. The signer is not the receiver, so the action receipt is buffered
    /// rather than local and only runs in the round after the transaction.
    fn apply_relayer_batch(
        receiver: &AccountId,
        actions: Vec<Action>,
    ) -> (ShardTries, CryptoHash, Vec<ExecutionOutcomeWithId>) {
        let (runtime, tries, mut root, mut apply_state, signers, epoch) = setup_runtime(
            vec![alice_account()],
            relayer_start(),
            Balance::ZERO,
            Gas::from_teragas(1000),
        );
        let shard_uid = ShardUId::single_shard();
        let tx = SignedTransaction::from_actions(
            1,
            alice_account(),
            receiver.clone(),
            &signers[0],
            actions,
            CryptoHash::default(),
        );

        let mut outcomes = vec![];
        let mut incoming = vec![];
        let mut settled = false;
        // The relayer is not the receiver, so the action receipt is buffered rather
        // than run locally: round 0 converts the transaction, round 1 runs the
        // batch, round 2 delivers the refunds. The fourth is slack, and the loop
        // exits as soon as nothing is left in flight.
        for round in 0..4 {
            let result = runtime
                .apply(
                    tries.get_trie_for_shard(shard_uid, root),
                    &None,
                    &apply_state,
                    &incoming,
                    if round == 0 {
                        SignedValidPeriodTransactions::new(vec![tx.clone()], vec![true])
                    } else {
                        SignedValidPeriodTransactions::empty()
                    },
                    &epoch,
                    Default::default(),
                )
                .unwrap();
            let delayed = result.delayed_receipts_count;
            root = commit_apply_result(&result, &mut apply_state, &tries, shard_uid);
            outcomes.extend(result.outcomes);
            incoming = result.outgoing_receipts;
            apply_state.block_height += 1;
            if round > 0 && incoming.is_empty() && delayed == 0 {
                settled = true;
                break;
            }
        }
        // Every assertion downstream reads the state the cascade left behind, so a
        // run that stopped with a receipt still queued would be measuring a
        // half-finished one, and could mask a failure or invent one.
        assert!(settled, "receipt cascade did not settle within the round budget");
        (tries, root, outcomes)
    }

    /// The outcome of the action receipt the batch ran as, looked up by the id the
    /// transaction's own outcome points at. Taking the first outcome that is not a
    /// `SuccessReceiptId` would be ambiguous: a refund receipt is an ordinary action
    /// receipt and gets a full outcome of its own, with status `SuccessValue`.
    fn receipt_outcome(outcomes: &[ExecutionOutcomeWithId]) -> &ExecutionOutcome {
        let receipt_id = outcomes
            .iter()
            .find_map(|outcome| match outcome.outcome.status {
                ExecutionStatus::SuccessReceiptId(receipt_id) => Some(receipt_id),
                _ => None,
            })
            .expect("the transaction must produce an action receipt");
        outcomes
            .iter()
            .find(|outcome| outcome.id == receipt_id)
            .map(|outcome| &outcome.outcome)
            .expect("the action receipt must have an outcome")
    }

    /// The flow this relaxation is for: one relayer-signed transaction brings a
    /// `0u` account into existence, funds it, and installs the state its id is
    /// the hash of.
    #[test]
    fn batch_creates_funds_and_initializes_account() {
        init_test_logger();
        let key = SecretKey::from_seed(KeyType::ED25519, "relayer-funded").public_key();
        let state_init = state_init_for(from_ref(&key));
        let account_id = derive_universal_account_id(&state_init.to_raw());

        let (tries, root, outcomes) = apply_relayer_batch(
            &account_id,
            vec![
                Action::Transfer(TransferAction { deposit: funding() }),
                state_init_action(&state_init),
            ],
        );

        assert_matches!(receipt_outcome(&outcomes).status, ExecutionStatus::SuccessValue(_));
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(account.is_initialized(), "the batched state init must have run");
        assert_eq!(account.amount(), funding(), "the transfer that created it must also fund it");
        assert!(
            get_access_key(&state, &account_id, &key).unwrap().is_some(),
            "the committed key must be installed",
        );
        let relayer = get_account(&state, &alice_account()).unwrap().unwrap();
        assert!(
            relayer.amount() <= relayer_start().saturating_sub(funding()),
            "the funding must leave the relayer's balance, not appear out of nowhere",
        );
    }

    /// A lone transfer still creates a `0u` account, uninitialized. The relaxation
    /// only adds a case, so the shape that worked before must keep working, and
    /// this is the only test here that pins the `is_the_only_action` term.
    #[test]
    fn lone_transfer_creates_universal_account() {
        init_test_logger();
        let key = SecretKey::from_seed(KeyType::ED25519, "lone-transfer").public_key();
        let account_id = derive_universal_account_id(&state_init_for(from_ref(&key)).to_raw());

        let (tries, root, outcomes) = apply_relayer_batch(
            &account_id,
            vec![Action::Transfer(TransferAction { deposit: funding() })],
        );

        assert_matches!(receipt_outcome(&outcomes).status, ExecutionStatus::SuccessValue(_));
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let account = get_account(&state, &account_id).unwrap().unwrap();
        assert!(!account.is_initialized(), "a transfer alone must not install any state");
        assert_eq!(account.amount(), funding());
    }

    /// The relaxation is about implicit ids, not about account creation in general:
    /// a transfer to a name that does not exist must still fail, however lonely it
    /// is. Pins the `is_implicit` term of the gate.
    #[test]
    fn lone_transfer_may_not_create_named_account() {
        init_test_logger();
        let account_id: AccountId = "not-there.near".parse().unwrap();

        let (tries, root, outcomes) = apply_relayer_batch(
            &account_id,
            vec![Action::Transfer(TransferAction { deposit: funding() })],
        );

        assert_matches!(
            &receipt_outcome(&outcomes).status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                if matches!(err.kind, ActionErrorKind::AccountDoesNotExist { .. }),
            "a transfer must never create a named account",
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        assert!(get_account(&state, &account_id).unwrap().is_none());
    }

    /// The trap the `is_the_only_action` gate used to close. The state init lifts
    /// the uninitialized guard, so the only thing between a relayer and somebody
    /// else's `0u` address is `actor_id`: creating the account must leave it
    /// pointing at the relayer. Without that, a relayer could add a key the id
    /// does not commit to, or delete the account and take its balance.
    #[test]
    fn batch_may_not_take_over_account_it_creates() {
        init_test_logger();
        let owner = SecretKey::from_seed(KeyType::ED25519, "rightful-owner").public_key();
        let relayer_key = SecretKey::from_seed(KeyType::ED25519, "relayer-hijack").public_key();
        let state_init = state_init_for(&[owner]);
        let account_id = derive_universal_account_id(&state_init.to_raw());

        let takeovers = [
            add_key_action(&relayer_key),
            // Last position is the only one `DeleteActionMustBeFinal` allows,
            // and it is where the account is already initialized.
            Action::DeleteAccount(DeleteAccountAction { beneficiary_id: alice_account() }),
        ];

        for takeover in takeovers {
            let (tries, root, outcomes) = apply_relayer_batch(
                &account_id,
                vec![
                    Action::Transfer(TransferAction { deposit: funding() }),
                    state_init_action(&state_init),
                    takeover.clone(),
                ],
            );

            assert_matches!(
                &receipt_outcome(&outcomes).status,
                ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                    if matches!(err.kind, ActionErrorKind::ActorNoPermission { .. }),
                "a relayer must not inherit the authority of the account it created ({takeover:?})",
            );
            // The receipt rolled back, so not even the account survives.
            let state = tries.new_trie_update(ShardUId::single_shard(), root);
            assert!(get_account(&state, &account_id).unwrap().is_none());
        }
    }

    /// Without a state init in front of it, the account the transfer creates is
    /// uninitialized, which is inert for everything but its own init and a further
    /// transfer.
    #[test]
    fn owner_only_action_without_init_is_refused() {
        init_test_logger();
        let key = SecretKey::from_seed(KeyType::ED25519, "no-init-first").public_key();
        let account_id = derive_universal_account_id(&state_init_for(from_ref(&key)).to_raw());

        let (tries, root, outcomes) = apply_relayer_batch(
            &account_id,
            vec![Action::Transfer(TransferAction { deposit: funding() }), add_key_action(&key)],
        );

        assert_matches!(
            &receipt_outcome(&outcomes).status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                if matches!(err.kind, ActionErrorKind::AccountNotInitialized { .. }),
            "an uninitialized account must stay inert for an owner-only action",
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        assert!(get_account(&state, &account_id).unwrap().is_none());
    }

    /// The relaxation is for `0u` ids only. Every other implicit kind is fully
    /// usable the moment it exists, so a transfer that creates one still has to
    /// be the whole receipt: the batch does not create the account at all, which
    /// leaves nothing for the actions after it to take over.
    ///
    /// Stable behaviour rather than a universal-accounts one, so the two tests
    /// below run at every protocol version.
    fn assert_batch_may_not_create(account_id: &AccountId, key: &PublicKey) {
        let (tries, root, outcomes) = apply_relayer_batch(
            account_id,
            vec![Action::Transfer(TransferAction { deposit: funding() }), add_key_action(key)],
        );

        assert_matches!(
            &receipt_outcome(&outcomes).status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                if matches!(err.kind, ActionErrorKind::AccountDoesNotExist { .. }),
            "a batched transfer must not create {account_id}",
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        assert!(get_account(&state, account_id).unwrap().is_none());
    }

    #[test]
    fn batch_may_not_create_near_implicit_account() {
        init_test_logger();
        let key = SecretKey::from_seed(KeyType::ED25519, "near-implicit").public_key();
        assert_batch_may_not_create(
            &derive_near_implicit_account_id(key.unwrap_as_ed25519()),
            &key,
        );
    }

    #[test]
    fn batch_may_not_create_eth_implicit_account() {
        init_test_logger();
        let key = SecretKey::from_seed(KeyType::SECP256K1, "eth-implicit").public_key();
        assert_batch_may_not_create(
            &derive_eth_implicit_account_id(key.unwrap_as_secp256k1()),
            &key,
        );
    }

    /// The other half of the old gate, untouched by the relaxation: refunds are
    /// free, so they must not create an account, a `0u` one included.
    #[test]
    fn refund_may_not_create_universal_account() {
        init_test_logger();
        let key = SecretKey::from_seed(KeyType::ED25519, "refund-target").public_key();
        let account_id = derive_universal_account_id(&state_init_for(&[key]).to_raw());
        let (runtime, tries, root, apply_state, _signers, epoch) = setup_runtime(
            vec![alice_account()],
            Balance::from_near(100),
            Balance::ZERO,
            Gas::from_teragas(1000),
        );

        let result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                &apply_state,
                from_ref(&Receipt::new_balance_refund(&account_id, funding(), PROTOCOL_VERSION)),
                SignedValidPeriodTransactions::empty(),
                &epoch,
                Default::default(),
            )
            .unwrap();
        let mut store_update = tries.store_update();
        let new_root =
            tries.apply_all(&result.trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();

        // Assert on the reason, not just the absence: without this the test would
        // also pass if the refund receipt were dropped instead of refused.
        let [outcome] = &result.outcomes[..] else {
            panic!("the refund receipt must produce exactly one outcome, got {:?}", result.outcomes)
        };
        assert_matches!(
            &outcome.outcome.status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(err))
                if matches!(err.kind, ActionErrorKind::AccountDoesNotExist { .. }),
            "a refund to a missing `0u` id must fail with AccountDoesNotExist",
        );
        let state = tries.new_trie_update(ShardUId::single_shard(), new_root);
        assert!(
            get_account(&state, &account_id).unwrap().is_none(),
            "a refund must not bring a `0u` account into existence",
        );
    }
}

/// The worst state-init receipt validation accepts must not reserve a meaningful
/// share of the shard's entire outgoing congestion budget.
///
/// Sized as the worst case a transaction can produce, which is all three limits
/// at once: `max_actions_per_receipt` state-init actions, their entries summing
/// to `max_state_init_entries`, padded out to `max_transaction_size`. Spreading
/// the entries across the whole action budget is what a per-action limit failed
/// to bound, so the receipt is validated here too: the bound is only meaningful
/// for a receipt that would actually be admitted.
#[test]
fn worst_accepted_state_init_receipt_stays_within_the_outgoing_congestion_cap() {
    let config = RuntimeConfigStore::for_chain_id("mainnet").get_config(PROTOCOL_VERSION).clone();
    let limits = &config.wasm_config.limit_config;
    let cap = config.congestion_control_config.max_congestion_outgoing_gas;
    let copies = usize::try_from(limits.max_actions_per_receipt).unwrap();
    let entries_per_action = limits.max_state_init_entries / copies as u64;

    // One of the entries carries the padding, so the count stays exact.
    let state_init = |pad: usize| {
        let mut data: BTreeMap<Vec<u8>, Vec<u8>> =
            (0..entries_per_action - 1).map(|i| (i.to_le_bytes().to_vec(), Vec::new())).collect();
        data.insert(b"pad".to_vec(), vec![0u8; pad]);
        assert_eq!(data.len() as u64, entries_per_action, "entries per action must be exact");
        DeterministicAccountStateInit::V1(DeterministicAccountStateInitV1 {
            code: GlobalContractIdentifier::AccountId("ft.near".parse().unwrap()),
            data,
        })
    };
    // Pad each action until the actions together fill a whole transaction.
    let per_action_budget = usize::try_from(limits.max_transaction_size).unwrap() / copies;
    let pad = per_action_budget - borsh::object_length(&state_init(0)).unwrap();
    let state_init = state_init(pad);
    let payload_len = borsh::object_length(&state_init).unwrap();
    assert!(
        payload_len * copies <= usize::try_from(limits.max_transaction_size).unwrap(),
        "the actions together must fit one transaction",
    );

    // Every action in a receipt shares its receiver and a state init has to
    // derive to it, so the copies are necessarily byte identical.
    let receiver_id = derive_near_deterministic_account_id(&state_init);
    let actions = (0..copies)
        .map(|_| {
            Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                state_init: state_init.clone(),
                deposit: Balance::ZERO,
            }))
        })
        .collect_vec();
    let total_entries = entries_per_action * copies as u64;
    assert_eq!(total_entries, limits.max_state_init_entries, "must sit at the entry limit");
    crate::action_validation::validate_actions(limits, &actions, &receiver_id, PROTOCOL_VERSION)
        .expect("the worst case has to be one validation actually accepts");

    let receipt = Receipt::V0(ReceiptV0 {
        predecessor_id: alice_account(),
        receiver_id,
        receipt_id: CryptoHash::default(),
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: alice_account(),
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price: GAS_PRICE,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions,
        }),
    });

    // The same bound for a key-bearing universal payload. Keys are the denser of
    // the two: `add_full_access_key` exec is 101.765 Ggas against 200 Ggas for an
    // entry, but a key is 33 wire bytes against an entry's minimum of 9, and the
    // key cap is lower.
    let keys_per_action = limits.max_universal_state_init_keys / copies as u64;
    let universal = {
        let access_keys = (0..keys_per_action)
            .map(|i| SecretKey::from_seed(KeyType::ED25519, &format!("cap-{i}")))
            .map(|key| PublicKeyHandle::from(key.public_key()))
            .collect::<BTreeSet<_>>();
        assert_eq!(access_keys.len() as u64, keys_per_action, "seeds must give distinct keys");
        UniversalStateInit::V1(UniversalStateInitV1 {
            code: None,
            data: BTreeMap::new(),
            access_keys,
        })
    };
    let universal_receiver = universal.derive_account_id();
    let universal_actions = (0..copies)
        .map(|_| {
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: universal.to_raw(),
                deposit: Balance::ZERO,
            }))
        })
        .collect_vec();
    crate::action_validation::validate_actions(
        limits,
        &universal_actions,
        &universal_receiver,
        PROTOCOL_VERSION,
    )
    .expect("the key-bearing worst case has to be one validation accepts");
    let universal_receipt = Receipt::V0(ReceiptV0 {
        predecessor_id: alice_account(),
        receiver_id: universal_receiver,
        receipt_id: CryptoHash::default(),
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: alice_account(),
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price: GAS_PRICE,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: universal_actions,
        }),
    });
    let universal_congestion_gas =
        compute_receipt_congestion_gas(&universal_receipt, &config).unwrap();
    println!(
        "[state init] {copies} actions x {keys_per_action} keys ({} total) reserve \
         {universal_congestion_gas} of congestion, {:.2}% of the {cap} whole-shard cap",
        copies as u64 * keys_per_action,
        100.0 * universal_congestion_gas.as_gas() as f64 / cap.as_gas() as f64,
    );
    assert!(
        universal_congestion_gas.as_gas() * 5 < cap.as_gas(),
        "a key-bearing state-init receipt reserves {universal_congestion_gas}, over a fifth of \
         the whole-shard outgoing cap of {cap}"
    );

    let congestion_gas = compute_receipt_congestion_gas(&receipt, &config).unwrap();
    println!(
        "[state init] {copies} actions x {entries_per_action} entries ({total_entries} total) in \
         {} B reserve {congestion_gas} of congestion, {:.2}% of the {cap} whole-shard cap",
        payload_len * copies,
        100.0 * congestion_gas.as_gas() as f64 / cap.as_gas() as f64,
    );
    assert!(
        congestion_gas < cap,
        "one state-init receipt reserves {congestion_gas} of congestion, against a whole-shard \
         outgoing cap of {cap}"
    );
    // A single receipt taking a large share of the shard's whole budget is the
    // problem itself, not just exceeding it. The dominant term here is the
    // per-action base fee, bounded by `max_actions_per_receipt`, rather than the
    // entries. If this trips, reconsider the limits rather than the assertion.
    assert!(
        congestion_gas.as_gas() * 5 < cap.as_gas(),
        "one state-init receipt reserves {congestion_gas}, over a fifth of the whole-shard \
         outgoing cap of {cap}"
    );
}

#[test]
fn test_re_added_key_replays_tx_before_raise_initial_access_key_nonce() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version =
        ProtocolFeature::RaiseInitialAccessKeyNonce.protocol_version() - 1;
    let shard_uid = ShardUId::single_shard();
    let signer = &signers[0];

    // Setup: a tx whose nonce is in the top nonce band of height 10, which deletes
    // and re-adds its own signing key.
    let height = 10;
    let tx = SignedTransaction::from_actions(
        (height - 1) * AccessKey::ACCESS_KEY_NONCE_RANGE_MULTIPLIER + 1,
        alice_account(),
        alice_account(),
        signer.as_ref(),
        vec![
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: signer.public_key() })),
            Action::AddKey(Box::new(AddKeyAction {
                public_key: signer.public_key(),
                access_key: AccessKey::full_access(),
            })),
        ],
        CryptoHash::default(),
    );

    // Apply: the tx and its local receipt both run at height 10.
    apply_state.block_height = height;
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![tx.clone()], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    assert_eq!(apply_result.outcomes[0].id, tx.get_hash());
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
    assert_matches!(apply_result.outcomes[1].outcome.status, ExecutionStatus::SuccessValue(_));

    // Check: the re-added key starts at `(height - 1) * 1e6`, below the tx nonce.
    let key = get_access_key(
        &tries.new_trie_update(shard_uid, root),
        &alice_account(),
        &signer.public_key(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(key.nonce, (height - 1) * AccessKey::ACCESS_KEY_NONCE_RANGE_MULTIPLIER);

    // Check: the same signed tx is accepted again at height 11, so two
    // executed transactions share one hash.
    apply_state.block_height = height + 1;
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![tx.clone()], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(apply_result.outcomes[0].id, tx.get_hash());
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
}

#[test]
fn test_re_added_key_rejects_replayed_tx() {
    let (runtime, tries, root, mut apply_state, signers, epoch_info_provider) = setup_runtime(
        vec![alice_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let shard_uid = ShardUId::single_shard();
    let signer = &signers[0];

    // Setup: a tx whose nonce is in the top nonce band of height 10, which deletes
    // and re-adds its own signing key.
    let height = 10;
    let tx = SignedTransaction::from_actions(
        (height - 1) * AccessKey::ACCESS_KEY_NONCE_RANGE_MULTIPLIER + 1,
        alice_account(),
        alice_account(),
        signer.as_ref(),
        vec![
            Action::DeleteKey(Box::new(DeleteKeyAction { public_key: signer.public_key() })),
            Action::AddKey(Box::new(AddKeyAction {
                public_key: signer.public_key(),
                access_key: AccessKey::full_access(),
            })),
        ],
        CryptoHash::default(),
    );

    // Apply: the tx and its local receipt both run at height 10.
    apply_state.block_height = height;
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![tx.clone()], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    assert_eq!(apply_result.outcomes[0].id, tx.get_hash());
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessReceiptId(_));
    assert_matches!(apply_result.outcomes[1].outcome.status, ExecutionStatus::SuccessValue(_));

    // Check: the re-added key starts at `height * 1e6 - 1`, above every nonce
    // a tx executed at or before height 10 can have.
    let key = get_access_key(
        &tries.new_trie_update(shard_uid, root),
        &alice_account(),
        &signer.public_key(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(key.nonce, height * AccessKey::ACCESS_KEY_NONCE_RANGE_MULTIPLIER - 1);

    // Check: the same signed tx is rejected at height 11.
    apply_state.block_height = height + 1;
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(shard_uid, root),
            &None,
            &apply_state,
            &[],
            SignedValidPeriodTransactions::new(vec![tx.clone()], vec![true]),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    assert_eq!(apply_result.outcomes[0].id, tx.get_hash());
    assert_matches!(
        apply_result.outcomes[0].outcome.status,
        ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
            InvalidTxError::InvalidNonce { .. }
        ))
    );
}

/// The version that creates the receipts of the `PinReceiptFees` tests.
const PINNED_CREATION_VERSION: ProtocolVersion = ProtocolFeature::PinReceiptFees.protocol_version();
/// The version that executes the receipts of the `PinReceiptFees` tests.
const PINNED_EXECUTION_VERSION: ProtocolVersion = PINNED_CREATION_VERSION + 1;

/// Applies `receipts` and `transactions` at `version`, whose config is
/// `new_config`, while `old_config` is the config of all versions before it.
fn apply_with_configs(
    version: ProtocolVersion,
    old_config: RuntimeConfig,
    new_config: RuntimeConfig,
    receipts: &[Receipt],
    transactions: Vec<SignedTransaction>,
) -> ApplyResult {
    let (runtime, tries, root, mut apply_state, _signers, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    let old_config = Arc::new(old_config);
    let new_config = Arc::new(new_config);
    let configs = BTreeMap::from([(0, old_config), (version, Arc::clone(&new_config))]);
    apply_state.config_store = Arc::new(RuntimeConfigStore::new_custom(configs));
    apply_state.config = new_config;
    apply_state.current_protocol_version = version;
    let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
    let validity_check_results = vec![true; transactions.len()];
    let transactions = SignedValidPeriodTransactions::new(transactions, validity_check_results);
    runtime
        .apply(
            trie,
            &None,
            &apply_state,
            receipts,
            transactions,
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap()
}

/// Applies `receipts` and `transactions` at `version`, whose execution fee of
/// `cost` is `factor` times the one of all versions before it.
fn apply_with_exec_fee_factor(
    version: ProtocolVersion,
    cost: ActionCosts,
    factor: u64,
    receipts: &[Receipt],
    transactions: Vec<SignedTransaction>,
) -> ApplyResult {
    let old_config = RuntimeConfig::test();
    let mut new_config = RuntimeConfig::test();
    let fees = Arc::make_mut(&mut new_config.fees);
    let fee = &mut fees.action_fees[cost];
    let old_execution_gas = fee.exec_fee().gas;
    let new_execution_gas = old_execution_gas.checked_mul(factor).unwrap();
    fee.execution = FeeComponent::Gas(new_execution_gas);
    apply_with_configs(version, old_config, new_config, receipts, transactions)
}

/// A receipt from alice to bob created at `PINNED_CREATION_VERSION`.
fn pinned_receipt(gas_price: Balance, actions: Vec<Action>) -> Receipt {
    let signer_public_key = PublicKey::empty(KeyType::ED25519);
    let action_receipt = ActionReceiptV3 {
        signer_id: alice_account(),
        refund_to: None,
        authorization_context: AuthorizationContext::AccessKey(signer_public_key),
        gas_price,
        creation_protocol_version: CreationProtocolVersion(PINNED_CREATION_VERSION),
        output_data_receivers: vec![],
        input_data_ids: vec![],
        actions,
    };
    let receipt = ReceiptEnum::ActionV3(action_receipt);
    Receipt::V0(ReceiptV0 {
        predecessor_id: alice_account(),
        receiver_id: bob_account(),
        receipt_id: hash(b"pinned"),
        receipt,
    })
}

/// Applies `receipt` after the execution fee of `cost` changed by `factor`
/// since it was created. Returns its outcome and the total amount of the
/// refunds it produced.
fn apply_pinned_receipt(
    receipt: &Receipt,
    cost: ActionCosts,
    factor: u64,
) -> (ExecutionOutcome, Balance) {
    let receipts = from_ref(receipt);
    let apply_result =
        apply_with_exec_fee_factor(PINNED_EXECUTION_VERSION, cost, factor, receipts, vec![]);
    let outcome = apply_result
        .outcomes
        .into_iter()
        .find(|outcome| outcome.id == *receipt.receipt_id())
        .unwrap()
        .outcome;
    let mut refund = Balance::ZERO;
    for outgoing_receipt in &apply_result.outgoing_receipts {
        if outgoing_receipt.predecessor_id().is_system() {
            let deposit = refund_deposit(outgoing_receipt);
            refund = refund.checked_add(deposit).unwrap();
        }
    }
    (outcome, refund)
}

/// The deposit of `refund`, a balance refund receipt.
fn refund_deposit(refund: &Receipt) -> Balance {
    let actions = match refund.receipt() {
        ReceiptEnum::Action(ActionReceipt { actions, .. })
        | ReceiptEnum::ActionV3(ActionReceiptV3 { actions, .. }) => actions,
        receipt => panic!("expected a refund, got {receipt:?}"),
    };
    match actions.as_slice() {
        [Action::Transfer(TransferAction { deposit })] => *deposit,
        actions => panic!("expected a refund, got {actions:?}"),
    }
}

/// A transfer of 1 yoctoNEAR.
fn transfer() -> Action {
    let deposit = Balance::from_yoctonear(1);
    Action::Transfer(TransferAction { deposit })
}

/// Create a receipt that will fail to execute. Verify that the refunds are
/// based on the creation fee, not the increased fee.
#[test]
fn test_pin_receipt_fees_failed_receipt() {
    // Alice can't delete a key of bob, so the transfers don't execute.
    let public_key = PublicKey::empty(KeyType::ED25519);
    let delete_key = Action::DeleteKey(Box::new(DeleteKeyAction { public_key }));
    let mut actions = vec![delete_key];
    actions.extend(vec![transfer(); 10]);
    let receipt = pinned_receipt(GAS_PRICE, actions);
    let (unchanged, unchanged_refund) = apply_pinned_receipt(&receipt, ActionCosts::transfer, 1);
    let (increased, increased_refund) = apply_pinned_receipt(&receipt, ActionCosts::transfer, 3);
    assert_matches!(increased.status, ExecutionStatus::Failure(_));
    assert_eq!(increased_refund, unchanged_refund);
    assert_eq!(increased.gas_burnt, unchanged.gas_burnt);
    assert_eq!(increased.tokens_burnt, unchanged.tokens_burnt);
}

/// The executed transfers burn the gas of the fee the receipt was funded with, so that only the
/// purchased gas is refunded the difference between the purchase and the burn price. Their
/// compute is priced with the current fee.
#[test]
fn test_pin_receipt_fees_successful_receipt() {
    let purchase_price = GAS_PRICE.checked_mul(2).unwrap();
    let receipt = pinned_receipt(purchase_price, vec![transfer(); 10]);
    let (unchanged, unchanged_refund) = apply_pinned_receipt(&receipt, ActionCosts::transfer, 1);
    let (increased, increased_refund) = apply_pinned_receipt(&receipt, ActionCosts::transfer, 3);
    assert_matches!(increased.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(increased_refund, unchanged_refund);
    assert_eq!(increased.gas_burnt, unchanged.gas_burnt);
    assert_eq!(increased.tokens_burnt, unchanged.tokens_burnt);
    let unchanged_compute_usage = unchanged.compute_usage.unwrap();
    let increased_compute_usage = increased.compute_usage.unwrap();
    assert!(increased_compute_usage > unchanged_compute_usage);
}

/// The refund of a receipt that creates an account is reduced by the account
/// creation charge, net of the `CreateAccount` execution fee that was burnt.
/// The charge is computed with the creation config too, so a change of that
/// fee changes neither the refund nor the tokens burnt.
#[test]
fn test_pin_receipt_fees_account_creation() {
    // Purchased at the minimum price, which covers creating an account.
    let purchase_price = RuntimeConfig::test().min_gas_purchase_price;
    let create_account = Action::CreateAccount(CreateAccountAction {});
    let deposit = Balance::from_near(1);
    let actions = vec![create_account, Action::Transfer(TransferAction { deposit })];
    let mut receipt = pinned_receipt(purchase_price, actions);
    receipt.set_receiver_id("new.alice.near".parse().unwrap());
    let create_account_cost = ActionCosts::create_account;
    let (unchanged, unchanged_refund) = apply_pinned_receipt(&receipt, create_account_cost, 1);
    let (increased, increased_refund) = apply_pinned_receipt(&receipt, create_account_cost, 3);
    assert_matches!(increased.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(increased_refund, unchanged_refund);
    assert_eq!(increased.gas_burnt, unchanged.gas_burnt);
    assert_eq!(increased.tokens_burnt, unchanged.tokens_burnt);
}

/// The relayer of a meta transaction prepaid the static fees of the inner actions when its
/// receipt was created. Its receipt forwards them at the fees of that version, and the receipt of
/// the inner actions records the same creation version, so that it is priced with them too.
#[test]
fn test_pin_receipt_fees_delegate_action() {
    let signer = InMemorySigner::test_signer(&alice_account());
    let inner_transfer = NonDelegateAction::try_from(transfer()).unwrap();
    let delegate_action = DelegateAction {
        sender_id: alice_account(),
        receiver_id: bob_account(),
        actions: vec![inner_transfer; 10],
        nonce: 2,
        max_block_height: 10000,
        public_key: signer.public_key(),
    };
    let delegate_action_hash = delegate_action.get_nep461_hash();
    let signature = signer.sign(delegate_action_hash.as_bytes());
    let signed_delegate_action = SignedDelegateAction { signature, delegate_action };
    let delegate = Action::Delegate(Box::new(signed_delegate_action));
    let mut receipt = pinned_receipt(GAS_PRICE, vec![delegate]);
    receipt.set_receiver_id(alice_account());

    let receipts = from_ref(&receipt);
    let transfer_cost = ActionCosts::transfer;
    let version = PINNED_EXECUTION_VERSION;
    let unchanged = apply_with_exec_fee_factor(version, transfer_cost, 1, receipts, vec![]);
    let increased = apply_with_exec_fee_factor(version, transfer_cost, 3, receipts, vec![]);
    assert_eq!(increased.outgoing_receipts, unchanged.outgoing_receipts);
    let inner_receipt = increased
        .outgoing_receipts
        .iter()
        .find(|receipt| receipt.receiver_id() == &bob_account())
        .unwrap();
    assert_matches!(
        inner_receipt.receipt(),
        ReceiptEnum::ActionV3(ActionReceiptV3 {
            creation_protocol_version: CreationProtocolVersion(PINNED_CREATION_VERSION),
            ..
        })
    );
    let unchanged_outcome = &unchanged.outcomes[0].outcome;
    let increased_outcome = &increased.outcomes[0].outcome;
    assert_matches!(increased_outcome.status, ExecutionStatus::SuccessValue(_));
    assert_eq!(increased_outcome.gas_burnt, unchanged_outcome.gas_burnt);
    assert_eq!(increased_outcome.tokens_burnt, unchanged_outcome.tokens_burnt);
}

/// Converts a transfer from alice to bob to a receipt at `version`.
fn converted_receipt(version: ProtocolVersion) -> Receipt {
    let signer = InMemorySigner::test_signer(&alice_account());
    let transaction = SignedTransaction::send_money(
        1,
        alice_account(),
        bob_account(),
        &signer,
        Balance::from_yoctonear(1),
        CryptoHash::default(),
    );
    let apply_result =
        apply_with_exec_fee_factor(version, ActionCosts::transfer, 1, &[], vec![transaction]);
    let [receipt] = apply_result.outgoing_receipts.as_slice() else {
        panic!("expected one receipt, got {:?}", apply_result.outgoing_receipts);
    };
    receipt.clone()
}

/// A transaction is converted to a receipt that records the current version, from
/// `PinReceiptFees` on.
#[test]
fn test_pin_receipt_fees_transaction_records_creation_version() {
    let legacy_receipt = converted_receipt(PINNED_CREATION_VERSION - 1);
    assert_matches!(legacy_receipt.receipt(), ReceiptEnum::Action(_));
    let receipt = converted_receipt(PINNED_CREATION_VERSION);
    assert_matches!(
        receipt.receipt(),
        ReceiptEnum::ActionV3(ActionReceiptV3 {
            creation_protocol_version: CreationProtocolVersion(PINNED_CREATION_VERSION),
            ..
        })
    );
}

/// A receipt created while `universal_accounts` was off priced its transfer to
/// a `0u` id as a plain transfer. When it executes with `universal_accounts`
/// on, the transfer creates the account, and the account creation charge is
/// capped by the refund of the burnt gas.
#[test]
fn test_pin_receipt_fees_universal_accounts_turned_on() {
    let mut old_config = RuntimeConfig::test();
    let mut old_wasm_config = old_config.wasm_config.as_ref().clone();
    old_wasm_config.universal_accounts = false;
    old_config.wasm_config = Arc::new(old_wasm_config);
    let new_config = RuntimeConfig::test();
    assert!(new_config.wasm_config.universal_accounts);

    // Purchased at the minimum price, which covers creating an account.
    let purchase_price = new_config.min_gas_purchase_price;
    let deposit = Balance::from_near(1);
    let actions = vec![Action::Transfer(TransferAction { deposit })];
    let mut receipt = pinned_receipt(purchase_price, actions);
    // cspell:disable-next-line
    let universal_account = "0u1kajgpx8a97y8ap8y03pvt8kbm2p2cn9k5h17bgw1wa21j88865g";
    receipt.set_receiver_id(universal_account.parse().unwrap());

    let receipts = from_ref(&receipt);
    let apply_result =
        apply_with_configs(PINNED_EXECUTION_VERSION, old_config, new_config, receipts, vec![]);
    let outcome = &apply_result.outcomes[0].outcome;
    assert_matches!(outcome.status, ExecutionStatus::SuccessValue(_));
}

/// External calls that carry a universal account's state init.
mod ecc_state_init {
    use super::*;
    use crate::verifier::ecc_cost_for_account;
    use near_primitives::action::GlobalContractIdentifier;
    use near_primitives::universal_state_init::{
        RawStateInit, UniversalStateInit, UniversalStateInitV1,
    };
    use near_primitives::utils::derive_universal_account_id;
    use std::collections::{BTreeMap, BTreeSet};

    /// A global contract whose reserved method accepts a call when `accepts`, and refuses it
    /// otherwise.
    fn code(accepts: bool) -> ContractCode {
        let body = if accepts { "" } else { "unreachable" };
        let wat = format!(
            r#"(module (memory (export "memory") 1) (func (export "{ECC_METHOD_NAME}") {body}))"#
        );
        ContractCode::new(near_test_contracts::wat_contract(&wat), None)
    }

    /// A state init with one storage entry, and `code` as the account's contract.
    fn state_init(code: Option<&ContractCode>) -> RawStateInit {
        UniversalStateInit::V1(UniversalStateInitV1 {
            code: code.map(|code| GlobalContractIdentifier::CodeHash(*code.hash())),
            data: BTreeMap::from([(b"k".to_vec(), b"v".to_vec())]),
            access_keys: BTreeSet::new(),
        })
        .to_raw()
    }

    /// Deploys `code` as a global contract and creates the account `state_init` derives to, funded
    /// and not initialized, as a transfer to its address leaves it.
    fn setup(
        code: &ContractCode,
        state_init: &RawStateInit,
    ) -> (Runtime, ShardTries, CryptoHash, ApplyState, MockEpochInfoProvider, AccountId) {
        let (runtime, tries, root, apply_state, _, epoch_info_provider) = setup_runtime(
            vec![alice_account()],
            Balance::from_near(1_000),
            Balance::ZERO,
            Gas::from_teragas(1000),
        );
        let account_id = derive_universal_account_id(state_init);
        let mut state_update = tries.new_trie_update(ShardUId::single_shard(), root);
        let code_key = TrieKey::GlobalContractCode {
            identifier: GlobalContractCodeIdentifier::CodeHash(*code.hash()),
        };
        state_update.set(code_key, code.code().to_vec());
        let account = Account::new_uninitialized(
            Balance::from_near(10),
            apply_state.config.fees.storage_usage_config.num_bytes_account,
            initial_nonce_value(1, PROTOCOL_VERSION),
        );
        set_account(&mut state_update, account_id.clone(), &account);
        state_update.commit(StateChangeCause::InitialState);
        let trie_changes = state_update.finalize().unwrap().trie_changes;
        let mut store_update = tries.store_update();
        let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
        store_update.commit();
        (runtime, tries, root, apply_state, epoch_info_provider, account_id)
    }

    fn account(tries: &ShardTries, root: CryptoHash, account_id: &AccountId) -> Account {
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        get_account(&state, account_id).unwrap().unwrap()
    }

    /// The value that `state_init` writes under the key `k`, if it is in the state.
    fn installed_data(
        tries: &ShardTries,
        root: CryptoHash,
        account_id: &AccountId,
    ) -> Option<Vec<u8>> {
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        let key = TrieKey::ContractData { account_id: account_id.clone(), key: b"k".to_vec() };
        state.get(&key, AccessOptions::DEFAULT).unwrap()
    }

    /// Applies a chunk with `ecc` alone, and returns the new root and the call's outcome.
    fn apply_ecc(
        runtime: &Runtime,
        tries: &ShardTries,
        root: CryptoHash,
        apply_state: &ApplyState,
        epoch_info_provider: &dyn EpochInfoProvider,
        ecc: EccTransaction,
    ) -> (CryptoHash, ExecutionOutcomeWithId) {
        let (root, result) = apply_envelopes_and_commit(
            runtime,
            tries,
            root,
            apply_state,
            vec![ecc.into()],
            epoch_info_provider,
        );
        let [outcome] = result.outcomes.as_slice() else { panic!("{:?}", result.outcomes) };
        (root, outcome.clone())
    }

    /// The first call to an uninitialized account installs its state init and runs the code the
    /// init names, under the unique id of the same call without the state init.
    #[test]
    fn test_ecc_installs_state_init() {
        let code = code(true);
        let init = state_init(Some(&code));
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![], Some(init));
        let without_init = EccTransaction::new(account_id.clone(), vec![]);

        let (root, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

        assert_eq!(outcome.outcome.status, ExecutionStatus::SuccessValue(vec![]));
        let id = create_ecc_outcome_id(without_init.hash(), apply_state.block_height);
        assert_eq!(outcome.id, id);
        let account = account(&tries, root, &account_id);
        assert!(account.is_initialized());
        assert_eq!(account.contract().into_owned(), AccountContract::Global(*code.hash()));
        let data_key = TrieKey::ContractData { account_id, key: b"k".to_vec() };
        let state = tries.new_trie_update(ShardUId::single_shard(), root);
        assert_eq!(state.get(&data_key, AccessOptions::DEFAULT).unwrap(), Some(b"v".to_vec()));
    }

    /// A call the contract refuses rolls the install back, and nobody pays.
    #[test]
    fn test_refused_ecc_rolls_state_init_back() {
        let code = code(false);
        let init = state_init(Some(&code));
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let before = account(&tries, root, &account_id);
        let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![], Some(init));

        let (root, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

        // The installed code ran and refused the call.
        assert_matches!(
            outcome.outcome.status,
            ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
                index: Some(0),
                kind: ActionErrorKind::FunctionCallError(FunctionCallError::ExecutionError(_)),
            }))
        );
        assert_eq!(outcome.outcome.tokens_burnt, Balance::ZERO);
        assert_eq!(account(&tries, root, &account_id), before);
        assert_eq!(installed_data(&tries, root, &account_id), None);
    }

    /// A state init that installs no code leaves the call nothing to run, so it is refused and the
    /// install rolled back.
    #[test]
    fn test_ecc_state_init_without_code_rolled_back() {
        let code = code(true);
        let init = state_init(None);
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let before = account(&tries, root, &account_id);
        let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![], Some(init));

        let (root, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

        let error = InvalidTxError::ContractNotFound { contract_id: account_id.clone() };
        assert_eq!(outcome.outcome.status, ExecutionStatus::Failure(error.into()));
        assert_eq!(account(&tries, root, &account_id), before);
        assert_eq!(installed_data(&tries, root, &account_id), None);
    }

    /// A call to an uninitialized account without a state init has nothing to run.
    #[test]
    fn test_ecc_without_state_init_to_uninitialized_account() {
        let code = code(true);
        let init = state_init(Some(&code));
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let ecc = EccTransaction::new(account_id.clone(), vec![]);

        let (_, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

        let error = InvalidTxError::ContractNotFound { contract_id: account_id };
        assert_eq!(outcome.outcome.status, ExecutionStatus::Failure(error.into()));
    }

    /// A state init sent to an initialized account is ignored: the call runs, changes nothing a
    /// state init would, and costs what the call without it costs.
    #[test]
    fn test_ecc_state_init_on_initialized_account_is_ignored() {
        let code = code(true);
        let init = state_init(Some(&code));
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let install =
            EccTransaction::new_with_state_init(account_id.clone(), vec![0], Some(init.clone()));
        let (mut root, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, install);
        let install_cost = outcome.outcome.tokens_burnt;
        let before = account(&tries, root, &account_id);
        assert!(before.is_initialized());

        // Each call applies on top of the state the one before it left.
        let mut tokens_burnt = vec![];
        for (payload, init) in [(1, Some(init.clone())), (2, None)] {
            let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![payload], init);
            let (after_root, outcome) =
                apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);
            root = after_root;
            assert_eq!(outcome.outcome.status, ExecutionStatus::SuccessValue(vec![]));
            let after = account(&tries, root, &account_id);
            assert_eq!(after.contract(), before.contract());
            assert_eq!(after.storage_usage(), before.storage_usage());
            tokens_burnt.push(outcome.outcome.tokens_burnt);
        }
        assert_eq!(tokens_burnt[0], tokens_burnt[1]);
        // The installing call paid the fees of a self-addressed `UniversalStateInit` action on top,
        // less the account creation fee that the transfer creating the account paid.
        let action = Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: init,
            deposit: Balance::ZERO,
        }));
        let config = &apply_state.config;
        let action_fee = total_send_fees(config, true, from_ref(&action), &account_id)
            .unwrap()
            .checked_add_result(exec_fee(config, &action, &account_id).unwrap())
            .unwrap();
        let create_account = config.fees.fee(ActionCosts::create_account);
        let creation =
            create_account.send_fee(true).gas.checked_add(create_account.exec_fee().gas).unwrap();
        let install_fee = action_fee.gas.checked_sub(creation).unwrap();
        let action_cost = safe_gas_to_balance(apply_state.gas_price, install_fee).unwrap();
        assert_eq!(install_cost, tokens_burnt[1].checked_add(action_cost).unwrap());
    }

    /// A chunk with two copies of one call is invalid. If one reaches apply anyway, apply skips the
    /// second copy with no outcome, since both copies share a unique id.
    #[test]
    fn test_ecc_copies_with_and_without_state_init_in_one_chunk() {
        let code = code(true);
        let init = state_init(Some(&code));
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let with_init = EccTransaction::new_with_state_init(account_id, vec![], Some(init));
        let without_init = with_init.without_state_init();

        let (_, result) = apply_envelopes_and_commit(
            &runtime,
            &tries,
            root,
            &apply_state,
            vec![with_init.into(), without_init.clone().into()],
            &epoch_info_provider,
        );

        let [outcome] = result.outcomes.as_slice() else { panic!("{:?}", result.outcomes) };
        let unique_id = create_ecc_outcome_id(without_init.hash(), apply_state.block_height);
        assert_eq!(outcome.id, unique_id);
        assert_eq!(outcome.outcome.status, ExecutionStatus::SuccessValue(vec![]));
    }

    /// The producer's dry run of a call with a state init ends as apply does, the install accepted,
    /// refused or skipped, and it says whether the call installed the state init.
    #[test]
    fn test_dry_run_ecc_with_state_init_matches_apply() {
        for (name, accepts, initialized) in
            [("installed", true, false), ("refused", false, false), ("ignored", true, true)]
        {
            let code = code(accepts);
            let init = state_init(Some(&code));
            let (runtime, tries, mut root, apply_state, epoch_info_provider, account_id) =
                setup(&code, &init);
            if initialized {
                let install = EccTransaction::new_with_state_init(
                    account_id.clone(),
                    vec![],
                    Some(init.clone()),
                );
                root =
                    apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, install)
                        .0;
                assert!(account(&tries, root, &account_id).is_initialized(), "{name}");
            }
            let before = account(&tries, root, &account_id);
            let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![1], Some(init));

            let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
            let mut state = TrieUpdate::new(trie.recording_reads_new_recorder());
            let context = EccDryRunContext {
                shard_id: apply_state.shard_id,
                epoch_id: apply_state.epoch_id,
                protocol_version: apply_state.current_protocol_version,
                config: Arc::clone(&apply_state.config),
                config_store: Arc::clone(&apply_state.config_store),
                vm_generation: apply_state.vm_generation,
                gas_price: apply_state.gas_price,
                prev_block: apply_state.prev_block.clone(),
                cache: None,
                apply_reason: ApplyChunkReason::UpdateTrackedShard,
            };
            let mut external_calls = ExternalCallsInChunk::new(&apply_state.config, None);
            let dry_run = dry_run_external_call(
                &mut state,
                context,
                &epoch_info_provider,
                &mut external_calls,
                None,
                &ecc,
            )
            .unwrap();
            let (root, outcome) =
                apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

            let after = account(&tries, root, &account_id);
            match dry_run {
                EccDryRun::Accepted { account, gas_burnt, compute_usage, installed_state_init } => {
                    assert!(accepts, "{name}");
                    assert_eq!(installed_state_init, !initialized, "{name}");
                    assert_matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_));
                    assert_eq!(outcome.outcome.gas_burnt, gas_burnt, "{name}");
                    assert_eq!(outcome.outcome.compute_usage, Some(compute_usage), "{name}");
                    assert_eq!(after, account, "{name}");
                }
                EccDryRun::Refused(error) => {
                    assert!(!accepts, "{name}");
                    assert_eq!(outcome.outcome.status, ExecutionStatus::Failure(error), "{name}");
                    assert_eq!(after, before, "{name}");
                }
                EccDryRun::Deferred => panic!("unexpected deferral: {name}"),
            }
        }
    }

    /// A call whose fees, its state init's included, pass the gas budget of a call can never run.
    /// It is refused, funded or not, and counts no more compute than a call within the budget.
    #[test]
    fn test_ecc_state_init_fees_past_call_budget_refused() {
        let code = code(true);
        // 1_900 two-byte keys with empty values: the call fits `max_external_call_size`, and the
        // fees of its state init, about 400 Tgas, are far past `max_gas_burnt_external`.
        let data = (0..1_900u16).map(|key| (key.to_be_bytes().to_vec(), vec![])).collect();
        let init = UniversalStateInit::V1(UniversalStateInitV1 {
            code: Some(GlobalContractIdentifier::CodeHash(*code.hash())),
            data,
            access_keys: BTreeSet::new(),
        })
        .to_raw();
        for (name, balance) in
            [("funded", Balance::from_near(10)), ("unfunded", Balance::from_yoctonear(1))]
        {
            let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
                setup(&code, &init);
            let mut state_update = tries.new_trie_update(ShardUId::single_shard(), root);
            let mut before = get_account(&state_update, &account_id).unwrap().unwrap();
            before.set_amount(balance);
            set_account(&mut state_update, account_id.clone(), &before);
            state_update.commit(StateChangeCause::InitialState);
            let trie_changes = state_update.finalize().unwrap().trie_changes;
            let mut store_update = tries.store_update();
            let root = tries.apply_all(&trie_changes, ShardUId::single_shard(), &mut store_update);
            store_update.commit();
            let ecc =
                EccTransaction::new_with_state_init(account_id.clone(), vec![], Some(init.clone()));
            let config = &apply_state.config;
            let budget = config.wasm_config.limit_config.max_gas_burnt_external;
            let cost =
                ecc_cost_for_account(config, &ecc, Some(&before), apply_state.gas_price).unwrap();
            assert!(ecc.get_size() <= config.external_calls_config.max_call_size, "{name}");
            assert!(cost.gas_burnt > budget, "{name}");

            let (root, outcome) =
                apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

            assert_matches!(outcome.outcome.status, ExecutionStatus::Failure(_), "{name}");
            assert_eq!(outcome.outcome.tokens_burnt, Balance::ZERO, "{name}");
            assert_eq!(account(&tries, root, &account_id), before, "{name}");
            let compute = outcome.outcome.compute_usage.unwrap();
            assert!(
                compute <= budget.as_gas(),
                "{name}: the refusal counts {compute} compute, past the call budget of {budget}"
            );
        }
    }

    /// A call whose fees fit the gas budget only without the account creation fee runs: the
    /// transfer that created the account paid that fee.
    #[test]
    fn test_ecc_state_init_without_account_creation_fee() {
        let code = code(true);
        // 70 two-byte keys with empty values.
        let data = (0..70u16).map(|key| (key.to_be_bytes().to_vec(), vec![])).collect();
        let init = UniversalStateInit::V1(UniversalStateInitV1 {
            code: Some(GlobalContractIdentifier::CodeHash(*code.hash())),
            data,
            access_keys: BTreeSet::new(),
        })
        .to_raw();
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        let state_update = tries.new_trie_update(ShardUId::single_shard(), root);
        let before = get_account(&state_update, &account_id).unwrap().unwrap();
        let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![], Some(init));
        let config = &apply_state.config;
        let budget = config.wasm_config.limit_config.max_gas_burnt_external;
        let cost =
            ecc_cost_for_account(config, &ecc, Some(&before), apply_state.gas_price).unwrap();
        let create_account = config.fees.fee(ActionCosts::create_account);
        let creation =
            create_account.send_fee(true).gas.checked_add(create_account.exec_fee().gas).unwrap();
        // Setup: the fees fit the budget, and with the account creation fee they would pass it.
        assert!(cost.gas_burnt < budget);
        assert!(cost.gas_burnt.checked_add(creation).unwrap() > budget);

        let (root, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

        assert_matches!(outcome.outcome.status, ExecutionStatus::SuccessValue(_));
        assert!(account(&tries, root, &account_id).amount() < before.amount());
    }

    /// The dry run refuses a call whose state init derives to another account, as apply does.
    #[test]
    fn test_dry_run_ecc_refuses_state_init_for_another_account() {
        let code = code(true);
        let init = state_init(Some(&code));
        let (runtime, tries, root, apply_state, epoch_info_provider, account_id) =
            setup(&code, &init);
        // The same contract with other data derives to another account, and accepts the call if
        // installed.
        let other_init = UniversalStateInit::V1(UniversalStateInitV1 {
            code: Some(GlobalContractIdentifier::CodeHash(*code.hash())),
            data: BTreeMap::from([(b"k".to_vec(), b"w".to_vec())]),
            access_keys: BTreeSet::new(),
        })
        .to_raw();
        assert_ne!(derive_universal_account_id(&other_init), account_id);
        let before = account(&tries, root, &account_id);
        let ecc = EccTransaction::new_with_state_init(account_id.clone(), vec![], Some(other_init));

        let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
        let mut state = TrieUpdate::new(trie.recording_reads_new_recorder());
        let context = EccDryRunContext {
            shard_id: apply_state.shard_id,
            epoch_id: apply_state.epoch_id,
            protocol_version: apply_state.current_protocol_version,
            config: Arc::clone(&apply_state.config),
            config_store: Arc::clone(&apply_state.config_store),
            vm_generation: apply_state.vm_generation,
            gas_price: apply_state.gas_price,
            prev_block: apply_state.prev_block.clone(),
            cache: None,
            apply_reason: ApplyChunkReason::UpdateTrackedShard,
        };
        let mut external_calls = ExternalCallsInChunk::new(&apply_state.config, None);
        let dry_run = dry_run_external_call(
            &mut state,
            context,
            &epoch_info_provider,
            &mut external_calls,
            None,
            &ecc,
        )
        .unwrap();
        let (root, outcome) =
            apply_ecc(&runtime, &tries, root, &apply_state, &epoch_info_provider, ecc);

        assert_matches!(
            &outcome.outcome.status,
            ExecutionStatus::Failure(TxExecutionError::InvalidTxError(
                InvalidTxError::ActionsValidation(
                    ActionsValidationError::InvalidUniversalStateInitReceiver { .. }
                )
            ))
        );
        assert_eq!(account(&tries, root, &account_id), before);
        let EccDryRun::Refused(error) = dry_run else { panic!("{dry_run:?}") };
        assert_eq!(outcome.outcome.status, ExecutionStatus::Failure(error));
    }
}

/// An applied external call counts as accepted, as its VM error when its run failed, and
/// otherwise as the kind of its refusal.
#[test]
fn test_external_call_verdict() {
    let accepted = ExecutionStatus::SuccessValue(vec![]);
    assert_eq!(external_call_verdict(&accepted, None), "accepted");
    let contract_id = "alice.near".parse().unwrap();
    let not_found = InvalidTxError::ContractNotFound { contract_id };
    let refused = ExecutionStatus::Failure(not_found.into());
    assert_eq!(external_call_verdict(&refused, None), "ContractNotFound");
    let run_failure = FunctionCallError::ExecutionError("GasExceeded".to_string());
    let kind = ActionErrorKind::FunctionCallError(run_failure);
    let failed_run = ExecutionStatus::Failure(ActionError { index: Some(0), kind }.into());
    assert_eq!(external_call_verdict(&failed_run, Some("GasExceeded")), "GasExceeded");
    assert_eq!(external_call_verdict(&failed_run, None), "FunctionCallError");
}

/// The characters an account id may hold, and one of them for each high nibble they have.
const ACCOUNT_ID_CHARS: &[u8] = b"-._0123456789abcdefghijklmnopqrstuvwxyz";
const ONE_CHAR_PER_HIGH_NIBBLE: &[u8] = b"-0_ap";

/// Named accounts that share the account's first `2 + k` characters and differ at the next one,
/// for each `k` below `positions`, enough to fill the trie branches along the account's path.
fn accounts_sharing_prefix(account: &AccountId, positions: usize) -> Vec<AccountId> {
    let account = account.as_str();
    let mut accounts = vec![];
    for position in 2..2 + positions {
        let own = account.as_bytes()[position];
        for &c in ACCOUNT_ID_CHARS {
            let fills_path = (c >> 4) == (own >> 4) || ONE_CHAR_PER_HIGH_NIBBLE.contains(&c);
            if c == own || !fills_path {
                continue;
            }
            accounts
                .push(format!("{}{}x.a.near", &account[..position], c as char).parse().unwrap());
        }
    }
    accounts
}

/// An ECC that writes one key of a universal account whose storage sits deep in the trie is
/// accepted.
#[test]
fn test_ecc_accepted_with_deep_storage_path() {
    let account = derive_universal_account_id(&RawStateInit(b"deep storage account".to_vec()));
    let (runtime, tries, root, apply_state, _, epoch_info_provider) =
        setup_ecc_contracts(vec![EccContractSetup {
            account_id: account.clone(),
            code: ecc_accepting_contract(),
            amount: Balance::from_near(1_000),
            locked: Balance::ZERO,
        }]);
    let mut root = set_contract_data(&tries, root, &account, [(ECC_KEY.to_vec(), vec![1])]);
    // Every character of a universal account id after its `0u` prefix.
    for other in accounts_sharing_prefix(&account, account.len() - 2) {
        root = set_contract_data(&tries, root, &other, [(ECC_KEY.to_vec(), vec![1])]);
    }

    // Setup: the path to the account's key takes more than half of a call's recording budget.
    let trie = tries.get_trie_for_shard(ShardUId::single_shard(), root);
    let trie = trie.recording_reads_new_recorder();
    let key = TrieKey::ContractData { account_id: account.clone(), key: ECC_KEY.to_vec() };
    let lookup = KeyLookupMode::MemOrFlatOrTrie;
    assert!(
        trie.get_optimized_ref(&key.to_vec(), lookup, AccessOptions::DEFAULT).unwrap().is_some()
    );
    let budget = apply_state.config.external_calls_config.max_call_recorded_size;
    assert!(trie.recorded_storage_size() > budget / 2, "{}", trie.recorded_storage_size());

    let ecc = EccTransaction::new(account, ECC_PAYLOAD.to_vec());
    let (_, apply_result) = apply_envelopes_and_commit(
        &runtime,
        &tries,
        root,
        &apply_state,
        vec![ecc.into()],
        &epoch_info_provider,
    );
    assert_matches!(apply_result.outcomes[0].outcome.status, ExecutionStatus::SuccessValue(_));
}

/// Action receipts for `alice` that each wait on `DATA_IDS` new data ids, with ids and data ids
/// derived from `tag`.
fn postponed_receipts(tag: &str, count: usize) -> Vec<Receipt> {
    const DATA_IDS: usize = 128;
    (0..count)
        .map(|i| {
            action_receipt_awaiting(
                alice_account(),
                hash(format!("{tag}-receipt-{i}").as_bytes()),
                (0..DATA_IDS).map(|j| hash(format!("{tag}-data-{i}-{j}").as_bytes())).collect(),
            )
        })
        .collect()
}

/// Sets up a runtime whose state holds `seeded` postponed receipts under `alice`.
fn setup_postponed_receipts_state(
    seeded: usize,
) -> (Runtime, ShardTries, CryptoHash, ApplyState, MockEpochInfoProvider) {
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    for batch in postponed_receipts("seed", seeded).chunks(256) {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                &apply_state,
                batch,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root =
            commit_apply_result(&apply_result, &mut apply_state, &tries, ShardUId::single_shard());
    }
    (runtime, tries, root, apply_state, epoch_info_provider)
}

#[test]
fn test_postponed_receipts_within_storage_proof_soft_limit() {
    // Setup: many rows pending under `alice`, so each new row needs a deep trie path.
    let (runtime, tries, root, mut apply_state, epoch_info_provider) =
        setup_postponed_receipts_state(256);
    // Reduced storage proof limit, so 100 receipts are enough to pass it.
    let soft_limit: usize = 400_000;
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = soft_limit as u64;
    apply_state.config = Arc::new(runtime_config);
    let incoming = postponed_receipts("incoming", 100);
    let apply_incoming = |apply_state: &ApplyState| {
        runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_with_proof_size_limit(soft_limit as u64),
                &None,
                apply_state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };
    let proof_size = |apply_result: &ApplyResult| {
        let PartialState::TrieValues(values) = &apply_result.proof.as_ref().unwrap().nodes;
        values.iter().map(|value| value.len()).sum::<usize>()
    };
    let feature_version = ProtocolFeature::ReadDataDependencyKeysBeforeWrite.protocol_version();

    // The last receipt runs past the soft limit. One receipt writes 128 rows, about 20 KB of
    // proof.
    let max_proof = soft_limit + 30_000;

    // Apply before the feature: the rows are written without a read.
    apply_state.current_protocol_version = feature_version - 1;
    let apply_result = apply_incoming(&apply_state);
    // Check: the limit misses the rows, so no receipt is delayed and the proof goes well past it.
    assert_eq!(apply_result.delayed_receipts_count, 0);
    assert!(proof_size(&apply_result) > max_proof);

    // Apply with the feature: each key is read before it is written.
    apply_state.current_protocol_version = feature_version;
    let apply_result = apply_incoming(&apply_state);
    // Check: the chunk stops at the soft limit and delays the rest.
    assert!(apply_result.delayed_receipts_count > 0);
    assert!(proof_size(&apply_result) <= max_proof);
}

#[test]
fn test_single_input_postponed_receipts_within_storage_proof_soft_limit() {
    // Setup: many receipts pending under `alice`, each waiting on one data id, so the three rows
    // of a new postponed receipt need deep trie paths of similar size.
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let receipts_for = |tag: &str, count: usize| {
        (0..count)
            .map(|i| {
                action_receipt_awaiting(
                    alice_account(),
                    hash(format!("{tag}-receipt-{i}").as_bytes()),
                    vec![hash(format!("{tag}-data-{i}").as_bytes())],
                )
            })
            .collect_vec()
    };
    for batch in receipts_for("stored", 32768).chunks(1024) {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                &apply_state,
                batch,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root =
            commit_apply_result(&apply_result, &mut apply_state, &tries, ShardUId::single_shard());
    }
    // Reduced storage proof limit, so the incoming receipts are enough to pass it.
    let soft_limit: usize = 400_000;
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = soft_limit as u64;
    apply_state.config = Arc::new(runtime_config);
    let incoming = receipts_for("incoming", 8192);
    let apply_incoming = |apply_state: &ApplyState| {
        runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_with_proof_size_limit(soft_limit as u64),
                &None,
                apply_state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };
    let proof_size = |apply_result: &ApplyResult| {
        let PartialState::TrieValues(values) = &apply_result.proof.as_ref().unwrap().nodes;
        values.iter().map(|value| value.len()).sum::<usize>()
    };
    let feature_version = ProtocolFeature::ReadDataDependencyKeysBeforeWrite.protocol_version();

    // The last receipt runs past the soft limit, by a few hundred bytes for its three rows.
    let max_proof = soft_limit + 5_000;

    // Apply before the feature: the three rows are written without a read.
    apply_state.current_protocol_version = feature_version - 1;
    let apply_result = apply_incoming(&apply_state);
    // Check: the limit misses the rows, so the recorded proof goes well past it.
    assert!(proof_size(&apply_result) > max_proof);

    // Apply with the feature: each key is read before it is written.
    apply_state.current_protocol_version = feature_version;
    let apply_result = apply_incoming(&apply_state);
    // Check: the chunk stops at the soft limit and delays the rest.
    assert!(apply_result.delayed_receipts_count > 0);
    assert!(proof_size(&apply_result) <= max_proof);
}

#[test]
fn test_received_data_within_storage_proof_soft_limit() {
    // Setup: many receipts pending under `alice`, each waiting on 128 data ids, and the data of
    // `stored_ids` of each already stored, so new data rows need deep trie paths.
    let seeded = 256;
    let stored_ids = 0..32;
    let incoming_ids = 32..40;
    let (runtime, tries, mut root, mut apply_state, epoch_info_provider) =
        setup_postponed_receipts_state(seeded);
    let data_for = |ids: Range<usize>| {
        (0..seeded)
            .flat_map(|i| ids.clone().map(move |j| (i, j)))
            .map(|(i, j)| {
                promise_data_receipt(
                    alice_account(),
                    hash(format!("seed-data-{i}-{j}").as_bytes()),
                    0,
                )
            })
            .collect_vec()
    };
    for batch in data_for(stored_ids).chunks(1024) {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                &apply_state,
                batch,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root =
            commit_apply_result(&apply_result, &mut apply_state, &tries, ShardUId::single_shard());
    }
    // Reduced storage proof limit, so the incoming data is enough to pass it.
    let soft_limit: usize = 400_000;
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = soft_limit as u64;
    apply_state.config = Arc::new(runtime_config);
    // Each receipt still waits on other ids, so the incoming data stays stored.
    let incoming = data_for(incoming_ids);
    let apply_incoming = |apply_state: &ApplyState| {
        runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_with_proof_size_limit(soft_limit as u64),
                &None,
                apply_state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };
    let proof_size = |apply_result: &ApplyResult| {
        let PartialState::TrieValues(values) = &apply_result.proof.as_ref().unwrap().nodes;
        values.iter().map(|value| value.len()).sum::<usize>()
    };
    let feature_version = ProtocolFeature::ReadDataDependencyKeysBeforeWrite.protocol_version();

    // The last receipt runs past the soft limit. Finalize also records ~21 B per
    // processed receipt for its `PostponedReceiptId` removal: about 10 KB for ~450.
    let max_proof = soft_limit + 20_000;

    // Apply before the feature: the data rows are written without a read.
    apply_state.current_protocol_version = feature_version - 1;
    let apply_result = apply_incoming(&apply_state);
    // Check: the limit misses the data rows, so the recorded proof goes well past it.
    assert!(proof_size(&apply_result) > max_proof);

    // Apply with the feature: each `ReceivedData` key is read before it is written.
    apply_state.current_protocol_version = feature_version;
    let apply_result = apply_incoming(&apply_state);
    // Check: the chunk stops at the soft limit and delays the rest.
    assert!(apply_result.delayed_receipts_count > 0);
    assert!(proof_size(&apply_result) <= max_proof);
}

#[test]
fn test_promise_resume_data_within_storage_proof_soft_limit() {
    // Setup: many rows of received data under `alice`, so each new data row needs a deep trie
    // path, and one yielded receipt under `alice` per incoming resume.
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let resumes = 2048;
    let yield_data_id = |i: usize| hash(format!("yield-data-{i}").as_bytes());
    let stored_data = (0..8192).map(|i| {
        promise_data_receipt(alice_account(), hash(format!("stored-data-{i}").as_bytes()), 0)
    });
    let yields = (0..resumes).map(|i| {
        promise_yield_receipt(
            alice_account(),
            hash(format!("yield-{i}").as_bytes()),
            yield_data_id(i),
        )
    });
    for batch in stored_data.chain(yields).collect_vec().chunks(1024) {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                &apply_state,
                batch,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root =
            commit_apply_result(&apply_result, &mut apply_state, &tries, ShardUId::single_shard());
    }
    // Reduced storage proof limit, so the incoming resumes are enough to pass it.
    let soft_limit: usize = 400_000;
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = soft_limit as u64;
    apply_state.config = Arc::new(runtime_config);
    let incoming = (0..resumes)
        .map(|i| {
            promise_resume_receipt(
                alice_account(),
                hash(format!("resume-{i}").as_bytes()),
                yield_data_id(i),
            )
        })
        .collect_vec();
    let apply_incoming = |apply_state: &ApplyState| {
        runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_with_proof_size_limit(soft_limit as u64),
                &None,
                apply_state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };
    let proof_size = |apply_result: &ApplyResult| {
        let PartialState::TrieValues(values) = &apply_result.proof.as_ref().unwrap().nodes;
        values.iter().map(|value| value.len()).sum::<usize>()
    };
    let feature_version = ProtocolFeature::ReadDataDependencyKeysBeforeWrite.protocol_version();

    // The last receipt runs past the soft limit. Finalize also records ~20 B per
    // processed resume for its removals: about 12 KB for ~600.
    let max_proof = soft_limit + 20_000;

    // Apply before the feature: each resume writes its data row without a read.
    apply_state.current_protocol_version = feature_version - 1;
    let apply_result = apply_incoming(&apply_state);
    // Check: the limit misses the data rows, so the recorded proof goes well past it.
    assert!(proof_size(&apply_result) > max_proof);

    // Apply with the feature: each `ReceivedData` key is read before it is written.
    apply_state.current_protocol_version = feature_version;
    let apply_result = apply_incoming(&apply_state);
    // Check: the chunk stops at the soft limit and delays the rest.
    assert!(apply_result.delayed_receipts_count > 0);
    assert!(proof_size(&apply_result) <= max_proof);
}

#[test]
fn test_promise_yield_receipts_within_storage_proof_soft_limit() {
    // Setup: many yielded receipts pending under `alice`, so each new one needs a deep trie path.
    let (runtime, tries, mut root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::from_near(500_000),
        Gas::from_teragas(1000),
    );
    let yields_for = |tag: &str, count: usize| {
        (0..count)
            .map(|i| {
                promise_yield_receipt(
                    alice_account(),
                    hash(format!("{tag}-yield-{i}").as_bytes()),
                    hash(format!("{tag}-data-{i}").as_bytes()),
                )
            })
            .collect_vec()
    };
    for batch in yields_for("stored", 32768).chunks(1024) {
        let apply_result = runtime
            .apply(
                tries.get_trie_for_shard(ShardUId::single_shard(), root),
                &None,
                &apply_state,
                batch,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap();
        root =
            commit_apply_result(&apply_result, &mut apply_state, &tries, ShardUId::single_shard());
    }
    // Reduced storage proof limit, so the incoming yields are enough to pass it.
    let soft_limit: usize = 400_000;
    let mut runtime_config = RuntimeConfig::test();
    runtime_config.witness_config.main_storage_proof_size_soft_limit = soft_limit as u64;
    apply_state.config = Arc::new(runtime_config);
    let incoming = yields_for("incoming", 8192);
    let apply_incoming = |apply_state: &ApplyState| {
        runtime
            .apply(
                tries
                    .get_trie_for_shard(ShardUId::single_shard(), root)
                    .recording_reads_with_proof_size_limit(soft_limit as u64),
                &None,
                apply_state,
                &incoming,
                SignedValidPeriodTransactions::empty(),
                &epoch_info_provider,
                Default::default(),
            )
            .unwrap()
    };
    let proof_size = |apply_result: &ApplyResult| {
        let PartialState::TrieValues(values) = &apply_result.proof.as_ref().unwrap().nodes;
        values.iter().map(|value| value.len()).sum::<usize>()
    };
    let feature_version = ProtocolFeature::ReadDataDependencyKeysBeforeWrite.protocol_version();

    // The last receipt runs past the soft limit, by a few hundred bytes for one yielded receipt.
    let max_proof = soft_limit + 2_000;

    // Apply before the feature: each yielded receipt is written without a read.
    apply_state.current_protocol_version = feature_version - 1;
    let apply_result = apply_incoming(&apply_state);
    // Check: the limit misses the yielded receipts, so the recorded proof goes well past it.
    assert!(proof_size(&apply_result) > max_proof);

    // Apply with the feature: each `PromiseYieldReceipt` key is read before it is written.
    apply_state.current_protocol_version = feature_version;
    let apply_result = apply_incoming(&apply_state);
    // Check: the chunk stops at the soft limit and delays the rest.
    assert!(apply_result.delayed_receipts_count > 0);
    assert!(proof_size(&apply_result) <= max_proof);
}

/// A receipt from alice to alice with a delegate action whose only inner action is a
/// `DeleteAccount` of `delete_receiver_id`. Applying it creates a lone `DeleteAccount` receipt
/// with predecessor alice and receiver `delete_receiver_id`.
fn delegate_delete_account_receipt(delete_receiver_id: AccountId) -> Receipt {
    let sender_id = alice_account();
    let signer = Arc::new(InMemorySigner::test_signer(&sender_id));
    let delegate_action = DelegateAction {
        sender_id: sender_id.clone(),
        receiver_id: delete_receiver_id,
        actions: vec![
            NonDelegateAction::try_from(Action::DeleteAccount(DeleteAccountAction {
                beneficiary_id: carol_account(),
            }))
            .unwrap(),
        ],
        nonce: 2,
        max_block_height: 10000,
        public_key: signer.public_key(),
    };
    let signed_delegate_action = Action::Delegate(Box::new(SignedDelegateAction {
        signature: signer.sign(delegate_action.get_nep461_hash().as_bytes()),
        delegate_action,
    }));
    Receipt::V0(ReceiptV0 {
        predecessor_id: sender_id.clone(),
        receiver_id: sender_id.clone(),
        receipt_id: hash(b"delegate_delete_account"),
        receipt: ReceiptEnum::Action(ActionReceipt {
            signer_id: sender_id,
            signer_public_key: PublicKey::empty(KeyType::ED25519),
            gas_price: GAS_PRICE,
            output_data_receivers: vec![],
            input_data_ids: vec![],
            actions: vec![signed_delegate_action],
        }),
    })
}

fn apply_delegate_delete_account(
    delete_receiver_id: AccountId,
    protocol_version: ProtocolVersion,
) -> (ApplyResult, TrieUpdate) {
    let (runtime, tries, root, mut apply_state, _, epoch_info_provider) = setup_runtime(
        vec![alice_account(), bob_account()],
        Balance::from_near(1_000_000),
        Balance::ZERO,
        Gas::from_teragas(1000),
    );
    apply_state.current_protocol_version = protocol_version;
    let apply_result = runtime
        .apply(
            tries.get_trie_for_shard(ShardUId::single_shard(), root),
            &None,
            &apply_state,
            &[delegate_delete_account_receipt(delete_receiver_id)],
            SignedValidPeriodTransactions::empty(),
            &epoch_info_provider,
            Default::default(),
        )
        .unwrap();
    let shard_uid = ShardUId::single_shard();
    let root = commit_apply_result(&apply_result, &mut apply_state, &tries, shard_uid);
    (apply_result, tries.new_trie_update(shard_uid, root))
}

fn is_lone_delete_account(receipt: &Receipt) -> bool {
    let VersionedReceiptEnum::Action(action_receipt) = receipt.versioned_receipt() else {
        return false;
    };
    matches!(action_receipt.actions(), [Action::DeleteAccount(_)])
}

#[test]
fn test_lone_delete_account_of_other_account_is_forwarded() {
    // Apply: alice's delegate action creates a lone DeleteAccount receipt for bob.
    let (apply_result, _) = apply_delegate_delete_account(
        bob_account(),
        ProtocolFeature::InstantDeleteAccountOnlyForSelf.protocol_version(),
    );

    // Check: the receipt is an outgoing receipt and does not run in this apply.
    let deletes = apply_result
        .outgoing_receipts
        .iter()
        .filter(|r| is_lone_delete_account(r))
        .collect::<Vec<_>>();
    assert_eq!(deletes.len(), 1, "outgoing receipts: {:?}", apply_result.outgoing_receipts);
    assert_eq!(deletes[0].predecessor_id(), &alice_account());
    assert_eq!(deletes[0].receiver_id(), &bob_account());
    assert!(apply_result.outcomes.iter().all(|o| o.id != *deletes[0].receipt_id()));
}

#[test]
fn test_lone_delete_account_of_other_account_is_instant_before_the_feature() {
    // Apply: the same delegate action at the protocol version before the feature.
    let (apply_result, _) = apply_delegate_delete_account(
        bob_account(),
        ProtocolFeature::InstantDeleteAccountOnlyForSelf.protocol_version() - 1,
    );

    // Check: the receipt runs in this apply on the sender's shard and fails the permission
    // check. It is not an outgoing receipt.
    assert!(!apply_result.outgoing_receipts.iter().any(is_lone_delete_account));
    let delete_outcome = apply_result
        .outcomes
        .iter()
        .find(|o| o.outcome.executor_id == bob_account())
        .expect("the delete receipt runs in this apply");
    assert_matches!(
        &delete_outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::ActorNoPermission { account_id, actor_id },
            ..
        })) if account_id == &bob_account() && actor_id == &alice_account()
    );
}

#[test]
fn test_lone_delete_account_of_other_shard_account_fails_with_account_does_not_exist_before_feature()
 {
    // Apply: at the protocol version before the feature, alice's delegate action deletes an
    // account that is not in this shard's state, as an account on another shard would be.
    let other_shard_account: AccountId = "dave.near".parse().unwrap();
    let (apply_result, _) = apply_delegate_delete_account(
        other_shard_account.clone(),
        ProtocolFeature::InstantDeleteAccountOnlyForSelf.protocol_version() - 1,
    );

    // Check: the receipt runs in this apply, on the sender's shard, where the account is
    // missing, so it fails with `AccountDoesNotExist` instead of `ActorNoPermission`.
    assert!(!apply_result.outgoing_receipts.iter().any(is_lone_delete_account));
    let delete_outcome = apply_result
        .outcomes
        .iter()
        .find(|o| o.outcome.executor_id == other_shard_account)
        .expect("the delete receipt runs in this apply");
    assert_matches!(
        &delete_outcome.outcome.status,
        ExecutionStatus::Failure(TxExecutionError::ActionError(ActionError {
            kind: ActionErrorKind::AccountDoesNotExist { account_id },
            ..
        })) if account_id == &other_shard_account
    );
}

#[test]
fn test_lone_delete_account_of_own_account_is_instant() {
    // Apply: alice's delegate action creates a lone DeleteAccount receipt for alice herself.
    let (apply_result, state) = apply_delegate_delete_account(
        alice_account(),
        ProtocolFeature::InstantDeleteAccountOnlyForSelf.protocol_version(),
    );

    // Check: the receipt runs in this apply and deletes alice. It is not an outgoing receipt.
    assert!(!apply_result.outgoing_receipts.iter().any(is_lone_delete_account));
    let outcomes = apply_result.outcomes.iter().map(|o| &o.outcome).collect::<Vec<_>>();
    assert_eq!(outcomes.len(), 2, "outcomes: {outcomes:?}");
    assert_matches!(outcomes[0].status, ExecutionStatus::SuccessValue(_));
    assert_eq!(outcomes[1].executor_id, alice_account());
    assert_matches!(outcomes[1].status, ExecutionStatus::SuccessValue(_));
    assert!(get_account(&state, &alice_account()).unwrap().is_none());
}
