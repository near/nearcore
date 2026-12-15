//! Integration tests for the `UniversalStateInit` action, which creates a `0u`
//! universal account on-chain (see the UAID initiative). The action mirrors
//! `DeterministicStateInit` but additionally installs access keys and supports
//! key-only (code-less) accounts.
//!
//! The same account can also be created from inside a contract, through the two
//! universal-account host functions:
//!
//! - `universal_state_init_to_account_id`
//! - `promise_batch_action_universal_state_init`

use crate::setup::builder::TestLoopBuilder;
use crate::setup::env::TestLoopEnv;
use crate::utils::account::create_account_ids;
use crate::utils::transactions;
use assert_matches::assert_matches;
use near_async::time::Duration;
use near_client_primitives::types::QueryError;
use near_crypto::{
    InMemorySigner, KeyType, MlDsa65PublicKeyHandle, PublicKey, PublicKeyHandle, SecretKey,
};
use near_o11y::testonly::init_test_logger;
use near_parameters::RuntimeConfigStore;
use near_parameters::cost::{universal_state_init_content_terms, universal_state_init_size_terms};
use near_primitives::account::{AccessKey, AccountState};
use near_primitives::action::{
    Action, AddKeyAction, GlobalContractDeployMode, GlobalContractIdentifier,
    UniversalStateInitAction,
};
use near_primitives::errors::{
    ActionErrorKind, ActionsValidationError, CompilationError, FunctionCallError, InvalidTxError,
    TxExecutionError,
};
use near_primitives::hash::CryptoHash;
use near_primitives::shard_layout::ShardLayout;
use near_primitives::test_utils::create_user_test_signer;
use near_primitives::transaction::{DeployContractAction, SignedTransaction, TransferAction};
use near_primitives::types::{AccountId, Balance, Gas, ProtocolVersion};
use near_primitives::universal_state_init::{
    DecodeMode, RawStateInit, UniversalStateInit, UniversalStateInitCounts, UniversalStateInitV1,
    state_init_counts, state_init_send_counts,
};
use near_primitives::universal_state_init_vectors::wallet_contract;
use near_primitives::utils::derive_universal_account_id;
use near_primitives::version::{PROTOCOL_VERSION, ProtocolFeature};
use near_primitives::views::{
    AccessKeyPermissionView, AccountView, FinalExecutionOutcomeView, FinalExecutionStatus,
    QueryRequest, QueryResponseKind, StateInitView,
};
use std::collections::{BTreeMap, BTreeSet};
use std::str;

const GAS_PRICE: Balance = Balance::from_yoctonear(1);

struct Env {
    env: TestLoopEnv,
    user_account: AccountId,
    global_contract_account: AccountId,
    caller_account: AccountId,
    /// Holds the global contract the wallet-contract re-derivation vector names.
    /// Seeded in genesis under the vector's own `0s` id, so the vector's exact
    /// bytes can be initialized on chain rather than a rewritten copy of them.
    wallet_code_account: AccountId,
    nonce: u64,
}

impl Env {
    fn setup() -> Self {
        Self::setup_at(PROTOCOL_VERSION)
    }

    fn setup_at(protocol_version: ProtocolVersion) -> Self {
        let [user_account, global_contract_account, caller_account] =
            create_account_ids(["account0", "account", "account2"]);
        let wallet_code_account: AccountId =
            wallet_contract::GLOBAL_CONTRACT.parse().expect("valid account id");
        let boundary_accounts = create_account_ids(["account1"]).to_vec();
        let shard_layout = ShardLayout::multi_shard_custom(boundary_accounts, 1);

        let env = TestLoopBuilder::new()
            .validators(2, 2)
            .shard_layout(shard_layout)
            .add_user_accounts(
                &[
                    user_account.clone(),
                    global_contract_account.clone(),
                    caller_account.clone(),
                    wallet_code_account.clone(),
                ],
                Balance::from_near(100),
            )
            .gas_prices(GAS_PRICE, GAS_PRICE)
            .protocol_version(protocol_version)
            .enable_rpc()
            .runtime_config_store(RuntimeConfigStore::new())
            .build();

        Self {
            env,
            user_account,
            global_contract_account,
            caller_account,
            wallet_code_account,
            nonce: 1,
        }
    }

    fn next_nonce(&mut self) -> u64 {
        let nonce = self.nonce;
        self.nonce += 1;
        nonce
    }

    fn block_hash(&self) -> CryptoHash {
        transactions::get_shared_block_hash(&self.env.node_datas, &self.env.test_loop.data)
    }

    #[track_caller]
    fn run_tx(&mut self, tx: SignedTransaction) {
        self.env.rpc_runner().run_tx(tx, Duration::seconds(5));
    }

    fn view_account(&mut self, account: &AccountId) -> AccountView {
        self.try_view_account(account).unwrap()
    }

    /// Like [`Self::view_account`], but for accounts that may not exist.
    fn try_view_account(&mut self, account: &AccountId) -> Result<AccountView, QueryError> {
        // Let the RPC node catch up with previously submitted txs.
        self.env.test_loop.run_for(Duration::seconds(2));
        self.env.rpc_node().view_account_query(account)
    }

    /// Deploy the standard test contract as a global contract, addressed by the
    /// global contract account id.
    fn deploy_global_contract(&mut self) -> GlobalContractIdentifier {
        let account = self.global_contract_account.clone();
        self.deploy_global_contract_to(account)
    }

    /// Deploy the standard test contract as a global contract addressed by
    /// `account`.
    fn deploy_global_contract_to(&mut self, account: AccountId) -> GlobalContractIdentifier {
        let tx = SignedTransaction::deploy_global_contract(
            self.next_nonce(),
            account.clone(),
            near_test_contracts::rs_contract().to_vec(),
            &create_user_test_signer(&account),
            self.block_hash(),
            GlobalContractDeployMode::AccountId,
        );
        self.run_tx(tx);
        GlobalContractIdentifier::AccountId(account)
    }

    /// Deploy a contract as a global contract addressed by the account id the
    /// wallet-contract vector names, so a state init carrying that identifier can
    /// resolve its code. Only the code is a stand-in; the identifier, which is the
    /// part the account id derives from, is the vector's own.
    fn deploy_wallet_global_contract(&mut self) {
        let account = self.wallet_code_account.clone();
        self.deploy_global_contract_to(account);
    }

    /// Storage of `account`, as key-value pairs.
    fn view_state(&mut self, account: &AccountId) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.env.test_loop.run_for(Duration::seconds(2));
        let response = self
            .env
            .rpc_node()
            .runtime_query(QueryRequest::ViewState {
                account_id: account.clone(),
                prefix: Vec::new().into(),
                after_key: None,
                limit: None,
                include_proof: false,
            })
            .expect("view state query");
        let QueryResponseKind::ViewState(view) = response.kind else {
            panic!("unexpected query response type")
        };
        view.values.into_iter().map(|entry| (entry.key.into(), entry.value.into())).collect()
    }

    /// Submit a `UniversalStateInit` action creating `receiver` from `state_init`,
    /// signed and paid for by the user account.
    fn create_universal_account(
        &mut self,
        state_init: RawStateInit,
        receiver: &AccountId,
        deposit: Balance,
    ) {
        let outcome =
            self.try_create_universal_account(state_init, receiver, deposit).expect("valid tx");
        assert_matches!(
            outcome.status,
            FinalExecutionStatus::SuccessValue(_),
            "state init should have succeeded"
        );
    }

    /// Like [`Self::create_universal_account`], but for inits expected to fail.
    fn try_create_universal_account(
        &mut self,
        state_init: RawStateInit,
        receiver: &AccountId,
        deposit: Balance,
    ) -> Result<FinalExecutionOutcomeView, InvalidTxError> {
        let signer = create_user_test_signer(&self.user_account);
        let tx = SignedTransaction::from_actions(
            self.next_nonce(),
            self.user_account.clone(),
            receiver.clone(),
            &signer,
            vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init,
                deposit,
            }))],
            self.block_hash(),
        );
        self.env.rpc_runner().execute_tx(tx, Duration::seconds(5))
    }

    /// Deploy `wasm` to the global-contract account and call its `main`, returning
    /// whatever it passes to `value_return`.
    fn deploy_and_call(&mut self, wasm: Vec<u8>) -> Vec<u8> {
        let outcome = self.deploy_and_call_outcome(wasm);
        match outcome.status {
            FinalExecutionStatus::SuccessValue(bytes) => bytes,
            other => panic!("contract call failed: {other:?}"),
        }
    }

    /// Like [`Self::deploy_and_call`], but returns the outcome, for calls that may fail.
    fn deploy_and_call_outcome(&mut self, wasm: Vec<u8>) -> FinalExecutionOutcomeView {
        let account = self.global_contract_account.clone();
        let deploy = self.env.rpc_node().tx_deploy_contract(&account, wasm);
        self.env.rpc_runner().run_tx(deploy, Duration::seconds(5));

        let call = self.env.rpc_node().tx_call(
            &account,
            &account,
            "main",
            vec![],
            Balance::ZERO,
            Gas::from_teragas(300),
        );
        self.env.rpc_runner().execute_tx(call, Duration::seconds(5)).expect("valid tx")
    }

    /// Deploy the test contract exposing the universal-account host functions,
    /// and return the account holding it.
    fn deploy_caller_contract(&mut self) -> AccountId {
        let account = self.caller_account.clone();
        let tx = SignedTransaction::deploy_contract(
            self.next_nonce(),
            &account,
            near_test_contracts::rs_contract().to_vec(),
            &create_user_test_signer(&account),
            self.block_hash(),
        );
        self.run_tx(tx);
        account
    }

    /// Call the deployed contract's `universal_state_init`, which asks the host for
    /// the account ID with `universal_state_init_to_account_id` and creates the
    /// account with `promise_batch_action_universal_state_init`. The raw state
    /// init is the call's arguments and the deposit funds the new account.
    fn call_universal_state_init(
        &mut self,
        caller: &AccountId,
        state_init: RawStateInit,
        deposit: Balance,
    ) -> Result<FinalExecutionOutcomeView, InvalidTxError> {
        let tx = SignedTransaction::call(
            self.next_nonce(),
            caller.clone(),
            caller.clone(),
            &create_user_test_signer(caller),
            deposit,
            "universal_state_init".to_owned(),
            state_init.0,
            Gas::from_teragas(300),
            self.block_hash(),
        );
        self.env.rpc_runner().execute_tx(tx, Duration::seconds(5))
    }

    /// `read_value` of `key` on `account`, run on top of `state_init` if given.
    fn view_read_value(
        &mut self,
        account: &AccountId,
        key: &[u8],
        state_init: Option<StateInitView>,
    ) -> Result<Vec<u8>, QueryError> {
        self.env.test_loop.run_for(Duration::seconds(2));
        let response = self.env.rpc_node().runtime_query(QueryRequest::CallFunction {
            account_id: account.clone(),
            method_name: "read_value".to_owned(),
            args: key.to_vec().into(),
            state_init,
        })?;
        let QueryResponseKind::CallResult(call) = response.kind else {
            panic!("unexpected query response type: {:?}", response.kind);
        };
        Ok(call.result)
    }

    /// Stores `value` under `key` in `account`, via the test contract.
    fn write_key_value(&mut self, account: &AccountId, key: &[u8], value: &[u8]) {
        let caller = self.user_account.clone();
        let tx = SignedTransaction::call(
            self.next_nonce(),
            caller.clone(),
            account.clone(),
            &create_user_test_signer(&caller),
            Balance::ZERO,
            "write_key_value".to_owned(),
            [key, value].concat(),
            Gas::from_teragas(300),
            self.block_hash(),
        );
        self.run_tx(tx);
    }

    fn transfer(&mut self, receiver: &AccountId, amount: Balance) {
        let signer = create_user_test_signer(&self.user_account);
        let tx = SignedTransaction::send_money(
            self.next_nonce(),
            self.user_account.clone(),
            receiver.clone(),
            &signer,
            amount,
            self.block_hash(),
        );
        self.run_tx(tx);
    }
}

/// A key-only universal account is created and its access key is installed as a
/// usable full-access key.
#[test]
fn test_universal_state_init_key_only() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-key-only").public_key();
    let handle = PublicKeyHandle::from(public_key.clone());
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([handle]),
    });
    let account = state_init.derive_account_id();

    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));

    // The account now exists with state (a key-only account is a zero-balance
    // account, so its balance may legitimately be zero)...
    let view = env.view_account(&account);
    assert!(view.storage_usage > 0, "created account should have installed state");

    // ...and the installed key is a usable full-access key.
    let access_key = env.env.rpc_node().view_access_key_query(&account, &public_key).unwrap();
    assert!(
        matches!(access_key.permission, AccessKeyPermissionView::FullAccess),
        "installed key must be full access, got {:?}",
        access_key.permission
    );

    // The account is initialized, just with no code or data, so views give the
    // normal "no code" / empty-state answers rather than `UninitializedAccount`.
    let node = env.env.rpc_node();
    assert_matches!(
        node.runtime_query(QueryRequest::ViewCode { account_id: account.clone() }),
        Err(QueryError::NoContractCode { .. })
    );
    assert_matches!(
        node.runtime_query(QueryRequest::CallFunction {
            account_id: account.clone(),
            method_name: "main".to_owned(),
            args: vec![].into(),
            state_init: None,
        }),
        Err(QueryError::ContractExecutionError {
            error: FunctionCallError::CompilationError(CompilationError::CodeDoesNotExist { .. }),
            ..
        })
    );
    assert!(env.view_state(&account).is_empty());
}

/// A universal account backed by a global contract is created and its contract
/// is callable.
#[test]
fn test_universal_state_init_contract() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let account = state_init.derive_account_id();
    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));

    // The deployed contract is usable: a function call succeeds (run_tx asserts success).
    let caller = env.global_contract_account.clone();
    let call_tx = SignedTransaction::call(
        env.next_nonce(),
        caller.clone(),
        account,
        &create_user_test_signer(&caller),
        Balance::ZERO,
        "log_something".to_owned(),
        vec![],
        Gas::from_teragas(300),
        env.block_hash(),
    );
    env.run_tx(call_tx);
}

/// Re-initializing an already-created universal account is a no-op that does not
/// fail, so a state init can precede other actions idempotently.
#[test]
fn test_universal_state_init_repeated() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-repeat").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key)]),
    });
    let account = state_init.derive_account_id();

    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));
    let balance_after_first = env.view_account(&account).amount;

    // Second init of the same account succeeds and leaves its balance unchanged.
    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));
    let balance_after_second = env.view_account(&account).amount;
    assert_eq!(
        balance_after_first, balance_after_second,
        "repeated init must not add balance to the account"
    );
}

/// A `0u` id can be funded before its state init exists: the transfer creates an
/// uninitialized account, and a later state init installs the state on top of it
/// without losing the funds.
#[test]
fn test_universal_state_init_after_transfer() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-prefunded").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();

    // Funding a `0u` id that has no state yet creates the account.
    let transferred = Balance::from_near(3);
    env.transfer(&account, transferred);
    let funded = env.view_account(&account);
    assert_eq!(funded.amount, transferred, "transfer should credit the uninitialized account");
    assert_eq!(funded.code_hash, CryptoHash::default(), "uninitialized account has no contract");
    // The two facts a client needs to send a self-signed state init: that the
    // account is still waiting for one, and the nonce that init must carry.
    // There is no access key to ask, so this view is the only source.
    assert_eq!(funded.state, AccountState::Uninitialized);
    let bootstrap_nonce =
        funded.bootstrap_nonce.expect("an uninitialized account must expose its nonce");
    assert!(bootstrap_nonce > 0, "the nonce is seeded from the creation height, never zero");

    // The state init then installs the state, keeping the balance.
    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));

    let initialized = env.view_account(&account);
    assert_eq!(
        initialized.amount, transferred,
        "balance funded before init must survive it, and the deposit be refunded"
    );
    // Once the state is installed the account's keys carry their own nonces, so
    // the pre-key nonce is gone and the account reports as ordinary.
    assert_eq!(initialized.state, AccountState::Initialized);
    assert_eq!(initialized.bootstrap_nonce, None);
    assert!(
        initialized.storage_usage > funded.storage_usage,
        "installing state must grow storage usage: {} !> {}",
        initialized.storage_usage,
        funded.storage_usage
    );

    // The installed key works, so the account is fully usable after the init.
    let access_key = env.env.rpc_node().view_access_key_query(&account, &public_key).unwrap();
    assert!(
        matches!(access_key.permission, AccessKeyPermissionView::FullAccess),
        "installed key must be full access, got {:?}",
        access_key.permission
    );
}

/// The wallet-contract re-derivation vector, end to end on a running chain.
///
/// [`near_primitives::universal_state_init_vectors`] pins the vector's two ids
/// offline: the `0s` id is the one a live mainnet instance actually has, which is
/// what makes the fixture the deployed state init rather than an invented one,
/// and the `0u` id is what the same code and data derive to once re-expressed.
/// This test carries the second id onto a chain: a contract asks the host for it,
/// action validation accepts it as the receiver, and the state that gets installed
/// is the vector's own bytes.
#[test]
fn test_universal_state_init_wallet_contract_vector() {
    init_test_logger();
    let mut env = Env::setup();
    env.deploy_wallet_global_contract();

    let vector = wallet_contract();
    let raw = vector.universal.to_raw();

    // A: a contract derives the recorded id from the vector's bytes, through the
    // real import table.
    let returned = env.deploy_and_call(derive_wasm(&raw.0));
    let derived: AccountId =
        str::from_utf8(&returned).expect("utf8 account id").parse().expect("valid account id");
    assert_eq!(derived, vector.universal_account_id);

    // B: the chain accepts that id as the receiver of a state init over those
    // same bytes, and installs the account.
    env.create_universal_account(raw, &derived, Balance::from_near(1));

    // C: what got installed is the vector, unchanged. The contract is the global
    // one the `0s` deployment named, and the storage is byte-identical, which is
    // the whole of the one-to-one claim: the wallet's own state, addressed under
    // the new scheme, with nothing rewritten on the way in.
    let view = env.view_account(&derived);
    assert_eq!(
        view.global_contract_account_id.as_ref(),
        Some(&env.wallet_code_account),
        "the account must use the global contract the vector names"
    );
    let installed = env.view_state(&derived);
    let expected: Vec<_> =
        vector.universal.data().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(installed, expected, "installed storage must be the vector's own bytes");

    // D: and no access keys, since the wallet's key is a credential inside `data`.
    assert!(vector.universal.access_keys().is_empty());
    let response = env
        .env
        .rpc_node()
        .runtime_query(QueryRequest::ViewAccessKeyList {
            account_id: derived.clone(),
            after_key: None,
            limit: None,
        })
        .expect("view access key list query");
    let QueryResponseKind::AccessKeyList(list) = response.kind else {
        panic!("unexpected query response type")
    };
    assert!(list.keys.is_empty(), "the vector installs no protocol access key");
}

/// A state init whose borsh is valid but is not what the typed form would write:
/// the storage entries are in descending key order, which borsh accepts and
/// re-sorts on decode. Hand-assembled, since the typed API cannot express it.
fn non_canonical_state_init(public_key: &PublicKey) -> RawStateInit {
    let mut bytes = vec![
        0, // V1
        0, // code: None
    ];
    bytes.extend_from_slice(&2u32.to_le_bytes()); // data: 2 entries, descending
    for (key, value) in [(b"b", b"2"), (b"a", b"1")] {
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(value);
    }
    bytes.extend_from_slice(&1u32.to_le_bytes()); // access_keys: 1
    let handle = PublicKeyHandle::from(public_key.clone());
    bytes.extend_from_slice(&borsh::to_vec(&handle).expect("borsh must not fail"));
    RawStateInit(bytes)
}

/// `CanonicalUniversalStateInit` rejects any encoding that is not the canonical
/// borsh output: action validation refuses the state init, so no account appears
/// at the id derived from the supplied bytes. The canonical re-encoding of the
/// same logical value is still accepted.
#[test]
fn test_universal_state_init_rejects_non_canonical() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-non-canonical").public_key();
    let raw = non_canonical_state_init(&public_key);

    // Without this the test proves nothing: borsh must decode it, and the typed
    // form must write something else.
    let decoded = <UniversalStateInit as borsh::BorshDeserialize>::try_from_slice(&raw.0)
        .expect("fixture must be valid borsh");
    assert_ne!(decoded.to_raw().0, raw.0, "fixture must be non-canonical");
    assert!(UniversalStateInit::from_raw_strict(&raw).is_err());

    let from_supplied = derive_universal_account_id(&raw);
    let canonical = decoded.derive_account_id();
    assert_ne!(from_supplied, canonical, "the two encodings must derive different ids");

    let error = env
        .try_create_universal_account(raw, &from_supplied, Balance::from_near(1))
        .expect_err("a non-canonical state init must be rejected");
    assert_matches!(
        error,
        InvalidTxError::ActionsValidation(ActionsValidationError::MalformedUniversalStateInit)
    );
    assert!(env.try_view_account(&from_supplied).is_err(), "nothing at the supplied id");

    // The canonical encoding of the same logical value is accepted.
    env.create_universal_account(decoded.to_raw(), &canonical, Balance::from_near(1));
    let access_key = env.env.rpc_node().view_access_key_query(&canonical, &public_key).unwrap();
    assert!(matches!(access_key.permission, AccessKeyPermissionView::FullAccess));
}

/// Build a contract that derives an account ID from `state_init` through the host
/// function and returns it, so the derivation is exercised across the real import
/// table rather than by calling `VMLogic` directly.
fn derive_wasm(state_init: &[u8]) -> Vec<u8> {
    let mut data = String::new();
    for byte in state_init {
        data.push_str(&format!("\\{:02x}", byte));
    }
    let len = state_init.len();
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "universal_state_init_to_account_id" (func $derive (param i64 i64 i64) (result i64)))
  (import "env" "value_return" (func $value_return (param i64 i64)))
  (memory (export "memory") 1)

  (data (i32.const 0) "{data}")

  (func (export "main")
    ;; derive the id of [0, len) into register 0; drop the exit status.
    (drop (call $derive (i64.const {len}) (i64.const 0) (i64.const 0)))
    ;; return register 0 (value_len == u64::MAX selects register mode)
    (call $value_return (i64.const -1) (i64.const 0))
  )
)"#,
    ))
}

/// Build a contract that passes `state_init` straight to the
/// `promise_batch_action_universal_state_init` action with a receiver it is told, and funds it
/// 1 NEAR from its own balance. It does not ask the host to derive the id, which refuses
/// bytes that are not canonical, but is handed it, so it can get them to the action anyway.
fn create_without_derive_wasm(state_init: &[u8], receiver: &AccountId) -> Vec<u8> {
    let data = wat_data(state_init);
    let amount = wat_data(&Balance::from_near(1).as_yoctonear().to_le_bytes());
    let receiver_data = wat_data(receiver.as_bytes());
    let len = state_init.len();
    let receiver_len = receiver.as_bytes().len();
    near_test_contracts::wat_contract(&format!(
        r#"(module
  (import "env" "promise_batch_create" (func $create (param i64 i64) (result i64)))
  (import "env" "promise_batch_action_universal_state_init" (func $action (param i64 i64 i64 i64)))
  (memory (export "memory") 1)

  (data (i32.const 0) "{data}")
  (data (i32.const 4096) "{amount}")
  (data (i32.const 8192) "{receiver_data}")

  (func (export "main")
    (local $promise i64)
    (local.set $promise (call $create (i64.const {receiver_len}) (i64.const 8192)))
    (call $action (local.get $promise) (i64.const {len}) (i64.const 0) (i64.const 4096))
  )
)"#,
    ))
}

fn wat_data(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:02x}")).collect()
}

/// The ID a contract gets from the host function is the one the protocol derives,
/// and the chain accepts it as the receiver of a real state init. Pins the host
/// function against `derive_universal_account_id`, which is what action validation
/// uses, rather than against the primitives the host function itself is built from.
#[test]
fn test_universal_state_init_to_account_id_matches_receiver_check() {
    init_test_logger();
    let mut env = Env::setup();

    // The first canonical known-answer vector from
    // `near_primitives::utils::tests::test_derive_universal_account_id`, so this
    // pins the on-chain derivation to the value the NEP will publish.
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::MlDsa65(MlDsa65PublicKeyHandle([0x11; 32]))]),
    });
    let raw = state_init.to_raw();

    // A: derive on-chain, through the real import table.
    let returned = env.deploy_and_call(derive_wasm(&raw.0));
    let derived: AccountId =
        str::from_utf8(&returned).expect("utf8 account id").parse().expect("valid account id");

    // B: it is the canonical vector, and agrees with the derivation the receiver
    // check uses.
    assert_eq!(
        derived.as_str(),
        "0ux8te7g99f9kqzdtp9h4qnwt9aczpgayymmtbdc50w199rcw3at1g" // cspell:disable-line
    );
    assert_eq!(derived, derive_universal_account_id(&raw));

    // C: and the chain accepts it as the receiver of a state init.
    env.create_universal_account(raw, &derived, Balance::from_near(1));
    assert!(env.view_account(&derived).storage_usage > 0, "the account should have been created");
}

/// A contract creates a universal account end to end, from bytes it did not
/// serialize canonically. Both host functions have to agree with the protocol's
/// own derivation over those exact bytes, or the receipt's receiver check rejects
/// the state init.
#[test]
fn test_universal_state_init_from_contract() {
    init_test_logger();
    let mut env = Env::setup();
    let caller = env.deploy_caller_contract();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-from-contract").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::from([(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), b"2".to_vec())]),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();

    let outcome = env
        .call_universal_state_init(&caller, state_init.to_raw(), Balance::from_near(2))
        .expect("call should be a valid transaction");
    assert_matches!(outcome.status, FinalExecutionStatus::SuccessValue(_), "{outcome:?}");

    let view = env.view_account(&account);
    assert!(view.storage_usage > 0, "the state init should have created the account");
    let access_key = env.env.rpc_node().view_access_key_query(&account, &public_key).unwrap();
    assert!(
        matches!(access_key.permission, AccessKeyPermissionView::FullAccess),
        "installed key must be full access, got {:?}",
        access_key.permission
    );
}

/// The host function returns a nonzero exit status for bytes that do not decode
/// (1) or that decode but are not canonical (2). The contract surfaces that
/// status without issuing the state-init receipt, so nothing is created at the
/// derived id.
#[test]
fn test_universal_state_init_from_contract_rejects_invalid() {
    init_test_logger();
    let mut env = Env::setup();
    let caller = env.deploy_caller_contract();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-from-contract-nc").public_key();
    let unsorted = non_canonical_state_init(&public_key);
    let id_of_unsorted = derive_universal_account_id(&unsorted);

    for (raw, status) in [(unsorted, 2u8), (RawStateInit(vec![7, 7, 7]), 1u8)] {
        let outcome = env
            .call_universal_state_init(&caller, raw, Balance::from_near(2))
            .expect("call should be a valid transaction");
        assert_matches!(
            outcome.status,
            FinalExecutionStatus::SuccessValue(value) if value == [status],
            "{outcome:?}"
        );
    }
    assert!(env.try_view_account(&id_of_unsorted).is_err(), "nothing should have been created");
}

/// A contract that passes a payload to the action that is going to be rejected is charged as if
/// it held as many entries and keys as its length allows, not for what it decodes to. A payload
/// of repeated entries decodes to one entry, so counting what decodes would let it through for
/// the byte fee alone.
// spice-ignore-ok: the test runs at a protocol version before spice.
#[cfg_attr(feature = "protocol_feature_spice", ignore)]
#[test]
fn test_universal_state_init_non_canonical_from_contract_is_charged_for_its_length() {
    init_test_logger();
    let version = ProtocolFeature::CanonicalUniversalStateInit.protocol_version();
    let mut env = Env::setup_at(version);

    // 200 copies of one empty entry, and no access keys.
    let mut bytes = vec![0, 0];
    bytes.extend_from_slice(&200u32.to_le_bytes());
    bytes.extend_from_slice(&[0; 200 * 8]);
    bytes.extend_from_slice(&0u32.to_le_bytes());
    let raw = RawStateInit(bytes);
    assert_eq!(state_init_counts(&raw).num_entries, 1, "fixture must collapse on decode");
    assert!(UniversalStateInit::from_raw_strict(&raw).is_err(), "fixture must be non-canonical");
    let account = derive_universal_account_id(&raw);

    let outcome = env.deploy_and_call_outcome(create_without_derive_wasm(&raw.0, &account));

    let FinalExecutionStatus::Failure(error) = &outcome.status else {
        panic!("a non-canonical state init must fail, got {outcome:?}");
    };
    assert!(format!("{error:?}").contains("MalformedUniversalStateInit"), "{error:?}");

    let config = RuntimeConfigStore::new().get_config(version).clone();
    let send_fee = |counts: UniversalStateInitCounts| {
        universal_state_init_size_terms(counts.num_bytes)
            .into_iter()
            .chain(universal_state_init_content_terms(counts))
            .map(|(cost, units)| config.fees.fee(cost).send_fee(false).gas.as_gas() * units)
            .sum::<u64>()
    };
    let charged = send_fee(state_init_send_counts(&raw, DecodeMode::Strict));
    let decoded = send_fee(state_init_counts(&raw));
    assert!(charged > decoded + Gas::from_teragas(1).as_gas(), "{charged} vs {decoded}");
    // The call burns the fees and a little besides.
    let gas_burnt = outcome.receipts_outcome[0].outcome.gas_burnt.as_gas();
    assert!(gas_burnt >= charged, "burnt {gas_burnt}, send fee for what it could hold {charged}");
}

/// A state init only creates the account its bytes identify. Addressed anywhere
/// else the action is rejected, and nothing is installed at either id.
#[test]
fn test_universal_state_init_wrong_receiver() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-wrong-receiver").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key)]),
    });
    let raw = state_init.to_raw();
    let derived = derive_universal_account_id(&raw);

    // The `0u` id of an unrelated state init, so the receiver is well-formed but
    // is not the one these bytes identify.
    let elsewhere = derive_universal_account_id(&RawStateInit(vec![0u8; 10]));
    assert_ne!(derived, elsewhere);

    // Rejected when the transaction is validated, so it never reaches execution.
    let error = env
        .try_create_universal_account(raw, &elsewhere, Balance::from_near(1))
        .expect_err("a mismatched receiver must be rejected");
    assert_matches!(
        error,
        InvalidTxError::ActionsValidation(
            ActionsValidationError::InvalidUniversalStateInitReceiver { .. }
        )
    );

    assert!(env.try_view_account(&elsewhere).is_err(), "nothing at the addressed id");
    assert!(env.try_view_account(&derived).is_err(), "nothing at the derived id either");
}

/// The batched shape the UA design has to support: one transaction that installs
/// the account's state and then calls its freshly installed contract. The
/// `Action::FunctionCall` at index 1 only passes `check_account_existence`
/// because the state init at index 0 already moved the account out of the
/// uninitialized state within the same receipt.
#[test]
fn test_universal_state_init_then_function_call() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let account = state_init.derive_account_id();

    let signer_id = env.user_account.clone();
    let signer = create_user_test_signer(&signer_id);
    let tx = SignedTransaction::from_actions(
        env.next_nonce(),
        signer_id,
        account.clone(),
        &signer,
        vec![
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::from_near(1),
            })),
            Action::function_call("log_something", vec![], Gas::from_teragas(100)),
        ],
        env.block_hash(),
    );
    // Asserts success, so both actions ran.
    env.run_tx(tx);

    let initialized = env.view_account(&account);
    assert_eq!(
        initialized.global_contract_account_id.as_ref(),
        Some(&env.global_contract_account),
        "the state init must have installed the global contract"
    );
}

/// An uninitialized account has no access keys, code or data, so every action
/// that needs a set-up account is refused with `AccountNotInitialized`, as an
/// action error rather than anything harsher. Without this an `AddKey` would
/// silently install a key the account id does not commit to, and a `Stake` or
/// `DeployContract` would reach a setter that an uninitialized account rejects.
#[test]
fn test_uninitialized_account_rejects_actions_needing_state() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-uninitialized").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();

    // Funding the `0u` id creates the account without installing its state.
    env.transfer(&account, Balance::from_near(3));
    assert!(env.view_account(&account).amount > Balance::ZERO);

    let actions = [
        Action::AddKey(Box::new(AddKeyAction {
            public_key: public_key.clone(),
            access_key: AccessKey::full_access(),
        })),
        Action::stake(Balance::from_near(1), public_key),
        Action::DeployContract(DeployContractAction {
            code: near_test_contracts::trivial_contract().to_vec(),
        }),
        Action::function_call("log_something", vec![], Gas::from_teragas(100)),
    ];

    for action in actions {
        let signer_id = env.user_account.clone();
        let signer = create_user_test_signer(&signer_id);
        let tx = SignedTransaction::from_actions(
            env.next_nonce(),
            signer_id,
            account.clone(),
            &signer,
            vec![action.clone()],
            env.block_hash(),
        );
        let outcome = env.env.rpc_runner().execute_tx(tx, Duration::seconds(5)).unwrap();
        let FinalExecutionStatus::Failure(TxExecutionError::ActionError(err)) = outcome.status
        else {
            panic!("expected an action error for {action:?}, got {:?}", outcome.status);
        };
        assert_eq!(
            err.kind,
            ActionErrorKind::AccountNotInitialized { account_id: account.clone() },
            "unexpected error for {action:?}",
        );
    }

    // The account is untouched: still uninitialized, still holding its balance.
    let view = env.view_account(&account);
    assert_eq!(view.amount, Balance::from_near(3));
    assert_eq!(view.code_hash, CryptoHash::default());
}

/// Views that read installed state fail with `UninitializedAccount` until the
/// state init runs, then see the state. `view_account` keeps answering.
#[test]
fn test_uninitialized_account_views() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    // `read_value` returns the 8-byte value stored under an 8-byte key.
    let key = 7u64.to_le_bytes().to_vec();
    let value = 42u64.to_le_bytes().to_vec();
    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-views").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::from([(key.clone(), value.clone())]),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();

    let queries = [
        QueryRequest::CallFunction {
            account_id: account.clone(),
            method_name: "read_value".to_owned(),
            args: key.clone().into(),
            state_init: None,
        },
        QueryRequest::ViewCode { account_id: account.clone() },
        QueryRequest::ViewState {
            account_id: account.clone(),
            prefix: Vec::new().into(),
            after_key: None,
            limit: None,
            include_proof: false,
        },
        QueryRequest::ViewAccessKey {
            account_id: account.clone(),
            public_key: public_key.clone().into(),
        },
        QueryRequest::ViewAccessKeyList {
            account_id: account.clone(),
            after_key: None,
            limit: None,
        },
        QueryRequest::ViewGasKeyNonces {
            account_id: account.clone(),
            public_key: public_key.clone().into(),
        },
    ];

    env.transfer(&account, Balance::from_near(3));
    assert_eq!(env.view_account(&account).state, AccountState::Uninitialized);
    for query in &queries {
        let err = env.env.rpc_node().runtime_query(query.clone()).unwrap_err();
        let QueryError::UninitializedAccount { requested_account_id, .. } = err else {
            panic!("expected UninitializedAccount for {query:?}, got {err:?}");
        };
        assert_eq!(requested_account_id, account);
    }

    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));
    assert_eq!(env.view_account(&account).state, AccountState::Initialized);
    for query in queries {
        let result = env.env.rpc_node().runtime_query(query.clone());
        // The installed key is not a gas key.
        if let QueryRequest::ViewGasKeyNonces { .. } = query {
            assert_matches!(result, Err(QueryError::UnknownGasKey { .. }));
            continue;
        }
        match result.unwrap_or_else(|err| panic!("{query:?} failed: {err:?}")).kind {
            QueryResponseKind::CallResult(call) => assert_eq!(call.result, value),
            QueryResponseKind::ViewCode(code) => {
                assert_eq!(code.hash, CryptoHash::hash_bytes(near_test_contracts::rs_contract()));
            }
            QueryResponseKind::ViewState(state) => {
                let entries: Vec<(Vec<u8>, Vec<u8>)> = state
                    .values
                    .into_iter()
                    .map(|item| (item.key.into(), item.value.into()))
                    .collect();
                assert_eq!(entries, [(key.clone(), value.clone())]);
            }
            QueryResponseKind::AccessKey(access_key) => {
                assert_matches!(access_key.permission, AccessKeyPermissionView::FullAccess);
            }
            QueryResponseKind::AccessKeyList(list) => {
                let keys: Vec<_> = list.keys.into_iter().map(|info| info.public_key).collect();
                assert_eq!(keys, [PublicKeyHandle::from(public_key.clone())]);
            }
            other => panic!("unexpected response to {query:?}: {other:?}"),
        }
    }
}

/// The validation error of a view that failed with `InvalidStateInit`.
fn invalid_state_init(result: Result<Vec<u8>, QueryError>) -> ActionsValidationError {
    match result {
        Err(QueryError::InvalidStateInit { error, .. }) => *error,
        other => panic!("expected InvalidStateInit, got {other:?}"),
    }
}

/// A `0u` state init applies until the account is initialized, then is only validated.
#[test]
fn test_view_call_with_universal_state_init() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    let key = 7u64.to_le_bytes().to_vec();
    let value = 42u64.to_le_bytes().to_vec();
    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-view").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::from([(key.clone(), value.clone())]),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key)]),
    });
    let account = state_init.derive_account_id();
    let with_init = Some(StateInitView::Universal(state_init.to_raw()));

    // Missing.
    assert_matches!(
        env.view_read_value(&account, &key, None),
        Err(QueryError::UnknownAccount { .. })
    );
    assert_eq!(env.view_read_value(&account, &key, with_init.clone()).unwrap(), value);
    assert_matches!(env.try_view_account(&account), Err(QueryError::UnknownAccount { .. }));

    // Funded but uninitialized.
    env.transfer(&account, Balance::from_near(3));
    assert_matches!(
        env.view_read_value(&account, &key, None),
        Err(QueryError::UninitializedAccount { .. })
    );
    assert_eq!(env.view_read_value(&account, &key, with_init.clone()).unwrap(), value);

    // Initialized, with storage changed since.
    env.create_universal_account(state_init.to_raw(), &account, Balance::from_near(1));
    let new_value = 43u64.to_le_bytes().to_vec();
    env.write_key_value(&account, &key, &new_value);
    assert_eq!(env.view_read_value(&account, &key, with_init).unwrap(), new_value);
    let other = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    assert_matches!(
        invalid_state_init(env.view_read_value(
            &account,
            &key,
            Some(StateInitView::Universal(other.to_raw()))
        )),
        ActionsValidationError::InvalidUniversalStateInitReceiver { .. }
    );
}

/// An invalid state init fails the view, and so does one whose code is missing.
#[test]
fn test_view_call_with_invalid_state_init() {
    init_test_logger();
    let mut env = Env::setup();
    let key = 7u64.to_le_bytes().to_vec();
    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-view-invalid").public_key();

    // Derives to another account.
    let key_only = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let other = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    assert_matches!(
        invalid_state_init(env.view_read_value(
            &key_only.derive_account_id(),
            &key,
            Some(StateInitView::Universal(other.to_raw()))
        )),
        ActionsValidationError::InvalidUniversalStateInitReceiver { .. }
    );

    // Not canonical.
    let raw = non_canonical_state_init(&public_key);
    assert_matches!(
        invalid_state_init(env.view_read_value(
            &derive_universal_account_id(&raw),
            &key,
            Some(StateInitView::Universal(raw))
        )),
        ActionsValidationError::MalformedUniversalStateInit
    );

    // Code never deployed.
    let missing_code = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(GlobalContractIdentifier::CodeHash(CryptoHash::hash_bytes(b"missing"))),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    assert_matches!(
        env.view_read_value(
            &missing_code.derive_account_id(),
            &key,
            Some(StateInitView::Universal(missing_code.to_raw()))
        ),
        Err(QueryError::NoGlobalContractCode { .. })
    );
}

/// A view at genesis height 0 still installs the state.
#[test]
fn test_view_call_with_state_init_at_genesis() {
    init_test_logger();
    let env = TestLoopBuilder::new().genesis_height(0).enable_rpc().build();
    let genesis_hash = *env.rpc_node().client().chain.genesis().hash();
    let public_key = SecretKey::from_seed(KeyType::ED25519, "uaid-view-genesis").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key)]),
    });
    let result = env.rpc_node().runtime_query_at(
        genesis_hash,
        QueryRequest::CallFunction {
            account_id: state_init.derive_account_id(),
            method_name: "main".to_owned(),
            args: vec![].into(),
            state_init: Some(StateInitView::Universal(state_init.to_raw())),
        },
    );
    // Key-only, so the call finds no code.
    assert_matches!(
        result,
        Err(QueryError::ContractExecutionError {
            error: FunctionCallError::CompilationError(CompilationError::CodeDoesNotExist { .. }),
            ..
        })
    );
}

/// The whole relayerless flow end to end: fund a `0u` id, read back the two
/// facts a client needs, and let the account sign for itself with a key no
/// account holds yet. Unlike the `apply`-level tests this also exercises RPC
/// admission and chunk production, which resolve the signer independently.
#[test]
fn test_self_signed_state_init() {
    init_test_logger();
    let mut env = Env::setup();

    let secret_key = SecretKey::from_seed(KeyType::ED25519, "self-signed-init");
    let public_key = secret_key.public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();

    // Somebody funds the address. Nothing else is needed from them: no state
    // init, no signature, no knowledge of the account's keys.
    env.transfer(&account, Balance::from_near(3));

    // The account can now bootstrap itself. Both inputs come from one view call,
    // which is the only place they are available: there is no access key to ask.
    let view = env.view_account(&account);
    assert_eq!(view.state, AccountState::Uninitialized);
    let nonce = view.bootstrap_nonce.expect("an uninitialized account exposes its nonce") + 1;

    let signer = InMemorySigner::from_secret_key(account.clone(), secret_key);
    let tx = SignedTransaction::from_actions(
        nonce,
        account.clone(),
        account.clone(),
        &signer,
        vec![Action::UniversalStateInit(Box::new(UniversalStateInitAction {
            state_init: state_init.to_raw(),
            deposit: Balance::ZERO,
        }))],
        env.block_hash(),
    );
    env.run_tx(tx);

    // The account is live, and the key it signed with is now a real access key.
    let initialized = env.view_account(&account);
    assert_eq!(initialized.state, AccountState::Initialized);
    assert_eq!(initialized.bootstrap_nonce, None);
    let access_key = env.env.rpc_node().view_access_key_query(&account, &public_key).unwrap();
    assert!(
        matches!(access_key.permission, AccessKeyPermissionView::FullAccess),
        "the key that signed the bootstrap must now be installed, got {:?}",
        access_key.permission
    );
}

/// A relayer creating a universal account from nothing: one transaction that
/// creates the account, installs its state and keys, and funds it.
///
/// Here the state init leads and the transfer lands on the account it created.
/// [`test_relayer_creates_funds_and_calls_in_one_tx`] covers the other order,
/// where the transfer is what brings the account into existence.
#[test]
fn create_and_fund_universal_account_in_one_tx() {
    init_test_logger();
    let mut env = Env::setup();

    let public_key = SecretKey::from_seed(KeyType::ED25519, "create-and-fund").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(public_key.clone())]),
    });
    let account = state_init.derive_account_id();
    let funded = Balance::from_near(1);

    let signer_id = env.user_account.clone();
    let signer = create_user_test_signer(&signer_id);
    let tx = SignedTransaction::from_actions(
        env.next_nonce(),
        signer_id,
        account.clone(),
        &signer,
        vec![
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            })),
            Action::Transfer(TransferAction { deposit: funded }),
        ],
        env.block_hash(),
    );
    env.run_tx(tx);

    let view = env.view_account(&account);
    assert_eq!(view.state, AccountState::Initialized, "the account must be created and set up");
    assert_eq!(view.amount, funded, "and funded, in the same transaction");
    let access_key = env.env.rpc_node().view_access_key_query(&account, &public_key).unwrap();
    assert!(
        matches!(access_key.permission, AccessKeyPermissionView::FullAccess),
        "the committed key must be installed, got {:?}",
        access_key.permission
    );
}

/// The relayer-paid batch from the UA design notes: fund the account, install
/// its state, and call its contract, all in one transaction signed by somebody
/// else. Self-signed init must not have restricted this: it is a separate flow
/// and it has to keep working against an already-existing uninitialized account.
#[test]
fn test_relayer_transfer_then_init_then_call() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let account = state_init.derive_account_id();

    // Deliberately pre-created, so this covers the batch landing on an account
    // funded by some earlier transaction. Creation by the batch's own leading
    // transfer is test_relayer_creates_funds_and_calls_in_one_tx.
    env.transfer(&account, Balance::from_yoctonear(1));

    let signer_id = env.user_account.clone();
    let signer = create_user_test_signer(&signer_id);
    let tx = SignedTransaction::from_actions(
        env.next_nonce(),
        signer_id,
        account.clone(),
        &signer,
        vec![
            Action::Transfer(TransferAction { deposit: Balance::from_near(1) }),
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            })),
            Action::function_call("log_something", vec![], Gas::from_teragas(100)),
        ],
        env.block_hash(),
    );
    env.run_tx(tx);

    let initialized = env.view_account(&account);
    assert_eq!(initialized.state, AccountState::Initialized);
    assert_eq!(
        initialized.global_contract_account_id.as_ref(),
        Some(&env.global_contract_account),
        "the batched state init must have installed the contract"
    );
}

/// The same batch against an id that holds nothing yet: the leading transfer is
/// what brings the account into existence, so the relayer needs no prior
/// transaction and the account no prior funding. This is the pattern the `0u`
/// scheme is meant to serve, and the one implicit-creation case where a transfer
/// may be followed by other actions.
#[test]
fn test_relayer_creates_funds_and_calls_in_one_tx() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let account = state_init.derive_account_id();
    assert!(env.try_view_account(&account).is_err(), "nothing at the id before the batch runs");

    let funded = Balance::from_near(1);
    let signer_id = env.user_account.clone();
    let signer = create_user_test_signer(&signer_id);
    let tx = SignedTransaction::from_actions(
        env.next_nonce(),
        signer_id,
        account.clone(),
        &signer,
        vec![
            Action::Transfer(TransferAction { deposit: funded }),
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            })),
            Action::function_call("log_something", vec![], Gas::from_teragas(100)),
        ],
        env.block_hash(),
    );
    env.run_tx(tx);

    let view = env.view_account(&account);
    assert_eq!(view.state, AccountState::Initialized, "the account must be created and set up");
    assert_eq!(view.amount, funded, "the transfer that created it must also leave it funded");
    assert_eq!(
        view.global_contract_account_id.as_ref(),
        Some(&env.global_contract_account),
        "the batched state init must have installed the contract"
    );
}

/// The third batch shape the UA design notes name: the init leads, so it is what
/// creates the account, and the transfer and call that follow both land on an
/// account that is already set up. Nothing here needs the implicit-creation gate;
/// this pins the composition, since the pieces are only covered separately by
/// [`create_and_fund_universal_account_in_one_tx`] and
/// [`test_universal_state_init_then_function_call`].
#[test]
fn test_relayer_init_funds_then_calls_in_one_tx() {
    init_test_logger();
    let mut env = Env::setup();
    let code = env.deploy_global_contract();

    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: Some(code),
        data: BTreeMap::new(),
        access_keys: BTreeSet::new(),
    });
    let account = state_init.derive_account_id();
    let funded = Balance::from_near(2);

    let signer_id = env.user_account.clone();
    let signer = create_user_test_signer(&signer_id);
    let tx = SignedTransaction::from_actions(
        env.next_nonce(),
        signer_id,
        account.clone(),
        &signer,
        vec![
            // No deposit on the init: it only backstops storage staking and is
            // refunded when the account needs none, so the transfer below is the
            // whole of the account's balance.
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            })),
            Action::Transfer(TransferAction { deposit: funded }),
            Action::function_call("log_something", vec![], Gas::from_teragas(100)),
        ],
        env.block_hash(),
    );
    env.run_tx(tx);

    let view = env.view_account(&account);
    assert_eq!(view.state, AccountState::Initialized);
    assert_eq!(
        view.global_contract_account_id.as_ref(),
        Some(&env.global_contract_account),
        "the leading state init must have installed the contract"
    );
    assert_eq!(view.amount, funded, "the transfer after the init must land too");
}

/// The relayer may fund and initialize the account, but not make itself an owner
/// of it. `AddKey` after the init runs against an account the init has already
/// initialized, so the only thing left refusing it is `actor_id`: creating an
/// account by transfer must not claim the account's own authority for the rest of
/// the receipt.
#[test]
fn test_relayer_cannot_add_key_to_account_it_creates() {
    init_test_logger();
    let mut env = Env::setup();

    let owner_key = SecretKey::from_seed(KeyType::ED25519, "rightful-owner").public_key();
    let state_init = UniversalStateInit::V1(UniversalStateInitV1 {
        code: None,
        data: BTreeMap::new(),
        access_keys: BTreeSet::from([PublicKeyHandle::from(owner_key)]),
    });
    let account = state_init.derive_account_id();
    let relayer_key = SecretKey::from_seed(KeyType::ED25519, "relayer-key").public_key();

    let signer_id = env.user_account.clone();
    let signer = create_user_test_signer(&signer_id);
    let tx = SignedTransaction::from_actions(
        env.next_nonce(),
        signer_id,
        account.clone(),
        &signer,
        vec![
            Action::Transfer(TransferAction { deposit: Balance::from_near(1) }),
            Action::UniversalStateInit(Box::new(UniversalStateInitAction {
                state_init: state_init.to_raw(),
                deposit: Balance::ZERO,
            })),
            Action::AddKey(Box::new(AddKeyAction {
                public_key: relayer_key,
                access_key: AccessKey::full_access(),
            })),
        ],
        env.block_hash(),
    );
    let outcome = env.env.rpc_runner().execute_tx(tx, Duration::seconds(5)).expect("valid tx");
    let FinalExecutionStatus::Failure(TxExecutionError::ActionError(err)) = outcome.status else {
        panic!("expected an action error, got {:?}", outcome.status);
    };
    assert_matches!(
        err.kind,
        ActionErrorKind::ActorNoPermission { .. },
        "a relayer must not inherit the authority of the account it created"
    );

    // The receipt rolled back, so the account was never created either.
    assert!(env.try_view_account(&account).is_err(), "the failed batch must leave nothing behind");
}
