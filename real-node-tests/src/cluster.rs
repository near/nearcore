use futures::FutureExt;
use futures::future::BoxFuture;
use near_async::time::{Duration, Instant};
use near_chain_configs::{Genesis, GenesisValidationMode};
use near_crypto::{InMemorySigner, PublicKey, PublicKeyOrHandle, Signer};
use near_jsonrpc_client_internal::{JsonRpcClient, RpcTransport};
use near_jsonrpc_primitives::errors::{RpcError, RpcErrorKind};
use near_jsonrpc_primitives::message::Message;
use near_jsonrpc_primitives::types::query::{QueryResponseKind, RpcQueryRequest};
use near_jsonrpc_primitives::types::transactions::{RpcTransactionStatusRequest, TransactionInfo};
use near_network::tcp::ListenerAddr;
use near_primitives::hash::CryptoHash;
use near_primitives::state_record::StateRecord;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{AccountId, Balance, BlockHeight, BlockReference, Gas, Nonce};
use near_primitives::views::{
    AccountView, BlockView, FinalExecutionOutcomeView, FinalExecutionStatus, QueryRequest,
    StatusResponse, TxExecutionStatus,
};
use near_store::config::SplitStorageConfig;
use nearcore::config::Config;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};

/// How many lines of each node's log a failed test prints.
const LOG_LINES_ON_FAILURE: usize = 30;

/// A local cluster of `neard` processes. The nodes are killed when it is dropped, and their home
/// directories are kept if the test failed.
pub struct Cluster {
    pub nodes: Vec<Node>,
    dir: Option<tempfile::TempDir>,
}

pub struct Node {
    pub home: PathBuf,
    /// The node's network address, as `<node public key>@<ip>:<port>`, which is also the form a
    /// boot node takes.
    pub public_addr: String,
    rpc_port: u16,
    /// One HTTP client per node, so its connections are reused. A new connection per call runs
    /// out of local ports when a test polls in a loop.
    http_client: reqwest::blocking::Client,
    client: JsonRpcClient,
    /// The last nonce used per access key, shared by all nodes of the cluster.
    nonces: Arc<Mutex<HashMap<(AccountId, PublicKey), Nonce>>>,
    boot_nodes: Option<String>,
    process: Option<Child>,
}

/// Sets up a [`Cluster`]. Node `i` has account `test{i}`, whose key is the node's validator key.
/// The validators come first, then the other nodes.
pub struct ClusterBuilder {
    num_validators: usize,
    num_non_validators: usize,
    num_shards: usize,
    genesis_changes: Vec<Box<dyn Fn(&mut Genesis)>>,
    config_changes: Vec<Box<dyn Fn(&mut Config)>>,
    node_config_changes: Vec<(usize, Box<dyn Fn(&mut Config)>)>,
}

impl ClusterBuilder {
    pub fn new() -> Self {
        Self {
            num_validators: 1,
            num_non_validators: 0,
            num_shards: 1,
            genesis_changes: vec![],
            config_changes: vec![],
            node_config_changes: vec![],
        }
    }

    pub fn validators(mut self, num_validators: usize) -> Self {
        self.num_validators = num_validators;
        self
    }

    pub fn non_validators(mut self, num_non_validators: usize) -> Self {
        self.num_non_validators = num_non_validators;
        self
    }

    pub fn shards(mut self, num_shards: usize) -> Self {
        self.num_shards = num_shards;
        self
    }

    pub fn epoch_length(self, epoch_length: u64) -> Self {
        self.genesis(move |genesis| genesis.config.epoch_length = epoch_length)
    }

    /// Edits every node's genesis. A transaction validity period longer than two epochs is cut
    /// to two epochs afterwards, the most `neard` accepts.
    pub fn genesis(mut self, change: impl Fn(&mut Genesis) + 'static) -> Self {
        self.genesis_changes.push(Box::new(change));
        self
    }

    /// Edits every node's config.
    pub fn config(mut self, change: impl Fn(&mut Config) + 'static) -> Self {
        self.config_changes.push(Box::new(change));
        self
    }

    /// Edits the config of node `index`, after [`Self::config`].
    pub fn node_config(mut self, index: usize, change: impl Fn(&mut Config) + 'static) -> Self {
        self.node_config_changes.push((index, Box::new(change)));
        self
    }

    /// Creates the node homes and applies the changes, like [`Self::start`], but leaves every
    /// node stopped, so a test can change them and start them in its own order.
    pub fn build(self) -> Cluster {
        let dir = tempfile::Builder::new().prefix("real-node-tests").tempdir().unwrap();
        let status = Command::new(neard_binary())
            .arg("--home")
            .arg(dir.path())
            .args(["localnet", "--validators", &self.num_validators.to_string()])
            .args(["--non-validators", &self.num_non_validators.to_string()])
            .args(["--shards", &self.num_shards.to_string()])
            .args(["--tracked-shards", "none", "--prefix", "test"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "neard localnet failed");

        let num_nodes = self.num_validators + self.num_non_validators;
        let ports: Vec<(u16, u16)> = (0..num_nodes).map(|_| (free_port(), free_port())).collect();
        let public_addr = |index: usize, port: u16| {
            let node_key = read_json(&dir.path().join(format!("test{index}/node_key.json")));
            format!("{}@127.0.0.1:{port}", node_key["public_key"].as_str().unwrap())
        };
        let boot_node = public_addr(0, ports[0].0);
        let nonces = Arc::default();
        let mut nodes = vec![];
        for (index, (network_port, rpc_port)) in ports.into_iter().enumerate() {
            let home = dir.path().join(format!("test{index}"));
            let mut genesis =
                Genesis::from_file(home.join("genesis.json"), GenesisValidationMode::UnsafeFast)
                    .unwrap();
            for change in &self.genesis_changes {
                change(&mut genesis);
            }
            let max_validity_period = 2 * genesis.config.epoch_length;
            if genesis.config.transaction_validity_period > max_validity_period {
                genesis.config.transaction_validity_period = max_validity_period;
            }
            genesis.to_file(home.join("genesis.json"));

            let public_addr = public_addr(index, network_port);
            let mut config = Config::from_file_skip_validation(&home.join("config.json")).unwrap();
            config.network.addr = format!("127.0.0.1:{network_port}");
            config.network.public_addrs = vec![public_addr.parse().unwrap()];
            config.network.allow_private_ip_in_public_addrs = true;
            config.rpc.as_mut().unwrap().addr =
                ListenerAddr::new(SocketAddr::from(([127, 0, 0, 1], rpc_port)));
            config.consensus.min_num_peers = usize::from(num_nodes > 1);
            for change in &self.config_changes {
                change(&mut config);
            }
            for (_, change) in self.node_config_changes.iter().filter(|(i, _)| *i == index) {
                change(&mut config);
            }
            // An archival node keeps old data in a cold store.
            if config.archive && config.cold_store.is_none() {
                let mut cold_store = config.store.clone();
                cold_store.path = Some("cold-data".into());
                config.cold_store = Some(cold_store);
                config.save_trie_changes = Some(true);
                config.split_storage = Some(SplitStorageConfig {
                    enable_split_storage_view_client: true,
                    cold_store_loop_sleep_duration: Duration::milliseconds(100),
                    ..SplitStorageConfig::default()
                });
            }
            config.write_to_file(&home.join("config.json")).unwrap();

            let boot_nodes = (index > 0).then(|| boot_node.clone());
            let http_client = reqwest::blocking::Client::new();
            let transport = BlockingTransport {
                http_client: http_client.clone(),
                url: format!("http://127.0.0.1:{rpc_port}"),
            };
            let client = JsonRpcClient::new_with_transport(Arc::new(transport));
            nodes.push(Node {
                home,
                public_addr,
                rpc_port,
                http_client,
                client,
                nonces: Arc::clone(&nonces),
                boot_nodes,
                process: None,
            });
        }
        Cluster { nodes, dir: Some(dir) }
    }

    /// Creates the node homes with `neard localnet`, applies the changes and starts the nodes.
    pub fn start(self) -> Cluster {
        // Built before the nodes start, so a failed start still kills them and keeps the logs.
        let mut cluster = self.build();
        for node in &mut cluster.nodes {
            node.start();
        }
        cluster
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            node.kill();
        }
        let dir = self.dir.take().unwrap();
        if std::thread::panicking() {
            // Nayduck keeps only the test's own output, so print the end of each node's log.
            for node in &self.nodes {
                let log = fs::read_to_string(node.home.join("stderr")).unwrap_or_default();
                let lines: Vec<&str> = log.lines().collect();
                let tail = &lines[lines.len().saturating_sub(LOG_LINES_ON_FAILURE)..];
                eprintln!("--- last {} lines of {}/stderr", tail.len(), node.home.display());
                eprintln!("{}", tail.join("\n"));
            }
            eprintln!("node homes and logs kept at {}", dir.into_path().display());
        }
    }
}

impl Node {
    /// Starts `neard run` and waits until its RPC answers. Output goes to `stdout` and `stderr`
    /// in the node's home.
    pub fn start(&mut self) {
        assert!(self.process.is_none(), "node at {} is already running", self.home.display());
        let output = |name: &str| {
            fs::OpenOptions::new().create(true).append(true).open(self.home.join(name)).unwrap()
        };
        let mut command = Command::new(neard_binary());
        command.arg("--home").arg(&self.home).arg("run");
        if let Some(boot_nodes) = &self.boot_nodes {
            command.args(["--boot-nodes", boot_nodes]);
        }
        command
            .env("RUST_BACKTRACE", "1")
            // Lets a test start nodes with `adversarial_mode`.
            .env("ADVERSARY_CONSENT", "1")
            .env("RUST_LOG", std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()))
            .stdin(Stdio::null())
            .stdout(output("stdout"))
            .stderr(output("stderr"));
        // A test killed at its timeout does not drop the cluster. On Linux the node then still
        // dies, because it gets `SIGKILL` when the thread that started it exits.
        #[cfg(target_os = "linux")]
        // SAFETY: `prctl` is async-signal-safe and the closure uses no state shared with the
        // parent process.
        unsafe {
            use std::os::unix::process::CommandExt;
            command.pre_exec(|| {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        self.process = Some(command.spawn().unwrap());
        wait_for(Duration::seconds(30), || self.call(|client| client.status()).is_ok());
    }

    pub fn kill(&mut self) {
        if let Some(mut process) = self.process.take() {
            process.kill().unwrap();
            process.wait().unwrap();
        }
    }

    /// Runs `neard --home <home> <args>` to completion, for a subcommand such as `replay-archive`.
    pub fn run_neard(&self, args: &[&str]) -> std::process::Output {
        Command::new(neard_binary()).arg("--home").arg(&self.home).args(args).output().unwrap()
    }

    /// Sends `SIGHUP`, which makes the node reload the updatable parts of its config, such as the
    /// validator key file.
    pub fn reload_config(&self) {
        let pid = self.process.as_ref().expect("the node is not running").id();
        let status = Command::new("kill").args(["-HUP", &pid.to_string()]).status().unwrap();
        assert!(status.success(), "kill -HUP {pid} failed");
    }

    /// The node's Prometheus metrics, in the text format.
    pub fn metrics(&self) -> String {
        self.http_client
            .get(format!("http://127.0.0.1:{}/metrics", self.rpc_port))
            .send()
            .and_then(|response| response.text())
            .unwrap()
    }

    /// The `ip:port` the node listens on for peers.
    pub fn network_socket_addr(&self) -> &str {
        self.public_addr.split_once('@').unwrap().1
    }

    /// Makes the node use `boot_node` (a [`Self::public_addr`]) from its next start.
    pub fn set_boot_node(&mut self, boot_node: String) {
        self.boot_nodes = Some(boot_node);
    }

    /// Edits the node's config file. A running node only sees some changes, after
    /// [`Self::reload_config`]; the rest apply at its next start.
    pub fn update_config(&self, change: impl FnOnce(&mut Config)) {
        let path = self.home.join("config.json");
        let mut config = Config::from_file_skip_validation(&path).unwrap();
        change(&mut config);
        config.write_to_file(&path).unwrap();
    }

    /// Kills the node and starts it again.
    pub fn restart(&mut self) {
        self.kill();
        self.start();
    }

    /// The node's validator key. `neard localnet` gives the node's account the same key.
    pub fn signer(&self) -> Signer {
        InMemorySigner::from_file(&self.home.join("validator_key.json")).unwrap()
    }

    pub fn account_id(&self) -> AccountId {
        self.signer().get_account_id()
    }

    /// Calls the node with its typed JSON-RPC client, for example
    /// `node.call(|client| client.validators(None))`.
    pub fn call<T>(
        &self,
        request: impl FnOnce(&JsonRpcClient) -> BoxFuture<'static, Result<T, RpcError>>,
    ) -> Result<T, RpcError> {
        // The transport is blocking, so the future is ready when `request` returns.
        futures::executor::block_on(request(&self.client))
    }

    pub fn block(&self, reference: BlockReference) -> BlockView {
        self.try_block(reference).unwrap()
    }

    pub fn try_block(&self, reference: BlockReference) -> Result<BlockView, RpcError> {
        self.call(|client| client.block(reference))
    }

    /// The node's head block.
    pub fn head(&self) -> BlockView {
        self.block(BlockReference::latest())
    }

    pub fn head_height(&self) -> BlockHeight {
        self.head().header.height
    }

    pub fn head_hash(&self) -> CryptoHash {
        self.head().header.hash
    }

    pub fn status(&self) -> StatusResponse {
        self.call(|client| client.status()).unwrap()
    }

    /// Runs `request` on the state at the head.
    pub fn query(&self, request: QueryRequest) -> Result<QueryResponseKind, RpcError> {
        self.query_at(BlockReference::latest(), request)
    }

    pub fn query_at(
        &self,
        block_reference: BlockReference,
        request: QueryRequest,
    ) -> Result<QueryResponseKind, RpcError> {
        let request = RpcQueryRequest { block_reference, request };
        self.call(|client| client.query(request)).map(|response| response.kind)
    }

    pub fn view_account(&self, account_id: &AccountId) -> Result<AccountView, RpcError> {
        self.view_account_at(BlockReference::latest(), account_id)
    }

    pub fn view_account_at(
        &self,
        block_reference: BlockReference,
        account_id: &AccountId,
    ) -> Result<AccountView, RpcError> {
        let request = QueryRequest::ViewAccount { account_id: account_id.clone() };
        match self.query_at(block_reference, request)? {
            QueryResponseKind::ViewAccount(account) => Ok(account),
            kind => panic!("unexpected view_account response {kind:?}"),
        }
    }

    /// Calls view method `method_name` of `account_id` and returns its result.
    pub fn call_function(&self, account_id: &AccountId, method_name: &str, args: &[u8]) -> Vec<u8> {
        let request = QueryRequest::CallFunction {
            account_id: account_id.clone(),
            method_name: method_name.to_string(),
            args: args.to_vec().into(),
            state_init: None,
        };
        match self.query(request).unwrap() {
            QueryResponseKind::CallResult(result) => result.result,
            kind => panic!("unexpected call_function response {kind:?}"),
        }
    }

    /// The next nonce for `signer`'s access key. The first call reads the key's nonce from the
    /// chain, later calls count up locally, so transactions sent before earlier ones land still
    /// get distinct nonces.
    pub fn next_nonce(&self, signer: &Signer) -> Nonce {
        let key = (signer.get_account_id(), signer.public_key());
        let mut nonces = self.nonces.lock().unwrap();
        let nonce = nonces.entry(key).or_insert_with(|| {
            let request = QueryRequest::ViewAccessKey {
                account_id: signer.get_account_id(),
                public_key: PublicKeyOrHandle::PublicKey(signer.public_key()),
            };
            match self.query(request).unwrap() {
                QueryResponseKind::AccessKey(access_key) => access_key.nonce,
                kind => panic!("unexpected view_access_key response {kind:?}"),
            }
        });
        *nonce += 1;
        *nonce
    }

    pub fn tx_send_money(
        &self,
        signer: &Signer,
        receiver_id: &AccountId,
        amount: Balance,
    ) -> SignedTransaction {
        SignedTransaction::send_money(
            self.next_nonce(signer),
            signer.get_account_id(),
            receiver_id.clone(),
            signer,
            amount,
            self.head_hash(),
        )
    }

    /// Deploys `code` to `signer`'s own account.
    pub fn tx_deploy_contract(&self, signer: &Signer, code: Vec<u8>) -> SignedTransaction {
        SignedTransaction::deploy_contract(
            self.next_nonce(signer),
            &signer.get_account_id(),
            code,
            signer,
            self.head_hash(),
        )
    }

    pub fn tx_call(
        &self,
        signer: &Signer,
        contract_id: &AccountId,
        method_name: &str,
        args: Vec<u8>,
        deposit: Balance,
        gas: Gas,
    ) -> SignedTransaction {
        SignedTransaction::call(
            self.next_nonce(signer),
            signer.get_account_id(),
            contract_id.clone(),
            signer,
            deposit,
            method_name.to_string(),
            args,
            gas,
            self.head_hash(),
        )
    }

    /// Creates `new_account_id` with `amount` and a full access key `public_key`.
    pub fn tx_create_account(
        &self,
        signer: &Signer,
        new_account_id: &AccountId,
        amount: Balance,
        public_key: PublicKey,
    ) -> SignedTransaction {
        SignedTransaction::create_account(
            self.next_nonce(signer),
            signer.get_account_id(),
            new_account_id.clone(),
            amount,
            public_key,
            signer,
            self.head_hash(),
        )
    }

    /// Deletes `signer`'s own account and sends its balance to `beneficiary_id`.
    pub fn tx_delete_account(
        &self,
        signer: &Signer,
        beneficiary_id: &AccountId,
    ) -> SignedTransaction {
        SignedTransaction::delete_account(
            self.next_nonce(signer),
            signer.get_account_id(),
            signer.get_account_id(),
            beneficiary_id.clone(),
            signer,
            self.head_hash(),
        )
    }

    /// Sends `tx`, waits until it and all its receipts are final, and returns its success value.
    /// Panics if it failed.
    #[track_caller]
    pub fn run_tx(&self, tx: &SignedTransaction) -> Vec<u8> {
        let outcome = self.execute_tx(tx);
        match &outcome.status {
            FinalExecutionStatus::SuccessValue(value) => value.clone(),
            _ => panic!("transaction failed: {outcome:?}"),
        }
    }

    /// Sends `tx` and waits until it and all its receipts are final.
    pub fn execute_tx(&self, tx: &SignedTransaction) -> FinalExecutionOutcomeView {
        let response = self.call(|client| client.send_tx(tx.clone(), TxExecutionStatus::Final));
        response.unwrap().final_execution_outcome.unwrap().into_outcome()
    }

    /// Sends `tx` without waiting for it to be included.
    pub fn send_tx_async(&self, tx: &SignedTransaction) {
        self.call(|client| client.send_tx(tx.clone(), TxExecutionStatus::None)).unwrap();
    }

    /// Waits until `tx`, sent earlier, and all its receipts are final.
    pub fn wait_tx_final(&self, tx: &SignedTransaction) -> FinalExecutionOutcomeView {
        let request = RpcTransactionStatusRequest {
            transaction_info: TransactionInfo::TransactionId {
                tx_hash: tx.get_hash(),
                sender_account_id: tx.transaction.signer_id().clone(),
            },
            wait_until: TxExecutionStatus::Final,
        };
        let response = self.call(|client| client.tx(request)).unwrap();
        response.final_execution_outcome.unwrap().into_outcome()
    }

    /// Runs until the node's head is at `height` or above.
    pub fn wait_for_height(&self, height: BlockHeight, timeout: Duration) {
        wait_for(timeout, || self.head_height() >= height);
    }

    /// Calls JSON-RPC `method`, for a method the typed client does not have. Panics on an error.
    pub fn rpc(&self, method: &str, params: Value) -> Value {
        let request = Message::request(method.to_string(), params.clone());
        let response =
            futures::executor::block_on(self.client.transport.send_jsonrpc_request(request, false));
        match response {
            Ok(Message::Response(response)) => match response.result {
                Ok(result) => result,
                Err(error) => panic!("{method} {params} failed: {error:?}"),
            },
            other => panic!("{method} {params} failed: {other:?}"),
        }
    }
}

/// The name of a handler error, such as `UNKNOWN_ACCOUNT`.
pub fn error_name(error: &RpcError) -> &str {
    match &error.error_struct {
        Some(RpcErrorKind::HandlerError(error)) => error["name"].as_str().unwrap(),
        _ => panic!("not a handler error: {error:?}"),
    }
}

/// Sends JSON-RPC requests with a blocking HTTP client, so the typed client's futures are ready
/// when they are created.
struct BlockingTransport {
    http_client: reqwest::blocking::Client,
    url: String,
}

impl RpcTransport for BlockingTransport {
    fn send_http_request(
        &self,
        endpoint: &str,
        body: Vec<u8>,
        _response_size_limit: usize,
        extra_headers: &[(&str, &str)],
    ) -> BoxFuture<'static, Result<(reqwest::StatusCode, Vec<u8>), String>> {
        let mut request = self
            .http_client
            .post(format!("{}{endpoint}", self.url))
            .header("Content-Type", "application/json")
            .body(body)
            // `send_tx` waits a few blocks for finality.
            .timeout(Duration::seconds(30).unsigned_abs());
        for (name, value) in extra_headers {
            request = request.header(*name, *value);
        }
        let response = request
            .send()
            .and_then(|response| Ok((response.status(), response.bytes()?.to_vec())))
            .map_err(|error| format!("{error:?}"));
        futures::future::ready(response).boxed()
    }
}

/// [`std::thread::sleep`] for a [`Duration`].
pub fn sleep(duration: Duration) {
    std::thread::sleep(duration.unsigned_abs());
}

/// Runs `condition` every 100 ms until it returns true. Panics after `timeout`.
pub fn wait_for(timeout: Duration, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !condition() {
        assert!(Instant::now() < deadline, "condition not met within {timeout:?}");
        sleep(Duration::milliseconds(100));
    }
}

/// The code of test contract `name` (for example `backwards_compatible_rs_contract.wasm`), as
/// built into the `neard` under test.
pub fn test_contract(name: &str) -> Vec<u8> {
    let output = Command::new(neard_binary())
        .args(["dump-test-contracts", "--contract-name", name])
        .output()
        .unwrap();
    assert!(output.status.success(), "neard dump-test-contracts {name} failed");
    output.stdout
}

/// The `neard` to run: `NEARD_PATH`, or `target/debug/neard` from the repository root, which is
/// where nayduck puts it. Build it with the same features as the tests.
fn neard_binary() -> PathBuf {
    if let Ok(path) = std::env::var("NEARD_PATH") {
        return PathBuf::from(path);
    }
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    [Path::new("target/debug/neard").to_path_buf(), repo_root.join("target/debug/neard")]
        .into_iter()
        .find(|path| path.exists())
        .expect("no neard binary: build one with the tests' features and set NEARD_PATH")
}

/// Sets the stake of validator `account_id` at genesis, in its validator entry and its account.
pub fn set_stake(genesis: &mut Genesis, account_id: &str, stake: Balance) {
    let validator =
        genesis.config.validators.iter_mut().find(|v| v.account_id == account_id).unwrap();
    validator.amount = stake;
    for record in &mut genesis.force_read_records().0 {
        if let StateRecord::Account { account_id: id, account } = record {
            if id == account_id {
                account.set_locked(stake).unwrap();
            }
        }
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn read_json(path: &Path) -> Value {
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}
