use near_async::time::{Duration, Instant};
use near_chain_configs::{Genesis, GenesisValidationMode};
use near_crypto::{InMemorySigner, Signer};
use near_network::tcp::ListenerAddr;
use near_primitives::hash::CryptoHash;
use near_primitives::serialize::to_base64;
use near_primitives::state_record::StateRecord;
use near_primitives::transaction::SignedTransaction;
use near_primitives::types::{AccountId, Balance, BlockHeight, Nonce};
use near_store::config::SplitStorageConfig;
use nearcore::config::Config;
use serde_json::{Value, json};
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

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
    /// One client per node, so its connections are reused. A new connection per call runs out
    /// of local ports when a test polls in a loop.
    rpc_client: reqwest::blocking::Client,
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
            let rpc_client = reqwest::blocking::Client::new();
            nodes.push(Node { home, public_addr, rpc_port, rpc_client, boot_nodes, process: None });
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
        self.process = Some(command.spawn().unwrap());
        wait_for(Duration::seconds(30), || self.try_rpc("status", json!([])).is_ok());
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
        self.rpc_client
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

    pub fn head_height(&self) -> BlockHeight {
        self.rpc("block", json!({ "finality": "optimistic" }))["header"]["height"].as_u64().unwrap()
    }

    pub fn head_hash(&self) -> CryptoHash {
        let header = &self.rpc("block", json!({ "finality": "optimistic" }))["header"];
        header["hash"].as_str().unwrap().parse().unwrap()
    }

    /// The next nonce of `signer`'s access key.
    pub fn next_nonce(&self, signer: &Signer) -> Nonce {
        let access_key = self.rpc(
            "query",
            json!({
                "request_type": "view_access_key",
                "finality": "optimistic",
                "account_id": signer.get_account_id(),
                "public_key": signer.public_key(),
            }),
        );
        access_key["nonce"].as_u64().unwrap() + 1
    }

    /// Sends `tx` and waits until it and all its receipts are final. Returns the RPC result.
    pub fn send_tx_and_wait(&self, tx: &SignedTransaction) -> Value {
        self.send_tx_until(tx, "FINAL")
    }

    /// Sends `tx` without waiting for it to be included.
    pub fn send_tx_async(&self, tx: &SignedTransaction) {
        self.send_tx_until(tx, "NONE");
    }

    /// Waits until `tx`, sent earlier, and all its receipts are final. Returns the RPC result.
    pub fn wait_tx_final(&self, tx: &SignedTransaction) -> Value {
        self.rpc(
            "tx",
            json!({
                "tx_hash": tx.get_hash(),
                "sender_account_id": tx.transaction.signer_id(),
                "wait_until": "FINAL",
            }),
        )
    }

    fn send_tx_until(&self, tx: &SignedTransaction, wait_until: &str) -> Value {
        let signed_tx_base64 = to_base64(&borsh::to_vec(tx).unwrap());
        self.rpc(
            "send_tx",
            json!({ "signed_tx_base64": signed_tx_base64, "wait_until": wait_until }),
        )
    }

    /// Runs until the node's head is at `height` or above.
    pub fn wait_for_height(&self, height: BlockHeight, timeout: Duration) {
        wait_for(timeout, || self.head_height() >= height);
    }

    /// Calls JSON-RPC `method` and returns its result. Panics on an error response.
    pub fn rpc(&self, method: &str, params: Value) -> Value {
        match self.try_rpc(method, params.clone()) {
            Ok(result) => result,
            Err(error) => panic!("{method} {params} failed: {error}"),
        }
    }

    /// Calls JSON-RPC `method` and returns its result, or the error response or transport error.
    pub fn try_rpc(&self, method: &str, params: Value) -> Result<Value, Value> {
        let request =
            json!({ "jsonrpc": "2.0", "id": "dontcare", "method": method, "params": params });
        let response = self
            .rpc_client
            .post(format!("http://127.0.0.1:{}", self.rpc_port))
            .header("Content-Type", "application/json")
            .body(request.to_string())
            // `send_tx` waits a few blocks for finality.
            .timeout(Duration::seconds(30).unsigned_abs())
            .send()
            .and_then(|response| response.text())
            .map_err(|error| json!(format!("{error:?}")))?;
        let response: Value =
            serde_json::from_str(&response).map_err(|error| json!(error.to_string()))?;
        match response.get("result") {
            Some(result) => Ok(result.clone()),
            None => Err(response["error"].clone()),
        }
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
