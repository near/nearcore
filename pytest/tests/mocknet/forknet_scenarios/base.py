"""
This script is used to define release tests for forknet.
"""

import copy
import os
import pathlib
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from enum import Enum
from typing import Optional

from mirror import (CommandContext, amend_binaries_cmd, clear_scheduled_cmds,
                    get_nodes_pending_new_test, hard_reset_cmd, new_test_cmd,
                    run_remote_cmd, run_remote_download_file,
                    run_remote_upload_file, start_nodes_cmd, start_traffic_cmd,
                    stop_nodes_cmd, update_config_cmd, upload_local_neard)
from utils import ScheduleMode, PartitionSelector

sys.path.append(str(pathlib.Path(__file__).resolve().parents[2] / 'lib'))
from configured_logger import logger


def time_to_str(time):
    return time.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')


class NodeHardware:
    """
    Hardware configuration for validators.
    """

    @dataclass
    class Config:
        # The number of chunk producers.
        num_chunk_producer_seats: int
        # The number of chunk validators.
        num_chunk_validator_seats: int

        def chunk_producers_hosts(self) -> int:
            pass

        def only_chunk_validators_hosts(self) -> int:
            pass

    class SameConfig(Config):
        """
        All validators have the same hardware.
        """

        def chunk_producers_hosts(self) -> int:
            return self.num_chunk_validator_seats

        def only_chunk_validators_hosts(self) -> int:
            return 0

    class SmallChunkValidatorsConfig(Config):
        """
        Separate chunk producers and validators hardware.
        """

        def chunk_producers_hosts(self) -> int:
            return self.num_chunk_producer_seats

        def only_chunk_validators_hosts(self) -> int:
            return self.num_chunk_validator_seats - self.num_chunk_producer_seats


@dataclass
class RpcWipeTrigger:
    """
    When to wipe the RPC nodes.
    """
    # Wait until the chain is this many epochs past the genesis.
    epoch: int
    # Also wait until the protocol version of the chain is higher than the
    # genesis one. Never triggers in a test without a protocol upgrade.
    after_protocol_upgrade: bool = False


class TestSetup:
    """
    Base class for all test cases.
    Do not use this class directly, use the subclasses instead and initialize the
    variables in the __init__ method.
    """

    def __init__(self, args):
        self.args = args
        # The forknet image height.
        self.start_height = args.start_height
        # The unique id of the forknet.
        self.unique_id = args.unique_id
        # The new chain id for the forknet genesis.
        # We set the chain id to "mocknet" to trigger neard code paths restricted by the chain id.
        # You can change this value to any other string but chain id bound features may change the behavior of the test.
        # "mainnet" checks are too restrictive and will break the test.
        self.new_chain_id = "mocknet"
        # The genesis protocol version.
        self.genesis_protocol_version = getattr(args,
                                                'genesis_protocol_version',
                                                None)
        self.has_archival = False
        self.has_state_dumper = False
        # Where the traffic generator reads the source chain from: the RPC
        # backup home by default, or a cloud archive reader home on the traffic
        # host (`mirror.py start-traffic --source-cloud-archive`).
        self.source_cloud_archive: bool = False
        self.source_home: Optional[str] = None
        # Adds a non-validating RPC node that tracks all shards.
        self.has_rpc = False
        # When set, the RPC nodes are wiped and started from scratch once the
        # trigger is reached. Requires `has_rpc`.
        self.rpc_wipe_trigger: RpcWipeTrigger | None = None
        # When set, overrides the transaction validity period of the genesis,
        # which is otherwise the one of the forked chain capped at 2 epochs.
        self.transaction_validity_period = None
        # How long the network is kept before the automatic cleanup. When not
        # set, the default of the workflow is used.
        self.expected_running_minutes = None
        self.tracing_server = False
        # The GCP regions to be used for the nodes.
        self.regions = None
        # Hardware configuration for validators
        self.node_hardware_config = None
        # The base binary url to be used for the nodes.
        self.neard_binary_url = getattr(args, 'neard_binary_url', None)
        self.upgrade_delay_minutes = 0
        # The new binary url to be used for the nodes.
        self.neard_upgrade_binary_url = getattr(args,
                                                'neard_upgrade_binary_url',
                                                None)
        # The forked genesis's min_gas_price, in yoctoNEAR per gas. fork-network
        # copies it from the mainnet genesis (1e9), but mainnet runs at 1e8:
        # nearcore uses MIN_GAS_PRICE_NEP_92_FIX in place of the genesis value
        # only for genesis protocol version 29, and the forked genesis has a
        # later one. At 1e9 busy mainnet signers run out of NEAR on the forknet
        # and their mirrored transactions fail with NotEnoughBalance or
        # LackBalanceForState. None keeps the value fork-network copies.
        self.genesis_min_gas_price: Optional[int] = 100_000_000

    def fail_if_args_not_set(self):
        """
        Fail if the required arguments are not set.
        """
        if self.start_height is None:
            raise ValueError("Start height is not set")
        if self.genesis_protocol_version is None:
            raise ValueError("Genesis protocol version is not set")
        if self.neard_binary_url is None:
            raise ValueError("Neard binary url is not set")
        if self.node_hardware_config is None:
            raise ValueError("Node hardware config is not set")
        return self

    def _needs_upgrade(self):
        """
        Check if the test needs to go through the upgrade process.
        """
        return self.neard_upgrade_binary_url is not None and self.neard_upgrade_binary_url != ''

    # Remote root for binaries shipped from the workflow runner. Each slot
    # lives in its own subdir so two artifacts named `neard` don't collide.
    _LOCAL_BINARY_REMOTE_ROOT = '/home/ubuntu/forknet-binaries'

    def _materialize_local_binary(self, url, slot):
        """If `url` points to a local file on this runner, scp it to every
        targeted node under a per-slot subdir and return the remote path that
        download-binaries.sh should link. Otherwise return `url` unchanged."""
        if not url or not os.path.isfile(url):
            return url
        remote_dir = f'{self._LOCAL_BINARY_REMOTE_ROOT}/{slot}'
        logger.info(
            f"local neard detected for slot '{slot}' at {url}; uploading to {remote_dir} on all nodes"
        )
        remote_path = upload_local_neard(self.args, url, remote_dir)
        logger.info(f"slot '{slot}' neard remote path: {remote_path}")
        return remote_path

    def init_env(self):
        """
        Setup the forknet environment for the test.
        """
        logger.info(
            f"Initializing environment for test case {self.args.test_case}")
        # When the workflow ships a freshly-built binary as a GHA artifact, the
        # URL is actually a path on the runner. Push it to the nodes first so
        # download-binaries.sh links a local path instead of downloading it at
        # hard_reset time.
        self.neard_binary_url = self._materialize_local_binary(
            self.neard_binary_url, 'start')
        self.neard_upgrade_binary_url = self._materialize_local_binary(
            self.neard_upgrade_binary_url, 'upgrade')
        # Load test state orchestrator
        init_args = copy.deepcopy(self.args)
        init_args.neard_binary_url = self.neard_binary_url
        init_args.neard_upgrade_binary_url = self.neard_upgrade_binary_url
        init_args.yes = True
        init_args.gcs_state_sync = self.has_state_dumper
        hard_reset_cmd(CommandContext(init_args))

        # Clear scheduled commands.
        logger.info(f"Clearing scheduled commands.")
        clear_args = copy.deepcopy(self.args)
        clear_args.filter = '*'
        clear_scheduled_cmds(CommandContext(clear_args))

    def before_test_setup(self):
        """
        This command will be called before the test case is created.
        """
        pass

    def _setup_archival(self):
        """
        Setup archival for the test.
        """
        # TODO: move this to a helper script on the hosts.
        cfg_args = copy.deepcopy(self.args)
        cfg_args.host_filter = '.*archival.*'
        cfg_args.set = ';'.join([
            'archive=true', 'gc_num_epochs_to_keep=3', 'save_trie_changes=true',
            'split_storage.enable_split_storage_view_client=true',
            'cold_store.path="/home/ubuntu/.near/cold"',
            'tracked_shards_config="AllShards"',
            'store.load_mem_tries_for_tracked_shards=false'
        ])
        update_config_cmd(CommandContext(cfg_args))

        run_args = copy.deepcopy(self.args)
        run_args.host_filter = '.*archival.*'
        run_args.cmd = "rm -rf /home/ubuntu/.near/cold /home/ubuntu/.near/validator_key.json && /home/ubuntu/.near/forknet/binaries/neard0 database change-db-kind --new-kind Hot change-hot"
        run_remote_cmd(CommandContext(run_args))

    def set_genesis_min_gas_price(self):
        """
        Write genesis_min_gas_price into the setup genesis on every host.
        new-test copies that file into the node's home, and fork-network
        set-validators takes min_gas_price from it for the forked genesis.
        Hosts without a setup genesis (chunk validators without state) get the
        forked genesis from the first validator later, so they are skipped.
        """
        if self.genesis_min_gas_price is None:
            return
        logger.info(
            f"Setting the genesis min_gas_price to {self.genesis_min_gas_price}"
        )
        jq_cmd = f"""[ ! -f "$G" ] || {{ jq '.min_gas_price = "{self.genesis_min_gas_price}"' "$G" > "$G.tmp" && mv "$G.tmp" "$G"; }}"""
        run_cmd_args = copy.deepcopy(self.args)
        run_cmd_args.host_type = 'nodes'
        run_cmd_args.cmd = f'G="$HOME/.near/setup/genesis.json"; {jq_cmd}'
        run_remote_cmd(CommandContext(run_cmd_args))
        run_cmd_args.host_type = 'traffic'
        run_cmd_args.cmd = f'G="$HOME/.near/target/setup/genesis.json"; {jq_cmd}'
        run_remote_cmd(CommandContext(run_cmd_args))

    def _setup_rpc(self):
        """
        Setup the RPC nodes for the test.
        """
        # new-test creates a validator key on every node. Remove it so that the
        # RPC nodes cannot stake and become validators.
        run_args = copy.deepcopy(self.args)
        run_args.host_type = 'nodes'
        run_args.host_filter = self.RPC_HOST_FILTER
        run_args.cmd = "rm -f /home/ubuntu/.near/validator_key.json"
        run_remote_cmd(CommandContext(run_args))

    def new_test(self):
        """
        Create a new test case.
        """
        self.set_genesis_min_gas_price()

        new_test_args = copy.deepcopy(self.args)
        new_test_args.epoch_length = self.epoch_len
        new_test_args.genesis_protocol_version = self.genesis_protocol_version
        new_test_args.num_validators = self.node_hardware_config.num_chunk_validator_seats
        # Set all seats to the lower value. This will be increased later in epoch config.
        new_test_args.num_seats = self.node_hardware_config.num_chunk_producer_seats
        new_test_args.new_chain_id = self.new_chain_id
        new_test_args.yes = True
        new_test_args.gcs_state_sync = self.has_state_dumper
        new_test_args.state_source = 'dump'
        new_test_args.patches_path = None

        new_test_cmd(CommandContext(new_test_args))

    def wait_for_network_to_be_ready(self):
        """
        Wait for the network to be ready.
        """
        ctx = CommandContext(self.args)
        not_ready_nodes = ctx.get_targeted()
        while True:
            not_ready_nodes = get_nodes_pending_new_test(not_ready_nodes)
            if len(not_ready_nodes) == 0:
                break

            not_ready_nodes_msg = f"{[node.name() for node in not_ready_nodes[:3]]}..."
            logger.info(
                f"Waiting for network to be ready. {len(not_ready_nodes)} nodes not ready: {not_ready_nodes_msg}"
            )
            time.sleep(1)
        logger.info("Network is ready.")

    def _share_epoch_configs(self):
        """
        Share the latest epoch configs with the nodes.
        """
        # Download the epoch configs from the traffic node.
        # It potentially has the latest epoch configs.
        tmp_dir = tempfile.mkdtemp()
        download_args = copy.deepcopy(self.args)
        download_args.host_type = 'traffic'
        download_args.src = "~/.near/target/epoch_configs"
        download_args.dst = tmp_dir
        run_remote_download_file(CommandContext(download_args))

        # Copy the epoch configs to the rest of the nodes.
        upload_args = copy.deepcopy(self.args)
        upload_args.host_type = 'nodes'
        upload_args.src = f'{tmp_dir}/epoch_configs/*'
        upload_args.dst = '~/.near/epoch_configs/'
        run_remote_upload_file(CommandContext(upload_args))

    def _amend_epoch_config(self, jq_field):
        # TODO: move this in the helper scripts on the hosts.
        """
        Amend the epoch config with the given jq field.
        """
        jq_cmd = f"""-type f -name "*.json" -exec sh -c 'jq "{jq_field}" $1 > $1.tmp && mv $1.tmp $1' _ {{}} \;"""
        cmd_node = f"find ~/.near/epoch_configs/ {jq_cmd}"
        cmd_traffic = f"find ~/.near/target/epoch_configs/ {jq_cmd}"
        run_cmd_args = copy.deepcopy(self.args)
        run_cmd_args.host_type = 'nodes'
        run_cmd_args.cmd = cmd_node
        run_remote_cmd(CommandContext(run_cmd_args))
        run_cmd_args.host_type = 'traffic'
        run_cmd_args.cmd = cmd_traffic
        run_remote_cmd(CommandContext(run_cmd_args))

    def amend_epoch_config(self):
        if self._needs_upgrade():
            # We need to share the epoch configs before the upgrade.
            # TODO: use the binary on the host to generate the new epoch configs.
            self._share_epoch_configs()
        self._amend_epoch_config(
            f".num_chunk_validator_seats = {self.node_hardware_config.num_chunk_validator_seats}"
        )

    def amend_genesis(self):
        """
        Set transaction_validity_period in genesis.json to the one of the test
        case, or else cap it at 2 * epoch_len so it stays below gc intervals.
        Gc'ing before the validity period is over is forbidden by network
        config validation.
        """
        if self.transaction_validity_period is not None:
            validity_period = self.transaction_validity_period
        else:
            validity_period = (f"([.transaction_validity_period, "
                               f"{2 * self.epoch_len}] | min)")
        jq = f".transaction_validity_period = {validity_period}"
        sh = f"""sh -c 'jq "{jq}" $1 > $1.tmp && mv $1.tmp $1' _"""
        run_cmd_args = copy.deepcopy(self.args)
        run_cmd_args.host_type = 'nodes'
        run_cmd_args.cmd = f"{sh} ~/.near/genesis.json"
        run_remote_cmd(CommandContext(run_cmd_args))
        run_cmd_args.host_type = 'traffic'
        run_cmd_args.cmd = f"{sh} ~/.near/target/genesis.json"
        run_remote_cmd(CommandContext(run_cmd_args))

    def amend_configs_before_test_start(self):
        """
        Amend the configs for the test.
        """
        if self.has_archival:
            self._setup_archival()
        if self.has_rpc:
            self._setup_rpc()

    def start_network(self):
        """
        mirror start-nodes
        """
        start_nodes_args = copy.deepcopy(self.args)
        start_nodes_args.batch_interval_millis = None
        start_nodes_args.source_cloud_archive = self.source_cloud_archive
        start_nodes_args.source_home = self.source_home
        start_traffic_cmd(CommandContext(start_nodes_args))

    def _schedule_upgrade_nodes_every_n_minutes(self, minutes):
        """
        Make 4 batches of upgrades.
        The nodes should already have the upgrade binary on index 1.
        """
        if self.neard_upgrade_binary_url == '':
            return

        reference_time = datetime.now() + timedelta(
            minutes=self.upgrade_delay_minutes)
        for i in range(1, 5):
            self.schedule_binary_upgrade(reference_time,
                                         i * minutes,
                                         binary_idx=1,
                                         partition=PartitionSelector(
                                             partitions_range=(i, i),
                                             total_partitions=4))

    def schedule_binary_upgrade(self,
                                reference_time: datetime | None,
                                minutes: int,
                                binary_idx: int,
                                partition: PartitionSelector | None = None):
        upgrade_time = (reference_time or
                        datetime.now()) + timedelta(minutes=minutes)
        start_nodes_args = copy.deepcopy(self.args)
        start_nodes_args.host_type = 'nodes'
        start_nodes_args.binary_idx = binary_idx
        start_nodes_args.select_partition = partition
        start_nodes_args.on = ScheduleMode(mode="calendar",
                                           value=time_to_str(upgrade_time))
        start_nodes_args.schedule_id = f"start-neard{binary_idx}-in-{minutes}m"
        start_nodes_cmd(CommandContext(start_nodes_args))

    # Matches the hosts of the RPC nodes, named `mocknet-<mocknet id>-rpc-<hex>`.
    # Anchored at the end so that a unique id containing "rpc" does not select
    # every host.
    RPC_HOST_FILTER = r'-rpc-[0-9a-f]+$'

    def _start_rpc_wipe_and_restart(self):
        """
        Start a script on the RPC nodes that waits for `rpc_wipe_trigger`, then
        deletes the data dir and starts the node from scratch. The node comes
        back with only the genesis, so it has to epoch sync and then state sync
        from its peers.
        """
        if not self.has_rpc:
            raise ValueError("The test case does not have RPC nodes")

        trigger = self.rpc_wipe_trigger
        cmd = f"bash .near/forknet/wipe-and-restart.sh {trigger.epoch}"
        if trigger.after_protocol_upgrade:
            cmd += " after-protocol-upgrade"

        # The script waits for a long time, so it runs as a scheduled command.
        run_cmd_args = copy.deepcopy(self.args)
        run_cmd_args.host_type = 'nodes'
        run_cmd_args.host_filter = self.RPC_HOST_FILTER
        run_cmd_args.cmd = cmd
        run_cmd_args.on = ScheduleMode(mode="active", value="1s")
        run_cmd_args.schedule_id = "rpc-wipe-and-restart"
        run_remote_cmd(CommandContext(run_cmd_args))

    class StakeAction(Enum):
        STAKE = "stake"
        UNSTAKE = "unstake"

    def _send_stake_proposal(self,
                             action: StakeAction,
                             reference_time: datetime | None = None,
                             minutes: int | None = None,
                             partition: PartitionSelector | None = None):
        """
        Send a stake proposal to the nodes.
        Either stake the full amount or unstake the full amount.
        Can either be scheduled or run immediately.
        """
        run_cmd_args = copy.deepcopy(self.args)
        run_cmd_args.host_type = 'nodes'
        run_cmd_args.select_partition = partition
        run_cmd_args.cmd = f"sh .near/forknet/send-stake-proposal.sh"
        if action == self.StakeAction.UNSTAKE:
            run_cmd_args.cmd += " 0"

        if minutes is not None:
            stake_time = (reference_time or
                          datetime.now()) + timedelta(minutes=minutes)
            run_cmd_args.on = ScheduleMode(mode="calendar",
                                           value=time_to_str(stake_time))
            run_cmd_args.schedule_id = f"stake-proposal-{action.value}"
        run_remote_cmd(CommandContext(run_cmd_args))

    def after_test_start(self):
        """
        Use this event to run any commands after the test is started.
        """
        # Schedule the nodes to upgrade to the new binary every n minutes.
        # self._schedule_upgrade_nodes_every_n_minutes(40)
        if self.rpc_wipe_trigger is not None:
            self._start_rpc_wipe_and_restart()
