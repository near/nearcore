"""
Forknet test cases for state sync, without binary upgrades.
"""
import copy

from mirror import CommandContext, run_remote_cmd

from .base import TestSetup, NodeHardware

# The forknet images keep the mainnet database version, which master's neard no
# longer migrates from. 2.15 migrates it to a version master supports.
MIGRATION_BINARY_URL = 'https://s3-us-west-1.amazonaws.com/build.nearprotocol.com/nearcore/Linux-x86_64/2.15.0-rc.1/neard'


class TestStateSync(TestSetup):
    """
    Test case:
    - Runs one binary for the whole test, no upgrade.
    - Shuffles the chunk producers' shards every epoch, so producers state sync
      the shards they rotate into.
    - A state dumper writes the state parts to GCS, nodes sync from there.

    Required arguments:
        - neard_binary_url: The neard binary to run.
        - genesis_protocol_version: The protocol version of the forked genesis.
    """

    def __init__(self, args):
        super().__init__(args)
        if self._needs_upgrade():
            raise ValueError(f"{type(self).__name__} does not run upgrades")
        self.node_hardware_config = NodeHardware.SameConfig(
            num_chunk_producer_seats=10, num_chunk_validator_seats=12)
        # ~75 min at 2 bps: the dump and the catch-up of mainnet sized shards
        # both have to finish within an epoch.
        self.epoch_len = 9000
        self.has_state_dumper = True
        self.regions = "us-east1,europe-west4,asia-east1,us-west1"

    def before_test_setup(self):
        """
        Migrate the image's database with MIGRATION_BINARY_URL. new-test runs
        the migrations with the test binary, which can't open an old database.
        """
        super().before_test_setup()
        binary = '/tmp/neard-migration'
        for host_type, setup_dir in [('nodes', '~/.near/setup'),
                                     ('traffic', '~/.near/target/setup')]:
            run_cmd_args = copy.deepcopy(self.args)
            run_cmd_args.host_type = host_type
            run_cmd_args.cmd = (
                f'[ ! -d {setup_dir} ] || {{ '
                f'curl -fsSL --retry 3 -o {binary} {MIGRATION_BINARY_URL} && '
                f'chmod +x {binary} && '
                f'{binary} --home {setup_dir} database run-migrations; }}')
            run_remote_cmd(CommandContext(run_cmd_args))

    def amend_epoch_config(self):
        super().amend_epoch_config()
        self._amend_epoch_config(
            ".shuffle_shard_assignment_for_chunk_producers = true")


class TestStateSyncFromPeers(TestStateSync):
    """
    Same as TestStateSync, but without a state dumper: nodes get the state parts
    from their peers.
    """

    def __init__(self, args):
        super().__init__(args)
        self.has_state_dumper = False
