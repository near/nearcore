"""
Forknet test cases for state sync, without binary upgrades.
"""
from .base import TestSetup, NodeHardware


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
