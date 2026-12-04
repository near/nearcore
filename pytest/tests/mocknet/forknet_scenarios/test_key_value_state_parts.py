"""
Forknet test of key-value state parts (protocol feature `KeyValueStateParts`).
"""
from .base import TestSetup, NodeHardware


class TestKeyValueStateParts(TestSetup):
    """
    Test case:
    - Runs the network from the start on one binary that creates key-value
      state parts (`StatePart::V2`). There is no upgrade.
    Features:
        - The genesis protocol version enables `KeyValueStateParts`, so every
          state part that nodes create and send is a key-value part.
        - Shard shuffle for chunk producers, so every epoch each producer
          state syncs a shard it did not track.
        - 1 producer per shard.

    Required arguments:
        - neard_binary_url: a nightly neard with `KeyValueStateParts`.
        - genesis_protocol_version: 160 or above.
    """

    def __init__(self, args):
        super().__init__(args)
        self.start_height = 220587532
        self.args.start_height = self.start_height
        self.node_hardware_config = NodeHardware.SameConfig(
            num_chunk_producer_seats=10, num_chunk_validator_seats=12)
        # A producer catches up one part at a time. 2 hours gives it time to
        # apply the largest shard in one epoch.
        self.epoch_len = 14500  # 14500 blocks / 2 bps / 60 / 60 = 2h
        # Nodes serve parts to each other; the forknet needs no state dumper.
        self.has_state_dumper = False
        self.has_archival = False
        self.regions = "europe-west1,europe-west4,us-west1"

    def amend_epoch_config(self):
        super().amend_epoch_config()
        self._amend_epoch_config(
            ".shuffle_shard_assignment_for_chunk_producers = true")
