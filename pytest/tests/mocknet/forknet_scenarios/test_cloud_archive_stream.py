"""
Forknet scenario for testing the cloud archive as the traffic generator's block source.
"""
from .base import TestSetup, NodeHardware


class TestCloudArchiveStream(TestSetup):
    """
    Small forknet for iterating on the mirror tool with a cloud archive source.
    - 10 chunk producers, one host each, no validator-only hosts.
    - All hosts, the traffic host too, in europe-west4, the region of the
      mainnet cloud archive bucket.
    - No shard shuffling, no archival nodes, no state dumper.
    - Epoch length 14500 (about 2h at forknet block speed).
    - Start height from --start-height: the height of a forknet image whose
      blocks the cloud archive bucket holds.
    - No upgrade step. The traffic host runs the upgrade binary when one is
      given, else the start binary. That binary must have
      `neard mirror run --source-cloud-archive`; without it the forknet gets
      no traffic.
    """

    def __init__(self, args):
        super().__init__(args)
        self.node_hardware_config = NodeHardware.SameConfig(
            num_chunk_producer_seats=10, num_chunk_validator_seats=10)
        self.epoch_len = 14500
        self.has_state_dumper = False
        self.has_archival = False
        self.tracing_server = False
        self.regions = "europe-west4"
        self.genesis_protocol_version = 88
        self.traffic_source = 'cloud'
