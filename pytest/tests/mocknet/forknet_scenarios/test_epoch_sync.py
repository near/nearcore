"""
Test case classes for epoch sync tests on forknet.
"""
from .base import TestSetup, NodeHardware, RpcWipeTrigger


class TestEpochSync(TestSetup):
    """
    Test case:
    - An RPC node deletes its data and syncs from scratch: epoch sync, header
      sync, state sync of all shards and block sync.
    Features:
        - 5 validators in one region, each one a chunk producer for a fifth of
          the shards.
        - RPC node, wiped 4 epochs in.
        - 6 hour epochs, state sync has to complete within one epoch.
        - Transaction validity period of 1 epoch, mainnet has 2.
        - No state dumper, state sync is peer-to-peer.
        - No archival nodes.
        - With an upgrade binary, all nodes are upgraded in the first epoch and
          the RPC node is wiped only after the protocol upgrade.

    Required arguments:
        - neard_binary_url: The URL of the starting neard binary.
        - genesis_protocol_version: The starting protocol version to use for the network.
    Optional arguments:
        - neard_upgrade_binary_url: The URL of the neard binary to upgrade to.
    """

    def __init__(self, args):
        super().__init__(args)
        # A chunk producer keeps the memtries of its shards in memory. The
        # memtries of all shards do not fit in the memory of one host: about
        # 130 GB for the 10 shards of mainnet at height 220587532, on hosts
        # with 128 GB. With 5 chunk producers, a host has 2 shards. The RPC
        # node tracks all shards without memtries.
        self.node_hardware_config = NodeHardware.SameConfig(
            num_chunk_producer_seats=5, num_chunk_validator_seats=5)
        self.epoch_len = 36000  # 36000 blocks * 0.6s / 60 / 60 = 6h
        self.has_state_dumper = False
        self.has_archival = False
        self.has_rpc = True
        # The test is about sync, so the latency between regions does not
        # matter.
        self.regions = "europe-west4"

        # A node accepts an epoch sync proof only from a peer that is more than
        # this many blocks past the start of the epoch the proof is for. The
        # proof is for the epoch two before the current one, so with the 2
        # epochs of mainnet it is only just acceptable at the start of an
        # epoch. 1 epoch leaves a whole epoch of margin.
        self.transaction_validity_period = self.epoch_len

        # At the start of every epoch the nodes store the proof for the epoch
        # two before it, and they serve the stored proof. A proof covers the
        # epochs from epoch 1 to the one it is for, and a node accepts only a
        # proof of at least 2 epochs. The proof stored at the start of epoch 3
        # covers epoch 1 only, so the first one a node accepts is stored at the
        # start of epoch 4, for epochs 1 and 2.
        wipe_epoch = 4
        self.rpc_wipe_trigger = RpcWipeTrigger(
            epoch=wipe_epoch, after_protocol_upgrade=self._needs_upgrade())

        # Upgrade a quarter of the nodes at a time, all within the first epoch.
        # The protocol upgrade then happens at the start of epoch 2, two epochs
        # before the RPC node is wiped.
        self.upgrade_delay_minutes = 60
        self.upgrade_interval_minutes = 15

        # Keep the network for 33 hours. The wipe is 24 hours in, which leaves
        # one epoch for state sync and 3 hours for block sync.
        self.expected_running_minutes = 33 * 60

    def after_test_start(self):
        """
        Use this event to run any commands after the test is started.
        """
        super().after_test_start()
        if self._needs_upgrade():
            self._schedule_upgrade_nodes_every_n_minutes(
                self.upgrade_interval_minutes)
