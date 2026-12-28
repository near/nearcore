#!/usr/bin/env python3
"""
Checks that RPC calls of cluster.BaseNode raise the built-in
ConnectionRefusedError when the node does not listen yet. The mocknet tooling
waits for nodes with these calls. NayDuck installs the newest geventhttpclient,
so this test also detects a release that changes the error.

    python3 pytest/tests/mocknet/test_rpc_connection_refused.py
"""
import pathlib
import socket
import sys
import unittest

sys.path.append(str(pathlib.Path(__file__).resolve().parents[2] / 'lib'))

from cluster import BaseNode


class NodeWithRpcAddress(BaseNode):

    def __init__(self, rpc_address):
        super().__init__()
        self.rpc_address = rpc_address

    def rpc_addr(self):
        return self.rpc_address


class RpcConnectionRefusedTest(unittest.TestCase):

    def setUp(self):
        with socket.socket() as unused_port_socket:
            unused_port_socket.bind(('127.0.0.1', 0))
            closed_address = unused_port_socket.getsockname()
        self.node = NodeWithRpcAddress(closed_address)

    def test_json_rpc_raises_connection_refused_error(self):
        with self.assertRaises(ConnectionRefusedError):
            self.node.json_rpc('validators', [None])

    def test_get_status_raises_connection_refused_error(self):
        with self.assertRaises(ConnectionRefusedError):
            self.node.get_status()


if __name__ == '__main__':
    unittest.main()
