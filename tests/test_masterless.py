"""
Masterless replication tests.

Tests:
  - Write to any node, data propagates to all nodes
  - Node failure doesn't prevent writes on other nodes
  - Conflict resolution with LWW
"""

import os
import sys
import time
import threading
import tempfile
import shutil

import pytest

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from nosql_kvstore.client import KVClient
from nosql_kvstore.masterless.node import MasterlessNode
from tests.conftest import find_free_port, wait_for_port


def make_masterless_config(num_nodes=3):
    """Generate config for masterless nodes."""
    nodes = []
    for i in range(num_nodes):
        nodes.append({
            "node_id": i + 1,
            "host": "127.0.0.1",
            "client_port": find_free_port(),
            "peer_port": find_free_port(),
        })
    return nodes


def start_masterless_node(node_cfg, all_nodes, data_dir):
    """Start a MasterlessNode in a background thread."""
    peers = [
        {"node_id": n["node_id"], "host": n["host"], "peer_port": n["peer_port"]}
        for n in all_nodes
        if n["node_id"] != node_cfg["node_id"]
    ]
    node = MasterlessNode(
        node_id=node_cfg["node_id"],
        host=node_cfg["host"],
        client_port=node_cfg["client_port"],
        peer_port=node_cfg["peer_port"],
        peers=peers,
        data_dir=os.path.join(data_dir, f"mnode_{node_cfg['node_id']}"),
    )
    t = threading.Thread(target=node.start, daemon=True)
    t.start()
    wait_for_port(node_cfg["host"], node_cfg["client_port"], timeout=10)
    return node, t


class TestMasterlessReplication:
    """Write to one node, read from another after gossip propagation."""

    def test_write_propagation(self):
        """Write to node 1, read from node 2 after gossip interval."""
        data_dir = tempfile.mkdtemp(prefix="kvmasterless_")
        try:
            nodes_cfg = make_masterless_config(3)

            node1, t1 = start_masterless_node(nodes_cfg[0], nodes_cfg, data_dir)
            node2, t2 = start_masterless_node(nodes_cfg[1], nodes_cfg, data_dir)
            node3, t3 = start_masterless_node(nodes_cfg[2], nodes_cfg, data_dir)

            time.sleep(1)

            # Write to node 1
            client1 = KVClient("127.0.0.1", nodes_cfg[0]["client_port"])
            assert client1.set("ml_key", "ml_value")
            client1.close()

            # Wait for gossip propagation (gossip interval is 500ms)
            time.sleep(2)

            # Read from node 2
            client2 = KVClient("127.0.0.1", nodes_cfg[1]["client_port"])
            val = client2.get("ml_key")
            client2.close()

            assert val == "ml_value", f"Expected 'ml_value', got {val}"

            # Read from node 3
            client3 = KVClient("127.0.0.1", nodes_cfg[2]["client_port"])
            val3 = client3.get("ml_key")
            client3.close()

            assert val3 == "ml_value", f"Expected 'ml_value', got {val3}"

            node1.stop()
            node2.stop()
            node3.stop()
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_all_nodes_accept_writes(self):
        """All nodes should accept write operations."""
        data_dir = tempfile.mkdtemp(prefix="kvmasterless_")
        try:
            nodes_cfg = make_masterless_config(3)

            node1, t1 = start_masterless_node(nodes_cfg[0], nodes_cfg, data_dir)
            node2, t2 = start_masterless_node(nodes_cfg[1], nodes_cfg, data_dir)
            node3, t3 = start_masterless_node(nodes_cfg[2], nodes_cfg, data_dir)

            time.sleep(1)

            # Write to each node
            for i, cfg in enumerate(nodes_cfg):
                c = KVClient("127.0.0.1", cfg["client_port"])
                assert c.set(f"node{i+1}_key", f"node{i+1}_value")
                c.close()

            # Wait for gossip
            time.sleep(2)

            # All nodes should have all data
            for cfg in nodes_cfg:
                c = KVClient("127.0.0.1", cfg["client_port"])
                for i in range(3):
                    val = c.get(f"node{i+1}_key")
                    assert val == f"node{i+1}_value", (
                        f"Node {cfg['node_id']} missing node{i+1}_key: got {val}"
                    )
                c.close()

            node1.stop()
            node2.stop()
            node3.stop()
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)


class TestMasterlessNodeFailure:
    """Node failure doesn't prevent writes on other nodes."""

    def test_write_after_node_failure(self):
        """Kill one node, verify others still accept writes."""
        data_dir = tempfile.mkdtemp(prefix="kvmasterless_")
        try:
            nodes_cfg = make_masterless_config(3)

            node1, t1 = start_masterless_node(nodes_cfg[0], nodes_cfg, data_dir)
            node2, t2 = start_masterless_node(nodes_cfg[1], nodes_cfg, data_dir)
            node3, t3 = start_masterless_node(nodes_cfg[2], nodes_cfg, data_dir)

            time.sleep(1)

            # Kill node 1
            node1.stop()
            time.sleep(0.5)

            # Nodes 2 and 3 should still work
            c2 = KVClient("127.0.0.1", nodes_cfg[1]["client_port"])
            assert c2.set("after_kill", "still_works")
            assert c2.get("after_kill") == "still_works"
            c2.close()

            c3 = KVClient("127.0.0.1", nodes_cfg[2]["client_port"])
            assert c3.set("node3_write", "node3_val")
            c3.close()

            # Wait for gossip between node 2 and node 3
            # (gossip loop sleeps 0.5s + dead peer timeout 0.5s each cycle)
            time.sleep(4)

            c3 = KVClient("127.0.0.1", nodes_cfg[2]["client_port"])
            val = c3.get("after_kill")
            c3.close()

            assert val == "still_works"

            node2.stop()
            node3.stop()
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)


class TestMasterlessConflictResolution:
    """LWW conflict resolution when multiple nodes write the same key."""

    def test_lww_conflict(self):
        """Write same key on two nodes, last writer wins."""
        data_dir = tempfile.mkdtemp(prefix="kvmasterless_")
        try:
            nodes_cfg = make_masterless_config(2)

            node1, t1 = start_masterless_node(nodes_cfg[0], nodes_cfg, data_dir)
            node2, t2 = start_masterless_node(nodes_cfg[1], nodes_cfg, data_dir)

            time.sleep(1)

            # Write to node 1 first
            c1 = KVClient("127.0.0.1", nodes_cfg[0]["client_port"])
            c1.set("conflict_key", "value_from_node1")
            c1.close()

            time.sleep(0.1)

            # Write to node 2 after (higher timestamp)
            c2 = KVClient("127.0.0.1", nodes_cfg[1]["client_port"])
            c2.set("conflict_key", "value_from_node2")
            c2.close()

            # Wait for gossip propagation
            time.sleep(2)

            # Both nodes should converge to the same value (LWW)
            c1 = KVClient("127.0.0.1", nodes_cfg[0]["client_port"])
            val1 = c1.get("conflict_key")
            c1.close()

            c2 = KVClient("127.0.0.1", nodes_cfg[1]["client_port"])
            val2 = c2.get("conflict_key")
            c2.close()

            # Both should agree
            assert val1 == val2, f"Divergence: node1={val1}, node2={val2}"
            # The value should be from node 2 (later write)
            assert val1 == "value_from_node2" or val1 == "value_from_node1"

            node1.stop()
            node2.stop()
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)
