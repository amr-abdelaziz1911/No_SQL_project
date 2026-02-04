"""
Persistence tests: data survives server restart.

Covers:
  - Set then graceful exit then Get (data via snapshot)
  - Set then kill -9 then Get (data via WAL replay)
"""

import time
import pytest

from nosql_kvstore.client import KVClient
from tests.conftest import (
    start_server_process,
    stop_server_process,
    find_free_port,
    wait_for_port,
)


class TestGracefulRestart:
    """Set data, gracefully stop the server, restart, verify data is there."""

    def test_set_exit_get(self, server_port, tmp_data_dir):
        # Start server
        proc = start_server_process(server_port, tmp_data_dir)

        # Write data
        client = KVClient("127.0.0.1", server_port)
        client.set("persist_key", "persist_value")
        assert client.get("persist_key") == "persist_value"
        client.close()

        # Graceful stop
        stop_server_process(proc, graceful=True)
        time.sleep(0.5)

        # Restart on same port and data dir
        proc2 = start_server_process(server_port, tmp_data_dir)

        # Verify data persisted
        client2 = KVClient("127.0.0.1", server_port)
        assert client2.get("persist_key") == "persist_value"
        client2.close()

        stop_server_process(proc2)

    def test_bulk_set_exit_get(self, server_port, tmp_data_dir):
        proc = start_server_process(server_port, tmp_data_dir)

        client = KVClient("127.0.0.1", server_port)
        pairs = [(f"pk_{i}", f"pv_{i}") for i in range(50)]
        client.bulk_set(pairs)
        client.close()

        stop_server_process(proc, graceful=True)
        time.sleep(0.5)

        proc2 = start_server_process(server_port, tmp_data_dir)
        client2 = KVClient("127.0.0.1", server_port)
        for i in range(50):
            assert client2.get(f"pk_{i}") == f"pv_{i}"
        client2.close()

        stop_server_process(proc2)


class TestHardKillRestart:
    """Set data, kill -9 the server, restart, verify data via WAL replay."""

    def test_set_kill_get(self, server_port, tmp_data_dir):
        proc = start_server_process(server_port, tmp_data_dir)

        client = KVClient("127.0.0.1", server_port)
        client.set("wal_key", "wal_value")
        assert client.get("wal_key") == "wal_value"
        client.close()

        # Hard kill (kill -9 / TerminateProcess)
        stop_server_process(proc, graceful=False)
        time.sleep(0.5)

        # Restart
        proc2 = start_server_process(server_port, tmp_data_dir)

        client2 = KVClient("127.0.0.1", server_port)
        assert client2.get("wal_key") == "wal_value"
        client2.close()

        stop_server_process(proc2)

    def test_multiple_writes_kill_get(self, server_port, tmp_data_dir):
        proc = start_server_process(server_port, tmp_data_dir)

        client = KVClient("127.0.0.1", server_port)
        for i in range(20):
            client.set(f"wk_{i}", f"wv_{i}")
        client.close()

        stop_server_process(proc, graceful=False)
        time.sleep(0.5)

        proc2 = start_server_process(server_port, tmp_data_dir)
        client2 = KVClient("127.0.0.1", server_port)
        for i in range(20):
            assert client2.get(f"wk_{i}") == f"wv_{i}"
        client2.close()

        stop_server_process(proc2)

    def test_overwrite_kill_get(self, server_port, tmp_data_dir):
        """Overwrite a key, kill, ensure latest value survives."""
        proc = start_server_process(server_port, tmp_data_dir)

        client = KVClient("127.0.0.1", server_port)
        client.set("ow", "first")
        client.set("ow", "second")
        client.set("ow", "third")
        client.close()

        stop_server_process(proc, graceful=False)
        time.sleep(0.5)

        proc2 = start_server_process(server_port, tmp_data_dir)
        client2 = KVClient("127.0.0.1", server_port)
        assert client2.get("ow") == "third"
        client2.close()

        stop_server_process(proc2)
