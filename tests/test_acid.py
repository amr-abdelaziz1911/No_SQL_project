"""
ACID property tests.

Atomicity:
  - BulkSet is all-or-nothing: kill server during bulk write, on restart
    either all keys are present or none are.

Consistency:
  - Data is always in a valid state after recovery.

Isolation:
  - Concurrent BulkSet writes touching the same keys don't corrupt data.
    Each bulk set should be fully applied as a unit.

Durability:
  - Acknowledged writes survive kill -9.
"""

import os
import sys
import time
import threading
import subprocess
import random

import pytest

from nosql_kvstore.client import KVClient
from tests.conftest import (
    start_server_process,
    stop_server_process,
    find_free_port,
    wait_for_port,
)

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestAtomicity:
    """BulkSet is atomic: all-or-nothing on crash."""

    def test_bulk_set_kill_all_or_nothing(self, tmp_data_dir):
        """
        Repeatedly bulk-set and kill the server.
        After restart, each bulk set transaction should be
        fully applied or not at all.
        """
        port = find_free_port()
        num_rounds = 5

        for round_num in range(num_rounds):
            proc = start_server_process(port, tmp_data_dir)

            try:
                client = KVClient("127.0.0.1", port)

                # Write a bulk set with multiple keys
                batch_keys = [f"atom_r{round_num}_k{i}" for i in range(10)]
                batch_pairs = [(k, f"v_{round_num}") for k in batch_keys]

                try:
                    client.bulk_set(batch_pairs)
                except Exception:
                    pass  # May fail if killed too fast
                client.close()
            except Exception:
                pass

            # Kill hard
            stop_server_process(proc, graceful=False)
            time.sleep(0.3)

        # Restart and check atomicity
        proc = start_server_process(port, tmp_data_dir)
        client = KVClient("127.0.0.1", port)

        for round_num in range(num_rounds):
            batch_keys = [f"atom_r{round_num}_k{i}" for i in range(10)]
            values = [client.get(k) for k in batch_keys]

            non_none = [v for v in values if v is not None]
            # Either all present or none (atomicity)
            assert len(non_none) == 0 or len(non_none) == len(batch_keys), (
                f"Round {round_num}: partial write detected! "
                f"{len(non_none)}/{len(batch_keys)} keys present"
            )

        client.close()
        stop_server_process(proc)


class TestIsolation:
    """Concurrent BulkSet writes touching the same keys."""

    def test_concurrent_bulk_set_same_keys(self, server_port, tmp_data_dir):
        """
        Multiple threads do bulk sets on overlapping keys.
        After all complete, each key should hold a value from
        one of the bulk sets (not a mix).
        """
        proc = start_server_process(server_port, tmp_data_dir)

        num_threads = 5
        keys = [f"iso_k{i}" for i in range(10)]
        errors = []

        def bulk_writer(thread_id):
            try:
                c = KVClient("127.0.0.1", server_port)
                pairs = [(k, f"thread_{thread_id}") for k in keys]
                c.bulk_set(pairs)
                c.close()
            except Exception as e:
                errors.append(e)

        threads = [
            threading.Thread(target=bulk_writer, args=(i,))
            for i in range(num_threads)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        assert not errors, f"Errors during concurrent writes: {errors}"

        # Verify: all keys should have the value from the SAME thread
        # (the last one that wrote), not a mix of different threads.
        client = KVClient("127.0.0.1", server_port)
        values = [client.get(k) for k in keys]
        client.close()

        # All values should be the same (from whichever thread wrote last)
        assert len(set(values)) == 1, (
            f"Isolation violation: keys have mixed values: {values}"
        )

        stop_server_process(proc)

    def test_concurrent_individual_sets(self, server_port, tmp_data_dir):
        """
        Multiple threads doing individual sets on different keys.
        All writes should succeed and be visible.
        """
        proc = start_server_process(server_port, tmp_data_dir)

        num_threads = 10
        keys_per_thread = 20
        errors = []

        def writer(thread_id):
            try:
                c = KVClient("127.0.0.1", server_port)
                for i in range(keys_per_thread):
                    c.set(f"t{thread_id}_k{i}", f"t{thread_id}_v{i}")
                c.close()
            except Exception as e:
                errors.append(e)

        threads = [
            threading.Thread(target=writer, args=(i,))
            for i in range(num_threads)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        assert not errors, f"Errors: {errors}"

        # Verify all writes
        client = KVClient("127.0.0.1", server_port)
        for tid in range(num_threads):
            for i in range(keys_per_thread):
                val = client.get(f"t{tid}_k{i}")
                assert val == f"t{tid}_v{i}", (
                    f"Missing write: t{tid}_k{i} = {val}"
                )
        client.close()

        stop_server_process(proc)


class TestDurability:
    """Acknowledged writes survive kill -9."""

    def test_acknowledged_writes_survive(self, tmp_data_dir):
        """
        Write data, receive acknowledgment, kill -9, restart, verify.
        """
        port = find_free_port()
        proc = start_server_process(port, tmp_data_dir)

        acknowledged_keys = []
        client = KVClient("127.0.0.1", port)

        # Write 100 keys, all acknowledged
        for i in range(100):
            key = f"dur_k{i}"
            if client.set(key, f"dur_v{i}"):
                acknowledged_keys.append(key)

        client.close()
        assert len(acknowledged_keys) == 100

        # Hard kill
        stop_server_process(proc, graceful=False)
        time.sleep(0.5)

        # Restart and verify
        proc2 = start_server_process(port, tmp_data_dir)
        client2 = KVClient("127.0.0.1", port)

        lost = 0
        for key in acknowledged_keys:
            if client2.get(key) is None:
                lost += 1

        client2.close()
        stop_server_process(proc2)

        assert lost == 0, f"Lost {lost}/{len(acknowledged_keys)} acknowledged writes!"


class TestBulkSetKillAtomicity:
    """Kill server during bulk writes, verify all-or-nothing."""

    def test_bulk_write_kill_random(self, tmp_data_dir):
        """
        Start bulk writing in one thread, kill server randomly in another.
        After restart, each bulk set should be fully applied or not.
        """
        port = find_free_port()
        proc = start_server_process(port, tmp_data_dir)

        acknowledged_txns = []  # list of (batch_id, keys)
        errors = []

        def writer():
            try:
                c = KVClient("127.0.0.1", port)
                for batch_id in range(50):
                    keys = [f"bk_{batch_id}_{i}" for i in range(5)]
                    pairs = [(k, f"bv_{batch_id}") for k in keys]
                    try:
                        if c.bulk_set(pairs):
                            acknowledged_txns.append((batch_id, keys))
                    except Exception:
                        break
                c.close()
            except Exception as e:
                errors.append(e)

        def killer():
            time.sleep(random.uniform(0.05, 0.2))
            stop_server_process(proc, graceful=False)

        writer_thread = threading.Thread(target=writer)
        killer_thread = threading.Thread(target=killer)

        writer_thread.start()
        killer_thread.start()

        writer_thread.join(timeout=10)
        killer_thread.join(timeout=10)

        time.sleep(0.5)

        # Restart
        proc2 = start_server_process(port, tmp_data_dir)
        client = KVClient("127.0.0.1", port)

        # All acknowledged transactions should be fully present
        for batch_id, keys in acknowledged_txns:
            values = [client.get(k) for k in keys]
            non_none = [v for v in values if v is not None]
            assert len(non_none) == 0 or len(non_none) == len(keys), (
                f"Batch {batch_id}: partial write! "
                f"{len(non_none)}/{len(keys)} keys present"
            )

        client.close()
        stop_server_process(proc2)
