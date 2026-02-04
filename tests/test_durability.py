"""
Durability benchmark test.

Measures how many acknowledged writes survive a hard kill (kill -9).

Method:
  1. Start server
  2. Thread 1: continuously write data, recording acknowledged keys
  3. Thread 2: kill the server randomly (process.kill)
  4. Restart server
  5. Check which acknowledged keys survived
  6. Report durability percentage
"""

import os
import sys
import time
import random
import threading

import pytest

from nosql_kvstore.client import KVClient
from tests.conftest import (
    start_server_process,
    stop_server_process,
    find_free_port,
    wait_for_port,
)


class TestDurabilityUnderKill:
    """Write continuously while randomly killing the server."""

    def test_durability_percentage(self, tmp_data_dir):
        """
        Run a writer thread and a killer thread.
        After restart, check that all acknowledged writes survived.
        Target: 100% durability.
        """
        port = find_free_port()
        proc = start_server_process(port, tmp_data_dir)

        acknowledged = []
        write_done = threading.Event()
        server_killed = threading.Event()

        def writer():
            try:
                c = KVClient("127.0.0.1", port)
                i = 0
                while not server_killed.is_set():
                    key = f"dur_{i}"
                    try:
                        if c.set(key, f"value_{i}"):
                            acknowledged.append(key)
                    except Exception:
                        break
                    i += 1
                c.close()
            except Exception:
                pass
            finally:
                write_done.set()

        def killer():
            # Wait a random time then kill
            time.sleep(random.uniform(0.3, 0.8))
            proc.kill()
            server_killed.set()

        writer_thread = threading.Thread(target=writer)
        killer_thread = threading.Thread(target=killer)

        writer_thread.start()
        killer_thread.start()

        writer_thread.join(timeout=15)
        killer_thread.join(timeout=15)

        proc.wait(timeout=5)
        time.sleep(0.5)

        # Restart
        proc2 = start_server_process(port, tmp_data_dir)
        client = KVClient("127.0.0.1", port)

        survived = 0
        lost_keys = []
        for key in acknowledged:
            if client.get(key) is not None:
                survived += 1
            else:
                lost_keys.append(key)

        total = len(acknowledged)
        durability_pct = (survived / total * 100) if total > 0 else 100

        client.close()
        stop_server_process(proc2)

        print(f"\n=== Durability Report ===")
        print(f"Total acknowledged writes: {total}")
        print(f"Survived after kill -9:    {survived}")
        print(f"Lost:                      {len(lost_keys)}")
        print(f"Durability:                {durability_pct:.2f}%")

        if lost_keys:
            print(f"Lost keys (first 10):      {lost_keys[:10]}")

        # We target 100% durability with WAL + fsync
        assert durability_pct == 100.0, (
            f"Durability is {durability_pct:.2f}%, lost {len(lost_keys)} keys"
        )

    def test_repeated_kill_durability(self, tmp_data_dir):
        """
        Kill and restart the server multiple times while writing.
        All acknowledged writes from all rounds should survive.
        """
        port = find_free_port()
        all_acknowledged = []
        num_rounds = 3

        for round_num in range(num_rounds):
            proc = start_server_process(port, tmp_data_dir)

            acknowledged = []
            server_killed = threading.Event()

            def writer(ack_list, killed_event, rnd):
                try:
                    c = KVClient("127.0.0.1", port)
                    i = 0
                    while not killed_event.is_set():
                        key = f"rd{rnd}_k{i}"
                        try:
                            if c.set(key, f"rd{rnd}_v{i}"):
                                ack_list.append(key)
                        except Exception:
                            break
                        i += 1
                    c.close()
                except Exception:
                    pass

            def killer(killed_event, p):
                time.sleep(random.uniform(0.2, 0.5))
                p.kill()
                killed_event.set()

            wt = threading.Thread(target=writer, args=(acknowledged, server_killed, round_num))
            kt = threading.Thread(target=killer, args=(server_killed, proc))

            wt.start()
            kt.start()
            wt.join(timeout=10)
            kt.join(timeout=10)

            proc.wait(timeout=5)
            time.sleep(0.3)

            all_acknowledged.extend(acknowledged)

        # Final restart and check
        proc = start_server_process(port, tmp_data_dir)
        client = KVClient("127.0.0.1", port)

        lost = 0
        for key in all_acknowledged:
            if client.get(key) is None:
                lost += 1

        total = len(all_acknowledged)
        durability_pct = (1 - lost / total) * 100 if total > 0 else 100

        client.close()
        stop_server_process(proc)

        print(f"\n=== Repeated Kill Durability ===")
        print(f"Rounds: {num_rounds}")
        print(f"Total acknowledged: {total}")
        print(f"Lost: {lost}")
        print(f"Durability: {durability_pct:.2f}%")

        assert durability_pct == 100.0, f"Lost {lost} of {total} acknowledged writes"
