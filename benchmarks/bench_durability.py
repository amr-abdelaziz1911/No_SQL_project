"""
Durability Benchmark

Measures data loss after hard kills (kill -9 / TerminateProcess).

Method:
  1. Start server
  2. Thread 1: continuously write data, record acknowledged keys
  3. Thread 2: kill the server randomly
  4. Restart server
  5. Check which acknowledged keys survived
  6. Repeat multiple rounds

Usage:
    python -m benchmarks.bench_durability
"""

import os
import sys
import time
import random
import threading
import tempfile
import shutil

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from nosql_kvstore.client import KVClient
from tests.conftest import start_server_process, stop_server_process, find_free_port


def run_durability_round(port: int, data_dir: str, round_id: int) -> dict:
    """
    Run one durability test round.

    Returns:
        dict with total_acknowledged, survived, lost counts.
    """
    proc = start_server_process(port, data_dir)

    acknowledged = []
    server_killed = threading.Event()

    def writer():
        try:
            c = KVClient("127.0.0.1", port)
            i = 0
            while not server_killed.is_set():
                key = f"durbench_r{round_id}_k{i}"
                try:
                    if c.set(key, f"v_{round_id}_{i}"):
                        acknowledged.append(key)
                except Exception:
                    break
                i += 1
            c.close()
        except Exception:
            pass

    def killer():
        delay = random.uniform(0.5, 2.0)
        time.sleep(delay)
        proc.kill()
        server_killed.set()

    wt = threading.Thread(target=writer)
    kt = threading.Thread(target=killer)

    wt.start()
    kt.start()
    wt.join(timeout=15)
    kt.join(timeout=15)

    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()

    time.sleep(0.5)

    # Restart and check
    proc2 = start_server_process(port, data_dir)
    client = KVClient("127.0.0.1", port)

    survived = 0
    lost_keys = []
    for key in acknowledged:
        val = client.get(key)
        if val is not None:
            survived += 1
        else:
            lost_keys.append(key)

    client.close()
    stop_server_process(proc2)

    return {
        "total_acknowledged": len(acknowledged),
        "survived": survived,
        "lost": len(lost_keys),
        "lost_keys_sample": lost_keys[:5],
    }


def run_durability_benchmark(num_rounds: int = 5):
    """Run the full durability benchmark."""
    data_dir = tempfile.mkdtemp(prefix="kvdurbench_")
    port = find_free_port()

    print("=" * 70)
    print("KV STORE DURABILITY BENCHMARK")
    print("=" * 70)
    print(f"Rounds: {num_rounds}")
    print(f"Method: Write continuously → kill -9 → restart → check")
    print()

    total_ack = 0
    total_survived = 0
    total_lost = 0

    try:
        for r in range(num_rounds):
            # Clean data dir for each round to test from scratch
            if r > 0:
                shutil.rmtree(data_dir, ignore_errors=True)
                os.makedirs(data_dir)

            result = run_durability_round(port, data_dir, r)
            total_ack += result["total_acknowledged"]
            total_survived += result["survived"]
            total_lost += result["lost"]

            pct = (
                result["survived"] / result["total_acknowledged"] * 100
                if result["total_acknowledged"] > 0
                else 100
            )

            print(
                f"  Round {r + 1}: "
                f"ack={result['total_acknowledged']:>5}, "
                f"survived={result['survived']:>5}, "
                f"lost={result['lost']:>3}, "
                f"durability={pct:.1f}%"
            )
            if result["lost_keys_sample"]:
                print(f"          Lost sample: {result['lost_keys_sample']}")

    finally:
        shutil.rmtree(data_dir, ignore_errors=True)

    overall_pct = total_survived / total_ack * 100 if total_ack > 0 else 100

    print()
    print("-" * 70)
    print(f"OVERALL: acknowledged={total_ack}, survived={total_survived}, lost={total_lost}")
    print(f"DURABILITY: {overall_pct:.2f}%")
    print("=" * 70)

    return overall_pct


def run_debug_mode_durability_benchmark(num_rounds: int = 3):
    """
    Run durability benchmark with debug mode enabled.
    Debug mode randomly skips snapshot saves (1% chance),
    but WAL is always written. This simulates filesystem sync failures.
    """
    data_dir = tempfile.mkdtemp(prefix="kvdurdebug_")
    port = find_free_port()

    print()
    print("=" * 70)
    print("DURABILITY BENCHMARK (DEBUG MODE - simulated save failures)")
    print("=" * 70)
    print("In debug mode, snapshot saves randomly fail 1% of the time.")
    print("WAL is always written synchronously.")
    print()

    total_ack = 0
    total_survived = 0

    try:
        for r in range(num_rounds):
            if r > 0:
                shutil.rmtree(data_dir, ignore_errors=True)
                os.makedirs(data_dir)

            proc = start_server_process(port, data_dir, debug=True)

            acknowledged = []
            server_killed = threading.Event()

            def writer():
                try:
                    c = KVClient("127.0.0.1", port)
                    i = 0
                    while not server_killed.is_set() and i < 500:
                        key = f"dbg_r{r}_k{i}"
                        try:
                            if c.set(key, f"v_{i}", debug=True):
                                acknowledged.append(key)
                        except Exception:
                            break
                        i += 1
                    c.close()
                except Exception:
                    pass

            def killer():
                time.sleep(random.uniform(0.3, 1.0))
                proc.kill()
                server_killed.set()

            wt = threading.Thread(target=writer)
            kt = threading.Thread(target=killer)
            wt.start()
            kt.start()
            wt.join(timeout=15)
            kt.join(timeout=15)

            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()

            time.sleep(0.5)

            # Restart (without debug) to check recovery
            proc2 = start_server_process(port, data_dir, debug=False)
            client = KVClient("127.0.0.1", port)

            survived = sum(1 for k in acknowledged if client.get(k) is not None)
            lost = len(acknowledged) - survived

            client.close()
            stop_server_process(proc2)

            total_ack += len(acknowledged)
            total_survived += survived

            pct = survived / len(acknowledged) * 100 if acknowledged else 100
            print(
                f"  Round {r + 1}: ack={len(acknowledged)}, "
                f"survived={survived}, lost={lost}, "
                f"durability={pct:.1f}%"
            )

    finally:
        shutil.rmtree(data_dir, ignore_errors=True)

    pct = total_survived / total_ack * 100 if total_ack > 0 else 100
    print(f"\nOVERALL DEBUG MODE DURABILITY: {pct:.2f}%")
    print("(100% expected because WAL is always synchronous)")
    print("=" * 70)


if __name__ == "__main__":
    run_durability_benchmark(num_rounds=5)
    run_debug_mode_durability_benchmark(num_rounds=3)
