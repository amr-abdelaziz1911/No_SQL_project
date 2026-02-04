"""
Write Throughput Benchmark

Measures writes per second at different data sizes.
Pre-populates the store, then measures write throughput.

Usage:
    python -m benchmarks.bench_throughput
"""

import os
import sys
import time
import tempfile
import shutil

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from nosql_kvstore.client import KVClient
from tests.conftest import start_server_process, stop_server_process, find_free_port


def bench_write_throughput(port: int, num_prepopulate: int, num_writes: int) -> float:
    """
    Measure write throughput.

    Args:
        port: server port
        num_prepopulate: number of keys to pre-populate before measuring
        num_writes: number of writes to measure

    Returns:
        Writes per second.
    """
    client = KVClient("127.0.0.1", port)

    # Pre-populate
    if num_prepopulate > 0:
        batch_size = 100
        for start in range(0, num_prepopulate, batch_size):
            end = min(start + batch_size, num_prepopulate)
            pairs = [(f"pre_{i}", f"val_{i}") for i in range(start, end)]
            client.bulk_set(pairs)

    # Measure individual writes
    start_time = time.perf_counter()
    for i in range(num_writes):
        client.set(f"bench_{i}", f"bench_value_{i}")
    elapsed = time.perf_counter() - start_time

    client.close()
    return num_writes / elapsed if elapsed > 0 else 0


def bench_bulk_write_throughput(port: int, num_prepopulate: int, num_writes: int, batch_size: int = 100) -> float:
    """
    Measure bulk write throughput.

    Returns:
        Writes per second (individual key-value pairs per second).
    """
    client = KVClient("127.0.0.1", port)

    # Pre-populate
    if num_prepopulate > 0:
        bs = 100
        for start in range(0, num_prepopulate, bs):
            end = min(start + bs, num_prepopulate)
            pairs = [(f"pre_{i}", f"val_{i}") for i in range(start, end)]
            client.bulk_set(pairs)

    # Measure bulk writes
    start_time = time.perf_counter()
    written = 0
    for start in range(0, num_writes, batch_size):
        end = min(start + batch_size, num_writes)
        pairs = [(f"bbench_{i}", f"bval_{i}") for i in range(start, end)]
        client.bulk_set(pairs)
        written += len(pairs)
    elapsed = time.perf_counter() - start_time

    client.close()
    return written / elapsed if elapsed > 0 else 0


def bench_read_throughput(port: int, num_keys: int, num_reads: int) -> float:
    """Measure read throughput."""
    client = KVClient("127.0.0.1", port)

    # Populate
    batch_size = 100
    for start in range(0, num_keys, batch_size):
        end = min(start + batch_size, num_keys)
        pairs = [(f"rk_{i}", f"rv_{i}") for i in range(start, end)]
        client.bulk_set(pairs)

    # Measure reads
    start_time = time.perf_counter()
    for i in range(num_reads):
        client.get(f"rk_{i % num_keys}")
    elapsed = time.perf_counter() - start_time

    client.close()
    return num_reads / elapsed if elapsed > 0 else 0


def run_benchmarks():
    """Run the full throughput benchmark suite."""
    data_dir = tempfile.mkdtemp(prefix="kvbench_")
    port = find_free_port()

    print("=" * 70)
    print("KV STORE WRITE THROUGHPUT BENCHMARK")
    print("=" * 70)

    try:
        proc = start_server_process(port, data_dir)

        # Individual writes at different pre-populated sizes
        print("\n--- Individual SET Throughput ---")
        print(f"{'Pre-populated':>15} | {'Writes':>10} | {'Writes/sec':>12}")
        print("-" * 45)

        for prepop in [0, 1_000, 10_000, 50_000]:
            # Fresh server for each test
            stop_server_process(proc)
            shutil.rmtree(data_dir, ignore_errors=True)
            os.makedirs(data_dir)
            proc = start_server_process(port, data_dir)

            wps = bench_write_throughput(port, prepop, 1_000)
            print(f"{prepop:>15,} | {1_000:>10,} | {wps:>12,.1f}")

        # Bulk writes at different pre-populated sizes
        print("\n--- Bulk SET Throughput (batch_size=100) ---")
        print(f"{'Pre-populated':>15} | {'Writes':>10} | {'Writes/sec':>12}")
        print("-" * 45)

        for prepop in [0, 1_000, 10_000, 50_000]:
            stop_server_process(proc)
            shutil.rmtree(data_dir, ignore_errors=True)
            os.makedirs(data_dir)
            proc = start_server_process(port, data_dir)

            wps = bench_bulk_write_throughput(port, prepop, 5_000, batch_size=100)
            print(f"{prepop:>15,} | {5_000:>10,} | {wps:>12,.1f}")

        # Read throughput
        print("\n--- GET Throughput ---")
        stop_server_process(proc)
        shutil.rmtree(data_dir, ignore_errors=True)
        os.makedirs(data_dir)
        proc = start_server_process(port, data_dir)

        for num_keys in [100, 1_000, 10_000]:
            rps = bench_read_throughput(port, num_keys, 5_000)
            print(f"  {num_keys:>6,} keys → {rps:>10,.1f} reads/sec")

        stop_server_process(proc)

    finally:
        shutil.rmtree(data_dir, ignore_errors=True)

    print("\n" + "=" * 70)
    print("BENCHMARK COMPLETE")
    print("=" * 70)


if __name__ == "__main__":
    run_benchmarks()
