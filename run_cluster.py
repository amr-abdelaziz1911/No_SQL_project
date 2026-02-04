#!/usr/bin/env python3
"""
Run a 3-node replicated cluster.

Usage:
    python run_cluster.py [--base-client-port PORT] [--base-peer-port PORT] [--data-dir DIR]

This starts 3 nodes:
  Node 1 (PRIMARY):   client_port=BASE,   peer_port=BASE_PEER
  Node 2 (SECONDARY): client_port=BASE+1, peer_port=BASE_PEER+1
  Node 3 (SECONDARY): client_port=BASE+2, peer_port=BASE_PEER+2
"""

import argparse
import threading
import signal
import sys

from nosql_kvstore.cluster.node import run_cluster_node


def main():
    parser = argparse.ArgumentParser(description="Run a 3-node KV cluster")
    parser.add_argument("--base-client-port", type=int, default=7000)
    parser.add_argument("--base-peer-port", type=int, default=8000)
    parser.add_argument("--data-dir", default="./kvcluster_data")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()

    nodes_config = []
    for i in range(3):
        nodes_config.append({
            "node_id": i + 1,
            "host": "127.0.0.1",
            "client_port": args.base_client_port + i,
            "peer_port": args.base_peer_port + i,
        })

    threads = []
    for i, cfg in enumerate(nodes_config):
        t = threading.Thread(
            target=run_cluster_node,
            kwargs={
                "node_id": cfg["node_id"],
                "host": cfg["host"],
                "client_port": cfg["client_port"],
                "peer_port": cfg["peer_port"],
                "peers": nodes_config,
                "data_dir": f"{args.data_dir}/node_{cfg['node_id']}",
                "as_primary": (i == 0),
                "debug": args.debug,
            },
            daemon=True,
        )
        threads.append(t)

    for t in threads:
        t.start()

    print(f"\nCluster running:")
    for cfg in nodes_config:
        role = "PRIMARY" if cfg["node_id"] == 1 else "SECONDARY"
        print(f"  Node {cfg['node_id']} ({role}): "
              f"client_port={cfg['client_port']}, peer_port={cfg['peer_port']}")
    print("\nPress Ctrl+C to stop.")

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\nShutting down cluster...")
        sys.exit(0)


if __name__ == "__main__":
    main()
