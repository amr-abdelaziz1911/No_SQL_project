#!/usr/bin/env python3
"""
Run a 3-node masterless replicated cluster.

Usage:
    python run_masterless.py [--base-client-port PORT] [--base-peer-port PORT] [--data-dir DIR]
"""

import argparse
import threading
import sys

from nosql_kvstore.masterless.node import run_masterless_node


def main():
    parser = argparse.ArgumentParser(description="Run a 3-node masterless cluster")
    parser.add_argument("--base-client-port", type=int, default=9000)
    parser.add_argument("--base-peer-port", type=int, default=9100)
    parser.add_argument("--data-dir", default="./kvmasterless_data")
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

    peers_config = [
        {"node_id": n["node_id"], "host": n["host"], "peer_port": n["peer_port"]}
        for n in nodes_config
    ]

    threads = []
    for cfg in nodes_config:
        t = threading.Thread(
            target=run_masterless_node,
            kwargs={
                "node_id": cfg["node_id"],
                "host": cfg["host"],
                "client_port": cfg["client_port"],
                "peer_port": cfg["peer_port"],
                "peers": peers_config,
                "data_dir": f"{args.data_dir}/mnode_{cfg['node_id']}",
                "debug": args.debug,
            },
            daemon=True,
        )
        threads.append(t)

    for t in threads:
        t.start()

    print(f"\nMasterless cluster running:")
    for cfg in nodes_config:
        print(f"  Node {cfg['node_id']}: "
              f"client_port={cfg['client_port']}, peer_port={cfg['peer_port']}")
    print("\nAll nodes accept reads and writes. Press Ctrl+C to stop.")

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\nShutting down cluster...")
        sys.exit(0)


if __name__ == "__main__":
    main()
