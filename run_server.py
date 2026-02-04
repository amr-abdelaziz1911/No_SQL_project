#!/usr/bin/env python3
"""
Run a standalone KV store server.

Usage:
    python run_server.py [--host HOST] [--port PORT] [--data-dir DIR] [--debug]
"""

import argparse
from nosql_kvstore.server import run_server

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NoSQL KV Store Server")
    parser.add_argument("--host", default="127.0.0.1", help="Bind address")
    parser.add_argument("--port", type=int, default=7000, help="Bind port")
    parser.add_argument("--data-dir", default="./kvdata", help="Data directory")
    parser.add_argument("--debug", action="store_true", help="Enable debug mode")
    args = parser.parse_args()

    run_server(args.host, args.port, args.data_dir, args.debug)
