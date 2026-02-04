"""
Entry point: python -m nosql_kvstore [--host HOST] [--port PORT] [--data-dir DIR] [--debug]
"""

import argparse
from .server import run_server

parser = argparse.ArgumentParser(description="NoSQL KV Store Server")
parser.add_argument("--host", default="127.0.0.1", help="Bind address")
parser.add_argument("--port", type=int, default=7000, help="Bind port")
parser.add_argument("--data-dir", default="./kvdata", help="Data directory")
parser.add_argument("--debug", action="store_true", help="Enable debug mode (random save skip)")
args = parser.parse_args()

run_server(args.host, args.port, args.data_dir, args.debug)
