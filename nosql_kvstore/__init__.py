"""
NoSQL Key-Value Store

A persistent, TCP-based key-value store with:
- WAL-based durability
- Cluster replication with leader election
- Masterless replication
- Value, full-text, and embedding indexes
"""

from .client import KVClient
from .server import KVServer

__all__ = ["KVClient", "KVServer"]
