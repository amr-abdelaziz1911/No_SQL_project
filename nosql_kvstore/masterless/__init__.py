"""
Masterless replication: all nodes accept reads and writes.
Changes propagate via gossip protocol with last-writer-wins conflict resolution.
"""

from .node import MasterlessNode

__all__ = ["MasterlessNode"]
