"""
Write-Ahead Log (WAL) for crash-safe durability.

Every mutation is written to the WAL and fsynced before being applied
to the in-memory store. Transactions wrap multiple operations so that
BulkSet is atomic (all-or-nothing on recovery).

WAL entry format (one JSON object per line):
  {"type": "txn_start", "txn_id": N}
  {"type": "op", "txn_id": N, "seq": S, "op": "set"|"delete", "key": K, "value": V}
  {"type": "txn_commit", "txn_id": N}

Only operations from committed transactions are replayed on recovery.
"""
from __future__ import annotations

import json
import os
import threading
import time


class WAL:
    def __init__(self, path: str):
        self._path = path
        self._lock = threading.Lock()
        self._seq = 0
        self._txn_counter = 0
        self._file = None
        self._open()

    def _open(self):
        """Open or create the WAL file and scan for existing sequence numbers."""
        self._file = open(self._path, "a+", encoding="utf-8")
        self._file.seek(0)
        for line in self._file:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                seq = entry.get("seq", 0)
                if seq > self._seq:
                    self._seq = seq
                txn_id = entry.get("txn_id", 0)
                if txn_id > self._txn_counter:
                    self._txn_counter = txn_id
            except (json.JSONDecodeError, KeyError):
                pass

    def append(self, operations: list[tuple]) -> int:
        """
        Append a transaction atomically to the WAL.

        Args:
            operations: list of (op, key, value) tuples
                        op is "set" or "delete"

        Returns:
            Transaction ID of the committed transaction.

        The entire transaction (start + ops + commit) is written and
        fsynced in a single call, guaranteeing atomicity on disk.
        """
        with self._lock:
            self._txn_counter += 1
            txn_id = self._txn_counter
            lines = []

            # Transaction start marker
            lines.append(json.dumps({"type": "txn_start", "txn_id": txn_id}))

            # Individual operations
            for op, key, value in operations:
                self._seq += 1
                entry = {
                    "type": "op",
                    "seq": self._seq,
                    "txn_id": txn_id,
                    "op": op,
                    "key": key,
                    "value": value,
                    "ts": time.time(),
                }
                lines.append(json.dumps(entry))

            # Transaction commit marker
            lines.append(json.dumps({"type": "txn_commit", "txn_id": txn_id}))

            # Write all lines and fsync atomically
            data = "\n".join(lines) + "\n"
            self._file.write(data)
            self._file.flush()
            os.fsync(self._file.fileno())

            return txn_id

    def replay(self) -> list[dict]:
        """
        Replay the WAL and return operations from committed transactions only.

        Returns:
            List of operation dicts in order, only from committed txns.
        """
        entries_by_txn: dict[int, list[dict]] = {}
        committed_txns: set[int] = set()

        try:
            with open(self._path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        entry = json.loads(line)
                    except json.JSONDecodeError:
                        continue

                    entry_type = entry.get("type")
                    txn_id = entry.get("txn_id")

                    if entry_type == "txn_start":
                        entries_by_txn[txn_id] = []
                    elif entry_type == "op":
                        if txn_id in entries_by_txn:
                            entries_by_txn[txn_id].append(entry)
                    elif entry_type == "txn_commit":
                        committed_txns.add(txn_id)
        except FileNotFoundError:
            return []

        # Return only committed transactions' operations, in order
        result = []
        for txn_id in sorted(committed_txns):
            if txn_id in entries_by_txn:
                result.extend(entries_by_txn[txn_id])
        return result

    def compact(self):
        """Remove WAL file after a snapshot has been saved."""
        with self._lock:
            if self._file:
                self._file.close()
                self._file = None
            if os.path.exists(self._path):
                os.remove(self._path)
            self._open()

    def close(self):
        """Close the WAL file."""
        with self._lock:
            if self._file:
                self._file.flush()
                self._file.close()
                self._file = None
