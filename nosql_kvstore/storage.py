"""
Storage engine backed by a JSON snapshot file and a WAL.

Write path:
  1. Write operation(s) to WAL (fsynced)
  2. Apply to in-memory dict
  3. Save snapshot to disk (with optional debug-mode random skip)

Recovery path:
  1. Load snapshot from disk
  2. Replay committed WAL transactions on top
  3. Save new snapshot and compact WAL

The debug parameter on set/bulk_set simulates filesystem sync issues
(e.g., power outage) by randomly skipping the snapshot write with 1%
probability. The WAL is always written synchronously regardless.
"""
from __future__ import annotations

import json
import os
import random
import threading

from .wal import WAL


class Storage:
    def __init__(self, data_dir: str, debug: bool = False):
        self._data_dir = data_dir
        self._debug = debug
        os.makedirs(data_dir, exist_ok=True)

        self._data_file = os.path.join(data_dir, "data.json")
        self._wal_file = os.path.join(data_dir, "wal.log")

        self._data: dict[str, object] = {}
        self._lock = threading.RLock()

        self._wal = WAL(self._wal_file)
        self._load()
        self._replay_wal()

    # ---- public API ----

    def set(self, key: str, value, debug: bool = False) -> bool:
        """Set a single key-value pair."""
        with self._lock:
            self._wal.append([("set", key, value)])
            self._data[key] = value
            self._save(debug=debug or self._debug)
            return True

    def get(self, key: str):
        """Get the value for a key, or None if not found."""
        with self._lock:
            return self._data.get(key)

    def delete(self, key: str) -> bool:
        """Delete a key. Returns True if it existed."""
        with self._lock:
            if key in self._data:
                self._wal.append([("delete", key, None)])
                del self._data[key]
                self._save(debug=self._debug)
                return True
            return False

    def bulk_set(self, pairs: list[tuple], debug: bool = False) -> bool:
        """
        Atomically set multiple key-value pairs.
        All operations are in a single WAL transaction.
        """
        with self._lock:
            entries = [("set", k, v) for k, v in pairs]
            self._wal.append(entries)
            for key, value in pairs:
                self._data[key] = value
            self._save(debug=debug or self._debug)
            return True

    def get_all(self) -> dict:
        """Return a copy of all data."""
        with self._lock:
            return dict(self._data)

    def snapshot(self):
        """Force a snapshot and compact the WAL."""
        with self._lock:
            self._save(debug=False)
            self._wal.compact()

    def close(self):
        """Flush data and close WAL."""
        with self._lock:
            self._save(debug=False)
            self._wal.close()

    # ---- internal ----

    def _load(self):
        """Load snapshot from disk."""
        if os.path.exists(self._data_file):
            try:
                with open(self._data_file, "r", encoding="utf-8") as f:
                    self._data = json.load(f)
            except (json.JSONDecodeError, IOError):
                self._data = {}

    def _replay_wal(self):
        """Replay WAL on top of the loaded snapshot, then compact."""
        if not os.path.exists(self._wal_file):
            return
        entries = self._wal.replay()
        if not entries:
            return
        for entry in entries:
            op = entry["op"]
            key = entry["key"]
            if op == "set":
                self._data[key] = entry["value"]
            elif op == "delete":
                self._data.pop(key, None)
        # Persist the merged state and compact
        self._save(debug=False)
        self._wal.compact()

    def _save(self, debug: bool = False):
        """
        Save snapshot to disk.

        When debug=True, there is a 1% chance the save is skipped,
        simulating a filesystem sync failure / power outage.
        The WAL still has the data, so recovery will restore it.
        """
        if debug:
            if random.random() < 0.01:
                return
        tmp_file = self._data_file + ".tmp"
        try:
            with open(tmp_file, "w", encoding="utf-8") as f:
                json.dump(self._data, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_file, self._data_file)
        except OSError:
            # If we can't save, the WAL still has the data
            pass
