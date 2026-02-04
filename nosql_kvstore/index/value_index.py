"""
Value Index: index on the values stored in the KV store.

Supports exact match and range queries on values.
Values are indexed by their string representation for ordering.
The index is maintained in-memory and rebuilt on startup.
"""

import threading
from bisect import insort, bisect_left, bisect_right


class ValueIndex:
    """
    Secondary index on values.

    Maintains a sorted list of (value_str, key) for range queries
    and a reverse map from value to keys for exact lookups.
    """

    def __init__(self):
        self._value_to_keys: dict[str, set[str]] = {}
        self._sorted_entries: list[tuple[str, str]] = []  # (value_str, key)
        self._key_to_value: dict[str, str] = {}  # track current value per key
        self._lock = threading.RLock()

    def index(self, key: str, value) -> None:
        """Add or update a key-value pair in the index."""
        value_str = str(value)
        with self._lock:
            # Remove old entry if key already indexed
            if key in self._key_to_value:
                old_value = self._key_to_value[key]
                if old_value in self._value_to_keys:
                    self._value_to_keys[old_value].discard(key)
                    if not self._value_to_keys[old_value]:
                        del self._value_to_keys[old_value]
                # Remove from sorted list
                try:
                    self._sorted_entries.remove((old_value, key))
                except ValueError:
                    pass

            # Add new entry
            self._key_to_value[key] = value_str
            if value_str not in self._value_to_keys:
                self._value_to_keys[value_str] = set()
            self._value_to_keys[value_str].add(key)
            insort(self._sorted_entries, (value_str, key))

    def remove(self, key: str) -> None:
        """Remove a key from the index."""
        with self._lock:
            if key not in self._key_to_value:
                return
            value_str = self._key_to_value.pop(key)
            if value_str in self._value_to_keys:
                self._value_to_keys[value_str].discard(key)
                if not self._value_to_keys[value_str]:
                    del self._value_to_keys[value_str]
            try:
                self._sorted_entries.remove((value_str, key))
            except ValueError:
                pass

    def search(self, value) -> list[str]:
        """Find all keys with an exact value match."""
        value_str = str(value)
        with self._lock:
            return list(self._value_to_keys.get(value_str, set()))

    def search_range(self, min_value=None, max_value=None) -> list[str]:
        """
        Find all keys with values in [min_value, max_value].
        None means unbounded on that side.
        """
        with self._lock:
            if not self._sorted_entries:
                return []

            if min_value is None:
                lo = 0
            else:
                lo = bisect_left(
                    self._sorted_entries, (str(min_value),)
                )

            if max_value is None:
                hi = len(self._sorted_entries)
            else:
                hi = bisect_right(
                    self._sorted_entries, (str(max_value) + "\uffff",)
                )

            return [key for _, key in self._sorted_entries[lo:hi]]

    def build_from_data(self, data: dict) -> None:
        """Rebuild the index from a full data dict."""
        with self._lock:
            self._value_to_keys.clear()
            self._sorted_entries.clear()
            self._key_to_value.clear()
        for key, value in data.items():
            self.index(key, value)

    def count(self) -> int:
        """Number of indexed entries."""
        with self._lock:
            return len(self._key_to_value)
