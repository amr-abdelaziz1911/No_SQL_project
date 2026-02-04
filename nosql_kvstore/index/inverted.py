"""
Inverted Index for full-text search.

Each value is tokenized into words. An inverted index maps each word
to the set of keys whose values contain that word.

Supports:
  - Single word search
  - Multi-word AND search (all words must appear)
  - Multi-word OR search (any word appears)
  - Prefix search
"""

import re
import threading
from collections import defaultdict


def tokenize(text: str) -> list[str]:
    """Split text into lowercase word tokens."""
    return re.findall(r"[a-z0-9]+", text.lower())


class InvertedIndex:
    """Full-text search inverted index."""

    def __init__(self):
        # word → set of keys
        self._index: dict[str, set[str]] = defaultdict(set)
        # key → set of words (for removal/update)
        self._key_words: dict[str, set[str]] = {}
        self._lock = threading.RLock()

    def index(self, key: str, value) -> None:
        """Index a key-value pair. Value is converted to string and tokenized."""
        text = str(value)
        words = set(tokenize(text))

        with self._lock:
            # Remove old words for this key
            if key in self._key_words:
                for old_word in self._key_words[key]:
                    self._index[old_word].discard(key)
                    if not self._index[old_word]:
                        del self._index[old_word]

            # Add new words
            self._key_words[key] = words
            for word in words:
                self._index[word].add(key)

    def remove(self, key: str) -> None:
        """Remove a key from the index."""
        with self._lock:
            if key not in self._key_words:
                return
            for word in self._key_words[key]:
                self._index[word].discard(key)
                if not self._index[word]:
                    del self._index[word]
            del self._key_words[key]

    def search(self, query: str, mode: str = "AND") -> list[str]:
        """
        Search for keys whose values contain the query words.

        Args:
            query: search query string
            mode: "AND" (all words must match) or "OR" (any word matches)

        Returns:
            List of matching keys.
        """
        words = tokenize(query)
        if not words:
            return []

        with self._lock:
            sets = [set(self._index.get(w, set())) for w in words]

        if mode.upper() == "AND":
            result = sets[0]
            for s in sets[1:]:
                result = result & s
        else:  # OR
            result = set()
            for s in sets:
                result = result | s

        return sorted(result)

    def search_prefix(self, prefix: str) -> list[str]:
        """Find all keys whose values contain a word starting with prefix."""
        prefix = prefix.lower()
        with self._lock:
            result = set()
            for word, keys in self._index.items():
                if word.startswith(prefix):
                    result.update(keys)
        return sorted(result)

    def build_from_data(self, data: dict) -> None:
        """Rebuild the index from a full data dict."""
        with self._lock:
            self._index.clear()
            self._key_words.clear()
        for key, value in data.items():
            self.index(key, value)

    def count(self) -> int:
        """Number of unique words indexed."""
        with self._lock:
            return len(self._index)
