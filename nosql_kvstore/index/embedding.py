"""
Word Embedding Index for semantic search.

Uses character n-gram hashing to create word embeddings (inspired by FastText).
Each word is represented as a sum of character trigram hashes mapped to a
fixed-dimension vector. Document embeddings are the normalized average of
word vectors.

Supports:
  - Index a key-value pair (value is embedded)
  - Semantic search: find keys whose values are most similar to a query
  - No external dependencies (pure Python)
"""

import hashlib
import math
import re
import threading

EMBEDDING_DIM = 128


def _tokenize(text: str) -> list[str]:
    """Split text into lowercase word tokens."""
    return re.findall(r"[a-z0-9]+", text.lower())


def _word_to_vec(word: str) -> list[float]:
    """
    Convert a word to a fixed-dimension vector using character trigrams.
    Each trigram is hashed to a bucket in the vector, with a random sign.
    """
    vec = [0.0] * EMBEDDING_DIM
    padded = f"<{word}>"
    for i in range(len(padded) - 2):
        trigram = padded[i : i + 3]
        h = int(hashlib.md5(trigram.encode("utf-8")).hexdigest(), 16)
        idx = h % EMBEDDING_DIM
        sign = 1.0 if (h // EMBEDDING_DIM) % 2 == 0 else -1.0
        vec[idx] += sign
    return vec


def _normalize(vec: list[float]) -> list[float]:
    """L2 normalize a vector."""
    norm = math.sqrt(sum(x * x for x in vec))
    if norm == 0:
        return vec
    return [x / norm for x in vec]


def text_to_embedding(text: str) -> list[float]:
    """
    Convert text to a fixed-dimension embedding vector.
    The embedding is the normalized average of word vectors.
    """
    words = _tokenize(text)
    if not words:
        return [0.0] * EMBEDDING_DIM

    doc_vec = [0.0] * EMBEDDING_DIM
    for word in words:
        word_vec = _word_to_vec(word)
        for i in range(EMBEDDING_DIM):
            doc_vec[i] += word_vec[i]

    return _normalize(doc_vec)


def cosine_similarity(a: list[float], b: list[float]) -> float:
    """Compute cosine similarity between two vectors."""
    dot = sum(x * y for x, y in zip(a, b))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(x * x for x in b))
    if norm_a == 0 or norm_b == 0:
        return 0.0
    return dot / (norm_a * norm_b)


class EmbeddingIndex:
    """
    Semantic search index using character n-gram word embeddings.
    """

    def __init__(self):
        # key → embedding vector
        self._embeddings: dict[str, list[float]] = {}
        self._lock = threading.RLock()

    def index(self, key: str, value) -> None:
        """Index a key-value pair by embedding the value."""
        text = str(value)
        embedding = text_to_embedding(text)
        with self._lock:
            self._embeddings[key] = embedding

    def remove(self, key: str) -> None:
        """Remove a key from the index."""
        with self._lock:
            self._embeddings.pop(key, None)

    def search(self, query: str, k: int = 10) -> list[tuple[str, float]]:
        """
        Find the k most similar keys to the query.

        Returns:
            List of (key, similarity_score) tuples, sorted by score descending.
        """
        query_emb = text_to_embedding(query)

        with self._lock:
            scores = []
            for key, emb in self._embeddings.items():
                sim = cosine_similarity(query_emb, emb)
                scores.append((key, sim))

        # Sort by similarity descending
        scores.sort(key=lambda x: -x[1])
        return scores[:k]

    def build_from_data(self, data: dict) -> None:
        """Rebuild the index from a full data dict."""
        with self._lock:
            self._embeddings.clear()
        for key, value in data.items():
            self.index(key, value)

    def count(self) -> int:
        """Number of indexed entries."""
        with self._lock:
            return len(self._embeddings)
