"""
Index tests: value index, inverted (full-text) index, and embedding index.
"""

import pytest
from nosql_kvstore.index.value_index import ValueIndex
from nosql_kvstore.index.inverted import InvertedIndex
from nosql_kvstore.index.embedding import EmbeddingIndex, text_to_embedding, cosine_similarity


class TestValueIndex:
    """Tests for the value-based secondary index."""

    def test_exact_search(self):
        idx = ValueIndex()
        idx.index("user:1", "Alice")
        idx.index("user:2", "Bob")
        idx.index("user:3", "Alice")

        result = idx.search("Alice")
        assert sorted(result) == ["user:1", "user:3"]

    def test_search_no_match(self):
        idx = ValueIndex()
        idx.index("user:1", "Alice")
        assert idx.search("Charlie") == []

    def test_range_search(self):
        idx = ValueIndex()
        for i in range(10):
            idx.index(f"item:{i}", str(i))

        # String range search "2" to "5"
        result = idx.search_range("2", "5")
        assert "item:2" in result
        assert "item:5" in result
        assert "item:3" in result

    def test_update_value(self):
        idx = ValueIndex()
        idx.index("key1", "old_value")
        assert idx.search("old_value") == ["key1"]

        idx.index("key1", "new_value")
        assert idx.search("old_value") == []
        assert idx.search("new_value") == ["key1"]

    def test_remove(self):
        idx = ValueIndex()
        idx.index("key1", "value1")
        idx.remove("key1")
        assert idx.search("value1") == []
        assert idx.count() == 0

    def test_build_from_data(self):
        idx = ValueIndex()
        data = {"k1": "v1", "k2": "v2", "k3": "v1"}
        idx.build_from_data(data)
        assert sorted(idx.search("v1")) == ["k1", "k3"]
        assert idx.count() == 3


class TestInvertedIndex:
    """Tests for the full-text search inverted index."""

    def test_single_word_search(self):
        idx = InvertedIndex()
        idx.index("doc1", "The quick brown fox")
        idx.index("doc2", "The lazy brown dog")
        idx.index("doc3", "Quick silver fox")

        result = idx.search("fox")
        assert sorted(result) == ["doc1", "doc3"]

    def test_multi_word_and_search(self):
        idx = InvertedIndex()
        idx.index("doc1", "The quick brown fox")
        idx.index("doc2", "The lazy brown dog")

        result = idx.search("brown fox", mode="AND")
        assert result == ["doc1"]

    def test_multi_word_or_search(self):
        idx = InvertedIndex()
        idx.index("doc1", "The quick brown fox")
        idx.index("doc2", "The lazy brown dog")

        result = idx.search("fox dog", mode="OR")
        assert sorted(result) == ["doc1", "doc2"]

    def test_prefix_search(self):
        idx = InvertedIndex()
        idx.index("doc1", "programming is fun")
        idx.index("doc2", "program execution")
        idx.index("doc3", "math is hard")

        result = idx.search_prefix("prog")
        assert sorted(result) == ["doc1", "doc2"]

    def test_update_document(self):
        idx = InvertedIndex()
        idx.index("doc1", "hello world")
        assert idx.search("hello") == ["doc1"]

        idx.index("doc1", "goodbye world")
        assert idx.search("hello") == []
        assert idx.search("goodbye") == ["doc1"]

    def test_remove_document(self):
        idx = InvertedIndex()
        idx.index("doc1", "hello world")
        idx.remove("doc1")
        assert idx.search("hello") == []

    def test_case_insensitive(self):
        idx = InvertedIndex()
        idx.index("doc1", "Hello World")
        assert idx.search("hello") == ["doc1"]
        assert idx.search("WORLD") == ["doc1"]

    def test_build_from_data(self):
        idx = InvertedIndex()
        data = {
            "doc1": "python programming",
            "doc2": "java programming",
            "doc3": "python scripting",
        }
        idx.build_from_data(data)
        result = idx.search("python")
        assert sorted(result) == ["doc1", "doc3"]


class TestEmbeddingIndex:
    """Tests for the word embedding semantic search index."""

    def test_similar_texts_rank_higher(self):
        idx = EmbeddingIndex()
        idx.index("doc1", "machine learning artificial intelligence")
        idx.index("doc2", "cooking recipes food kitchen")
        idx.index("doc3", "deep learning neural networks")

        results = idx.search("AI machine learning", k=3)
        keys = [k for k, score in results]

        # doc1 and doc3 (ML-related) should rank higher than doc2 (cooking)
        assert keys.index("doc2") > keys.index("doc1") or keys.index("doc2") > keys.index("doc3")

    def test_exact_match_highest_score(self):
        idx = EmbeddingIndex()
        idx.index("doc1", "hello world")
        idx.index("doc2", "goodbye universe")

        results = idx.search("hello world", k=2)
        # Exact match should have highest score
        assert results[0][0] == "doc1"
        assert results[0][1] > results[1][1]

    def test_embedding_dimension(self):
        emb = text_to_embedding("test text")
        assert len(emb) == 128

    def test_cosine_similarity_same_text(self):
        emb = text_to_embedding("identical text")
        sim = cosine_similarity(emb, emb)
        assert abs(sim - 1.0) < 1e-6

    def test_cosine_similarity_different_texts(self):
        emb1 = text_to_embedding("python programming code")
        emb2 = text_to_embedding("cooking baking recipes")
        sim = cosine_similarity(emb1, emb2)
        # Different topics should have lower similarity
        assert sim < 0.9

    def test_remove_from_index(self):
        idx = EmbeddingIndex()
        idx.index("doc1", "test document")
        idx.remove("doc1")
        assert idx.count() == 0

    def test_build_from_data(self):
        idx = EmbeddingIndex()
        data = {"d1": "text one", "d2": "text two", "d3": "text three"}
        idx.build_from_data(data)
        assert idx.count() == 3
        results = idx.search("text one", k=3)
        assert len(results) == 3
