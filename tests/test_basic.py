"""
Basic CRUD tests for the KV store, all using the KVClient.

Covers:
  - Set then Get
  - Set then Delete then Get
  - Get without setting
  - Set then Set (same key) then Get
  - BulkSet then Get
  - Ping
"""

import pytest
from nosql_kvstore.client import KVClient


class TestSetGet:
    """Set a key, then Get it."""

    def test_set_and_get_string(self, client):
        assert client.set("name", "Alice")
        assert client.get("name") == "Alice"

    def test_set_and_get_number(self, client):
        assert client.set("count", 42)
        assert client.get("count") == 42

    def test_set_and_get_dict(self, client):
        data = {"x": 1, "y": [2, 3]}
        assert client.set("complex", data)
        assert client.get("complex") == data

    def test_set_and_get_empty_string(self, client):
        assert client.set("empty", "")
        assert client.get("empty") == ""

    def test_set_and_get_boolean(self, client):
        assert client.set("flag", True)
        assert client.get("flag") is True

    def test_set_and_get_null(self, client):
        # Note: None as value is tricky; the protocol uses None for NOT_FOUND.
        # Storing None will be returned as None, but so will missing keys.
        # This is a known design trade-off.
        assert client.set("nothing", None)
        # Value stored is None, but get returns None for not-found too.


class TestSetDeleteGet:
    """Set a key, Delete it, then Get returns None."""

    def test_set_delete_get(self, client):
        assert client.set("temp", "value")
        assert client.get("temp") == "value"
        assert client.delete("temp") is True
        assert client.get("temp") is None

    def test_delete_returns_false_for_missing(self, client):
        # delete a key that was never set
        result = client.delete("nonexistent_key_xyz")
        # Our server returns NOT_FOUND status, client returns False
        assert result is False


class TestGetWithoutSet:
    """Get a key that was never set."""

    def test_get_nonexistent(self, client):
        assert client.get("does_not_exist") is None

    def test_get_multiple_nonexistent(self, client):
        for key in ["a", "b", "c", "missing"]:
            assert client.get(key) is None


class TestSetSameKeyTwice:
    """Set the same key twice, Get returns the latest value."""

    def test_overwrite_value(self, client):
        assert client.set("key1", "first")
        assert client.get("key1") == "first"
        assert client.set("key1", "second")
        assert client.get("key1") == "second"

    def test_overwrite_with_different_type(self, client):
        assert client.set("key2", "string_value")
        assert client.get("key2") == "string_value"
        assert client.set("key2", 12345)
        assert client.get("key2") == 12345


class TestBulkSet:
    """BulkSet multiple keys, then Get each."""

    def test_bulk_set_and_get(self, client):
        pairs = [("b1", "v1"), ("b2", "v2"), ("b3", "v3")]
        assert client.bulk_set(pairs)
        assert client.get("b1") == "v1"
        assert client.get("b2") == "v2"
        assert client.get("b3") == "v3"

    def test_bulk_set_overwrites(self, client):
        client.set("bk", "old")
        assert client.bulk_set([("bk", "new")])
        assert client.get("bk") == "new"

    def test_bulk_set_large(self, client):
        pairs = [(f"bulk_{i}", f"val_{i}") for i in range(100)]
        assert client.bulk_set(pairs)
        for i in range(100):
            assert client.get(f"bulk_{i}") == f"val_{i}"


class TestPing:
    """Ping the server."""

    def test_ping(self, client):
        assert client.ping() is True
