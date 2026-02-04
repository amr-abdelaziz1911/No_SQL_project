"""
Client for the NoSQL key-value store.

Usage:
    from nosql_kvstore import KVClient

    with KVClient("127.0.0.1", 7000) as client:
        client.set("name", "Alice")
        print(client.get("name"))      # "Alice"
        client.delete("name")
        client.bulk_set([("a", "1"), ("b", "2")])
"""
from __future__ import annotations

import socket

from .protocol import send_message, recv_message


class KVClient:
    """TCP client for the KV store."""

    def __init__(self, host: str = "127.0.0.1", port: int = 7000):
        self.host = host
        self.port = port
        self._socket: socket.socket | None = None
        self._connect()

    def _connect(self):
        """Establish TCP connection to the server."""
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.settimeout(10.0)
        self._socket.connect((self.host, self.port))

    def _request(self, msg: dict) -> dict:
        """Send a request and return the response."""
        if self._socket is None:
            raise ConnectionError("Client is not connected")
        send_message(self._socket, msg)
        resp = recv_message(self._socket)
        if resp is None:
            raise ConnectionError("Server closed connection")
        return resp

    def get(self, key: str):
        """
        Get the value for a key.
        Returns the value, or None if not found.
        """
        resp = self._request({"cmd": "GET", "key": key})
        if resp["status"] == "OK":
            return resp["value"]
        return None

    def set(self, key: str, value, debug: bool = False) -> bool:
        """
        Set a key-value pair.
        Returns True on success.
        """
        resp = self._request(
            {"cmd": "SET", "key": key, "value": value, "debug": debug}
        )
        return resp["status"] == "OK"

    def delete(self, key: str) -> bool:
        """
        Delete a key.
        Returns True if the key existed.
        """
        resp = self._request({"cmd": "DELETE", "key": key})
        return resp["status"] == "OK"

    def bulk_set(self, pairs: list[tuple], debug: bool = False) -> bool:
        """
        Atomically set multiple key-value pairs.
        pairs: list of (key, value) tuples.
        Returns True on success.
        """
        resp = self._request(
            {"cmd": "BULK_SET", "pairs": [list(p) for p in pairs], "debug": debug}
        )
        return resp["status"] == "OK"

    def ping(self) -> bool:
        """Ping the server. Returns True if alive."""
        try:
            resp = self._request({"cmd": "PING"})
            return resp["status"] == "PONG"
        except Exception:
            return False

    def close(self):
        """Close the connection."""
        if self._socket:
            try:
                self._socket.close()
            except OSError:
                pass
            self._socket = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
