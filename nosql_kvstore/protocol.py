"""
TCP message protocol with length-prefixed JSON framing.

Wire format:
  [4 bytes: message length (big-endian unsigned int)][N bytes: JSON payload]
"""
from __future__ import annotations

import struct
import json
import socket

HEADER_SIZE = 4
MAX_MESSAGE_SIZE = 64 * 1024 * 1024  # 64 MB


def encode_message(msg: dict) -> bytes:
    """Encode a dict as a length-prefixed JSON message."""
    data = json.dumps(msg, separators=(",", ":")).encode("utf-8")
    header = struct.pack("!I", len(data))
    return header + data


def decode_message(data: bytes) -> dict:
    """Decode a JSON message from bytes."""
    return json.loads(data.decode("utf-8"))


def recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """Receive exactly n bytes from socket. Returns None on disconnect."""
    data = b""
    while len(data) < n:
        try:
            chunk = sock.recv(n - len(data))
        except (ConnectionResetError, ConnectionAbortedError, OSError):
            return None
        if not chunk:
            return None
        data += chunk
    return data


def recv_message(sock: socket.socket) -> dict | None:
    """Receive a complete length-prefixed JSON message. Returns None on disconnect."""
    header = recv_exact(sock, HEADER_SIZE)
    if not header:
        return None
    length = struct.unpack("!I", header)[0]
    if length > MAX_MESSAGE_SIZE:
        return None
    data = recv_exact(sock, length)
    if not data:
        return None
    return decode_message(data)


def send_message(sock: socket.socket, msg: dict) -> bool:
    """Send a length-prefixed JSON message. Returns False on failure."""
    try:
        sock.sendall(encode_message(msg))
        return True
    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
        return False
