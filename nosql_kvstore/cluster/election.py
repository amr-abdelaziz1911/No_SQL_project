"""
Leader election using a Bully-style algorithm.

- Each node has a unique integer node_id.
- The primary sends heartbeats to secondaries every HEARTBEAT_INTERVAL seconds.
- If a secondary doesn't receive a heartbeat for ELECTION_TIMEOUT seconds,
  it starts an election.
- During election, a node asks all higher-ID nodes if they are alive.
- If none respond, it declares itself primary.
- If a higher-ID node responds, it defers to that node.

Peer messages:
  HEARTBEAT   - primary → secondaries (periodic)
  ELECTION    - candidate → higher-ID nodes
  ALIVE       - higher-ID node → candidate (suppresses candidacy)
  NEW_PRIMARY - new primary → all nodes
"""
from __future__ import annotations

import socket
import threading
import time
import json

from ..protocol import send_message, recv_message

HEARTBEAT_INTERVAL = 1.0  # seconds
ELECTION_TIMEOUT = 4.0    # seconds without heartbeat before election
ALIVE_TIMEOUT = 2.0       # seconds to wait for ALIVE responses


class Election:
    """
    Manages leader election and heartbeat for a cluster node.
    """

    def __init__(self, node_id: int, peer_port: int, peers: list[dict], on_become_primary, on_new_primary):
        """
        Args:
            node_id: unique integer ID for this node
            peer_port: port this node listens on for peer messages
            peers: list of {"node_id": int, "host": str, "peer_port": int}
            on_become_primary: callback() when this node becomes primary
            on_new_primary: callback(node_id) when a different node becomes primary
        """
        self.node_id = node_id
        self.peer_port = peer_port
        self.peers = {p["node_id"]: p for p in peers if p["node_id"] != node_id}
        self._on_become_primary = on_become_primary
        self._on_new_primary = on_new_primary

        self.is_primary = False
        self.primary_id: int | None = None
        self._last_heartbeat = time.time()
        self._running = False
        self._lock = threading.Lock()

        self._server_socket: socket.socket | None = None
        self._threads: list[threading.Thread] = []

    def start(self):
        """Start election listener and heartbeat/monitor threads."""
        self._running = True

        # Peer listener
        t = threading.Thread(target=self._peer_listener, daemon=True)
        t.start()
        self._threads.append(t)

        # Heartbeat sender (if primary) / monitor (if secondary)
        t = threading.Thread(target=self._heartbeat_loop, daemon=True)
        t.start()
        self._threads.append(t)

    def stop(self):
        """Stop election threads."""
        self._running = False
        if self._server_socket:
            try:
                self._server_socket.close()
            except OSError:
                pass

    def set_primary(self, is_primary: bool, primary_id: int | None = None):
        """Externally set this node's role."""
        with self._lock:
            self.is_primary = is_primary
            self.primary_id = primary_id if not is_primary else self.node_id
            self._last_heartbeat = time.time()

    def _peer_listener(self):
        """Listen for peer messages."""
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind(("127.0.0.1", self.peer_port))
        self._server_socket.listen(16)
        self._server_socket.settimeout(1.0)

        while self._running:
            try:
                conn, addr = self._server_socket.accept()
                t = threading.Thread(target=self._handle_peer, args=(conn,), daemon=True)
                t.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_peer(self, conn: socket.socket):
        """Handle a single peer message."""
        try:
            msg = recv_message(conn)
            if msg is None:
                return

            cmd = msg.get("cmd", "")

            if cmd == "HEARTBEAT":
                with self._lock:
                    self._last_heartbeat = time.time()
                    if not self.is_primary:
                        self.primary_id = msg["node_id"]
                send_message(conn, {"status": "OK"})

            elif cmd == "ELECTION":
                # A lower-ID node is asking if we're alive
                send_message(conn, {"status": "ALIVE", "node_id": self.node_id})
                # Start our own election since we have a higher ID
                threading.Thread(target=self._run_election, daemon=True).start()

            elif cmd == "NEW_PRIMARY":
                new_id = msg["node_id"]
                with self._lock:
                    self.is_primary = (new_id == self.node_id)
                    self.primary_id = new_id
                    self._last_heartbeat = time.time()
                if new_id != self.node_id:
                    self._on_new_primary(new_id)
                send_message(conn, {"status": "OK"})

            elif cmd == "REPLICATE":
                # Replication message from primary
                send_message(conn, {"status": "OK"})

        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _heartbeat_loop(self):
        """Send heartbeats (if primary) or monitor them (if secondary)."""
        while self._running:
            time.sleep(HEARTBEAT_INTERVAL)

            with self._lock:
                is_primary = self.is_primary

            if is_primary:
                self._send_heartbeats()
            else:
                # Check if we've lost the primary
                with self._lock:
                    elapsed = time.time() - self._last_heartbeat
                if elapsed > ELECTION_TIMEOUT:
                    self._run_election()

    def _send_heartbeats(self):
        """Send heartbeat to all peers."""
        for peer_id, peer in self.peers.items():
            try:
                self._send_peer_message(
                    peer["host"],
                    peer["peer_port"],
                    {"cmd": "HEARTBEAT", "node_id": self.node_id},
                )
            except Exception:
                pass

    def _run_election(self):
        """Run the Bully election algorithm."""
        higher_peers = {
            pid: p for pid, p in self.peers.items() if pid > self.node_id
        }

        if not higher_peers:
            # No higher-ID nodes → we win
            self._declare_primary()
            return

        # Ask higher-ID nodes if they're alive
        any_alive = False
        for pid, peer in higher_peers.items():
            try:
                resp = self._send_peer_message(
                    peer["host"],
                    peer["peer_port"],
                    {"cmd": "ELECTION", "node_id": self.node_id},
                    timeout=ALIVE_TIMEOUT,
                )
                if resp and resp.get("status") == "ALIVE":
                    any_alive = True
            except Exception:
                pass

        if not any_alive:
            self._declare_primary()

    def _declare_primary(self):
        """Declare this node as the new primary."""
        with self._lock:
            self.is_primary = True
            self.primary_id = self.node_id

        self._on_become_primary()

        # Announce to all peers
        for pid, peer in self.peers.items():
            try:
                self._send_peer_message(
                    peer["host"],
                    peer["peer_port"],
                    {"cmd": "NEW_PRIMARY", "node_id": self.node_id},
                )
            except Exception:
                pass

    def _send_peer_message(
        self, host: str, port: int, msg: dict, timeout: float = 3.0
    ) -> dict | None:
        """Send a message to a peer and return the response."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            sock.connect((host, port))
            send_message(sock, msg)
            return recv_message(sock)
        finally:
            try:
                sock.close()
            except OSError:
                pass
