"""
Cluster node: wraps a KV server with primary/secondary replication.

Architecture:
  - 3 nodes: 1 primary + 2 secondaries
  - Writes and reads go to primary only
  - Primary replicates writes to secondaries via the peer protocol
  - If primary goes down, election picks a new primary
  - New primary catches up from its own WAL/snapshot

The ClusterNode runs:
  1. A client-facing TCP server (same protocol as standalone KVServer)
  2. A peer communication server (election + replication)
"""
from __future__ import annotations

import socket
import threading
import time

from ..protocol import recv_message, send_message
from ..storage import Storage
from .election import Election


class ClusterNode:
    """A single node in a replicated cluster."""

    def __init__(
        self,
        node_id: int,
        host: str = "127.0.0.1",
        client_port: int = 7000,
        peer_port: int = 8000,
        peers: list[dict] | None = None,
        data_dir: str = "./kvdata",
        debug: bool = False,
    ):
        """
        Args:
            node_id: unique integer ID (1, 2, 3, ...)
            host: bind address
            client_port: port for client connections
            peer_port: port for peer (election/replication) connections
            peers: list of {"node_id", "host", "peer_port", "client_port"} for all peers
            data_dir: directory for this node's data
            debug: enable debug mode on storage
        """
        self.node_id = node_id
        self.host = host
        self.client_port = client_port
        self.peer_port = peer_port
        self.peers = peers or []
        self.data_dir = data_dir

        self._storage = Storage(data_dir, debug=debug)
        self._election = Election(
            node_id=node_id,
            peer_port=peer_port,
            peers=[
                {"node_id": p["node_id"], "host": p["host"], "peer_port": p["peer_port"]}
                for p in self.peers
            ],
            on_become_primary=self._on_become_primary,
            on_new_primary=self._on_new_primary,
        )

        self._client_socket: socket.socket | None = None
        self._running = False
        self._lock = threading.Lock()

    @property
    def is_primary(self) -> bool:
        return self._election.is_primary

    @property
    def primary_id(self):
        return self._election.primary_id

    @property
    def storage(self) -> Storage:
        return self._storage

    def start(self, as_primary: bool = False):
        """Start the cluster node."""
        self._running = True

        if as_primary:
            self._election.set_primary(True)

        # Start election / heartbeat
        self._election.start()

        # Start client-facing server
        self._start_client_server()

    def stop(self):
        """Stop the cluster node."""
        self._running = False
        self._election.stop()
        self._storage.close()
        if self._client_socket:
            try:
                self._client_socket.close()
            except OSError:
                pass

    def _start_client_server(self):
        """Accept client connections."""
        self._client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._client_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._client_socket.bind((self.host, self.client_port))
        self._client_socket.listen(128)
        self._client_socket.settimeout(1.0)

        while self._running:
            try:
                conn, addr = self._client_socket.accept()
                t = threading.Thread(
                    target=self._handle_client, args=(conn,), daemon=True
                )
                t.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_client(self, conn: socket.socket):
        """Handle client connection."""
        try:
            while self._running:
                msg = recv_message(conn)
                if msg is None:
                    break
                response = self._process_command(msg)
                if not send_message(conn, response):
                    break
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _process_command(self, cmd: dict) -> dict:
        """Process a client command. Only primary handles writes/reads."""
        op = cmd.get("cmd", "").upper()
        debug = cmd.get("debug", False)

        # Check if we're primary for write operations
        if op in ("SET", "DELETE", "BULK_SET") and not self.is_primary:
            return {
                "status": "ERROR",
                "message": "NOT_PRIMARY",
                "primary_id": self.primary_id,
            }

        # Reads also only from primary
        if op == "GET" and not self.is_primary:
            return {
                "status": "ERROR",
                "message": "NOT_PRIMARY",
                "primary_id": self.primary_id,
            }

        try:
            if op == "SET":
                self._storage.set(cmd["key"], cmd["value"], debug=debug)
                self._replicate_to_secondaries(
                    {"op": "set", "key": cmd["key"], "value": cmd["value"]}
                )
                return {"status": "OK"}

            elif op == "GET":
                value = self._storage.get(cmd["key"])
                if value is not None:
                    return {"status": "OK", "value": value}
                return {"status": "NOT_FOUND", "value": None}

            elif op == "DELETE":
                found = self._storage.delete(cmd["key"])
                self._replicate_to_secondaries(
                    {"op": "delete", "key": cmd["key"]}
                )
                return {"status": "OK" if found else "NOT_FOUND"}

            elif op == "BULK_SET":
                pairs = [tuple(p) for p in cmd["pairs"]]
                self._storage.bulk_set(pairs, debug=debug)
                self._replicate_to_secondaries(
                    {"op": "bulk_set", "pairs": cmd["pairs"]}
                )
                return {"status": "OK"}

            elif op == "PING":
                return {"status": "PONG"}

            elif op == "NODE_INFO":
                return {
                    "status": "OK",
                    "node_id": self.node_id,
                    "is_primary": self.is_primary,
                    "primary_id": self.primary_id,
                }

            else:
                return {"status": "ERROR", "message": f"Unknown command: {op}"}

        except KeyError as e:
            return {"status": "ERROR", "message": f"Missing field: {e}"}
        except Exception as e:
            return {"status": "ERROR", "message": str(e)}

    def _replicate_to_secondaries(self, operation: dict):
        """Replicate an operation to secondary nodes."""
        for peer in self.peers:
            if peer["node_id"] == self.node_id:
                continue
            try:
                self._send_replication(peer, operation)
            except Exception:
                pass  # Secondary may be down; that's OK

    def _send_replication(self, peer: dict, operation: dict):
        """Send a replication message to a peer."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(3.0)
        try:
            sock.connect((peer["host"], peer["peer_port"]))
            msg = {"cmd": "REPLICATE", **operation}
            send_message(sock, msg)
            resp = recv_message(sock)
            return resp
        finally:
            try:
                sock.close()
            except OSError:
                pass

    def _on_become_primary(self):
        """Called when this node wins an election."""
        print(f"[Node {self.node_id}] Became PRIMARY")

    def _on_new_primary(self, new_primary_id: int):
        """Called when a different node becomes primary."""
        print(f"[Node {self.node_id}] New primary is Node {new_primary_id}")

    def _apply_replication(self, operation: dict):
        """Apply a replicated operation from the primary."""
        op = operation.get("op")
        if op == "set":
            self._storage.set(operation["key"], operation["value"])
        elif op == "delete":
            self._storage.delete(operation["key"])
        elif op == "bulk_set":
            pairs = [tuple(p) for p in operation["pairs"]]
            self._storage.bulk_set(pairs)


def run_cluster_node(
    node_id: int,
    host: str = "127.0.0.1",
    client_port: int = 7000,
    peer_port: int = 8000,
    peers: list[dict] | None = None,
    data_dir: str = "./kvdata",
    as_primary: bool = False,
    debug: bool = False,
):
    """Run a cluster node (blocking)."""
    node = ClusterNode(
        node_id=node_id,
        host=host,
        client_port=client_port,
        peer_port=peer_port,
        peers=peers,
        data_dir=data_dir,
        debug=debug,
    )
    role = "PRIMARY" if as_primary else "SECONDARY"
    print(
        f"[Node {node_id}] Starting as {role} on client_port={client_port}, "
        f"peer_port={peer_port}"
    )
    try:
        node.start(as_primary=as_primary)
    except KeyboardInterrupt:
        pass
    finally:
        node.stop()
    print(f"[Node {node_id}] Stopped.")
