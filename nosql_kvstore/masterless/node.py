"""
Masterless replication node.

All nodes accept reads and writes. Changes propagate via a gossip protocol.
Conflict resolution uses Last-Writer-Wins (LWW) with Lamport timestamps.

Each write gets a (lamport_clock, node_id) pair for ordering.
When a node receives a gossip message, it applies the write only if
the timestamp is newer than the local version.
"""
from __future__ import annotations

import socket
import threading
import time

from ..protocol import recv_message, send_message
from ..storage import Storage


class MasterlessNode:
    """A node in a masterless replicated cluster."""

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
            node_id: unique integer ID
            host: bind address
            client_port: port for client connections
            peer_port: port for peer gossip connections
            peers: list of {"node_id", "host", "peer_port"}
            data_dir: storage directory
        """
        self.node_id = node_id
        self.host = host
        self.client_port = client_port
        self.peer_port = peer_port
        self.peers = peers or []

        self._storage = Storage(data_dir, debug=debug)
        # Lamport clock for LWW ordering
        self._clock = 0
        self._clock_lock = threading.Lock()
        # Track version per key: {key: (lamport_ts, node_id)}
        self._versions: dict[str, tuple[int, int]] = {}
        self._versions_lock = threading.Lock()

        self._client_socket: socket.socket | None = None
        self._peer_socket: socket.socket | None = None
        self._running = False

    @property
    def storage(self) -> Storage:
        return self._storage

    def _tick(self) -> int:
        """Increment and return the Lamport clock."""
        with self._clock_lock:
            self._clock += 1
            return self._clock

    def _update_clock(self, remote_ts: int):
        """Update Lamport clock on receiving a message."""
        with self._clock_lock:
            self._clock = max(self._clock, remote_ts) + 1

    def start(self):
        """Start the masterless node."""
        self._running = True

        # Start peer listener
        t = threading.Thread(target=self._peer_listener, daemon=True)
        t.start()

        # Start gossip loop
        t = threading.Thread(target=self._gossip_loop, daemon=True)
        t.start()

        # Start client server (blocking)
        self._start_client_server()

    def stop(self):
        """Stop the node."""
        self._running = False
        self._storage.close()
        for s in (self._client_socket, self._peer_socket):
            if s:
                try:
                    s.close()
                except OSError:
                    pass

    # ---- Client-facing server ----

    def _start_client_server(self):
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
        op = cmd.get("cmd", "").upper()
        debug = cmd.get("debug", False)

        try:
            if op == "SET":
                ts = self._tick()
                key, value = cmd["key"], cmd["value"]
                self._storage.set(key, value, debug=debug)
                with self._versions_lock:
                    self._versions[key] = (ts, self.node_id)
                return {"status": "OK"}

            elif op == "GET":
                value = self._storage.get(cmd["key"])
                if value is not None:
                    return {"status": "OK", "value": value}
                return {"status": "NOT_FOUND", "value": None}

            elif op == "DELETE":
                ts = self._tick()
                key = cmd["key"]
                found = self._storage.delete(key)
                with self._versions_lock:
                    self._versions[key] = (ts, self.node_id)
                return {"status": "OK" if found else "NOT_FOUND"}

            elif op == "BULK_SET":
                ts = self._tick()
                pairs = [tuple(p) for p in cmd["pairs"]]
                self._storage.bulk_set(pairs, debug=debug)
                with self._versions_lock:
                    for k, v in pairs:
                        self._versions[k] = (ts, self.node_id)
                return {"status": "OK"}

            elif op == "PING":
                return {"status": "PONG"}

            elif op == "NODE_INFO":
                return {
                    "status": "OK",
                    "node_id": self.node_id,
                    "mode": "masterless",
                }

            else:
                return {"status": "ERROR", "message": f"Unknown command: {op}"}

        except KeyError as e:
            return {"status": "ERROR", "message": f"Missing field: {e}"}
        except Exception as e:
            return {"status": "ERROR", "message": str(e)}

    # ---- Peer gossip ----

    def _peer_listener(self):
        """Listen for gossip messages from peers."""
        self._peer_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._peer_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._peer_socket.bind((self.host, self.peer_port))
        self._peer_socket.listen(16)
        self._peer_socket.settimeout(1.0)

        while self._running:
            try:
                conn, addr = self._peer_socket.accept()
                t = threading.Thread(
                    target=self._handle_gossip, args=(conn,), daemon=True
                )
                t.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_gossip(self, conn: socket.socket):
        """Handle incoming gossip."""
        try:
            msg = recv_message(conn)
            if msg is None:
                return

            cmd = msg.get("cmd", "")
            if cmd == "GOSSIP":
                self._apply_gossip(msg.get("entries", []))
                send_message(conn, {"status": "OK"})
            elif cmd == "SYNC_REQUEST":
                # Full sync: send all data
                data = self._storage.get_all()
                versions = {}
                with self._versions_lock:
                    versions = dict(self._versions)
                send_message(conn, {
                    "status": "OK",
                    "data": data,
                    "versions": {k: list(v) for k, v in versions.items()},
                })
            else:
                send_message(conn, {"status": "ERROR", "message": "Unknown peer cmd"})
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _apply_gossip(self, entries: list[dict]):
        """Apply gossip entries using LWW conflict resolution."""
        for entry in entries:
            key = entry["key"]
            remote_ts = entry["ts"]
            remote_node = entry["node_id"]
            op = entry["op"]
            value = entry.get("value")

            self._update_clock(remote_ts)

            with self._versions_lock:
                local_version = self._versions.get(key)
                # LWW: accept if remote timestamp is higher,
                # or same timestamp but higher node_id
                if local_version is None or (remote_ts, remote_node) > local_version:
                    if op == "set":
                        self._storage.set(key, value)
                    elif op == "delete":
                        self._storage.delete(key)
                    self._versions[key] = (remote_ts, remote_node)

    def _gossip_loop(self):
        """Periodically send local changes to peers."""
        last_gossip_versions: dict[str, tuple[int, int]] = {}

        while self._running:
            time.sleep(0.5)  # Gossip every 500ms

            # Collect entries that changed since last gossip
            entries = []
            with self._versions_lock:
                for key, version in self._versions.items():
                    if key not in last_gossip_versions or last_gossip_versions[key] != version:
                        value = self._storage.get(key)
                        entries.append({
                            "key": key,
                            "value": value,
                            "op": "set" if value is not None else "delete",
                            "ts": version[0],
                            "node_id": version[1],
                        })
                        last_gossip_versions[key] = version

            if not entries:
                continue

            # Send to all peers
            for peer in self.peers:
                if peer["node_id"] == self.node_id:
                    continue
                try:
                    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    sock.settimeout(0.5)
                    sock.connect((peer["host"], peer["peer_port"]))
                    send_message(sock, {"cmd": "GOSSIP", "entries": entries})
                    recv_message(sock)
                    sock.close()
                except Exception:
                    pass


def run_masterless_node(
    node_id: int,
    host: str = "127.0.0.1",
    client_port: int = 7000,
    peer_port: int = 8000,
    peers: list[dict] | None = None,
    data_dir: str = "./kvdata",
    debug: bool = False,
):
    """Run a masterless node (blocking)."""
    node = MasterlessNode(
        node_id=node_id,
        host=host,
        client_port=client_port,
        peer_port=peer_port,
        peers=peers,
        data_dir=data_dir,
        debug=debug,
    )
    print(f"[Masterless Node {node_id}] Starting on client_port={client_port}, peer_port={peer_port}")
    try:
        node.start()
    except KeyboardInterrupt:
        pass
    finally:
        node.stop()
    print(f"[Masterless Node {node_id}] Stopped.")
