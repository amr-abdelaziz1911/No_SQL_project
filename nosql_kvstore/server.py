"""
TCP server for the key-value store.

Supported commands (JSON messages over length-prefixed TCP):
  SET:      {"cmd":"SET", "key":"k", "value":"v", "debug": false}
  GET:      {"cmd":"GET", "key":"k"}
  DELETE:   {"cmd":"DELETE", "key":"k"}
  BULK_SET: {"cmd":"BULK_SET", "pairs":[["k1","v1"],["k2","v2"]], "debug": false}
  PING:     {"cmd":"PING"}

Responses:
  {"status":"OK", "value": ...}
  {"status":"NOT_FOUND", "value": null}
  {"status":"ERROR", "message": "..."}
"""
from __future__ import annotations

import socket
import threading
import signal
import sys
import argparse

from .protocol import recv_message, send_message
from .storage import Storage


class KVServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 7000,
        data_dir: str = "./kvdata",
        debug: bool = False,
    ):
        self.host = host
        self.port = port
        self.data_dir = data_dir
        self._storage = Storage(data_dir, debug=debug)
        self._socket: socket.socket | None = None
        self._running = False
        self._clients: list[threading.Thread] = []

    @property
    def storage(self) -> Storage:
        return self._storage

    def start(self):
        """Start accepting connections (blocking)."""
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind((self.host, self.port))
        self._socket.listen(128)
        self._socket.settimeout(1.0)
        self._running = True

        while self._running:
            try:
                conn, addr = self._socket.accept()
                t = threading.Thread(
                    target=self._handle_client, args=(conn, addr), daemon=True
                )
                t.start()
                self._clients.append(t)
            except socket.timeout:
                continue
            except OSError:
                break

    def stop(self):
        """Gracefully stop the server."""
        self._running = False
        if self._storage:
            self._storage.close()
        if self._socket:
            try:
                self._socket.close()
            except OSError:
                pass

    def _handle_client(self, conn: socket.socket, addr):
        """Handle a single client connection."""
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
        """Process a client command and return a response dict."""
        op = cmd.get("cmd", "").upper()
        debug = cmd.get("debug", False)

        try:
            if op == "SET":
                self._storage.set(cmd["key"], cmd["value"], debug=debug)
                return {"status": "OK"}

            elif op == "GET":
                value = self._storage.get(cmd["key"])
                if value is not None:
                    return {"status": "OK", "value": value}
                return {"status": "NOT_FOUND", "value": None}

            elif op == "DELETE":
                found = self._storage.delete(cmd["key"])
                return {"status": "OK" if found else "NOT_FOUND"}

            elif op == "BULK_SET":
                pairs = [tuple(p) for p in cmd["pairs"]]
                self._storage.bulk_set(pairs, debug=debug)
                return {"status": "OK"}

            elif op == "PING":
                return {"status": "PONG"}

            else:
                return {"status": "ERROR", "message": f"Unknown command: {op}"}

        except KeyError as e:
            return {"status": "ERROR", "message": f"Missing field: {e}"}
        except Exception as e:
            return {"status": "ERROR", "message": str(e)}


def run_server(
    host: str = "127.0.0.1",
    port: int = 7000,
    data_dir: str = "./kvdata",
    debug: bool = False,
):
    """Run the KV server (blocking)."""
    server = KVServer(host, port, data_dir, debug)

    def _signal_handler(signum, frame):
        server.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    if sys.platform != "win32":
        signal.signal(signal.SIGTERM, _signal_handler)

    print(f"KVStore server listening on {host}:{port} (data_dir={data_dir})")
    try:
        server.start()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
    print("Server stopped.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NoSQL KV Store Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7000)
    parser.add_argument("--data-dir", default="./kvdata")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    run_server(args.host, args.port, args.data_dir, args.debug)
