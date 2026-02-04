"""
Shared test fixtures for the NoSQL KV Store test suite.

Provides helpers to start/stop the KV server as a subprocess,
create temporary data directories, and connect clients.
"""

import os
import sys
import time
import shutil
import socket
import subprocess
import tempfile

import pytest

# Add project root to path
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from nosql_kvstore.client import KVClient


def find_free_port() -> int:
    """Find a free TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for_port(host: str, port: int, timeout: float = 10.0) -> bool:
    """Wait until a TCP port is accepting connections."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return True
        except (ConnectionRefusedError, OSError, socket.timeout):
            time.sleep(0.1)
    return False


def start_server_process(port: int, data_dir: str, debug: bool = False) -> subprocess.Popen:
    """
    Start the KV server as a subprocess.
    Returns the Popen object.
    """
    cmd = [
        sys.executable, "-m", "nosql_kvstore",
        "--host", "127.0.0.1",
        "--port", str(port),
        "--data-dir", data_dir,
    ]
    if debug:
        cmd.append("--debug")

    proc = subprocess.Popen(
        cmd,
        cwd=PROJECT_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    if not wait_for_port("127.0.0.1", port, timeout=10.0):
        proc.kill()
        stdout, stderr = proc.communicate(timeout=5)
        raise RuntimeError(
            f"Server failed to start on port {port}.\n"
            f"stdout: {stdout.decode()}\nstderr: {stderr.decode()}"
        )

    return proc


def stop_server_process(proc: subprocess.Popen, graceful: bool = True):
    """
    Stop a server subprocess.
    graceful=True: terminate and wait
    graceful=False: kill (SIGKILL / TerminateProcess)
    """
    if proc.poll() is not None:
        return  # Already exited

    if graceful:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    else:
        proc.kill()
        proc.wait(timeout=5)


@pytest.fixture
def tmp_data_dir():
    """Create a temporary data directory, cleaned up after test."""
    d = tempfile.mkdtemp(prefix="kvtest_")
    yield d
    shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def server_port():
    """Get a free port for the test server."""
    return find_free_port()


@pytest.fixture
def server(server_port, tmp_data_dir):
    """Start a KV server and yield (process, port, data_dir). Stop on cleanup."""
    proc = start_server_process(server_port, tmp_data_dir)
    yield proc, server_port, tmp_data_dir
    stop_server_process(proc)


@pytest.fixture
def client(server):
    """Create a connected KVClient to the test server."""
    proc, port, data_dir = server
    c = KVClient("127.0.0.1", port)
    yield c
    c.close()
