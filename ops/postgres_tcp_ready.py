"""Final TCP readiness for run-owned PostgreSQL in browser smoke tests.

The image may briefly accept Unix-socket probes during initialization while
its mapped TCP listener is still starting. Never signal ready from that socket.
"""
from __future__ import annotations

import subprocess
import time


def wait_for_postgres_tcp(container: str, user: str, database: str, *, timeout: float = 45) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ready = subprocess.run(
            ["docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-p", "5432", "-U", user, "-d", database],
            capture_output=True,
        )
        if ready.returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError("isolated PostgreSQL TCP server did not become ready")
