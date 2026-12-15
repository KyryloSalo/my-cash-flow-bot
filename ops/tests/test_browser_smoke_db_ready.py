"""Keep isolated PWA smoke gated on PostgreSQL's final TCP listener."""
from __future__ import annotations

import importlib.util
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
MODULE_PATH = ROOT / "ops" / "postgres_tcp_ready.py"
SMOKE_PATH = ROOT / "ops" / "browser_acceptance_smoke.py"


class PostgresTcpReadinessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not MODULE_PATH.exists():
            raise AssertionError("PWA smoke must have a testable final-TCP PostgreSQL readiness helper")
        spec = importlib.util.spec_from_file_location("pwa_postgres_tcp_ready", MODULE_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cls.ready = staticmethod(module.wait_for_postgres_tcp)

    def test_socket_ready_does_not_let_migration_start_before_tcp(self):
        attempts = [1, 1, 0]
        calls = []

        def fake_run(command, **kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, attempts.pop(0))

        with patch("subprocess.run", side_effect=fake_run), patch("time.sleep"):
            self.ready("synthetic-container", "synthetic_user", "synthetic_db", timeout=5)
        self.assertEqual(len(calls), 3)
        for args in calls:
            self.assertEqual(args[:5], ["docker", "exec", "synthetic-container", "pg_isready", "-h"])
            self.assertIn("127.0.0.1", args)
            self.assertIn("-p", args)
            self.assertIn("5432", args)
            self.assertIn("synthetic_user", args)
            self.assertIn("synthetic_db", args)
        smoke = SMOKE_PATH.read_text(encoding="utf-8")
        self.assertLess(smoke.index("wait_for_postgres_tcp(container,"),
                        smoke.index('subprocess.run([sys.executable, "manage.py", "migrate"'))

    def test_tcp_never_ready_fails_closed(self):
        calls = []

        def fake_run(command, **kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, 1)

        clock = iter([0.0, 0.1, 0.2, 0.31, 0.41, 0.51])
        with patch("subprocess.run", side_effect=fake_run), patch("time.monotonic", side_effect=lambda: next(clock)), patch("time.sleep"):
            with self.assertRaisesRegex(RuntimeError, "TCP.*not become ready"):
                self.ready("synthetic-container", "synthetic_user", "synthetic_db", timeout=0.5)
        self.assertGreaterEqual(len(calls), 2)
        self.assertLessEqual(len(calls), 5)

    def test_missing_docker_does_not_claim_ready(self):
        with patch("subprocess.run", side_effect=FileNotFoundError("docker")):
            with self.assertRaises(FileNotFoundError):
                self.ready("synthetic-container", "synthetic_user", "synthetic_db", timeout=1)


if __name__ == "__main__":
    unittest.main()
