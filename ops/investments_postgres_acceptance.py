#!/usr/bin/env python
"""Run investment service tests against a disposable PostgreSQL 16 container."""
from __future__ import annotations

import os
import argparse
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
from investments_job_worker_probe import job_backend

USER = "mcf_investments"
PASSWORD = "mcf_investments_smoke"
DB = "mcf_investments"


def run(cmd, *, cwd=None, env=None, **kwargs):
    return subprocess.run(cmd, cwd=cwd, env=env, check=False, **kwargs)


def parse_labels(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tax-internal", action="store_true", help="Explicitly opt in to preserved internal tax tests")
    parser.add_argument("--labels", nargs="+", default=["investments.tests", "investments.tests_api"])
    return parser.parse_args(argv).labels


def main(argv=None) -> int:
    labels = parse_labels(argv)
    root = Path(__file__).resolve().parents[1]
    app = root / "admin_service"
    name = f"mcf-investments-{uuid.uuid4().hex[:10]}"
    env = os.environ.copy()
    env["INVESTMENTS_TAX_INTERNAL_ENABLED"] = "true" if "--tax-internal" in (sys.argv[1:] if argv is None else argv) else "false"
    for key in ("DATABASE_URL", "DJANGO_SETTINGS_MODULE", "PYTHONPATH", "PYTHONHOME",
                "DJANGO_SECRET_KEY_FILE", "TELEGRAM_BOT_TOKEN_FILE", "TELEGRAM_OIDC_CLIENT_SECRET_FILE"):
        env.pop(key, None)
    env.update({"TELEGRAM_BOT_TOKEN": "", "TELEGRAM_OIDC_CLIENT_ID": "",
                "TELEGRAM_OIDC_CLIENT_SECRET": "", "ADMIN_NOTIFICATIONS_ENABLED": "false"})
    try:
        created = run(["docker", "run", "-d", "--rm", "--name", name,
                       "-e", f"POSTGRES_USER={USER}", "-e", f"POSTGRES_PASSWORD={PASSWORD}",
                       "-e", f"POSTGRES_DB={DB}", "-p", "127.0.0.1::5432", "postgres:16-alpine"])
        if created.returncode:
            return created.returncode
        port = subprocess.check_output(["docker", "port", name, "5432/tcp"], text=True).strip().rsplit(":", 1)[-1]
        for _ in range(90):
            if run(["docker", "exec", name, "pg_isready", "-U", USER, "-d", DB], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                break
            time.sleep(0.5)
        else:
            print("investments PostgreSQL preflight failed: server did not become ready", file=sys.stderr)
            return 2
        env.update({"DATABASE_URL": f"postgresql://{USER}:{PASSWORD}@127.0.0.1:{port}/{DB}",
                    "POSTGRES_DB": DB,
                    "DJANGO_DEBUG": "true", "DJANGO_SECRET_KEY": "investments-acceptance-only",
                    "DJANGO_ALLOWED_HOSTS": "127.0.0.1,localhost", "SECURE_SSL_REDIRECT": "false",
                    "SESSION_COOKIE_SECURE": "false", "CSRF_COOKIE_SECURE": "false"})
        with TemporaryDirectory(prefix="investments-postgres-", dir=os.environ.get("TMPDIR")) as directory:
            evidence = Path(directory)
            with (evidence / "services.log").open("wb") as log:
                try:
                    with job_backend(root=root, env=env, evidence=evidence, log=log, start_worker=False) as isolated:
                        migrate = run([sys.executable, "manage.py", "migrate", "--noinput"], cwd=app, env=isolated)
                        if migrate.returncode:
                            return migrate.returncode
                        return run([sys.executable, "manage.py", "test", *labels, "--verbosity", "2"], cwd=app, env=isolated).returncode
                finally:
                    cleanup = evidence / "job-backend-cleanup.json"
                    if cleanup.exists():
                        print("ISOLATED_REDIS_CLEANUP " + json.dumps(json.loads(cleanup.read_text(encoding="utf-8")), sort_keys=True))
    finally:
        run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    raise SystemExit(main())
