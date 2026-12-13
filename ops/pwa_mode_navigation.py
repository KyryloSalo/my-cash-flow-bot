"""Run the PWA mode journey using the project's disposable PostgreSQL runner."""
import os
from pathlib import Path
import subprocess
import sys


def main():
    root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    for name in ('PYTHONPATH', 'PYTHONHOME'):
        env.pop(name, None)
    # An isolated worktree can share the outer project's installed Playwright.
    python = next((p for base in (root, root.parent.parent) for p in (
        base / '.venv-admin/Scripts/python.exe', base / '.venv-admin/bin/python'
    ) if p.is_file()), sys.executable)
    return subprocess.call([str(python), '-I', '-B', '-X', 'utf8',
                            'ops/investments_postgres_acceptance.py', '--labels',
                            'miniapp.acceptance_mode_navigation'], cwd=root, env=env)


if __name__ == '__main__':
    raise SystemExit(main())
