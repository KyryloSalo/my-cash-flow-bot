#!/usr/bin/env python
"""Named local/CI acceptance: python -I -B ops/miniapp_silence_acceptance.py.

Local uses the repository's owned disposable PostgreSQL/Redis runner. CI requires
explicit synthetic opt-in and repository-managed loopback mcf_ci PostgreSQL/Redis.
Browser output is allowlisted: never print private URLs, cookies or server logs.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit
from uuid import uuid4

LABEL = 'miniapp.acceptance_no_ui_audio.PwaSilenceBrowserAcceptance.test_authenticated_pwa_has_no_ui_audio'


def main():
    root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    for key in ('PYTHONPATH', 'PYTHONHOME'):
        env.pop(key, None)
    ci = env.get('OPS_SYNTHETIC_TESTS') == '1'
    scratch = (Path.home() / 'AppData/Local/hermes/cache/scratch' if os.name == 'nt'
               else Path(env.get('TMPDIR', '/tmp')))
    scratch.mkdir(parents=True, exist_ok=True)
    env['TMPDIR'] = str(scratch)
    evidence = scratch / ('miniapp-silence-' + uuid4().hex[:12])
    evidence.mkdir(parents=True)
    env['SILENCE_CAPTURES'] = str(evidence)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    env['PYTHONIOENCODING'] = 'utf-8'
    env['PYTHONUNBUFFERED'] = '1'
    if ci:
        database = urlsplit(env.get('DATABASE_URL', ''))
        redis = urlsplit(env.get('REDIS_URL', ''))
        if database.hostname not in ('localhost', '127.0.0.1') or database.path != '/mcf_ci':
            print('SILENCE BLOCKED CI requires repository synthetic mcf_ci PostgreSQL')
            return 2
        if redis.hostname not in ('localhost', '127.0.0.1'):
            print('SILENCE BLOCKED CI requires repository loopback Redis')
            return 2
        # -I removes implicit cwd imports; explicitly add only the owned app root.
        code = ('import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); '
                'runpy.run_path("manage.py",run_name="__main__")')
        command = [sys.executable, '-I', '-B', '-c', code, str(root / 'admin_service'),
                   'test', LABEL, '--noinput', '--verbosity', '2']
        cwd = root / 'admin_service'
    else:
        command = [sys.executable, '-I', '-B', str(root / 'ops/investments_postgres_acceptance.py'),
                   '--labels', LABEL]
        cwd = root
    print('SILENCE mode=' + ('ci-chromium' if ci else 'local-chromium-webkit'), flush=True)
    result = subprocess.run(command, cwd=cwd, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, encoding='utf-8', errors='replace')
    output = result.stdout
    lines = ['SILENCE ' + line.split('SILENCE ', 1)[1] for line in output.splitlines() if 'SILENCE ' in line]
    for line in lines:
        print(line, flush=True)
    cleanup_ok = True
    if not ci:
        # Existing runner prints only its owned PG ID and Redis cleanup receipt.
        owned_pg = re.findall(r'(?m)^([0-9a-f]{64})\s*$', output)
        cleanup_ok = len(owned_pg) == 1
        for container in owned_pg:
            probe = subprocess.run(['docker', 'inspect', container], capture_output=True, text=True)
            absent = probe.returncode != 0 and any(token in probe.stderr.lower()
                        for token in ('no such object', 'no such container'))
            cleanup_ok = cleanup_ok and absent
        receipts = [line.removeprefix('ISOLATED_REDIS_CLEANUP ') for line in output.splitlines()
                    if line.startswith('ISOLATED_REDIS_CLEANUP ')]
        cleanup_ok = cleanup_ok and len(receipts) == 1
        for receipt in receipts:
            data = json.loads(receipt)
            cleanup_ok = cleanup_ok and data.get('owned_container_absence_verified') is True and data.get('worker_stopped') is True
        print('SILENCE owned-postgresql-redis-cleanup=' + ('verified' if cleanup_ok else 'UNVERIFIED'))
    expected = {f'{engine}-{width}-actor{actor}'
                for engine in (('chromium',) if ci else ('chromium', 'webkit'))
                for width in (390, 320) for actor in (1, 2, 3)}
    passed = [line.split()[1] for line in lines if ' PASS audio=0 sound-requests=0 ' in line]
    controls = [line.split()[1] for line in lines if ' positive-control=2 detected' in line]
    expected_captures = {f'{label}-{screen}.png' for label in expected
                         for screen in (('settings',) if label.endswith('actor3') else ('settings', 'investments'))}
    actual_captures = {path.name for path in evidence.glob('*.png')}
    complete = (set(passed) == expected and len(passed) == len(expected)
                and set(controls) == expected and len(controls) == len(expected)
                and expected_captures <= actual_captures
                and 'SILENCE financial-full-rows unchanged' in lines)
    status = 0 if result.returncode == 0 and cleanup_ok and complete else (result.returncode or 1)
    report = {'exit_code': status, 'child_exit_code': result.returncode,
              'matrix_complete': complete, 'owned_cleanup_verified': cleanup_ok if not ci else None,
              'mode': 'ci-chromium' if ci else 'local-chromium-webkit', 'lines': lines,
              'screenshots': sorted(path.name for path in evidence.glob('*.png')),
              'physical_phone': False, 'real_microphone': False}
    (evidence / 'result.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    # A local filesystem path is evidence, not a private application URL.
    print('SILENCE evidence=' + str(evidence))
    print(f'SILENCE child-exit={result.returncode} matrix-complete={complete} exit={status}')
    if result.returncode and not any(' FAIL ' in line for line in lines):
        # Preserve safe diagnostic categories without replaying arbitrary exceptions.
        for line in output.splitlines():
            if line.startswith(('AssertionError:', 'TypeError:', 'AttributeError:', 'NameError:')) and not any(
                    token in line.lower() for token in ('http', 'postgres', 'redis', 'token', 'password', 'cookie')):
                print('SILENCE diagnostic=' + line[:240])
        for marker in ('ModuleNotFoundError', 'ImportError', 'OperationalError',
                       'Executable doesn\'t exist', 'SystemCheckError', 'FAILED', 'ERROR'):
            if marker in output:
                print('SILENCE blocker-category=' + marker)
    return status


if __name__ == '__main__':
    raise SystemExit(main())
