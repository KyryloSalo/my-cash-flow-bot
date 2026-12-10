"""Owned disposable Redis/worker; no configured or external broker is used."""
from contextlib import contextmanager
import json
import socket
import subprocess
import sys
import time
from uuid import uuid4
from urllib.parse import urlsplit


@contextmanager
def job_backend(*, root, env, evidence, log, start_worker=True):
    assert env['POSTGRES_DB'] in {'investments_pwa', 'mcf_investments'}
    assert urlsplit(env['DATABASE_URL']).hostname == '127.0.0.1'
    name = 'investment-job-probe-' + uuid4().hex[:12]
    node = name + '@local'
    worker = None
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    local = dict(env, REDIS_URL=f'redis://127.0.0.1:{port}/0')
    try:
        subprocess.run(['docker', 'run', '-d', '--name', name, '-p', f'127.0.0.1:{port}:6379',
                        'redis:7-alpine', 'redis-server', '--save', '', '--appendonly', 'no'],
                       check=True, stdout=log, stderr=log, timeout=120)
        for attempt in range(30):
            ready = subprocess.run(['docker', 'exec', name, 'redis-cli', 'ping'], capture_output=True, timeout=5)
            if ready.returncode == 0 and b'PONG' in ready.stdout:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError('Owned Redis readiness failed')
        if start_worker:
            command = [sys.executable, '-m', 'celery', '-A', 'config', 'worker', '--pool=solo',
                       '--concurrency=1', '--without-gossip', '--without-mingle', '--without-heartbeat',
                       '--hostname=' + node, '--loglevel=INFO']
            worker = subprocess.Popen(command, cwd=root / 'admin_service', env=local, stdout=log, stderr=log)
            for attempt in range(20):
                if worker.poll() is not None:
                    raise RuntimeError('Owned report worker exited before readiness')
                check = subprocess.run([sys.executable, '-m', 'celery', '-A', 'config', 'inspect', 'ping',
                                        '--timeout=1', '--json'], cwd=root / 'admin_service', env=local,
                                       stdout=subprocess.PIPE, stderr=log, text=True, timeout=10)
                if check.returncode == 0:
                    try:
                        if json.loads(check.stdout).get(node, {}).get('ok') == 'pong':
                            break
                    except ValueError:
                        pass
            else:
                raise RuntimeError('Owned report worker did not answer readiness ping')
        yield local
    finally:
        if worker is not None and worker.poll() is None:
            worker.terminate()
            try:
                worker.wait(timeout=10)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=5)
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True, timeout=20)
        absence = subprocess.run(['docker', 'inspect', name], capture_output=True, timeout=10)
        error = absence.stderr.lower()
        verified = absence.returncode != 0 and (b'no such object' in error or b'no such container' in error)
        (evidence / 'job-backend-cleanup.json').write_text(json.dumps({
            'synthetic': True, 'production': False, 'owned_container': name,
            'worker_stopped': worker is None or worker.poll() is not None,
            'owned_container_absence_verified': verified}), encoding='utf-8')
        if not verified:
            raise RuntimeError('Owned report Redis cleanup was not verified')
