"""Run real admin integration/Chromium acceptance against disposable PostgreSQL."""
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import uuid

from postgres_tcp_ready import wait_for_postgres_tcp


def main():
    root = Path(__file__).resolve().parents[1]
    name = 'vcc-' + uuid.uuid4().hex[:12]
    env = {k: v for k, v in os.environ.items() if k.upper() in
           'TEMP TMP TMPDIR HOME PATH APPDATA LOCALAPPDATA USERPROFILE PROGRAMFILES PROGRAMFILES(X86) SYSTEMROOT WINDIR COMSPEC PATHEXT PLAYWRIGHT_BROWSERS_PATH'.split()}
    isolated = sys.argv[1:] == ['dashboard.browser_journey.IsolatedJourney.test_confirm']
    suites = sys.argv[1:] or ['dashboard.tests_control', 'dashboard.browser_control']
    load = any(label.split('.')[:2] == ['dashboard', 'load_control'] for label in suites)
    redis_id = None
    key = secrets.token_hex(24)
    cid = subprocess.check_output([
        'docker', 'run', *(['--pull=never'] if isolated else []), '--rm', '-d', '--name', name, '-p', '127.0.0.1::5432',
        '-e', 'POSTGRES_PASSWORD', '-e', 'POSTGRES_DB=vcc', 'postgres:16-alpine',
    ], env={**os.environ, 'POSTGRES_PASSWORD': key}, text=True).strip()
    try:
        port = subprocess.check_output(['docker', 'port', cid, '5432/tcp'], text=True).strip().rsplit(':', 1)[1]
        wait_for_postgres_tcp(name, 'postgres', 'vcc')
        env.update(DATABASE_URL=f'postgresql://postgres:{key}@127.0.0.1:{int(port)}/vcc',
                   DJANGO_SECRET_KEY=secrets.token_hex(32), DJANGO_DEBUG='true',
                   DJANGO_ALLOWED_HOSTS='testserver,localhost,127.0.0.1', SECURE_SSL_REDIRECT='false',
                   CSRF_COOKIE_SECURE='false', SESSION_COOKIE_SECURE='false',
                   MINIAPP_DEV_TG_USER_ID='777777', REDIS_URL='redis://127.0.0.1:63999/0',
                   VCC_BROWSER_TEST=str(root/'.hermes'/'delivery'/os.environ['HERMES_SESSION_ID']) if os.environ.get('HERMES_SESSION_ID') else str(root/'.hermes'))
        if load:
            redis_id = subprocess.check_output([
                'docker', 'run', '--pull=never', '--rm', '-d', '--name', name + '-redis',
                '-p', '127.0.0.1::6379', 'redis:7-alpine',
            ], text=True).strip()
            address = subprocess.check_output(['docker', 'port', redis_id, '6379/tcp'], text=True).strip()
            if not address.startswith('127.0.0.1:') or not address.split(':')[1].isdigit():
                raise RuntimeError('Unexpected Redis binding')
            from redis import Redis, RedisError
            env['REDIS_URL'] = f'redis://{address}/0'
            with Redis.from_url(env['REDIS_URL'], socket_timeout=1, socket_connect_timeout=1) as redis:
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    try:
                        if redis.ping() and not redis.dbsize():
                            break
                    except RedisError:
                        pass
                    time.sleep(.1)
                else:
                    raise RuntimeError('Dedicated Redis unavailable or not empty')
        return subprocess.run([sys.executable, '-B', '-X', 'utf8', 'manage.py', 'test', *suites,
                               '--noinput', '--verbosity=1'], cwd=root/'admin_service', env=env,
                              timeout=85 if isolated else None).returncode
    finally:
        owned = [cid] + ([redis_id] if redis_id else [])
        subprocess.run(['docker', 'rm', '-f', *owned], check=True, stdout=subprocess.DEVNULL)
        for container in owned:
            if subprocess.check_output(['docker', 'ps', '-aq', '--filter', 'id='+container]).strip():
                raise RuntimeError('Test service cleanup failed')


if __name__ == '__main__':
    raise SystemExit(main())
