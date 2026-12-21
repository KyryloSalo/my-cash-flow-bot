"""Exercise the actual readiness CLI on a disposable, isolated Docker network."""
import subprocess
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEST = '''
import json, os, resource, subprocess, time
from redis import Redis
r = Redis.from_url(os.environ['REDIS_URL'])

def probe(role, expected):
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    p = subprocess.run(['python','-X','importtime','-m','common.readiness',role],
                       capture_output=True, timeout=10)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
    setup = b'django.apps.registry' in p.stderr
    print(role, 'CPU ms', round(cpu*1000), 'Django registry', setup, flush=True)
    assert p.returncode == int(not expected) and json.loads(p.stdout)['ready'] is expected, role
    return setup

key = 'vydno:health:beat'
r.set(key, str(time.time()))
loaded = [probe('beat', True), probe('worker', True)]
assert not any(loaded), 'Docker health checks loaded Django registry'
for stamp in [time.time()-65, time.time()+60, 'invalid']:
    r.set(key, str(stamp))
    probe('beat', False)
r.delete(key)
probe('beat', False)
if os.environ.get('CELERY_BROKER_URL'):
    raise RuntimeError('unexpected broker override')
os.environ['REDIS_URL'] = 'redis://redis:6379/2'
probe('worker', False)
os.environ['REDIS_URL'] = 'redis://127.0.0.1:1/0'
probe('beat', False)
probe('worker', False)
'''


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, timeout=90).strip()


if __name__ == '__main__':
    net = 'probe-' + uuid.uuid4().hex[:12]
    ids = []
    docker('network', 'create', '--internal', net)
    try:
        ids.append(docker('run', '-d', '--network', net, '--network-alias', 'redis',
                          'redis:7-bookworm'))
        opts = ['--network', net, '-e', 'REDIS_URL=redis://redis:6379/0',
                '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'DJANGO_DEBUG=1',
                '-v', f'{ROOT / "admin_service"}:/src:ro', '-w', '/src',
                '-v', f'{ROOT / "runtime_schema"}:/shared/runtime_schema:ro', '-e', 'PYTHONPATH=/shared',
                '--entrypoint', 'python', 'mcf-admin:local']
        ids.append(docker('run', '-d', *opts, '-m', 'celery', '-b', 'redis://redis:6379/0',
                          'worker', '-P', 'solo', '--without-mingle'))
        subprocess.run(['docker', 'run', '--rm', *opts, '-c', TEST], check=True, timeout=90)
    finally:
        for cid in reversed(ids):
            docker('rm', '-f', cid)
        docker('network', 'rm', net)
