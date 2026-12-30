"""Read-only release gate: successive fresh host evidence equals the actual app mount."""
import argparse
import datetime as dt
import json
import math
import os
from pathlib import Path
import subprocess
import time


def validate_sample(value, *, now, previous=None):
    if not isinstance(value, dict):
        raise ValueError('Evidence is not an object')
    try:
        observed = dt.datetime.fromisoformat(value['observed_at'].replace('Z', '+00:00'))
        cpu_observed = dt.datetime.fromisoformat(value['cpu_observed_at'].replace('Z', '+00:00'))
    except (KeyError, AttributeError, TypeError, ValueError):
        raise ValueError('Missing host observation time') from None
    if observed.tzinfo is None or not 0 <= (now - observed).total_seconds() <= 180:
        raise ValueError('Monitor evidence is stale or future-dated')
    if (cpu_observed.tzinfo is None or not observed <= cpu_observed
            or not 0 <= (now - cpu_observed).total_seconds() <= 180):
        raise ValueError('CPU host observation is stale or future-dated')
    for key in ('cpu_percent', 'ram_used_percent', 'disk_free_percent', 'uptime_seconds'):
        metric = value.get(key)
        if (isinstance(metric, bool) or not isinstance(metric, (int, float))
                or not math.isfinite(metric) or metric < 0
                or (key != 'uptime_seconds' and metric > 100)):
            raise ValueError('Missing or invalid host metric: ' + key)
    if (type(value.get('containers_running')) is not int or value['containers_running'] != 8
            or type(value.get('containers_unhealthy')) is not int or value['containers_unhealthy'] != 0):
        raise ValueError('Runtime containers are missing or unhealthy')
    if previous is not None and value['uptime_seconds'] <= previous['uptime_seconds']:
        raise ValueError('No successive host observation')
    return value


def snapshot_matches(payload, samples, *, started, now):
    try:
        created = dt.datetime.fromisoformat(payload['created_at'])
        if created.tzinfo is None or not started <= created <= now or (now - created).total_seconds() > 180:
            return False
        keys = ('cpu_percent', 'ram_used_percent', 'disk_free_percent', 'uptime_seconds')
        metrics = payload['metrics']
        return any(isinstance(sample.get('cpu_observed_at'), str)
                   and metrics.get('cpu_observed_at') == sample['cpu_observed_at']
                   and all(key in metrics and type(metrics[key]) in (int, float)
                           and metrics[key] == sample[key] for key in keys) for sample in samples)
    except (KeyError, TypeError, ValueError):
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', required=True)
    parser.add_argument('--release-dir', type=Path, required=True)
    parser.add_argument('--release-id', required=True)
    args = parser.parse_args()
    compose = ['docker', 'compose', '--env-file', os.environ['HOST_ENV_FILE'], '-p', args.project,
               '--project-directory', str(args.release_dir), '-f', str(args.release_dir / 'compose.yml')]
    def run(command):
        return subprocess.run(command, check=True, capture_output=True, text=True, timeout=20).stdout.strip()
    for service in ('admin', 'worker'):
        identifier = run(compose + ['ps', '-q', service])
        image = run(['docker', '--host', 'unix:///var/run/docker.sock', 'inspect', '--type', 'container',
                     '--format', '{{.Config.Image}}', identifier])
        if image != 'mcf-admin:' + args.release_id:
            raise ValueError('Monitor readback image does not match exact release: ' + service)
    code = ('import json; from pathlib import Path; from django.conf import settings; '
            'p=settings.MONITOR_EVIDENCE_FILE; '
            'assert p == "/run/vydno-monitor/evidence.json"; '
            'print(Path(p).read_text())')
    snapshot_code = ("import json; from common.models import MonitorSnapshot; "
                     "s=MonitorSnapshot.objects.order_by('-created_at').first(); "
                     "print(json.dumps({'created_at':s.created_at.isoformat(),'metrics':s.metrics} if s else {}))")
    previous = None
    samples = []
    started = dt.datetime.now(dt.timezone.utc)
    deadline = time.monotonic() + 150
    while True:
        evidence = Path('/opt/my-cash-flow-bot/monitor/output/evidence.json')
        if not evidence.exists():
            if time.monotonic() >= deadline:
                raise ValueError('Cron did not publish host evidence')
            time.sleep(2)
            continue
        host = json.loads(evidence.read_bytes())
        mounted = [json.loads(run(compose + ['exec', '-T', service, 'python', 'manage.py', 'shell', '--verbosity', '0', '-c', code]))
                   for service in ('admin', 'worker')]
        if any(host != value for value in mounted):
            # Atomic publication can race the container read; retry the pair.
            if time.monotonic() >= deadline:
                raise ValueError('Application mount differs from host evidence')
            time.sleep(1)
            continue
        validate_sample(host, now=dt.datetime.now(dt.timezone.utc))
        samples.append(host)
        if previous is None:
            previous = host
        persisted = json.loads(run(compose + ['exec', '-T', 'admin', 'python', 'manage.py', 'shell',
                                             '--verbosity', '0', '-c', snapshot_code]))
        if (host['uptime_seconds'] > previous['uptime_seconds'] and
                snapshot_matches(persisted, samples, started=started, now=dt.datetime.now(dt.timezone.utc))):
            validate_sample(host, now=dt.datetime.now(dt.timezone.utc), previous=previous)
            print(json.dumps({'monitor_readback': 'passed', 'release_id': args.release_id,
                              'successive_samples': 2, 'observed_at': host['observed_at'],
                              'persisted_snapshot_at': persisted['created_at'], 'mounts': ['admin', 'worker'],
                              'restart_window': 'measured' if 'container_restarts' in host else 'warming-or-unknown',
                              'external_signal': 'fresh' if 'external_pwa_failures' in host else 'unknown'}))
            return
        if time.monotonic() >= deadline:
            raise ValueError('Missing successive host publication or post-activation beat/worker snapshot')
        time.sleep(2)


if __name__ == '__main__':
    main()
