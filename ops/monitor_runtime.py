"""Host-only fixed-project entrypoint. Never imported by the application."""
import os
from pathlib import Path
import subprocess
import sys

try:
    from ops import monitor_host
except ModuleNotFoundError:
    import monitor_host


def container_status(text):
    rows = [line.split() for line in text.splitlines()]
    if not rows or len(rows) > 32 or any(len(row) != 2 or row[0] not in
            {'created', 'running', 'paused', 'restarting', 'removing', 'exited', 'dead'}
            or row[1] not in {'healthy', 'unhealthy', 'starting', 'none'} for row in rows):
        return {}
    return {'containers_running': sum(row[0] == 'running' for row in rows),
            'containers_unhealthy': sum(row[1] == 'unhealthy' for row in rows)}


def main():
    # Root-owned deployment writes this non-secret project identifier, not env files.
    project = Path('/var/lib/vydno-monitor/project').read_text().strip()
    if not monitor_host.backup_receipt.SAFE_NAME_RE.fullmatch(project):
        raise ValueError('Unsafe project identifier')
    try:
        metrics, containers = inventory(project)
    except (OSError, ValueError, subprocess.SubprocessError):
        metrics, containers = {}, []
    publish(metrics, containers)


def inventory(project):
    result = subprocess.run(
        ['docker', '--host', 'unix:///var/run/docker.sock', 'ps', '-a',
         '--filter', 'label=com.docker.compose.project=' + project,
         '--format', '{{.ID}} {{.Label "com.docker.compose.service"}}'],
        check=True, capture_output=True, text=True, timeout=5,
        env={'PATH': '/usr/bin:/bin', 'HOME': '/nonexistent'})
    services = {'db', 'redis', 'bot', 'api', 'admin', 'worker', 'beat', 'nginx'}
    containers = []
    seen = set()
    for line in result.stdout.splitlines():
        identifier, service = line.split()
        if service in services:
            if service in seen:
                raise ValueError('Duplicate runtime service')
            seen.add(service)
            containers += ['--container', identifier]
    if not seen:
        return {'containers_running': 0, 'containers_unhealthy': 0}, []
    status = subprocess.run(
        ['docker', '--host', 'unix:///var/run/docker.sock', 'inspect', '--type', 'container',
         '--format', '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}',
         *containers[1::2]], check=True, capture_output=True, text=True, timeout=5,
        env={'PATH': '/usr/bin:/bin', 'HOME': '/nonexistent'})
    metrics = container_status(status.stdout)
    if len(status.stdout.splitlines()) != len(seen) or not metrics:
        raise ValueError('Incomplete container health')
    return metrics, containers if seen == services else []


def publish(metrics, containers):
    restarts = ['--restart-state', '/var/lib/vydno-monitor/restart-state.json', *containers] if containers else []
    monitor_host.main([
        '--output', '/var/lib/vydno-monitor/output/evidence.json',
        '--disk-path', '/opt/my-cash-flow-bot',
        '--external', '/var/lib/vydno-monitor-input/external.json',
        '--journey', '/var/lib/vydno-monitor-input/journey.json',
        '--authenticated', '/var/lib/vydno-monitor-input/isolated.json',
        '--backup', '/var/lib/vydno-monitor-input/backup.json',
        '--restore', '/var/lib/vydno-monitor-input/restore.json',
        *restarts], extra_host=metrics)


if __name__ == '__main__':
    main()
