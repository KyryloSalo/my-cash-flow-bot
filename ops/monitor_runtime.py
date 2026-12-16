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
    # Deploy-user-owned deployment writes this non-secret project identifier, not env files.
    project = Path('/opt/my-cash-flow-bot/monitor/project').read_text().strip()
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
        if len(identifier) != 12 or any(char not in '0123456789abcdef' for char in identifier):
            raise ValueError('Invalid container ID')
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


def sandbox_command(image, release, uid, gid):
    import re
    if not re.fullmatch(r'sha256:[0-9a-f]{64}', image) or uid == 0:
        raise ValueError('Immutable image and unprivileged identity required')
    command = ['docker', '--host', 'unix:///var/run/docker.sock', 'run', '--rm', '-i',
               '--pull=never', '--network=none', '--cap-drop=ALL',
               '--security-opt=no-new-privileges', '--read-only', '--user', f'{uid}:{gid}',
               '--pids-limit=32', '--memory=512m', '--cpus=0.25', '--workdir=/collector']
    for name in ('monitor_host.py', 'backup_receipt.py'):
        command += ['--mount', f'type=bind,src={release}/ops/{name},dst=/collector/{name},readonly']
    for name in ('stat', 'meminfo', 'uptime'):
        command += ['--mount', f'type=bind,src=/proc/{name},dst=/host-proc/{name},readonly']
    for name, target, readonly in (('input', 'input', True), ('state', 'state', False), ('output', 'output', False)):
        command += ['--mount', f'type=bind,src=/opt/my-cash-flow-bot/monitor/{name},dst=/{target}' + (',readonly' if readonly else '')]
    return command + ['--entrypoint', '/usr/bin/env', image, '-i', 'PATH=/usr/local/bin:/usr/bin:/bin',
                      '/usr/local/bin/python', '-B', '/collector/monitor_host.py',
                      '--snapshot-stdin', '--proc-root', '/host-proc', '--disk-path', '/nonexistent',
                      '--output', '/output/evidence.json', '--restart-state', '/state/restart-state.json',
                      '--external', '/input/external.json', '--journey', '/input/journey.json',
                      '--authenticated', '/input/isolated.json', '--backup', '/input/backup.json',
                      '--restore', '/input/restore.json']


def publish(metrics, containers):
    import json
    # Only the fixed host data filesystem's sanitized free-space ratio crosses the boundary.
    try:
        disk = os.statvfs('/opt/my-cash-flow-bot')
        if disk.f_blocks > 0 and 0 <= disk.f_bavail <= disk.f_blocks:
            metrics['disk_free_percent'] = 100 * disk.f_bavail / disk.f_blocks
    except OSError:
        pass
    counts = monitor_host.inspect_restarts(containers[1::2]) if containers else {}
    image = Path('/opt/my-cash-flow-bot/monitor/image').read_text().strip()
    command = sandbox_command(image, Path(__file__).resolve().parents[1], os.getuid(), os.getgid())
    import signal
    name = 'vydno-monitor-host-' + str(os.getpid())
    command[command.index('run') + 1:command.index('run') + 1] = ['--name', name]
    def interrupted(signum, frame):
        raise TimeoutError('Cron deadline')
    previous = signal.signal(signal.SIGTERM, interrupted)
    try:
        subprocess.run(command, input=json.dumps({'host': metrics, 'counts': counts}, allow_nan=False),
                       text=True, check=True, timeout=18,
                       env={'PATH': '/usr/bin:/bin', 'HOME': '/nonexistent'})
    finally:
        signal.signal(signal.SIGTERM, previous)
        # A timed-out Docker CLI does not stop the daemon-side container.
        subprocess.run(['docker', '--host', 'unix:///var/run/docker.sock', 'rm', '-f', name],
                       check=False, capture_output=True, timeout=3,
                       env={'PATH': '/usr/bin:/bin', 'HOME': '/nonexistent'})


if __name__ == '__main__':
    main()
