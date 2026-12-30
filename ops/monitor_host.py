"""Operator-side Linux evidence collector. No credentials, application imports or probes."""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import hmac
import json
import math
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

try:
    from ops import backup_receipt
except ModuleNotFoundError:  # direct invocation: python /opt/vydno/ops/monitor_host.py
    import backup_receipt


def sibling(path, filename):
    if not isinstance(filename, str) or not backup_receipt.SAFE_NAME_RE.fullmatch(filename):
        raise ValueError('Unsafe evidence filename')
    child = Path(path).resolve().parent / filename
    if child.is_symlink() or not child.is_file():
        raise ValueError('Missing or linked evidence')
    return child


def verified_backup(path, *, now):
    data = read_json(path)
    sibling(path, data.get('backup_filename'))
    backup_receipt.verify(Path(path), now=now)
    return data


def receipt_ages(*, now, backup=None, restore=None):
    result = {}
    if backup is not None:
        try:
            data = verified_backup(backup, now=now)
            age = (now - timestamp(data['verified_at'])).total_seconds()
            if age >= 0:
                result['backup_age_seconds'] = age
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            pass
    if restore is not None:
        try:
            data = read_json(restore)
            if data.get('version') != 1:
                raise ValueError('Unsupported restore receipt')
            verified_at = timestamp(data['verified_at'])
            age = (now - verified_at).total_seconds()
            backup_path = sibling(restore, data['backup_receipt_filename'])
            backup_data = read_json(backup_path)
            backup_at = timestamp(backup_data['verified_at'])
            if age < 0 or backup_at > verified_at:
                raise ValueError('Invalid restore chronology')
            # Recheck historical encrypted bytes/off-host attestation, not a claim
            # that a month-old backup satisfies today's deployment freshness gate.
            verified_backup(backup_path, now=backup_at)
            proof_path = sibling(restore, data['restore_proof_filename'])
            digest = data.get('restore_proof_sha256')
            if (not isinstance(digest, str) or not backup_receipt.SHA256_RE.fullmatch(digest)
                    or not hmac.compare_digest(hashlib.sha256(proof_path.read_bytes()).hexdigest(), digest)):
                raise ValueError('Restore proof checksum mismatch')
            proof = read_json(proof_path)
            if (proof.get('version') != 1 or proof.get('scope') != 'production-backup'
                    or proof.get('verified_at') != data['verified_at']
                    or proof.get('backup_sha256') != backup_data['server_backup_sha256']
                    or any(proof.get(key) is not True for key in
                           ('isolated_restore', 'restore_completed', 'invariants_verified'))):
                raise ValueError('Unverified production backup restore proof')
            result['restore_age_seconds'] = age
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            pass
    return result


def collect_host(*, proc_root=Path('/proc'), disk_path=Path('/'), sleep=time.sleep):
    """CPU busy delta (excluding iowait); RAM uses Linux MemAvailable."""
    def cpu():
        fields = (Path(proc_root) / 'stat').read_text().splitlines()[0].split()
        if fields[0] != 'cpu' or len(fields) < 9:
            raise ValueError('Invalid aggregate CPU counters')
        values = list(map(int, fields[1:9]))  # guest counters already included in user/nice
        return sum(values), values[3] + values[4]

    result = {}
    try:
        total1, idle1 = cpu()
        sleep(1)
        total2, idle2 = cpu()
        delta, idle = total2 - total1, idle2 - idle1
        if delta > 0 and 0 <= idle <= delta:
            result['cpu_percent'] = 100 * (delta - idle) / delta
    except (OSError, ValueError, IndexError):
        pass
    try:
        memory = {}
        for line in (Path(proc_root) / 'meminfo').read_text().splitlines():
            fields = line.split()
            if fields[0] in ('MemTotal:', 'MemAvailable:') and fields[2] == 'kB':
                memory[fields[0]] = int(fields[1])
        total, available = memory['MemTotal:'], memory['MemAvailable:']
        if total > 0 and 0 <= available <= total:
            result['ram_used_percent'] = 100 * (total - available) / total
    except (OSError, ValueError, IndexError, KeyError):
        pass
    try:
        disk = shutil.disk_usage(disk_path)
        if disk.total > 0:
            result['disk_free_percent'] = 100 * disk.free / disk.total
    except OSError:
        pass
    try:
        uptime = float((Path(proc_root) / 'uptime').read_text().split()[0])
        if numeric(uptime):
            result['uptime_seconds'] = uptime
    except (OSError, ValueError, IndexError):
        pass
    return result


def inspect_restarts(containers, *, run=subprocess.run):
    """Operator-only Docker CLI, explicitly local; never request full inspect/logs."""
    if (not 1 <= len(containers) <= 32 or len(set(containers)) != len(containers)
            or any(not isinstance(name, str) or not backup_receipt.SAFE_NAME_RE.fullmatch(name)
                   for name in containers)):
        return {}
    try:
        completed = run(['docker', '--host', 'unix:///var/run/docker.sock', 'inspect',
                         '--type', 'container', '--format', '{{.Id}} {{.RestartCount}}', *containers],
                        check=True, capture_output=True, text=True, timeout=5)
        if len(completed.stdout) > 8192:
            return {}
        counts = {}
        lines = completed.stdout.splitlines()
        if len(lines) != len(containers):
            return {}
        for line in lines:
            identifier, count = line.split()
            if (len(identifier) != 64 or any(char not in '0123456789abcdef' for char in identifier)
                    or not count.isascii() or not count.isdecimal() or identifier in counts):
                return {}
            counts[identifier] = int(count)
        return counts
    except (OSError, ValueError, subprocess.SubprocessError):
        return {}


def restart_sample(counts, state, *, now):
    """Conservative 300–390 second counter window; unknown during warmup/gaps.

    Container replacement or decreasing counters invalidates the baseline rather
    than manufacturing a healthy zero. Only numeric counters enter the state.
    """
    current = {'at': now.isoformat(), 'counts': counts}
    if (not counts or len(counts) > 100 or any(
            not isinstance(key, str) or len(key) != 64
            or any(char not in '0123456789abcdef' for char in key)
            or not numeric(value, integer=True) for key, value in counts.items())):
        return {}, {'samples': []}
    samples = []
    try:
        previous = state['samples']
        if not isinstance(previous, list) or not 1 <= len(previous) <= 400:
            raise ValueError('Missing restart baseline')
        last_at, last_counts = None, None
        for sample in previous:
            at = timestamp(sample['at'])
            if (last_at is not None and (not 0 < (at - last_at).total_seconds() <= 90
                    or any(sample['counts'].get(key, -1) < value for key, value in last_counts.items()))):
                raise ValueError('Non-continuous restart history')
            if (set(sample['counts']) != set(counts) or at > now
                    or any(not numeric(value, integer=True) or value > counts[key]
                           for key, value in sample['counts'].items())):
                raise ValueError('Restart identity or counter changed')
            last_at, last_counts = at, sample['counts']
        gap = (now - timestamp(previous[-1]['at'])).total_seconds()
        if not 0 < gap <= 90:
            raise ValueError('Restart observation gap')
        samples = previous
    except (ValueError, TypeError, KeyError, AttributeError):
        pass
    samples = samples + [current]
    cutoff = now - dt.timedelta(seconds=300)
    # Retain one boundary sample and all later observations.
    while len(samples) > 1 and timestamp(samples[1]['at']) <= cutoff:
        samples.pop(0)
    window = (now - timestamp(samples[0]['at'])).total_seconds()
    metric = {}
    if 300 <= window <= 390:
        metric = {'container_restarts': sum(value - samples[0]['counts'][key] for key, value in counts.items()),
                  'container_restart_window_seconds': window}
    return metric, {'samples': samples}


def read_json(path):
    with Path(path).open('rb') as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError('Receipt exceeds limit')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('Receipt must be an object')
    return value


def timestamp(value):
    parsed = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('Timezone required')
    return parsed.astimezone(dt.timezone.utc)


def numeric(value, *, percent=False, integer=False):
    try:
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and value >= 0
                and (not percent or value <= 100)
                and (not integer or isinstance(value, int)))
    except OverflowError:
        return False


def aggregate(host, *, now, external=None, journey=None, authenticated=None):
    """Keep the oldest incorporated observation as the global freshness watermark.

    Consumers without per-metric timestamp support cannot accidentally freshen an
    independent observation when the host exporter reruns. Stale inputs disappear.
    """
    result = {key: value for key, value in host.items()
              if key in ('cpu_percent', 'ram_used_percent', 'disk_free_percent')
              and numeric(value, percent=True)}
    if 'cpu_percent' in result:
        result['cpu_observed_at'] = now.isoformat()
    if numeric(host.get('uptime_seconds')):
        result['uptime_seconds'] = host['uptime_seconds']
    for key in ('containers_running', 'containers_unhealthy'):
        if numeric(host.get(key), integer=True):
            result[key] = host[key]
    observations = [now]
    for path, source, key in (
        (external, 'independent-http-monitor', 'external_pwa_failures'),
        (journey, 'independent-public-startup', 'public_startup_failures'),
        (authenticated, 'independent-isolated-pwa', 'isolated_auth_failures'),
    ):
        if path is None:
            continue
        try:
            receipt = read_json(path)
            observed = timestamp(receipt['observed_at'])
            age = (now - observed).total_seconds()
            if (receipt.get('source') == source and 0 <= age <= 180
                    and numeric(receipt.get(key), integer=True)):
                result[key] = receipt[key]
                observations.append(observed)
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            pass
    result['observed_at'] = min(observations).isoformat()
    return result


def atomic_json(path, value, *, mode=0o644):
    """Replace within the destination filesystem; never truncate a reader's file."""
    payload = json.dumps(value, allow_nan=False, separators=(',', ':')).encode('utf-8')
    if len(payload) > 65536:
        raise ValueError('Evidence exceeds limit')
    destination = Path(path)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=destination.parent, prefix='.' + destination.name + '.',
                                         suffix='.new', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(mode)
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main(argv=None, *, extra_host=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='Same file as application MONITOR_EVIDENCE_FILE')
    parser.add_argument('--proc-root', type=Path, default=Path('/proc'))
    parser.add_argument('--disk-path', type=Path, default=Path('/'))
    parser.add_argument('--external', type=Path)
    parser.add_argument('--journey', type=Path)
    parser.add_argument('--authenticated', type=Path)
    parser.add_argument('--backup', type=Path)
    parser.add_argument('--restore', type=Path)
    parser.add_argument('--container', action='append', default=[], help='Explicit local container name/ID; repeat per monitored container')
    parser.add_argument('--snapshot-stdin', action='store_true', help='Isolated mode: bounded sanitized host snapshot, never Docker')
    parser.add_argument('--restart-state', type=Path, help='Private host-only counter history; required with --container')
    args = parser.parse_args(argv)
    if args.snapshot_stdin and (args.container or not args.restart_state):
        parser.error('Isolated mode requires state and forbids Docker container arguments')
    if not args.snapshot_stdin and bool(args.container) != bool(args.restart_state):
        parser.error('--container and --restart-state must be configured together')
    inputs = [path for path in (args.external, args.journey, args.authenticated, args.backup, args.restore, args.restart_state) if path is not None]
    if any(args.output.resolve() == path.resolve() for path in inputs):
        parser.error('Output must not overwrite an input receipt')
    host = collect_host(proc_root=args.proc_root, disk_path=args.disk_path)
    host.update(extra_host or {})
    snapshot = {}
    if args.snapshot_stdin:
        import sys
        raw = sys.stdin.read(65537)
        if len(raw) > 65536:
            parser.error('Snapshot exceeds limit')
        snapshot = json.loads(raw)
        supplied = snapshot.get('host', {})
        # CPU, RAM and uptime must come from the individual host proc mounts.
        for key in ('disk_free_percent', 'containers_running', 'containers_unhealthy'):
            value = supplied.get(key)
            if numeric(value, percent=key == 'disk_free_percent', integer=key != 'disk_free_percent'):
                host[key] = value
    now = dt.datetime.now(dt.timezone.utc)
    result = aggregate(host, now=now, external=args.external, journey=args.journey, authenticated=args.authenticated)
    result.update(receipt_ages(now=now, backup=args.backup, restore=args.restore))
    if args.container or args.snapshot_stdin:
        try:
            state = read_json(args.restart_state)
        except (OSError, ValueError):
            state = None
        restarts, state = restart_sample(snapshot.get('counts', {}) if args.snapshot_stdin else inspect_restarts(args.container), state, now=now)
        try:
            atomic_json(args.restart_state, state, mode=0o600)
            result.update(restarts)
        except (OSError, ValueError):
            pass  # No durable baseline => no healthy restart claim.
    try:
        atomic_json(args.output, result)
    except (OSError, ValueError):
        parser.exit(1, 'Could not publish monitor evidence; previous file retained.\n')


if __name__ == '__main__':
    import sys
    if '--snapshot-stdin' in sys.argv and os.name == 'posix':
        import signal
        signal.alarm(15)  # Bound daemon-side lifetime even if cron kills its Docker CLI.
    main()
