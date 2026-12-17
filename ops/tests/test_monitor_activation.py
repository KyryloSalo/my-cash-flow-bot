"""Protected activation wiring and host/readback behavior; no remote operations."""
import datetime as dt
import json
import os
from pathlib import Path
import tempfile
import unittest

import sys
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from ops import monitor_host

# File-backed cron seam; actual container isolation is tested separately below.
SHELL_DOCKER = r'''
RELEASE_ID=synthetic
docker() {
    if [[ $3 == image ]]; then printf 'sha256:%064d\n' 0; else return 0; fi
}
'''


class ActivationTests(unittest.TestCase):
    def test_host_wrapper_sanitizes_disk_and_cleans_timed_out_sandbox(self):
        from unittest.mock import patch, Mock
        import subprocess
        from ops import monitor_runtime as runtime
        image = 'sha256:' + 'a'*64
        disk = Mock(f_blocks=100, f_bfree=90, f_bavail=37)
        with patch.object(Path, 'read_text', return_value=image), \
                patch.object(runtime.os, 'statvfs', create=True, return_value=disk) as statvfs, \
                patch.object(runtime.os, 'getuid', create=True, return_value=1000), \
                patch.object(runtime.os, 'getgid', create=True, return_value=1000), \
                patch.object(runtime.subprocess, 'run', side_effect=[subprocess.TimeoutExpired('docker', 18), Mock(returncode=0)]) as run:
            with self.assertRaises(subprocess.TimeoutExpired):
                runtime.publish({'containers_running': 8}, [])
            statvfs.assert_called_once_with('/opt/my-cash-flow-bot')
            payload = json.loads(run.call_args_list[0].kwargs['input'])
            self.assertEqual(payload, {'host': {'containers_running': 8, 'disk_free_percent': 37}, 'counts': {}})
            self.assertEqual(run.call_args_list[1].args[0][-3:-1], ['rm', '-f'])
            self.assertEqual(run.call_args_list[1].args[0][-1], run.call_args_list[0].args[0][5])

    @unittest.skipUnless(os.environ.get('MONITOR_DOCKER_ACCEPTANCE') == '1', 'Explicit local Docker isolation acceptance')
    def test_real_docker_isolation_and_publication(self):
        import subprocess
        from ops import monitor_runtime as runtime
        image = subprocess.check_output(['docker', 'image', 'inspect', 'mcf-admin:local', '--format', '{{.Id}}'], text=True).strip()
        with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
            root = Path(tmp)
            for name in ('input', 'state', 'output'):
                (root / name).mkdir()
            from ops.tests.test_backup_receipt import BackupReceiptTests
            receipt_path, backup, _, receipt = BackupReceiptTests()._fixture(root / 'input')
            receipt['verified_at'] = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)).isoformat()
            receipt_path.rename(root / 'input/backup.json')
            (root / 'input/backup.json').write_text(json.dumps(receipt))
            command = runtime.sandbox_command(image, ROOT, 1000, 1000)
            command[1:3] = []  # local engine transport (Windows Docker Desktop)
            command = [part.replace('/opt/my-cash-flow-bot/monitor', root.as_posix()) for part in command]
            payload = json.dumps({'host': {'disk_free_percent': 43, 'containers_running': 8, 'containers_unhealthy': 0}, 'counts': {}})
            result = subprocess.run(command, input=payload, text=True, capture_output=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            evidence = json.loads((root / 'output/evidence.json').read_text())
            for name in ('cpu_percent', 'ram_used_percent', 'uptime_seconds'):
                self.assertGreaterEqual(evidence[name], 0)
            self.assertEqual(evidence['disk_free_percent'], 43)
            self.assertEqual(evidence['containers_running'], 8)
            self.assertGreaterEqual(evidence['backup_age_seconds'], 300)
            # Same existing verifier inside isolation must reject changed ciphertext.
            backup.write_bytes(b'changed synthetic ciphertext')
            result = subprocess.run(command, input=payload, text=True, capture_output=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            newer = json.loads((root / 'output/evidence.json').read_text())
            self.assertNotIn('backup_age_seconds', newer)
            self.assertGreater(newer['uptime_seconds'], evidence['uptime_seconds'])
            self.assertGreater(newer['observed_at'], evidence['observed_at'])
            prefix = command[:command.index('/collector/monitor_host.py')]
            probe = r'''import os,socket,pathlib,json
status=pathlib.Path('/proc/self/status').read_text()
assert 'CapEff:\t0000000000000000' in status
assert 'NoNewPrivs:\t1' in status
assert os.getuid()==1000
assert not pathlib.Path('/var/run/docker.sock').exists()
assert not pathlib.Path('/opt/my-cash-flow-bot/.env').exists()
assert set(os.environ) <= {'PATH','LC_CTYPE'}
for path in ('/denied','/collector/monitor_host.py','/input/denied','/host-proc/stat'):
    try:
        with open(path,'ab'): pass
    except OSError: pass
    else: raise AssertionError('writable: '+path)
s=socket.socket(); s.settimeout(1)
try: s.connect(('1.1.1.1',443))
except OSError: pass
else: raise AssertionError('network reachable')
print('uid1000 caps0 no-new-privileges readonly-root readonly-code readonly-input readonly-proc no-socket no-secrets no-egress')'''
            result = subprocess.run(prefix + ['-c', probe], text=True, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('no-egress', result.stdout)
            print(result.stdout.strip())

    def test_isolated_snapshot_rejects_unallowlisted_host_data(self):
        from unittest.mock import patch
        import io
        with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
            output = Path(tmp) / 'evidence.json'
            state = Path(tmp) / 'state.json'
            snapshot = {'host': {'disk_free_percent': 42, 'cpu_percent': 99, 'secret': 'denied'}, 'counts': {}}
            with patch('sys.stdin', io.StringIO(json.dumps(snapshot))), patch.object(monitor_host, 'collect_host', return_value={'cpu_percent': 5}), patch.object(monitor_host, 'inspect_restarts', side_effect=AssertionError('Docker inside sandbox')):
                monitor_host.main(['--snapshot-stdin', '--restart-state', str(state), '--output', str(output)])
            result = json.loads(output.read_text())
            self.assertEqual(result['cpu_percent'], 5)
            self.assertEqual(result['disk_free_percent'], 42)
            self.assertNotIn('secret', result)
            self.assertEqual(json.loads(state.read_text()), {'samples': []})

    def test_sandbox_command_has_only_narrow_mounts_and_no_socket(self):
        from ops import monitor_runtime as runtime
        command = runtime.sandbox_command('sha256:' + 'a'*64, Path('/release'), 1000, 1000)
        for flag in ('--read-only', '--network=none', '--cap-drop=ALL', '--security-opt=no-new-privileges', '--pull=never'):
            self.assertIn(flag, command)
        self.assertIn('1000:1000', command)
        mounts = [command[i+1] for i, arg in enumerate(command) if arg == '--mount']
        self.assertEqual(len(mounts), 8)
        self.assertFalse(any('docker.sock' in mount or 'src=/,' in mount or 'src=/proc,' in mount for mount in mounts))
        self.assertTrue(all('readonly' in mount for mount in mounts if 'dst=/state' not in mount and 'dst=/output' not in mount))
        self.assertNotIn('--env-file', command)

    def test_host_publication_survives_partial_or_unavailable_docker(self):
        from unittest.mock import patch, Mock
        from ops import monitor_runtime as runtime
        rows = ''.join(f'{i:012x} {name}\n' for i, name in enumerate('db redis bot api admin worker beat'.split()))
        for replies, expected in [([Mock(stdout=rows), Mock(stdout='running healthy\n'*7)], 7),
                                  ([Mock(stdout='')], 0), ([OSError()], None),
                                  ([Mock(stdout=rows), OSError()], None)]:
            with self.subTest(expected=expected), patch.object(Path, 'read_text', return_value='vydno'), \
                    patch.object(runtime.subprocess, 'run', side_effect=replies), \
                    patch.object(runtime, 'publish') as publish:
                runtime.main()
                publish.assert_called_once()
                self.assertEqual(publish.call_args.args[0].get('containers_running'), expected)
                self.assertEqual(publish.call_args.args[1], [])

    def test_runtime_mount_is_directory_readonly_and_explicit(self):
        text = (ROOT / 'compose.yml').read_text()
        self.assertIn('MONITOR_EVIDENCE_FILE: /run/vydno-monitor/evidence.json', text)
        self.assertIn('/opt/my-cash-flow-bot/monitor/output:/run/vydno-monitor:ro', text)
        self.assertNotIn('docker.sock', text)

    def test_worker_runtime_has_same_readonly_evidence_mount(self):
        import yaml
        services = yaml.safe_load((ROOT / 'compose.yml').read_text())['services']
        for name in ('admin', 'worker'):
            with self.subTest(service=name):
                self.assertEqual(services[name]['environment'].get('MONITOR_EVIDENCE_FILE'), '/run/vydno-monitor/evidence.json')
                self.assertIn('/opt/my-cash-flow-bot/monitor/output:/run/vydno-monitor:ro', services[name]['volumes'])

    def test_archive_requires_activation_scripts_and_units(self):
        from ops.release_artifact import REQUIRED
        expected = {'ops/activate_monitor.sh', 'ops/monitor_runtime.py', 'ops/monitor_host.py',
                    'ops/monitor_readback.py', 'ops/systemd/vydno-monitor-host.service',
                    'ops/systemd/vydno-monitor-host.timer'}
        self.assertTrue(expected <= REQUIRED)

    def test_uptime_is_host_seconds_and_survives_aggregate(self):
        with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
            proc = Path(tmp)
            (proc / 'uptime').write_text('12345.25 600.0\n')
            host = monitor_host.collect_host(proc_root=proc, disk_path=proc, sleep=lambda _: None)
            self.assertEqual(host.get('uptime_seconds'), 12345.25)
            self.assertEqual(monitor_host.aggregate(host, now=dt.datetime.now(dt.timezone.utc)).get('uptime_seconds'), 12345.25)

    def test_container_status_is_numeric_only_and_missing_is_unknown(self):
        from ops.monitor_runtime import container_status
        self.assertEqual(container_status('running healthy\nrunning none\n'), {'containers_running': 2, 'containers_unhealthy': 0})
        self.assertEqual(container_status('running unhealthy\nexited none\n'), {'containers_running': 1, 'containers_unhealthy': 1})
        self.assertEqual(container_status('garbage'), {})

    def test_readback_rejects_missing_or_unhealthy_runtime_containers(self):
        from ops.monitor_readback import validate_sample
        now = dt.datetime.now(dt.timezone.utc)
        sample = {'observed_at': now.isoformat(), 'cpu_observed_at': now.isoformat(),
                  'cpu_percent': 1, 'ram_used_percent': 2,
                  'disk_free_percent': 40, 'uptime_seconds': 123, 'containers_running': 7,
                  'containers_unhealthy': 0}
        with self.assertRaises(ValueError):
            validate_sample(sample, now=now)
        sample.update(containers_running=8, containers_unhealthy=1)
        with self.assertRaises(ValueError):
            validate_sample(sample, now=now)

    def test_release_checks_independent_public_signals_and_retains_receipts(self):
        text = (ROOT / '.github/workflows/production.yml').read_text()
        self.assertIn('python ops/monitor_external.py', text)
        self.assertIn('deployment-evidence/monitor-external.json', text)
        self.assertIn('deployment-evidence/monitor-startup.json', text)
        self.assertIn("external_pwa_failures", text)

    def test_persisted_snapshot_must_be_post_activation_and_match_a_fresh_host_sample(self):
        from ops.monitor_readback import snapshot_matches
        now = dt.datetime.now(dt.timezone.utc)
        host = {'cpu_percent': 1, 'cpu_observed_at': now.isoformat(),
                'ram_used_percent': 2, 'disk_free_percent': 40, 'uptime_seconds': 123}
        payload = {'created_at': now.isoformat(), 'metrics': host}
        self.assertTrue(snapshot_matches(payload, [host], started=now - dt.timedelta(seconds=5), now=now))
        self.assertFalse(snapshot_matches(payload, [dict(host, uptime_seconds=124)], started=now - dt.timedelta(seconds=5), now=now))
        self.assertFalse(snapshot_matches(payload, [host], started=now + dt.timedelta(seconds=1), now=now))
        self.assertFalse(snapshot_matches({'created_at': now.isoformat(), 'metrics': {}}, [host], started=now, now=now))

    def test_readback_requires_fresh_host_cpu_time_and_snapshot_identity(self):
        from ops.monitor_readback import validate_sample, snapshot_matches
        now = dt.datetime.now(dt.timezone.utc)
        sample = {'observed_at': (now - dt.timedelta(minutes=2)).isoformat(),
                  'cpu_observed_at': now.isoformat(), 'cpu_percent': 99.5,
                  'ram_used_percent': 20, 'disk_free_percent': 40, 'uptime_seconds': 123,
                  'containers_running': 8, 'containers_unhealthy': 0}
        self.assertEqual(validate_sample(sample, now=now), sample)
        with self.assertRaises(ValueError):
            validate_sample({key: value for key, value in sample.items() if key != 'cpu_observed_at'}, now=now)
        with self.assertRaises(ValueError):
            validate_sample(dict(sample, cpu_observed_at=(now - dt.timedelta(minutes=4)).isoformat()), now=now)
        with self.assertRaises(ValueError):
            validate_sample(dict(sample, cpu_observed_at=(now + dt.timedelta(seconds=2)).isoformat()), now=now)
        payload = {'created_at': now.isoformat(), 'metrics': {key: sample[key] for key in
                   ('cpu_percent', 'cpu_observed_at', 'ram_used_percent', 'disk_free_percent', 'uptime_seconds')}}
        self.assertTrue(snapshot_matches(payload, [sample], started=now - dt.timedelta(seconds=1), now=now))
        self.assertFalse(snapshot_matches(dict(payload, metrics=dict(payload['metrics'],
            cpu_observed_at=(now - dt.timedelta(minutes=1)).isoformat())), [sample],
            started=now - dt.timedelta(seconds=1), now=now))

    def test_readback_freshness_and_successive_publication(self):
        from ops.monitor_readback import validate_sample
        now = dt.datetime.now(dt.timezone.utc)
        sample = {'observed_at': now.isoformat(), 'cpu_observed_at': now.isoformat(),
                  'cpu_percent': 1, 'ram_used_percent': 2,
                  'disk_free_percent': 40, 'uptime_seconds': 123, 'containers_running': 8,
                  'containers_unhealthy': 0}
        self.assertEqual(validate_sample(sample, now=now), sample)
        with self.assertRaises(ValueError):
            validate_sample(sample, now=now, previous=sample)
        newer = dict(sample, uptime_seconds=124)
        self.assertEqual(validate_sample(newer, now=now, previous=sample), newer)
        for age in (181, -1):
            with self.subTest(age=age), self.assertRaises(ValueError):
                validate_sample(dict(sample, observed_at=(now - dt.timedelta(seconds=age)).isoformat()), now=now)
        for value in (True, float('nan'), float('inf'), -1):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_sample(dict(sample, uptime_seconds=value), now=now)

    def test_unit_is_host_only_sandboxed_and_has_no_application_environment(self):
        unit = (ROOT / 'ops/systemd/vydno-monitor-host.service').read_text()
        for setting in ('PrivateNetwork=true', 'NoNewPrivileges=true', 'ProtectSystem=strict',
                        'CapabilityBoundingSet=', 'User=root', 'monitor_runtime.py',
                        'InaccessiblePaths=-/opt/my-cash-flow-bot/.env'):
            self.assertIn(setting, unit)
        self.assertNotIn('EnvironmentFile=', unit)

    def test_cron_preflight_precedes_rollback_trap_and_stop(self):
        text = (ROOT / 'deploy_v0_on_vps.sh').read_text()
        self.assertLess(text.index('monitor_prepare\n'), text.index('trap rollback_stop ERR'))
        self.assertIn('crontab', (ROOT / 'ops/activate_monitor.sh').read_text())
        self.assertNotIn('systemctl', (ROOT / 'ops/activate_monitor.sh').read_text())
        helper = (ROOT / 'ops/activate_monitor.sh').read_text().split('monitor_activate()')[0]
        self.assertIn('crontab - < "$MONITOR_BACKUP/before"', helper)

    @unittest.skipUnless(os.name == 'posix', 'Linux shell acceptance')
    def test_activation_and_guarded_rollback_preserve_other_cron_jobs(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'backup').mkdir()
            (root / 'current/ops').mkdir(parents=True)
            (root / 'current/ops/monitor_runtime.py').write_text('pass')
            script = 'set -Eeuo pipefail\n' + SHELL_DOCKER + (ROOT / 'ops/activate_monitor.sh').read_text() + r'''
crontab() {
    if [[ $1 == -l ]]; then cat "$ROOT/cron"; else [[ $1 == - ]] && cat > "$ROOT/cron"; fi
}
printf '%s\n' '5 * * * * unrelated-job' > "$ROOT/cron"
monitor_prepare
monitor_activate
grep -q unrelated-job "$ROOT/cron"
grep -q 'flock -n' "$ROOT/cron"
grep -q "$(command -v python3)" "$ROOT/cron"
printf '%s\n' '7 * * * * new-job' >> "$ROOT/cron"
monitor_rollback
grep -q unrelated-job "$ROOT/cron"
grep -q new-job "$ROOT/cron"
! grep -q 'vydno-monitor-host' "$ROOT/cron"
'''
            env = dict(os.environ, ROOT=tmp, BACKUP_DIR=tmp + '/backup',
                       CURRENT=tmp + '/current', PROJECT_NAME='synthetic')
            result = subprocess.run(['/bin/bash', '-c', script], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)

    @unittest.skipUnless(os.name == 'posix', 'Linux shell acceptance')
    def test_cron_failure_preflight_and_conflicting_rollback_are_guarded(self):
        import subprocess
        source = (ROOT / 'ops/activate_monitor.sh').read_text()
        cases = {
            'denied': r'''
crontab() { printf 'permission denied\n' >&2; return 1; }
if monitor_prepare; then exit 90; fi
[[ ! -e "$ROOT/monitor/project" ]]
''',
            'conflict': r'''
crontab() { if [[ $1 == -l ]]; then cat "$ROOT/cron"; else [[ $1 == - ]] && cat > "$ROOT/cron"; fi; }
printf '5 * * * * unrelated\n' > "$ROOT/cron"
monitor_prepare
monitor_activate
printf 'changed # vydno-monitor-host\n' >> "$ROOT/cron"
cp "$ROOT/cron" "$ROOT/expected"
if monitor_rollback; then exit 91; fi
cmp "$ROOT/expected" "$ROOT/cron"
''',
            'metadata-failure': r'''
crontab() { if [[ $1 == -l ]]; then cat "$ROOT/cron"; else [[ $1 == - ]] && cat > "$ROOT/cron"; fi; }
printf '5 * * * * unrelated\n' > "$ROOT/cron"
mkdir -p "$ROOT/monitor"
printf 'previous\n' > "$ROOT/monitor/project"
printf 'previous-image\n' > "$ROOT/monitor/image"
monitor_prepare
chmod() { [[ $2 != "$ROOT/monitor/image" ]] || return 1; command chmod "$@"; }
if monitor_activate; then exit 93; fi
monitor_rollback
[[ $(< "$ROOT/monitor/project") == previous ]]
[[ $(< "$ROOT/monitor/image") == previous-image ]]
! grep -q vydno-monitor-host "$ROOT/cron"
''',
            'lying-install': r'''
crontab() { if [[ $1 == -l ]]; then cat "$ROOT/cron"; else :; fi; }
printf '5 * * * * unrelated\n' > "$ROOT/cron"
monitor_prepare
if monitor_activate; then exit 92; fi
''',
        }
        for name, body in cases.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                Path(tmp, 'backup').mkdir()
                env = dict(os.environ, ROOT=tmp, BACKUP_DIR=tmp + '/backup',
                           CURRENT=tmp + '/current', PROJECT_NAME='synthetic')
                result = subprocess.run(['/bin/bash', '-c', 'set -Eeuo pipefail\n' + SHELL_DOCKER + source + body],
                                        env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_protected_rollout_activates_before_readback_and_restores_on_error(self):
        text = (ROOT / 'deploy_v0_on_vps.sh').read_text()
        self.assertIn('ops/activate_monitor.sh', text)
        self.assertIn('monitor_readback.py', text)
        self.assertIn('monitor_rollback', text)


if __name__ == '__main__':
    unittest.main()
