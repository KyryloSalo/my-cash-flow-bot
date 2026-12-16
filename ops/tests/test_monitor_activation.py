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


class ActivationTests(unittest.TestCase):
    def test_host_publication_survives_partial_or_unavailable_docker(self):
        from unittest.mock import patch, Mock
        from ops import monitor_runtime as runtime
        rows = ''.join(f'{i:012x} {name}\n' for i, name in enumerate('db redis bot api admin worker beat'.split()))
        for replies, expected in [([Mock(stdout=rows), Mock(stdout='running healthy\n'*7)], 7),
                                  ([Mock(stdout='')], 0), ([OSError()], None),
                                  ([Mock(stdout=rows), OSError()], None)]:
            with self.subTest(expected=expected), patch.object(Path, 'read_text', return_value='vydno'), \
                    patch.object(runtime.subprocess, 'run', side_effect=replies), \
                    patch.object(runtime.monitor_host, 'main') as publish:
                runtime.main()
                publish.assert_called_once()
                self.assertEqual(publish.call_args.kwargs['extra_host'].get('containers_running'), expected)
                self.assertNotIn('--restart-state', publish.call_args.args[0])

    def test_runtime_mount_is_directory_readonly_and_explicit(self):
        text = (ROOT / 'compose.yml').read_text()
        self.assertIn('MONITOR_EVIDENCE_FILE: /run/vydno-monitor/evidence.json', text)
        self.assertIn('/var/lib/vydno-monitor/output:/run/vydno-monitor:ro', text)
        self.assertNotIn('docker.sock', text)

    def test_worker_runtime_has_same_readonly_evidence_mount(self):
        import yaml
        services = yaml.safe_load((ROOT / 'compose.yml').read_text())['services']
        for name in ('admin', 'worker'):
            with self.subTest(service=name):
                self.assertEqual(services[name]['environment'].get('MONITOR_EVIDENCE_FILE'), '/run/vydno-monitor/evidence.json')
                self.assertIn('/var/lib/vydno-monitor/output:/run/vydno-monitor:ro', services[name]['volumes'])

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
        sample = {'observed_at': now.isoformat(), 'cpu_percent': 1, 'ram_used_percent': 2,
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
        host = {'cpu_percent': 1, 'ram_used_percent': 2, 'disk_free_percent': 40, 'uptime_seconds': 123}
        payload = {'created_at': now.isoformat(), 'metrics': host}
        self.assertTrue(snapshot_matches(payload, [host], started=now - dt.timedelta(seconds=5), now=now))
        self.assertFalse(snapshot_matches(payload, [dict(host, uptime_seconds=124)], started=now - dt.timedelta(seconds=5), now=now))
        self.assertFalse(snapshot_matches(payload, [host], started=now + dt.timedelta(seconds=1), now=now))
        self.assertFalse(snapshot_matches({'created_at': now.isoformat(), 'metrics': {}}, [host], started=now, now=now))

    def test_readback_freshness_and_successive_publication(self):
        from ops.monitor_readback import validate_sample
        now = dt.datetime.now(dt.timezone.utc)
        sample = {'observed_at': now.isoformat(), 'cpu_percent': 1, 'ram_used_percent': 2,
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

    def test_activation_and_rollback_execute_in_sandbox(self):
        import shutil
        import subprocess
        if not shutil.which('bash'):
            self.skipTest('bash unavailable')
        with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
            base = Path(tmp).as_posix()
            source = (ROOT / 'ops/activate_monitor.sh').read_text()
            # Local-only fixture substitutes all privileged paths; never invokes real systemd.
            source = source.replace('/var/lib/', base + '/var/').replace('/etc/systemd/system/', base + '/units/')
            source = source.replace('[[ $EUID == 0 ]]', '[[ 1 == 1 ]]')
            fixture = Path(tmp)
            (fixture / 'units').mkdir()
            (fixture / 'release/ops/systemd').mkdir(parents=True)
            (fixture / 'backup').mkdir()
            names = ('vydno-monitor-host.service', 'vydno-monitor-host.timer')
            for name in names:
                (fixture / 'units' / name).write_text('previous ' + name)
                (fixture / 'release/ops/systemd' / name).write_text('candidate ' + name)
            script = '''set -Eeuo pipefail
systemctl() { printf '%s\\n' "$*" >> "$LOG"; }
systemd-analyze() { return 0; }
chmod() { :; }
install() {
  local args=() directory=false
  while (( $# )); do
    case "$1" in
      -o|-g|-m) shift 2 ;;
      -d) directory=true; shift ;;
      *) args+=("$1"); shift ;;
    esac
  done
  if $directory; then mkdir -p "${args[@]}"; else cp "${args[@]}"; fi
}
'''
            script += source
            script += '\nmonitor_prepare\nmonitor_activate\nmonitor_rollback\n'
            env = dict(os.environ, BACKUP_DIR=base + '/backup', CURRENT=base + '/release',
                       PROJECT_NAME='synthetic-test', LOG=base + '/commands.log')
            result = subprocess.run([shutil.which('bash'), '-c', script], text=True, capture_output=True, env=env, timeout=60)
            self.assertEqual(result.returncode, 0, result.stderr)
            for name in names:
                self.assertEqual((fixture / 'units' / name).read_text(), 'previous ' + name)
            log = (fixture / 'commands.log').read_text()
            self.assertIn('start vydno-monitor-host.service', log)
            self.assertIn('enable --now vydno-monitor-host.timer', log)
            self.assertIn('disable --now vydno-monitor-host.timer', log)
            self.assertFalse((fixture / 'var/vydno-monitor/project').exists())

    def test_protected_rollout_activates_before_readback_and_restores_on_error(self):
        text = (ROOT / 'deploy_v0_on_vps.sh').read_text()
        self.assertIn('ops/activate_monitor.sh', text)
        self.assertIn('monitor_readback.py', text)
        self.assertIn('monitor_rollback', text)


if __name__ == '__main__':
    unittest.main()
