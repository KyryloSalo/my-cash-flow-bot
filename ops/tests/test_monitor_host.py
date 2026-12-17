import datetime as dt
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SCRATCH = Path.home() / 'AppData/Local/hermes/cache/scratch'
SCRATCH = SCRATCH if SCRATCH.is_dir() else None
SPEC = importlib.util.spec_from_file_location('monitor_host', ROOT / 'ops/monitor_host.py')


class HostMonitorTests(unittest.TestCase):
    def load(self):
        self.assertTrue(SPEC.origin and Path(SPEC.origin).exists(), 'operator host exporter is missing')
        module = importlib.util.module_from_spec(SPEC)
        with patch.object(sys, 'path', [str(ROOT), *sys.path]):
            SPEC.loader.exec_module(module)
        return module

    def test_linux_host_uses_cpu_delta_and_available_memory(self):
        monitor = self.load()
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            root = Path(directory)
            (root / 'stat').write_text('cpu 10 0 10 80 0 0 0 0 0 0\n')
            (root / 'meminfo').write_text('MemTotal: 1000 kB\nMemAvailable: 250 kB\n')
            def advance(_):
                (root / 'stat').write_text('cpu 30 0 30 140 0 0 0 0 0 0\n')
            metrics = monitor.collect_host(proc_root=root, disk_path=root, sleep=advance)
            self.assertEqual(metrics['cpu_percent'], 40)
            self.assertEqual(metrics['ram_used_percent'], 75)
            self.assertAlmostEqual(metrics['disk_free_percent'], shutil.disk_usage(root).free / shutil.disk_usage(root).total * 100, places=3)

    def test_merge_only_fresh_allowlisted_receipts_without_refreshing_their_time(self):
        monitor = self.load()
        now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            root = Path(directory)
            external = root / 'external.json'
            stamp = (now - dt.timedelta(seconds=120)).isoformat()
            external.write_text(json.dumps({'observed_at': stamp, 'source': 'independent-http-monitor', 'external_pwa_failures': 2, 'password': 'NEVER_EXPORT', 'cpu_percent': 99}))
            journey = root / 'journey.json'
            journey.write_text(json.dumps({'observed_at': (now - dt.timedelta(seconds=181)).isoformat(), 'source': 'independent-synthetic-journey', 'critical_journey_failures': 0}))
            result = monitor.aggregate({'cpu_percent': 20}, now=now, external=external, journey=journey)
            self.assertEqual(result['observed_at'], stamp)
            self.assertEqual(result['cpu_percent'], 20)
            self.assertEqual(result['external_pwa_failures'], 2)
            self.assertNotIn('critical_journey_failures', result)
            self.assertNotIn('NEVER_EXPORT', json.dumps(result))
            external.write_text(json.dumps({'observed_at': (now + dt.timedelta(seconds=1)).isoformat(), 'source': 'independent-http-monitor', 'external_pwa_failures': 0}))
            self.assertNotIn('external_pwa_failures', monitor.aggregate({}, now=now, external=external))

    def test_cpu_observation_time_is_not_aged_by_an_independent_receipt(self):
        monitor = self.load()
        now = dt.datetime(2026, 12, 17, 20, 45, 33, tzinfo=dt.timezone.utc)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            external = Path(directory) / 'external.json'
            older = now - dt.timedelta(seconds=120)
            external.write_text(json.dumps({'source': 'independent-http-monitor',
                'observed_at': older.isoformat(), 'external_pwa_failures': 0}))
            result = monitor.aggregate({'cpu_percent': 99.5}, now=now, external=external)
            self.assertEqual(result['observed_at'], older.isoformat())
            self.assertEqual(result['cpu_observed_at'], now.isoformat())
            self.assertNotIn('cpu_observed_at', monitor.aggregate({}, now=now, external=external))

    def test_public_legacy_and_isolated_journeys_are_not_interchangeable(self):
        monitor = self.load()
        now = dt.datetime.now(dt.timezone.utc)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            public = Path(directory)/'startup.json'
            auth = Path(directory)/'isolated.json'
            public.write_text(json.dumps(dict(source='independent-synthetic-journey',
                observed_at=now.isoformat(), critical_journey_failures=0)))
            self.assertNotIn('critical_journey_failures', monitor.aggregate({}, now=now, journey=public))
            public.write_text(json.dumps(dict(source='independent-public-startup',
                observed_at=now.isoformat(), public_startup_failures=0)))
            auth.write_text(json.dumps(dict(source='independent-isolated-pwa',
                observed_at=now.isoformat(), isolated_auth_failures=1)))
            result = monitor.aggregate({}, now=now, journey=public, authenticated=auth)
            self.assertEqual(result['public_startup_failures'], 0)
            self.assertEqual(result['isolated_auth_failures'], 1)
            self.assertNotIn('isolated_auth_failures', monitor.aggregate({}, now=now, authenticated=public))
            self.assertNotIn('isolated_auth_failures', monitor.aggregate({}, now=now+dt.timedelta(seconds=181), authenticated=auth))

    def backup_fixture(self, root, now):
        import hashlib
        backup = root / 'synthetic.dump.p7m'
        backup.write_bytes(b'local-synthetic-ciphertext')
        digest = hashlib.sha256(backup.read_bytes()).hexdigest()
        data = {'version': 1, 'backup_filename': backup.name, 'server_backup_sha256': digest,
                'off_host_sha256': digest, 'off_host_verified': True, 'off_host_copy_id': 'synthetic-test-copy',
                'verified_at': (now - dt.timedelta(seconds=60)).isoformat(), 'bytes': backup.stat().st_size}
        receipt = root / 'backup.json'
        receipt.write_text(json.dumps(data))
        return receipt, backup, data

    def test_backup_age_requires_existing_backup_receipt_verifier(self):
        monitor = self.load()
        now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            receipt, backup, data = self.backup_fixture(Path(directory), now)
            self.assertEqual(monitor.receipt_ages(backup=receipt, now=now)['backup_age_seconds'], 60)
            backup.write_bytes(b'tampered-ciphertext')
            self.assertNotIn('backup_age_seconds', monitor.receipt_ages(backup=receipt, now=now))
            backup.write_bytes(b'local-synthetic-ciphertext')
            data['verified_at'] = (now - dt.timedelta(hours=4)).isoformat()
            receipt.write_text(json.dumps(data))
            self.assertNotIn('backup_age_seconds', monitor.receipt_ages(backup=receipt, now=now))

    def test_restore_requires_hashed_production_backup_proof_and_retains_actual_age(self):
        import hashlib
        monitor = self.load()
        now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
        restored = now - dt.timedelta(days=31)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            root = Path(directory)
            backup_receipt, backup, data = self.backup_fixture(root, restored)
            proof = root / 'proof.json'
            evidence = {'version': 1, 'scope': 'production-backup', 'verified_at': restored.isoformat(),
                        'backup_sha256': data['server_backup_sha256'], 'isolated_restore': True,
                        'restore_completed': True, 'invariants_verified': True}
            proof.write_text(json.dumps(evidence))
            receipt = root / 'restore.json'
            restore = {'version': 1, 'verified_at': restored.isoformat(), 'backup_receipt_filename': backup_receipt.name,
                       'restore_proof_filename': proof.name, 'restore_proof_sha256': hashlib.sha256(proof.read_bytes()).hexdigest()}
            receipt.write_text(json.dumps(restore))
            result = monitor.receipt_ages(backup=backup_receipt, restore=receipt, now=now)
            self.assertNotIn('backup_age_seconds', result)
            self.assertEqual(result['restore_age_seconds'], 31 * 86400)
            evidence['scope'] = 'local synthetic PostgreSQL only'
            proof.write_text(json.dumps(evidence))
            restore['restore_proof_sha256'] = hashlib.sha256(proof.read_bytes()).hexdigest()
            receipt.write_text(json.dumps(restore))
            self.assertNotIn('restore_age_seconds', monitor.receipt_ages(restore=receipt, now=now))
            evidence['scope'] = 'production-backup'
            evidence['untrusted_extra'] = 'not published'
            proof.write_text(json.dumps(evidence))
            self.assertNotIn('restore_age_seconds', monitor.receipt_ages(restore=receipt, now=now))
            backup.write_bytes(b'changed encrypted backup')
            self.assertNotIn('restore_age_seconds', monitor.receipt_ages(restore=receipt, now=now))

    def test_restarts_need_continuous_five_minute_baseline_and_stable_container_identity(self):
        monitor = self.load()
        now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
        state = None
        for seconds in range(0, 301, 30):
            count = 3 if seconds < 270 else 4
            metric, state = monitor.restart_sample({'a' * 64: count}, state, now=now + dt.timedelta(seconds=seconds))
            if seconds < 300:
                self.assertEqual(metric, {})
        self.assertEqual(metric['container_restarts'], 1)
        self.assertEqual(metric['container_restart_window_seconds'], 300)
        metric, state = monitor.restart_sample({'b' * 64: 0}, state, now=now + dt.timedelta(seconds=330))
        self.assertEqual(metric, {})
        metric, _ = monitor.restart_sample({'b' * 64: 0}, state, now=now + dt.timedelta(seconds=600))
        self.assertEqual(metric, {})

    def test_atomic_output_preserves_previous_file_on_serialization_failure(self):
        monitor = self.load()
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            output = Path(directory) / 'evidence.json'
            monitor.atomic_json(output, {'observed_at': 'old'})
            with self.assertRaises(ValueError):
                monitor.atomic_json(output, {'cpu_percent': float('nan')})
            self.assertEqual(json.loads(output.read_text()), {'observed_at': 'old'})
            monitor.atomic_json(output, {'cpu_percent': 3})
            self.assertEqual(json.loads(output.read_text()), {'cpu_percent': 3})
            self.assertEqual(sorted(path.name for path in Path(directory).iterdir()), ['evidence.json'])

    def test_cli_publishes_allowlisted_contract_from_synthetic_inputs(self):
        self.load()
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            root = Path(directory)
            proc = root / 'proc'
            proc.mkdir()
            (proc / 'stat').write_text('cpu 10 0 10 80 0 0 0 0\n')
            (proc / 'meminfo').write_text('MemTotal: 1000 kB\nMemAvailable: 250 kB\n')
            external = root / 'external.json'
            external.write_text(json.dumps({'observed_at': dt.datetime.now(dt.timezone.utc).isoformat(),
                                            'source': 'independent-http-monitor', 'external_pwa_failures': 2,
                                            'raw_log': 'NEVER_EXPORT'}))
            output = root / 'evidence.json'
            completed = subprocess.run([sys.executable, str(ROOT / 'ops/monitor_host.py'),
                                        '--output', str(output), '--proc-root', str(proc),
                                        '--disk-path', str(root), '--external', str(external)],
                                       capture_output=True, text=True, timeout=10)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            evidence = json.loads(output.read_text())
            self.assertEqual(evidence['ram_used_percent'], 75)
            self.assertEqual(evidence['external_pwa_failures'], 2)
            self.assertNotIn('container_restarts', evidence)
            self.assertNotIn('cpu_percent', evidence)  # no CPU delta in static fixture
            self.assertNotIn('NEVER_EXPORT', output.read_text() + completed.stdout + completed.stderr)
            self.assertLess(output.stat().st_size, 65536)

    def test_docker_inspection_requests_only_ids_and_counts_and_omits_failures(self):
        from types import SimpleNamespace
        monitor = self.load()
        calls = []
        def runner(command, **kwargs):
            calls.append((command, kwargs))
            return SimpleNamespace(stdout='a' * 64 + ' 4\n', returncode=0)
        self.assertEqual(monitor.inspect_restarts(['vydno-web'], run=runner), {'a' * 64: 4})
        command, options = calls[0]
        self.assertEqual(command, ['docker', '--host', 'unix:///var/run/docker.sock', 'inspect', '--type', 'container', '--format', '{{.Id}} {{.RestartCount}}', 'vydno-web'])
        self.assertEqual(options['timeout'], 5)
        def failed(*args, **kwargs):
            raise subprocess.TimeoutExpired('docker', 5)
        self.assertEqual(monitor.inspect_restarts(['vydno-web'], run=failed), {})
        self.assertEqual(monitor.inspect_restarts(['--privileged'], run=runner), {})
        self.assertEqual(len(calls), 1)

    def test_cli_restart_state_is_private_and_only_aggregate_reaches_evidence(self):
        from unittest.mock import patch
        monitor = self.load()
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            root = Path(directory)
            (root / 'stat').write_text('cpu 10 0 10 80 0 0 0 0\n')
            (root / 'meminfo').write_text('MemTotal: 1000 kB\nMemAvailable: 250 kB\n')
            now = dt.datetime.now(dt.timezone.utc)
            state = root / 'state.json'
            state.write_text(json.dumps({'samples': [
                {'at': (now - dt.timedelta(seconds=seconds)).isoformat(), 'counts': {'a' * 64: 3}}
                for seconds in range(300, 0, -30)]}))
            output = root / 'evidence.json'
            with patch.object(monitor, 'inspect_restarts', return_value={'a' * 64: 4}):
                monitor.main(['--output', str(output), '--proc-root', str(root), '--disk-path', str(root),
                              '--container', 'vydno-web', '--restart-state', str(state)])
            evidence = json.loads(output.read_text())
            self.assertEqual(evidence['container_restarts'], 1)
            self.assertNotIn('a' * 64, output.read_text())
            self.assertEqual(json.loads(state.read_text())['samples'][-1]['counts'], {'a' * 64: 4})

    def test_invalid_inputs_fail_closed_without_losing_valid_host_measurements(self):
        monitor = self.load()
        now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
        with tempfile.TemporaryDirectory(dir=SCRATCH) as directory:
            root = Path(directory)
            path = root / 'external.json'
            for invalid in [[], {'source': 'wrong', 'external_pwa_failures': 0},
                            {'observed_at': now.isoformat(), 'source': 'independent-http-monitor', 'external_pwa_failures': True},
                            {'observed_at': now.isoformat(), 'source': 'independent-http-monitor', 'external_pwa_failures': -1},
                            {'observed_at': now.isoformat(), 'source': 'independent-http-monitor', 'external_pwa_failures': 10 ** 1000},
                            {'observed_at': now.isoformat(), 'source': 'independent-http-monitor', 'external_pwa_failures': float('nan')},
                            {'observed_at': now.replace(tzinfo=None).isoformat(), 'source': 'independent-http-monitor', 'external_pwa_failures': 0}]:
                with self.subTest(invalid=invalid):
                    path.write_text(json.dumps(invalid))
                    result = monitor.aggregate({'cpu_percent': 10}, now=now, external=path)
                    self.assertEqual(result['cpu_percent'], 10)
                    self.assertNotIn('external_pwa_failures', result)
            path.write_text(' ' * 65537)
            self.assertNotIn('external_pwa_failures', monitor.aggregate({}, now=now, external=path))
            (root / 'stat').write_text('invalid cpu')
            (root / 'meminfo').write_text('MemTotal: 100 kB\nMemAvailable: 999 kB\n')
            self.assertEqual(set(monitor.collect_host(proc_root=root, disk_path=root)), {'disk_free_percent'})

    def test_corrupt_restart_history_cannot_produce_healthy_zero(self):
        monitor = self.load()
        now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
        state = {'samples': [{'at': (now - dt.timedelta(seconds=seconds)).isoformat(), 'counts': {'a' * 64: 3}}
                             for seconds in range(300, 0, -30)]}
        state['samples'][3], state['samples'][4] = state['samples'][4], state['samples'][3]
        metric, _ = monitor.restart_sample({'a' * 64: 3}, state, now=now)
        self.assertEqual(metric, {})

    def test_exported_file_is_consumed_by_actual_evidence_checks_contract(self):
        import ast
        import math
        from types import SimpleNamespace
        monitor = self.load()
        now = dt.datetime.now(dt.timezone.utc)
        tree = ast.parse((ROOT / 'admin_service/common/monitor_collect.py').read_text(encoding='utf-8'))
        functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in ('check', 'evidence_checks')]
        namespace = {'math': math, 'timedelta': dt.timedelta,
                     'timezone': SimpleNamespace(now=lambda: now, is_aware=lambda value: value.tzinfo is not None),
                     'parse_datetime': lambda value: dt.datetime.fromisoformat(value.replace('Z', '+00:00'))}
        exec(compile(ast.Module(body=functions, type_ignores=[]), '<actual-evidence-contract>', 'exec'), namespace)
        exported = monitor.aggregate({'cpu_percent': 95, 'ram_used_percent': 30, 'disk_free_percent': 50}, now=now)
        checks, metrics, signals = namespace['evidence_checks'](exported)
        self.assertEqual(metrics['cpu_percent'], 95)
        self.assertEqual(next(item for item in checks if item['label'] == 'CPU сервера')['status'], 'Попередження')
        self.assertTrue(any(signal[0] == 'cpu_percent' and signal[-1] for signal in signals))
        self.assertNotIn('container_restarts', metrics)
        exported['observed_at'] = (now - dt.timedelta(seconds=181)).isoformat()
        self.assertEqual(namespace['evidence_checks'](exported)[1], {})


if __name__ == '__main__':
    unittest.main()
