import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch
import uuid

from ops import reclaim_release_images as cleanup

CODE = Path(__file__).resolve().parents[2]
OLD, SECOND = sorted(cleanup.RETIRED)[:2]
CANDIDATE = '5' * 40
MONITOR = 'sha256:' + 'a' * 64
UNUSED = 'sha256:' + 'b' * 64


class ReclaimTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = root = Path(temp.name)
        release = root / 'releases' / cleanup.LIVE
        release.mkdir(parents=True)
        (root / 'current').symlink_to(release, target_is_directory=True)
        (root / 'current-release').write_text(cleanup.LIVE + '\n')
        (root / 'monitor').mkdir()
        (root / 'monitor' / 'image').write_text(MONITOR + '\n')

    def test_transition_under_lock_after_receipt_before_load_and_stop(self):
        rollout = (CODE / 'deploy_v0_on_vps.sh').read_text()
        subprocess.run(['bash', '-n', str(CODE / 'deploy_v0_on_vps.sh')], check=True)
        self.assertEqual(rollout.count('reclaim_release_images.py'), 1)
        ordered = ['flock -n 9', 'backup_receipt.py" verify', '== ' + cleanup.LIVE,
                   '[[ -n "$BACKUP_RECEIPT" ]] ||', 'reclaim_release_images.py',
                   'docker load --input', 'stop nginx bot api admin worker beat']
        offsets = [rollout.index(marker) for marker in ordered]
        self.assertEqual(offsets, sorted(offsets))
        client = (CODE / 'ops/deploy.ps1').read_text()
        self.assertLess(client.index('shutil.disk_usage'), client.index('& $scpClient @scpArgs $zip'))
        self.assertTrue(cleanup.RETIRED.isdisjoint({cleanup.LIVE, cleanup.PREVIOUS}))
        for sha in cleanup.RETIRED:
            self.assertRegex(sha, '^[a-f0-9]{40}$')

    def test_only_exact_recoverable_tags_without_other_references(self):
        for ref in (f'mcf-bot:{cleanup.LIVE}', f'mcf-admin:{cleanup.PREVIOUS}',
                    f'mcf-nginx:{SECOND}', f'other:{OLD}', f'mcf-bot:{OLD[:12]}',
                    'mcf-admin:latest', 'postgres:16', 'redis:7'):
            rows = f'mcf-bot:{OLD} {UNUSED}\n{ref} {UNUSED}'
            self.assertEqual(cleanup.plan(rows, MONITOR, SECOND), [])
        rows = f'mcf-admin:{OLD} {MONITOR}\nmcf-nginx:{OLD} {UNUSED}'
        self.assertEqual(cleanup.plan(rows, MONITOR, CANDIDATE), [(f'mcf-nginx:{OLD}', UNUSED)])
        with self.assertRaises(ValueError):
            cleanup.plan(f'mcf-admin:{OLD} invalid', MONITOR, CANDIDATE)

    def test_refuse_drift_and_stopped_container(self):
        run = Mock(side_effect=[f'mcf-admin:{OLD} {UNUSED}', UNUSED, 'stopped-id'])
        cleanup.reclaim(CANDIDATE, self.root, run)
        self.assertEqual(run.call_count, 3)
        run.assert_called_with('container', 'ls', '--all', '--quiet', '--filter', 'ancestor=' + UNUSED)
        run = Mock(side_effect=[f'mcf-admin:{OLD} {UNUSED}', MONITOR])
        with self.assertRaises(RuntimeError):
            cleanup.reclaim(CANDIDATE, self.root, run)
        self.assertEqual(run.call_count, 2)
        (self.root / 'current-release').write_text(OLD)
        with self.assertRaises(RuntimeError):
            cleanup.reclaim(CANDIDATE, self.root, run)
        self.assertEqual(run.call_count, 2)

    @unittest.skipUnless(os.environ.get('GITHUB_ACTIONS') == 'true' and
                         os.environ.get('RUNNER_ENVIRONMENT') == 'github-hosted',
                         'disposable GitHub runner only')
    def test_disposable_docker_reclaims_only_unused_tag(self):
        # Unique test tags and an inert rootfs. No process starts inside the container.
        sample = uuid.uuid4().hex + '0' * 8
        free_tag, used_tag = f'mcf-admin:{sample}', f'mcf-bot:{sample}'
        for tag in (free_tag, used_tag):
            data = io.BytesIO()
            with tarfile.open(fileobj=data, mode='w') as archive:
                archive.addfile(tarfile.TarInfo(uuid.uuid4().hex))
            subprocess.run(['docker', '--host', 'unix:///var/run/docker.sock',
                            'image', 'import', '-', tag], input=data.getvalue(), check=True)
            self.addCleanup(subprocess.run, ['docker', '--host', 'unix:///var/run/docker.sock',
                                             'image', 'rm', '--no-prune', tag], capture_output=True)
        container = cleanup.docker('container', 'create', '--network', 'none', used_tag, '/unused')
        self.addCleanup(cleanup.docker, 'container', 'rm', container)
        with patch.object(cleanup, 'RETIRED', frozenset({sample})):
            cleanup.reclaim(CANDIDATE, self.root)
        with self.assertRaises(subprocess.CalledProcessError):
            cleanup.docker('image', 'inspect', '--format', '{{.Id}}', free_tag)
        self.assertTrue(cleanup.docker('image', 'inspect', '--format', '{{.Id}}', used_tag))
