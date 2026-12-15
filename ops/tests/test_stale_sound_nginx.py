"""Exact retired-asset boundary on both static-serving HTTPS virtual hosts."""
import re
import unittest
from pathlib import Path

PATHS = ['/static/miniapp/sound-manager.js'] + [
    '/static/miniapp/sounds/' + name + '.mp3'
    for name in ['achievement', 'error-soft', 'notify', 'success', 'voice-start', 'voice-stop']]

class StaleSoundNginxTests(unittest.TestCase):
    def test_both_static_hosts_deny_only_seven_exact_assets(self):
        source = (Path(__file__).resolve().parents[2] / 'nginx/cashflowbot.conf.template').read_text()
        servers = re.split(r'(?m)^server \{', source)[1:]
        static_hosts = [s for s in servers if 'location /static/' in s]
        self.assertEqual(len(static_hosts), 2)
        for server in static_hosts:
            self.assertIn('listen 443 ssl http2;', server)
            self.assertIn('alias /var/www/admin-static/;', server)
            self.assertIn('expires 1h;', server)
            denied = re.findall(r'location = (\S+) \{([^}]+)\}', server)
            retired = [(p, body) for p, body in denied if p.startswith('/static/')]
            self.assertEqual({p for p, _ in retired}, set(PATHS))
            self.assertEqual(len(retired), 7)
            for _, body in retired:
                self.assertRegex(body, r'return\s+410;')
                self.assertRegex(body, r'add_header\s+Cache-Control\s+"no-store"\s+always;')
                self.assertNotIn('proxy_pass', body)
                self.assertNotIn('alias', body)

    def test_release_ci_runs_worker_upgrade_in_both_engines(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github/workflows/deploy.yml').read_text()
        self.assertTrue('playwright install --with-deps chromium webkit' in workflow,
                        'CI must provision both Playwright engines')
        name = '- name: Service worker retired-audio upgrade acceptance'
        self.assertIn(name, workflow)
        step = workflow.split(name, 1)[1].split('      - name:', 1)[0]
        self.assertIn('set -o pipefail', step)
        self.assertIn('ops/pwa_worker_privacy_acceptance.py', step)
        self.assertIn('tee artifacts/pwa-worker-privacy.log', step)
        self.assertIn('artifacts/pwa-worker-privacy.log', workflow.split('- name: Preserve browser acceptance evidence', 1)[1])

if __name__ == '__main__':
    unittest.main()
