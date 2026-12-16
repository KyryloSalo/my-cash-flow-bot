import importlib.util
import json
import os
import sys
import tempfile
from unittest.mock import patch
from pathlib import Path
import unittest
spec = importlib.util.spec_from_file_location("monitor_external", Path(__file__).resolve().parents[1] / "monitor_external.py")

class ExternalTests(unittest.TestCase):
    def test_isolated_confirmation_requires_proof_and_cannot_lose_open_on_restart(self):
        import subprocess
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as folder, patch('builtins.print'):
            root = Path(folder)
            state, receipt = root/'isolated-state', root/'isolated-result'
            argv = ['monitor', '--isolated', '--state', str(state), '--evidence', str(receipt)]
            delivered = []
            for output, code, failed in [('OK (skipped=1)', 0, 1), ('', 1, 1),
                                         ('VCC_ISOLATED_AUTH_CONFIRMED\nRan 1 test in 1s\nOK\n', 0, 0)]:
                def send(event):
                    self.assertEqual(event['signal'], 'isolated_auth')
                    self.assertIn(event, json.loads(state.read_text())['pending'])
                    if failed:
                        return False
                    delivered.append(event['state'])
                    return True
                with patch.object(sys, 'argv', argv), patch.object(module, 'notify', side_effect=send), \
                        patch('subprocess.run', return_value=subprocess.CompletedProcess([], code, stdout=output)) as run:
                    try:
                        module.main()
                    except SystemExit as exc:
                        self.fail(f'Isolated monitor must run without a remote URL: {exc.code}')
                self.assertIn('dashboard.browser_journey.IsolatedJourney.test_confirm', run.call_args.args[0])
                result = json.loads(receipt.read_text())
                self.assertEqual(result['isolated_auth_failures'], failed)
                self.assertEqual(result['source'], 'independent-isolated-pwa')
            self.assertEqual(delivered, ['open', 'recovered'])
            self.assertEqual(json.loads(state.read_text())['pending'], [])

    def test_shell_up_bootstrap_down_pages_independently_via_fallback_and_recovers(self):
        from io import BytesIO
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        sent = []
        def receiver(request, timeout):
            if request.host == 'primary.invalid':
                raise OSError('offline')
            self.assertEqual(request.host, 'fallback.invalid')
            sent.append(json.loads(request.data))
            response = BytesIO()
            response.status = 204
            return response

        channels = {'MONITOR_ALERT_WEBHOOK': 'https://primary.invalid/',
                    'MONITOR_FALLBACK_WEBHOOK': 'https://fallback.invalid/'}
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, channels, clear=True), \
                patch.object(module, 'probe', return_value=True), patch.object(module, 'urlopen', receiver), patch('builtins.print'):
            root = Path(folder)
            argv = ['monitor', '--state', str(root/'state'), '--evidence', str(root/'shell'),
                    '--url', 'https://example.invalid/app/', '--marker', 'onboardingShell', '--journey', str(root/'startup')]
            for broken in (True, True, True, False, False):
                steps = [(200, b'<div id="onboardingShell">'),
                         (200, b'{"start_url":"/app/?source=pwa","scope":"/app/","display":"standalone"}'),
                         (200, b'vydno-miniapp-shell- self.addEventListener("fetch"'),
                         (503, b'offline') if broken else (401, b'{"error":{"code":"session_required"}}')]
                with patch.object(sys, 'argv', argv), patch.object(module, 'fetch_step', side_effect=steps):
                    module.main()
                self.assertEqual(json.loads((root/'shell').read_text())['external_pwa_failures'], 0)
            self.assertEqual([e['state'] for e in sent], ['open', 'recovered'])
            self.assertTrue(all(e['signal'] == 'public_startup' for e in sent))
            self.assertEqual(json.loads((root/'startup').read_text())['public_startup_failures'], 0)

    def test_public_journey_requires_all_steps_and_checks_access_denial(self):
        from unittest.mock import patch
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        good = [(200, b'<div id="onboardingShell">'),
                (200, b'{"start_url":"/app/?source=pwa","scope":"/app/","display":"standalone"}'),
                (200, b'const CACHE_PREFIX = "vydno-miniapp-shell-"; self.addEventListener("fetch",'),
                (401, b'{"error":{"code":"session_required"}}')]
        for broken in [None, 0, 1, 2, 3]:
            steps = good.copy()
            if broken is not None:
                steps[broken] = (200, b'landing page')
            with patch.object(module, 'fetch_step', side_effect=steps) as read:
                result = module.public_journey('https://example.invalid/app/')
                self.assertEqual(read.call_count, 4)
                self.assertEqual(result['source'], 'independent-public-startup')
                self.assertEqual(result['public_startup_failures'], int(broken is not None))
                self.assertEqual(set(result), {'source', 'observed_at', 'public_startup_failures'})

    def test_real_shell_and_wrong_content_on_http_200(self):
        from io import BytesIO
        from unittest.mock import patch
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        shell = (Path(__file__).resolve().parents[2] / 'admin_service/miniapp/templates/miniapp/index.html').read_bytes()
        self.assertIn(b'onboardingShell', shell)
        for body, expected in [(shell, True), (b'landing page', False), (shell + bytes(2**21), False)]:
            response = BytesIO(body)
            response.status = 200
            with patch.object(module, 'urlopen', return_value=response):
                self.assertEqual(module.probe('https://test.invalid/app/', 'onboardingShell'), expected)

    def test_recovery_cannot_overtake_failed_notification(self):
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        state = module.advance({'failures': 1}, False, lambda _: False)
        seen = []
        state = module.advance(state, True, lambda event: seen.append(event['state']) or False)
        self.assertEqual(seen, ['open'])
        self.assertEqual([e['state'] for e in state['pending']], ['open', 'recovered'])

    def test_two_failures_open_once_and_success_sends_recovery(self):
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        state, events = {}, []
        for healthy in (False, False, False, True, True):
            state = module.advance(state, healthy, lambda event: events.append(event) or True)
        self.assertEqual([event["state"] for event in events], ["open", "recovered"])

    def test_failed_channels_keep_event_pending_for_retry(self):
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        state = module.advance({}, False, lambda _: False)
        state = module.advance(state, False, lambda _: False)
        self.assertEqual(len(state["pending"]), 1)
        state = module.advance(state, False, lambda _: True)
        self.assertEqual(state["pending"], [])
