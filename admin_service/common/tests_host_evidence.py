from datetime import timedelta
from django.test import SimpleTestCase
from django.utils import timezone
from common.monitor_collect import evidence_checks


class HostEvidenceTests(SimpleTestCase):
    def test_invalid_cpu_timestamp_cannot_page_or_hide_valid_ram(self):
        now = timezone.now()
        for cpu_stamp in (None, 'not-a-timestamp', (now + timedelta(minutes=1)).isoformat(),
                          (now - timedelta(minutes=4)).isoformat()):
            with self.subTest(cpu_stamp=cpu_stamp):
                checks, metrics, signals = evidence_checks({
                    'observed_at': now.isoformat(), 'cpu_observed_at': cpu_stamp,
                    'cpu_percent': 99.5, 'ram_used_percent': 21,
                })
                self.assertEqual(metrics, {'ram_used_percent': 21})
                self.assertFalse(any(key == 'cpu_percent' for key, *_ in signals))
                self.assertIn(('CPU сервера', 'Немає даних'),
                              [(item['label'], item['status']) for item in checks])

    def test_container_health_not_inferred_from_restart_count(self):
        for running, unhealthy, expected in [(8, 0, 'OK'), (7, 0, 'Попередження'), (8, 1, 'Попередження'), (8, None, 'Немає даних')]:
            checks, metrics, signals = evidence_checks(dict(observed_at=timezone.now().isoformat(),
                containers_running=running, containers_unhealthy=unhealthy, container_restarts=0))
            self.assertIn(('Контейнери Docker', expected), [(c['label'], c['status']) for c in checks])
            self.assertEqual([s[-1] for s in signals if s[0] == 'container_health'],
                             [] if unhealthy is None else [expected != 'OK'])

    def test_only_fresh_valid_host_uptime(self):
        now = timezone.now()
        for age, value, accepted in [(0, 3600, True), (0, 0, True), (181, 123, False), (0, True, False), (0, -1, False)]:
            with self.subTest(age=age, value=value):
                _, metrics, signals = evidence_checks({
                    'observed_at': (now - timedelta(seconds=age)).isoformat(),
                    'uptime_seconds': value,
                })
                self.assertEqual(metrics, {'uptime_seconds': value} if accepted else {})
                self.assertFalse(any(signal[-1] for signal in signals))
