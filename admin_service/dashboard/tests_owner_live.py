"""Pure presenter regression tests; no database or live infrastructure."""
import unittest
from datetime import datetime, timedelta, timezone
from dashboard.owner_live import present


class OwnerLiveTests(unittest.TestCase):
    def test_zero_is_real_and_missing_history_is_not_interpolated(self):
        now = datetime.now(timezone.utc)
        view = present({'created_at': now, 'metrics': {'cpu_percent': 0, 'uptime_seconds': 90061}, 'checks': []},
                       [{'bucket': now-timedelta(minutes=2), 'cpu_percent': 10},
                        {'bucket': now-timedelta(minutes=1), 'cpu_percent': None},
                        {'bucket': now, 'cpu_percent': 0}], now=now)
        cpu = view['resources'][0]
        self.assertEqual(cpu['value'], '0%')
        self.assertEqual(cpu['samples'], 2)
        self.assertEqual(len(cpu['segments']), 2)
        self.assertEqual(view['uptime'], '1 д 1 год')
        self.assertEqual(view['services'][0]['status'], 'Немає даних')

    def test_stale_and_absent_are_never_healthy(self):
        now = datetime.now(timezone.utc)
        view = present({'created_at': now-timedelta(minutes=10), 'metrics': {'cpu_percent': 25},
                        'checks': [{'label': 'Redis', 'status': 'OK', 'detail': 'PING'}]}, [], now=now)
        self.assertEqual(view['state'], 'stale')
        self.assertEqual(view['services'][2]['status'], 'Застарілі дані')
        self.assertEqual(present(None, [], now=now)['resources'][0]['value'], '—')

    def test_invalid_values_are_unknown(self):
        now = datetime.now(timezone.utc)
        for value in (True, float('nan'), -1, 101, '12'):
            view = present({'created_at': now, 'metrics': {'cpu_percent': value}, 'checks': []}, [], now=now)
            self.assertEqual(view['resources'][0]['value'], '—')
