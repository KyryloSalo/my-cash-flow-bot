from unittest import TestCase


class ResourceBudgetTests(TestCase):
    def test_rejects_missing_telemetry_backlog_and_leaked_connections(self):
        from dashboard.load_resources import validate_batch

        healthy = dict(samples=8, requests=10, errors=0, rss_growth=1024, connections=4,
                       limit=100, initial=1, final=1, locks=0, depth=0, age=0, retries=0)
        validate_batch(healthy, clients=2, admin=True, iterations=5)
        for key, bad in (('requests', 9), ('errors', 1), ('depth', 1), ('age', None), ('retries', 1),
                         ('locks', 1), ('connections', 5), ('connections', 1), ('limit', 4),
                         ('final', 2), ('rss_growth', 65 * 1024**2), ('samples', 1)):
            with self.subTest(key=key, value=bad), self.assertRaises(AssertionError):
                validate_batch({**healthy, key: bad}, clients=2, admin=True, iterations=5)

    def test_waits_for_backend_disconnect_but_keeps_persistent_leak_visible(self):
        from dashboard.load_resources import drain

        readings = iter([2, 1])
        self.assertEqual(drain(lambda: next(readings), 1), 1)
        self.assertEqual(drain(lambda: 2, 1, timeout=0), 2)
