from unittest.mock import patch
from django.contrib.auth import get_user_model
from django.test import TestCase, RequestFactory
from django.core.exceptions import PermissionDenied
from common.admin_pages import healthcheck_view
from common.admin_site import admin_site
from common.monitoring import store_snapshot


class RealDependencyTests(TestCase):
    def test_real_postgres_redis_collection_and_histogram(self):
        from django.conf import settings
        if not getattr(settings, "MONITOR_ACCEPTANCE_REAL_REDIS", False):
            self.skipTest("Requires the dedicated synthetic Redis runner")
        import time
        from uuid import uuid4
        namespace = f'test:monitor:{uuid4().hex}:'
        for key, suffix in [('monitor_metrics.PREFIX', 'metrics:'), ('monitor_metrics.RETRY_PREFIX', 'retry:'),
                            ('readiness.BEAT_KEY', 'beat'), ('readiness.QUEUE_KEY', 'heartbeat')]:
            self.enterContext(patch('common.' + key, namespace + suffix))
        from common.monitor_metrics import client, record_http, read_window, PREFIX
        from common.monitor_collect import dependencies
        from common.readiness import BEAT_KEY, QUEUE_KEY
        now = time.time()
        redis = client()
        redis.set(BEAT_KEY, now, ex=60)
        redis.set(QUEUE_KEY, now, ex=120)
        bucket = PREFIX + str(int(now // 60) - 1)
        redis.delete(bucket)
        with patch("common.monitor_metrics.time.time", return_value=now - 60):
            record_http(120, 200)
            record_http(400, 500)
        with patch('common.monitor_metrics.time.time', return_value=now):
            result = read_window()
        self.assertEqual(result["requests"], 2)
        self.assertEqual(result["error_percent"], 50)
        self.assertEqual(result["p95_ms_upper_bound"], 500)
        checks = dependencies()
        statuses = {c["label"]: c["status"] for c in checks}
        self.assertEqual(statuses["База даних"], "OK")
        self.assertEqual(statuses["Redis"], "OK")
        self.assertEqual(statuses["Контрольна задача"], "OK")
        from common.monitor_metrics import queue_metrics, count_retry
        import json
        queue = namespace + 'queue'
        redis.lpush(queue, json.dumps({'headers': {'vydno_enqueued_at': int(now)-150}}))
        try:
            with patch('common.monitor_metrics.time.time', return_value=now-60):
                count_retry()
            self.assertEqual(queue_metrics(redis, now=int(now), queue=queue), (1, 150, 1))
        finally:
            redis.delete(queue)
        redis.delete(bucket, BEAT_KEY, QUEUE_KEY)


class HealthcheckViewTests(TestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.owner = get_user_model().objects.create_superuser(username="monitor-owner", password="synthetic-only")

    def test_owner_reads_snapshot_without_dependency_probes(self):
        request = self.factory.get("/healthcheck/?window=24h")
        request.user = self.owner
        store_snapshot([{"label": "Синтетична БД", "status": "OK", "detail": "Доступна"}])
        with patch("common.admin_pages.run_admin_healthcheck", side_effect=AssertionError("synchronous probe")):
            response = healthcheck_view(admin_site, request)
            response.render()
        self.assertContains(response, "Синтетична БД")
        self.assertContains(response, "24 години")

    def test_staff_without_health_permission_cannot_read_or_refresh(self):
        request = self.factory.get("/healthcheck/")
        request.user = get_user_model().objects.create_user(username="support-only", is_staff=True)
        with self.assertRaises(PermissionDenied):
            healthcheck_view(admin_site, request)
        request.method = "POST"
        with self.assertRaises(PermissionDenied):
            healthcheck_view(admin_site, request)

    def test_post_refresh_queues_background_job_not_probe(self):
        request = self.factory.post("/healthcheck/")
        request.user = self.owner
        request._messages = []
        with patch("common.tasks.monitor_collect.delay") as queue, patch("common.admin_pages.run_admin_healthcheck", side_effect=AssertionError("probe")), patch("common.admin_pages.messages.success"):
            response = healthcheck_view(admin_site, request)
        self.assertEqual(response.status_code, 200)
        queue.assert_called_once_with()
