"""Synthetic monitoring acceptance; never contacts notification providers."""
from datetime import timedelta
from django.test import TestCase
from django.utils import timezone


class IncidentTests(TestCase):
    def test_incident_deduplicates_and_recovery_is_a_new_outbox_event(self):
        from common import monitoring
        from common.models import MonitorIncident, MonitorOutbox
        monitoring.transition("database", "База даних", "Недоступна", failed=True)
        monitoring.transition("database", "База даних", "Недоступна", failed=True)
        self.assertEqual(MonitorOutbox.objects.count(), 1)
        monitoring.transition("database", "База даних", "Відновлено", failed=False)
        self.assertIsNotNone(MonitorIncident.objects.get().resolved_at)
        self.assertEqual(MonitorOutbox.objects.count(), 2)
        monitoring.transition("database", "База даних", "Недоступна", failed=True)
        self.assertEqual(MonitorOutbox.objects.count(), 3)


class DeliveryTests(TestCase):
    def test_fallback_is_durable_and_handles_bot_outages(self):
        from unittest.mock import patch
        from django.test import override_settings
        from common.models import MonitorOutbox
        from common.monitoring import deliver_outbox, transition
        transition('payment-watch:missing', 'Оплата', '1 випадок', failed=True)
        with override_settings(ADMIN_NOTIFICATIONS_ENABLED=True, ADMIN_TELEGRAM_IDS=[91002],
                               TELEGRAM_BOT_TOKEN='synthetic', MONITOR_FALLBACK_WEBHOOK='https://test.invalid/hook'), \
                patch('common.telegram.send_telegram_message', side_effect=TimeoutError), \
                patch('urllib.request.OpenerDirector.open') as send:
            send.side_effect = TimeoutError('never log provider responses')
            self.assertEqual(deliver_outbox(), 0)
            self.assertEqual(send.call_count, 1)
            self.assertIsNone(MonitorOutbox.objects.get().sent_at)
            transition('payment-watch:missing', 'Оплата', '0 випадків', failed=False)
            self.assertEqual(deliver_outbox(), 0)
            self.assertEqual(send.call_count, 1)
            MonitorOutbox.objects.update(next_attempt_at=timezone.now())
            send.side_effect = None
            send.return_value.__enter__.return_value.status = 202
            deliver_outbox()
            deliver_outbox()
            self.assertEqual(send.call_count, 3)
            self.assertEqual(MonitorOutbox.objects.filter(sent_at__isnull=False).count(), 2)
            self.assertIn(b'payment-watch:missing:1:recovered',send.call_args.args[0].data)
            self.assertNotIn(b'91002',send.call_args.args[0].data)

    def test_fallback_without_configured_bot(self):
        from unittest.mock import patch
        from django.test import override_settings
        from common.monitoring import deliver_outbox, transition
        transition('cpu', 'CPU', '95%', failed=True)
        with override_settings(ADMIN_NOTIFICATIONS_ENABLED=True, ADMIN_TELEGRAM_IDS=[], TELEGRAM_BOT_TOKEN='',
                               MONITOR_FALLBACK_WEBHOOK='https://test.invalid/hook'), patch('urllib.request.OpenerDirector.open') as send:
            send.return_value.__enter__.return_value.status = 204
            self.assertEqual(deliver_outbox(), 1)

    def test_failed_delivery_retries_without_resending_successful_recipients(self):
        from unittest.mock import patch
        from django.test import override_settings
        from common.models import MonitorOutbox
        from common.monitoring import deliver_outbox
        event = MonitorOutbox.objects.create(key="test", text="Без персональних даних")
        with override_settings(ADMIN_TELEGRAM_IDS=[91001, 91002], ADMIN_NOTIFICATIONS_ENABLED=True, TELEGRAM_BOT_TOKEN="synthetic-never-sent"):
            with patch("common.telegram.send_telegram_message", side_effect=[None, RuntimeError("secret")]) as send:
                deliver_outbox()
                self.assertEqual(send.call_count, 2)
            event.refresh_from_db()
            self.assertIsNone(event.sent_at)
            self.assertEqual(event.delivered_chat_ids, [91001])
            self.assertNotIn("secret", event.last_error)
            MonitorOutbox.objects.update(next_attempt_at=timezone.now())
            with patch("common.telegram.send_telegram_message") as send:
                deliver_outbox()
                self.assertEqual(send.call_count, 1)
                self.assertEqual(send.call_args.kwargs["chat_id"], 91002)
            event.refresh_from_db()
            self.assertIsNotNone(event.sent_at)

    def test_daily_digest_is_unique_for_local_calendar_day(self):
        from common.monitoring import daily_digest
        from common.models import MonitorOutbox
        daily_digest()
        daily_digest()
        self.assertEqual(MonitorOutbox.objects.count(), 1)
        self.assertIn("Немає даних", MonitorOutbox.objects.get().text)


class MetricsTests(TestCase):
    def test_telemetry_reuses_a_bounded_pool_without_crossing_brokers(self):
        from common.monitor_metrics import client
        from django.test import override_settings
        with override_settings(REDIS_URL='redis://127.0.0.1:1/14'):
            first = client()
            self.assertIs(first.connection_pool, client().connection_pool)
            self.assertLessEqual(first.connection_pool.max_connections, 16)
            self.assertLessEqual(first.connection_pool.connection_kwargs['socket_timeout'], .05)
        with override_settings(REDIS_URL='redis://127.0.0.1:1/15'):
            self.assertIsNot(first.connection_pool, client().connection_pool)

    def test_queue_evidence_tracks_oldest_priority_and_retries_not_payload(self):
        from common.monitor_metrics import queue_metrics, stamp_enqueue
        from unittest.mock import MagicMock
        import json
        redis = MagicMock()
        headers = {}
        stamp_enqueue(headers=headers)
        self.assertIn('vydno_enqueued_at', headers)
        redis.pipeline.return_value.execute.return_value = [
            1, json.dumps({'headers': {'vydno_enqueued_at': 500}, 'body': 'ignore'}),
            2, json.dumps({'headers': {'vydno_enqueued_at': 100}}), 0, None, 0, None,
            '1', None, None, '2', None]
        self.assertEqual(queue_metrics(redis, now=720), (3, 620, 3))
        redis.pipeline.return_value.execute.return_value[1] = '{}'
        self.assertEqual(queue_metrics(redis, now=720), (3, None, 3))

    def test_histogram_reports_bounded_p95_and_unknown_without_samples(self):
        from common.monitor_metrics import summarize
        self.assertIsNone(summarize([])["p95_ms_upper_bound"])
        result = summarize([{"requests": "100", "errors": "3", "le_100": "96", "le_500": "100", "js_errors": "2"}])
        self.assertEqual(result["p95_ms_upper_bound"], 100)
        self.assertEqual(result["error_percent"], 3)
        self.assertEqual(result["js_errors"], 2)

    def test_monitoring_does_not_break_pwa_when_redis_is_unavailable(self):
        from unittest.mock import patch
        from common.monitor_metrics import record_http, record_js_error
        with patch("common.monitor_metrics.client", side_effect=OSError("offline")):
            record_http(100, 500)
            record_js_error()


class CollectorTests(TestCase):
    def test_startup_success_does_not_attest_isolated_login_and_confirmation(self):
        from common.monitor_collect import evidence_checks
        data = dict(observed_at=timezone.now().isoformat(), public_startup_failures=0, critical_journey_failures=0)
        checks, metrics, signals = evidence_checks(data)
        self.assertEqual(metrics, {'public_startup_failures': 0})
        self.assertTrue(any('ізольован' in c['label'] and c['status'] == 'Немає даних' for c in checks))
        data['isolated_auth_failures'] = 1
        _, _, signals = evidence_checks(data)
        self.assertEqual({s[0]: s[-1] for s in signals}, {'public_startup_failures': False, 'isolated_auth_failures': True})

    def test_background_collection_creates_snapshot_alert_and_recovery(self):
        from unittest.mock import patch
        from common.monitor_collect import collect
        from common.models import MonitorIncident, MonitorOutbox
        evidence = {"observed_at": timezone.now().isoformat(), "source": "synthetic-host-agent", "disk_free_percent": 10, "external_pwa_failures": 2, "backup_age_seconds": 8000}
        # A previous suite may have left real tasks on the CI broker.
        self.enterContext(patch('common.monitor_collect.client'))
        self.enterContext(patch('common.monitor_collect.queue_metrics', return_value=(0, 0, 0)))
        with patch("common.monitor_collect.dependencies", return_value=[]), patch("common.monitor_collect.read_evidence", return_value=evidence), patch("common.monitor_collect.read_window", return_value={"requests": 100, "errors": 3, "error_percent": 3, "p95_ms_upper_bound": 500, "js_errors": 2}):
            collect()
            collect()
            self.assertEqual(MonitorIncident.objects.filter(resolved_at__isnull=True).count(), 4)
            self.assertEqual(MonitorOutbox.objects.count(), 4)
            self.assertCountEqual(MonitorOutbox.objects.values_list('incident_key', flat=True),
                                  ['disk_free_percent', 'external_pwa_failures', 'backup_age_seconds', 'pwa-errors'])
            evidence.update(disk_free_percent=50, external_pwa_failures=0, backup_age_seconds=60)
            collect()
            self.assertEqual(MonitorIncident.objects.filter(resolved_at__isnull=True).count(), 1)
            self.assertEqual(MonitorOutbox.objects.count(), 7)

    def test_queue_age_alert_deduplicates_and_requires_known_recovery(self):
        from unittest.mock import patch
        from common import monitor_collect
        from common.models import MonitorIncident, MonitorOutbox, MonitorSnapshot

        self.enterContext(patch.object(monitor_collect, 'dependencies', return_value=[]))
        self.enterContext(patch.object(monitor_collect, 'read_evidence', return_value={}))
        self.enterContext(patch.object(monitor_collect, 'read_window', side_effect=RuntimeError))
        self.enterContext(patch.object(monitor_collect, 'client'))
        queue = self.enterContext(patch.object(monitor_collect, 'queue_metrics'))
        key = 'queue_oldest_seconds'
        for age, active, events in [(120, False, 0), (121, True, 1), (180, True, 1),
                                    (None, True, 1), (0, False, 2)]:
            with self.subTest(age=age):
                queue.return_value = (int(age != 0), age, 0)
                snapshot = MonitorSnapshot.objects.get(pk=monitor_collect.collect())
                self.assertEqual(snapshot.metrics[key], age)
                self.assertEqual(MonitorIncident.objects.get(key=key).resolved_at is None, active)
                self.assertEqual(MonitorOutbox.objects.count(), events)
        generation = MonitorIncident.objects.get(key=key).generation
        self.assertEqual(list(MonitorOutbox.objects.order_by('pk').values_list('key', flat=True)),
                         [f'{key}:{generation}:open', f'{key}:{generation}:recovered'])

    def test_stale_evidence_cannot_be_reported_as_healthy_or_recover_incidents(self):
        from common.monitor_collect import evidence_checks
        checks, metrics, signals = evidence_checks({"observed_at": (timezone.now() - timedelta(hours=1)).isoformat(), "source": "host", "disk_free_percent": 90, "external_pwa_failures": 0})
        self.assertTrue(all(c["status"] == "Немає даних" for c in checks))
        self.assertEqual(signals, [])
        self.assertEqual(metrics, {})


class CpuPagingTests(TestCase):
    """Synthetic 1-minute samples; no provider, exporter, or user data touched."""

    def setUp(self):
        from unittest.mock import patch
        from common import monitor_collect
        self.collector = monitor_collect
        self.read_evidence = self.enterContext(patch.object(monitor_collect, 'read_evidence'))
        self.enterContext(patch.object(monitor_collect, 'dependencies', return_value=[]))
        self.enterContext(patch.object(monitor_collect, 'client'))
        self.enterContext(patch.object(monitor_collect, 'queue_metrics', return_value=(0, 0, 0)))
        self.enterContext(patch.object(monitor_collect, 'read_window', side_effect=RuntimeError))
        self.base = timezone.now() - timedelta(minutes=2)
        self.original_store_snapshot = monitor_collect.store_snapshot
        self.sample_time = None
        self.enterContext(patch.object(monitor_collect, 'store_snapshot', side_effect=self.store_at_sample_time))

    def store_at_sample_time(self, checks, metrics):
        from common.models import MonitorSnapshot
        snapshot = self.original_store_snapshot(checks, metrics)
        MonitorSnapshot.objects.filter(pk=snapshot.pk).update(created_at=self.sample_time)
        snapshot.created_at = self.sample_time
        return snapshot

    def sample(self, index, cpu, *, host_index=None, stale=False):
        from unittest.mock import patch
        from common.models import MonitorSnapshot
        self.sample_time = self.base + timedelta(minutes=index)
        observed = self.base + timedelta(minutes=index if host_index is None else host_index)
        self.read_evidence.return_value = {} if stale else {
            'observed_at': observed.isoformat(), 'cpu_observed_at': observed.isoformat(),
            'cpu_percent': cpu,
        }
        with patch('django.utils.timezone.now', return_value=max(timezone.now(), self.sample_time, observed)):
            return MonitorSnapshot.objects.get(pk=self.collector.collect())

    def test_cpu_detail_uses_its_host_timestamp_not_an_older_external_watermark(self):
        from common.monitor_collect import evidence_checks
        host_time = timezone.now()
        older = host_time - timedelta(minutes=2)
        _, metrics, signals = evidence_checks({
            'observed_at': older.isoformat(), 'cpu_observed_at': host_time.isoformat(),
            'cpu_percent': 99.5, 'external_pwa_failures': 0,
        })
        cpu = next(signal for signal in signals if signal[0] == 'cpu_percent')
        self.assertEqual(metrics['cpu_observed_at'], host_time.isoformat())
        self.assertIn(host_time.isoformat(), cpu[2])
        self.assertNotIn(older.isoformat(), cpu[2])

    def test_one_second_cpu_peak_followed_by_recovery_stays_visible_without_paging(self):
        from common.models import MonitorIncident, MonitorOutbox
        first = self.sample(0, 99.5)
        self.assertEqual(first.metrics['cpu_percent'], 99.5)
        self.assertIn(('CPU сервера', 'Попередження'), [(c['label'], c['status']) for c in first.checks])
        self.assertFalse(MonitorOutbox.objects.filter(incident_key='cpu_percent').exists())
        self.sample(1, 9.54774)
        self.assertFalse(MonitorIncident.objects.filter(key='cpu_percent', resolved_at__isnull=True).exists())
        self.assertFalse(MonitorOutbox.objects.filter(incident_key='cpu_percent').exists())

    def test_three_distinct_high_cpu_minutes_page_then_normal_recovers(self):
        from common.models import MonitorIncident, MonitorOutbox
        for index, value in enumerate((95, 96, 97)):
            self.sample(index, value)
            self.assertEqual(MonitorOutbox.objects.filter(incident_key='cpu_percent').count(), int(index == 2))
        self.assertTrue(MonitorIncident.objects.filter(key='cpu_percent', resolved_at__isnull=True).exists())
        self.sample(3, 20)
        self.assertEqual(list(MonitorOutbox.objects.filter(incident_key='cpu_percent').order_by('pk').values_list('key', flat=True)),
                         ['cpu_percent:1:open', 'cpu_percent:1:recovered'])

    def test_reusing_one_high_host_observation_never_fakes_persistence(self):
        from common.models import MonitorOutbox
        for index in range(3):
            self.sample(index, 99.5, host_index=0)
        self.assertFalse(MonitorOutbox.objects.filter(incident_key='cpu_percent').exists())

    def test_missing_evidence_cannot_recover_real_cpu_incident(self):
        from common.models import MonitorIncident, MonitorOutbox
        for index in range(3):
            self.sample(index, 98)
        self.sample(3, None, stale=True)
        self.assertTrue(MonitorIncident.objects.filter(key='cpu_percent', resolved_at__isnull=True).exists())
        self.assertEqual(MonitorOutbox.objects.filter(incident_key='cpu_percent').count(), 1)
        self.sample(4, 15)
        self.assertEqual(MonitorOutbox.objects.filter(incident_key='cpu_percent').count(), 2)


class TrendTests(TestCase):
    def test_history_is_bounded_and_supports_all_requested_windows(self):
        from common.monitoring import store_snapshot, trend
        store_snapshot([], {"disk_free_percent": 12, "requests": 100})
        for window in ("1h", "24h", "7d", "30d"):
            data = trend(window)
            self.assertEqual(len(data), 1)
            self.assertEqual(data[0]["disk_free_percent"], 12)
        self.assertLessEqual(len(trend("invalid")), 60)

    def test_unknown_latency_remains_null_in_postgres_trends(self):
        from common.monitoring import store_snapshot, trend
        store_snapshot([], {"p95_ms_upper_bound": None})
        self.assertIsNone(trend()[0]["p95_ms_upper_bound"])

    def test_overview_is_read_only_and_constant_query_count(self):
        from common.monitoring import store_snapshot, overview
        store_snapshot([{"label": "БД", "status": "OK", "detail": "Доступна"}])
        with self.assertNumQueries(2):
            self.assertEqual(overview()["status"], "OK")

    def test_overview_include_displays_status_and_escapes_details(self):
        from django.template.loader import render_to_string
        html = render_to_string("admin/monitor_overview.html", {"monitor": {"status": "Попередження", "updated_at": timezone.now(), "checks": [{"label": "БД", "status": "OK", "detail": "<script>bad</script>"}], "incidents": []}})
        self.assertIn("Попередження", html)
        self.assertNotIn("<script>bad</script>", html)
        self.assertIn("&lt;script&gt;", html)


class SnapshotTests(TestCase):
    def test_missing_and_stale_snapshots_are_unknown_without_probes(self):
        from common import monitoring
        self.assertEqual(monitoring.overview()["status"], "Немає даних")
        monitoring.store_snapshot([{"label": "БД", "status": "OK", "detail": "Доступна"}])
        self.assertEqual(monitoring.overview()["status"], "OK")
        from common.models import MonitorSnapshot
        MonitorSnapshot.objects.update(created_at=timezone.now() - timedelta(minutes=10))
        result = monitoring.overview()
        self.assertEqual(result["status"], "Застарілі дані")
        self.assertTrue(result["updated_at"])
